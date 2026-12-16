//! Tolerant decoding of named columns' statistics from an `add` action's `stats`, outside a scan.
//!
//! A scan reads statistics through its data-skipping schema, where a malformed value fails the
//! batch. Planners that need per-file bounds for a few columns (clustering, compaction, or key
//! ranges) want the opposite: a statistic that is absent or does not decode in the column's type
//! simply leaves that bound unknown. [`StatsDecoder`] decodes the [per-file statistics] of named
//! columns that way, each statistic on its own.
//!
//! [per-file statistics]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics

use std::borrow::Cow;

use chrono::NaiveDateTime;
use serde_json::Value;

use crate::expressions::{ColumnName, Scalar};
use crate::schema::{DataType, PrimitiveType};
use crate::table_configuration::TableConfiguration;
use crate::{KernelError, KernelResult};

/// Decodes the statistics of named columns from `add.stats` text.
#[derive(Debug, Clone)]
pub struct StatsDecoder {
    columns: Vec<DecodedColumn>,
}

#[derive(Debug, Clone)]
struct DecodedColumn {
    physical_path: Vec<String>,
    data_type: PrimitiveType,
}

/// The statistics [`StatsDecoder::decode`] found for one file.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FileStatistics {
    /// `numRecords`, if present and an integer.
    pub num_records: Option<i64>,
    /// The statistics of each requested column, in request order.
    pub columns: Vec<ColumnStatistics>,
}

/// One column's statistics; each is `None` when absent or not decodable in the column's type.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ColumnStatistics {
    /// The column's minimum value.
    pub min: Option<Scalar>,
    /// The column's upper bound. Timestamp bounds are widened by one millisecond to account
    /// for the truncation of timestamp statistics in Delta logs.
    pub max: Option<Scalar>,
    /// The column's null count.
    pub null_count: Option<i64>,
}

impl StatsDecoder {
    /// Creates a decoder for `columns`, logical column names of the table described by
    /// `table_configuration`. Statistics are looked up by each column's physical name.
    ///
    /// # Errors
    ///
    /// Returns an error if a column is not in the table's schema or is not of a primitive type.
    pub fn for_columns(
        table_configuration: &TableConfiguration,
        columns: &[ColumnName],
    ) -> KernelResult<Self> {
        let mode = table_configuration.column_mapping_mode();
        let schema = table_configuration.logical_schema();
        let columns = columns
            .iter()
            .map(|column| {
                let mut physical_path = Vec::new();
                let mut fields = schema.as_ref();
                let mut data_type = None;
                for (index, name) in column.path().iter().enumerate() {
                    let field = fields.field(name).ok_or_else(|| {
                        KernelError::missing_column(format!("{column} is not in the table schema"))
                    })?;
                    physical_path.push(field.physical_name(mode).to_string());
                    match field.data_type() {
                        DataType::Struct(nested) if index + 1 < column.path().len() => {
                            fields = &**nested
                        }
                        DataType::Primitive(primitive) if index + 1 == column.path().len() => {
                            data_type = Some(primitive.clone())
                        }
                        _ => {
                            return Err(KernelError::generic(format!(
                                "{column} is not a primitive column"
                            )));
                        }
                    }
                }
                let data_type = data_type
                    .ok_or_else(|| KernelError::generic(format!("{column} names no column")))?;
                Ok(DecodedColumn {
                    physical_path,
                    data_type,
                })
            })
            .collect::<KernelResult<_>>()?;
        Ok(Self { columns })
    }

    /// Decodes `stats`, never failing: text that is not a JSON object yields no statistics.
    pub fn decode(&self, stats: &str) -> FileStatistics {
        let Ok(Value::Object(stats)) = serde_json::from_str::<Value>(stats) else {
            return FileStatistics {
                num_records: None,
                columns: vec![ColumnStatistics::default(); self.columns.len()],
            };
        };
        let section = |name: &str, column: &DecodedColumn| {
            column
                .physical_path
                .iter()
                .try_fold(stats.get(name)?, |value, segment| value.get(segment))
        };
        FileStatistics {
            num_records: stats.get("numRecords").and_then(Value::as_i64),
            columns: self
                .columns
                .iter()
                .map(|column| ColumnStatistics {
                    min: section("minValues", column).and_then(|v| scalar(v, &column.data_type, 0)),
                    max: section("maxValues", column)
                        .and_then(|v| scalar(v, &column.data_type, MICROS_PER_MILLI)),
                    null_count: section("nullCount", column).and_then(Value::as_i64),
                })
                .collect(),
        }
    }
}

/// Decodes one statistic in the column's type, or `None` if it does not decode.
fn scalar(value: &Value, data_type: &PrimitiveType, timestamp_adjustment: i128) -> Option<Scalar> {
    match data_type {
        PrimitiveType::String if value.is_string() => {
            return value.as_str().map(Scalar::from);
        }
        PrimitiveType::Byte
        | PrimitiveType::Short
        | PrimitiveType::Integer
        | PrimitiveType::Long => {
            value.as_i64()?;
        }
        PrimitiveType::Timestamp | PrimitiveType::TimestampNtz => {
            let text = value.as_str()?;
            return timestamp_bound(text, data_type, timestamp_adjustment);
        }
        _ => {}
    }

    let text = match value {
        Value::String(text) => Cow::Borrowed(text.as_str()),
        Value::Number(number) => Cow::Owned(number.to_string()),
        Value::Bool(flag) => Cow::Borrowed(if *flag { "true" } else { "false" }),
        _ => return None,
    };
    let scalar = data_type.parse_scalar(&text).ok()?;
    (!scalar.is_null()).then_some(scalar)
}

const MICROS_PER_MILLI: i128 = 1000;

fn timestamp_bound(text: &str, data_type: &PrimitiveType, adjustment: i128) -> Option<Scalar> {
    let micros = parse_timestamp(text, data_type)
        .map(i128::from)
        .or_else(|| extended_timestamp(text, data_type))?;
    let min = i128::from(i64::MIN);
    let max = i128::from(i64::MAX);
    let floored_min = min.div_euclid(MICROS_PER_MILLI) * MICROS_PER_MILLI;
    // The lowest representable values can round down to a millisecond outside the range.
    if !(min..=max).contains(&micros) && micros != floored_min {
        return None;
    }
    let bound = i64::try_from((micros + adjustment).clamp(min, max)).ok()?;
    Some(match data_type {
        PrimitiveType::Timestamp => Scalar::Timestamp(bound),
        _ => Scalar::TimestampNtz(bound),
    })
}

fn parse_timestamp(text: &str, data_type: &PrimitiveType) -> Option<i64> {
    match data_type.parse_scalar(text).ok() {
        Some(Scalar::Timestamp(micros) | Scalar::TimestampNtz(micros)) => Some(micros),
        _ if *data_type == PrimitiveType::TimestampNtz => {
            let timestamp = NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f").ok()?;
            Some(timestamp.and_utc().timestamp_micros())
        }
        _ => None,
    }
}

/// The signed microsecond range exceeds chrono's calendar range. Parse the equivalent date
/// in a representative 400-year Gregorian cycle, then restore the cycle offset.
fn extended_timestamp(text: &str, data_type: &PrimitiveType) -> Option<i128> {
    let year_start = usize::from(text.starts_with(['+', '-']));
    let year_end = year_start + text[year_start..].find('-')?;
    let year: i64 = text[..year_end].parse().ok()?;
    let representative_year = 2000 + year.rem_euclid(400);
    let representative_text = format!("{representative_year}{}", &text[year_end..]);
    let representative = parse_timestamp(&representative_text, data_type)?;
    let cycles = (i128::from(year) - i128::from(representative_year)) / 400;
    let micros_per_cycle = 146_097_i128 * 86_400_000_000;
    Some(i128::from(representative) + cycles * micros_per_cycle)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;
    use url::Url;

    use super::*;
    use crate::actions::{Metadata, Protocol};
    use crate::schema::{MetadataValue, StructField, StructType};

    fn configuration(column_mapping: bool) -> TableConfiguration {
        let mapped = |name: &str, physical: &str, id: i64, data_type: DataType| {
            let field = StructField::nullable(name, data_type);
            if column_mapping {
                field.add_metadata([
                    ("delta.columnMapping.id", MetadataValue::Number(id)),
                    (
                        "delta.columnMapping.physicalName",
                        MetadataValue::String(physical.to_string()),
                    ),
                ])
            } else {
                field
            }
        };
        let schema = StructType::try_new([
            mapped("id", "col-1", 1, DataType::LONG),
            mapped("day", "col-2", 2, DataType::DATE),
            mapped(
                "s",
                "col-3",
                3,
                StructType::try_new([mapped("name", "col-4", 4, DataType::STRING)])
                    .unwrap()
                    .into(),
            ),
        ])
        .unwrap();
        let mut configuration = std::collections::HashMap::new();
        if column_mapping {
            configuration.insert("delta.columnMapping.mode".to_string(), "name".to_string());
            configuration.insert(
                "delta.columnMapping.maxColumnId".to_string(),
                "4".to_string(),
            );
        }
        let metadata =
            Metadata::try_new(None, None, Arc::new(schema), vec![], 0, configuration).unwrap();
        let protocol = if column_mapping {
            Protocol::try_new(2, 5, None::<Vec<String>>, None::<Vec<String>>).unwrap()
        } else {
            Protocol::try_new(1, 2, None::<Vec<String>>, None::<Vec<String>>).unwrap()
        };
        TableConfiguration::try_new(metadata, protocol, Url::parse("memory:///t/").unwrap(), 0)
            .unwrap()
    }

    fn columns() -> Vec<ColumnName> {
        vec![
            ColumnName::new(["id"]),
            ColumnName::new(["day"]),
            ColumnName::new(["s", "name"]),
        ]
    }

    #[rstest]
    fn decodes_named_columns_by_physical_name(#[values(false, true)] column_mapping: bool) {
        let decoder =
            StatsDecoder::for_columns(&configuration(column_mapping), &columns()).unwrap();
        let (id, day, s, name) = if column_mapping {
            ("col-1", "col-2", "col-3", "col-4")
        } else {
            ("id", "day", "s", "name")
        };
        let stats = serde_json::json!({
            "numRecords": 3,
            "minValues": {id: 1, day: "2024-01-02", s: {name: "a"}},
            "maxValues": {id: 9, day: "2024-03-04", s: {name: "z"}},
            "nullCount": {id: 0, day: 1, s: {name: 2}},
        })
        .to_string();
        let decoded = decoder.decode(&stats);
        assert_eq!(decoded.num_records, Some(3));
        assert_eq!(decoded.columns[0].min, Some(Scalar::Long(1)));
        assert_eq!(decoded.columns[0].max, Some(Scalar::Long(9)));
        assert!(matches!(decoded.columns[1].min, Some(Scalar::Date(_))));
        assert_eq!(decoded.columns[2].max, Some(Scalar::from("z")));
        assert_eq!(decoded.columns[2].null_count, Some(2));
    }

    #[test]
    fn each_statistic_is_absent_on_its_own() {
        let decoder = StatsDecoder::for_columns(&configuration(false), &columns()).unwrap();
        let stats = serde_json::json!({
            "minValues": {"id": "not a number", "day": "2024-01-02"},
            "maxValues": {"id": 9},
            "nullCount": {"day": "x"},
        })
        .to_string();
        let decoded = decoder.decode(&stats);
        assert_eq!(decoded.num_records, None);
        assert_eq!(decoded.columns[0].min, None);
        assert_eq!(decoded.columns[0].max, Some(Scalar::Long(9)));
        assert!(decoded.columns[1].min.is_some());
        assert_eq!(decoded.columns[1].null_count, None);
        assert_eq!(decoded.columns[2], ColumnStatistics::default());
    }

    #[test]
    fn string_bounds_preserve_empty_values() {
        let decoder =
            StatsDecoder::for_columns(&configuration(false), &[ColumnName::new(["s", "name"])])
                .unwrap();
        let decoded = decoder.decode(r#"{"numRecords":1,"minValues":{"s":{"name":""}},"maxValues":{"s":{"name":""}},"nullCount":{"s":{"name":0}}}"#);
        assert_eq!(decoded.columns[0].min, Some(Scalar::from("")));
        assert_eq!(decoded.columns[0].max, Some(Scalar::from("")));
    }

    #[rstest]
    #[case::timestamp(
        PrimitiveType::Timestamp,
        "2026-01-01T00:00:00.123Z",
        Scalar::Timestamp,
        1_767_225_600_123_000,
        1_767_225_600_124_000
    )]
    #[case::timestamp_ntz(
        PrimitiveType::TimestampNtz,
        "2026-01-01T00:00:00.123",
        Scalar::TimestampNtz,
        1_767_225_600_123_000,
        1_767_225_600_124_000
    )]
    #[case::timestamp_saturated(PrimitiveType::Timestamp, "+294247-01-10T04:00:54.775Z", Scalar::Timestamp, i64::MAX - 807, i64::MAX)]
    #[case::timestamp_ntz_saturated(PrimitiveType::TimestampNtz, "+294247-01-10T04:00:54.775", Scalar::TimestampNtz, i64::MAX - 807, i64::MAX)]
    #[case::timestamp_floored_minimum(PrimitiveType::Timestamp, "-290308-12-21T19:59:05.224Z", Scalar::Timestamp, i64::MIN, i64::MIN + 808)]
    #[case::timestamp_ntz_floored_minimum(PrimitiveType::TimestampNtz, "-290308-12-21T19:59:05.224", Scalar::TimestampNtz, i64::MIN, i64::MIN + 808)]
    fn timestamp_maximum_covers_submillisecond_rows(
        #[case] data_type: PrimitiveType,
        #[case] text: &str,
        #[case] timestamp: fn(i64) -> Scalar,
        #[case] min: i64,
        #[case] max: i64,
    ) {
        let decoder = StatsDecoder {
            columns: vec![DecodedColumn {
                physical_path: vec!["ts".into()],
                data_type,
            }],
        };
        let stats = serde_json::json!({
            "numRecords": 1,
            "minValues": {"ts": text},
            "maxValues": {"ts": text},
            "nullCount": {"ts": 0}
        });
        let decoded = decoder.decode(&stats.to_string());
        assert_eq!(decoded.columns[0].min, Some(timestamp(min)));
        assert_eq!(decoded.columns[0].max, Some(timestamp(max)));
    }

    #[test]
    fn malformed_signed_timestamp_year_is_unknown() {
        let decoder = StatsDecoder {
            columns: vec![DecodedColumn {
                physical_path: vec!["ts".into()],
                data_type: PrimitiveType::Timestamp,
            }],
        };
        let decoded = decoder.decode(r#"{"maxValues":{"ts":"--é-01-01T00:00:00Z"}}"#);
        assert_eq!(decoded.columns[0].max, None);
    }

    #[rstest]
    #[case(PrimitiveType::Byte, Scalar::Byte(12))]
    #[case(PrimitiveType::Short, Scalar::Short(12))]
    #[case(PrimitiveType::Integer, Scalar::Integer(12))]
    #[case(PrimitiveType::Long, Scalar::Long(12))]
    fn quoted_integer_bounds_are_unknown(#[case] data_type: PrimitiveType, #[case] valid: Scalar) {
        let decoder = StatsDecoder {
            columns: vec![DecodedColumn {
                physical_path: vec!["x".into()],
                data_type,
            }],
        };
        let decoded = decoder.decode(
            r#"{"numRecords":1,"minValues":{"x":"12"},"maxValues":{"x":"12"},"nullCount":{"x":0}}"#,
        );
        assert_eq!(decoded.columns[0].min, None);
        assert_eq!(decoded.columns[0].max, None);
        assert_eq!(decoded.columns[0].null_count, Some(0));

        let decoded =
            decoder.decode(r#"{"numRecords":1,"minValues":{"x":12},"maxValues":{"x":12}}"#);
        assert_eq!(decoded.columns[0].min.as_ref(), Some(&valid));
        assert_eq!(decoded.columns[0].max, Some(valid));
    }

    #[rstest]
    #[case::not_json("{")]
    #[case::not_an_object("[1]")]
    #[case::empty("")]
    fn malformed_text_yields_no_statistics(#[case] stats: &str) {
        let decoder = StatsDecoder::for_columns(&configuration(false), &columns()).unwrap();
        let decoded = decoder.decode(stats);
        assert_eq!(decoded.num_records, None);
        assert_eq!(decoded.columns.len(), 3);
        assert!(
            decoded
                .columns
                .iter()
                .all(|c| *c == ColumnStatistics::default())
        );
    }

    #[rstest]
    #[case::missing(ColumnName::new(["nope"]))]
    #[case::struct_column(ColumnName::new(["s"]))]
    #[case::through_a_primitive(ColumnName::new(["id", "x"]))]
    fn unknown_or_non_primitive_columns_are_refused(#[case] column: ColumnName) {
        assert!(StatsDecoder::for_columns(&configuration(false), &[column]).is_err());
    }
}
