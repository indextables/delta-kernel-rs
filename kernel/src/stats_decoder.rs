//! Tolerant decoding of named columns' statistics from an `add` action's `stats`, outside a scan.
//!
//! A scan reads statistics through its data-skipping schema, where a malformed value fails the
//! batch. Planners that need per-file bounds for a few columns (clustering, compaction, or key
//! ranges) want the opposite: a statistic that is absent or does not decode in the column's type
//! simply leaves that bound unknown. [`StatsDecoder`] decodes the [per-file statistics] of named
//! columns that way, each statistic on its own.
//!
//! [per-file statistics]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics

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
    /// The column's maximum value.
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
                    min: section("minValues", column).and_then(|v| scalar(v, &column.data_type)),
                    max: section("maxValues", column).and_then(|v| scalar(v, &column.data_type)),
                    null_count: section("nullCount", column).and_then(Value::as_i64),
                })
                .collect(),
        }
    }
}

/// Decodes one statistic in the column's type, or `None` if it does not decode.
fn scalar(value: &Value, data_type: &PrimitiveType) -> Option<Scalar> {
    let text = match value {
        Value::String(text) => text.clone(),
        Value::Number(number) => number.to_string(),
        Value::Bool(flag) => flag.to_string(),
        _ => return None,
    };
    let scalar = data_type.parse_scalar(&text).ok()?;
    (!scalar.is_null()).then_some(scalar)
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
