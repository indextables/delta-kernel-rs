//! Tolerant decoding of named columns' statistics from an `add` action's `stats`, outside a scan.
//!
//! A scan reads statistics through its data-skipping schema, where a malformed value fails the
//! batch. Planners that need per-file bounds for a few columns (clustering, compaction, or key
//! ranges) want the opposite: a statistic that is absent or does not decode in the column's type
//! simply leaves that bound unknown. [`StatsDecoder`] decodes the [per-file statistics] of named
//! columns that way, each statistic on its own.
//!
//! A statistic decodes only from the JSON type the per-file statistics use for its column's type,
//! as a typed stats schema reads it: a string for string, binary, date and timestamp columns, a
//! number for numeric and decimal columns, and a boolean for boolean columns. Any other JSON type
//! leaves it absent. A string column's statistic is its JSON string verbatim, the empty string
//! included. A decimal column's statistic is the JSON number's own token rescaled exactly to the
//! declared scale, and absent when it is not exact at that scale or exceeds the precision. A
//! `timestamp_ntz` statistic decodes from ISO-8601 text with a `T` separator, as Delta writers
//! record it, or with a space, each with optional fractional seconds and no offset.
//!
//! [per-file statistics]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics

use std::collections::HashMap;

use serde::de::{Deserializer, IgnoredAny, MapAccess, Visitor};
use serde_json::value::RawValue;

use crate::expressions::{ColumnName, Scalar};
use crate::schema::{DataType, DecimalType, PrimitiveType};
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
    /// The column's type when it is primitive; `None` for a struct, array or map column, which
    /// has a null count but no minimum or maximum.
    data_type: Option<PrimitiveType>,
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

/// One object's members, borrowed from the text.
type Members<'a> = HashMap<String, &'a RawValue>;

impl StatsDecoder {
    /// Creates a decoder for `columns`, logical column names of the table described by
    /// `table_configuration`. Statistics are looked up by each column's physical name. A column
    /// of a struct, array or map type is accepted: its minimum and maximum are always absent, and
    /// its null count decodes when the text records an integer for it.
    ///
    /// # Errors
    ///
    /// Returns an error if a column is not in the table's schema, or a path continues through a
    /// column that is not a struct.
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
                let last = column
                    .path()
                    .len()
                    .checked_sub(1)
                    .ok_or_else(|| KernelError::generic(format!("{column} names no column")))?;
                for (index, name) in column.path().iter().enumerate() {
                    let field = fields.field(name).ok_or_else(|| {
                        KernelError::missing_column(format!("{column} is not in the table schema"))
                    })?;
                    physical_path.push(field.physical_name(mode).to_string());
                    match field.data_type() {
                        _ if index == last => {
                            if let DataType::Primitive(primitive) = field.data_type() {
                                data_type = Some(primitive.clone());
                            }
                        }
                        DataType::Struct(nested) => fields = &**nested,
                        _ => {
                            return Err(KernelError::generic(format!(
                                "{column} continues through a column that is not a struct"
                            )));
                        }
                    }
                }
                Ok(DecodedColumn {
                    physical_path,
                    data_type,
                })
            })
            .collect::<KernelResult<_>>()?;
        Ok(Self { columns })
    }

    /// Decodes the last top-level `numRecords` member of one JSON statistics object.
    ///
    /// The count must be an unsigned 64-bit JSON integer. Malformed text or an absent or
    /// undecodable member yields `None`. Other values are checked for JSON syntax and skipped.
    // @spec CORE-DKE-KRN-022, CORE-TAIL-CNT-002
    pub fn decode_num_records(stats: &str) -> Option<u64> {
        // serde_json reports a non-object's type in its error and can copy a whole string.
        let stats = stats.trim_start_matches([' ', '\t', '\n', '\r']);
        if !stats.starts_with('{') {
            return None;
        }
        let mut decoder = serde_json::Deserializer::from_str(stats);
        let raw = decoder.deserialize_map(NumRecords).ok()?;
        decoder.end().ok()?;
        raw?.get().parse().ok()
    }

    /// Decodes `stats`, never failing: text that is not a JSON object yields no statistics.
    pub fn decode(&self, stats: &str) -> FileStatistics {
        let Some(top) = members(stats) else {
            return FileStatistics {
                num_records: None,
                columns: vec![ColumnStatistics::default(); self.columns.len()],
            };
        };
        let section = |name: &str| top.get(name).and_then(|raw| members(raw.get()));
        let (min, max, nulls) = (
            section("minValues"),
            section("maxValues"),
            section("nullCount"),
        );
        FileStatistics {
            num_records: top.get("numRecords").and_then(|raw| integer(raw)),
            columns: self
                .columns
                .iter()
                .map(|column| {
                    let bound = |section| {
                        let data_type = column.data_type.as_ref()?;
                        scalar(lookup(section, column)?, data_type)
                    };
                    ColumnStatistics {
                        min: bound(&min),
                        max: bound(&max),
                        null_count: lookup(&nulls, column).and_then(integer),
                    }
                })
                .collect(),
        }
    }
}

struct NumRecords;

impl<'de> Visitor<'de> for NumRecords {
    type Value = Option<&'de RawValue>;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a file statistics object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        #[derive(serde::Deserialize)]
        #[serde(field_identifier)]
        enum Field {
            #[serde(rename = "numRecords")]
            NumRecords,
            #[serde(other)]
            Other,
        }

        let mut count = None;
        while let Some(key) = map.next_key()? {
            match key {
                Field::NumRecords => count = Some(map.next_value()?),
                Field::Other => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(count)
    }
}

/// The value at `column`'s physical path in `section`, if the section and every step exist.
fn lookup<'a>(section: &Option<Members<'a>>, column: &DecodedColumn) -> Option<&'a RawValue> {
    let (first, rest) = column.physical_path.split_first()?;
    let mut value: &'a RawValue = section.as_ref()?.get(first)?;
    for segment in rest {
        value = members(value.get())?.get(segment).copied()?;
    }
    Some(value)
}

/// The members of `text` when it is a JSON object.
fn members(text: &str) -> Option<Members<'_>> {
    serde_json::from_str(text).ok()
}

/// A JSON integer that fits an `i64`.
fn integer(raw: &RawValue) -> Option<i64> {
    serde_json::from_str(raw.get()).ok()
}

/// Decodes one statistic in the column's type from the JSON type the per-file statistics use
/// for it, or `None` if it is another JSON type or does not decode.
fn scalar(raw: &RawValue, data_type: &PrimitiveType) -> Option<Scalar> {
    use PrimitiveType::*;
    let token = raw.get();
    let string = || serde_json::from_str::<std::string::String>(token).ok();
    let number = token
        .starts_with(|c: char| c == '-' || c.is_ascii_digit())
        .then_some(token);
    let scalar = match data_type {
        String => return string().map(Scalar::String),
        TimestampNtz => timestamp_ntz(&string()?)?,
        Binary | Date | Timestamp => data_type.parse_scalar(&string()?).ok()?,
        Boolean => match token {
            "true" => Scalar::Boolean(true),
            "false" => Scalar::Boolean(false),
            _ => return None,
        },
        Decimal(dtype) => return decimal(number?, *dtype),
        Byte | Short | Integer | Long | Float | Double => data_type.parse_scalar(number?).ok()?,
        _ => return None,
    };
    (!scalar.is_null()).then_some(scalar)
}

/// A `timestamp_ntz` statistic in either form the per-file statistics use: ISO-8601 with a `T`
/// separator, as Delta writers record it, or with a space, as a partition value is written; each
/// with optional fractional seconds and no offset.
fn timestamp_ntz(text: &str) -> Option<Scalar> {
    let spaced;
    let text = match text.split_at_checked(10) {
        Some((date, time)) if time.starts_with('T') => {
            spaced = format!("{date} {}", &time[1..]);
            spaced.as_str()
        }
        _ => text,
    };
    PrimitiveType::TimestampNtz.parse_scalar(text).ok()
}

/// A JSON number token, plain or in exponent form, rescaled exactly to `dtype`'s scale; `None`
/// when the value is not exact at that scale or has more digits than the precision.
fn decimal(token: &str, dtype: DecimalType) -> Option<Scalar> {
    let (negative, unsigned) = match token.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, token),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], unsigned[at + 1..].parse::<i64>().ok()?),
        None => (unsigned, 0),
    };
    let (int_part, frac_part) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all_digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if int_part.is_empty() || !all_digits(int_part) || !all_digits(frac_part) {
        return None;
    }
    // The value is digits × 10^-(token scale); rescale it to the target scale.
    let digits = format!("{int_part}{frac_part}");
    let token_scale = (frac_part.len() as i64).checked_sub(exponent)?;
    let target = i64::from(dtype.scale());
    if token_scale >= target {
        // Dropping digits is exact only when every dropped digit is zero.
        let drop = usize::try_from(token_scale - target).ok()?;
        let keep = digits.len().saturating_sub(drop);
        let (kept, dropped) = digits.split_at(keep);
        if !dropped.bytes().all(|b| b == b'0') {
            return None;
        }
        unscaled(kept, negative, dtype)
    } else {
        // Leading zeros carry no precision; bound the appended zeros by the precision first.
        let zeros = target - token_scale;
        let significant = digits.trim_start_matches('0').len() as i64;
        if significant > 0 && significant + zeros > i64::from(dtype.precision()) {
            return None;
        }
        let zeros = if significant == 0 { 0 } else { zeros as usize };
        unscaled(&format!("{digits}{}", "0".repeat(zeros)), negative, dtype)
    }
}

/// The decimal whose unscaled value is `digits`, within `dtype`'s precision.
fn unscaled(digits: &str, negative: bool, dtype: DecimalType) -> Option<Scalar> {
    let digits = digits.trim_start_matches('0');
    if digits.len() > usize::from(dtype.precision()) {
        return None;
    }
    let value: i128 = if digits.is_empty() {
        0
    } else {
        digits.parse().ok()?
    };
    Scalar::decimal(
        if negative { -value } else { value },
        dtype.precision(),
        dtype.scale(),
    )
    .ok()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;
    use url::Url;

    use super::*;

    // @spec CORE-DKE-KRN-022, CORE-TAIL-CNT-002
    #[test]
    fn selective_row_count_checks_the_whole_object() {
        for (stats, expected) in [
            (r#"{"minValues":{"numRecords":99},"numRecords":0}"#, Some(0)),
            (r#"{"numRecords":18446744073709551615}"#, Some(u64::MAX)),
            (r#"{"numRecords":1,"num\u0052ecords":2}"#, Some(2)),
            (r#"{"numRecords":1,"numRecords":false}"#, None),
            (r#"{"numRecords":1,"ignored":[1,]}"#, None),
            (r#"{"numRecords":1} {}"#, None),
            (r#"[{"numRecords":1}]"#, None),
            (r#"{"maxValues":{"numRecords":99}}"#, None),
            (r#"{"numRecords":-1}"#, None),
            (r#"{"numRecords":1.0}"#, None),
            (r#"{"numRecords":1e0}"#, None),
            (r#"{"numRecords":"1"}"#, None),
            (r#"{"numRecords":null}"#, None),
            (r#"{"numRecords":18446744073709551616}"#, None),
        ] {
            assert_eq!(StatsDecoder::decode_num_records(stats), expected, "{stats}");
        }
    }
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
    #[case::through_a_primitive(ColumnName::new(["id", "x"]))]
    #[case::empty(ColumnName::new(Vec::<String>::new()))]
    fn unknown_columns_and_paths_through_a_primitive_are_refused(#[case] column: ColumnName) {
        assert!(StatsDecoder::for_columns(&configuration(false), &[column]).is_err());
    }

    fn typed_configuration() -> TableConfiguration {
        let schema = StructType::try_new([
            StructField::nullable("str", DataType::STRING),
            StructField::nullable("dec", DataType::decimal(10, 2).unwrap()),
            StructField::nullable("flag", DataType::BOOLEAN),
            StructField::nullable("day", DataType::DATE),
            StructField::nullable("n", DataType::INTEGER),
            StructField::nullable(
                "items",
                crate::schema::ArrayType::new(DataType::STRING, true),
            ),
            StructField::nullable(
                "s",
                StructType::try_new([StructField::nullable("name", DataType::STRING)]).unwrap(),
            ),
        ])
        .unwrap();
        let metadata = Metadata::try_new(
            None,
            None,
            Arc::new(schema),
            vec![],
            0,
            std::collections::HashMap::new(),
        )
        .unwrap();
        let protocol = Protocol::try_new(1, 2, None::<Vec<String>>, None::<Vec<String>>).unwrap();
        TableConfiguration::try_new(metadata, protocol, Url::parse("memory:///t/").unwrap(), 0)
            .unwrap()
    }

    fn decode_one(column: &str, stats: serde_json::Value) -> ColumnStatistics {
        let decoder =
            StatsDecoder::for_columns(&typed_configuration(), &[ColumnName::new([column])])
                .unwrap();
        decoder.decode(&stats.to_string()).columns.remove(0)
    }

    #[test]
    fn a_statistic_decodes_only_from_its_columns_json_type() {
        let s = decode_one(
            "str",
            serde_json::json!({"minValues": {"str": 17}, "maxValues": {"str": "z"}}),
        );
        assert_eq!((s.min, s.max), (None, Some(Scalar::from("z"))));
        let s = decode_one(
            "n",
            serde_json::json!({"minValues": {"n": "1"}, "maxValues": {"n": 9}}),
        );
        assert_eq!((s.min, s.max), (None, Some(Scalar::Integer(9))));
        let s = decode_one(
            "flag",
            serde_json::json!({"minValues": {"flag": "false"}, "maxValues": {"flag": true}}),
        );
        assert_eq!((s.min, s.max), (None, Some(Scalar::Boolean(true))));
        let s = decode_one(
            "day",
            serde_json::json!({"minValues": {"day": 19000}, "maxValues": {"day": "2024-01-02"}}),
        );
        assert!(s.min.is_none() && matches!(s.max, Some(Scalar::Date(_))));
        let s = decode_one(
            "dec",
            serde_json::json!({"minValues": {"dec": "1.00"}, "nullCount": {"dec": "0"}}),
        );
        assert_eq!(s, ColumnStatistics::default());
    }

    #[test]
    fn a_string_statistic_is_its_text_verbatim_the_empty_string_included() {
        let decoder =
            StatsDecoder::for_columns(&typed_configuration(), &[ColumnName::new(["str"])]).unwrap();
        let decoded = decoder.decode(r#"{"minValues":{"str":""},"maxValues":{"str":" a\u00e9 "}}"#);
        assert_eq!(decoded.columns[0].min, Some(Scalar::from("")));
        assert_eq!(decoded.columns[0].max, Some(Scalar::from(" a\u{e9} ")));
    }

    #[rstest]
    #[case::integer("1", Some(100))]
    #[case::exponent("1e0", Some(100))]
    #[case::upper_exponent("1E+1", Some(1000))]
    #[case::declared_scale("1.25", Some(125))]
    #[case::trailing_zeros("1.2500", Some(125))]
    #[case::negative_exponent("125e-2", Some(125))]
    #[case::negative("-0.5", Some(-50))]
    #[case::zero("0e-40", Some(0))]
    #[case::inexact("1.001", None)]
    #[case::inexact_exponent("1e-3", None)]
    #[case::over_precision("123456789", None)]
    #[case::huge_exponent("1e999999999", None)]
    #[case::at_precision("99999999.99", Some(9_999_999_999))]
    fn a_decimal_statistic_is_its_number_rescaled_exactly(
        #[case] token: &str,
        #[case] unscaled: Option<i128>,
    ) {
        let decoder =
            StatsDecoder::for_columns(&typed_configuration(), &[ColumnName::new(["dec"])]).unwrap();
        let decoded = decoder.decode(&format!(r#"{{"minValues":{{"dec":{token}}}}}"#));
        let expected = unscaled.map(|u| Scalar::decimal(u, 10, 2).unwrap());
        assert_eq!(decoded.columns[0].min, expected, "{token}");
    }

    #[test]
    fn a_column_that_is_not_primitive_has_a_null_count_and_no_bounds() {
        let decoder = StatsDecoder::for_columns(
            &typed_configuration(),
            &[ColumnName::new(["items"]), ColumnName::new(["s"])],
        )
        .unwrap();
        let decoded = decoder.decode(
            &serde_json::json!({
                "numRecords": 5,
                "minValues": {"items": "a", "s": {"name": "a"}},
                "nullCount": {"items": 2, "s": {"name": 1}},
            })
            .to_string(),
        );
        assert_eq!(decoded.num_records, Some(5));
        let expected = ColumnStatistics {
            null_count: Some(2),
            ..Default::default()
        };
        assert_eq!(decoded.columns[0], expected);
        assert_eq!(decoded.columns[1], ColumnStatistics::default());
    }
    #[rstest]
    #[case::iso("2024-01-01T00:00:00", Some(1_704_067_200_000_000))]
    #[case::iso_millis("2024-01-01T00:00:00.123", Some(1_704_067_200_123_000))]
    #[case::iso_micros("1969-12-31T23:59:59.999999", Some(-1))]
    #[case::space("2024-01-01 00:00:00", Some(1_704_067_200_000_000))]
    #[case::space_millis("2024-01-01 00:00:00.5", Some(1_704_067_200_500_000))]
    #[case::offset("2024-01-01T00:00:00Z", None)]
    #[case::numeric_offset("2024-01-01T00:00:00+00:00", None)]
    #[case::date_only("2024-01-01", None)]
    #[case::not_a_time("2024-01-01Tnoon", None)]
    fn a_timestamp_ntz_statistic_decodes_from_the_iso_and_the_space_form(
        #[case] text: &str,
        #[case] micros: Option<i64>,
    ) {
        let schema =
            StructType::try_new([StructField::nullable("ts", DataType::TIMESTAMP_NTZ)]).unwrap();
        let metadata = Metadata::try_new(
            None,
            None,
            Arc::new(schema),
            vec![],
            0,
            std::collections::HashMap::new(),
        )
        .unwrap();
        let protocol =
            Protocol::try_new(3, 7, Some(["timestampNtz"]), Some(["timestampNtz"])).unwrap();
        let configuration =
            TableConfiguration::try_new(metadata, protocol, Url::parse("memory:///t/").unwrap(), 0)
                .unwrap();
        let decoder =
            StatsDecoder::for_columns(&configuration, &[ColumnName::new(["ts"])]).unwrap();
        let decoded = decoder.decode(
            &serde_json::json!({"minValues": {"ts": text}, "maxValues": {"ts": 0}}).to_string(),
        );
        assert_eq!(
            decoded.columns[0].min,
            micros.map(Scalar::TimestampNtz),
            "{text}"
        );
        assert_eq!(decoded.columns[0].max, None);
    }
}
