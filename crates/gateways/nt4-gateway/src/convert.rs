//! A value here as an NT4 value, and back. The field's type and the NT4 type string decide;
//! a pair that does not go together is refused, never guessed at.

use orion_msg_topics::FieldType;
use orion_nt4::Value as Nt;
use orion_nt4::value as nt;
use orion_values::Value;

/// A payload of type `ty`, as a value of the NT4 type `nt_type`. `None` if the payload is
/// not what its type says, or the two types do not go together.
///
/// | Here | NT4 |
/// | --- | --- |
/// | `Bool` | `boolean` |
/// | `Int` | `int`, `double`, `float` |
/// | `Float` | `double`, `float` |
/// | `Text` | `string`, `json`, `string[]` (RFC 8259 JSON array of strings, e.g. `["a","b"]`) |
/// | `Bytes`, `Structured` | `raw` and every type that is bytes: `struct:…`, `proto:…`, `msgpack`, `protobuf` |
/// | `FloatArray` | `double[]`, `float[]` |
/// | `IntArray` | `int[]` |
#[must_use]
pub fn to_nt4(ty: FieldType, payload: &[u8], nt_type: &str) -> Option<Nt> {
    let id = orion_nt4::type_id_for_name(nt_type)?;
    to_nt4_id(ty, payload, id)
}

/// As [`to_nt4`], using a pre-resolved NT4 binary type id to avoid per-sample string matching.
#[must_use]
pub fn to_nt4_id(ty: FieldType, payload: &[u8], id: u8) -> Option<Nt> {
    Some(match (Value::read(ty, payload).ok()?, id) {
        (Value::Bool(value), nt::BOOLEAN) => Nt::Boolean(value),
        (Value::Int(value), nt::INT) => Nt::Int(value),
        (Value::Int(value), nt::DOUBLE) => Nt::Double(value as f64),
        (Value::Int(value), nt::FLOAT) => Nt::Float(value as f32),
        (Value::Float(value), nt::DOUBLE) => Nt::Double(value),
        (Value::Float(value), nt::FLOAT) => Nt::Float(value as f32),
        (Value::Text(value), nt::STRING) => Nt::String(value.to_owned()),
        (Value::Text(value), nt::STRING_ARRAY) => Nt::StringArray(parse_string_array(value)?),
        (Value::Bytes(value) | Value::Structured(value), nt::RAW) => Nt::Raw(value.to_vec()),
        (Value::FloatArray(values), nt::DOUBLE_ARRAY) => Nt::DoubleArray(values.iter().collect()),
        (Value::FloatArray(values), nt::FLOAT_ARRAY) => {
            Nt::FloatArray(values.iter().map(|value| value as f32).collect())
        }
        (Value::IntArray(values), nt::INT_ARRAY) => Nt::IntArray(values.iter().collect()),
        _ => return None,
    })
}

/// An NT4 value as the payload of a field of type `ty`, written to `out`, which is cleared
/// first. `None` if the value is not one that type takes. A client may write a number of
/// another width than the mapping names; a whole number is not taken for a fraction's place
/// the other way round.
///
/// | NT4 value | Here |
/// | --- | --- |
/// | boolean | `Bool` |
/// | int | `Int`, `Float` |
/// | double, float | `Float` |
/// | string | `Text` |
/// | string[] | `Text` (compact JSON array of strings, e.g. `["a","b"]`) |
/// | raw | `Bytes` |
/// | double[], float[] | `FloatArray` |
/// | int[] | `IntArray` |
#[must_use]
pub fn from_nt4(value: &Nt, ty: FieldType, out: &mut Vec<u8>) -> Option<()> {
    out.clear();
    match (value, ty) {
        (Nt::Boolean(value), FieldType::Bool) => out.push(u8::from(*value)),
        (Nt::Int(value), FieldType::Int) => out.extend_from_slice(&value.to_le_bytes()),
        (Nt::Int(value), FieldType::Float) => out.extend_from_slice(&(*value as f64).to_le_bytes()),
        (Nt::Double(value), FieldType::Float) => out.extend_from_slice(&value.to_le_bytes()),
        (Nt::Float(value), FieldType::Float) => {
            out.extend_from_slice(&f64::from(*value).to_le_bytes());
        }
        (Nt::String(value), FieldType::Text) => out.extend_from_slice(value.as_bytes()),
        (Nt::StringArray(values), FieldType::Text) => write_string_array(values, out),
        (Nt::Raw(value), FieldType::Bytes) => out.extend_from_slice(value),
        (Nt::DoubleArray(values), FieldType::FloatArray) => {
            out.reserve(values.len() * 8);
            values
                .iter()
                .for_each(|value| out.extend_from_slice(&value.to_le_bytes()));
        }
        (Nt::FloatArray(values), FieldType::FloatArray) => {
            out.reserve(values.len() * 8);
            values
                .iter()
                .for_each(|value| out.extend_from_slice(&f64::from(*value).to_le_bytes()));
        }
        (Nt::IntArray(values), FieldType::IntArray) => {
            out.reserve(values.len() * 8);
            values
                .iter()
                .for_each(|value| out.extend_from_slice(&value.to_le_bytes()));
        }
        _ => return None,
    }
    Some(())
}

/// Writes `values` as a compact RFC 8259 JSON array of strings (`["a","b"]`).
fn write_string_array(values: &[String], out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'[');
    for (index, item) in values.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        out.push(b'"');
        for byte in item.bytes() {
            match byte {
                b'"' => out.extend_from_slice(b"\\\""),
                b'\\' => out.extend_from_slice(b"\\\\"),
                0x08 => out.extend_from_slice(b"\\b"),
                0x0C => out.extend_from_slice(b"\\f"),
                b'\n' => out.extend_from_slice(b"\\n"),
                b'\r' => out.extend_from_slice(b"\\r"),
                b'\t' => out.extend_from_slice(b"\\t"),
                b if b < 0x20 => {
                    out.extend_from_slice(&[
                        b'\\',
                        b'u',
                        b'0',
                        b'0',
                        HEX[usize::from(b >> 4)],
                        HEX[usize::from(b & 0x0F)],
                    ]);
                }
                b => out.push(b),
            }
        }
        out.push(b'"');
    }
    out.push(b']');
}

/// Parses an RFC 8259 JSON array of strings (`["a","b"]`).
fn parse_string_array(text: &str) -> Option<Vec<String>> {
    let mut rest = trim_json_ws(text);
    rest = rest.strip_prefix('[')?;
    rest = trim_json_ws(rest);
    let mut items = Vec::new();
    if let Some(after) = rest.strip_prefix(']') {
        return trim_json_ws(after).is_empty().then_some(items);
    }
    loop {
        let (item, after) = parse_json_string(rest)?;
        items.push(item);
        rest = trim_json_ws(after);
        if let Some(after) = rest.strip_prefix(',') {
            rest = trim_json_ws(after);
        } else {
            let after = rest.strip_prefix(']')?;
            return trim_json_ws(after).is_empty().then_some(items);
        }
    }
}

fn trim_json_ws(text: &str) -> &str {
    text.trim_start_matches([' ', '\t', '\r', '\n'])
}

fn parse_hex4(bytes: &[u8]) -> Option<u16> {
    let hex = bytes.get(..4)?;
    let mut value = 0_u16;
    for &b in hex {
        let digit = match b {
            b'0'..=b'9' => u16::from(b - b'0'),
            b'a'..=b'f' => u16::from(b - b'a' + 10),
            b'A'..=b'F' => u16::from(b - b'A' + 10),
            _ => return None,
        };
        value = (value << 4) | digit;
    }
    Some(value)
}

fn parse_json_string(text: &str) -> Option<(String, &str)> {
    let bytes = text.as_bytes();
    if *bytes.first()? != b'"' {
        return None;
    }
    let mut i = 1;
    let mut out = String::new();
    let mut chunk_start = 1;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                out.push_str(&text[chunk_start..i]);
                return Some((out, &text[i + 1..]));
            }
            b'\\' => {
                out.push_str(&text[chunk_start..i]);
                i += 1;
                let esc = *bytes.get(i)?;
                i += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{0008}'),
                    b'f' => out.push('\u{000C}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        let code = parse_hex4(bytes.get(i..)?)?;
                        i += 4;
                        let ch = if (0xD800..=0xDBFF).contains(&code) {
                            if bytes.get(i..i + 2) != Some(b"\\u") {
                                return None;
                            }
                            let low = parse_hex4(bytes.get(i + 2..)?)?;
                            if !(0xDC00..=0xDFFF).contains(&low) {
                                return None;
                            }
                            i += 6;
                            let combined = 0x1_0000
                                + ((u32::from(code) - 0xD800) << 10)
                                + (u32::from(low) - 0xDC00);
                            char::from_u32(combined)?
                        } else if (0xDC00..=0xDFFF).contains(&code) {
                            return None;
                        } else {
                            char::from_u32(u32::from(code))?
                        };
                        out.push(ch);
                    }
                    _ => return None,
                }
                chunk_start = i;
            }
            b if b < 0x20 => return None,
            _ => i += 1,
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_pair_that_goes_together_goes_there_and_back() {
        let floats: Vec<u8> = [1.5_f64, -2.0]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        let ints: Vec<u8> = [7_i64, -9].iter().flat_map(|v| v.to_le_bytes()).collect();
        let cases: [(FieldType, &[u8], &str, Nt); 10] = [
            (FieldType::Bool, &[1], "boolean", Nt::Boolean(true)),
            (FieldType::Int, &(-5_i64).to_le_bytes(), "int", Nt::Int(-5)),
            (
                FieldType::Float,
                &2.25_f64.to_le_bytes(),
                "double",
                Nt::Double(2.25),
            ),
            (
                FieldType::Float,
                &2.25_f64.to_le_bytes(),
                "float",
                Nt::Float(2.25),
            ),
            (
                FieldType::Text,
                "héllo".as_bytes(),
                "string",
                Nt::String("héllo".into()),
            ),
            (
                FieldType::Text,
                br#"["mjpg:http://10.0.0.2:1181/?action=stream","mjpg:http://10.0.0.2:1182/?action=stream"]"#,
                "string[]",
                Nt::StringArray(vec![
                    "mjpg:http://10.0.0.2:1181/?action=stream".into(),
                    "mjpg:http://10.0.0.2:1182/?action=stream".into(),
                ]),
            ),
            (
                FieldType::Bytes,
                &[1, 2, 3],
                "struct:Pose2d",
                Nt::Raw(vec![1, 2, 3]),
            ),
            (
                FieldType::FloatArray,
                &floats,
                "double[]",
                Nt::DoubleArray(vec![1.5, -2.0]),
            ),
            (
                FieldType::FloatArray,
                &floats,
                "float[]",
                Nt::FloatArray(vec![1.5, -2.0]),
            ),
            (
                FieldType::IntArray,
                &ints,
                "int[]",
                Nt::IntArray(vec![7, -9]),
            ),
        ];
        let mut back = Vec::new();
        for (ty, payload, nt_type, value) in cases {
            assert_eq!(
                to_nt4(ty, payload, nt_type),
                Some(value.clone()),
                "{nt_type}"
            );
            assert_eq!(from_nt4(&value, ty, &mut back), Some(()), "{nt_type}");
            assert_eq!(back, payload, "{nt_type}");
        }
        // A whole number may be shown as a fraction, and a structured value is its bytes.
        assert_eq!(
            to_nt4(FieldType::Int, &3_i64.to_le_bytes(), "double"),
            Some(Nt::Double(3.0))
        );
        assert_eq!(
            to_nt4(FieldType::Structured, &[9, 9], "raw"),
            Some(Nt::Raw(vec![9, 9]))
        );
        assert_eq!(from_nt4(&Nt::Int(4), FieldType::Float, &mut back), Some(()));
        assert_eq!(back, 4.0_f64.to_le_bytes());
    }

    #[test]
    fn what_does_not_go_together_is_refused() {
        let mut out = Vec::new();
        // The types do not match.
        assert_eq!(
            to_nt4(FieldType::Float, &1.0_f64.to_le_bytes(), "int"),
            None
        );
        assert_eq!(to_nt4(FieldType::Text, b"x", "double"), None);
        assert_eq!(to_nt4(FieldType::Bool, &[1], "boolean[]"), None);
        assert_eq!(to_nt4(FieldType::Buffers, &[0; 8], "raw"), None);
        // The payload is not what its type says.
        assert_eq!(to_nt4(FieldType::Float, &[0; 7], "double"), None);
        assert_eq!(to_nt4(FieldType::Bool, &[2], "boolean"), None);
        assert_eq!(to_nt4(FieldType::Text, &[0xFF], "string"), None);
        // Not an NT4 type at all.
        assert_eq!(
            to_nt4(FieldType::Float, &1.0_f64.to_le_bytes(), "number"),
            None
        );
        // A fraction is not taken for a whole number, and so on.
        assert_eq!(from_nt4(&Nt::Double(1.5), FieldType::Int, &mut out), None);
        assert_eq!(
            from_nt4(&Nt::String("x".into()), FieldType::Bytes, &mut out),
            None
        );
        assert_eq!(
            from_nt4(&Nt::BooleanArray(vec![true]), FieldType::Bool, &mut out),
            None
        );
        assert_eq!(
            from_nt4(&Nt::StringArray(vec![]), FieldType::Bytes, &mut out),
            None
        );
        // Malformed JSON string arrays are refused cleanly.
        for bad in [
            "",
            "not-json",
            "\"scalar\"",
            "[\"trailing\",]",
            "[1]",
            "[null]",
            "[] extra",
            "[\"unterminated",
            "[\"a\nb\"]",
            "[\"\\uD800\"]",
            "[\"\\uDC00\"]",
            "[\"\\uD83D\\u0041\"]",
            "[\"\\x20\"]",
        ] {
            assert_eq!(
                to_nt4(FieldType::Text, bad.as_bytes(), "string[]"),
                None,
                "should refuse {bad:?}"
            );
        }
    }

    #[test]
    fn string_array_json_codec_is_lossless_across_edge_cases() {
        let mut out = Vec::new();
        for items in [
            vec![],
            vec![String::new()],
            vec![String::new(), String::new()],
            vec![
                "a\"b".into(),
                "c\\d".into(),
                "line\n\r\t\x08\x0c\x00end".into(),
            ],
            vec!["héllo".into(), "🚀".into(), "a,b[c]".into()],
        ] {
            let nt_val = Nt::StringArray(items.clone());
            assert_eq!(from_nt4(&nt_val, FieldType::Text, &mut out), Some(()));
            assert_eq!(to_nt4(FieldType::Text, &out, "string[]"), Some(nt_val));
        }
        // Whitespace, `\/`, and `\uXXXX` (including UTF-16 surrogate pairs) decode cleanly.
        let encoded = br#" [ "a\/b" , "\u0041\uD83D\uDE80" ] "#;
        assert_eq!(
            to_nt4(FieldType::Text, encoded, "string[]"),
            Some(Nt::StringArray(vec!["a/b".into(), "A🚀".into()]))
        );
    }
}
