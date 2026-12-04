//! MageML's message with metadata, `{"data": ..., "metadata": {...}}`, which its sinks take
//! apart, each in its own way: Kafka, RabbitMQ and object storage write `data` (the whole
//! message when it has none), IBM MQ when it has both, the table sinks (PostgreSQL, MySQL,
//! SQL Server, ClickHouse) a message of exactly those two fields as `data`'s columns with the
//! metadata in a `metadata` column, and the lake tables (Delta Lake, Iceberg) its `data`.
//!
//! Only messages that mention `"data"` or `"metadata"` are parsed, their top level alone,
//! with the values left as their JSON text; others cost a byte scan.

use std::borrow::Cow;
use std::collections::BTreeMap;

use serde_json::value::RawValue;

/// A message's top-level fields when it is an object with `data` or `metadata`.
pub struct MageMessage<'a> {
    whole: &'a [u8],
    fields: BTreeMap<String, &'a RawValue>,
}

impl<'a> MageMessage<'a> {
    /// None for anything but a JSON object with a `data` or `metadata` field.
    pub fn parse(message: &'a [u8]) -> Option<MageMessage<'a>> {
        if memchr::memmem::find(message, b"\"data\"").is_none()
            && memchr::memmem::find(message, b"\"metadata\"").is_none()
        {
            return None;
        }
        let fields: BTreeMap<String, &'a RawValue> = serde_json::from_slice(message).ok()?;
        (fields.contains_key("data") || fields.contains_key("metadata")).then_some(MageMessage {
            whole: message,
            fields,
        })
    }

    pub fn data(&self) -> Option<&'a RawValue> {
        self.fields.get("data").copied()
    }

    pub fn metadata(&self) -> Option<&'a RawValue> {
        self.fields.get("metadata").copied()
    }

    /// `metadata` as JSON, when it is an object.
    pub fn metadata_object(&self) -> Option<serde_json::Map<String, serde_json::Value>> {
        serde_json::from_str(self.metadata()?.get()).ok()
    }

    /// Exactly `data` and `metadata`, the table sinks' test (`set(message) == {"data",
    /// "metadata"}`).
    pub fn is_exact(&self) -> bool {
        self.fields.len() == 2 && self.data().is_some() && self.metadata().is_some()
    }

    /// `message.get('data', message)`: what Kafka, RabbitMQ and object storage write.
    pub fn data_or_whole(&self) -> &'a [u8] {
        self.data().map_or(self.whole, |data| data.get().as_bytes())
    }
}

/// `message.get('data', message)` for a message that may not be MageML's: the bytes to write.
pub fn data_or_whole(message: &[u8]) -> &[u8] {
    MageMessage::parse(message).map_or(message, |m| m.data_or_whole())
}

/// A table sink's row: for a message of exactly `data` and `metadata`, `data`'s fields in
/// their order with the metadata as a last `metadata` field (`dict(data or {},
/// metadata=metadata)`, which replaces a `metadata` field of data in its place); any other
/// message as it is. A `data` that is neither an object nor null leaves the message as it is.
pub fn table_row(message: &[u8]) -> Cow<'_, [u8]> {
    let Some(parsed) = MageMessage::parse(message).filter(MageMessage::is_exact) else {
        return Cow::Borrowed(message);
    };
    let data = parsed.data().expect("exact").get();
    let metadata = parsed.metadata().expect("exact");
    let mut fields = match data.trim() {
        "null" => Vec::new(),
        _ => match serde_json::from_str::<Ordered<'_>>(data) {
            Ok(Ordered(fields)) => fields,
            Err(_) => return Cow::Borrowed(message),
        },
    };
    match fields.iter_mut().find(|(name, _)| name == "metadata") {
        Some(field) => field.1 = metadata,
        None => fields.push(("metadata".into(), metadata)),
    }
    let mut out = Vec::with_capacity(message.len());
    out.push(b'{');
    for (index, (name, value)) in fields.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        out.extend_from_slice(serde_json::to_string(name).expect("text").as_bytes());
        out.push(b':');
        out.extend_from_slice(value.get().as_bytes());
    }
    out.push(b'}');
    Cow::Owned(out)
}

/// [`table_row`] of an owned message: the same bytes, moved, when it is not MageML's.
pub fn into_table_row(message: Vec<u8>) -> Vec<u8> {
    match table_row(&message) {
        Cow::Borrowed(_) => message,
        Cow::Owned(row) => row,
    }
}

/// The lake table sinks' row (Delta Lake, Iceberg; MageML's `object_rows`): `data` of a
/// message of exactly `data` and `metadata`, without the metadata; others as they are.
pub fn into_lake_row(message: Vec<u8>) -> Vec<u8> {
    match MageMessage::parse(&message).filter(MageMessage::is_exact) {
        Some(parsed) => parsed.data_or_whole().to_vec(),
        None => message,
    }
}

/// A JSON object's fields in their order, their values as JSON text.
struct Ordered<'a>(Vec<(String, &'a RawValue)>);

impl<'de: 'a, 'a> serde::Deserialize<'de> for Ordered<'a> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields<'a>(std::marker::PhantomData<&'a ()>);
        impl<'de: 'a, 'a> serde::de::Visitor<'de> for Fields<'a> {
            type Value = Ordered<'a>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                mut map: M,
            ) -> Result<Self::Value, M::Error> {
                let mut fields = Vec::new();
                while let Some((name, value)) = map.next_entry::<String, &'de RawValue>()? {
                    fields.push((name, value));
                }
                Ok(Ordered(fields))
            }
        }
        deserializer.deserialize_map(Fields(std::marker::PhantomData))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_parts_of_a_message() {
        let m = MageMessage::parse(br#"{"data": {"n": 1}, "metadata": {"key": "k"}}"#).unwrap();
        assert!(m.is_exact());
        assert_eq!(m.data_or_whole(), br#"{"n": 1}"#);
        assert_eq!(m.metadata_object().unwrap()["key"], "k");

        let message = br#"{"n": 1, "metadata": {"key": "k"}}"#;
        let m = MageMessage::parse(message).unwrap();
        assert!(!m.is_exact());
        assert_eq!(m.data_or_whole(), message);

        for other in [
            &br#"{"n": 1}"#[..],
            br#"[{"data": 1}]"#,
            br#"{"nested": {"data": 1}}"#,
            b"text with \"data\"",
        ] {
            assert!(MageMessage::parse(other).is_none());
            assert_eq!(data_or_whole(other), other);
        }
    }

    #[test]
    fn a_table_row_has_the_data_and_a_metadata_column() {
        let row = table_row(br#"{"metadata": {"offset": 7}, "data": {"id": 1, "name": "a"}}"#);
        assert_eq!(&row[..], br#"{"id":1,"name":"a","metadata":{"offset": 7}}"#);
        // Data's own metadata field is replaced, in its place.
        let row = table_row(br#"{"data": {"metadata": 1, "id": 2}, "metadata": {"o": 1}}"#);
        assert_eq!(&row[..], br#"{"metadata":{"o": 1},"id":2}"#);
        // Fields keep their order (a new table's columns are made in it).
        let row = table_row(br#"{"data": {"z": 1, "a": 2}, "metadata": {}}"#);
        assert_eq!(&row[..], br#"{"z":1,"a":2,"metadata":{}}"#);
        // Null data is an empty row with its metadata.
        assert_eq!(
            &table_row(br#"{"data": null, "metadata": {"o": 1}}"#)[..],
            br#"{"metadata":{"o": 1}}"#
        );
        // Not exactly data and metadata, or data that is not an object: as it is.
        assert_eq!(
            into_lake_row(br#"{"data": {"id": 1}, "metadata": {"o": 1}}"#.to_vec()),
            br#"{"id": 1}"#
        );
        for message in [
            &br#"{"data": {"id": 1}}"#[..],
            br#"{"data": {"id": 1}, "metadata": {}, "id": 3}"#,
            br#"{"data": [1], "metadata": {}}"#,
            br#"{"id": 1}"#,
        ] {
            assert_eq!(&table_row(message)[..], message);
        }
    }
}
