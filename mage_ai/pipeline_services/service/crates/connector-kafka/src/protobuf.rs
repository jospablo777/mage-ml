//! Protobuf messages (the message's bytes alone, as Mage's Kafka source reads them with
//! `ParseFromString`), decoded to the JSON blocks get with the message's descriptor.
//!
//! The export takes the descriptor from the class named by Mage's `schema_classpath`: the
//! `FileDescriptorSet` of its file and the files it imports, base64, and the message's full
//! name. Values become JSON as `MessageToDict` writes them with its defaults: lowerCamelCase
//! field names, 64-bit integers as strings, enums by name, bytes base64, fields left at
//! their default value out, and well-known types (Timestamp, Duration, Struct, wrappers,
//! Any) in their proto3 JSON form.

use base64::Engine as _;
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, SerializeOptions};

pub struct ProtobufDecoder {
    message: MessageDescriptor,
    options: SerializeOptions,
}

impl ProtobufDecoder {
    /// From the base64 `FileDescriptorSet` and the message's full name (`package.Message`).
    pub fn new(descriptor_set: &str, message: &str) -> Result<ProtobufDecoder, String> {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(descriptor_set.trim())
            .map_err(|e| format!("descriptor_set is not base64: {e}"))?;
        let pool = DescriptorPool::decode(bytes.as_slice())
            .map_err(|e| format!("descriptor_set is not a FileDescriptorSet: {e}"))?;
        let message = pool
            .get_message_by_name(message)
            .ok_or_else(|| format!("the descriptor set has no message {message}"))?;
        Ok(ProtobufDecoder {
            message,
            // MessageToDict's defaults; these are also SerializeOptions' own, set here so a
            // change of the library's defaults cannot change what blocks get.
            options: SerializeOptions::new()
                .stringify_64_bit_integers(true)
                .use_enum_numbers(false)
                .use_proto_field_name(false)
                .skip_default_fields(true),
        })
    }

    /// The message as JSON bytes; an error says why it could not be read.
    pub fn decode(&self, payload: &[u8]) -> Result<Vec<u8>, String> {
        let message = DynamicMessage::decode(self.message.clone(), payload)
            .map_err(|e| format!("not a {} message: {e}", self.message.full_name()))?;
        let mut out = Vec::with_capacity(payload.len() * 2 + 16);
        let mut serializer = serde_json::Serializer::new(&mut out);
        message
            .serialize_with_options(&mut serializer, &self.options)
            .map_err(|e| e.to_string())?;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost_reflect::Value as Field;
    use prost_reflect::prost::Message as _;
    use prost_reflect::prost_types::field_descriptor_proto::{Label, Type};
    use prost_reflect::prost_types::{
        DescriptorProto, EnumDescriptorProto, EnumValueDescriptorProto, FieldDescriptorProto,
        FileDescriptorProto, FileDescriptorSet,
    };

    fn field(name: &str, number: i32, kind: Type, json: &str) -> FieldDescriptorProto {
        FieldDescriptorProto {
            name: Some(name.into()),
            number: Some(number),
            label: Some(Label::Optional as i32),
            r#type: Some(kind as i32),
            json_name: Some(json.into()),
            ..Default::default()
        }
    }

    /// `shop.Order {string order_id = 1; int64 amount_cents = 2; Status status = 3;
    /// bytes note = 4; repeated string tags = 5; double ratio = 6;}`, enum Status
    /// {NEW = 0; PAID = 1;}.
    fn descriptor_set() -> String {
        let mut status = field("status", 3, Type::Enum, "status");
        status.type_name = Some(".shop.Status".into());
        let mut tags = field("tags", 5, Type::String, "tags");
        tags.label = Some(Label::Repeated as i32);
        let file = FileDescriptorProto {
            name: Some("shop/order.proto".into()),
            package: Some("shop".into()),
            syntax: Some("proto3".into()),
            message_type: vec![DescriptorProto {
                name: Some("Order".into()),
                field: vec![
                    field("order_id", 1, Type::String, "orderId"),
                    field("amount_cents", 2, Type::Int64, "amountCents"),
                    status,
                    field("note", 4, Type::Bytes, "note"),
                    tags,
                    field("ratio", 6, Type::Double, "ratio"),
                ],
                ..Default::default()
            }],
            enum_type: vec![EnumDescriptorProto {
                name: Some("Status".into()),
                value: ["NEW", "PAID"]
                    .iter()
                    .enumerate()
                    .map(|(i, name)| EnumValueDescriptorProto {
                        name: Some((*name).into()),
                        number: Some(i32::try_from(i).unwrap_or(i32::MAX)),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let set = FileDescriptorSet { file: vec![file] };
        base64::engine::general_purpose::STANDARD.encode(set.encode_to_vec())
    }

    #[test]
    fn a_message_is_json_as_message_to_dict_writes_it() {
        let decoder = ProtobufDecoder::new(&descriptor_set(), "shop.Order").unwrap();
        let mut order = DynamicMessage::new(decoder.message.clone());
        order.set_field_by_name("order_id", Field::String("o-1".into()));
        order.set_field_by_name("amount_cents", Field::I64(9_007_199_254_740_993));
        order.set_field_by_name("status", Field::EnumNumber(1));
        order.set_field_by_name("note", Field::Bytes(b"hi".to_vec().into()));
        order.set_field_by_name("tags", Field::List(vec![Field::String("a".into())]));
        let json: serde_json::Value =
            serde_json::from_slice(&decoder.decode(&order.encode_to_vec()).unwrap()).unwrap();
        // ratio stays at 0.0, its default, so it is left out.
        assert_eq!(
            json,
            serde_json::json!({"orderId": "o-1", "amountCents": "9007199254740993",
                               "status": "PAID", "note": "aGk=", "tags": ["a"]})
        );
        // An empty message is an empty object.
        assert_eq!(decoder.decode(&[]).unwrap(), b"{}");
    }

    #[test]
    fn bad_bytes_and_bad_settings_say_why() {
        let decoder = ProtobufDecoder::new(&descriptor_set(), "shop.Order").unwrap();
        let error = decoder.decode(&[0x0a, 0x05, b'x']).unwrap_err();
        assert!(error.starts_with("not a shop.Order message"), "{error}");
        let error = ProtobufDecoder::new(&descriptor_set(), "shop.Refund")
            .err()
            .unwrap();
        assert_eq!(error, "the descriptor set has no message shop.Refund");
        let error = ProtobufDecoder::new("not base64!", "shop.Order")
            .err()
            .unwrap();
        assert!(error.starts_with("descriptor_set is not base64"), "{error}");
    }
}
