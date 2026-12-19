//! The Arrow arrays of a batch's frame ([`mage_singer::pandas`]), as pyarrow writes them to
//! Parquet.

use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Float64Builder, Int64Builder, LargeStringBuilder, StringBuilder,
    TimestampMicrosecondBuilder, UInt64Builder,
};
use arrow_array::{Array, ArrayRef, ListArray, NullArray, StructArray};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields};
use mage_singer::PyValue;
use mage_singer::pandas::{Column, Data, Inferred, as_text};

/// pyarrow's Arrow type for an object column's inferred type.
pub fn arrow_type(t: &Inferred) -> DataType {
    match t {
        Inferred::Null => DataType::Null,
        Inferred::Bool => DataType::Boolean,
        Inferred::Int => DataType::Int64,
        Inferred::Float => DataType::Float64,
        Inferred::Str => DataType::Utf8,
        Inferred::List(inner) => {
            DataType::List(Arc::new(Field::new("element", arrow_type(inner), true)))
        }
        Inferred::Struct(fields) => DataType::Struct(Fields::from(
            fields
                .iter()
                .map(|(name, t)| Field::new(name, arrow_type(t), true))
                .collect::<Vec<_>>(),
        )),
    }
}

fn build(t: &Inferred, values: &[Option<&PyValue>]) -> ArrayRef {
    match t {
        Inferred::Null => Arc::new(NullArray::new(values.len())),
        Inferred::Bool => {
            let mut b = BooleanBuilder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(PyValue::Bool(x)) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Inferred::Int => {
            let mut b = Int64Builder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(PyValue::Int(d)) => b.append_option(d.parse::<i64>().ok()),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Inferred::Float => {
            let mut b = Float64Builder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(PyValue::Int(d)) => b.append_option(d.parse::<f64>().ok()),
                    Some(PyValue::Float(f)) => b.append_value(*f),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Inferred::Str => {
            let mut b = StringBuilder::with_capacity(values.len(), values.len() * 8);
            for v in values {
                match v {
                    Some(PyValue::Str(s)) => b.append_value(s),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Inferred::List(inner) => {
            let mut offsets = Vec::with_capacity(values.len() + 1);
            offsets.push(0i32);
            let mut children: Vec<Option<&PyValue>> = Vec::new();
            let mut valid = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    Some(PyValue::List(items)) => {
                        children.extend(items.iter().map(|i| (!i.is_null()).then_some(i)));
                        valid.push(true);
                    }
                    _ => valid.push(false),
                }
                offsets.push(i32::try_from(children.len()).unwrap_or(i32::MAX));
            }
            let field = Arc::new(Field::new("element", arrow_type(inner), true));
            Arc::new(ListArray::new(
                field,
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                build(inner, &children),
                Some(NullBuffer::from(valid)),
            ))
        }
        Inferred::Struct(fields) => {
            let arrays: Vec<ArrayRef> = fields
                .iter()
                .map(|(name, t)| {
                    let child: Vec<Option<&PyValue>> = values
                        .iter()
                        .map(|v| match v {
                            Some(PyValue::Dict(_)) => {
                                v.and_then(|d| d.get(name)).filter(|x| !x.is_null())
                            }
                            _ => None,
                        })
                        .collect();
                    build(t, &child)
                })
                .collect();
            let DataType::Struct(arrow_fields) = arrow_type(t) else {
                unreachable!()
            };
            let valid: Vec<bool> = values
                .iter()
                .map(|v| matches!(v, Some(PyValue::Dict(_))))
                .collect();
            Arc::new(StructArray::new(
                arrow_fields,
                arrays,
                Some(NullBuffer::from(valid)),
            ))
        }
    }
}

/// The column's Arrow field and array, as pyarrow writes it.
pub fn column(column: &Column) -> (Field, ArrayRef) {
    let (t, array): (DataType, ArrayRef) = match &column.data {
        Data::NullableInt(values) => (
            DataType::Int64,
            Arc::new(values.iter().copied().collect::<arrow_array::Int64Array>()),
        ),
        Data::Int(values) => (
            DataType::Int64,
            Arc::new(arrow_array::Int64Array::from(values.clone())),
        ),
        Data::UInt(values) => {
            let mut b = UInt64Builder::with_capacity(values.len());
            b.append_slice(values);
            (DataType::UInt64, Arc::new(b.finish()))
        }
        Data::Float(values) => (
            DataType::Float64,
            Arc::new(
                values
                    .iter()
                    .map(|f| (!f.is_nan()).then_some(*f))
                    .collect::<arrow_array::Float64Array>(),
            ),
        ),
        Data::Bool(values) => (
            DataType::Boolean,
            Arc::new(arrow_array::BooleanArray::from(values.clone())),
        ),
        Data::Text(values) => {
            let mut b = LargeStringBuilder::with_capacity(values.len(), values.len() * 8);
            for v in values {
                b.append_option(v.as_deref());
            }
            (DataType::LargeUtf8, Arc::new(b.finish()))
        }
        Data::Objects(values, Some(t)) => {
            let refs: Vec<Option<&PyValue>> = values
                .iter()
                .map(|v| {
                    v.as_ref()
                        .filter(|x| !matches!(x, PyValue::Float(f) if f.is_nan()))
                })
                .collect();
            (arrow_type(t), build(t, &refs))
        }
        Data::Objects(values, None) => {
            let mut b = LargeStringBuilder::with_capacity(values.len(), values.len() * 8);
            for v in values {
                match v {
                    Some(PyValue::Float(f)) if f.is_nan() => b.append_null(),
                    Some(v) => b.append_value(as_text(v)),
                    None => b.append_null(),
                }
            }
            (DataType::LargeUtf8, Arc::new(b.finish()))
        }
        Data::Dates(values, utc, unit) => {
            let mut b = TimestampMicrosecondBuilder::with_capacity(values.len());
            for v in values {
                b.append_option(v.map(|p| {
                    if *unit == "ns" {
                        // pyarrow truncates nanoseconds toward zero.
                        p.total_nanos().unwrap_or_default() / 1_000
                    } else {
                        p.floor_micros()
                    }
                }));
            }
            let array = b.finish();
            let array = if *utc {
                array.with_timezone("UTC")
            } else {
                array
            };
            (array.data_type().clone(), Arc::new(array))
        }
        Data::Decimal(values, scale) => {
            // decimal128(38, scale): every value a numeric(p <= 38, scale) column holds.
            let scale_i8 = i8::try_from(*scale).unwrap_or(38);
            let array = values
                .iter()
                .copied()
                .collect::<arrow_array::Decimal128Array>()
                .with_precision_and_scale(38, scale_i8)
                .expect("a scale of at most 38");
            (DataType::Decimal128(38, scale_i8), Arc::new(array))
        }
    };
    (Field::new(&column.name, t, true), array)
}
