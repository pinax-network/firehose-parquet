//! ABI layout and row staging for protocol events. Static values live in the
//! head. Each dynamic parameter has a one-word offset there and a length
//! followed by its contents in the tail. These ABIs need only static array
//! elements and tuple fields. The registry rejects other layouts.
//!
//! Decode into reusable slots before appending to Arrow. A bad last field
//! must leave every builder, including a list's children, untouched.

use deltalake_core::arrow::array::{
    make_builder, ArrayBuilder, ArrayRef, BooleanBuilder, Int64Builder, ListBuilder, StringBuilder,
    StructBuilder,
};

use super::{AbiType, Event, Hex, MAX_INDEXED, WORD_BYTES};
use crate::tables::abi::{Value, TEXT_CHARS};

type Word = [u8; WORD_BYTES];

/// A cursor over one contiguous part of the data.
struct Input<'a> {
    data: Hex<'a>,
    pos: usize,
}

impl<'a> Input<'a> {
    fn take(&mut self, n: usize) -> Option<Hex<'a>> {
        let value = self.data.slice(self.pos, n)?;
        self.pos += n;
        Some(value)
    }

    fn word(&mut self) -> Option<Word> {
        self.take(WORD_BYTES)?.bytes()
    }

    /// No truncation of 256-bit lengths or offsets to a machine word.
    fn size(&mut self) -> Option<usize> {
        let word = self.word()?;
        let (high, low) = word.split_at(WORD_BYTES - size_of::<usize>());
        high.iter()
            .all(|&b| b == 0)
            .then(|| usize::from_be_bytes(low.try_into().expect("one machine word")))
    }
}

enum Slot {
    Long(i64),
    Boolean(bool),
    Text { buf: [u8; TEXT_CHARS], len: usize },
    Bytes(String),
    Group(Vec<Slot>),
}

impl Slot {
    fn new(ty: AbiType) -> Self {
        match ty {
            AbiType::Bool => Self::Boolean(false),
            AbiType::Bytes | AbiType::Utf8 => Self::Bytes(String::new()),
            AbiType::Array(_) => Self::Group(Vec::new()),
            AbiType::FixedArray(item, n) => Self::Group((0..n).map(|_| Self::new(*item)).collect()),
            AbiType::Tuple(fields) => {
                Self::Group(fields.iter().map(|(_, ty)| Self::new(*ty)).collect())
            }
            _ if ty.column() == crate::tables::ColumnType::Long => Self::Long(0),
            _ => Self::Text {
                buf: [0; TEXT_CHARS],
                len: 0,
            },
        }
    }

    fn scalar(&mut self, ty: AbiType, word: &Word) -> Option<()> {
        match self {
            Self::Text { buf, len } => {
                let Value::Text(value) = ty.decode(word, buf)? else {
                    unreachable!()
                };
                *len = value.len();
            }
            Self::Long(n) => {
                let Value::Long(value) = ty.decode(word, &mut [0; TEXT_CHARS])? else {
                    unreachable!()
                };
                *n = value;
            }
            Self::Boolean(b) => {
                let Value::Boolean(value) = ty.decode(word, &mut [0; TEXT_CHARS])? else {
                    unreachable!()
                };
                *b = value;
            }
            _ => unreachable!("the registry only indexes scalars"),
        }
        Some(())
    }

    /// Read a static value inline, or a dynamic value at the start of its
    /// tail. Check the entire extent before allocating from a length word.
    fn read(&mut self, ty: AbiType, input: &mut Input<'_>) -> Option<()> {
        match (ty, self) {
            (AbiType::Bytes | AbiType::Utf8, Self::Bytes(text)) => {
                let len = input.size()?;
                let bytes = input.take(len)?;
                let padding = (WORD_BYTES - len % WORD_BYTES) % WORD_BYTES;
                if !input.take(padding)?.starts_with_zeros(padding) {
                    return None;
                }
                if ty == AbiType::Utf8 {
                    *text = String::from_utf8(hex::decode(bytes.digits()).ok()?).ok()?;
                } else {
                    text.clear();
                    text.push_str("0x");
                    text.push_str(std::str::from_utf8(bytes.digits()).expect("validated hex"));
                    text.make_ascii_lowercase();
                }
            }
            (AbiType::Array(item) | AbiType::FixedArray(item, _), Self::Group(values)) => {
                if ty.dynamic() {
                    let len = input.size()?;
                    if len > (input.data.len() - input.pos) / item.head_bytes() {
                        return None;
                    }
                    values.resize_with(len, || Self::new(*item));
                }
                for slot in values {
                    slot.read(*item, input)?;
                }
            }
            (AbiType::Tuple(fields), Self::Group(values)) => {
                for ((_, field), value) in fields.iter().zip(values) {
                    value.read(*field, input)?;
                }
            }
            (_, slot) => slot.scalar(ty, &input.word()?)?,
        }
        Some(())
    }

    /// Builders are made by Arrow from precisely this slot's registered type.
    fn append(&self, builder: &mut dyn ArrayBuilder) {
        fn as_builder<T: ArrayBuilder>(builder: &mut dyn ArrayBuilder) -> &mut T {
            builder
                .as_any_mut()
                .downcast_mut()
                .expect("the parameter's builder")
        }
        match self {
            Self::Long(value) => as_builder::<Int64Builder>(builder).append_value(*value),
            Self::Boolean(value) => as_builder::<BooleanBuilder>(builder).append_value(*value),
            Self::Text { buf, len } => as_builder::<StringBuilder>(builder)
                .append_value(std::str::from_utf8(&buf[..*len]).expect("a word's text is ASCII")),
            Self::Bytes(text) => as_builder::<StringBuilder>(builder).append_value(text),
            Self::Group(values) => {
                if let Some(list) = builder
                    .as_any_mut()
                    .downcast_mut::<ListBuilder<Box<dyn ArrayBuilder>>>()
                {
                    for slot in values {
                        slot.append(list.values().as_mut());
                    }
                    list.append(true);
                } else {
                    let record = as_builder::<StructBuilder>(builder);
                    for (slot, field) in values.iter().zip(record.field_builders_mut()) {
                        slot.append(field.as_mut());
                    }
                    record.append(true);
                }
            }
        }
    }
}

pub(super) struct Parameters {
    head_bytes: usize,
    minimum: usize,
    slots: Vec<(Slot, Box<dyn ArrayBuilder>)>,
}

impl Parameters {
    pub(super) fn new(event: &Event) -> Self {
        let head_bytes = event.head_bytes();
        Self {
            head_bytes,
            minimum: head_bytes + event.dynamic_count() * WORD_BYTES,
            slots: event
                .params
                .iter()
                .map(|p| (Slot::new(p.ty), make_builder(&p.ty.column().arrow(), 0)))
                .collect(),
        }
    }

    pub(super) fn accepts_length(&self, n: usize) -> bool {
        n == self.head_bytes && self.minimum == self.head_bytes
            || self.minimum > self.head_bytes && n >= self.minimum && n.is_multiple_of(WORD_BYTES)
    }

    pub(super) fn decode(
        &mut self,
        event: &Event,
        topics: &[Option<Word>; MAX_INDEXED],
        data: Hex<'_>,
    ) -> Option<()> {
        let mut topics = topics.iter().flatten();
        let mut head = Input { data, pos: 0 };
        let mut tail = Input {
            data,
            pos: self.head_bytes,
        };
        for (param, (slot, _)) in event.params.iter().zip(&mut self.slots) {
            if param.indexed {
                slot.scalar(param.ty, topics.next()?)?;
            } else if param.ty.dynamic() {
                // Canonical ABI encoding places tails in parameter order,
                // without gaps, overlaps or pointers back into the head.
                if head.size()? != tail.pos {
                    return None;
                }
                slot.read(param.ty, &mut tail)?;
            } else {
                slot.read(param.ty, &mut head)?;
            }
        }
        (head.pos == self.head_bytes && tail.pos == data.len()).then_some(())
    }

    pub(super) fn append(&mut self) {
        for (slot, builder) in &mut self.slots {
            slot.append(builder.as_mut());
        }
    }

    pub(super) fn finish(&mut self) -> impl Iterator<Item = ArrayRef> + '_ {
        self.slots.iter_mut().map(|(_, builder)| builder.finish())
    }
}
