//! Estimates what a value owns on the heap from its `Serialize` implementation.
//!
//! Many cached types have dozens of fields or come from another crate. Their
//! serialized form visits the same strings, lists and maps the value holds, so
//! it gives a usable estimate without one line per field. Nothing is written.

use serde::ser::{self, Serialize};

use super::containers::{allocation, btree_nodes};

/// About how many heap bytes `value` owns, judged by what it serializes.
pub fn serialized_bytes<T: Serialize + ?Sized>(value: &T) -> usize {
    // A type that refuses to serialize is not worth failing a report for.
    value.serialize(Estimate).map_or(0, |size| size.heap)
}

const TEXT: usize = std::mem::size_of::<String>();
const WORD: usize = std::mem::size_of::<u64>();

/// What a value takes where it is stored, and what it owns elsewhere.
#[derive(Clone, Copy, Default)]
struct Size {
    inline: usize,
    heap: usize,
}

impl Size {
    fn word() -> Self {
        Self {
            inline: WORD,
            heap: 0,
        }
    }

    fn text(length: usize) -> Self {
        Self {
            inline: TEXT,
            heap: allocation(length),
        }
    }

    fn add(&mut self, other: Self) {
        self.inline += other.inline;
        self.heap += other.heap;
    }
}

struct Estimate;

#[derive(Debug)]
struct Refused;

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the value refused to serialize")
    }
}

impl std::error::Error for Refused {}

impl ser::Error for Refused {
    fn custom<T: std::fmt::Display>(_: T) -> Self {
        Self
    }
}

/// A list: its elements sit in one buffer.
#[derive(Default)]
struct List(Size);

/// A struct or tuple: its fields sit inside it.
#[derive(Default)]
struct Fields(Size);

#[derive(Default)]
struct Pairs {
    entries: usize,
    size: Size,
}

macro_rules! words {
    ($($method:ident($type:ty)),+ $(,)?) => {
        $(fn $method(self, _: $type) -> Result<Size, Refused> {
            Ok(Size::word())
        })+
    };
}

impl ser::Serializer for Estimate {
    type Ok = Size;
    type Error = Refused;
    type SerializeSeq = List;
    type SerializeTuple = Fields;
    type SerializeTupleStruct = Fields;
    type SerializeTupleVariant = Fields;
    type SerializeMap = Pairs;
    type SerializeStruct = Fields;
    type SerializeStructVariant = Fields;

    words!(
        serialize_bool(bool),
        serialize_i8(i8),
        serialize_i16(i16),
        serialize_i32(i32),
        serialize_i64(i64),
        serialize_u8(u8),
        serialize_u16(u16),
        serialize_u32(u32),
        serialize_u64(u64),
        serialize_f32(f32),
        serialize_f64(f64),
        serialize_char(char),
        serialize_unit_struct(&'static str),
    );

    fn serialize_str(self, value: &str) -> Result<Size, Refused> {
        Ok(Size::text(value.len()))
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<Size, Refused> {
        Ok(Size::text(value.len()))
    }

    fn serialize_none(self) -> Result<Size, Refused> {
        Ok(Size::word())
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Size, Refused> {
        value.serialize(Self)
    }

    fn serialize_unit(self) -> Result<Size, Refused> {
        Ok(Size::word())
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
    ) -> Result<Size, Refused> {
        Ok(Size::word())
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<Size, Refused> {
        value.serialize(Self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        value: &T,
    ) -> Result<Size, Refused> {
        let mut size = Size::word();
        size.add(value.serialize(Self)?);
        Ok(size)
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<List, Refused> {
        Ok(List::default())
    }

    fn serialize_tuple(self, _: usize) -> Result<Fields, Refused> {
        Ok(Fields::default())
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Fields, Refused> {
        Ok(Fields::default())
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Fields, Refused> {
        Ok(Fields(Size::word()))
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Pairs, Refused> {
        Ok(Pairs::default())
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Fields, Refused> {
        Ok(Fields::default())
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Fields, Refused> {
        Ok(Fields(Size::word()))
    }
}

impl ser::SerializeSeq for List {
    type Ok = Size;
    type Error = Refused;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Refused> {
        self.0.add(value.serialize(Estimate)?);
        Ok(())
    }

    fn end(self) -> Result<Size, Refused> {
        Ok(Size {
            inline: TEXT,
            heap: allocation(self.0.inline) + self.0.heap,
        })
    }
}

macro_rules! fields {
    ($($trait:ident::$method:ident($($key:ty)?)),+ $(,)?) => {
        $(impl ser::$trait for Fields {
            type Ok = Size;
            type Error = Refused;

            fn $method<T: Serialize + ?Sized>(
                &mut self,
                $(_: $key,)?
                value: &T,
            ) -> Result<(), Refused> {
                self.0.add(value.serialize(Estimate)?);
                Ok(())
            }

            fn end(self) -> Result<Size, Refused> {
                Ok(self.0)
            }
        })+
    };
}

fields!(
    SerializeTuple::serialize_element(),
    SerializeTupleStruct::serialize_field(),
    SerializeTupleVariant::serialize_field(),
    SerializeStruct::serialize_field(&'static str),
    SerializeStructVariant::serialize_field(&'static str),
);

impl ser::SerializeMap for Pairs {
    type Ok = Size;
    type Error = Refused;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Refused> {
        self.entries += 1;
        self.size.add(key.serialize(Estimate)?);
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Refused> {
        self.size.add(value.serialize(Estimate)?);
        Ok(())
    }

    fn end(self) -> Result<Size, Refused> {
        let pair = self.size.inline.checked_div(self.entries).unwrap_or(0);
        Ok(Size {
            inline: TEXT,
            heap: btree_nodes(self.entries, pair) + self.size.heap,
        })
    }
}
