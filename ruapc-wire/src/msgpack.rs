//! Named MessagePack with a patchable destination. rmp-serde writes the usual
//! scalar, enum and known-container headers. An unknown array/map reserves its
//! five-byte header in the destination and fills its count at end(), even when
//! nested inside a known container. Formatted strings of more than 255 bytes
//! use the same four-byte backfill for their UTF-8 length.

use std::fmt;

use super::PatchablePayload;
use rmp_serde::{
    Serializer,
    config::{DefaultConfig, StructMapConfig},
    encode::Error,
};
use serde::{
    Serialize,
    ser::{self, Error as _, SerializeMap, SerializeSeq, Serializer as _},
};

pub(super) fn write<W: PatchablePayload, V: Serialize>(
    writer: &mut W,
    value: &V,
) -> Result<(), Error> {
    value.serialize(&mut Encoder(Serializer::new(writer).with_struct_map()))
}

struct Encoder<'a, W>(Serializer<&'a mut W, StructMapConfig<DefaultConfig>>);

struct Count {
    offset: usize,
    len: u32,
}

// Only seq/map may omit their size. Ordinary structs, tuples and enum fields
// hold just a reference to the encoder.
struct Container<'a, 'w, W> {
    encoder: &'a mut Encoder<'w, W>,
    count: Option<Count>,
}

impl<'w, W: PatchablePayload> Encoder<'w, W> {
    fn container(&mut self, len: Option<usize>, map: bool) -> Result<Container<'_, 'w, W>, Error> {
        let count = if let Some(len) = len {
            u32::try_from(len).map_err(Error::custom)?;
            if map {
                self.0.serialize_map(Some(len))?;
            } else {
                self.0.serialize_seq(Some(len))?;
            }
            None
        } else {
            let sink = self.0.get_mut();
            let offset = sink.position();
            let marker = if map { 0xdf } else { 0xdd }; // map32 / array32
            sink.write_all(&[marker, 0, 0, 0, 0])
                .map_err(Error::custom)?;
            Some(Count {
                offset: offset + 1,
                len: 0,
            })
        };
        Ok(Container {
            encoder: self,
            count,
        })
    }
}

impl<W: PatchablePayload> Container<'_, '_, W> {
    #[inline]
    fn increment(&mut self) -> Result<(), Error> {
        if let Some(count) = &mut self.count {
            count.len = count
                .len
                .checked_add(1)
                .ok_or_else(|| Error::Syntax("MessagePack container length exceeds u32".into()))?;
        }
        Ok(())
    }

    fn finish(self) -> Result<(), Error> {
        if let Some(count) = self.count {
            count.fill(*self.encoder.0.get_mut())?;
        }
        Ok(())
    }
}

impl Count {
    fn fill(self, writer: &mut impl PatchablePayload) -> Result<(), Error> {
        let mut offset = self.offset;
        let bytes = self.len.to_be_bytes();
        let mut remaining = bytes.as_slice();
        while !remaining.is_empty() {
            let dest = writer
                .chunk_mut_at(offset)
                .filter(|d| !d.is_empty())
                .ok_or_else(|| Error::custom("missing reserved MessagePack length"))?;
            let n = dest.len().min(remaining.len());
            dest[..n].copy_from_slice(&remaining[..n]);
            offset += n;
            remaining = &remaining[n..];
        }
        Ok(())
    }
}

// Preserve the usual fixstr and str8 encodings for short Display values.
// Once the prefix fills, all subsequent UTF-8 goes straight to the body.
const SHORT_STRING: usize = u8::MAX as usize;

struct FormattedString<'a, W> {
    sink: &'a mut W,
    prefix: [u8; SHORT_STRING],
    len: u32,
    error: Option<Error>,
}

impl<W: PatchablePayload> FormattedString<'_, W> {
    fn append(&mut self, text: &str) -> Result<(), Error> {
        let len = u32::try_from(text.len())
            .ok()
            .and_then(|n| self.len.checked_add(n))
            .ok_or_else(|| Error::custom("MessagePack string length exceeds u32"))?;
        if len as usize <= SHORT_STRING {
            self.prefix[self.len as usize..len as usize].copy_from_slice(text.as_bytes());
        } else {
            if self.len as usize <= SHORT_STRING {
                self.sink
                    .write_all(&[0xdb, 0, 0, 0, 0])
                    .map_err(Error::custom)?; // str32
                self.sink
                    .write_all(&self.prefix[..self.len as usize])
                    .map_err(Error::custom)?;
            }
            self.sink
                .write_all(text.as_bytes())
                .map_err(Error::custom)?;
        }
        self.len = len;
        Ok(())
    }
}

impl<W: PatchablePayload> fmt::Write for FormattedString<'_, W> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if self.error.is_some() {
            return Err(fmt::Error);
        }
        self.append(text).map_err(|error| {
            self.error = Some(error);
            fmt::Error
        })
    }
}

impl<W: PatchablePayload> SerializeSeq for Container<'_, '_, W> {
    type Ok = ();
    type Error = Error;

    #[inline]
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(&mut *self.encoder)?;
        self.increment()
    }

    fn end(self) -> Result<(), Error> {
        self.finish()
    }
}

impl<W: PatchablePayload> SerializeMap for Container<'_, '_, W> {
    type Ok = ();
    type Error = Error;

    #[inline]
    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Error> {
        key.serialize(&mut *self.encoder)
    }

    #[inline]
    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(&mut *self.encoder)?;
        self.increment()
    }

    fn end(self) -> Result<(), Error> {
        self.finish()
    }
}

// Forward leaf values to rmp-serde, preserving its integer and binary choices.
macro_rules! leaf {
    ($($name:ident($($arg:ident : $ty:ty),*)),* $(,)?) => {$(
        #[inline]
        fn $name(self, $($arg: $ty),*) -> Result<(), Error> {
            self.0.$name($($arg),*)
        }
    )*};
}

macro_rules! known {
    ($name:ident($($arg:ident : $ty:ty),* $(,)?) -> $compound:ident) => {
        #[inline]
        fn $name(self, $($arg: $ty),*) -> Result<Self::$compound, Error> {
            self.0.$name($($arg),*)?;
            Ok(self)
        }
    };
}

impl<'a, 'w, W: PatchablePayload> ser::Serializer for &'a mut Encoder<'w, W> {
    type Ok = ();
    type Error = Error;
    type SerializeSeq = Container<'a, 'w, W>;
    type SerializeMap = Container<'a, 'w, W>;
    type SerializeTuple = Self;
    type SerializeTupleStruct = Self;
    type SerializeTupleVariant = Self;
    type SerializeStruct = Self;
    type SerializeStructVariant = Self;

    #[inline]
    fn is_human_readable(&self) -> bool {
        false
    }

    leaf! {
        serialize_bool(v: bool), serialize_i8(v: i8), serialize_i16(v: i16),
        serialize_i32(v: i32), serialize_i64(v: i64), serialize_i128(v: i128),
        serialize_u8(v: u8), serialize_u16(v: u16), serialize_u32(v: u32),
        serialize_u64(v: u64), serialize_u128(v: u128), serialize_f32(v: f32),
        serialize_f64(v: f64), serialize_char(v: char), serialize_str(v: &str),
        serialize_bytes(v: &[u8]), serialize_unit(), serialize_none(),
        serialize_unit_struct(name: &'static str),
        serialize_unit_variant(name: &'static str, index: u32, variant: &'static str),
    }

    fn collect_str<T: fmt::Display + ?Sized>(self, value: &T) -> Result<(), Error> {
        let sink: &mut W = self.0.get_mut();
        let start = sink.position();
        let mut text = FormattedString {
            sink,
            prefix: [0; SHORT_STRING],
            len: 0,
            error: None,
        };
        let formatted = fmt::write(&mut text, format_args!("{value}"));
        if let Some(error) = text.error {
            return Err(error);
        }
        formatted.map_err(Error::custom)?;
        if text.len as usize <= SHORT_STRING {
            let prefix =
                std::str::from_utf8(&text.prefix[..text.len as usize]).map_err(Error::custom)?;
            self.0.serialize_str(prefix)
        } else {
            Count {
                offset: start + 1,
                len: text.len,
            }
            .fill(text.sink)
        }
    }

    #[inline]
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Error> {
        value.serialize(self)
    }

    #[inline]
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        if name == rmp_serde::MSGPACK_EXT_STRUCT_NAME {
            return self.0.serialize_newtype_struct(name, value);
        }
        value.serialize(self)
    }

    #[inline]
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        self.0.serialize_map(Some(1))?;
        self.0.serialize_str(name)?;
        value.serialize(self)
    }

    #[inline]
    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Error> {
        self.container(len, false)
    }

    #[inline]
    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, Error> {
        self.container(len, true)
    }

    known!(serialize_tuple(len: usize) -> SerializeTuple);
    known!(serialize_tuple_struct(name: &'static str, len: usize) -> SerializeTupleStruct);
    known!(
        serialize_tuple_variant(
            name: &'static str,
            index: u32,
            variant: &'static str,
            len: usize,
        ) -> SerializeTupleVariant
    );
    known!(serialize_struct(name: &'static str, len: usize) -> SerializeStruct);
    known!(
        serialize_struct_variant(
            name: &'static str,
            index: u32,
            variant: &'static str,
            len: usize,
        ) -> SerializeStructVariant
    );
}

// A known container's header was written on entry. Feed its children back
// through this encoder so an unknown-length grandchild also uses backpatching.
macro_rules! fields {
    ($compound:ident, $method:ident $(, $key:ident)?) => {
        impl<W: PatchablePayload> ser::$compound for &mut Encoder<'_, W> {
            type Ok = ();
            type Error = Error;

            #[inline]
            fn $method<T: Serialize + ?Sized>(&mut self, $($key: &'static str,)? value: &T) -> Result<(), Error> {
                $(self.0.serialize_str($key)?;)?
                value.serialize(&mut **self)
            }

            #[inline]
            fn end(self) -> Result<(), Error> { Ok(()) }
        }
    };
}
fields!(SerializeTuple, serialize_element);
fields!(SerializeTupleStruct, serialize_field);
fields!(SerializeTupleVariant, serialize_field);
fields!(SerializeStruct, serialize_field, key);
fields!(SerializeStructVariant, serialize_field, key);

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        collections::BTreeMap,
        io::{self, Write},
    };

    struct Sink {
        bytes: Vec<u8>,
        limit: usize,
        piece: usize,
    }

    impl Write for Sink {
        fn write(&mut self, input: &[u8]) -> io::Result<usize> {
            if input.len() > self.limit - self.bytes.len() {
                return Err(io::Error::other("full"));
            }
            self.bytes.extend_from_slice(input);
            Ok(input.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl PatchablePayload for Sink {
        fn position(&self) -> usize {
            self.bytes.len()
        }

        fn chunk_mut_at(&mut self, offset: usize) -> Option<&mut [u8]> {
            let end = (offset + self.piece - offset % self.piece).min(self.bytes.len());
            self.bytes.get_mut(offset..end)
        }
    }

    struct Unknown<'a> {
        count: usize,
        visited: &'a Cell<usize>,
    }

    impl Serialize for Unknown<'_> {
        fn serialize<S: ser::Serializer>(&self, encoder: S) -> Result<S::Ok, S::Error> {
            let mut seq = encoder.serialize_seq(None)?;
            for n in 0..self.count {
                self.visited.set(n + 1);
                seq.serialize_element(&n)?;
            }
            seq.end()
        }
    }

    #[test]
    fn flattened_maps_and_nested_unknown_arrays_are_patched_across_piece_boundaries() {
        #[derive(Serialize)]
        struct Flat<'a> {
            #[serde(flatten)]
            fields: BTreeMap<&'a str, u32>,
            list: Option<Unknown<'a>>,
        }
        let visited = Cell::new(0);
        let value = Flat {
            fields: BTreeMap::from([("a", 3)]),
            list: Some(Unknown {
                count: 2,
                visited: &visited,
            }),
        };
        let mut sink = Sink {
            bytes: Vec::new(),
            limit: 256,
            piece: 1,
        };
        write(&mut sink, &value).unwrap();
        assert_eq!(visited.get(), 2);
        assert_eq!(&sink.bytes[..5], &[0xdf, 0, 0, 0, 2]);
        assert_eq!(
            rmp_serde::from_slice::<serde_json::Value>(&sink.bytes).unwrap(),
            serde_json::json!({"a":3,"list":[0,1]})
        );

        let mut limited = Sink {
            bytes: Vec::new(),
            limit: 9,
            piece: 3,
        };
        let value = Unknown {
            count: 1024,
            visited: &visited,
        };
        assert!(write(&mut limited, &value).is_err());
        assert_eq!(
            visited.get(),
            5,
            "stop at the rejected element without buffering its successors"
        );
    }

    #[derive(Serialize)]
    enum Shape {
        Unit,
        Newtype(Option<Box<Shape>>),
        Tuple(String, bool),
        Struct {
            value: [u8; 3],
            nested: BTreeMap<i32, Vec<f64>>,
        },
    }

    #[test]
    fn known_shapes_match_rmp_named_byte_for_byte() {
        let mut sink = Sink {
            bytes: Vec::new(),
            limit: 256,
            piece: 2,
        };
        let values = [
            Shape::Unit,
            Shape::Newtype(Some(Box::new(Shape::Newtype(None)))),
            Shape::Tuple("Rua".into(), true),
            Shape::Struct {
                value: [0, 128, 255],
                nested: BTreeMap::from([(-1024, vec![2.4, 8.0])]),
            },
        ];
        for value in values {
            sink.bytes.clear();
            write(&mut sink, &value).unwrap();
            assert_eq!(sink.bytes, rmp_serde::to_vec_named(&value).unwrap());
        }
    }

    #[test]
    fn display_streams_once_and_stops_when_the_destination_is_full() {
        struct DisplayText<'a> {
            text: &'a str,
            calls: Cell<usize>,
            chars: Cell<usize>,
        }
        impl fmt::Display for DisplayText<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                use fmt::Write as _;
                self.calls.set(self.calls.get() + 1);
                for c in self.text.chars() {
                    self.chars.set(self.chars.get() + 1);
                    f.write_char(c)?;
                }
                Ok(())
            }
        }
        impl Serialize for DisplayText<'_> {
            fn serialize<S: ser::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.collect_str(self)
            }
        }

        let mut sink = Sink {
            bytes: Vec::new(),
            limit: 1024,
            piece: 1,
        };
        for len in [0, 31, 32, 255, 256, 600] {
            let mut input = "x".repeat(len);
            if len >= 2 {
                input.replace_range(..2, "é"); // Count encoded bytes, not scalars.
            }
            let value = DisplayText {
                text: &input,
                calls: 0.into(),
                chars: 0.into(),
            };
            sink.bytes.clear();
            write(&mut sink, &Some(&value)).unwrap();
            assert_eq!(value.calls.get(), 1);
            assert_eq!(rmp_serde::from_slice::<&str>(&sink.bytes).unwrap(), input);
            if len <= SHORT_STRING {
                assert_eq!(sink.bytes, rmp_serde::to_vec_named(&input).unwrap());
            } else {
                assert_eq!(sink.bytes[0], 0xdb);
                assert_eq!(&sink.bytes[1..5], &(len as u32).to_be_bytes());
            }
        }

        let input = "z".repeat(8192);
        let value = DisplayText {
            text: &input,
            calls: 0.into(),
            chars: 0.into(),
        };
        sink.bytes.clear();
        sink.limit = 262;
        assert!(
            write(&mut sink, &value)
                .unwrap_err()
                .to_string()
                .contains("full")
        );
        assert_eq!(value.calls.get(), 1);
        assert_eq!(value.chars.get(), 258); // 5 header bytes + 257 stored characters.
    }

    #[test]
    fn serde_display_binary_mode_skips_and_extensions_match_rmp_named() {
        struct DisplayValue;
        impl Serialize for DisplayValue {
            fn serialize<S: ser::Serializer>(&self, encoder: S) -> Result<S::Ok, S::Error> {
                if encoder.is_human_readable() {
                    return encoder.serialize_str("text mode");
                }
                encoder.collect_str(&format_args!("v{}", 42))
            }
        }
        struct Binary<'a>(&'a [u8]);
        impl Serialize for Binary<'_> {
            fn serialize<S: ser::Serializer>(&self, encoder: S) -> Result<S::Ok, S::Error> {
                encoder.serialize_bytes(self.0)
            }
        }
        #[derive(Serialize)]
        #[serde(rename = "_ExtStruct")]
        struct Extension<'a>((i8, Binary<'a>));
        #[derive(Serialize)]
        struct Fields<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            omitted: Option<u8>,
            display: DisplayValue,
            ext: Extension<'a>,
        }
        let fields = Fields {
            omitted: None,
            display: DisplayValue,
            ext: Extension((7, Binary(&[0xaa, 0xbb]))),
        };
        let mut sink = Sink {
            bytes: vec![],
            limit: 256,
            piece: 1,
        };
        write(&mut sink, &fields).unwrap();
        assert_eq!(sink.bytes, rmp_serde::to_vec_named(&fields).unwrap());
    }

    #[test]
    fn flattened_enum_variants_and_serde_tags_decode_like_rmp_named() {
        #[derive(Serialize)]
        enum Choice {
            Pair(u16, i8),
            Record { text: &'static str },
        }
        #[derive(Serialize)]
        #[serde(tag = "type", content = "value")]
        enum Tagged {
            Choice(Choice),
        }
        #[derive(Serialize)]
        struct Fields {
            #[serde(flatten)]
            choice: Choice,
            tagged: Tagged,
        }
        let mut sink = Sink {
            bytes: vec![],
            limit: 256,
            piece: 1,
        };
        for choice in [Choice::Pair(16, -7), Choice::Record { text: "Rua" }] {
            let value = Fields {
                choice,
                tagged: Tagged::Choice(Choice::Pair(99, -1)),
            };
            sink.bytes.clear();
            write(&mut sink, &value).unwrap();
            let decode = |bytes: &[u8]| rmp_serde::from_slice::<serde_json::Value>(bytes).unwrap();
            assert_eq!(
                decode(&sink.bytes),
                decode(&rmp_serde::to_vec_named(&value).unwrap())
            );
        }
    }

    #[test]
    fn stream_frame_reserves_before_an_unknown_collection_can_fill_it() {
        use crate::{CodecError, CodecErrorKind, MsgMeta, PayloadFormat, frame};
        let visited = Cell::new(0);
        let meta = MsgMeta::request("Echo/size".into(), 1, PayloadFormat::MessagePack);
        let payload = Unknown {
            count: 2048,
            visited: &visited,
        };
        let error = frame::encode_with_reservation(&meta, &payload, 256, |_| {
            Err(CodecError::kind(CodecErrorKind::InvalidArgument))
        })
        .unwrap_err();
        assert_eq!(error.kind, CodecErrorKind::InvalidArgument);
        assert!((1..payload.count).contains(&visited.get()));
    }
}
