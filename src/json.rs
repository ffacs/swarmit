//! Embed project-defined JSON without converting values or reserving keys.
//! Only explicitly marked byte fields use this formatter. Ordinary Vec<u8>
//! fields in internal fingerprints keep Serde's default sequence encoding.
use serde::{Serialize, de::IgnoredAny};
use serde_json::ser::{Formatter, Serializer};
use std::io::{self, Write};

pub(crate) mod input;

pub(crate) fn valid(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_ok_and(|s| serde_json::from_str::<IgnoredAny>(s).is_ok())
}

pub(crate) struct Inline<'a>(pub &'a [u8]);

impl Serialize for Inline<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.0)
    }
}

struct Embedded;

impl Formatter for Embedded {
    fn write_byte_array<W: Write + ?Sized>(
        &mut self,
        writer: &mut W,
        bytes: &[u8],
    ) -> io::Result<()> {
        if !valid(bytes) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected a single UTF-8 JSON value",
            ));
        }
        writer.write_all(bytes)
    }
}

pub(crate) fn encode(value: &impl Serialize) -> serde_json::Result<Vec<u8>> {
    let mut bytes = vec![];
    value.serialize(&mut Serializer::with_formatter(&mut bytes, Embedded))?;
    Ok(bytes)
}

/// Require named fields on a configuration or request boundary. Derived
/// Serde structs also accept positional arrays unless the map is explicit.
pub struct Object<T>(pub T);

impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for Object<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields<T>(std::marker::PhantomData<T>);
        impl<'de, T: serde::Deserialize<'de>> serde::de::Visitor<'de> for Fields<T> {
            type Value = Object<T>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an object with named fields")
            }
            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                map: M,
            ) -> Result<Self::Value, M::Error> {
                T::deserialize(serde::de::value::MapAccessDeserializer::new(map)).map(Object)
            }
        }
        deserializer.deserialize_map(Fields(std::marker::PhantomData))
    }
}
