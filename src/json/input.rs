//! Use Serde for JSON syntax and token boundaries. Keep the original slices
//! of payloads and outputs, including numbers outside Rust's numeric range.
//! No field name (including a serializer's internal key) is reserved in them.
use std::collections::BTreeMap;

use serde::de::{DeserializeOwned, IgnoredAny};

#[derive(Debug, thiserror::Error)]
pub enum InputError {
    #[error("invalid JSON in {part} at line {line}, column {column}")]
    Json {
        part: &'static str,
        line: usize,
        column: usize,
    },
    #[error("expected a JSON object")]
    Object,
    #[error("missing field {0}")]
    Missing(&'static str),
    #[error("unexpected or duplicate field")]
    Unexpected,
    #[error("expected a JSON array of objects")]
    Array,
}

type Result<T> = std::result::Result<T, InputError>;

pub(crate) fn decode<T: DeserializeOwned>(part: &'static str, text: &str) -> Result<T> {
    serde_json::from_str(text).map_err(|error| InputError::Json {
        part,
        line: error.line(),
        column: error.column(),
    })
}

/// Called only on already validated JSON. The stream offset lets us keep a
/// whole nested value intact while decoding just its surrounding envelope.
fn next<'a, T: DeserializeOwned>(remaining: &mut &'a str) -> Result<(T, &'a str)> {
    let text = remaining.trim_start();
    let mut stream = serde_json::Deserializer::from_str(text).into_iter::<T>();
    let value = stream
        .next()
        .ok_or(InputError::Object)?
        .map_err(|e| InputError::Json {
            part: "message",
            line: e.line(),
            column: e.column(),
        })?;
    let (raw, rest) = text.split_at(stream.byte_offset());
    *remaining = rest.trim_start();
    Ok((value, raw))
}

pub(crate) fn array<'a, T, E: From<InputError>>(
    raw: &'a str,
    decode: impl Fn(&'a str) -> std::result::Result<T, E>,
) -> std::result::Result<Vec<T>, E> {
    let mut rest = raw
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or(InputError::Array)?
        .trim();
    let mut values = vec![];
    while !rest.is_empty() {
        let (_, entry) = next::<IgnoredAny>(&mut rest)?;
        if !entry.starts_with('{') {
            return Err(InputError::Object.into());
        }
        values.push(decode(entry)?);
        if !rest.is_empty() {
            rest = rest.strip_prefix(',').ok_or(InputError::Array)?;
        }
    }
    Ok(values)
}

pub struct Fields<'a>(pub(crate) BTreeMap<String, &'a str>);

impl<'a> Fields<'a> {
    /// Validate the complete document before extracting raw nested values.
    pub fn parse(bytes: &'a [u8]) -> Result<Self> {
        let text = std::str::from_utf8(bytes).map_err(|_| InputError::Object)?;
        decode::<IgnoredAny>("message", text)?;
        Self::read(text.trim())
    }

    pub fn objects(&mut self, name: &'static str) -> Result<Vec<Self>> {
        array(self.take(name)?, Self::read)
    }

    pub fn optional_objects(&mut self, name: &'static str) -> Result<Option<Vec<Self>>> {
        self.0
            .remove(name)
            .map(|raw| array(raw, Self::read))
            .transpose()
    }

    pub fn optional_object_map(
        &mut self,
        name: &'static str,
    ) -> Result<Option<BTreeMap<String, Self>>> {
        self.0
            .remove(name)
            .map(|raw| {
                let outer = Self::read(raw)?;
                outer
                    .0
                    .into_iter()
                    .map(|(k, v)| Ok((k, Self::read(v)?)))
                    .collect()
            })
            .transpose()
    }

    pub fn take_optional(&mut self, name: &'static str) -> Option<&'a str> {
        self.0.remove(name)
    }

    pub(crate) fn read(raw: &'a str) -> Result<Self> {
        let mut rest = raw
            .strip_prefix('{')
            .and_then(|s| s.strip_suffix('}'))
            .ok_or(InputError::Object)?
            .trim();
        let mut fields = BTreeMap::new();
        while !rest.is_empty() {
            let (key, _) = next::<String>(&mut rest)?;
            rest = rest.strip_prefix(':').ok_or(InputError::Object)?;
            let (_, value) = next::<IgnoredAny>(&mut rest)?;
            if fields.insert(key, value).is_some() {
                return Err(InputError::Unexpected);
            }
            if !rest.is_empty() {
                rest = rest.strip_prefix(',').ok_or(InputError::Object)?;
            }
        }
        Ok(Self(fields))
    }

    pub fn take(&mut self, name: &'static str) -> Result<&'a str> {
        self.0.remove(name).ok_or(InputError::Missing(name))
    }

    pub fn require<T: DeserializeOwned>(&mut self, name: &'static str) -> Result<T> {
        decode(name, self.take(name)?)
    }

    pub fn optional<T: DeserializeOwned>(&mut self, name: &'static str) -> Result<Option<T>> {
        self.0.remove(name).map(|s| decode(name, s)).transpose()
    }

    pub fn ids(&mut self, name: &'static str) -> Result<Vec<String>> {
        Ok(self.optional(name)?.unwrap_or_default())
    }

    pub fn finish<T>(self, result: T) -> Result<T> {
        if !self.0.is_empty() {
            return Err(InputError::Unexpected);
        }
        Ok(result)
    }
}
