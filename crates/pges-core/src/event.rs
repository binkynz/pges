//! The `Event` trait and decoding outcomes.

use std::{borrow::Cow, fmt, num::NonZeroU16};

use crate::category;

/// An application's events for one category, usually an enum with one variant per event type.
///
/// Implement it with `#[derive(Event)]` from `pges-derive`; hand-written impls must follow the same rules:
///
/// - type names are stored and never change; names starting with `$` are reserved for system events;
/// - each type has a schema version, bumped for any change that is not an additive, defaulted field
///   (a codec change included), and older versions are upcast when decoding;
/// - a type name or version this code does not know decodes to [`Decoded::Unknown`], not an error, so a
///   reader can skip events from a newer writer.
///
/// `TYPES` is checked where the store registers, appends or decodes the type: an empty name, a name
/// starting with `$` or a name listed twice is a compile error there (from `cargo build`; `cargo check`
/// does not evaluate it).
///
/// ```compile_fail
/// use pges_core::{category, event};
///
/// enum Twice {}
///
/// impl event::Event for Twice {
///     const CATEGORY: category::CategoryName = category!("twice");
///     const TYPES: &'static [&'static str] = &["created", "created"];
///
///     fn type_name(&self) -> &'static str { match *self {} }
///     fn schema_version(&self) -> event::SchemaVersion { match *self {} }
///     fn encode(&self, _: &mut Vec<u8>) -> Result<(), event::CodecError> { match *self {} }
///     fn decode(
///         type_name: &str,
///         schema_version: event::SchemaVersion,
///         _: &[u8],
///     ) -> Result<event::Decoded<Self>, event::CodecError> {
///         Ok(event::Decoded::Unknown { type_name: type_name.to_owned(), schema_version })
///     }
/// }
///
/// let () = <Twice as event::Event>::__CHECK;
/// ```
pub trait Event: Sized + Send + Sync + 'static {
    /// The category these events belong to.
    const CATEGORY: category::CategoryName;

    /// Every type name this enum can encode or decode.
    const TYPES: &'static [&'static str];

    /// The media type of [`Event::encode`]'s output: JSON by default. An implementation with another codec
    /// overrides it. `#[derive(Event)]` keeps the default, as JSON is its only codec, so code it generates
    /// does not need this constant and compiles against an older pges-core.
    const CONTENT_TYPE: ContentType = ContentType::JSON;

    /// Checks [`Event::TYPES`] where a crate forces it. Not part of the API; never override it.
    #[doc(hidden)]
    const __CHECK: () = crate::__private::check_types(Self::TYPES);

    /// The stored type name of this event.
    fn type_name(&self) -> &'static str;

    /// The schema version this code writes for this event.
    fn schema_version(&self) -> SchemaVersion;

    /// Appends the codec output for this event to `out`.
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), CodecError>;

    /// Decodes stored data, upcasting older schema versions.
    fn decode(
        type_name: &str,
        schema_version: SchemaVersion,
        data: &[u8],
    ) -> Result<Decoded<Self>, CodecError>;
}

/// The schema version of an event type: 1 for its first shape, bumped for every change that is not an
/// additive, defaulted field. There is no version 0.
///
/// Stored data is checked where it is read: a payload frame holding version 0 is corrupt.
///
/// ```
/// use pges_core::event;
///
/// const SECOND: event::SchemaVersion = event::SchemaVersion::new(2).unwrap();
///
/// assert_eq!(SECOND.get(), 2);
/// assert_eq!(event::SchemaVersion::new(0), None);
/// assert_eq!(event::SchemaVersion::FIRST.get(), 1);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SchemaVersion(NonZeroU16);

impl SchemaVersion {
    /// Version 1, an event type's first shape.
    pub const FIRST: Self = Self(NonZeroU16::MIN);

    /// `version`, or `None` for 0.
    pub const fn new(version: u16) -> Option<Self> {
        match NonZeroU16::new(version) {
            Some(version) => Some(Self(version)),
            None => None,
        }
    }

    /// The number.
    pub const fn get(self) -> u16 {
        self.0.get()
    }
}

impl fmt::Display for SchemaVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A media type ([RFC 2046](https://www.rfc-editor.org/rfc/rfc2046)): the format of an event's encoded data,
/// such as `application/json`.
///
/// The value is `type/subtype`, each a restricted name of [RFC 6838, section
/// 4.2](https://www.rfc-editor.org/rfc/rfc6838#section-4.2) (a letter or digit, then up to 126 of letters,
/// digits and ``!#$&-^_.+``), followed by any number of `; name=value` parameters, where the value is a token
/// or a quoted string. Only visible ASCII and spaces are allowed, so it is a valid header value on every
/// broker. Write a literal with [`content_type!`](crate::content_type!), which checks it at compile time; parse
/// one read at run time with [`ContentType::parse`].
///
/// ```
/// use pges_core::event;
///
/// const PROTOBUF: event::ContentType = pges_core::content_type!("application/x-protobuf");
/// let configured = event::ContentType::parse("application/json; charset=utf-8")?;
///
/// assert_eq!(PROTOBUF.as_str(), "application/x-protobuf");
/// assert_eq!(configured.as_str(), "application/json; charset=utf-8");
/// assert!(event::ContentType::parse("json").is_err());
/// # Ok::<(), event::ContentTypeError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ContentType(Cow<'static, str>);

impl ContentType {
    /// `application/json`, what the `json` codec writes.
    pub const JSON: Self = Self(Cow::Borrowed("application/json"));

    /// The longest media type accepted, in bytes.
    pub const MAX_LEN: usize = 255;

    /// Validates a static media type. It is a `const fn`; for a literal,
    /// [`content_type!`](crate::content_type!) turns an invalid one into a compile error instead.
    pub const fn new(media_type: &'static str) -> Result<Self, ContentTypeError> {
        match validate_content_type(media_type.as_bytes()) {
            Ok(()) => Ok(Self(Cow::Borrowed(media_type))),
            Err(error) => Err(error),
        }
    }

    pub(crate) const fn borrowed(media_type: &'static str) -> Self {
        Self(Cow::Borrowed(media_type))
    }

    /// Validates a media type read at run time, such as from configuration.
    pub fn parse(media_type: impl Into<String>) -> Result<Self, ContentTypeError> {
        let media_type = media_type.into();
        validate_content_type(media_type.as_bytes())?;

        Ok(Self(Cow::Owned(media_type)))
    }

    /// The media type as written.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ContentType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for ContentType {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl std::str::FromStr for ContentType {
    type Err = ContentTypeError;

    fn from_str(media_type: &str) -> Result<Self, Self::Err> {
        Self::parse(media_type)
    }
}

/// Why a string is not a [`ContentType`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ContentTypeError {
    /// The string is empty.
    #[error("a content type cannot be empty")]
    Empty,
    /// The string is longer than [`ContentType::MAX_LEN`] bytes.
    #[error("a content type is at most 255 bytes")]
    TooLong,
    /// The string is not `type/subtype` with optional `; name=value` parameters.
    #[error(
        "a content type is type/subtype with optional ; name=value parameters, in visible ASCII"
    )]
    Malformed,
}

/// A [`ContentType`] from a literal, checked at compile time.
///
/// ```
/// const AVRO: pges_core::event::ContentType = pges_core::content_type!("application/avro");
/// ```
///
/// ```compile_fail
/// let invalid = pges_core::content_type!("avro");
/// ```
#[macro_export]
macro_rules! content_type {
    ($media_type:expr $(,)?) => {{
        const MEDIA_TYPE: $crate::event::ContentType = $crate::__private::content_type($media_type);

        MEDIA_TYPE
    }};
}

/// The longest type or subtype of a media type (RFC 6838, section 4.2).
const MAX_RESTRICTED_NAME: usize = 127;

pub(crate) const fn validate_content_type(bytes: &[u8]) -> Result<(), ContentTypeError> {
    if bytes.is_empty() {
        return Err(ContentTypeError::Empty);
    }
    if bytes.len() > ContentType::MAX_LEN {
        return Err(ContentTypeError::TooLong);
    }

    let Some(at) = restricted_name(bytes, 0) else {
        return Err(ContentTypeError::Malformed);
    };
    if at >= bytes.len() || bytes[at] != b'/' {
        return Err(ContentTypeError::Malformed);
    }
    let Some(mut at) = restricted_name(bytes, at + 1) else {
        return Err(ContentTypeError::Malformed);
    };
    loop {
        at = spaces(bytes, at);
        if at == bytes.len() {
            return Ok(());
        }
        if bytes[at] != b';' {
            return Err(ContentTypeError::Malformed);
        }
        at = spaces(bytes, at + 1);
        let Some(name_end) = token(bytes, at) else {
            return Err(ContentTypeError::Malformed);
        };
        if name_end >= bytes.len() || bytes[name_end] != b'=' {
            return Err(ContentTypeError::Malformed);
        }
        let value = name_end + 1;
        let end = if value < bytes.len() && bytes[value] == b'"' {
            quoted_string(bytes, value + 1)
        } else {
            token(bytes, value)
        };
        let Some(end) = end else {
            return Err(ContentTypeError::Malformed);
        };
        at = end;
    }
}

/// The end of the restricted name starting at `at`, if one does.
const fn restricted_name(bytes: &[u8], at: usize) -> Option<usize> {
    if at >= bytes.len() || !bytes[at].is_ascii_alphanumeric() {
        return None;
    }
    let mut end = at + 1;
    while end < bytes.len()
        && (bytes[end].is_ascii_alphanumeric()
            || matches!(
                bytes[end],
                b'!' | b'#' | b'$' | b'&' | b'-' | b'^' | b'_' | b'.' | b'+'
            ))
    {
        end += 1;
    }

    if end - at > MAX_RESTRICTED_NAME {
        None
    } else {
        Some(end)
    }
}

/// The end of the RFC 9110 token starting at `at`, if one does.
const fn token(bytes: &[u8], at: usize) -> Option<usize> {
    let mut end = at;
    while end < bytes.len()
        && (bytes[end].is_ascii_alphanumeric()
            || matches!(
                bytes[end],
                b'!' | b'#'
                    | b'$'
                    | b'%'
                    | b'&'
                    | b'\''
                    | b'*'
                    | b'+'
                    | b'-'
                    | b'.'
                    | b'^'
                    | b'_'
                    | b'`'
                    | b'|'
                    | b'~'
            ))
    {
        end += 1;
    }

    if end == at { None } else { Some(end) }
}

/// The end of the quoted string whose content starts at `at`, after its closing quote. Only visible ASCII
/// and spaces, with `\` escaping one of them.
const fn quoted_string(bytes: &[u8], mut at: usize) -> Option<usize> {
    while at < bytes.len() {
        match bytes[at] {
            b'"' => return Some(at + 1),
            b'\\' if at + 1 < bytes.len() && is_visible_or_space(bytes[at + 1]) => at += 2,
            byte if is_visible_or_space(byte) && byte != b'\\' => at += 1,
            _ => return None,
        }
    }

    None
}

const fn is_visible_or_space(byte: u8) -> bool {
    byte == b' ' || byte.is_ascii_graphic()
}

const fn spaces(bytes: &[u8], mut at: usize) -> usize {
    while at < bytes.len() && bytes[at] == b' ' {
        at += 1;
    }

    at
}

/// The result of decoding stored event data.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Decoded<E> {
    /// A known event.
    Event(E),
    /// A type name or schema version this code does not know, written by a newer writer. Not an error.
    Unknown {
        /// The stored type name.
        type_name: String,
        /// The stored schema version.
        schema_version: SchemaVersion,
    },
}

/// What a reader does with [`Decoded::Unknown`] events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum OnUnknown {
    /// Ignore them and continue.
    Skip,
    /// Stop with an error. The default for loading aggregates, whose state would otherwise be wrong.
    #[default]
    Fail,
}

/// Prefix reserved for system event types, such as [`STREAM_DELETED`].
pub const SYSTEM_PREFIX: &str = "$";

/// The type name of the system event a stream deletion appends to the stream, in the stream's category.
/// Subscribers receive it as a system event, not through an application's event type.
pub const STREAM_DELETED: &str = "$stream-deleted";

/// Whether a type name is a system event type.
pub fn is_system_type(type_name: &str) -> bool {
    type_name.starts_with(SYSTEM_PREFIX)
}

/// The error a codec or upcaster reports.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// An event could not be encoded or decoded.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CodecError {
    /// The codec could not encode the event.
    #[error("could not encode {type_name}")]
    Encode {
        /// The event's type name.
        type_name: &'static str,
        /// The codec's error.
        source: BoxError,
    },
    /// The codec or an upcaster could not decode stored data.
    #[error("could not decode {type_name} version {schema_version}")]
    Decode {
        /// The stored type name.
        type_name: String,
        /// The stored schema version.
        schema_version: SchemaVersion,
        /// The codec's or upcaster's error.
        source: BoxError,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_types() {
        let valid = [
            "application/json",
            "application/vnd.orders+json",
            "text/plain; charset=utf-8",
            "text/plain;charset=UTF-8",
            "application/x-protobuf; proto=shop.Order; encoding=\"a \\\"b\\\" c\"",
            "a/b",
        ];
        for media_type in valid {
            assert_eq!(
                ContentType::parse(media_type).map(|parsed| parsed.to_string()),
                Ok(media_type.to_owned()),
                "{media_type}"
            );
        }

        let malformed = [
            "json",
            "/json",
            "application/",
            "application/json;",
            "application/json; charset",
            "application/json; charset=",
            "application/json; charset=\"utf-8",
            "application/json charset=utf-8",
            "application /json",
            "application/json\t; a=b",
            "application/js\u{f6}n",
            "application/json\r\n",
            ".application/json",
        ];
        for media_type in malformed {
            assert_eq!(
                ContentType::parse(media_type),
                Err(ContentTypeError::Malformed),
                "{media_type:?}"
            );
        }
        assert_eq!(ContentType::parse(""), Err(ContentTypeError::Empty));
        let long = format!("a/{}", "b".repeat(ContentType::MAX_LEN));
        assert_eq!(ContentType::parse(long), Err(ContentTypeError::TooLong));
        let long_subtype = format!("a/{}", "b".repeat(MAX_RESTRICTED_NAME + 1));
        assert_eq!(
            ContentType::parse(long_subtype),
            Err(ContentTypeError::Malformed)
        );
    }

    #[test]
    fn content_type_constants() {
        const JSON: ContentType = crate::content_type!("application/json");

        assert_eq!(JSON, ContentType::JSON);
        assert_eq!(
            ContentType::new("text/plain").unwrap().as_str(),
            "text/plain"
        );
        assert_eq!("a/b".parse::<ContentType>().unwrap().as_ref(), "a/b");
    }
}
