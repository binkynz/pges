//! The message contract every sink follows: [CloudEvents 1.0] in binary content mode.
//!
//! Each message is one CloudEvent. Its payload is the event's data; its attributes are headers, named and
//! encoded by the broker's protocol binding ([`Binding`]). [`Attribute`] lists the attributes the relay sets:
//!
//! - `specversion` is [`SPEC_VERSION`]; `id` is the [`MessageId`]; `source` is `pges:{category}`, the
//!   stream's category in the store ([`source`]); `subject` is the stream id; `type` is the event's type
//!   name, or [`STREAM_DELETED_TYPE`] for a deletion.
//! - An event also has `time` (when its commit was recorded, RFC 3339 UTC with milliseconds:
//!   `2026-11-30T19:02:39.500Z`), `datacontenttype`, and the extensions `pgesversion`, `pgescommit` and
//!   `pgesschemaversion`.
//! - Every message has the extension `pgesposition`, the event's position in the store's log.
//! - An event whose commit has them has `pgescorrelation`, `pgescausation`, and the [distributed tracing]
//!   extension's `traceparent` and `tracestate`. A trace value that is empty or holds a control character is
//!   left out, so every message decodes.
//!
//! Besides the attributes, an event with a trace carries it as the plain W3C `traceparent` and `tracestate`
//! headers, unencoded, when they are visible ASCII and spaces: tracing instrumentations of Kafka and NATS read
//! those. On NATS the `Nats-Msg-Id` is [`nats_msg_id`].
//!
//! A custom mapper adds extension attributes of its own ([`Extension`]); their names are checked by
//! [`ExtensionName`], which keeps them clear of the relay's.
//!
//! [CloudEvents 1.0]: https://github.com/cloudevents/spec/blob/main/cloudevents/spec.md
//! [distributed tracing]: https://github.com/cloudevents/spec/blob/main/cloudevents/extensions/distributed-tracing.md

use std::{borrow::Cow, fmt, time::SystemTime};

use pges_core::{category, event, position, stream, version};

/// The CloudEvents version the relay writes and reads, the `specversion` attribute.
pub const SPEC_VERSION: &str = "1.0";

/// The `type` of a deletion message: the store's own stream-deleted system event type. An application's
/// type names cannot start with `$`, so it never collides with one.
pub const STREAM_DELETED_TYPE: &str = event::STREAM_DELETED;

/// The URI scheme of the `source` attribute: `pges:{category}`.
pub const SOURCE_SCHEME: &str = "pges";

/// A broker protocol binding: how attributes become headers.
///
/// - [`Binding::Kafka`] ([Kafka binding]): header `ce_{name}`, except `datacontenttype`, which is
///   `content-type`. Values are UTF-8 strings, as they are.
/// - [`Binding::Nats`] ([NATS binding]): header `ce-{name}`, also for `datacontenttype`. Values are
///   percent-encoded: space, `"`, `%` and every character outside visible ASCII, as UTF-8 bytes, `%XX` in
///   upper case.
///
/// [Kafka binding]: https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/kafka-protocol-binding.md
/// [NATS binding]: https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/nats-protocol-binding.md
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Binding {
    /// The CloudEvents Kafka protocol binding.
    Kafka,
    /// The CloudEvents NATS protocol binding.
    Nats,
}

impl Binding {
    /// The prefix of an attribute's header name: `ce_` for Kafka, `ce-` for NATS.
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::Kafka => "ce_",
            Self::Nats => "ce-",
        }
    }
}

/// An attribute the relay sets or reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Attribute {
    /// `specversion`: [`SPEC_VERSION`].
    SpecVersion,
    /// `id`: the [`MessageId`].
    Id,
    /// `source`: `pges:{category}`, the stream's category in the store, also when a typed mapper publishes
    /// the event as another type.
    Source,
    /// `type`: the type name; as stored in raw mode, the mapped type's in typed mode, [`STREAM_DELETED_TYPE`]
    /// for a deletion.
    Type,
    /// `subject`: the stream id, also the message key.
    Subject,
    /// `time`: when the commit was recorded, RFC 3339 UTC, fixed width, `YYYY-MM-DDTHH:MM:SS.mmmZ`.
    /// Events only.
    Time,
    /// `datacontenttype`: the payload's media type. Events only.
    DataContentType,
    /// `pgesposition`: the event's position in the store's log, in decimal.
    Position,
    /// `pgesversion`: the event's version in its stream, in decimal. Consumers dedupe on it. Events only.
    Version,
    /// `pgescommit`: the id of the commit that wrote the event. Events only.
    Commit,
    /// `pgesschemaversion`: the payload's schema version, in decimal. Events only.
    SchemaVersion,
    /// `pgescorrelation`: the commit's correlation id, when it has one.
    Correlation,
    /// `pgescausation`: the commit's causation id, when it has one.
    Causation,
    /// `traceparent`: the W3C trace context the commit was appended in, when it carried one.
    TraceParent,
    /// `tracestate`: the W3C trace state, when the commit carried one.
    TraceState,
}

impl Attribute {
    /// Every attribute, in the order sinks write them.
    pub const ALL: [Self; 15] = [
        Self::SpecVersion,
        Self::Id,
        Self::Source,
        Self::Type,
        Self::Subject,
        Self::Time,
        Self::DataContentType,
        Self::Position,
        Self::Version,
        Self::Commit,
        Self::SchemaVersion,
        Self::Correlation,
        Self::Causation,
        Self::TraceParent,
        Self::TraceState,
    ];

    /// The attribute's CloudEvents name.
    pub const fn name(self) -> &'static str {
        match self {
            Self::SpecVersion => "specversion",
            Self::Id => "id",
            Self::Source => "source",
            Self::Type => "type",
            Self::Subject => "subject",
            Self::Time => "time",
            Self::DataContentType => "datacontenttype",
            Self::Position => "pgesposition",
            Self::Version => "pgesversion",
            Self::Commit => "pgescommit",
            Self::SchemaVersion => "pgesschemaversion",
            Self::Correlation => "pgescorrelation",
            Self::Causation => "pgescausation",
            Self::TraceParent => "traceparent",
            Self::TraceState => "tracestate",
        }
    }

    /// The header that carries the attribute on `binding`.
    pub const fn header(self, binding: Binding) -> &'static str {
        match (binding, self) {
            (Binding::Kafka, Self::SpecVersion) => "ce_specversion",
            (Binding::Kafka, Self::Id) => "ce_id",
            (Binding::Kafka, Self::Source) => "ce_source",
            (Binding::Kafka, Self::Type) => "ce_type",
            (Binding::Kafka, Self::Subject) => "ce_subject",
            (Binding::Kafka, Self::Time) => "ce_time",
            (Binding::Kafka, Self::DataContentType) => "content-type",
            (Binding::Kafka, Self::Position) => "ce_pgesposition",
            (Binding::Kafka, Self::Version) => "ce_pgesversion",
            (Binding::Kafka, Self::Commit) => "ce_pgescommit",
            (Binding::Kafka, Self::SchemaVersion) => "ce_pgesschemaversion",
            (Binding::Kafka, Self::Correlation) => "ce_pgescorrelation",
            (Binding::Kafka, Self::Causation) => "ce_pgescausation",
            (Binding::Kafka, Self::TraceParent) => "ce_traceparent",
            (Binding::Kafka, Self::TraceState) => "ce_tracestate",
            (Binding::Nats, Self::SpecVersion) => "ce-specversion",
            (Binding::Nats, Self::Id) => "ce-id",
            (Binding::Nats, Self::Source) => "ce-source",
            (Binding::Nats, Self::Type) => "ce-type",
            (Binding::Nats, Self::Subject) => "ce-subject",
            (Binding::Nats, Self::Time) => "ce-time",
            (Binding::Nats, Self::DataContentType) => "ce-datacontenttype",
            (Binding::Nats, Self::Position) => "ce-pgesposition",
            (Binding::Nats, Self::Version) => "ce-pgesversion",
            (Binding::Nats, Self::Commit) => "ce-pgescommit",
            (Binding::Nats, Self::SchemaVersion) => "ce-pgesschemaversion",
            (Binding::Nats, Self::Correlation) => "ce-pgescorrelation",
            (Binding::Nats, Self::Causation) => "ce-pgescausation",
            (Binding::Nats, Self::TraceParent) => "ce-traceparent",
            (Binding::Nats, Self::TraceState) => "ce-tracestate",
        }
    }
}

impl fmt::Display for Attribute {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The name of an extension attribute a custom mapper adds: lower-case ASCII letters and digits, starting
/// with a letter, at most [`ExtensionName::MAX_LEN`] characters, as CloudEvents requires of attribute names.
///
/// It cannot be `data`, a CloudEvents core attribute (`dataschema` included), one of the relay's
/// [`Attribute`]s, or start with `pges`, which the relay keeps for its own: an extension never overwrites an
/// attribute the wire contract defines. Write a literal with [`extension_name!`](crate::extension_name!),
/// which checks it at compile time; parse one read at run time with [`ExtensionName::parse`].
///
/// ```
/// use pges_relay::wire;
///
/// const TENANT: wire::ExtensionName = pges_relay::extension_name!("tenant");
///
/// assert_eq!(TENANT.as_str(), "tenant");
/// assert_eq!(wire::ExtensionName::parse("x-tenant"), Err(wire::ExtensionNameError::InvalidCharacter));
/// assert_eq!(wire::ExtensionName::parse("subject"), Err(wire::ExtensionNameError::Reserved));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ExtensionName(Cow<'static, str>);

impl ExtensionName {
    /// The longest name, in characters: CloudEvents' limit.
    pub const MAX_LEN: usize = 20;

    /// Validates a static name. It is a `const fn`; for a literal,
    /// [`extension_name!`](crate::extension_name!) turns an invalid one into a compile error instead.
    pub const fn new(name: &'static str) -> Result<Self, ExtensionNameError> {
        match validate_extension_name(name.as_bytes()) {
            Ok(()) => Ok(Self(Cow::Borrowed(name))),
            Err(error) => Err(error),
        }
    }

    /// Validates a name read at run time.
    pub fn parse(name: impl Into<String>) -> Result<Self, ExtensionNameError> {
        let name = name.into();
        validate_extension_name(name.as_bytes())?;

        Ok(Self(Cow::Owned(name)))
    }

    /// The name.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) const fn borrowed(name: &'static str) -> Self {
        Self(Cow::Borrowed(name))
    }
}

impl fmt::Display for ExtensionName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for ExtensionName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Why a string is not an [`ExtensionName`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ExtensionNameError {
    /// The name is empty.
    #[error("an extension name cannot be empty")]
    Empty,
    /// The name is longer than [`ExtensionName::MAX_LEN`].
    #[error("an extension name is at most 20 characters")]
    TooLong,
    /// The name does not start with a letter.
    #[error("an extension name starts with a lower-case letter")]
    InvalidStart,
    /// The name has a character other than a lower-case ASCII letter or a digit.
    #[error("an extension name has only lower-case ASCII letters and digits")]
    InvalidCharacter,
    /// The name is a CloudEvents or relay attribute, `data`, or starts with `pges`.
    #[error("the extension name is reserved: a CloudEvents or relay attribute, data, or pges*")]
    Reserved,
}

/// An [`ExtensionName`] from a literal, checked at compile time.
///
/// ```
/// const REGION: pges_relay::wire::ExtensionName = pges_relay::extension_name!("region");
/// ```
///
/// ```compile_fail
/// let reserved = pges_relay::extension_name!("pgestenant");
/// ```
#[macro_export]
macro_rules! extension_name {
    ($name:expr $(,)?) => {{
        const NAME: $crate::wire::ExtensionName = $crate::__private::extension_name($name);

        NAME
    }};
}

/// An extension attribute a custom mapper adds to a message: a name and a string value.
///
/// The value is a CloudEvents `String`: no control characters (U+0000 to U+001F, U+007F to U+009F) and no
/// Unicode noncharacters. Each binding then encodes it as it does the relay's own attributes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Extension {
    name: ExtensionName,
    value: String,
}

impl Extension {
    /// The extension `name` with `value`.
    ///
    /// # Errors
    ///
    /// [`ExtensionValueError`] when `value` holds a character a CloudEvents string cannot.
    pub fn new(name: ExtensionName, value: impl Into<String>) -> Result<Self, ExtensionValueError> {
        let value = value.into();
        if !is_valid_string(&value) {
            return Err(ExtensionValueError { name });
        }

        Ok(Self { name, value })
    }

    /// The name.
    pub fn name(&self) -> &ExtensionName {
        &self.name
    }

    /// The value.
    pub fn value(&self) -> &str {
        &self.value
    }
}

/// An extension value holds a control character or a Unicode noncharacter, which a CloudEvents string
/// cannot.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the value of extension {name} holds a control character or a Unicode noncharacter")]
#[non_exhaustive]
pub struct ExtensionValueError {
    /// The extension the value was for.
    pub name: ExtensionName,
}

/// A message id, the `id` attribute: unique per `source` and destination category, and the same for every copy
/// of a message, so a broker or consumer that dedupes on ids drops a republished copy.
///
/// It is `{destination}:{stream_id}:{version}` for an event and `{destination}:{stream_id}:deleted:{position}`
/// for a deletion, where the destination is the category a message is published under (the mapped type's in
/// typed mode). Two relays that publish the same event under different categories, a raw one and a typed one
/// say, so give it different ids. Two relays that publish under one category to different topics or subjects
/// give it the same id: a consumer of both dedupes per topic or subject. On NATS the `Nats-Msg-Id` is
/// `{subject}|{id}` ([`nats_msg_id`]), so one JetStream stream capturing several routes keeps each route's
/// copy.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MessageId(String);

impl MessageId {
    /// The id of an event message.
    pub fn event(
        destination: category::CategoryName,
        stream_id: stream::StreamId,
        version: version::Version,
    ) -> Self {
        Self(format!("{destination}:{stream_id}:{version}"))
    }

    /// The id of a deletion message.
    pub fn deletion(
        destination: category::CategoryName,
        stream_id: stream::StreamId,
        position: position::Position,
    ) -> Self {
        Self(format!("{destination}:{stream_id}:deleted:{position}"))
    }

    /// The id as text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for MessageId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// The `source` attribute of a message from `category`: `pges:{category}`, an absolute URI with the
/// [`SOURCE_SCHEME`]. It names the stream's category in the store, not a host: the same store reached
/// through any address gives the same source.
pub fn source(category: category::CategoryName) -> String {
    format!("{SOURCE_SCHEME}:{category}")
}

/// The category of a `source` attribute [`source`] wrote.
pub(crate) fn parse_source(source: &str) -> Option<category::CategoryName> {
    let category = source.strip_prefix(SOURCE_SCHEME)?.strip_prefix(':')?;

    category::CategoryName::parse(category).ok()
}

/// The last millisecond the `time` attribute's four-digit year can hold, 9999-12-31T23:59:59.999Z. A commit
/// id's 48-bit timestamp reaches past it (year 10889), so later times are clamped to keep the width fixed.
const MAX_TIME_MILLIS: u64 = 253_402_300_799_999;

/// Milliseconds in a UTC day: the `time` attribute ignores leap seconds, as Unix time does.
const MILLIS_PER_DAY: u64 = 86_400_000;

/// The `time` attribute's value, `YYYY-MM-DDTHH:MM:SS.mmmZ`. A time before the Unix epoch, which a commit id
/// cannot carry, is the epoch.
pub(crate) fn format_time(at: SystemTime) -> String {
    let millis = at
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
        .min(MAX_TIME_MILLIS);
    let (year, month, day) = civil_from_days(millis / MILLIS_PER_DAY);
    let of_day = millis % MILLIS_PER_DAY;
    let (hour, minute, second, milli) = (
        of_day / 3_600_000,
        of_day / 60_000 % 60,
        of_day / 1_000 % 60,
        of_day % 1_000,
    );

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{milli:03}Z")
}

/// `value` as a NATS header value: space, `"`, `%` and every character outside visible ASCII
/// percent-encoded, byte by byte of its UTF-8, in upper case. Borrowed when nothing needs encoding.
pub(crate) fn percent_encode(value: &str) -> Cow<'_, str> {
    if !value.bytes().any(needs_percent) {
        return Cow::Borrowed(value);
    }

    let mut encoded = String::with_capacity(value.len() + 8);
    for byte in value.bytes() {
        if needs_percent(byte) {
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
        } else {
            encoded.push(char::from(byte));
        }
    }

    Cow::Owned(encoded)
}

/// A NATS header value decoded: a double-quoted value unescaped first, then one round of percent-decoding.
/// `None` when a `%` is not followed by two hex digits, a quoted value is not closed, or the bytes are not
/// UTF-8 (an overlong encoding included).
pub(crate) fn percent_decode(value: &str) -> Option<Cow<'_, str>> {
    let unquoted = unquote(value)?;
    if !unquoted.contains('%') {
        return Some(unquoted);
    }

    let bytes = unquoted.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' {
            let high = hex_value(*bytes.get(at + 1)?)?;
            let low = hex_value(*bytes.get(at + 2)?)?;
            decoded.push(high << 4 | low);
            at += 3;
        } else {
            decoded.push(bytes[at]);
            at += 1;
        }
    }

    String::from_utf8(decoded).ok().map(Cow::Owned)
}

/// The `Nats-Msg-Id` of the message `id` published to `subject`: `{subject}|{id}`. A republished copy goes to
/// the same subject with the same id, so JetStream drops it; two routes of one event never share it. A subject
/// is visible ASCII, possibly with `|`, but an id has no `|`, so the last `|` splits the two.
pub fn nats_msg_id(subject: &str, id: &MessageId) -> String {
    format!("{subject}|{id}")
}

/// An event's `type` attribute: a type name an application event can have. Not empty, not starting with `$`
/// (the store's system types, such as [`STREAM_DELETED_TYPE`], which a consumer reads as a deletion), and a
/// CloudEvents `String` (no control characters, no Unicode noncharacters).
///
/// The relay's mappers take it from the stored event or the mapped type, which the store already checks; a
/// custom mapper that builds a [`Body::Event`](crate::message::Body::Event) itself parses one with
/// [`TypeName::parse`].
///
/// ```
/// use pges_relay::wire;
///
/// assert_eq!(wire::TypeName::parse("order.placed")?.as_str(), "order.placed");
/// assert_eq!(wire::TypeName::parse("$stream-deleted"), Err(wire::TypeNameError::Reserved));
/// # Ok::<(), wire::TypeNameError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TypeName(Cow<'static, str>);

impl TypeName {
    /// Validates a type name.
    pub fn parse(name: impl Into<Cow<'static, str>>) -> Result<Self, TypeNameError> {
        let name = name.into();
        if name.is_empty() {
            return Err(TypeNameError::Empty);
        }
        if event::is_system_type(&name) {
            return Err(TypeNameError::Reserved);
        }
        if !is_valid_string(&name) {
            return Err(TypeNameError::InvalidCharacter);
        }

        Ok(Self(name))
    }

    /// The type name.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// A type name the store or an event type already checked: an application type name, not empty and not
    /// a system name.
    pub(crate) fn trusted(name: impl Into<Cow<'static, str>>) -> Self {
        let name = name.into();
        debug_assert!(
            Self::parse(name.clone()).is_ok(),
            "an untrusted type name: {name}"
        );

        Self(name)
    }
}

impl fmt::Display for TypeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for TypeName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Why a string is not a [`TypeName`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TypeNameError {
    /// The name is empty.
    #[error("a type name cannot be empty")]
    Empty,
    /// The name starts with `$`, the store's system types.
    #[error("a type name starting with $ is a system type")]
    Reserved,
    /// The name holds a control character or a Unicode noncharacter.
    #[error("a type name holds a control character or a Unicode noncharacter")]
    InvalidCharacter,
}

/// Whether `value` can be sent as a plain header on every binding: non-empty, visible ASCII and spaces. The
/// plain `traceparent` and `tracestate` headers are sent only when they are.
pub(crate) fn is_plain_header_value(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|b| b == b' ' || b.is_ascii_graphic())
}

/// Whether `value` is a CloudEvents `String`: no control characters and no Unicode noncharacters.
pub(crate) fn is_valid_string(value: &str) -> bool {
    value.chars().all(|c| {
        let code = u32::from(c);
        let control = code <= 0x1f || (0x7f..=0x9f).contains(&code);
        let noncharacter = (0xfdd0..=0xfdef).contains(&code) || code & 0xfffe == 0xfffe;
        !control && !noncharacter
    })
}

const HEX: &[u8; 16] = b"0123456789ABCDEF";

fn needs_percent(byte: u8) -> bool {
    !byte.is_ascii_graphic() || byte == b'"' || byte == b'%'
}

fn hex_value(digit: u8) -> Option<u8> {
    match digit {
        b'0'..=b'9' => Some(digit - b'0'),
        b'a'..=b'f' => Some(digit - b'a' + 10),
        b'A'..=b'F' => Some(digit - b'A' + 10),
        _ => None,
    }
}

/// `value` without its double quotes and with its backslash escapes resolved, when it is a quoted string
/// (RFC 7230, section 3.2.6); as it is otherwise.
fn unquote(value: &str) -> Option<Cow<'_, str>> {
    let Some(inner) = value.strip_prefix('"') else {
        return Some(Cow::Borrowed(value));
    };

    let mut unquoted = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        match c {
            '"' => return chars.as_str().is_empty().then_some(Cow::Owned(unquoted)),
            '\\' => unquoted.push(chars.next()?),
            c => unquoted.push(c),
        }
    }

    None
}

/// The rule behind [`ExtensionName`]: CloudEvents' attribute naming rule, a letter first, and none of the
/// names the wire contract uses.
pub(crate) const fn validate_extension_name(name: &[u8]) -> Result<(), ExtensionNameError> {
    if name.is_empty() {
        return Err(ExtensionNameError::Empty);
    }
    if name.len() > ExtensionName::MAX_LEN {
        return Err(ExtensionNameError::TooLong);
    }
    if !name[0].is_ascii_lowercase() {
        return Err(ExtensionNameError::InvalidStart);
    }
    let mut at = 1;
    while at < name.len() {
        if !name[at].is_ascii_lowercase() && !name[at].is_ascii_digit() {
            return Err(ExtensionNameError::InvalidCharacter);
        }
        at += 1;
    }

    if starts_with(name, b"pges") {
        return Err(ExtensionNameError::Reserved);
    }
    let mut reserved = 0;
    while reserved < RESERVED.len() {
        if equals(name, RESERVED[reserved].as_bytes()) {
            return Err(ExtensionNameError::Reserved);
        }
        reserved += 1;
    }

    Ok(())
}

/// CloudEvents' core attributes and `data`, and the relay's attributes that do not start with `pges`.
const RESERVED: &[&str] = &[
    "specversion",
    "id",
    "source",
    "type",
    "subject",
    "time",
    "datacontenttype",
    "dataschema",
    "data",
    "traceparent",
    "tracestate",
];

const fn starts_with(name: &[u8], prefix: &[u8]) -> bool {
    if name.len() < prefix.len() {
        return false;
    }
    let mut at = 0;
    while at < prefix.len() {
        if name[at] != prefix[at] {
            return false;
        }
        at += 1;
    }

    true
}

const fn equals(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && starts_with(a, b)
}

/// The proleptic Gregorian date of a day count since 1970-01-01 (Howard Hinnant's `civil_from_days`, for
/// non-negative days).
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let day_of_era = z % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);

    (year, month, day)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn at(millis: u64) -> String {
        format_time(SystemTime::UNIX_EPOCH + Duration::from_millis(millis))
    }

    #[test]
    fn time_edges() {
        assert_eq!(at(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(at(951_782_400_000), "2000-02-29T00:00:00.000Z");
        assert_eq!(at(4_107_542_399_999), "2100-02-28T23:59:59.999Z");
        assert_eq!(at(4_107_542_400_000), "2100-03-01T00:00:00.000Z");
        assert_eq!(at(MAX_TIME_MILLIS), "9999-12-31T23:59:59.999Z");
        assert_eq!(at((1 << 48) - 1), "9999-12-31T23:59:59.999Z");
        assert_eq!(
            format_time(SystemTime::UNIX_EPOCH - Duration::from_secs(1)),
            "1970-01-01T00:00:00.000Z"
        );
    }

    #[test]
    fn extension_names() {
        for valid in [
            "tenant",
            "a",
            "region2",
            "abcdefghijklmnopqrst",
            "pge",
            "datax",
        ] {
            assert_eq!(
                ExtensionName::parse(valid).map(|name| name.to_string()),
                Ok(valid.to_owned())
            );
        }
        let invalid = [
            ("", ExtensionNameError::Empty),
            ("abcdefghijklmnopqrstu", ExtensionNameError::TooLong),
            ("1tenant", ExtensionNameError::InvalidStart),
            ("Tenant", ExtensionNameError::InvalidStart),
            ("tenAnt", ExtensionNameError::InvalidCharacter),
            ("x-tenant", ExtensionNameError::InvalidCharacter),
            ("x_tenant", ExtensionNameError::InvalidCharacter),
            ("caf\u{e9}", ExtensionNameError::InvalidCharacter),
            ("pgesversion", ExtensionNameError::Reserved),
            ("pgestenant", ExtensionNameError::Reserved),
            ("data", ExtensionNameError::Reserved),
            ("dataschema", ExtensionNameError::Reserved),
        ];
        for (name, error) in invalid {
            assert_eq!(ExtensionName::parse(name), Err(error), "{name:?}");
        }
        for attribute in Attribute::ALL {
            assert_eq!(
                ExtensionName::parse(attribute.name()),
                Err(ExtensionNameError::Reserved),
                "{attribute}"
            );
        }
        const TENANT: ExtensionName = crate::extension_name!("tenant");
        assert_eq!(TENANT, ExtensionName::new("tenant").unwrap());
    }

    #[test]
    fn extension_values() {
        let tenant = crate::extension_name!("tenant");
        let fine = Extension::new(tenant.clone(), "Caf\u{e9} \"7\" 100%").unwrap();
        assert_eq!(fine.name(), &tenant);
        assert_eq!(fine.value(), "Caf\u{e9} \"7\" 100%");
        for bad in [
            "a\nb",
            "a\tb",
            "\u{7f}",
            "\u{85}",
            "\u{fdd0}",
            "\u{fffe}",
            "\u{1ffff}",
        ] {
            assert_eq!(
                Extension::new(tenant.clone(), bad),
                Err(ExtensionValueError {
                    name: tenant.clone()
                }),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn attribute_names_follow_cloudevents() {
        for attribute in Attribute::ALL {
            let name = attribute.name();
            assert!(
                (1..=20).contains(&name.len())
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit()),
                "{name}"
            );
            assert_eq!(
                attribute.header(Binding::Nats),
                format!("ce-{name}"),
                "{name}"
            );
            let kafka = if attribute == Attribute::DataContentType {
                "content-type".to_owned()
            } else {
                format!("ce_{name}")
            };
            assert_eq!(attribute.header(Binding::Kafka), kafka);
        }
    }

    #[test]
    fn percent_encoding_follows_the_nats_binding() {
        assert_eq!(
            percent_encode("Euro \u{20ac} \u{1f600}"),
            "Euro%20%E2%82%AC%20%F0%9F%98%80"
        );
        assert_eq!(percent_encode("a\"b%c"), "a%22b%25c");
        assert!(matches!(percent_encode("order.placed"), Cow::Borrowed(_)));

        for value in [
            "Euro \u{20ac} \u{1f600}",
            "a\"b%c",
            "plain",
            "",
            "100% sure",
        ] {
            assert_eq!(percent_decode(&percent_encode(value)).unwrap(), value);
        }
        // Lower-case hex, needless encoding and the quoted form of older writers are accepted.
        assert_eq!(percent_decode("%e2%82%ac").unwrap(), "\u{20ac}");
        assert_eq!(percent_decode("%61").unwrap(), "a");
        assert_eq!(percent_decode(r#""a \"b\" c""#).unwrap(), r#"a "b" c"#);
        assert_eq!(percent_decode(r#""a%20b""#).unwrap(), "a b");
        // Overlong UTF-8, a broken escape and an unclosed quote are refused.
        for bad in ["%C0%A0", "%", "%4", "%zz", "\"open", "\"a\"b"] {
            assert_eq!(percent_decode(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn sources_and_ids() {
        let orders = pges_core::category!("orders");
        let stream_id = stream::StreamId::new_v7();

        assert_eq!(source(orders), "pges:orders");
        assert_eq!(parse_source("pges:orders"), Some(orders));
        for bad in [
            "orders",
            "pges:",
            "pges:Orders",
            "http:orders",
            "pges//orders",
        ] {
            assert_eq!(parse_source(bad), None, "{bad}");
        }
        assert_eq!(
            MessageId::event(orders, stream_id, version::Version::new(3).unwrap()).as_str(),
            format!("orders:{stream_id}:3")
        );
        assert_eq!(
            MessageId::deletion(orders, stream_id, position::Position::new(9).unwrap()).to_string(),
            format!("orders:{stream_id}:deleted:9")
        );
    }
}
