//! Support for the crate's literal macros. Not part of the public API: it changes without notice.

#[cfg(feature = "kafka")]
use crate::kafka;
#[cfg(feature = "nats")]
use crate::nats;
use crate::wire;

/// The extension name behind [`extension_name!`](crate::extension_name!). It panics on an invalid one, which
/// in the macro's `const` is a compile error: matching on [`wire::ExtensionName::new`] there cannot compile,
/// as the `Result` holds a type with a destructor.
pub const fn extension_name(name: &'static str) -> wire::ExtensionName {
    match wire::validate_extension_name(name.as_bytes()) {
        Ok(()) => wire::ExtensionName::borrowed(name),
        #[allow(clippy::panic)]
        Err(_) => panic!(
            "invalid extension name: lower-case ASCII letters and digits, a letter first, at most 20, not \
             reserved"
        ),
    }
}

/// The topic prefix behind [`topic_prefix!`](crate::topic_prefix!); it panics on an invalid one.
#[cfg(feature = "kafka")]
pub const fn topic_prefix(prefix: &'static str) -> kafka::TopicPrefix {
    match kafka::validate_topic(prefix.as_bytes(), kafka::TopicPrefix::MAX_LEN) {
        Ok(()) => kafka::TopicPrefix::borrowed(prefix),
        #[allow(clippy::panic)]
        Err(_) => panic!("invalid topic prefix: 1 to 208 ASCII letters, digits, '.', '_' and '-'"),
    }
}

/// The topic behind [`topic!`](crate::topic!); it panics on an invalid one.
#[cfg(feature = "kafka")]
pub const fn topic(topic: &'static str) -> kafka::Topic {
    match kafka::validate_topic(topic.as_bytes(), kafka::MAX_TOPIC_LEN) {
        Ok(()) => kafka::Topic::borrowed(topic),
        #[allow(clippy::panic)]
        Err(_) => panic!(
            "invalid topic: 1 to 249 ASCII letters, digits, '.', '_' and '-', not '.' or '..'"
        ),
    }
}

/// The subject prefix behind [`subject_prefix!`](crate::subject_prefix!); it panics on an invalid one.
#[cfg(feature = "nats")]
pub const fn subject_prefix(prefix: &'static str) -> nats::SubjectPrefix {
    match nats::validate_subject(prefix.as_bytes()) {
        Ok(()) => nats::SubjectPrefix::borrowed(prefix),
        #[allow(clippy::panic)]
        Err(_) => panic!(
            "invalid subject prefix: dot-separated non-empty tokens of visible ASCII, without * or >"
        ),
    }
}

/// The subject behind [`subject!`](crate::subject!); it panics on an invalid one.
#[cfg(feature = "nats")]
pub const fn subject(subject: &'static str) -> nats::Subject {
    match nats::validate_subject(subject.as_bytes()) {
        Ok(()) => nats::Subject::borrowed(subject),
        #[allow(clippy::panic)]
        Err(_) => panic!(
            "invalid subject: dot-separated non-empty tokens of visible ASCII, without * or >"
        ),
    }
}
