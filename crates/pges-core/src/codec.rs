//! Codecs for event data. `#[derive(Event)]` calls these; hand-written [`crate::event::Event`] impls can too.

/// JSON through `serde_json`. Enabled by the `json` feature (on by default).
#[cfg(feature = "json")]
pub mod json {
    use serde::{Serialize, de::DeserializeOwned};

    use crate::event;

    /// The media type this codec writes: [`event::ContentType::JSON`].
    pub const CONTENT_TYPE: event::ContentType = event::ContentType::JSON;

    /// Turns the JSON of one schema version of an event into the JSON of the next version.
    ///
    /// An error makes decoding fail with [`event::CodecError::Decode`], naming the stored schema version.
    pub type Upcaster = fn(serde_json::Value) -> Result<serde_json::Value, event::BoxError>;

    /// Turns the JSON of one schema version of an event into the JSON of the version before it, so a writer
    /// can keep writing the older version until every reader decodes the newer one.
    ///
    /// An error makes encoding fail with [`event::CodecError::Encode`].
    pub type Downcaster = fn(serde_json::Value) -> Result<serde_json::Value, event::BoxError>;

    /// Appends `value` as JSON to `out`.
    pub fn encode<T: Serialize>(
        type_name: &'static str,
        value: &T,
        out: &mut Vec<u8>,
    ) -> Result<(), event::CodecError> {
        serde_json::to_writer(out, value).map_err(|source| event::CodecError::Encode {
            type_name,
            source: source.into(),
        })
    }

    /// Appends `value` as JSON to `out` at an older schema version: `downcasters[0]` takes `value`'s version
    /// to the one before it, and so on; the last one produces the version written. With no downcasters it
    /// behaves like [`encode`]. Fails with [`event::CodecError::Encode`] when `value` cannot be serialized or a
    /// downcaster fails. With downcasters the value goes through [`serde_json::Value`], as in
    /// [`decode_upcast`]: an integer beyond 64 bits fails to encode unless serde_json's
    /// `arbitrary_precision` feature is on.
    pub fn encode_downcast<T: Serialize>(
        type_name: &'static str,
        value: &T,
        downcasters: &[Downcaster],
        out: &mut Vec<u8>,
    ) -> Result<(), event::CodecError> {
        if downcasters.is_empty() {
            return encode(type_name, value, out);
        }

        let encode_error =
            |source: event::BoxError| event::CodecError::Encode { type_name, source };
        let mut value =
            serde_json::to_value(value).map_err(|source| encode_error(source.into()))?;
        for downcaster in downcasters {
            value = downcaster(value).map_err(encode_error)?;
        }

        encode(type_name, &value, out)
    }

    /// Reads `T` from JSON.
    pub fn decode<T: DeserializeOwned>(
        type_name: &str,
        schema_version: event::SchemaVersion,
        data: &[u8],
    ) -> Result<T, event::CodecError> {
        serde_json::from_slice(data)
            .map_err(|source| decode_error(type_name, schema_version, source))
    }

    /// Reads JSON written at an older `schema_version`, applies `upcasters` in order, and reads `T` from the
    /// result.
    ///
    /// `upcasters[0]` takes `schema_version` to `schema_version + 1`, and so on; the last one must produce
    /// the shape of `T`. With no upcasters it behaves like [`decode`]. Fails with
    /// [`event::CodecError::Decode`] when the data is not JSON, an upcaster fails, or the upcast value is not
    /// a valid `T`.
    ///
    /// With upcasters the data goes through [`serde_json::Value`], which keeps the last of duplicate keys
    /// and holds an integer beyond 64 bits (an `i128` or `u128` field) only as a float, so reading it back
    /// into an integer fails. Enable serde_json's `arbitrary_precision` feature in your own `Cargo.toml` to
    /// keep such integers exact. Data at the current version is read directly, so there a duplicate key is
    /// an error, as in [`decode`], and wide integers need nothing.
    pub fn decode_upcast<T: DeserializeOwned>(
        type_name: &str,
        schema_version: event::SchemaVersion,
        data: &[u8],
        upcasters: &[Upcaster],
    ) -> Result<T, event::CodecError> {
        // `serde_json::Value` holds integers beyond 64 bits as floats, so data that needs no upcasting is
        // read straight from the bytes.
        if upcasters.is_empty() {
            return decode(type_name, schema_version, data);
        }

        let mut value: serde_json::Value = decode(type_name, schema_version, data)?;

        for upcaster in upcasters {
            value = upcaster(value).map_err(|source| event::CodecError::Decode {
                type_name: type_name.to_owned(),
                schema_version,
                source,
            })?;
        }

        serde_json::from_value(value)
            .map_err(|source| decode_error(type_name, schema_version, source))
    }

    fn decode_error(
        type_name: &str,
        schema_version: event::SchemaVersion,
        source: serde_json::Error,
    ) -> event::CodecError {
        event::CodecError::Decode {
            type_name: type_name.to_owned(),
            schema_version,
            source: source.into(),
        }
    }

    #[cfg(test)]
    mod tests {
        use serde::{Deserialize, Serialize};

        use super::*;

        fn v(n: u16) -> event::SchemaVersion {
            event::SchemaVersion::new(n).unwrap()
        }

        #[derive(Debug, PartialEq, Deserialize)]
        struct Note {
            text: String,
            pinned: bool,
        }

        fn rename_body(mut value: serde_json::Value) -> Result<serde_json::Value, event::BoxError> {
            let object = value.as_object_mut().ok_or("not an object")?;
            let body = object.remove("body").ok_or("no body")?;
            object.insert("text".into(), body);

            Ok(value)
        }

        fn add_pinned(mut value: serde_json::Value) -> Result<serde_json::Value, event::BoxError> {
            let object = value.as_object_mut().ok_or("not an object")?;
            object.insert("pinned".into(), false.into());

            Ok(value)
        }

        #[test]
        fn upcasters_run_in_order() {
            let note: Note = decode_upcast(
                "note",
                v(1),
                br#"{"body":"hi"}"#,
                &[rename_body, add_pinned],
            )
            .unwrap();

            assert_eq!(
                note,
                Note {
                    text: "hi".into(),
                    pinned: false
                }
            );
        }

        #[test]
        fn no_upcasters_is_a_plain_decode() {
            let note: Note =
                decode_upcast("note", v(3), br#"{"text":"hi","pinned":true}"#, &[]).unwrap();

            assert!(note.pinned);
        }

        #[test]
        fn upcaster_errors_name_the_stored_version() {
            let error = decode_upcast::<Note>(
                "note",
                v(1),
                br#"{"text":"hi"}"#,
                &[rename_body, add_pinned],
            )
            .unwrap_err();

            assert!(
                matches!(
                    &error,
                    event::CodecError::Decode { type_name, schema_version, .. }
                        if type_name == "note" && schema_version.get() == 1
                ),
                "{error}"
            );
        }

        #[test]
        fn an_upcast_value_of_the_wrong_shape_is_an_error() {
            let error = decode_upcast::<Note>("note", v(2), br#"{"text":"hi"}"#, &[]).unwrap_err();

            assert!(
                matches!(
                    error,
                    event::CodecError::Decode { schema_version, .. } if schema_version.get() == 2
                ),
                "{error}"
            );
        }

        #[derive(Serialize)]
        struct NoteV3 {
            text: String,
            pinned: bool,
        }

        fn drop_pinned(mut value: serde_json::Value) -> Result<serde_json::Value, event::BoxError> {
            value
                .as_object_mut()
                .ok_or("not an object")?
                .remove("pinned");

            Ok(value)
        }

        fn rename_text(mut value: serde_json::Value) -> Result<serde_json::Value, event::BoxError> {
            let object = value.as_object_mut().ok_or("not an object")?;
            let text = object.remove("text").ok_or("no text")?;
            object.insert("body".into(), text);

            Ok(value)
        }

        #[test]
        fn downcasters_run_in_order_and_upcasting_reads_the_result_back() {
            let note = NoteV3 {
                text: "hi".into(),
                pinned: true,
            };
            let mut out = Vec::new();

            encode_downcast("note", &note, &[drop_pinned, rename_text], &mut out).unwrap();

            assert_eq!(out, br#"{"body":"hi"}"#);
            let read: Note = decode_upcast("note", v(1), &out, &[rename_body, add_pinned]).unwrap();
            assert_eq!(
                read,
                Note {
                    text: "hi".into(),
                    pinned: false
                }
            );
        }

        #[derive(Debug, Serialize, Deserialize)]
        struct Wide {
            amount: u128,
        }

        fn unchanged(value: serde_json::Value) -> Result<serde_json::Value, event::BoxError> {
            Ok(value)
        }

        /// An integer beyond 64 bits that goes through `serde_json::Value` is read back exactly or not at
        /// all, never as a rounded number.
        #[test]
        fn wide_integers_are_never_rounded_through_casters() {
            const WIDE: u128 = u128::MAX - 1;
            let data = format!(r#"{{"amount":{WIDE}}}"#);

            if let Ok(read) = decode_upcast::<Wide>("wide", v(1), data.as_bytes(), &[unchanged]) {
                assert_eq!(read.amount, WIDE);
            }
            let mut out = Vec::new();
            if encode_downcast("wide", &Wide { amount: WIDE }, &[unchanged], &mut out).is_ok() {
                assert_eq!(out, data.as_bytes());
            }
            let direct: Wide = decode_upcast("wide", v(1), data.as_bytes(), &[]).unwrap();
            assert_eq!(direct.amount, WIDE);
        }

        #[test]
        fn downcaster_errors_fail_the_encode() {
            let note = NoteV3 {
                text: "hi".into(),
                pinned: true,
            };
            let mut out = Vec::new();

            let error = encode_downcast(
                "note",
                &note,
                &[drop_pinned, drop_pinned, rename_text, rename_text],
                &mut out,
            )
            .unwrap_err();

            assert!(
                matches!(
                    error,
                    event::CodecError::Encode {
                        type_name: "note",
                        ..
                    }
                ),
                "{error}"
            );
        }
    }
}
