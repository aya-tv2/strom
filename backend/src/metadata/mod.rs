//! Timed metadata pushed into a running flow through the API.
//!
//! Three concerns stay apart:
//! - the format (this module and [`id3`]): what a valid item is, with no
//!   GStreamer and no knowledge of any block;
//! - getting items into the flow: a source block implements
//!   [`MetadataSource`] and registers it with
//!   `BlockBuildContext::register_metadata_source`, so the API reaches it
//!   through that handle and never through an element looked up by name;
//! - carrying the stream: whichever block takes the source's output pad
//!   (MPEG-TS/SRT Output's `metadata_in`) owns the muxing rules.

pub mod id3;

pub use id3::Id3Tag;

use base64::Engine;
use std::sync::Arc;
use strom_types::api::{Id3Payload, MetadataPushRequest};
use thiserror::Error;

/// One validated item of timed metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimedMetadata {
    Id3(Id3Tag),
}

impl TimedMetadata {
    pub fn into_bytes(self) -> Vec<u8> {
        match self {
            Self::Id3(tag) => tag.into_bytes(),
        }
    }

    /// The item in the API's form: `txxx` if it was built from text, else `raw`.
    pub fn to_request(&self) -> MetadataPushRequest {
        match self {
            Self::Id3(tag) => MetadataPushRequest::Id3(match tag.as_txxx() {
                Some((description, value)) => Id3Payload::Txxx {
                    description: description.to_string(),
                    value: value.to_string(),
                },
                None => Id3Payload::Raw(
                    base64::engine::general_purpose::STANDARD.encode(tag.as_bytes()),
                ),
            }),
        }
    }
}

impl TryFrom<MetadataPushRequest> for TimedMetadata {
    type Error = MetadataPushError;

    fn try_from(request: MetadataPushRequest) -> Result<Self, Self::Error> {
        match request {
            MetadataPushRequest::Id3(Id3Payload::Raw(data)) => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(data)
                    .map_err(|e| MetadataPushError::Invalid(format!("`raw` is not base64: {e}")))?;
                Id3Tag::from_raw(bytes)
                    .map(Self::Id3)
                    .map_err(MetadataPushError::Invalid)
            }
            MetadataPushRequest::Id3(Id3Payload::Txxx { description, value }) => {
                Id3Tag::txxx(&description, &value)
                    .map(Self::Id3)
                    .map_err(MetadataPushError::Invalid)
            }
        }
    }
}

/// What went wrong with a push. Each kind tells the caller what to do: fix
/// the request, address another block, or try again later.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum MetadataPushError {
    /// The item is malformed. Retrying the same request fails again.
    #[error("invalid metadata: {0}")]
    Invalid(String),
    /// The flow has no metadata source with this block id.
    #[error("block {0} is not a Timed Metadata block of this flow")]
    NoSuchSource(String),
    /// The flow is not running (stopped, or not started yet).
    #[error("flow not running: {0}")]
    FlowNotRunning(String),
    /// The flow exists but is not playing yet, so there is no running time to
    /// stamp the item with. Try again shortly.
    #[error("not ready: {0}")]
    NotReady(String),
}

/// A block that takes timed metadata from the API and puts it into its stream.
///
/// The block owns the timing: it stamps each item with the flow's running
/// time at the push and returns that time.
pub trait MetadataSource: Send + Sync {
    /// Push one item. Returns the running time (ns) the item was stamped with.
    fn push(&self, item: TimedMetadata) -> Result<u64, MetadataPushError>;

    /// The last item pushed and the running time (ns) that push returned,
    /// `None` before the first push.
    fn latest(&self) -> Option<(TimedMetadata, u64)>;
}

/// A shared handle to a registered [`MetadataSource`].
pub type MetadataSourceHandle = Arc<dyn MetadataSource>;

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: &str) -> MetadataPushRequest {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn txxx_request_builds_a_tag() {
        let req =
            parse(r#"{"format":"id3","payload":{"txxx":{"description":"cue","value":"hi"}}}"#);
        let item = TimedMetadata::try_from(req).unwrap();
        assert_eq!(item, TimedMetadata::Id3(Id3Tag::txxx("cue", "hi").unwrap()));
    }

    #[test]
    fn txxx_description_defaults_to_empty() {
        let req = parse(r#"{"format":"id3","payload":{"txxx":{"value":"hi"}}}"#);
        let item = TimedMetadata::try_from(req).unwrap();
        assert_eq!(item, TimedMetadata::Id3(Id3Tag::txxx("", "hi").unwrap()));
    }

    #[test]
    fn raw_request_round_trips() {
        let tag = Id3Tag::txxx("d", "x").unwrap();
        let b64 = base64::engine::general_purpose::STANDARD.encode(tag.as_bytes());
        let req = parse(&format!(
            r#"{{"format":"id3","payload":{{"raw":"{b64}"}}}}"#
        ));
        assert_eq!(
            TimedMetadata::try_from(req).unwrap(),
            TimedMetadata::Id3(tag)
        );
    }

    #[test]
    fn an_item_is_reported_in_the_form_it_was_pushed() {
        let tag = Id3Tag::txxx("d", "x").unwrap();
        let raw = base64::engine::general_purpose::STANDARD.encode(tag.as_bytes());
        for json in [
            r#"{"format":"id3","payload":{"txxx":{"description":"d","value":"x"}}}"#.to_string(),
            format!(r#"{{"format":"id3","payload":{{"raw":"{raw}"}}}}"#),
        ] {
            let item = TimedMetadata::try_from(parse(&json)).unwrap();
            assert_eq!(item.to_request(), parse(&json));
        }
    }

    #[test]
    fn a_request_with_both_or_neither_payload_does_not_parse() {
        let both = r#"{"format":"id3","payload":{"raw":"AAAA","txxx":{"value":"x"}}}"#;
        assert!(serde_json::from_str::<MetadataPushRequest>(both).is_err());
        let neither = r#"{"format":"id3","payload":{}}"#;
        assert!(serde_json::from_str::<MetadataPushRequest>(neither).is_err());
        let unknown = r#"{"format":"klv","payload":{"raw":"AAAA"}}"#;
        assert!(serde_json::from_str::<MetadataPushRequest>(unknown).is_err());
    }

    #[test]
    fn bad_payloads_are_invalid() {
        let not_b64 = parse(r#"{"format":"id3","payload":{"raw":"not base64!"}}"#);
        assert!(matches!(
            TimedMetadata::try_from(not_b64),
            Err(MetadataPushError::Invalid(_))
        ));
        // Valid base64, not an ID3 tag.
        let not_id3 = parse(r#"{"format":"id3","payload":{"raw":"AAAAAAAAAAAAAAAA"}}"#);
        assert!(matches!(
            TimedMetadata::try_from(not_id3),
            Err(MetadataPushError::Invalid(_))
        ));
        let nul = parse(r#"{"format":"id3","payload":{"txxx":{"value":"a\u0000b"}}}"#);
        assert!(matches!(
            TimedMetadata::try_from(nul),
            Err(MetadataPushError::Invalid(_))
        ));
    }
}
