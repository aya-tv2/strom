//! Timed Metadata block: a source of timed ID3 metadata that the API
//! pushes into, `POST /api/flows/{flow_id}/blocks/{block_id}/metadata`.
//!
//! Each item is stamped with the flow's running time at the push and goes out
//! on `metadata_out`, a normal pad, so the flow graph shows where it goes.
//! The block knows nothing about its consumer: muxing rules (PID, PCR) belong
//! to the block that takes the stream, such as MPEG-TS/SRT Output's
//! `metadata_in`.
//!
//! Chain: `appsrc (live) -> tee (allow-not-linked=true) -> metadata_out`

use crate::blocks::{BlockBuildContext, BlockBuildError, BlockBuildResult, BlockBuilder};
use crate::metadata::{MetadataPushError, MetadataSource, TimedMetadata};
use gstreamer as gst;
use gstreamer::prelude::*;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use strom_types::element::ElementPadRef;
use strom_types::{block::*, PropertyValue, *};
use tracing::info;

/// Block definition id.
pub const BLOCK_ID: &str = "builtin.timed_metadata";

/// Bytes the appsrc may queue. Items are small (an ID3 tag is at most 32 KiB)
/// and the stream is sparse, so this holds many seconds of pushes.
const MAX_QUEUED_BYTES: u64 = 1024 * 1024;

/// Timed Metadata block builder.
pub struct TimedMetadataBuilder;

impl BlockBuilder for TimedMetadataBuilder {
    fn build(
        &self,
        instance_id: &str,
        _properties: &HashMap<String, PropertyValue>,
        ctx: &BlockBuildContext,
    ) -> Result<BlockBuildResult, BlockBuildError> {
        info!("Building Timed Metadata block instance: {}", instance_id);

        let caps = gst::Caps::builder("meta/x-id3")
            .field("parsed", true)
            .build();

        // A live appsrc that reports a real maximum latency: one at its
        // defaults reports 0, and an aggregator downstream (mpegtsmux) takes
        // the smallest maximum of its inputs ("Reported Latency" in
        // docs/BLOCK_GUIDELINES.md). The block stamps each buffer itself, so
        // it can tell the caller which time the item got.
        let appsrc_id = format!("{}:appsrc", instance_id);
        let appsrc = crate::blocks::live_bridge_appsrc(MAX_QUEUED_BYTES)
            .name(&appsrc_id)
            .caps(&caps)
            .build();

        let tee_id = format!("{}:tee", instance_id);
        let tee = gst::ElementFactory::make("tee")
            .name(&tee_id)
            .property("allow-not-linked", true)
            .build()
            .map_err(|e| BlockBuildError::ElementCreation(format!("tee: {}", e)))?;

        ctx.register_metadata_source(
            instance_id,
            Arc::new(AppSrcMetadataSource {
                block_id: instance_id.to_string(),
                appsrc: appsrc.downgrade(),
                push_lock: Mutex::new(()),
            }),
        );

        Ok(BlockBuildResult {
            elements: vec![
                (appsrc_id.clone(), appsrc.upcast::<gst::Element>()),
                (tee_id.clone(), tee),
            ],
            internal_links: vec![(
                ElementPadRef::pad(&appsrc_id, "src"),
                ElementPadRef::pad(&tee_id, "sink"),
            )],
            bus_message_handler: None,
            pad_properties: HashMap::new(),
        })
    }
}

/// The handle the API pushes through. It holds the appsrc weakly, so a handle
/// that outlives its flow answers "not running" and keeps nothing alive.
struct AppSrcMetadataSource {
    block_id: String,
    appsrc: gst::glib::WeakRef<gstreamer_app::AppSrc>,
    /// Held from stamping to pushing, so items leave in the order of their
    /// timestamps when pushes overlap.
    push_lock: Mutex<()>,
}

impl MetadataSource for AppSrcMetadataSource {
    fn push(&self, item: TimedMetadata) -> Result<u64, MetadataPushError> {
        let appsrc = self.appsrc.upgrade().ok_or_else(|| {
            MetadataPushError::FlowNotRunning(format!("block {} is gone", self.block_id))
        })?;
        let _order = self
            .push_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if appsrc.current_state() != gst::State::Playing {
            return Err(MetadataPushError::NotReady(format!(
                "the flow of block {} is not playing yet",
                self.block_id
            )));
        }
        let running_time = appsrc.current_running_time().ok_or_else(|| {
            MetadataPushError::NotReady(format!(
                "the flow of block {} has no clock yet",
                self.block_id
            ))
        })?;
        let mut buffer = gst::Buffer::from_slice(item.into_bytes());
        buffer.make_mut().set_pts(running_time);
        appsrc.push_buffer(buffer).map_err(|e| {
            MetadataPushError::FlowNotRunning(format!(
                "block {} did not take the item: {:?}",
                self.block_id, e
            ))
        })?;
        Ok(running_time.nseconds())
    }
}

/// Block definitions for the Timed Metadata block.
pub fn get_blocks() -> Vec<BlockDefinition> {
    vec![BlockDefinition {
        id: BLOCK_ID.to_string(),
        name: "Timed Metadata".to_string(),
        description: "Timed metadata (ID3) pushed through POST /api/flows/{id}/blocks/{blockId}/metadata, stamped with the flow's running time. Link to a metadata input such as MPEG-TS/SRT Output.".to_string(),
        category: "Inputs".to_string(),
        exposed_properties: vec![],
        external_pads: ExternalPads {
            inputs: vec![],
            outputs: vec![ExternalPad {
                label: Some("M".to_string()),
                name: "metadata_out".to_string(),
                media_type: MediaType::Generic,
                internal_element_id: "tee".to_string(),
                internal_pad_name: "src_%u".to_string(),
            }],
        },
        built_in: true,
        ui_metadata: Some(BlockUIMetadata {
            icon: Some("\u{1f3f7}".to_string()),
            ..Default::default()
        }),
    }]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::Id3Tag;

    fn build() -> (BlockBuildResult, BlockBuildContext) {
        gst::init().unwrap();
        let ctx = BlockBuildContext::new(vec![], "all".to_string());
        let result = TimedMetadataBuilder
            .build("meta", &HashMap::new(), &ctx)
            .unwrap();
        (result, ctx)
    }

    #[test]
    fn registers_one_source_under_its_block_id() {
        let (_result, ctx) = build();
        let sources = ctx.take_metadata_sources();
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].0, "meta");
    }

    #[test]
    fn a_push_before_the_flow_plays_is_not_ready() {
        let (result, ctx) = build();
        let source = ctx.take_metadata_sources().remove(0).1;
        let item = TimedMetadata::Id3(Id3Tag::txxx("", "x").unwrap());
        assert!(matches!(
            source.push(item),
            Err(MetadataPushError::NotReady(_))
        ));
        drop(result);
    }

    #[test]
    fn a_push_after_the_block_is_gone_says_the_flow_is_not_running() {
        let (result, ctx) = build();
        let source = ctx.take_metadata_sources().remove(0).1;
        drop(result);
        let item = TimedMetadata::Id3(Id3Tag::txxx("", "x").unwrap());
        assert!(matches!(
            source.push(item),
            Err(MetadataPushError::FlowNotRunning(_))
        ));
    }

    #[test]
    fn the_output_is_a_tee_that_allows_not_linked() {
        let (result, _ctx) = build();
        let (_, tee) = result
            .elements
            .iter()
            .find(|(id, _)| id == "meta:tee")
            .expect("tee");
        assert!(tee.property::<bool>("allow-not-linked"));
    }
}
