//! Timed Metadata block: a source of timed ID3 metadata that the API
//! pushes into, `POST /api/flows/{flow_id}/blocks/{block_id}/metadata`.
//! `GET` on the same path reads back the last item pushed.
//!
//! Each item is stamped with the flow's running time at the push and goes out
//! on `metadata_out`, a normal pad, so the flow graph shows where it goes.
//! The block knows nothing about its consumer: muxing rules (PID, PCR) belong
//! to the block that takes the stream, such as MPEG-TS/SRT Output's
//! `metadata_in`.
//!
//! With `repeat_interval` set, the latest item is pushed again every interval,
//! stamped anew, so a player that joins late or seeks still gets it. Each push
//! then replaces what is repeated, so an item has to hold the full state.
//!
//! Chain: `appsrc (live) -> tee (allow-not-linked=true) -> metadata_out`

use crate::blocks::{BlockBuildContext, BlockBuildError, BlockBuildResult, BlockBuilder};
use crate::metadata::{MetadataPushError, MetadataSource, TimedMetadata};
use gstreamer as gst;
use gstreamer::prelude::*;
use std::collections::HashMap;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use strom_types::element::ElementPadRef;
use strom_types::{block::*, PropertyValue, *};
use tracing::{debug, info};

/// Block definition id.
pub const BLOCK_ID: &str = "builtin.timed_metadata";

/// Bytes the appsrc may queue. Items are small (an ID3 tag is at most 32 KiB)
/// and the stream is sparse, so this holds many seconds of pushes.
const MAX_QUEUED_BYTES: u64 = 1024 * 1024;

/// Property: milliseconds between repeats of the latest item, 0 = off.
const REPEAT_INTERVAL: &str = "repeat_interval";

/// Timed Metadata block builder.
pub struct TimedMetadataBuilder;

impl BlockBuilder for TimedMetadataBuilder {
    fn build(
        &self,
        instance_id: &str,
        properties: &HashMap<String, PropertyValue>,
        ctx: &BlockBuildContext,
    ) -> Result<BlockBuildResult, BlockBuildError> {
        info!("Building Timed Metadata block instance: {}", instance_id);
        let repeat_interval = repeat_interval(properties)?;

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

        let shared = Arc::new(Shared {
            block_id: instance_id.to_string(),
            appsrc: appsrc.downgrade(),
            latest: Mutex::new(None),
        });
        let repeater = repeat_interval
            .map(|interval| spawn_repeater(shared.clone(), interval))
            .transpose()?;
        ctx.register_metadata_source(
            instance_id,
            Arc::new(AppSrcMetadataSource {
                shared,
                _repeater: repeater,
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

/// The configured repeat interval, `None` when repeating is off.
fn repeat_interval(
    properties: &HashMap<String, PropertyValue>,
) -> Result<Option<Duration>, BlockBuildError> {
    let millis = match properties.get(REPEAT_INTERVAL) {
        None => 0,
        Some(PropertyValue::UInt(ms)) => *ms,
        Some(PropertyValue::Int(ms)) if *ms >= 0 => ms.unsigned_abs(),
        Some(other) => {
            return Err(BlockBuildError::InvalidConfiguration(format!(
                "{REPEAT_INTERVAL} takes milliseconds (0 = off), not {other:?}"
            )))
        }
    };
    Ok((millis > 0).then(|| Duration::from_millis(millis)))
}

/// The handle the API pushes through.
struct AppSrcMetadataSource {
    shared: Arc<Shared>,
    /// Set when repeating is on. Nothing is sent on it: dropping it with the
    /// source ends the repeater thread.
    _repeater: Option<Sender<()>>,
}

/// What a push and the repeater both use. It holds the appsrc weakly, so a
/// handle that outlives its flow answers "not running" and keeps nothing alive.
struct Shared {
    block_id: String,
    appsrc: gst::glib::WeakRef<gstreamer_app::AppSrc>,
    /// The last item pushed, for reading back and repeating. The lock is also
    /// held from stamping to pushing, so items leave in the order of their
    /// timestamps when pushes overlap.
    latest: Mutex<Option<Latest>>,
}

struct Latest {
    item: TimedMetadata,
    /// What the push returned; repeats do not change it.
    running_time_ns: u64,
    sent: Instant,
}

impl Shared {
    fn latest(&self) -> MutexGuard<'_, Option<Latest>> {
        self.latest
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Stamp `bytes` with the running time and push it. The caller holds the
    /// `latest` lock.
    fn send(
        &self,
        appsrc: &gstreamer_app::AppSrc,
        bytes: Vec<u8>,
    ) -> Result<u64, MetadataPushError> {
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
        let mut buffer = gst::Buffer::from_slice(bytes);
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

impl MetadataSource for AppSrcMetadataSource {
    fn push(&self, item: TimedMetadata) -> Result<u64, MetadataPushError> {
        let shared = &self.shared;
        let appsrc = shared.appsrc.upgrade().ok_or_else(|| {
            MetadataPushError::FlowNotRunning(format!("block {} is gone", shared.block_id))
        })?;
        let mut latest = shared.latest();
        let running_time_ns = shared.send(&appsrc, item.clone().into_bytes())?;
        *latest = Some(Latest {
            item,
            running_time_ns,
            sent: Instant::now(),
        });
        Ok(running_time_ns)
    }

    fn latest(&self) -> Option<(TimedMetadata, u64)> {
        self.shared
            .latest()
            .as_ref()
            .map(|latest| (latest.item.clone(), latest.running_time_ns))
    }
}

/// Start the thread that repeats the latest item. It ends when the returned
/// sender is dropped.
fn spawn_repeater(shared: Arc<Shared>, interval: Duration) -> Result<Sender<()>, BlockBuildError> {
    let (stop, stopped) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("metadata-repeat".to_string())
        .spawn(move || repeat(&shared, interval, &stopped))
        .map_err(|e| BlockBuildError::ElementCreation(format!("metadata repeat thread: {e}")))?;
    Ok(stop)
}

/// Send the latest item again each time it has been `interval` since it last
/// went out. A new push restarts that wait.
fn repeat(shared: &Shared, interval: Duration, stopped: &Receiver<()>) {
    let mut wait = interval;
    while stopped.recv_timeout(wait) == Err(RecvTimeoutError::Timeout) {
        let mut latest = shared.latest();
        wait = interval;
        let Some(last) = latest.as_mut() else {
            continue;
        };
        let age = last.sent.elapsed();
        if age < interval {
            wait = interval - age;
            continue;
        }
        let Some(appsrc) = shared.appsrc.upgrade() else {
            continue;
        };
        // A flow that is paused or stopping takes nothing; try again later.
        if let Err(e) = shared.send(&appsrc, last.item.clone().into_bytes()) {
            debug!("Timed metadata not repeated: {}", e);
        }
        last.sent = Instant::now();
    }
}

/// Block definitions for the Timed Metadata block.
pub fn get_blocks() -> Vec<BlockDefinition> {
    vec![BlockDefinition {
        id: BLOCK_ID.to_string(),
        name: "Timed Metadata".to_string(),
        description: "Timed metadata (ID3) pushed through POST /api/flows/{id}/blocks/{blockId}/metadata, stamped with the flow's running time. Link to a metadata input such as MPEG-TS/SRT Output.".to_string(),
        category: "Inputs".to_string(),
        exposed_properties: vec![ExposedProperty {
            name: REPEAT_INTERVAL.to_string(),
            label: "Repeat Interval (ms)".to_string(),
            description: "Re-send the latest item every N ms, for players that join late or seek. Each item should hold the full state. 0 = off.".to_string(),
            property_type: PropertyType::UInt,
            default_value: Some(PropertyValue::UInt(0)),
            mapping: PropertyMapping {
                element_id: "_block".to_string(),
                property_name: REPEAT_INTERVAL.to_string(),
                transform: None,
            },
            live: false,
            persist: None,
            visible_when: None,
        }],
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
    fn the_repeat_thread_ends_with_the_source() {
        gst::init().unwrap();
        let shared = Arc::new(Shared {
            block_id: "meta".to_string(),
            appsrc: gst::glib::WeakRef::new(),
            latest: Mutex::new(None),
        });
        let held_by_thread = Arc::downgrade(&shared);
        let stop = spawn_repeater(shared, Duration::from_secs(3600)).unwrap();
        assert!(held_by_thread.upgrade().is_some());
        drop(stop);
        let deadline = Instant::now() + Duration::from_secs(5);
        while held_by_thread.upgrade().is_some() {
            assert!(Instant::now() < deadline, "the repeat thread did not end");
            std::thread::sleep(Duration::from_millis(10));
        }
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
