//! Inter-pipeline communication blocks using GStreamer intersink/intersrc.
//!
//! These blocks enable sharing media streams between flows:
//! - **InterOutput**: Publishes a stream for other flows to consume
//! - **InterInput**: Subscribes to a stream from another flow

use crate::blocks::{BlockBuildContext, BlockBuildError, BlockBuildResult, BlockBuilder};
use crate::gst::timestamp_diagnosis;
use gstreamer as gst;
use gstreamer::prelude::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use strom_types::{block::*, EnumValue, MediaType, PropertyValue};

// ============================================================================
// GStreamer Element Creation
// ============================================================================

/// Buffer configuration for inter-pipeline communication.
///
/// Controls how much data is buffered on the subscriber side,
/// allowing each consumer to have independent latency settings.
#[derive(Debug, Clone)]
struct BufferConfig {
    /// Maximum buffer time in nanoseconds (default: 500ms)
    max_time_ns: u64,
}

/// Create a publisher (sink) element for a published output.
///
/// Creates an `intersink` element from the rsinter plugin.
/// The rsinter plugin is format-agnostic - it works with any media type.
fn create_intersink(
    element_id: &str,
    channel_name: &str,
    sync: bool,
) -> Result<gst::Element, BlockBuildError> {
    let element = gst::ElementFactory::make("intersink")
        .name(element_id)
        .property("producer-name", channel_name)
        .property("sync", sync)
        .build()
        .map_err(|e| BlockBuildError::ElementCreation(format!("intersink: {}", e)))?;

    // InterSink is a Bin containing an AppSink. Set async=false on internal appsink
    // to prevent it from waiting for preroll before transitioning to PLAYING.
    // The appsink is named "{element_id}-appsink" inside the bin.
    if let Some(bin) = element.downcast_ref::<gst::Bin>() {
        let appsink_name = format!("{}-appsink", element_id);
        if let Some(appsink) = bin.by_name(&appsink_name) {
            appsink.set_property("async", false);
            tracing::debug!("Set async=false on internal appsink: {}", appsink_name);
        } else {
            tracing::warn!("Could not find internal appsink: {}", appsink_name);
        }
    }

    tracing::debug!(
        element_id = %element_id,
        channel_name = %channel_name,
        "Created intersink publisher"
    );

    Ok(element)
}

/// Create a subscriber (source) element for a subscription.
///
/// Creates an `intersrc` element from the rsinter plugin.
/// The rsinter plugin is format-agnostic - it works with any media type.
fn create_intersrc(
    element_id: &str,
    channel_name: &str,
    buffer_config: &BufferConfig,
) -> Result<gst::Element, BlockBuildError> {
    let mut builder = gst::ElementFactory::make("intersrc")
        .name(element_id)
        .property("producer-name", channel_name);

    // Apply buffer configuration if non-default
    if buffer_config.max_time_ns > 0 {
        builder = builder.property("max-time", buffer_config.max_time_ns);
    }

    let element = builder
        .build()
        .map_err(|e| BlockBuildError::ElementCreation(format!("intersrc: {}", e)))?;

    tracing::debug!(
        element_id = %element_id,
        channel_name = %channel_name,
        max_time_ns = buffer_config.max_time_ns,
        "Created intersrc subscriber"
    );

    Ok(element)
}

/// Not set yet.
const UNSET: i64 = i64::MIN;

/// The pad's negotiated media type, for the rebase log line: "video",
/// "audio", "other" (negotiated but neither), or "unknown" (not negotiated
/// yet).
fn pad_media_type(pad: &gst::Pad) -> &'static str {
    let name = pad
        .current_caps()
        .and_then(|caps| caps.structure(0).map(|s| s.name().to_string()));
    match name.as_deref() {
        Some(name) if name.starts_with("video/") => "video",
        Some(name) if name.starts_with("audio/") => "audio",
        Some(_) => "other",
        None => "unknown",
    }
}

/// Read back the rebase probe's current pad offset for the `rebase_offset_ns`
/// exposed property. `rebase_offset_ns` is not a real `intersrc` GObject
/// property - it lives on the pad, like `builtin.time_offset`'s `offset_ms` -
/// so the generic property-read path can't find it without this interceptor.
/// There is deliberately no write counterpart: a client that tries to set it
/// hits `intersrc.find_property("rebase_offset_ns")` returning nothing and is
/// refused, which is what "read-only" means here.
pub fn try_read_live_rebase_offset(
    element: &gst::Element,
    element_id: &str,
    prop_name: &str,
) -> Option<PropertyValue> {
    if prop_name != "rebase_offset_ns" || !element_id.ends_with(":intersrc") {
        return None;
    }
    let offset = element.static_pad("src")?.offset();
    Some(PropertyValue::Int(offset))
}

/// `builtin.inter_output` elements, keyed by the flow id that built them, so
/// an Inter Input elsewhere in the process can find the producer flow's own
/// pipeline - specifically its base time and clock - directly, without any
/// cross-process signalling: both flows run in this one process.
///
/// A flow that rebuilds its Inter Output (the flow restarted) just
/// overwrites its entry. A flow that goes away leaves a weak ref that fails
/// to upgrade, which every reader already treats as "no producer found" -
/// so a stale entry for a flow id nobody reuses is the only cost of never
/// explicitly removing one, and it is a few bytes.
static INTER_OUTPUT_REGISTRY: std::sync::OnceLock<
    Mutex<HashMap<String, gst::glib::WeakRef<gst::Element>>>,
> = std::sync::OnceLock::new();

fn inter_output_registry() -> &'static Mutex<HashMap<String, gst::glib::WeakRef<gst::Element>>> {
    INTER_OUTPUT_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The producer's flow id, parsed from an Inter Output's generated channel
/// name (`strom_{flow_id}_{block_id}`). Relies on `flow_id` always being a
/// UUID's fixed 36-character string form, which is all `InterOutputBuilder`
/// ever puts there - see `format!("strom_{}_{}", flow_id, block_id)` below.
fn producer_flow_id(channel_name: &str) -> Option<&str> {
    channel_name.strip_prefix("strom_")?.get(0..36)
}

/// Walks up from `element` to the `gst::Pipeline` that owns it.
fn find_pipeline(element: &gst::Element) -> Option<gst::Pipeline> {
    let mut obj = element.upcast_ref::<gst::Object>().clone();
    loop {
        if let Some(pipeline) = obj.downcast_ref::<gst::Pipeline>() {
            return Some(pipeline.clone());
        }
        obj = obj.parent()?;
    }
}

/// The producer flow's own pipeline, registered under the flow id parsed
/// from `channel_name`, if it is still alive and shares a clock with `pad`'s
/// own pipeline. `None` for any reason - not registered, already gone, not
/// yet playing, or on a different clock - and the caller falls back to
/// per-buffer timing instead.
fn find_shared_producer(channel_name: &str, pad: &gst::Pad) -> Option<gst::Pipeline> {
    let flow_id = producer_flow_id(channel_name)?;
    let producer_element = inter_output_registry().lock().unwrap().get(flow_id)?.upgrade()?;
    let producer_pipeline = find_pipeline(&producer_element)?;

    let consumer_pipeline = find_pipeline(&pad.parent_element()?)?;
    let same_clock = match (producer_pipeline.clock(), consumer_pipeline.clock()) {
        (Some(p), Some(c)) => p == c,
        _ => false,
    };

    same_clock.then_some(producer_pipeline)
}

/// Computes `offset = producer flow's base time - this flow's own base time
/// + headroom` and applies it, logging the change. `producer_pipeline` and
/// `pad`'s own pipeline are assumed to already share a clock (checked once,
/// in [`find_shared_producer`]), which is what makes the base-time term
/// exact rather than an estimate: both base times are absolute points on the
/// one clock they share, so it is identical for every Inter Input fed by the
/// same producer flow, audio and video alike, with nothing to disagree
/// about. Without `headroom`, a buffer is due the instant it arrives - the
/// producer's own `intersink` is `sync=true`, so every buffer is exactly on
/// time there, with none of the slack a live source normally carries for its
/// own encode/queue/transit latency. Downstream of this flow's own
/// processing, that is already late: a `fallbackswitch` or any other
/// `sync=true` element waits on it, and the output stalls. `headroom` is the
/// margin that latency needs. Returns the producer's base time in ns, so the
/// caller can notice it change (the producer flow restarted).
fn apply_shared_offset(
    pad: &gst::Pad,
    instance_id: &str,
    channel_name: &str,
    producer_pipeline: &gst::Pipeline,
    headroom_ns: i64,
    reason: &str,
) -> Option<i64> {
    let producer_base_ns = producer_pipeline.base_time()?.nseconds() as i64;
    let consumer_base_ns = find_pipeline(&pad.parent_element()?)?
        .base_time()?
        .nseconds() as i64;
    let new_offset = producer_base_ns - consumer_base_ns + headroom_ns;
    apply_rebase(pad, instance_id, channel_name, new_offset, headroom_ns, reason);
    Some(producer_base_ns)
}

/// Recompute and apply the pad offset, logging the change. Only reached from
/// the rare branch of the probe, never per buffer.
fn apply_rebase(
    pad: &gst::Pad,
    instance_id: &str,
    channel_name: &str,
    new_offset: i64,
    headroom_ns: i64,
    reason: &str,
) {
    let previous_offset = pad.offset();
    pad.set_offset(new_offset);
    tracing::info!(
        "Inter Input {} ({}, channel '{}'): rebase offset {} -> {} ns (headroom {} ns, {})",
        instance_id,
        pad_media_type(pad),
        channel_name,
        previous_offset,
        new_offset,
        headroom_ns,
        reason
    );
}

/// Tracks which producer flow (if any) feeds `in`'s rebase offset.
enum RebaseMode {
    /// The producer flow's own pipeline was found and shares a clock with
    /// this one: the offset is exact and only recomputed when its base time
    /// changes (the producer flow restarted). Re-resolves the registry
    /// every buffer rather than caching the producer's pipeline, because a
    /// restart's new registration can land before the old pipeline is
    /// actually dropped - a cached weak ref would then keep upgrading
    /// against the stale pipeline and never notice the replacement. The
    /// registry lookup itself is a short, uncontended lock (a hashmap get),
    /// cheap next to the alternative of getting permanently stuck on a
    /// producer that no longer applies.
    Shared { last_base_ns: i64 },
    /// The producer flow could not be found, is not yet playing, or does not
    /// share this flow's clock: back to recomputing from buffer running
    /// times, the same as before this flow-level offset existed.
    Fallback,
}

/// Shift `intersrc`'s buffers onto this flow's own timeline.
///
/// Each Strom flow is its own pipeline with its own base time. A buffer
/// crossing an Inter Output/Inter Input boundary keeps the producer flow's
/// running time, so in this flow it looks early or late by however far the
/// two flows' start times differ, and a mixer or synced sink downstream then
/// drops, holds, or stalls it.
///
/// A pad probe on `intersrc`'s src pad sets a `pad.set_offset()` (shifts
/// what a downstream element computes as running time, without touching the
/// buffer's own PTS/DTS - the same mechanism `builtin.time_offset` uses).
///
/// Both flows run in this one process, so the offset is computed once, from
/// the two pipelines' own base times (`find_shared_producer`,
/// `apply_shared_offset`), not from any one buffer's arrival. That makes it
/// identical for every Inter Input fed by the same producer flow, which a
/// per-pad, buffer-based offset cannot promise: audio and video each start
/// receiving buffers at a slightly different moment, so two independently
/// first-buffer-timed offsets differ by however much that moment did - a few
/// hundred ms in testing - which is exactly the A/V skew a shared offset
/// removes. It is recomputed only when the producer flow's base time
/// actually changes (it restarted), never because a buffer merely arrived
/// late, and never per buffer while the producer keeps running.
///
/// When the producer flow cannot be found, is not yet playing, or does not
/// share this flow's clock, this falls back to the previous per-buffer
/// method: each buffer's running time is compared to where the *previous*
/// buffer's running time plus its duration said the next one should land,
/// and a difference of more than `jump_threshold_ns` means the content
/// itself is discontinuous - a new producer session - not just an ordinary
/// segment change (a `uriplaylistbin` producer moving to its next playlist
/// item keeps the running time continuous across one) or a late arrival
/// (lateness never touches a buffer's own PTS, only when it happened to
/// reach this probe). A stream-start whose `stream-id` actually changed
/// recomputes unconditionally too, in the fallback method only.
///
/// Recomputing on anything else - a DISCONT buffer, or because a buffer
/// arrived late - used to re-run the old per-buffer method far more often
/// than the producer side actually restarted, each time nudging the
/// timeline forward by about a buffering delay. No data was lost, but
/// played back, it looked like slow motion, and shifting the video
/// encoder's input mid-GOP produced the occasional DTS-after-PTS frame
/// downstream. Late buffers are downstream's to drop or hold; neither
/// method ever absorbs lateness into the offset.
fn install_rebase_probe(
    intersrc: &gst::Element,
    instance_id: &str,
    channel_name: &str,
    headroom_ns: i64,
    jump_threshold_ns: i64,
) {
    let Some(src_pad) = intersrc.static_pad("src") else {
        tracing::warn!("Inter Input: intersrc has no src pad, cannot rebase timestamps");
        return;
    };
    timestamp_diagnosis::watch(&src_pad, format!("{} (after rebase)", intersrc.name()));
    let instance_id = instance_id.to_string();
    let channel_name = channel_name.to_string();
    let last_stream_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let stream_id_changed = Arc::new(AtomicBool::new(false));
    let expected_rt_ns = Arc::new(AtomicI64::new(UNSET));
    let mode: Arc<Mutex<Option<RebaseMode>>> = Arc::new(Mutex::new(None));
    src_pad.add_probe(
        gst::PadProbeType::BUFFER | gst::PadProbeType::EVENT_DOWNSTREAM,
        move |pad, info| {
            if let Some(gst::PadProbeData::Event(event)) = info.data.as_ref() {
                if let gst::EventView::StreamStart(stream_start) = event.view() {
                    let new_id = stream_start.stream_id().to_string();
                    let mut last = last_stream_id.lock().unwrap();
                    let changed = last.as_deref() != Some(new_id.as_str());
                    *last = Some(new_id);
                    drop(last);
                    if changed {
                        stream_id_changed.store(true, Ordering::Release);
                    }
                }
                return gst::PadProbeReturn::Ok;
            }
            let Some(gst::PadProbeData::Buffer(buffer)) = info.data.as_ref() else {
                return gst::PadProbeReturn::Ok;
            };

            let mut mode_guard = mode.lock().unwrap();
            let use_fallback = match mode_guard.as_mut() {
                None => match find_shared_producer(&channel_name, pad) {
                    Some(producer_pipeline) => {
                        match apply_shared_offset(
                            pad,
                            &instance_id,
                            &channel_name,
                            &producer_pipeline,
                            headroom_ns,
                            "first buffer (shared producer base time)",
                        ) {
                            Some(base_ns) => {
                                *mode_guard = Some(RebaseMode::Shared { last_base_ns: base_ns });
                                false
                            }
                            // Producer or consumer pipeline not playing yet:
                            // try again on the next buffer.
                            None => return gst::PadProbeReturn::Ok,
                        }
                    }
                    None => {
                        tracing::warn!(
                            "Inter Input {}: producer flow for channel '{}' not found, not yet \
                             playing, or on a different clock; falling back to per-buffer \
                             rebase timing",
                            instance_id,
                            channel_name
                        );
                        *mode_guard = Some(RebaseMode::Fallback);
                        true
                    }
                },
                Some(RebaseMode::Shared { last_base_ns }) => {
                    if let Some(pipeline) = find_shared_producer(&channel_name, pad) {
                        if let Some(base_ns) =
                            pipeline.base_time().map(|t| t.nseconds() as i64)
                        {
                            if base_ns != *last_base_ns {
                                apply_shared_offset(
                                    pad,
                                    &instance_id,
                                    &channel_name,
                                    &pipeline,
                                    headroom_ns,
                                    "producer flow restarted (new base time)",
                                );
                                *last_base_ns = base_ns;
                            }
                        }
                    }
                    false
                }
                Some(RebaseMode::Fallback) => true,
            };
            drop(mode_guard);

            if !use_fallback {
                return gst::PadProbeReturn::Ok;
            }

            let rt = pad
                .sticky_event::<gst::event::Segment>(0)
                .and_then(|ev| {
                    ev.segment()
                        .downcast_ref::<gst::ClockTime>()
                        .and_then(|s| s.to_running_time(buffer.pts()))
                })
                .or_else(|| buffer.pts());
            let Some(rt) = rt else {
                // Unstamped buffer; try again on the next one.
                return gst::PadProbeReturn::Ok;
            };
            let rt_ns = rt.nseconds() as i64;

            let expected_ns = expected_rt_ns.load(Ordering::Acquire);
            let is_first = expected_ns == UNSET;
            let jump_ns = if is_first { 0 } else { rt_ns - expected_ns };
            let jumped = jump_ns.abs() > jump_threshold_ns;
            let forced = stream_id_changed.load(Ordering::Acquire);

            if is_first || forced || jumped {
                // Not playing yet (no running time): retry on the next
                // buffer rather than guess, since `intersrc` lives directly
                // in this flow's pipeline and shares its clock and base
                // time. Leave `expected_rt_ns` unset and the flag standing
                // so the next buffer tries the same decision again.
                let Some(now) = pad.parent_element().and_then(|e| e.current_running_time())
                else {
                    return gst::PadProbeReturn::Ok;
                };
                let reason = if is_first {
                    "first buffer".to_string()
                } else if forced {
                    "stream-id changed".to_string()
                } else {
                    format!(
                        "running time jumped {} ms from the expected continuation",
                        jump_ns / 1_000_000
                    )
                };
                let new_offset = now.nseconds() as i64 - rt_ns + headroom_ns;
                apply_rebase(
                    pad,
                    &instance_id,
                    &channel_name,
                    new_offset,
                    headroom_ns,
                    &reason,
                );
                stream_id_changed.store(false, Ordering::Release);
            }

            // The content is continuous from here, whether or not it just
            // triggered a rebase above: track it so the next buffer's gap is
            // measured from this one.
            let next_expected_ns = buffer
                .duration()
                .map(|d| rt_ns + d.nseconds() as i64)
                .unwrap_or(rt_ns);
            expected_rt_ns.store(next_expected_ns, Ordering::Release);

            gst::PadProbeReturn::Ok
        },
    );
}

// ============================================================================
// Block Builders
// ============================================================================

/// InterOutput block builder - publishes a stream for other flows.
pub struct InterOutputBuilder;

impl BlockBuilder for InterOutputBuilder {
    fn build(
        &self,
        instance_id: &str,
        properties: &HashMap<String, PropertyValue>,
        _ctx: &BlockBuildContext,
    ) -> Result<BlockBuildResult, BlockBuildError> {
        tracing::info!("Building InterOutput block instance: {}", instance_id);

        // Get flow_id and block_id (injected by expand_blocks)
        let flow_id = properties
            .get("_flow_id")
            .and_then(|v| match v {
                PropertyValue::String(s) => Some(s.clone()),
                _ => None,
            })
            .ok_or_else(|| {
                BlockBuildError::InvalidConfiguration("_flow_id not provided".to_string())
            })?;

        let block_id = properties
            .get("_block_id")
            .and_then(|v| match v {
                PropertyValue::String(s) => Some(s.clone()),
                _ => None,
            })
            .ok_or_else(|| {
                BlockBuildError::InvalidConfiguration("_block_id not provided".to_string())
            })?;

        // Generate unique channel name from flow_id and block_id
        let channel_name = format!("strom_{}_{}", flow_id, block_id);

        // Get sync property (default true for real-time playback)
        let sync = properties
            .get("sync")
            .and_then(|v| match v {
                PropertyValue::Bool(b) => Some(*b),
                PropertyValue::String(s) => s.parse::<bool>().ok(),
                _ => None,
            })
            .unwrap_or(true);

        let element_id = format!("{}:intersink", instance_id);

        // Create the intersink element (rsinter is format-agnostic)
        let intersink = create_intersink(&element_id, &channel_name, sync)?;

        // Make this flow's own pipeline findable by flow id, so an Inter
        // Input elsewhere can give every one of its buffers the exact same
        // rebase offset instead of each computing its own from whichever
        // buffer happened to arrive first (see `install_rebase_probe`).
        inter_output_registry()
            .lock()
            .unwrap()
            .insert(flow_id.clone(), intersink.downgrade());

        tracing::info!(
            "InterOutput block created: {} -> channel '{}' (sync={})",
            instance_id,
            channel_name,
            sync
        );

        Ok(BlockBuildResult {
            elements: vec![(element_id, intersink)],
            internal_links: vec![],
            bus_message_handler: None,
            pad_properties: HashMap::new(),
        })
    }
}

/// InterInput block builder - subscribes to a stream from another flow.
pub struct InterInputBuilder;

impl BlockBuilder for InterInputBuilder {
    fn build(
        &self,
        instance_id: &str,
        properties: &HashMap<String, PropertyValue>,
        _ctx: &BlockBuildContext,
    ) -> Result<BlockBuildResult, BlockBuildError> {
        tracing::info!("Building InterInput block instance: {}", instance_id);

        // Get channel name property
        let channel_name = properties
            .get("channel")
            .and_then(|v| match v {
                PropertyValue::String(s) if !s.is_empty() => Some(s.clone()),
                _ => None,
            })
            .ok_or_else(|| {
                BlockBuildError::InvalidConfiguration("channel name is required".to_string())
            })?;

        // Get buffer configuration
        let max_time_ms = properties
            .get("max_time")
            .and_then(|v| match v {
                PropertyValue::Int(i) => Some(*i as u64),
                PropertyValue::String(s) => s.parse::<u64>().ok(),
                _ => None,
            })
            .unwrap_or(500); // Default 500ms

        let buffer_config = BufferConfig {
            max_time_ns: max_time_ms * 1_000_000, // Convert ms to ns
        };

        // Rebase this input's timestamps onto this flow's own timeline.
        // Off by default so existing flows behave the same.
        let rebase_timestamps = properties
            .get("rebase_timestamps")
            .and_then(|v| match v {
                PropertyValue::Bool(b) => Some(*b),
                PropertyValue::String(s) => s.parse::<bool>().ok(),
                _ => None,
            })
            .unwrap_or(false);

        // Margin for this flow's own processing latency between the rebase
        // probe and wherever a buffer is actually due next (an encoder, a
        // mixer, an output). Without it a buffer is due the instant it
        // arrives, since the shared producer-flow offset places it exactly
        // when the producer itself considered it due.
        let rebase_headroom_ms = properties
            .get("rebase_headroom_ms")
            .and_then(|v| match v {
                PropertyValue::Int(i) => Some(*i as u64),
                PropertyValue::String(s) => s.parse::<u64>().ok(),
                _ => None,
            })
            .unwrap_or(200);

        // How far a new segment's running time must jump from the current
        // offset before it counts as the producer reconnecting, rather than
        // an ordinary segment (a uriplaylistbin moving to its next item).
        let rebase_jump_threshold_ms = properties
            .get("rebase_jump_threshold_ms")
            .and_then(|v| match v {
                PropertyValue::Int(i) => Some(*i as u64),
                PropertyValue::String(s) => s.parse::<u64>().ok(),
                _ => None,
            })
            .unwrap_or(1_000);

        let element_id = format!("{}:intersrc", instance_id);

        // Create the intersrc element (rsinter is format-agnostic)
        let intersrc = create_intersrc(&element_id, &channel_name, &buffer_config)?;

        if rebase_timestamps {
            install_rebase_probe(
                &intersrc,
                instance_id,
                &channel_name,
                (rebase_headroom_ms * 1_000_000) as i64,
                (rebase_jump_threshold_ms * 1_000_000) as i64,
            );
        }

        tracing::info!(
            "InterInput block created: {} <- channel '{}' (buffer: {}ms, rebase_timestamps={}, rebase_headroom={}ms, rebase_jump_threshold={}ms)",
            instance_id,
            channel_name,
            max_time_ms,
            rebase_timestamps,
            rebase_headroom_ms,
            rebase_jump_threshold_ms
        );

        Ok(BlockBuildResult {
            elements: vec![(element_id, intersrc)],
            internal_links: vec![],
            bus_message_handler: None,
            pad_properties: HashMap::new(),
        })
    }
}

// ============================================================================
// Block Definitions
// ============================================================================

/// Get metadata for Inter blocks (for UI/API).
pub fn get_blocks() -> Vec<BlockDefinition> {
    vec![inter_output_definition(), inter_input_definition()]
}

/// InterOutput block definition.
fn inter_output_definition() -> BlockDefinition {
    BlockDefinition {
        id: "builtin.inter_output".to_string(),
        name: "Inter Output".to_string(),
        description: "Publishes a stream for other flows to consume. The channel name is automatically generated from the flow and block IDs.".to_string(),
        category: "Inter-Pipeline".to_string(),
        exposed_properties: vec![
            ExposedProperty {
                name: "description".to_string(),
                label: "Description".to_string(),
                description: "Description for this output (shown in Inter Input dropdowns)"
                    .to_string(),
                property_type: PropertyType::String,
                default_value: None,
                mapping: PropertyMapping {
                    element_id: "_block".to_string(),
                    property_name: "description".to_string(),
                    transform: None,
                },
                live: false,
                persist: None,
            },
            ExposedProperty {
                name: "sync".to_string(),
                label: "Sync".to_string(),
                description: "Sync to clock for real-time playback. Disable for live sources if causing issues.".to_string(),
                property_type: PropertyType::Bool,
                default_value: Some(PropertyValue::Bool(true)),
                mapping: PropertyMapping {
                    element_id: "_block".to_string(),
                    property_name: "sync".to_string(),
                    transform: None,
                },
                live: false,
                persist: None,
            },
        ],
        external_pads: ExternalPads {
            inputs: vec![ExternalPad {
                label: None,
                name: "sink".to_string(),
                media_type: MediaType::Generic,
                internal_element_id: "intersink".to_string(),
                internal_pad_name: "sink".to_string(),
            }],
            outputs: vec![], // No outputs - this is a sink
        },
        built_in: true,
        ui_metadata: Some(BlockUIMetadata {
            icon: Some("📤".to_string()),
            width: Some(1.5),
            height: Some(1.5),
            // Orange/amber color scheme for inter-pipeline blocks
            light_fill_color: Some("#FEF0E0".to_string()),
            light_stroke_color: Some("#C07020".to_string()),
            dark_fill_color: Some("#352A1E".to_string()),
            dark_stroke_color: Some("#E8A050".to_string()),
            ..Default::default()
        }),
    }
}

/// InterInput block definition.
fn inter_input_definition() -> BlockDefinition {
    BlockDefinition {
        id: "builtin.inter_input".to_string(),
        name: "Inter Input".to_string(),
        description: "Subscribes to a stream from another flow. Select an Inter Output from the dropdown.".to_string(),
        category: "Inter-Pipeline".to_string(),
        exposed_properties: vec![
            ExposedProperty {
                name: "channel".to_string(),
                label: "Source".to_string(),
                description: "Select an Inter Output block to subscribe to".to_string(),
                property_type: PropertyType::String,
                default_value: None,
                mapping: PropertyMapping {
                    element_id: "_block".to_string(),
                    property_name: "channel".to_string(),
                    transform: None,
                },
                live: false,
                persist: None,
            },
            ExposedProperty {
                name: "max_time".to_string(),
                label: "Buffer Time (ms)".to_string(),
                description: "Maximum buffer time for this subscriber. Higher values add latency but handle jitter better.".to_string(),
                property_type: PropertyType::Enum {
                    values: vec![
                        EnumValue { value: "100".to_string(), label: Some("100 ms".to_string()) },
                        EnumValue { value: "200".to_string(), label: Some("200 ms".to_string()) },
                        EnumValue { value: "500".to_string(), label: Some("500 ms (default)".to_string()) },
                        EnumValue { value: "1000".to_string(), label: Some("1000 ms".to_string()) },
                        EnumValue { value: "2000".to_string(), label: Some("2000 ms".to_string()) },
                    ],
                },
                default_value: Some(PropertyValue::String("500".to_string())),
                mapping: PropertyMapping {
                    element_id: "_block".to_string(),
                    property_name: "max_time".to_string(),
                    transform: None,
                },
                live: false,
                persist: None,
            },
            ExposedProperty {
                name: "rebase_timestamps".to_string(),
                label: "Rebase Timestamps".to_string(),
                description: "Shift this input's buffer timestamps onto this flow's own timeline. Enable when the Inter Output's flow starts at a different time than this one - without it, a mixer or synced sink downstream sees buffers minutes early or late and drops, holds, or stalls them.".to_string(),
                property_type: PropertyType::Bool,
                default_value: Some(PropertyValue::Bool(false)),
                mapping: PropertyMapping {
                    element_id: "_block".to_string(),
                    property_name: "rebase_timestamps".to_string(),
                    transform: None,
                },
                live: false,
                persist: None,
            },
            ExposedProperty {
                name: "rebase_headroom_ms".to_string(),
                label: "Rebase Headroom (ms)".to_string(),
                description: "Extra headroom added when rebasing timestamps, so a buffer still has time to cross this flow's own processing (an encoder, a mixer, an output) before it is due there. Without it, a buffer is due the instant it arrives, since the producer flow's own pipeline is what decided when it was due in the first place.".to_string(),
                property_type: PropertyType::Int,
                default_value: Some(PropertyValue::Int(200)),
                mapping: PropertyMapping {
                    element_id: "_block".to_string(),
                    property_name: "rebase_headroom_ms".to_string(),
                    transform: None,
                },
                live: false,
                persist: None,
            },
            ExposedProperty {
                name: "rebase_jump_threshold_ms".to_string(),
                label: "Rebase Jump Threshold (ms)".to_string(),
                description: "Only used as a fallback, when the producer flow's own pipeline can't be found or shares a different clock. How far a buffer's running time must jump before it is treated as the Inter Output reconnecting and the offset is recomputed. An ordinary segment change (e.g. a playlist moving to its next item) keeps the running time continuous and stays under this, so the offset is left alone.".to_string(),
                property_type: PropertyType::Int,
                default_value: Some(PropertyValue::Int(1_000)),
                mapping: PropertyMapping {
                    element_id: "_block".to_string(),
                    property_name: "rebase_jump_threshold_ms".to_string(),
                    transform: None,
                },
                live: false,
                persist: None,
            },
            ExposedProperty {
                name: "rebase_offset_ns".to_string(),
                label: "Rebase Offset (ns)".to_string(),
                description: "The pad offset the rebase probe currently has applied to intersrc, in nanoseconds. Read-only: reflects the live state of the rebase probe, not something an operator sets.".to_string(),
                property_type: PropertyType::Int,
                default_value: None,
                mapping: PropertyMapping {
                    element_id: "intersrc".to_string(),
                    property_name: "rebase_offset_ns".to_string(),
                    transform: None,
                },
                live: true,
                persist: Some(false),
            },
        ],
        external_pads: ExternalPads {
            inputs: vec![], // No inputs - this is a source
            outputs: vec![ExternalPad {
                label: None,
                name: "src".to_string(),
                media_type: MediaType::Generic,
                internal_element_id: "intersrc".to_string(),
                internal_pad_name: "src".to_string(),
            }],
        },
        built_in: true,
        ui_metadata: Some(BlockUIMetadata {
            icon: Some("📥".to_string()),
            width: Some(1.5),
            height: Some(1.5),
            // Orange/amber color scheme for inter-pipeline blocks
            light_fill_color: Some("#FEF0E0".to_string()),
            light_stroke_color: Some("#C07020".to_string()),
            dark_fill_color: Some("#352A1E".to_string()),
            dark_stroke_color: Some("#E8A050".to_string()),
            ..Default::default()
        }),
    }
}
