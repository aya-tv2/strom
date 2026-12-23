//! The optional timed metadata input of MPEG-TS/SRT Output (`metadata_input`).
//!
//! A `meta/x-id3` stream arrives on `metadata_in` (from a Timed Metadata block,
//! or any block that emits one) and is carried on its own PID, after the last
//! track, listed in the PMT as stream type 0x15. This module owns every rule
//! for that stream, at the one place it enters the block:
//!
//! - **Caps.** Only `meta/x-id3`. Anything else fails the flow with a message
//!   that says what arrived (Block Input Contract).
//! - **PCR.** The stream is linked into the muxer only once the PCR track has
//!   sent its first buffer into it. `mpegtsmux` gives the PCR to the first
//!   stream of a program until the `prog-map` PCR pad shows up, so a sparse
//!   metadata stream linked first would carry the clock
//!   (`docs/UPSTREAM_NOTES.md`). Items that arrive earlier are dropped,
//!   counted, and logged once. Whatever feeds the input, it cannot skip this.
//! - **Runtime link.** The muxer pad is requested and linked while the flow
//!   runs: a pad requested while the muxer was in NULL ended up unlinked
//!   (`docs/UPSTREAM_NOTES.md`). Until then the input's src pad is unlinked;
//!   its sticky events wait there and follow the link.
//!
//! The probes here see only the metadata stream, a few buffers a minute, and
//! the PCR track's first buffer. Their formatting happens once per flow.

use super::pid_layout::request_mux_pad;
use super::BLOCK_NAME;
use crate::blocks::builtin::refusal::refuse_input;
use crate::blocks::BlockBuildError;
use gstreamer as gst;
use gstreamer::prelude::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tracing::{error, info, warn};

/// Internal element id of the input, after the block id and a colon.
pub(super) const INPUT_ELEMENT: &str = "metadata_input";
/// Name of the block's external input pad.
pub(super) const PAD_NAME: &str = "metadata_in";
/// The media type the input takes.
const CAPS_NAME: &str = "meta/x-id3";

/// Build the metadata input: an `identity` named [`INPUT_ELEMENT`] whose src
/// pad is linked to the muxer's pad for `pid` once the PCR track, the muxer
/// pad named `pcr_pad_name`, has carried its first buffer.
pub(super) fn build(
    instance_id: &str,
    mux: &gst::Element,
    pid: u32,
    pcr_pad_name: Option<String>,
) -> Result<(String, gst::Element), BlockBuildError> {
    check_muxer_takes_id3(mux)?;

    let input_id = format!("{}:{}", instance_id, INPUT_ELEMENT);
    let input = gst::ElementFactory::make("identity")
        .name(&input_id)
        .build()
        .map_err(|e| BlockBuildError::ElementCreation(format!("metadata identity: {}", e)))?;
    let src_pad = input.static_pad("src").ok_or_else(|| {
        BlockBuildError::ElementCreation("metadata identity has no src pad".to_string())
    })?;

    let pcr_ready = Arc::new(AtomicBool::new(false));
    match pcr_pad_name {
        Some(pcr_pad_name) => watch_pcr_track(mux, pcr_pad_name, pcr_ready.clone()),
        // No track at all: there is no other stream to carry the PCR.
        None => pcr_ready.store(true, Ordering::Release),
    }

    refuse_other_caps(&src_pad);
    link_when_pcr_is_ready(&src_pad, mux.downgrade(), pid, pcr_ready, instance_id);

    info!(
        "MPEGTSSRT {}: timed metadata input enabled (PID {:#x}, linked once the PCR track runs)",
        instance_id, pid
    );
    Ok((input_id, input))
}

/// Fail the build when this GStreamer's `mpegtsmux` has no `meta/x-id3` in its
/// sink template, rather than fail at the first item with `not-negotiated`.
fn check_muxer_takes_id3(mux: &gst::Element) -> Result<(), BlockBuildError> {
    let takes_id3 = mux.pad_template("sink_%d").is_some_and(|t| {
        t.caps()
            .can_intersect(&gst::Caps::new_empty_simple(CAPS_NAME))
    });
    if takes_id3 {
        Ok(())
    } else {
        Err(BlockBuildError::InvalidConfiguration(format!(
            "metadata_input: this GStreamer's mpegtsmux does not accept {CAPS_NAME} \
             (GStreamer {} here); turn metadata_input off or use a newer GStreamer",
            gst::version_string()
        )))
    }
}

/// Set `ready` when the muxer pad `pcr_pad_name` takes its first buffer. The
/// pad is requested at runtime, so watch for it to be added. The handler holds
/// no element, only the flag and the name.
fn watch_pcr_track(mux: &gst::Element, pcr_pad_name: String, ready: Arc<AtomicBool>) {
    mux.connect_pad_added(move |_mux, pad| {
        if pad.name().as_str() != pcr_pad_name {
            return;
        }
        let ready = ready.clone();
        // Removes itself at the first buffer: it never runs per buffer.
        pad.add_probe(
            gst::PadProbeType::BUFFER | gst::PadProbeType::BUFFER_LIST,
            move |_pad, _info| {
                ready.store(true, Ordering::Release);
                gst::PadProbeReturn::Remove
            },
        );
    });
}

/// Fail the flow when the input gets caps other than [`CAPS_NAME`].
fn refuse_other_caps(src_pad: &gst::Pad) {
    src_pad.add_probe(gst::PadProbeType::EVENT_DOWNSTREAM, |pad, info| {
        let Some(gst::PadProbeData::Event(event)) = info.data.as_ref() else {
            return gst::PadProbeReturn::Ok;
        };
        let gst::EventView::Caps(caps_event) = event.view() else {
            return gst::PadProbeReturn::Ok;
        };
        let caps_name = caps_event
            .caps()
            .structure(0)
            .map(|s| s.name().to_string())
            .unwrap_or_else(|| "empty caps".to_string());
        if caps_name != CAPS_NAME {
            if let Some(input) = pad.parent_element() {
                refuse_input(
                    &input,
                    &format!(
                        "{BLOCK_NAME}: the metadata input takes timed ID3 ({CAPS_NAME}), \
                         not {caps_name}. Link a Timed Metadata block to it"
                    ),
                );
            }
        }
        gst::PadProbeReturn::Ok
    });
}

/// Drop items until the PCR track runs, then link the input to the muxer pad
/// for `pid` at the first item after that and let the item through.
fn link_when_pcr_is_ready(
    src_pad: &gst::Pad,
    mux_weak: gst::glib::WeakRef<gst::Element>,
    pid: u32,
    pcr_ready: Arc<AtomicBool>,
    instance_id: &str,
) {
    let instance_id = instance_id.to_string();
    let linked = AtomicBool::new(false);
    let dropped = AtomicU64::new(0);
    src_pad.add_probe(
        gst::PadProbeType::BUFFER | gst::PadProbeType::BUFFER_LIST,
        move |pad, _info| {
            if linked.load(Ordering::Acquire) {
                return gst::PadProbeReturn::Ok;
            }
            if !pcr_ready.load(Ordering::Acquire) {
                if dropped.fetch_add(1, Ordering::Relaxed) == 0 {
                    info!(
                        "MPEGTSSRT {}: dropping timed metadata until the PCR track has data \
                         (so the metadata stream never carries the clock)",
                        instance_id
                    );
                }
                return gst::PadProbeReturn::Drop;
            }
            let Some(mux) = mux_weak.upgrade() else {
                return gst::PadProbeReturn::Drop;
            };
            // Only once: a failure below refuses the input, which then drops
            // every later item inside the identity.
            linked.store(true, Ordering::Release);
            let result = request_mux_pad(&mux, pid).and_then(|mux_pad| match pad.link(&mux_pad) {
                Ok(_) => Ok(mux_pad),
                Err(e) => Err(format!("could not link to {}: {:?}", mux_pad.name(), e)),
            });
            match result {
                Ok(mux_pad) => {
                    let dropped = dropped.load(Ordering::Relaxed);
                    if dropped > 0 {
                        warn!(
                            "MPEGTSSRT {}: dropped {} timed metadata item(s) that arrived \
                             before the PCR track had data",
                            instance_id, dropped
                        );
                    }
                    info!(
                        "MPEGTSSRT {}: timed metadata stream linked on PID {:#x} ({})",
                        instance_id,
                        pid,
                        mux_pad.name()
                    );
                    gst::PadProbeReturn::Ok
                }
                Err(e) => {
                    error!("MPEGTSSRT {}: timed metadata input: {}", instance_id, e);
                    if let Some(input) = pad.parent_element() {
                        refuse_input(
                            &input,
                            &format!("{BLOCK_NAME} could not add its timed metadata stream: {e}"),
                        );
                    }
                    gst::PadProbeReturn::Drop
                }
            }
        },
    );
}
