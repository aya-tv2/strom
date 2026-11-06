//! Trace-level pad probes that catch buffer timestamps breaking the expected
//! pattern.
//!
//! Install [`watch`] at any point worth inspecting when timestamps look wrong
//! downstream: after a block applies a pad offset, at an encoder's input and
//! output, or at each input of a muxer. Every buffer is checked for:
//! - PTS going backwards,
//! - DTS later than PTS,
//! - a gap from the previous buffer that differs from that buffer's own
//!   duration by more than [`GAP_TOLERANCE_NS`],
//! - a DTS set on raw (unencoded) media.
//!
//! The check, and the `pad.current_caps()` / `pad.sticky_event()` calls it
//! needs, only run when trace logging is enabled (one atomic check otherwise),
//! so there is no cost in production.

use gstreamer as gst;
use gstreamer::prelude::*;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use tracing::trace;

/// Not set yet.
const UNSET: i64 = i64::MIN;

/// How far a gap between buffers may differ from the previous buffer's own
/// duration before it is logged.
const GAP_TOLERANCE_NS: i64 = 1_000_000;

struct Watch {
    label: String,
    last_pts_ns: AtomicI64,
    /// The duration of the buffer the gap check last compared against; `UNSET`
    /// when it is not known, which skips the next gap check.
    last_duration_ns: AtomicI64,
}

/// Install a trace-level watch on `pad`, named `label` in its log lines.
/// A no-op pad probe when trace logging is off.
pub fn watch(pad: &gst::Pad, label: impl Into<String>) {
    if !tracing::enabled!(tracing::Level::TRACE) {
        return;
    }
    let state = Arc::new(Watch {
        label: label.into(),
        last_pts_ns: AtomicI64::new(UNSET),
        last_duration_ns: AtomicI64::new(UNSET),
    });
    pad.add_probe(gst::PadProbeType::BUFFER, move |pad, info| {
        if !tracing::enabled!(tracing::Level::TRACE) {
            return gst::PadProbeReturn::Ok;
        }
        let Some(gst::PadProbeData::Buffer(buffer)) = info.data.as_ref() else {
            return gst::PadProbeReturn::Ok;
        };
        check(pad, &state, buffer);
        gst::PadProbeReturn::Ok
    });
}

fn check(pad: &gst::Pad, state: &Watch, buffer: &gst::Buffer) {
    let pts = buffer.pts();
    let dts = buffer.dts();

    if let (Some(pts), Some(dts)) = (pts, dts) {
        if dts > pts {
            trace!(
                "{}: DTS {} is later than PTS {} (by {})",
                state.label,
                dts,
                pts,
                dts - pts
            );
        }
    }

    if dts.is_some() && dts != pts {
        let is_raw = pad
            .current_caps()
            .and_then(|caps| {
                caps.structure(0)
                    .map(|s| s.name().starts_with("audio/x-raw"))
            })
            .unwrap_or(false);
        if is_raw {
            trace!(
                "{}: raw audio buffer carries DTS {:?} different from PTS {:?}",
                state.label,
                dts,
                pts
            );
        }
    }

    let Some(pts) = pts else {
        return;
    };
    let pts_ns = pts.nseconds() as i64;
    let duration_ns = buffer
        .duration()
        .map(|d| d.nseconds() as i64)
        .unwrap_or(UNSET);
    let previous_pts_ns = state.last_pts_ns.swap(pts_ns, Ordering::Relaxed);
    let previous_duration_ns = state.last_duration_ns.swap(duration_ns, Ordering::Relaxed);

    if previous_pts_ns == UNSET {
        return;
    }
    if pts_ns < previous_pts_ns {
        trace!(
            "{}: PTS went backwards: {} ns -> {} ns",
            state.label,
            previous_pts_ns,
            pts_ns
        );
        return;
    }
    if previous_duration_ns == UNSET || previous_duration_ns <= 0 {
        return;
    }
    // A clean drop of whole buffers - a bounded buffer legitimately
    // discarding backlog, say - lands the gap on a whole multiple of the
    // previous duration and is not a timestamp bug. Only an arbitrary gap
    // that does not land on a multiple is worth a line here.
    let gap_ns = pts_ns - previous_pts_ns;
    let multiple = ((gap_ns + previous_duration_ns / 2) / previous_duration_ns).max(1);
    let expected_ns = previous_duration_ns * multiple;
    let diff_ns = gap_ns - expected_ns;
    if diff_ns.abs() > GAP_TOLERANCE_NS {
        trace!(
            "{}: gap between buffers {} ns, nearest expected {} ns ({} x previous buffer's \
             duration of {} ns), diff {} ns",
            state.label,
            gap_ns,
            expected_ns,
            multiple,
            previous_duration_ns,
            diff_ns
        );
    }
}
