//! PID layout of the MPEG-TS/SRT Output: which PID each track, the PCR and
//! the timed metadata stream get, and how a PID becomes a muxer pad.

use gstreamer as gst;
use gstreamer::prelude::*;

/// The first PID the block hands out. `mpegtsmux` reserves everything below
/// `0x40`; TAMS Output starts its video at the same PID.
const FIRST_PID: u32 = 0x41;

/// The PID of every track, and which one carries the PCR (#1317).
///
/// Video track `i` gets `0x41 + i`, audio track `j` gets
/// `0x41 + num_video + j`. So video has the lowest PIDs and audio PIDs
/// ascend with the track index, whatever order the branches get caps in. The
/// PCR goes on the first video track, or on the first audio track when the
/// block has no video.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PidLayout {
    pub(super) video: Vec<u32>,
    pub(super) audio: Vec<u32>,
}

impl PidLayout {
    /// The PID of the timed metadata stream: the one after the last track.
    pub(super) fn metadata_pid(&self) -> u32 {
        self.audio
            .last()
            .or_else(|| self.video.last())
            .map_or(FIRST_PID, |last| last + 1)
    }

    pub(super) fn new(num_video_tracks: usize, num_audio_tracks: usize) -> Self {
        let video = (0..num_video_tracks)
            .map(|i| FIRST_PID + i as u32)
            .collect();
        let audio = (0..num_audio_tracks)
            .map(|j| FIRST_PID + num_video_tracks as u32 + j as u32)
            .collect();
        Self { video, audio }
    }

    /// The PID the PCR is carried on, if the block has any track.
    fn pcr_pid(&self) -> Option<u32> {
        self.video.first().or_else(|| self.audio.first()).copied()
    }

    /// The name of the mux pad the PCR is carried on, as `prog-map` takes it.
    pub(super) fn pcr_pad_name(&self) -> Option<String> {
        self.pcr_pid().map(mux_pad_name)
    }
}

/// The name of the `mpegtsmux` sink pad for `pid`. The muxer reads the PID from
/// the name (`sink_%d`, decimal), so `0x41` is `sink_65`.
fn mux_pad_name(pid: u32) -> String {
    format!("sink_{}", pid)
}

/// Request the `mpegtsmux` sink pad for `pid` by name. The error names the pad
/// and the PID: the muxer refuses a PID that is in use or reserved.
pub(super) fn request_mux_pad(mux: &gst::Element, pid: u32) -> Result<gst::Pad, String> {
    let name = mux_pad_name(pid);
    let template = mux.pad_template("sink_%d").ok_or_else(|| {
        format!("mpegtsmux has no sink_%d pad template (needed for {name}, PID {pid})")
    })?;
    mux.request_pad(&template, Some(&name), None)
        .ok_or_else(|| {
            format!(
                "mpegtsmux refused sink pad {name} for PID {pid:#x} ({pid}); \
             the PID is in use or reserved"
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn video_one_audio_one() {
        let l = PidLayout::new(1, 1);
        assert_eq!(l.video, vec![0x41]);
        assert_eq!(l.audio, vec![0x42]);
        assert_eq!(l.pcr_pid(), Some(0x41));
        assert_eq!(l.pcr_pad_name().as_deref(), Some("sink_65"));
    }

    #[test]
    fn two_video_two_audio() {
        let l = PidLayout::new(2, 2);
        assert_eq!(l.video, vec![0x41, 0x42]);
        assert_eq!(l.audio, vec![0x43, 0x44]);
        assert_eq!(l.pcr_pad_name().as_deref(), Some("sink_65"));
    }

    #[test]
    fn audio_only_puts_pcr_on_first_audio() {
        let l = PidLayout::new(0, 2);
        assert!(l.video.is_empty());
        assert_eq!(l.audio, vec![0x41, 0x42]);
        assert_eq!(l.pcr_pid(), Some(0x41));
        assert_eq!(l.pcr_pad_name().as_deref(), Some("sink_65"));
    }

    #[test]
    fn video_only() {
        let l = PidLayout::new(3, 0);
        assert_eq!(l.video, vec![0x41, 0x42, 0x43]);
        assert!(l.audio.is_empty());
        assert_eq!(l.pcr_pid(), Some(0x41));
    }

    #[test]
    fn no_tracks_has_no_pcr() {
        let l = PidLayout::new(0, 0);
        assert_eq!(l.pcr_pid(), None);
        assert_eq!(l.pcr_pad_name(), None);
    }

    #[test]
    fn video_is_below_audio_and_pids_are_unique() {
        for nv in 0..5 {
            for na in 0..5 {
                let l = PidLayout::new(nv, na);
                let all: Vec<u32> = l.video.iter().chain(l.audio.iter()).copied().collect();
                let mut sorted = all.clone();
                sorted.sort_unstable();
                sorted.dedup();
                assert_eq!(sorted, all, "{nv}v+{na}a: ascending, no duplicates");
                assert!(all.iter().all(|p| *p >= 0x41));
            }
        }
    }

    #[test]
    fn metadata_pid_follows_the_last_track() {
        assert_eq!(PidLayout::new(1, 1).metadata_pid(), 0x43);
        assert_eq!(PidLayout::new(1, 0).metadata_pid(), 0x42);
        assert_eq!(PidLayout::new(0, 2).metadata_pid(), 0x43);
        assert_eq!(PidLayout::new(2, 2).metadata_pid(), 0x45);
        assert_eq!(PidLayout::new(0, 0).metadata_pid(), 0x41);
    }

    #[test]
    fn pad_name_is_decimal() {
        assert_eq!(mux_pad_name(0x41), "sink_65");
    }
}
