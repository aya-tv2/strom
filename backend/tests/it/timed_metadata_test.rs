//! Timed metadata: a Timed Metadata block linked into MPEG-TS/SRT Output's
//! `metadata_in` (`metadata_input` on).
//!
//! The tests build real flows through the pipeline manager, push through
//! `PipelineManager::push_metadata` (the call behind
//! `POST /api/flows/{flow_id}/blocks/{block_id}/metadata`), and read what the
//! output's `mpegtsmux` writes: the PMT must list an ID3 stream (stream type
//! 0x15) and each tag must come out in that stream's PES packets. Nothing
//! connects to the SRT listener; the bytes are taken from the muxer's source
//! pad.

use crate::common;

use gstreamer as gst;
use gstreamer::prelude::*;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use strom::gst::pipeline::PipelineManager;
use strom::metadata::{Id3Tag, MetadataPushError, TimedMetadata};
use strom_types::{BlockInstance, Flow, PropertyValue as PV};

const REQUIRED: &[&str] = &[
    "videotestsrc",
    "capsfilter",
    "valve",
    "x264enc",
    "h264parse",
    "mpegtsmux",
    "srtsink",
    "appsrc",
    "tee",
];

const OUT: &str = "tsout";
const META: &str = "meta";
/// One video track, no audio: video is PID 0x41, the metadata stream the next.
const VIDEO_PID: u16 = 0x41;
const META_PID: u16 = 0x42;
const STREAM_TYPE_ID3: u8 = 0x15;

/// What a test flow contains besides the output and its video.
#[derive(Debug, Default, Clone, Copy)]
struct Opts {
    /// `metadata_input` on the output.
    metadata_input: bool,
    /// A Timed Metadata block linked into `metadata_in`.
    linked_source: bool,
    /// A Timed Metadata block with its output unwired.
    unwired_source: bool,
    /// A closed `valve` (named `gate`) in front of the encoder.
    video_gated: bool,
    /// Raw audio linked into `metadata_in`.
    wrong_caps: bool,
    /// `repeat_interval` of the Timed Metadata block, 0 = off.
    repeat_ms: u64,
}

fn block(id: &str, definition: &str, properties: HashMap<String, PV>) -> BlockInstance {
    let computed_external_pads = strom::blocks::builtin::get_builder(definition)
        .and_then(|b| b.get_external_pads(&properties));
    BlockInstance {
        id: id.to_string(),
        block_definition_id: definition.to_string(),
        name: None,
        properties,
        position: strom_types::block::Position { x: 0.0, y: 0.0 },
        runtime_data: None,
        computed_external_pads,
    }
}

fn flow(opts: Opts) -> Flow {
    let mut flow = Flow::new("timed_metadata_flow");
    let mut properties = HashMap::from([
        ("num_video_tracks".to_string(), PV::UInt(1)),
        ("num_audio_tracks".to_string(), PV::UInt(0)),
        (
            "srt_uri".to_string(),
            PV::String(format!(
                "srt://127.0.0.1:{}?mode=listener",
                common::listener_port()
            )),
        ),
        ("wait_for_connection".to_string(), PV::Bool(false)),
    ]);
    if opts.metadata_input {
        properties.insert("metadata_input".to_string(), PV::Bool(true));
    }
    flow.blocks
        .push(block(OUT, "builtin.mpegtssrt_output", properties));
    if opts.linked_source || opts.unwired_source {
        let repeat = HashMap::from([("repeat_interval".to_string(), PV::UInt(opts.repeat_ms))]);
        flow.blocks
            .push(block(META, "builtin.timed_metadata", repeat));
    }

    let el = |id: &str, ty: &str, props: Vec<(&str, PV)>| strom_types::Element {
        id: id.to_string(),
        element_type: ty.to_string(),
        properties: props.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        position: [0.0, 0.0].into(),
        pad_properties: HashMap::new(),
    };
    flow.elements
        .push(el("src", "videotestsrc", vec![("is-live", PV::Bool(true))]));
    flow.elements.push(el(
        "caps",
        "capsfilter",
        vec![(
            "caps",
            PV::String("video/x-raw,width=320,height=240,framerate=25/1".to_string()),
        )],
    ));
    flow.elements.push(el(
        "gate",
        "valve",
        vec![("drop", PV::Bool(opts.video_gated))],
    ));
    flow.elements.push(el(
        "enc",
        "x264enc",
        vec![
            ("key-int-max", PV::UInt(25)),
            ("tune", PV::String("zerolatency".to_string())),
            ("speed-preset", PV::String("ultrafast".to_string())),
        ],
    ));
    let mut links = vec![
        ("src:src".to_string(), "caps:sink".to_string()),
        ("caps:src".to_string(), "gate:sink".to_string()),
        ("gate:src".to_string(), "enc:sink".to_string()),
        ("enc:src".to_string(), format!("{OUT}:video_in")),
    ];
    if opts.linked_source {
        links.push((format!("{META}:metadata_out"), format!("{OUT}:metadata_in")));
    }
    if opts.wrong_caps {
        flow.elements.push(el(
            "wrong",
            "audiotestsrc",
            vec![("is-live", PV::Bool(true))],
        ));
        links.push(("wrong:src".to_string(), format!("{OUT}:metadata_in")));
    }
    for (from, to) in links {
        flow.links.push(strom_types::Link { from, to });
    }
    flow
}

type Capture = Arc<Mutex<Vec<u8>>>;

/// Collect every byte the output's muxer writes.
fn capture_mux_output(manager: &PipelineManager) -> Capture {
    let mux = manager
        .pipeline()
        .by_name(&format!("{OUT}:mpegtsmux"))
        .expect("the block's mpegtsmux is in the pipeline");
    let bytes = Arc::new(Mutex::new(Vec::new()));
    let sink = bytes.clone();
    mux.static_pad("src").expect("mpegtsmux src pad").add_probe(
        gst::PadProbeType::BUFFER | gst::PadProbeType::BUFFER_LIST,
        move |_, info| {
            // The muxer pushes buffer lists as well as single buffers.
            let mut out = sink.lock().unwrap();
            match &info.data {
                Some(gst::PadProbeData::Buffer(buf)) => {
                    if let Ok(map) = buf.map_readable() {
                        out.extend_from_slice(map.as_slice());
                    }
                }
                Some(gst::PadProbeData::BufferList(list)) => {
                    for buf in list.iter() {
                        if let Ok(map) = buf.map_readable() {
                            out.extend_from_slice(map.as_slice());
                        }
                    }
                }
                _ => {}
            }
            gst::PadProbeReturn::Ok
        },
    );
    bytes
}

fn snapshot(ts: &Capture) -> Vec<u8> {
    ts.lock().unwrap().clone()
}

struct TsPacket<'a> {
    pid: u16,
    start: bool,
    payload: &'a [u8],
}

fn packets(ts: &[u8]) -> Vec<TsPacket<'_>> {
    ts.as_chunks::<188>()
        .0
        .iter()
        .filter(|p| p[0] == 0x47)
        .map(|p| {
            let afc = (p[3] >> 4) & 3;
            let mut off = 4;
            if afc & 2 != 0 {
                off += 1 + p[4] as usize;
            }
            TsPacket {
                pid: (((p[1] & 0x1f) as u16) << 8) | p[2] as u16,
                start: p[1] & 0x40 != 0,
                payload: if afc & 1 != 0 && off <= 188 {
                    &p[off..]
                } else {
                    &[]
                },
            }
        })
        .collect()
}

/// Every PSI section that starts in a packet of `pid`, from its pointer field on.
fn sections<'a>(pkts: &[TsPacket<'a>], pid: u16) -> Vec<&'a [u8]> {
    pkts.iter()
        .filter(|p| p.pid == pid && p.start && !p.payload.is_empty())
        .filter_map(|p| p.payload.get(1 + p.payload[0] as usize..))
        .collect()
}

/// Every PMT section of the capture.
fn pmts<'a>(pkts: &[TsPacket<'a>]) -> Vec<&'a [u8]> {
    let Some(pat) = sections(pkts, 0).into_iter().next() else {
        return Vec::new();
    };
    if pat.len() < 12 {
        return Vec::new();
    }
    // Header 8 bytes, then 4-byte entries: program number, PMT PID.
    let pmt_pid = (((pat[10] & 0x1f) as u16) << 8) | pat[11] as u16;
    sections(pkts, pmt_pid)
}

/// (stream_type, pid) of every elementary stream in any PMT of the capture.
/// The muxer adds a stream to its PMT when the stream's pad gets caps, so the
/// first PMT can predate a stream; the union over all of them does not.
fn pmt_streams(ts: &[u8]) -> Option<Vec<(u8, u16)>> {
    let pkts = packets(ts);
    let tables = pmts(&pkts);
    if tables.is_empty() {
        return None;
    }
    let mut streams = Vec::new();
    for pmt in tables {
        if pmt.len() < 12 {
            continue;
        }
        let section_end: usize = 3 + ((((pmt[1] & 0x0f) as usize) << 8) | pmt[2] as usize);
        let program_info = (((pmt[10] & 0x0f) as usize) << 8) | pmt[11] as usize;
        let mut i = 12 + program_info;
        while i + 5 <= section_end.saturating_sub(4).min(pmt.len()) {
            let pid = (((pmt[i + 1] & 0x1f) as u16) << 8) | pmt[i + 2] as u16;
            if !streams.contains(&(pmt[i], pid)) {
                streams.push((pmt[i], pid));
            }
            i += 5 + ((((pmt[i + 3] & 0x0f) as usize) << 8) | pmt[i + 4] as usize);
        }
    }
    Some(streams)
}

/// The PCR PID named by every PMT of the capture (bytes 8-9 of the section).
fn pmt_pcr_pids(ts: &[u8]) -> Vec<u16> {
    let pkts = packets(ts);
    let mut pids: Vec<u16> = pmts(&pkts)
        .into_iter()
        .filter(|pmt| pmt.len() >= 10)
        .map(|pmt| (((pmt[8] & 0x1f) as u16) << 8) | pmt[9] as u16)
        .collect();
    pids.sort_unstable();
    pids.dedup();
    pids
}

/// (PTS in 90 kHz ticks, payload) of every PES packet on `pid`, in order.
fn pes_packets(ts: &[u8], pid: u16) -> Vec<(Option<u64>, Vec<u8>)> {
    let mut raw: Vec<Vec<u8>> = Vec::new();
    for p in packets(ts).iter().filter(|p| p.pid == pid) {
        if p.start {
            raw.push(p.payload.to_vec());
        } else if let Some(last) = raw.last_mut() {
            last.extend_from_slice(p.payload);
        }
    }
    raw.into_iter()
        .filter_map(|pes| {
            if pes.len() < 9 || pes[..3] != [0, 0, 1] {
                return None;
            }
            let header_len = pes[8] as usize;
            let pts = (pes[7] & 0x80 != 0 && pes.len() >= 14).then(|| {
                let b = &pes[9..14];
                ((((b[0] as u64) >> 1) & 0x07) << 30)
                    | ((b[1] as u64) << 22)
                    | (((b[2] as u64) >> 1) << 15)
                    | ((b[3] as u64) << 7)
                    | ((b[4] as u64) >> 1)
            });
            Some((pts, pes.get(9 + header_len..)?.to_vec()))
        })
        .collect()
}

/// The index and PTS of the first metadata PES that carries `marker`.
fn find_tag(ts: &[u8], marker: &str) -> Option<(usize, Option<u64>)> {
    pes_packets(ts, META_PID)
        .into_iter()
        .enumerate()
        .find(|(_, (_, payload))| contains(payload, marker.as_bytes()))
        .map(|(i, (pts, _))| (i, pts))
}

/// Number of PES packets (frames) on the video PID.
fn video_frames(ts: &[u8]) -> usize {
    packets(ts)
        .iter()
        .filter(|p| p.pid == VIDEO_PID && p.start)
        .count()
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// What was captured, for a failure message: size and the PIDs seen.
fn describe(ts: &[u8]) -> String {
    let mut pids: Vec<u16> = packets(ts).iter().map(|p| p.pid).collect();
    pids.sort_unstable();
    pids.dedup();
    format!("{} bytes, PIDs {:x?}", ts.len(), pids)
}

fn tag(text: &str) -> TimedMetadata {
    TimedMetadata::Id3(Id3Tag::txxx("strom", text).expect("a valid tag"))
}

fn start(flow: &Flow) -> PipelineManager {
    gst::init().expect("gstreamer init");
    common::init_static_plugins();
    let mut manager = common::manager::build(flow).expect("flow builds");
    manager.start().expect("flow starts");
    manager
}

/// Push `text` every 200 ms until it comes out on the metadata PID or
/// `within` runs out. A push the flow is not ready for is retried.
async fn push_until_carried(
    manager: &PipelineManager,
    ts: &Capture,
    text: &str,
    within: Duration,
) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        let _ = manager.push_metadata(META, tag(text));
        tokio::time::sleep(Duration::from_millis(200)).await;
        if find_tag(&snapshot(ts), text).is_some() {
            return true;
        }
    }
    false
}

/// Push until the source takes an item (the flow is playing), within `within`.
async fn push_until_taken(manager: &PipelineManager, text: &str, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        if manager.push_metadata(META, tag(text)).is_ok() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Tags come out on their own PID, listed in the PMT, in the order they were
/// pushed, and their PTS are the running times the push returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(srt)]
async fn pushed_tags_are_carried_in_order_at_their_running_time() {
    gst::init().expect("gstreamer init");
    if !common::plugins_available(REQUIRED) {
        return;
    }
    let mut manager = start(&flow(Opts {
        metadata_input: true,
        linked_source: true,
        ..Default::default()
    }));
    let ts = capture_mux_output(&manager);

    let first = push_until_carried(&manager, &ts, "first", Duration::from_secs(20)).await;

    const BURST: usize = 20;
    let mut times = Vec::new();
    for i in 0..BURST {
        match manager.push_metadata(META, tag(&format!("burst-{i:02}"))) {
            Ok(t) => times.push(t),
            Err(e) => panic!("push {i} of the burst failed: {e}"),
        }
    }
    let last = format!("burst-{:02}", BURST - 1);
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && find_tag(&snapshot(&ts), &last).is_none() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let bytes = snapshot(&ts);
    let error = common::bus::first_error(&manager.pipeline().bus().unwrap(), Duration::ZERO);
    let _ = manager.stop();

    assert!(
        first,
        "the first tag never came out on PID {META_PID:#x} (pipeline error: {error:?}; \
         captured {})",
        describe(&bytes)
    );
    let streams = pmt_streams(&bytes).expect("the muxer wrote a PAT and a PMT");
    assert!(
        streams.contains(&(STREAM_TYPE_ID3, META_PID)),
        "the PMT must list an ID3 stream (type 0x15) on PID {META_PID:#x}: {streams:x?}"
    );
    assert_eq!(
        pmt_pcr_pids(&bytes),
        vec![VIDEO_PID],
        "the PCR must stay on the video PID in every PMT"
    );

    assert!(
        times.windows(2).all(|w| w[0] <= w[1]),
        "running times of the burst must not go back: {times:?}"
    );
    let found: Vec<(usize, Option<u64>)> = (0..BURST)
        .map(|i| {
            find_tag(&bytes, &format!("burst-{i:02}"))
                .unwrap_or_else(|| panic!("burst-{i:02} was not carried ({})", describe(&bytes)))
        })
        .collect();
    assert!(
        found.windows(2).all(|w| w[0].0 < w[1].0),
        "the burst must come out in the order it was pushed: {found:?}"
    );
    let ticks = |ns: u64| ns * 9 / 100_000;
    let (Some(pts_first), Some(pts_last)) = (found[0].1, found[BURST - 1].1) else {
        panic!("every tag PES carries a PTS: {found:?}");
    };
    let pts_span = pts_last.wrapping_sub(pts_first) & ((1 << 33) - 1);
    let time_span = ticks(times[BURST - 1]) - ticks(times[0]);
    assert!(
        pts_span.abs_diff(time_span) <= 2,
        "the PTS must follow the returned running time: PTS span {pts_span} ticks, \
         running time span {time_span} ticks"
    );
}

/// The one tag pushed once video runs, with no retry, comes out: the input
/// links to the muxer at that tag and lets it through. The other tests retry
/// and would not notice a lost first tag.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(srt)]
async fn the_first_tag_is_carried_without_a_retry() {
    gst::init().expect("gstreamer init");
    if !common::plugins_available(REQUIRED) {
        return;
    }
    let mut manager = start(&flow(Opts {
        metadata_input: true,
        linked_source: true,
        ..Default::default()
    }));
    let ts = capture_mux_output(&manager);

    // Video has run for a second, so the PCR track is ready.
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && video_frames(&snapshot(&ts)) < 25 {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let video_ran = video_frames(&snapshot(&ts)) >= 25;
    let pushed = manager.push_metadata(META, tag("only-once"));
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && find_tag(&snapshot(&ts), "only-once").is_none() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let bytes = snapshot(&ts);
    let error = common::bus::first_error(&manager.pipeline().bus().unwrap(), Duration::ZERO);
    let _ = manager.stop();

    assert!(
        video_ran,
        "video never ran, so the test checked nothing ({})",
        describe(&bytes)
    );
    assert!(pushed.is_ok(), "the push was refused: {pushed:?}");
    assert!(
        find_tag(&bytes, "only-once").is_some(),
        "the first and only tag was not carried (pipeline error: {error:?}; {})",
        describe(&bytes)
    );
}

/// PTS of every PES on the metadata PID that carries `marker`.
fn pts_of(ts: &[u8], marker: &str) -> Vec<u64> {
    pes_packets(ts, META_PID)
        .into_iter()
        .filter(|(_, payload)| contains(payload, marker.as_bytes()))
        .filter_map(|(pts, _)| pts)
        .collect()
}

/// With `repeat_interval` set, one push comes out again and again with later
/// timestamps, until the next push replaces it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(srt)]
async fn the_latest_tag_is_repeated_until_the_next_push() {
    gst::init().expect("gstreamer init");
    if !common::plugins_available(REQUIRED) {
        return;
    }
    let mut manager = start(&flow(Opts {
        metadata_input: true,
        linked_source: true,
        repeat_ms: 200,
        ..Default::default()
    }));
    let ts = capture_mux_output(&manager);

    // The repeats of this one push carry it past the wait for the PCR track.
    let taken = push_until_taken(&manager, "state-a", Duration::from_secs(10)).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline && pts_of(&snapshot(&ts), "state-a").len() < 3 {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let pushed = manager.push_metadata(META, tag("state-b"));
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && pts_of(&snapshot(&ts), "state-b").len() < 3 {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let bytes = snapshot(&ts);
    let error = common::bus::first_error(&manager.pipeline().bus().unwrap(), Duration::ZERO);
    let _ = manager.stop();

    assert!(
        taken,
        "the source never took the tag (pipeline error: {error:?})"
    );
    assert!(pushed.is_ok(), "the second push was refused: {pushed:?}");
    let (a, b) = (pts_of(&bytes, "state-a"), pts_of(&bytes, "state-b"));
    assert!(
        a.len() >= 3 && b.len() >= 3,
        "each tag must be repeated: state-a {a:?}, state-b {b:?} (pipeline error: {error:?}; {})",
        describe(&bytes)
    );
    assert!(
        a.windows(2).chain(b.windows(2)).all(|w| w[0] < w[1]),
        "every repeat is stamped anew: state-a {a:?}, state-b {b:?}"
    );
    assert!(
        a.last() <= b.first(),
        "the old tag must stop once the new one is pushed: state-a {a:?}, state-b {b:?}"
    );
}

/// The block reports the last push as it was made, repeating or not.
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(srt)]
async fn the_last_pushed_tag_can_be_read_back() {
    gst::init().expect("gstreamer init");
    if !common::plugins_available(REQUIRED) {
        return;
    }
    let mut manager = start(&flow(Opts {
        unwired_source: true,
        ..Default::default()
    }));

    assert_eq!(manager.latest_metadata(META), Ok(None));
    assert!(push_until_taken(&manager, "one", Duration::from_secs(10)).await);
    let time = manager
        .push_metadata(META, tag("two"))
        .expect("second push");
    assert_eq!(manager.latest_metadata(META), Ok(Some((tag("two"), time))));
    assert!(manager.latest_metadata(OUT).is_err());

    manager.stop().expect("stop");
}

/// Guard for the PCR rule in `metadata_input`: tags pushed while the PCR
/// track (video) has no data are dropped and never take the clock. Without
/// the rule the metadata stream is linked first and the muxer names its PID
/// as the PCR PID (docs/UPSTREAM_NOTES.md).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(srt)]
async fn tags_before_the_pcr_track_runs_are_dropped_and_never_take_the_pcr() {
    gst::init().expect("gstreamer init");
    if !common::plugins_available(REQUIRED) {
        return;
    }
    let mut manager = start(&flow(Opts {
        metadata_input: true,
        linked_source: true,
        video_gated: true,
        ..Default::default()
    }));
    let ts = capture_mux_output(&manager);

    let early_taken = push_until_taken(&manager, "early", Duration::from_secs(10)).await;
    for _ in 0..5 {
        let _ = manager.push_metadata(META, tag("early"));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Time for the muxer to write whatever the early tags caused.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before_video = snapshot(&ts);

    manager
        .pipeline()
        .by_name("gate")
        .expect("the valve is in the pipeline")
        .set_property("drop", false);
    let late = push_until_carried(&manager, &ts, "late", Duration::from_secs(20)).await;
    let bytes = snapshot(&ts);
    let error = common::bus::first_error(&manager.pipeline().bus().unwrap(), Duration::ZERO);
    let _ = manager.stop();

    assert!(
        early_taken,
        "the source never took a tag before video ran, so the test checked nothing \
         (pipeline error: {error:?})"
    );
    assert!(
        find_tag(&before_video, "early").is_none() && find_tag(&bytes, "early").is_none(),
        "a tag pushed before the PCR track had data must be dropped ({})",
        describe(&bytes)
    );
    assert!(
        late,
        "a tag pushed once video runs must be carried (pipeline error: {error:?}; {})",
        describe(&bytes)
    );
    assert_eq!(
        pmt_pcr_pids(&bytes),
        vec![VIDEO_PID],
        "the PCR must stay on the video PID in every PMT"
    );
}

/// After one tag the metadata stream goes quiet; the muxer must not wait for
/// it, and video keeps coming out at its rate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(srt)]
async fn an_idle_metadata_stream_does_not_hold_the_video() {
    gst::init().expect("gstreamer init");
    if !common::plugins_available(REQUIRED) {
        return;
    }
    let mut manager = start(&flow(Opts {
        metadata_input: true,
        linked_source: true,
        ..Default::default()
    }));
    let ts = capture_mux_output(&manager);

    let carried = push_until_carried(&manager, &ts, "only", Duration::from_secs(20)).await;
    let frames_before = video_frames(&snapshot(&ts));
    tokio::time::sleep(Duration::from_secs(3)).await;
    let frames_after = video_frames(&snapshot(&ts));
    let error = common::bus::first_error(&manager.pipeline().bus().unwrap(), Duration::ZERO);
    let _ = manager.stop();

    assert!(
        carried,
        "the tag was never carried (pipeline error: {error:?})"
    );
    // 25 fps for 3 s is 75 frames; leave room for a slow runner.
    assert!(
        frames_after - frames_before >= 40,
        "video stalled behind the idle metadata stream: {} frames in 3 s \
         (pipeline error: {error:?})",
        frames_after - frames_before
    );
}

/// Off by default: no `metadata_in` pad, no ID3 stream, and the output is not
/// something the API can push into.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(srt)]
async fn without_metadata_input_there_is_no_metadata_pad_or_stream() {
    gst::init().expect("gstreamer init");
    if !common::plugins_available(REQUIRED) {
        return;
    }
    let flow = flow(Opts::default());
    let pads = flow.blocks[0]
        .computed_external_pads
        .as_ref()
        .expect("the output computes its pads");
    assert!(
        pads.inputs.iter().all(|p| p.name != "metadata_in"),
        "no metadata_in pad by default"
    );

    let mut manager = start(&flow);
    let ts = capture_mux_output(&manager);
    let refused = manager.push_metadata(OUT, tag("x"));
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline && pmt_streams(&snapshot(&ts)).is_none() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let bytes = snapshot(&ts);
    let _ = manager.stop();

    assert_eq!(
        refused,
        Err(MetadataPushError::NoSuchSource(OUT.to_string())),
        "the output block is not a metadata source"
    );
    let streams = pmt_streams(&bytes).expect("the muxer wrote a PAT and a PMT");
    assert!(
        streams.iter().all(|(ty, _)| *ty != STREAM_TYPE_ID3),
        "no ID3 stream expected by default: {streams:x?}"
    );
}

/// The metadata input refuses what is not timed ID3, with an error that says
/// what arrived.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(srt)]
async fn other_caps_into_the_metadata_input_fail_the_flow_naming_them() {
    gst::init().expect("gstreamer init");
    if !common::plugins_available(REQUIRED) || !common::plugins_available(&["audiotestsrc"]) {
        return;
    }
    let mut manager = start(&flow(Opts {
        metadata_input: true,
        wrong_caps: true,
        ..Default::default()
    }));
    let error =
        common::bus::first_error(&manager.pipeline().bus().unwrap(), Duration::from_secs(10));
    let _ = manager.stop();

    let error = error.expect("raw audio into metadata_in must fail the flow");
    assert!(
        error.message.contains("meta/x-id3") && error.message.contains("audio/x-raw"),
        "the error names what the input takes and what arrived: {error}"
    );
}

/// A Timed Metadata block with nothing linked to its output takes pushes and
/// posts no error (Static Outputs rule).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(srt)]
async fn an_unwired_timed_metadata_block_takes_pushes_without_an_error() {
    gst::init().expect("gstreamer init");
    if !common::plugins_available(REQUIRED) {
        return;
    }
    let mut manager = start(&flow(Opts {
        unwired_source: true,
        ..Default::default()
    }));

    let taken = push_until_taken(&manager, "nobody", Duration::from_secs(10)).await;
    let more: Vec<_> = (0..5)
        .map(|i| manager.push_metadata(META, tag(&format!("nobody-{i}"))))
        .collect();
    let error =
        common::bus::first_error(&manager.pipeline().bus().unwrap(), Duration::from_secs(1));
    let _ = manager.stop();

    assert!(taken, "the unwired block never took a push");
    assert!(
        more.iter().all(|r| r.is_ok()),
        "every push is taken: {more:?}"
    );
    assert!(
        error.is_none(),
        "an unwired output posts no error: {error:?}"
    );
}

/// A stopped flow refuses pushes; the flow started again takes them through
/// the handle its new build registered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(srt)]
async fn a_restarted_flow_takes_pushes_again() {
    gst::init().expect("gstreamer init");
    if !common::plugins_available(REQUIRED) {
        return;
    }
    let opts = Opts {
        metadata_input: true,
        linked_source: true,
        ..Default::default()
    };
    let mut manager = start(&flow(opts));
    let ts = capture_mux_output(&manager);
    let first_run = push_until_carried(&manager, &ts, "run-1", Duration::from_secs(20)).await;
    let _ = manager.stop();
    let after_stop = manager.push_metadata(META, tag("stopped"));
    drop(manager);

    let mut manager = start(&flow(opts));
    let ts = capture_mux_output(&manager);
    let second_run = push_until_carried(&manager, &ts, "run-2", Duration::from_secs(20)).await;
    let error = common::bus::first_error(&manager.pipeline().bus().unwrap(), Duration::ZERO);
    let _ = manager.stop();

    assert!(first_run, "the first run never carried its tag");
    assert!(
        after_stop.is_err(),
        "a stopped flow must refuse a push: {after_stop:?}"
    );
    assert!(
        second_run,
        "the restarted flow never carried its tag (pipeline error: {error:?})"
    );
}
