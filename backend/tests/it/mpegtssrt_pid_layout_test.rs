//! Regression test: the MPEG-TS/SRT output gives video the lowest PID and puts
//! the PCR on it, whichever stream connects to the muxer first.
//!
//! The block links its video and audio chains to `mpegtsmux` once caps arrive,
//! and used to request unnamed pads. The muxer numbered them in request order
//! (65, 66, ...) and took the first stream it saw as PCR, so raw audio, which
//! usually has caps first, got the lower PID and the PCR. Some broadcast
//! receivers (an Appear X20 behind AWS MediaConnect) never decode video in
//! that layout. The video here is delayed on purpose so audio connects first.

use crate::common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use strom::blocks::builtin::mpegtssrt::MpegTsSrtOutputBuilder;
use strom::blocks::BlockBuilder;
use strom_types::PropertyValue;

use gstreamer as gst;
use gstreamer::prelude::*;

/// Elements this test needs beyond core GStreamer.
const REQUIRED: &[&str] = &[
    "mpegtsmux",
    "srtsink",
    "x264enc",
    "h264parse",
    "avenc_aac",
    "aacparse",
    "videotestsrc",
    "audiotestsrc",
    "audioconvert",
    "audioresample",
    "capsfilter",
    "queue",
];

/// What the last PMT in the stream says.
#[derive(Debug, Default)]
struct Layout {
    pcr_pid: u16,
    /// (stream_type, pid), in PMT order.
    streams: Vec<(u8, u16)>,
}

/// Start of the section in a packet that begins one, if any.
fn section_start(pkt: &[u8]) -> Option<&[u8]> {
    if pkt[1] & 0x40 == 0 {
        return None;
    }
    let mut off = 4;
    if pkt[3] & 0x20 != 0 {
        off += 1 + pkt[4] as usize;
    }
    let pointer = *pkt.get(off)? as usize;
    pkt.get(off + 1 + pointer..)
}

/// The layout of the last PMT in `data`, found through the PAT.
fn parse_layout(data: &[u8]) -> Option<Layout> {
    let first =
        (0..188).find(|&o| data.get(o) == Some(&0x47) && data.get(o + 188) == Some(&0x47))?;
    let mut pmt_pid = None;
    let mut layout = None;
    for pkt in data[first..].chunks_exact(188) {
        let pid = (((pkt[1] & 0x1f) as u16) << 8) | pkt[2] as u16;
        let Some(sec) = section_start(pkt) else {
            continue;
        };
        if sec.len() < 12 {
            continue;
        }
        let section_length = (((sec[1] & 0x0f) as usize) << 8) | sec[2] as usize;
        let end = (3 + section_length).saturating_sub(4);
        if sec.len() < end {
            continue;
        }
        if pid == 0 && sec[0] == 0x00 {
            let mut i = 8;
            while i + 4 <= end {
                let program = ((sec[i] as u16) << 8) | sec[i + 1] as u16;
                if program != 0 {
                    pmt_pid = Some((((sec[i + 2] & 0x1f) as u16) << 8) | sec[i + 3] as u16);
                }
                i += 4;
            }
        } else if Some(pid) == pmt_pid && sec[0] == 0x02 {
            let pcr_pid = (((sec[8] & 0x1f) as u16) << 8) | sec[9] as u16;
            let mut i = 12 + ((((sec[10] & 0x0f) as usize) << 8) | sec[11] as usize);
            let mut streams = Vec::new();
            while i + 5 <= end {
                let es_pid = (((sec[i + 1] & 0x1f) as u16) << 8) | sec[i + 2] as u16;
                streams.push((sec[i], es_pid));
                i += 5 + ((((sec[i + 3] & 0x0f) as usize) << 8) | sec[i + 4] as usize);
            }
            layout = Some(Layout { pcr_pid, streams });
        }
    }
    layout
}

/// Run the block with `num_video` video tracks (each delayed by `video_delay`)
/// and one raw audio track, and return the layout of the last PMT it wrote.
fn muxed_layout(num_video: u64, video_delay: gst::ClockTime) -> Layout {
    gst::init().expect("gst init");
    common::init_static_plugins();

    let instance_id = "tsout";
    let mut props: HashMap<String, PropertyValue> = HashMap::new();
    props.insert(
        "num_video_tracks".to_string(),
        PropertyValue::UInt(num_video),
    );
    props.insert("num_audio_tracks".to_string(), PropertyValue::UInt(1));
    // A listener nobody connects to: the test reads what srtsink is handed.
    props.insert(
        "srt_uri".to_string(),
        PropertyValue::String(format!(
            "srt://127.0.0.1:{}?mode=listener",
            common::free_udp_port()
        )),
    );
    props.insert(
        "wait_for_connection".to_string(),
        PropertyValue::Bool(false),
    );

    let ctx = common::block::context();
    let built = MpegTsSrtOutputBuilder
        .build(instance_id, &props, &ctx)
        .expect("mpegts/srt output block builds");

    let pipeline = gst::Pipeline::new();
    let by_id = common::block::install(&pipeline, &built);

    for i in 0..num_video {
        let video_src = gst::ElementFactory::make("videotestsrc")
            .property("num-buffers", 60i32)
            .property("is-live", true)
            .build()
            .expect("videotestsrc");
        let video_caps = gst::ElementFactory::make("capsfilter")
            .property(
                "caps",
                gst::Caps::builder("video/x-raw")
                    .field("width", 320i32)
                    .field("height", 240i32)
                    .field("framerate", gst::Fraction::new(25, 1))
                    .build(),
            )
            .build()
            .expect("capsfilter");
        let video_enc = gst::ElementFactory::make("x264enc")
            .property("key-int-max", 10u32)
            .property_from_str("tune", "zerolatency")
            .build()
            .expect("x264enc");
        // Holds the encoded video back so audio reaches the muxer first. Test
        // only: the limits make room for the delay, they are not a tuning.
        let delay = gst::ElementFactory::make("queue")
            .property("min-threshold-time", video_delay.nseconds())
            .property("max-size-time", video_delay.nseconds() * 3)
            .property("max-size-buffers", 0u32)
            .property("max-size-bytes", 0u32)
            .build()
            .expect("queue");
        pipeline
            .add_many([&video_src, &video_caps, &video_enc, &delay])
            .unwrap();
        gst::Element::link_many([&video_src, &video_caps, &video_enc, &delay]).unwrap();
        let name = if num_video == 1 {
            format!("{}:video_input", instance_id)
        } else {
            format!("{}:video_input_{}", instance_id, i)
        };
        delay
            .link(by_id.get(&name).expect("block exposes the video input"))
            .expect("link video into the block");
    }

    let audio_src = gst::ElementFactory::make("audiotestsrc")
        .property("num-buffers", 200i32)
        .property("is-live", true)
        .build()
        .expect("audiotestsrc");
    pipeline.add(&audio_src).unwrap();
    audio_src
        .link(
            by_id
                .get(&format!("{}:audio_input_0", instance_id))
                .expect("block exposes audio_input_0"),
        )
        .expect("link audio into the block");

    common::block::run_setups(&ctx);

    let sink_pad = by_id
        .get(&format!("{}:srtsink", instance_id))
        .expect("block exposes srtsink")
        .static_pad("sink")
        .expect("srtsink has a sink pad");
    let bytes: Arc<Mutex<Vec<u8>>> = Arc::default();
    let recorder = bytes.clone();
    sink_pad
        // The muxer pushes buffer lists as well as single buffers.
        .add_probe(
            gst::PadProbeType::BUFFER | gst::PadProbeType::BUFFER_LIST,
            move |_pad, info| {
                let mut out = recorder.lock().unwrap();
                match info.data.as_ref() {
                    Some(gst::PadProbeData::Buffer(buffer)) => {
                        if let Ok(map) = buffer.map_readable() {
                            out.extend_from_slice(map.as_slice());
                        }
                    }
                    Some(gst::PadProbeData::BufferList(list)) => {
                        for buffer in list.iter() {
                            if let Ok(map) = buffer.map_readable() {
                                out.extend_from_slice(map.as_slice());
                            }
                        }
                    }
                    _ => {}
                }
                gst::PadProbeReturn::Ok
            },
        )
        .expect("probe attaches to the srtsink sink pad");

    pipeline.set_state(gst::State::Playing).expect("PLAYING");

    let bus = pipeline.bus().expect("pipeline has a bus");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    let mut error = None;
    let mut reached_eos = false;
    while std::time::Instant::now() < deadline {
        if let Some(msg) = bus.timed_pop(gst::ClockTime::from_mseconds(200)) {
            match msg.view() {
                gst::MessageView::Error(err) => {
                    let src = err
                        .src()
                        .map(|o| o.name().to_string())
                        .unwrap_or_else(|| "unknown".to_string());
                    error = Some(format!("{}: {} ({:?})", src, err.error(), err.debug()));
                    break;
                }
                gst::MessageView::Eos(_) => {
                    reached_eos = true;
                    break;
                }
                _ => {}
            }
        }
    }
    let _ = pipeline.set_state(gst::State::Null);
    if let Some(e) = error {
        panic!("pipeline errored: {}", e);
    }

    let data = bytes.lock().unwrap().clone();
    parse_layout(&data).unwrap_or_else(|| {
        let mut per_pid: std::collections::BTreeMap<u16, usize> = Default::default();
        for pkt in data.chunks_exact(188) {
            if pkt[0] == 0x47 {
                *per_pid
                    .entry((((pkt[1] & 0x1f) as u16) << 8) | pkt[2] as u16)
                    .or_default() += 1;
            }
        }
        panic!(
            "no PAT/PMT found: {} bytes captured, EOS reached: {}, first bytes {:02x?}, packets per PID {:?}",
            data.len(),
            reached_eos,
            &data[..data.len().min(16)],
            per_pid
        )
    })
}

fn elements_missing() -> bool {
    gst::init().expect("gst init");
    common::init_static_plugins();
    REQUIRED
        .iter()
        .any(|e| gst::ElementFactory::find(e).is_none())
}

/// The guard. With unnamed pads the audio, connecting first, gets PID 65 and
/// the PCR, and this fails.
#[test]
fn video_has_the_lowest_pid_and_the_pcr_when_audio_connects_first() {
    if elements_missing() {
        panic!("elements missing: {:?}", REQUIRED);
    }
    let layout = muxed_layout(1, gst::ClockTime::from_seconds(1));
    let pids: Vec<u16> = layout.streams.iter().map(|s| s.1).collect();
    assert_eq!(pids, vec![256, 257], "video first, audio after: {layout:?}");
    assert_eq!(layout.pcr_pid, 256, "PCR on the video PID: {layout:?}");
}

/// Audio only: the audio takes the first PID and carries the PCR.
#[test]
fn audio_only_block_puts_the_pcr_on_audio() {
    if elements_missing() {
        panic!("elements missing: {:?}", REQUIRED);
    }
    let layout = muxed_layout(0, gst::ClockTime::ZERO);
    let pids: Vec<u16> = layout.streams.iter().map(|s| s.1).collect();
    assert_eq!(pids, vec![256], "{layout:?}");
    assert_eq!(layout.pcr_pid, 256, "{layout:?}");
}
