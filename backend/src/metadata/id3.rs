//! ID3v2 tags for timed metadata (`meta/x-id3`). Builds and checks the bytes
//! only: no GStreamer, no transport encoding.

/// The largest tag accepted. A PES packet of a non-video stream carries at most
/// 65535 bytes, and the tag is sent as one PES packet.
pub const MAX_ID3_TAG_BYTES: usize = 32 * 1024;

/// A complete ID3v2 tag whose header is known to match its length.
#[derive(Debug, Clone)]
pub struct Id3Tag {
    bytes: Vec<u8>,
    /// Description and value, for a tag built by [`Id3Tag::txxx`], so it can
    /// be reported the way it was asked for.
    txxx: Option<(String, String)>,
}

/// Tags are equal when their bytes are, however they were built.
impl PartialEq for Id3Tag {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl Eq for Id3Tag {}

impl Id3Tag {
    /// Take a complete tag as it is. It must start like an ID3v2 tag and be as
    /// long as its header says.
    pub fn from_raw(tag: Vec<u8>) -> Result<Self, String> {
        validate_raw_tag(&tag)?;
        Ok(Self {
            bytes: tag,
            txxx: None,
        })
    }

    /// An ID3v2.4 tag with one `TXXX` (user defined text) frame, text in UTF-8.
    pub fn txxx(description: &str, value: &str) -> Result<Self, String> {
        if description.contains('\0') || value.contains('\0') {
            return Err("the TXXX `description` and `value` must not contain NUL".to_string());
        }
        // Frame body: encoding (3 = UTF-8), description, NUL, value.
        let mut body = Vec::with_capacity(2 + description.len() + value.len());
        body.push(3u8);
        body.extend_from_slice(description.as_bytes());
        body.push(0);
        body.extend_from_slice(value.as_bytes());

        let mut frame = Vec::with_capacity(10 + body.len());
        frame.extend_from_slice(b"TXXX");
        frame.extend_from_slice(&syncsafe(body.len())?);
        frame.extend_from_slice(&[0, 0]);
        frame.extend_from_slice(&body);

        let mut tag = Vec::with_capacity(10 + frame.len());
        tag.extend_from_slice(b"ID3");
        tag.extend_from_slice(&[4, 0, 0]);
        tag.extend_from_slice(&syncsafe(frame.len())?);
        tag.extend_from_slice(&frame);
        check_size(tag.len())?;
        Ok(Self {
            bytes: tag,
            txxx: Some((description.to_string(), value.to_string())),
        })
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Description and value, if the tag was built from them.
    pub fn as_txxx(&self) -> Option<(&str, &str)> {
        self.txxx
            .as_ref()
            .map(|(description, value)| (description.as_str(), value.as_str()))
    }
}

fn check_size(len: usize) -> Result<(), String> {
    if len > MAX_ID3_TAG_BYTES {
        return Err(format!(
            "tag is {len} bytes, the limit is {MAX_ID3_TAG_BYTES}"
        ));
    }
    Ok(())
}

fn validate_raw_tag(tag: &[u8]) -> Result<(), String> {
    check_size(tag.len())?;
    if tag.len() < 10 || &tag[..3] != b"ID3" {
        return Err(
            "not an ID3v2 tag (it must start with \"ID3\" and a 10-byte header)".to_string(),
        );
    }
    let declared = read_syncsafe(&tag[6..10]).ok_or("tag header size is not syncsafe")? + 10;
    // A tag may carry a footer (flag 0x10) of 10 more bytes.
    let footer = if tag[5] & 0x10 != 0 { 10 } else { 0 };
    if tag.len() != declared + footer {
        return Err(format!(
            "tag is {} bytes but its header declares {}",
            tag.len(),
            declared + footer
        ));
    }
    Ok(())
}

/// A size as four syncsafe bytes (7 bits each, top bit clear).
fn syncsafe(n: usize) -> Result<[u8; 4], String> {
    if n >= 1 << 28 {
        return Err("size does not fit a syncsafe integer".to_string());
    }
    Ok([
        ((n >> 21) & 0x7f) as u8,
        ((n >> 14) & 0x7f) as u8,
        ((n >> 7) & 0x7f) as u8,
        (n & 0x7f) as u8,
    ])
}

fn read_syncsafe(b: &[u8]) -> Option<usize> {
    if b.len() != 4 || b.iter().any(|x| x & 0x80 != 0) {
        return None;
    }
    Some(((b[0] as usize) << 21) | ((b[1] as usize) << 14) | ((b[2] as usize) << 7) | b[3] as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn txxx_tag_layout() {
        let tag = Id3Tag::txxx("cue", "hi").unwrap().into_bytes();
        // body = 1 + 3 + 1 + 2 = 7; frame = 10 + 7 = 17; tag = 10 + 17
        assert_eq!(tag.len(), 27);
        assert_eq!(&tag[..6], b"ID3\x04\x00\x00");
        assert_eq!(read_syncsafe(&tag[6..10]), Some(17));
        assert_eq!(&tag[10..14], b"TXXX");
        assert_eq!(read_syncsafe(&tag[14..18]), Some(7));
        assert_eq!(&tag[20..], b"\x03cue\0hi");
    }

    #[test]
    fn built_tag_passes_raw_validation() {
        let tag = Id3Tag::txxx("", "x").unwrap();
        assert_eq!(Id3Tag::from_raw(tag.as_bytes().to_vec()).unwrap(), tag);
    }

    #[test]
    fn refuses_what_is_not_an_id3_tag() {
        assert!(Id3Tag::from_raw(vec![0; 12]).is_err());
        assert!(Id3Tag::from_raw(b"ID3".to_vec()).is_err());
    }

    #[test]
    fn refuses_nul_in_txxx_text() {
        assert!(Id3Tag::txxx("", "a\0b").is_err());
        assert!(Id3Tag::txxx("a\0b", "x").is_err());
    }

    #[test]
    fn refuses_a_tag_whose_header_lies_about_its_length() {
        let mut tag = Id3Tag::txxx("", "x").unwrap().into_bytes();
        tag.push(0);
        assert!(Id3Tag::from_raw(tag).is_err());
    }

    #[test]
    fn accepts_a_tag_with_a_footer() {
        let mut tag = Id3Tag::txxx("", "x").unwrap().into_bytes();
        tag[5] |= 0x10;
        tag.extend_from_slice(b"3DI\x04\x00\x10\x00\x00\x00\x11");
        assert!(Id3Tag::from_raw(tag).is_ok());
    }

    #[test]
    fn refuses_an_oversized_tag() {
        let big = "a".repeat(MAX_ID3_TAG_BYTES);
        assert!(Id3Tag::txxx("", &big).is_err());
    }

    #[test]
    fn syncsafe_round_trip() {
        for n in [0usize, 127, 128, 16384, (1 << 28) - 1] {
            assert_eq!(read_syncsafe(&syncsafe(n).unwrap()), Some(n));
        }
        assert!(syncsafe(1 << 28).is_err());
    }
}
