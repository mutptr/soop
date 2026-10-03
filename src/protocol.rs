use anyhow::{Result, ensure};
use bytes::{BufMut, Bytes, BytesMut};

pub const MAX_BODY: usize = 10 * 1024 * 1024;

#[derive(Clone, Copy)]
pub struct Quality {
    pub id: u32,
    pub center: &'static str,
    stream: &'static str,
    key_type: &'static str,
    mask: u32,
}

impl Quality {
    pub const ORIGINAL: Self = Self {
        id: 2,
        center: "ori",
        stream: "original",
        key_type: "app",
        mask: 1,
    };

    pub fn from_id(id: u32) -> Option<Self> {
        let (center, stream, key_type, mask) = match id {
            1 => ("high", "hd", "app", 2),
            2 => return Some(Self::ORIGINAL),
            3 => ("normal", "hd", "multi", 4),
            4 => ("low", "sd", "app", 8),
            10 => ("high_4000", "hd4k", "app", 16),
            11 => ("high_8000", "hd8k", "app", 32),
            _ => return None,
        };
        Some(Self {
            id,
            center,
            stream,
            key_type,
            mask,
        })
    }

    pub fn stream_key(&self, bno: u32) -> String {
        format!("{bno}-{}-{}-live", self.key_type, self.stream)
    }
}

pub struct Packet {
    pub service: u32,
    pub result: i32,
    pub body: Bytes,
}

fn u32_at(data: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap())
}

pub fn decode(buffer: &mut BytesMut) -> Result<Option<Packet>> {
    if buffer.len() < 16 {
        return Ok(None);
    }
    let service = u32_at(buffer, 0);
    let result = u32_at(buffer, 4);
    let length = u32_at(buffer, 8) as usize;
    ensure!(
        u32_at(buffer, 12) == service ^ result ^ length as u32,
        "ISS header checksum mismatch"
    );
    ensure!(length <= MAX_BODY, "ISS packet exceeds 10 MiB");
    if buffer.len() < length + 16 {
        return Ok(None);
    }
    let packet = buffer.split_to(length + 16).freeze();
    Ok(Some(Packet {
        service,
        result: result as i32,
        body: packet.slice(16..),
    }))
}

pub fn encode(service: u32, body: &[u8]) -> Bytes {
    let mut packet = BytesMut::with_capacity(16 + body.len());
    packet.put_u32_le(service);
    packet.put_u32_le(0);
    packet.put_u32_le(body.len() as u32);
    packet.put_u32_le(service ^ body.len() as u32);
    packet.extend_from_slice(body);
    packet.freeze()
}

/// `resume`이 0이 아니면 마지막 미디어 다음 인덱스부터 버퍼 없이 이어받기
pub fn join(key: &str, quality: Quality, buffer_ms: u32, resume: u64) -> Bytes {
    let mut body = [0_u8; 2584];
    body[..key.len()].copy_from_slice(key.as_bytes());
    body[256..260].copy_from_slice(&1_u32.to_le_bytes());
    body[260..264].copy_from_slice(b"Mac\0");
    body[2568..2572].copy_from_slice(&quality.mask.to_le_bytes());
    body[2572..2580].copy_from_slice(&resume.to_le_bytes());
    let buffer_ms = if resume == 0 { buffer_ms } else { u32::MAX };
    body[2580..2584].copy_from_slice(&buffer_ms.to_le_bytes());
    encode(40011, &body)
}

pub fn start(key: &str) -> Bytes {
    let mut body = [0_u8; 1284];
    body[..key.len()].copy_from_slice(key.as_bytes());
    encode(40002, &body)
}

pub fn keep_alive(key: &str) -> Bytes {
    let mut body = [0_u8; 256];
    body[..key.len()].copy_from_slice(key.as_bytes());
    encode(40003, &body)
}

pub fn codec(joined: &[u8]) -> Result<u16> {
    ensure!(joined.len() >= 2656, "Truncated ISS join response");
    ensure!(
        u32_at(joined, 0) == 0,
        "ISS join rejected: {}",
        u32_at(joined, 0)
    );
    // 공식 클라이언트는 알 수 없는 코덱을 버전 1로 취급
    Ok(match u32_at(joined, 1576) {
        6 => 301,
        7 => 201,
        8 => 101,
        _ => 1,
    })
}

pub fn media_index(media: &[u8]) -> Option<u64> {
    media
        .get(8..16)
        .map(|index| u64::from_le_bytes(index.try_into().unwrap()))
}

/// 40010 스트림 제어의 CDN 전환 명령
pub fn cdn_change_requested(control: &[u8]) -> bool {
    control.len() >= 1284 && u32_at(control, 256) == 1
}

pub fn live_cache(body: &[u8], video_version: u16) -> Result<Bytes> {
    ensure!(body.len() >= 40, "Truncated ISS media header");
    let size = u32_at(body, 36) as usize;
    ensure!(
        size <= MAX_BODY - 77 && body.len() >= 40 + size,
        "Invalid ISS media length"
    );
    let mut header = [0_u8; 77];
    header[..8].copy_from_slice(&(-1_i64).to_le_bytes());
    let version = if body[4] == b'A' { 1 } else { video_version };
    header[8..10].copy_from_slice(&version.to_le_bytes());
    header[10..12].copy_from_slice(&69_u16.to_le_bytes());
    header[16..20].copy_from_slice(&(size as u32).to_le_bytes());
    header[20..28].copy_from_slice(&body[8..16]);
    header[28..36].copy_from_slice(&body[16..24]);
    header[36..44].copy_from_slice(&body[16..24]);
    header[44..48].copy_from_slice(&body[..4]);
    header[48] = body[4];
    header[49..57].copy_from_slice(&body[24..32]);
    let duration = i32::from_le_bytes(body[32..36].try_into().unwrap()) as i64;
    header[57..65].copy_from_slice(&duration.to_le_bytes());
    header[65..69].copy_from_slice(&body[32..36]);
    let mut output = BytesMut::with_capacity(77 + size);
    output.extend_from_slice(&header);
    output.extend_from_slice(&body[40..40 + size]);
    Ok(output.freeze())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fragmented_and_coalesced_packets_keep_boundaries() {
        let first = encode(40007, &[1, 2, 3]);
        let second = encode(40009, &[4, 5]);
        let mut buffer = BytesMut::new();
        for byte in &first[..first.len() - 1] {
            buffer.extend_from_slice(&[*byte]);
            assert!(decode(&mut buffer).unwrap().is_none());
        }
        buffer.extend_from_slice(&first[first.len() - 1..]);
        buffer.extend_from_slice(&second);
        assert_eq!(decode(&mut buffer).unwrap().unwrap().service, 40007);
        assert_eq!(decode(&mut buffer).unwrap().unwrap().service, 40009);
        assert!(buffer.is_empty());
    }

    #[test]
    fn invalid_headers_fail_before_waiting_for_the_body() {
        let mut checksum = BytesMut::from(encode(40007, &[0]).as_ref());
        checksum[12] ^= 1;
        assert!(decode(&mut checksum).is_err());
        let mut excessive = BytesMut::new();
        excessive.put_u32_le(40007);
        excessive.put_u32_le(0);
        excessive.put_u32_le(MAX_BODY as u32 + 1);
        excessive.put_u32_le(40007 ^ (MAX_BODY as u32 + 1));
        assert!(decode(&mut excessive).is_err());
        let mut rejected = BytesMut::new();
        rejected.put_u32_le(40006);
        rejected.put_i32_le(-1);
        rejected.put_u32_le(0);
        rejected.put_u32_le(40006 ^ u32::MAX);
        assert_eq!(decode(&mut rejected).unwrap().unwrap().result, -1);
    }

    #[test]
    fn resumed_join_continues_after_the_last_media_without_buffering() {
        let quality = Quality::ORIGINAL;
        let fresh = join("k", quality, 2000, 0);
        assert_eq!(&fresh[16 + 2572..16 + 2580], &[0; 8]);
        assert_eq!(&fresh[16 + 2580..16 + 2584], &2000_u32.to_le_bytes());
        let resumed = join("k", quality, 2000, 42);
        assert_eq!(&resumed[16 + 2572..16 + 2580], &42_u64.to_le_bytes());
        assert_eq!(&resumed[16 + 2580..16 + 2584], &u32::MAX.to_le_bytes());
    }

    #[test]
    fn malformed_media_is_rejected_without_panicking() {
        assert!(live_cache(&[0; 39], 1).is_err());
        let mut truncated = [0_u8; 40];
        truncated[4] = b'I';
        truncated[36..40].copy_from_slice(&1_u32.to_le_bytes());
        assert!(live_cache(&truncated, 1).is_err());
        assert!(codec(&[0; 2655]).is_err());
    }

    #[test]
    fn stream_keys_match_the_official_client() {
        let key = |id| Quality::from_id(id).unwrap().stream_key(7);
        assert_eq!(key(2), "7-app-original-live");
        assert_eq!(key(3), "7-multi-hd-live");
        assert_eq!(key(10), "7-app-hd4k-live");
    }

    #[test]
    fn keep_alive_carries_the_ascii_stream_key() {
        let packet = keep_alive("7-app-original-live");
        let body = &packet[16..];
        assert_eq!(body.len(), 256);
        assert_eq!(&body[..19], b"7-app-original-live");
        assert!(body[19..].iter().all(|&byte| byte == 0));
    }
}
