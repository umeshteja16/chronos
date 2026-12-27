use std::io;

use chronos_core::Event;
use chronos_protocol::{MAX_FRAME_LEN, decode, encode};

pub(super) const HEADER_LEN: usize = 24;
pub(super) const RECORD_LEN: usize = 80;
const MAGIC: &[u8; 8] = b"CHRONOSJ";
const VERSION: u32 = 1;
const EVENT: u8 = 1;
const SEAL: u8 = 2;
const PAYLOAD: std::ops::Range<usize> = 4..4 + MAX_FRAME_LEN;

pub(super) enum Record {
    Event(Event),
    Seal(u64),
}

pub(super) fn header(id: u64) -> [u8; HEADER_LEN] {
    let mut bytes = [0; HEADER_LEN];
    bytes[..8].copy_from_slice(MAGIC);
    bytes[8..12].copy_from_slice(&VERSION.to_le_bytes());
    bytes[12..20].copy_from_slice(&id.to_le_bytes());
    write_checksum(&mut bytes);
    bytes
}

pub(super) fn validate_header(bytes: &[u8; HEADER_LEN], id: u64) -> io::Result<()> {
    if bytes != &header(id) {
        return Err(invalid(
            "invalid journal header, version, segment ID or checksum",
        ));
    }
    Ok(())
}

pub(super) fn event_record(event: &Event) -> [u8; RECORD_LEN] {
    let mut bytes = [0; RECORD_LEN];
    bytes[0] = EVENT;
    encode(event, &mut bytes[PAYLOAD]).expect("record holds every canonical event");
    write_checksum(&mut bytes);
    bytes
}

pub(super) fn seal_record(count: u64) -> [u8; RECORD_LEN] {
    let mut bytes = [0; RECORD_LEN];
    bytes[0] = SEAL;
    bytes[4..12].copy_from_slice(&count.to_le_bytes());
    write_checksum(&mut bytes);
    bytes
}

pub(super) fn decode_record(bytes: &[u8; RECORD_LEN]) -> io::Result<Record> {
    let (body, checksum) = bytes.split_at(RECORD_LEN - 4);
    if checksum != crc32fast::hash(body).to_le_bytes() {
        return Err(invalid("journal record checksum mismatch"));
    }
    if bytes[1..4] != [0; 3] {
        return Err(invalid("invalid journal record reserved bytes"));
    }
    let payload = &bytes[PAYLOAD];
    match bytes[0] {
        EVENT => {
            let length = usize::from(u16::from_le_bytes([payload[6], payload[7]]));
            let (frame, padding) = payload
                .split_at_checked(length)
                .ok_or_else(|| invalid("invalid journal frame length"))?;
            if padding.iter().any(|byte| *byte != 0) {
                return Err(invalid("nonzero journal frame padding"));
            }
            decode(frame)
                .map(Record::Event)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
        }
        SEAL => {
            let (count, padding) = payload.split_at(8);
            if padding.iter().any(|byte| *byte != 0) {
                return Err(invalid("nonzero journal seal padding"));
            }
            Ok(Record::Seal(u64::from_le_bytes(
                count.try_into().expect("eight bytes"),
            )))
        }
        _ => Err(invalid("unknown journal record type")),
    }
}

fn write_checksum(bytes: &mut [u8]) {
    let (body, checksum) = bytes.split_at_mut(bytes.len() - 4);
    checksum.copy_from_slice(&crc32fast::hash(body).to_le_bytes());
}

pub(super) fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}
