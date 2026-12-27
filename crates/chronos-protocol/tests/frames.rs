use chronos_core::{
    Event, EventHeader, EventKind, ExchangeId, InstrumentId, LevelUpdate, MarketValueError, Price,
    Quantity, RecordingSequence, Side, SourceSequence, Timestamp, Trade, TradeId,
};
use chronos_protocol::{
    BufferTooSmall, DecodeError, LEVEL_FRAME_LEN, MAX_FRAME_LEN, TRADE_FRAME_LEN, decode, encode,
};

#[rustfmt::skip]
const TRADE_BYTES: [u8; TRADE_FRAME_LEN] = [
    0x01, 0x01, 0x01, 0x01, 0x34, 0x12, 0x48, 0x00,
    0xef, 0xcd, 0xab, 0x89, 0x00, 0x00, 0x00, 0x00,
    0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01,
    0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12, 0x11,
    0x28, 0x27, 0x26, 0x25, 0x24, 0x23, 0x22, 0x21,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    0x0f, 0x27, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x02, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x38, 0x37, 0x36, 0x35, 0x34, 0x33, 0x32, 0x31,
];

#[rustfmt::skip]
const LEVEL_BYTES: [u8; LEVEL_FRAME_LEN] = [
    0x01, 0x02, 0x02, 0x00, 0x34, 0x12, 0x40, 0x00,
    0xef, 0xcd, 0xab, 0x89, 0x00, 0x00, 0x00, 0x00,
    0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01,
    0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12, 0x11,
    0x28, 0x27, 0x26, 0x25, 0x24, 0x23, 0x22, 0x21,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
];

const HEADER: EventHeader = EventHeader {
    exchange: ExchangeId(0x1234),
    instrument: InstrumentId(0x89ab_cdef),
    exchange_time: Timestamp(0x0102_0304_0506_0708),
    receive_time: Timestamp(0x1112_1314_1516_1718),
    recording_sequence: RecordingSequence(0x2122_2324_2526_2728),
    source_sequence: Some(SourceSequence(u64::MAX)),
};

fn trade_event() -> Event {
    Event {
        header: HEADER,
        kind: EventKind::Trade(
            Trade::new(
                TradeId(0x3132_3334_3536_3738),
                Some(Side::Buy),
                Price::from_atoms(9_999),
                Quantity::from_atoms(258),
            )
            .unwrap(),
        ),
    }
}

#[test]
fn trade_matches_golden_bytes() {
    let event = trade_event();
    let mut output = [0xff; TRADE_FRAME_LEN];
    assert_eq!(encode(&event, &mut output), Ok(TRADE_FRAME_LEN));
    assert_eq!(output, TRADE_BYTES);
    assert_eq!(decode(&TRADE_BYTES), Ok(event));
}

#[test]
fn level_deletion_matches_golden_bytes_and_reuses_the_trade_buffer() {
    let event = Event {
        header: EventHeader {
            source_sequence: None,
            ..HEADER
        },
        kind: EventKind::LevelUpdate(
            LevelUpdate::new(
                Side::Sell,
                Price::from_atoms(i64::MAX),
                Quantity::from_atoms(0),
            )
            .unwrap(),
        ),
    };
    let mut output = TRADE_BYTES;
    assert_eq!(encode(&event, &mut output), Ok(LEVEL_FRAME_LEN));
    assert_eq!(output[..LEVEL_FRAME_LEN], LEVEL_BYTES);
    assert_eq!(output[LEVEL_FRAME_LEN..], TRADE_BYTES[LEVEL_FRAME_LEN..]);
    assert_eq!(decode(&LEVEL_BYTES), Ok(event));
}

#[test]
fn zero_source_sequence_is_distinct_from_an_absent_sequence() {
    let mut event = trade_event();
    let EventKind::Trade(mut trade) = event.kind else {
        unreachable!();
    };
    trade.aggressor = None;
    event.kind = EventKind::Trade(trade);
    let mut output = [0; MAX_FRAME_LEN];
    for source_sequence in [None, Some(SourceSequence(0))] {
        event.header.source_sequence = source_sequence;
        let length = encode(&event, &mut output).unwrap();
        assert_eq!(decode(&output[..length]), Ok(event));
    }
}

#[test]
fn a_short_output_buffer_is_untouched() {
    let mut output = [0xa5; TRADE_FRAME_LEN - 1];
    assert_eq!(
        encode(&trade_event(), &mut output),
        Err(BufferTooSmall {
            required: TRADE_FRAME_LEN,
            available: TRADE_FRAME_LEN - 1,
        })
    );
    assert_eq!(output, [0xa5; TRADE_FRAME_LEN - 1]);
}

#[test]
fn rejects_truncated_and_overlong_frames() {
    for frame in [&TRADE_BYTES[..], &LEVEL_BYTES[..]] {
        for length in 0..frame.len() {
            let expected = if length < 8 {
                DecodeError::TruncatedPrefix { actual: length }
            } else {
                DecodeError::InvalidFrameLength {
                    expected: frame.len(),
                    actual: length,
                }
            };
            assert_eq!(decode(&frame[..length]), Err(expected));
        }
    }
    let mut output = [0; TRADE_FRAME_LEN + 1];
    output[..TRADE_FRAME_LEN].copy_from_slice(&TRADE_BYTES);
    assert_eq!(
        decode(&output),
        Err(DecodeError::InvalidFrameLength {
            expected: TRADE_FRAME_LEN,
            actual: TRADE_FRAME_LEN + 1,
        })
    );
}

#[test]
fn rejects_invalid_metadata() {
    for (offset, value, error) in [
        (0, 2, DecodeError::UnsupportedVersion(2)),
        (1, 99, DecodeError::UnknownKind(99)),
        (2, 3, DecodeError::InvalidSide(3)),
        (3, 3, DecodeError::UnknownFlags(3)),
        (
            6,
            64,
            DecodeError::InvalidDeclaredLength {
                expected: TRADE_FRAME_LEN,
                declared: 64,
            },
        ),
        (15, 1, DecodeError::NonzeroReservedBytes),
        (3, 0, DecodeError::UnexpectedSourceSequence),
    ] {
        let mut frame = TRADE_BYTES;
        frame[offset] = value;
        assert_eq!(decode(&frame), Err(error));
    }
    let mut frame = LEVEL_BYTES;
    frame[2] = 0;
    assert_eq!(decode(&frame), Err(DecodeError::InvalidSide(0)));
}

#[test]
fn rejects_invalid_market_values() {
    let mut trade = TRADE_BYTES;
    trade[56..64].fill(0);
    assert_eq!(
        decode(&trade),
        Err(DecodeError::InvalidMarketValue(
            MarketValueError::NonPositiveTradeQuantity
        ))
    );
    let mut level = LEVEL_BYTES;
    level[56..64].copy_from_slice(&(-1_i64).to_le_bytes());
    assert_eq!(
        decode(&level),
        Err(DecodeError::InvalidMarketValue(
            MarketValueError::NegativeLevelQuantity
        ))
    );
    trade = TRADE_BYTES;
    trade[48..56].copy_from_slice(&i64::MIN.to_le_bytes());
    assert_eq!(
        decode(&trade),
        Err(DecodeError::InvalidMarketValue(
            MarketValueError::NonPositivePrice
        ))
    );
}
