#![cfg(target_os = "linux")]

use std::{io, net::UdpSocket};

use chronos_core::{
    Event, EventHeader, EventKind, ExchangeId, InstrumentId, LevelUpdate, Price, Quantity,
    RecordingSequence, Side, SourceSequence, Timestamp, Trade, TradeId,
};
use chronos_protocol::{DecodeError, MAX_FRAME_LEN, encode};
use chronos_transport::{DatagramError, MAX_BATCH_SIZE, UdpReceiver};

fn loopback(batch_size: usize) -> (UdpSocket, UdpReceiver) {
    let receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    sender.connect(receiver.local_addr().unwrap()).unwrap();
    (sender, UdpReceiver::new(receiver, batch_size).unwrap())
}

fn trade(sequence: u64) -> Event {
    Event {
        header: EventHeader {
            exchange: ExchangeId(7),
            instrument: InstrumentId(42),
            exchange_time: Timestamp(100),
            receive_time: Timestamp(123),
            recording_sequence: RecordingSequence(sequence + 1000),
            source_sequence: Some(SourceSequence(sequence)),
        },
        kind: EventKind::Trade(
            Trade::new(
                TradeId(sequence),
                None,
                Price::from_atoms(1234),
                Quantity::from_atoms(2),
            )
            .unwrap(),
        ),
    }
}

fn send(socket: &UdpSocket, event: Event) {
    let mut bytes = [0; MAX_FRAME_LEN];
    let length = encode(&event, &mut bytes).unwrap();
    assert_eq!(socket.send(&bytes[..length]).unwrap(), length);
}

#[test]
fn validates_batch_size() {
    for batch_size in [0, MAX_BATCH_SIZE + 1] {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let error = UdpReceiver::new(socket, batch_size).err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
    let (_, mut receiver) = loopback(MAX_BATCH_SIZE);
    assert_eq!(receiver.receive().unwrap().len(), 0);
}

#[test]
fn batch_limit_preserves_socket_order_and_reuses_slots() {
    let (sender, mut receiver) = loopback(2);
    assert_eq!(receiver.receive().unwrap().len(), 0);
    let first = trade(7);
    let second = trade(4);
    let third = Event {
        kind: EventKind::LevelUpdate(
            LevelUpdate::new(Side::Buy, Price::from_atoms(1234), Quantity::from_atoms(0)).unwrap(),
        ),
        ..trade(7)
    };
    for event in [first, second, third] {
        send(&sender, event);
    }

    assert!(receiver.receive().unwrap().eq([Ok(first), Ok(second)]));
    assert!(receiver.receive().unwrap().eq([Ok(third)]));
    assert_eq!(receiver.receive().unwrap().len(), 0);

    send(&sender, second);
    assert!(receiver.receive().unwrap().eq([Ok(second)]));
}

#[test]
fn oversized_and_malformed_datagrams_preserve_batch_alignment() {
    let (sender, mut receiver) = loopback(4);
    let mut oversized = [0; MAX_FRAME_LEN + 1];
    encode(&trade(3), &mut oversized).unwrap();
    // The first MAX_FRAME_LEN bytes alone are a valid trade frame.
    sender.send(&oversized).unwrap();
    let mut malformed = [0; MAX_FRAME_LEN];
    encode(&trade(4), &mut malformed).unwrap();
    malformed[0] = 0xff;
    sender.send(&malformed).unwrap();
    sender.send(&[]).unwrap();
    send(&sender, trade(5));

    assert!(receiver.receive().unwrap().eq([
        Err(DatagramError::Truncated {
            length: oversized.len(),
        }),
        Err(DatagramError::Decode(DecodeError::UnsupportedVersion(0xff))),
        Err(DatagramError::Decode(DecodeError::TruncatedPrefix {
            actual: 0,
        })),
        Ok(trade(5)),
    ]));
    assert_eq!(receiver.receive().unwrap().len(), 0);
}
