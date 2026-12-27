use chronos_book::BookStatus;
use chronos_core::{DecimalScale, ExchangeId, InstrumentId};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::oneshot,
};
use tokio_tungstenite::accept_async;

use super::*;

// Small excerpts captured from BTCUSDT public market data. Levels unrelated
// to the test are omitted. IDs, timestamps and retained values are verbatim.
const IMAGE: &str = r#"{"lastUpdateId":106119767232,"bids":[["49723.71000000","6.43832000"],["49722.55000000","0.00011000"]],"asks":[["49723.72000000","2.72320000"]]}"#;
const OLD: &str = r#"{"e":"depthUpdate","E":1798360555214,"s":"BTCUSDT","U":106119767209,"u":106119767232,"b":[["49723.71000000","6.43832000"]],"a":[["49723.72000000","2.72320000"]]}"#;
const FIRST: &str = r#"{"e":"depthUpdate","E":1798360555314,"s":"BTCUSDT","U":106119767233,"u":106119767268,"b":[["49723.71000000","6.43832000"],["49722.55000000","0.53961000"]],"a":[["49726.19000000","0.00000000"]]}"#;
const NEXT: &str = r#"{"e":"depthUpdate","E":1798360555414,"s":"BTCUSDT","U":106119767269,"u":106119767302,"b":[["49723.71000000","5.90090000"]],"a":[["49723.72000000","3.44608000"]]}"#;

fn instrument() -> Instrument {
    Instrument {
        exchange: ExchangeId(1),
        instrument: InstrumentId(1),
        price_scale: DecimalScale::new(8).unwrap(),
        quantity_scale: DecimalScale::new(8).unwrap(),
    }
}

#[test]
fn invalid_messages_do_not_produce_partial_frames() {
    assert!(matches!(
        Frame::decode(FIRST.as_bytes(), "ETHUSDT", instrument(), Timestamp(7)),
        Err(FeedError::UnexpectedMessage)
    ));
    let reversed = FIRST.replace("106119767233", "106119767269");
    assert!(matches!(
        Frame::decode(reversed.as_bytes(), "BTCUSDT", instrument(), Timestamp(7)),
        Err(FeedError::Book(BookError::InvalidSequenceRange))
    ));
    let excess_precision = FIRST.replace("0.00000000", "0.000000001");
    assert!(matches!(
        Frame::decode(
            excess_precision.as_bytes(),
            "BTCUSDT",
            instrument(),
            Timestamp(7)
        ),
        Err(FeedError::Decimal(_))
    ));
}

#[tokio::test]
async fn captured_frames_bridge_snapshot_and_gap_triggers_fresh_connection() {
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut feed =
        BinanceDepth::new("BTCUSDT", instrument(), NonZeroUsize::new(5_000).unwrap()).unwrap();
    feed.websocket_url = format!("ws://{}/depth", ws.local_addr().unwrap());
    feed.snapshot_url = format!("http://{}/snapshot", http.local_addr().unwrap());
    feed.http = reqwest::Client::builder().no_proxy().build().unwrap();

    let (published, wait_for_publication) = oneshot::channel();
    let mut published = Some(published);
    let ws_server = tokio::spawn(async move {
        let (socket, _) = ws.accept().await.unwrap();
        let mut socket = accept_async(socket).await.unwrap();
        socket.send(Message::Ping(vec![42].into())).await.unwrap();
        assert_eq!(
            socket.next().await.unwrap().unwrap(),
            Message::Pong(vec![42].into())
        );
        socket.send(Message::text(OLD)).await.unwrap();
        socket.send(Message::text(FIRST)).await.unwrap();
        socket.send(Message::text(FIRST)).await.unwrap();
        let gap = NEXT.replace("106119767269", "106119767270");
        socket.send(Message::text(gap)).await.unwrap();

        let (socket, _) = ws.accept().await.unwrap();
        let mut socket = accept_async(socket).await.unwrap();
        socket.send(Message::text(FIRST)).await.unwrap();
        socket.send(Message::text(NEXT)).await.unwrap();
        wait_for_publication.await.unwrap();
        socket.send(Message::Close(None)).await.unwrap();
        assert_eq!(socket.next().await.unwrap().unwrap(), Message::Close(None));
    });
    let http_server = tokio::spawn(async move {
        // The first reply is too old, the next covers the opening frame, and
        // the reconnect obtains a new snapshot before resuming.
        for image in [
            IMAGE.replace("106119767232", "106119767200"),
            IMAGE.to_owned(),
            IMAGE.replace("106119767232", "106119767268"),
        ] {
            let (socket, _) = http.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            assert_eq!(line, "GET /snapshot HTTP/1.1\r\n");
            loop {
                line.clear();
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{image}",
                image.len()
            );
            socket
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        }
    });

    let mut notices = 0;
    let mut events = Vec::new();
    time::timeout(
        Duration::from_secs(8),
        feed.run(|notice| {
            notices += 1;
            match (notices, notice) {
                (
                    1,
                    FeedNotice::Depth {
                        snapshot: Some(snapshot),
                        batch,
                        book,
                    },
                ) => {
                    assert_eq!(snapshot.sequence, SourceSequence(106119767232));
                    assert_eq!(batch.first, SourceSequence(106119767233));
                    assert_eq!(batch.exchange_time, Timestamp(1_798_360_555_314_000_000));
                    assert_eq!(
                        book.quantity_at(Side::Buy, Price::from_atoms(4_972_255_000_000)),
                        Some(Quantity::from_atoms(53_961_000))
                    );
                    events.extend(batch.events());
                }
                (
                    2,
                    FeedNotice::Reconnecting {
                        reason: FeedError::Book(BookError::SequenceGap { expected, received }),
                        delay,
                    },
                ) => {
                    assert_eq!(
                        (*expected, *received),
                        (SourceSequence(106119767269), SourceSequence(106119767270))
                    );
                    assert_eq!(delay, Duration::from_secs(1));
                }
                (
                    3,
                    FeedNotice::Depth {
                        snapshot: Some(snapshot),
                        batch,
                        book,
                    },
                ) => {
                    assert_eq!(snapshot.sequence, SourceSequence(106119767268));
                    assert_eq!(
                        book.status(),
                        BookStatus::Live {
                            last_applied: SourceSequence(106119767302)
                        }
                    );
                    assert_eq!(
                        book.best_bid().unwrap().1,
                        Quantity::from_atoms(590_090_000)
                    );
                    assert_eq!(
                        book.best_ask().unwrap().1,
                        Quantity::from_atoms(344_608_000)
                    );
                    events.extend(batch.events());
                    published.take().unwrap().send(()).unwrap();
                }
                (
                    4,
                    FeedNotice::Reconnecting {
                        reason: FeedError::Disconnected,
                        delay,
                    },
                ) => {
                    assert_eq!(delay, Duration::from_secs(1));
                    return ControlFlow::Break(());
                }
                (_, unexpected) => panic!("unexpected notice {unexpected:?}"),
            }
            ControlFlow::Continue(())
        }),
    )
    .await
    .unwrap()
    .unwrap();
    ws_server.await.unwrap();
    http_server.await.unwrap();

    assert_eq!(events.len(), 5);
    assert!(
        events
            .windows(2)
            .all(|pair| pair[0].header.recording_key() < pair[1].header.recording_key())
    );
    for (index, event) in events.iter().enumerate() {
        assert_eq!(
            event.header.recording_sequence,
            RecordingSequence(index as u64 + 1)
        );
        let source = if index < 3 {
            106119767268
        } else {
            106119767302
        };
        assert_eq!(event.header.source_sequence, Some(SourceSequence(source)));
    }
}
