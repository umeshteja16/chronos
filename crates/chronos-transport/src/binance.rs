//! Binance Spot public diff-depth feed for a single instrument.

use std::{
    collections::VecDeque,
    num::NonZeroUsize,
    ops::ControlFlow,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use chronos_book::{BookError, ReferenceBook, Snapshot, UpdateOutcome};
use chronos_core::{
    DecimalError, Event, EventHeader, EventKind, Instrument, LevelUpdate, MarketValueError, Price,
    Quantity, RecordingSequence, Side, SourceSequence, Timestamp,
};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::{net::TcpStream, time};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Error as WebSocketError, Message, protocol::WebSocketConfig},
};

#[cfg(test)]
mod tests;

const SNAPSHOT_LIMIT: usize = 5_000;
const MAX_PAYLOAD_BYTES: usize = 512 * 1024;
const MAX_BUFFERED_MESSAGES: usize = 64;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(20);
const READ_TIMEOUT: Duration = Duration::from_secs(10);
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[derive(Debug, thiserror::Error)]
pub enum FeedError {
    #[error("expected a Binance symbol consisting of 1 to 32 uppercase ASCII letters or digits")]
    InvalidSymbol,
    #[error("book capacity must be at least {SNAPSHOT_LIMIT} levels per side")]
    InvalidCapacity,
    #[error("snapshot request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("WebSocket failed: {0}")]
    WebSocket(Box<WebSocketError>),
    #[error("could not decode the depth message: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid decimal in depth message: {0}")]
    Decimal(#[from] DecimalError),
    #[error("invalid level in depth message: {0}")]
    MarketValue(#[from] MarketValueError),
    #[error("order book rejected input: {0}")]
    Book(#[from] BookError),
    #[error("unexpected WebSocket message or instrument")]
    UnexpectedMessage,
    #[error("the exchange closed the feed")]
    Disconnected,
    #[error("market data payload exceeds the size limit")]
    PayloadTooLarge,
    #[error("snapshot synchronization buffer is full")]
    BufferFull,
    #[error("{0} timed out")]
    Timeout(&'static str),
    #[error("exchange timestamp is outside the supported epoch range")]
    Timestamp,
    #[error("local clock is outside the supported epoch range")]
    Clock,
    #[error("recording sequence exhausted")]
    RecordingSequence,
}

impl From<WebSocketError> for FeedError {
    fn from(error: WebSocketError) -> Self {
        Self::WebSocket(Box::new(error))
    }
}

impl FeedError {
    fn terminal(&self) -> bool {
        match self {
            Self::Http(error) => error
                .status()
                .is_some_and(|status| status.is_client_error()),
            Self::WebSocket(error) => matches!(
                error.as_ref(),
                WebSocketError::Http(response) if response.status().is_client_error()
            ),
            Self::Clock | Self::RecordingSequence => true,
            _ => false,
        }
    }
}

/// One accepted exchange message, including its inclusive source sequence range.
#[derive(Debug)]
pub struct DepthBatch<'a> {
    pub first: SourceSequence,
    pub last: SourceSequence,
    pub exchange_time: Timestamp,
    pub receive_time: Timestamp,
    pub levels: &'a [LevelUpdate],
    instrument: Instrument,
    first_recording_sequence: u64,
}

impl DepthBatch<'_> {
    /// Produce canonical events in wire order (bids, then asks).
    /// Each event preserves the exchange's final update ID for this batch.
    pub fn events(&self) -> impl ExactSizeIterator<Item = Event> + '_ {
        self.levels
            .iter()
            .enumerate()
            .map(|(offset, &level)| Event {
                header: EventHeader {
                    exchange: self.instrument.exchange,
                    instrument: self.instrument.instrument,
                    exchange_time: self.exchange_time,
                    receive_time: self.receive_time,
                    source_sequence: Some(self.last),
                    recording_sequence: RecordingSequence(
                        self.first_recording_sequence + offset as u64,
                    ),
                },
                kind: EventKind::LevelUpdate(level),
            })
    }
}

#[derive(Debug)]
pub enum FeedNotice<'a> {
    /// The book already includes this batch. The first batch after each connection
    /// also carries the snapshot from immediately before that batch.
    Depth {
        snapshot: Option<Snapshot<'a>>,
        batch: DepthBatch<'a>,
        book: &'a ReferenceBook,
    },
    /// The previous book is invalid for live use. A new snapshot is required.
    Reconnecting {
        reason: &'a FeedError,
        delay: Duration,
    },
}

/// An unauthenticated client for one Binance Spot 100 ms diff-depth stream.
pub struct BinanceDepth {
    symbol: String,
    instrument: Instrument,
    capacity: NonZeroUsize,
    websocket_url: String,
    snapshot_url: String,
    http: reqwest::Client,
}

impl BinanceDepth {
    pub fn new(
        symbol: &str,
        instrument: Instrument,
        capacity: NonZeroUsize,
    ) -> Result<Self, FeedError> {
        if symbol.is_empty()
            || symbol.len() > 32
            || !symbol
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        {
            return Err(FeedError::InvalidSymbol);
        }
        if capacity.get() < SNAPSHOT_LIMIT {
            return Err(FeedError::InvalidCapacity);
        }
        let stream = symbol.to_ascii_lowercase();
        Ok(Self {
            symbol: symbol.to_owned(),
            instrument,
            capacity,
            websocket_url: format!("wss://data-stream.binance.vision/ws/{stream}@depth@100ms"),
            snapshot_url: format!(
                "https://data-api.binance.vision/api/v3/depth?symbol={symbol}&limit={SNAPSHOT_LIMIT}"
            ),
            http: reqwest::Client::builder()
                .timeout(CONNECT_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        })
    }

    /// Run on a Tokio runtime until the callback breaks, a terminal error occurs,
    /// or the caller cancels the future. Keep the synchronous callback short.
    ///
    /// The client's recording order begins at one and is retained across reconnects.
    pub async fn run(
        &self,
        mut on_notice: impl FnMut(FeedNotice<'_>) -> ControlFlow<()>,
    ) -> Result<(), FeedError> {
        let mut recording = Recording::default();
        let mut backoff = Duration::from_secs(1);
        loop {
            let mut published = false;
            let result = self
                .session(&mut recording, |notice| {
                    published = true;
                    on_notice(notice)
                })
                .await;
            let Err(reason) = result else {
                return Ok(());
            };
            if reason.terminal() {
                return Err(reason);
            }
            if published {
                backoff = Duration::from_secs(1);
            }
            if on_notice(FeedNotice::Reconnecting {
                reason: &reason,
                delay: backoff,
            })
            .is_break()
            {
                return Ok(());
            }
            time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    }

    async fn session(
        &self,
        recording: &mut Recording,
        mut publish: impl FnMut(FeedNotice<'_>) -> ControlFlow<()>,
    ) -> Result<(), FeedError> {
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_PAYLOAD_BYTES))
            .max_frame_size(Some(MAX_PAYLOAD_BYTES));
        let (mut socket, _) = time::timeout(
            CONNECT_TIMEOUT,
            connect_async_with_config(&self.websocket_url, Some(config), false),
        )
        .await
        .map_err(|_| FeedError::Timeout("WebSocket handshake"))??;
        let (image, mut pending) = time::timeout(
            SNAPSHOT_TIMEOUT,
            self.bootstrap(&mut socket, recording.last_source),
        )
        .await
        .map_err(|_| FeedError::Timeout("snapshot synchronization"))??;
        let mut book = ReferenceBook::new(
            self.instrument.exchange,
            self.instrument.instrument,
            self.capacity,
        );
        let snapshot = Snapshot {
            exchange: self.instrument.exchange,
            instrument: self.instrument.instrument,
            sequence: SourceSequence(image.last),
            levels: &image.levels,
        };
        book.install_snapshot(snapshot)?;
        let mut initial = Some(snapshot);
        loop {
            let frame = match pending.pop_front() {
                Some(frame) => frame,
                None => self.read_depth(&mut socket).await?,
            };
            let outcome = book.apply_range(
                self.instrument.exchange,
                self.instrument.instrument,
                frame.first,
                frame.last,
                &frame.levels,
            )?;
            if outcome == UpdateOutcome::Applied {
                let batch = recording.batch(self.instrument, &frame)?;
                if publish(FeedNotice::Depth {
                    snapshot: initial.take(),
                    batch,
                    book: &book,
                })
                .is_break()
                {
                    return Ok(());
                }
            }
        }
    }

    async fn bootstrap(
        &self,
        socket: &mut Socket,
        last_published: u64,
    ) -> Result<(Image, VecDeque<Frame>), FeedError> {
        let first = self.read_depth(socket).await?;
        let min_snapshot = first.first.0.max(last_published);
        let mut pending = VecDeque::from([first]);
        let mut retry_delay = Duration::ZERO;
        loop {
            let fetch = async move {
                time::sleep(retry_delay).await;
                self.fetch_image().await
            };
            tokio::pin!(fetch);
            let image = loop {
                tokio::select! {
                    result = &mut fetch => break result?,
                    result = self.read_depth(socket) => {
                        let frame = result?;
                        if pending.len() >= MAX_BUFFERED_MESSAGES {
                            return Err(FeedError::BufferFull);
                        }
                        pending.push_back(frame);
                    }
                }
            };
            if image.last >= min_snapshot {
                pending.retain(|frame| frame.last.0 > image.last);
                return Ok((image, pending));
            }
            retry_delay = Duration::from_secs(1);
        }
    }

    async fn fetch_image(&self) -> Result<Image, FeedError> {
        let mut response = self
            .http
            .get(&self.snapshot_url)
            .send()
            .await?
            .error_for_status()?;
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if chunk.len() > MAX_PAYLOAD_BYTES - body.len() {
                return Err(FeedError::PayloadTooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        Image::decode(&body, self.instrument)
    }

    async fn read_depth(&self, socket: &mut Socket) -> Result<Frame, FeedError> {
        time::timeout(READ_TIMEOUT, async {
            loop {
                match socket.next().await.transpose()? {
                    Some(Message::Text(text)) => {
                        let receive_time = utc_now()?;
                        return Frame::decode(
                            text.as_bytes(),
                            &self.symbol,
                            self.instrument,
                            receive_time,
                        );
                    }
                    Some(Message::Ping(_)) => socket.flush().await?,
                    Some(Message::Pong(_)) => {}
                    Some(Message::Close(_)) => {
                        socket.flush().await?;
                        return Err(FeedError::Disconnected);
                    }
                    None => return Err(FeedError::Disconnected),
                    _ => return Err(FeedError::UnexpectedMessage),
                }
            }
        })
        .await
        .map_err(|_| FeedError::Timeout("depth message"))?
    }
}

#[derive(Default)]
struct Recording {
    last_sequence: u64,
    last_receive_time: u64,
    last_source: u64,
}

impl Recording {
    fn batch<'a>(
        &mut self,
        instrument: Instrument,
        frame: &'a Frame,
    ) -> Result<DepthBatch<'a>, FeedError> {
        let first_recording_sequence = self
            .last_sequence
            .checked_add(1)
            .ok_or(FeedError::RecordingSequence)?;
        self.last_sequence = self
            .last_sequence
            .checked_add(frame.levels.len() as u64)
            .ok_or(FeedError::RecordingSequence)?;
        self.last_receive_time = self.last_receive_time.max(frame.receive_time.0);
        self.last_source = frame.last.0;
        Ok(DepthBatch {
            first: frame.first,
            last: frame.last,
            exchange_time: frame.exchange_time,
            receive_time: Timestamp(self.last_receive_time),
            levels: &frame.levels,
            instrument,
            first_recording_sequence,
        })
    }
}

struct Frame {
    first: SourceSequence,
    last: SourceSequence,
    exchange_time: Timestamp,
    receive_time: Timestamp,
    levels: Vec<LevelUpdate>,
}

struct Image {
    last: u64,
    levels: Vec<LevelUpdate>,
}

type WireLevels<'a> = Vec<[&'a str; 2]>;

#[derive(Deserialize)]
struct WireFrame<'a> {
    e: &'a str,
    s: &'a str,
    #[serde(rename = "E")]
    time_ms: u64,
    #[serde(rename = "U")]
    first: u64,
    #[serde(rename = "u")]
    last: u64,
    #[serde(rename = "b", borrow)]
    bids: WireLevels<'a>,
    #[serde(rename = "a", borrow)]
    asks: WireLevels<'a>,
}

#[derive(Deserialize)]
struct WireImage<'a> {
    #[serde(rename = "lastUpdateId")]
    last: u64,
    #[serde(borrow)]
    bids: WireLevels<'a>,
    #[serde(borrow)]
    asks: WireLevels<'a>,
}

impl Frame {
    fn decode(
        payload: &[u8],
        symbol: &str,
        instrument: Instrument,
        receive_time: Timestamp,
    ) -> Result<Self, FeedError> {
        let wire: WireFrame<'_> = serde_json::from_slice(payload)?;
        if wire.e != "depthUpdate" || wire.s != symbol {
            return Err(FeedError::UnexpectedMessage);
        }
        if wire.first > wire.last {
            return Err(BookError::InvalidSequenceRange.into());
        }
        let time = wire
            .time_ms
            .checked_mul(1_000_000)
            .ok_or(FeedError::Timestamp)?;
        Ok(Self {
            first: SourceSequence(wire.first),
            last: SourceSequence(wire.last),
            exchange_time: Timestamp(time),
            receive_time,
            levels: parse_levels(wire.bids, wire.asks, instrument)?,
        })
    }
}

impl Image {
    fn decode(payload: &[u8], instrument: Instrument) -> Result<Self, FeedError> {
        let wire: WireImage<'_> = serde_json::from_slice(payload)?;
        if wire.bids.len() > SNAPSHOT_LIMIT || wire.asks.len() > SNAPSHOT_LIMIT {
            return Err(FeedError::PayloadTooLarge);
        }
        Ok(Self {
            last: wire.last,
            levels: parse_levels(wire.bids, wire.asks, instrument)?,
        })
    }
}

fn parse_levels(
    bids: WireLevels<'_>,
    asks: WireLevels<'_>,
    instrument: Instrument,
) -> Result<Vec<LevelUpdate>, FeedError> {
    let mut levels = Vec::with_capacity(bids.len() + asks.len());
    for (wire, side) in [(bids, Side::Buy), (asks, Side::Sell)] {
        for [price, quantity] in wire {
            levels.push(LevelUpdate::new(
                side,
                Price::parse(price, instrument.price_scale)?,
                Quantity::parse(quantity, instrument.quantity_scale)?,
            )?);
        }
    }
    Ok(levels)
}

fn utc_now() -> Result<Timestamp, FeedError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| FeedError::Clock)?;
    let nanos = elapsed
        .as_nanos()
        .try_into()
        .map_err(|_| FeedError::Clock)?;
    Ok(Timestamp(nanos))
}
