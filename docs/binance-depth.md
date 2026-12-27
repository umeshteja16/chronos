# Binance Spot public depth

`chronos_transport::binance::BinanceDepth` follows one symbol on the public 100 ms diff-depth stream. The caller supplies the local instrument IDs, decimal scales and maximum known levels per side. The example uses eight decimal places for both BTCUSDT fields. The connection requires no credentials. [Binance market data URLs](https://developers.binance.com/en/docs/products/spot/faqs/market_data_only)

The client reads the first WebSocket message before requesting a REST snapshot of up to 5,000 levels per side. It buffers WebSocket updates while the request is in flight and retries if the snapshot predates the stream's first update ID or the last published ID. It discards messages already covered by the snapshot. An accepted message must cover the next expected ID in its inclusive `[U, u]` range. An overlapping range can be applied because level updates set absolute quantities. A quantity of zero removes the level. The first callback includes the snapshot and the bridging batch. In that callback the reference book already includes the batch. Levels outside the initial snapshot remain unknown until the exchange sends changes for them. [Binance diff-depth synchronization](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly)

Each depth message is limited to 512 KiB, as is the snapshot response. Bootstrap can queue up to 64 parsed messages and takes at most 20 seconds after the handshake. The client also uses a 10-second handshake timeout and a 10-second wait for a depth message. It answers WebSocket pings and acknowledges close frames. A gap, malformed message, disconnect, limit breach or timeout ends the session and discards its book. Reconnects start with a new socket and REST snapshot. Backoff starts at one second, doubles to a maximum of 30 seconds, and resets after a session publishes depth. HTTP client errors such as rate limiting stop the client and return the error to the caller.

`DepthBatch::events()` emits each level in wire order with the exchange event time converted from milliseconds to nanoseconds. Each event carries the batch's final exchange ID, so several events can share a source sequence. One `run` assigns increasing recording sequences across reconnects. The receive timestamp is sampled when the text message is read and clamped at the previous published timestamp if the local wall clock moves backward.

Live book updates use `ReferenceBook::apply_range`. The individual event APIs in both books require consecutive source sequences, and canonical journal records carry the final ID only. To reconstruct a Binance book across reconnects, consumers must retain each snapshot and batch boundary, including the first ID, alongside any journaled level events. The callback exposes those inputs. Keep callbacks short so the client can continue servicing the socket.

## Verification and live observation

Offline tests use small excerpts of public BTCUSDT messages captured on 2026-12-27. A loopback HTTP and WebSocket server tests the initial snapshot retry, covered and duplicate messages, a deliberate gap, reconnect with a fresh snapshot, and WebSocket ping and close handling. The atomic ranged book test also verifies that a capacity error on one side preserves both sides.

Run the optional live probe from Ubuntu WSL2 with the pinned Rust toolchain.

```bash
CARGO_TARGET_DIR="$HOME/.cache/chronos-v2/target" \
  cargo run --locked -p chronos-transport --example binance_depth
```

On 2026-12-27, one debug run on Ubuntu WSL2 with Rust 1.100.1 and an Intel Core i7-1255U accepted 300 BTCUSDT messages containing 10,429 level changes and advertising 20,510 update IDs across their ranges. The interval from the first to the final accepted message was 29.114 seconds. The run installed one snapshot and had zero reconnects. The signed local-receive-time minus exchange-event-time differences were −198 ms at p50 and −107 ms at p99. The clocks were not calibrated, so these differences do not establish network latency. Reconnect behavior was verified on loopback.

A second run accepted 300 messages in 29.426 seconds, with 8,119 level changes, 15,177 IDs across the ranges, one snapshot and zero reconnects.
