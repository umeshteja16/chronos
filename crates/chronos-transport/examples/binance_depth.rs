use std::{error::Error, num::NonZeroUsize, ops::ControlFlow, time::Duration};

use chronos_core::{DecimalScale, ExchangeId, Instrument, InstrumentId};
use chronos_transport::binance::{BinanceDepth, FeedNotice};
use tokio::time::{Instant, timeout};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let scale = DecimalScale::new(8)?;
    let feed = BinanceDepth::new(
        "BTCUSDT",
        Instrument {
            exchange: ExchangeId(1),
            instrument: InstrumentId(1),
            price_scale: scale,
            quantity_scale: scale,
        },
        NonZeroUsize::new(20_000).unwrap(),
    )?;
    let mut start = None;
    let mut messages = 0;
    let mut levels = 0;
    let mut covered_ids = 0_u64;
    let mut reconnects = 0;
    let mut snapshots = 0;
    let mut arrival_lag_ms = Vec::with_capacity(300);
    let result = timeout(
        Duration::from_secs(90),
        feed.run(|notice| {
            match notice {
                FeedNotice::Depth {
                    batch,
                    snapshot,
                    book,
                } => {
                    start.get_or_insert_with(Instant::now);
                    if snapshot.is_some() {
                        snapshots += 1;
                    }
                    messages += 1;
                    levels += batch.levels.len();
                    covered_ids += batch.last.0 - batch.first.0 + 1;
                    arrival_lag_ms.push(
                        (i128::from(batch.receive_time.0) - i128::from(batch.exchange_time.0))
                            / 1_000_000,
                    );
                    if messages == 300 {
                        println!(
                            "best_bid={:?} best_ask={:?}",
                            book.best_bid(),
                            book.best_ask()
                        );
                        return ControlFlow::Break(());
                    }
                }
                FeedNotice::Reconnecting { reason, delay } => {
                    reconnects += 1;
                    eprintln!("reconnect in {delay:?} after {reason}");
                }
            }
            ControlFlow::Continue(())
        }),
    )
    .await;
    println!(
        "messages={messages} levels={levels} covered_ids={covered_ids} snapshots={snapshots} reconnects={reconnects}"
    );
    if let Some(start) = start {
        arrival_lag_ms.sort_unstable();
        let percentile = |pct: usize| arrival_lag_ms[(messages * pct).div_ceil(100) - 1];
        println!(
            "elapsed_s={:.3} event_to_app_ms_p50={} event_to_app_ms_p99={}",
            start.elapsed().as_secs_f64(),
            percentile(50),
            percentile(99)
        );
    }
    result??;
    Ok(())
}
