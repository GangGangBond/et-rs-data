use super::*;

fn level(price_ticks: i64, quantity: f64, is_bid: bool) -> GroupedDepthLevel {
    GroupedDepthLevel {
        price_ticks,
        quantity,
        is_bid,
    }
}

#[test]
fn local_book_rejects_depth_sequence_gaps() {
    let snapshot = BinanceDepthSnapshot {
        last_update_id: 10,
        bids: vec![["100.0".into(), "2.0".into()]],
        asks: vec![["101.0".into(), "3.0".into()]],
    };
    let mut book = LocalOrderBook::from_snapshot(snapshot, 0.1).expect("book");
    let gap = BinanceDepthDelta {
        event_time: 1,
        first_update_id: 12,
        final_update_id: 13,
        bids: Vec::new(),
        asks: Vec::new(),
    };

    assert!(book.apply_delta(gap).is_err());
}

#[test]
fn local_book_discards_stale_updates_then_accepts_snapshot_bridge() {
    let snapshot = BinanceDepthSnapshot {
        last_update_id: 10,
        bids: vec![["100.0".into(), "2.0".into()]],
        asks: vec![["101.0".into(), "3.0".into()]],
    };
    let mut book = LocalOrderBook::from_snapshot(snapshot, 0.1).expect("book");
    let stale = BinanceDepthDelta {
        event_time: 1,
        first_update_id: 8,
        final_update_id: 10,
        bids: Vec::new(),
        asks: Vec::new(),
    };
    let bridge = BinanceDepthDelta {
        event_time: 2,
        first_update_id: 9,
        final_update_id: 11,
        bids: vec![["100.0".into(), "0.0".into()]],
        asks: vec![["100.5".into(), "4.0".into()]],
    };

    assert!(!book.apply_delta(stale).expect("stale update"));
    assert!(book.apply_delta(bridge).expect("bridging update"));
    assert_eq!(book.best_prices(), (None, Some(100.5)));
}

#[test]
fn stable_quantities_extend_a_single_run() {
    let mut cache = HeatmapCache::new(1.0);
    let first = cache.apply_levels("BTCUSDT", 100, vec![level(100, 10.0, true)], None, None);
    let second = cache.apply_levels("BTCUSDT", 200, vec![level(100, 11.0, true)], None, None);

    assert_eq!(first.started_runs.len(), 1);
    assert!(second.started_runs.is_empty());
    assert!(second.closed_runs.is_empty());
    let data = cache.data("BTCUSDT");
    assert_eq!(data.runs.len(), 1);
    assert_eq!(data.runs[0].end_time, 200);
    assert!(data.runs[0].active);
}

#[test]
fn changed_and_removed_levels_close_runs() {
    let mut cache = HeatmapCache::new(1.0);
    cache.apply_levels("BTCUSDT", 100, vec![level(100, 10.0, true)], None, None);
    let changed = cache.apply_levels("BTCUSDT", 200, vec![level(100, 20.0, true)], None, None);
    let removed = cache.apply_levels("BTCUSDT", 300, Vec::new(), None, None);

    assert_eq!(changed.started_runs.len(), 1);
    assert_eq!(changed.closed_runs.len(), 1);
    assert_eq!(removed.closed_runs.len(), 1);
    assert!(cache.data("BTCUSDT").runs.iter().all(|run| !run.active));
}

#[test]
fn automatic_tick_size_uses_nice_exchange_tick_multiple() {
    assert_eq!(choose_heatmap_tick_size(67_000.0, 0.01), 2.0);
    assert_eq!(choose_heatmap_tick_size(0.5, 0.0001), 0.0001);
}
