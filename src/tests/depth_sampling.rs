use super::*;
#[tokio::test]
async fn unchanged_fresh_book_fills_seconds_but_expired_book_cannot_fill_a_gap() {
    let book = LocalOrderBook::from_snapshot(
        market_depth::book::BinanceDepthSnapshot {
            last_update_id: 1,
            bids: vec![["99".into(), "1".into()]],
            asks: vec![["101".into(), "2".into()]],
        },
        1.0,
    )
    .unwrap();
    let mut heatmap = HeatmapCache::new(1.0);
    heatmap.apply_levels(
        "BTCUSDT",
        100_000,
        book.grouped_levels(1.0),
        Some(99.0),
        Some(101.0),
    );
    let cache = DepthCache::default();
    cache.reset("BTCUSDT").await;
    for second in 100..=105 {
        let sample = sample_book(&book, &heatmap, second * 1000, 100_000).unwrap();
        assert_eq!(sample.observed_ms, 100_000);
        cache.push("BTCUSDT", sample).await;
    }
    let all = cache.0.read().await;
    let window = &all["BTCUSDT"];
    assert_eq!(window.samples.len(), 6);
    assert_eq!(
        window.latest_ms, 100_000,
        "sampling must never forge a new exchange update time"
    );
    assert!(sample_book(&book, &heatmap, 106_000, 100_000).is_none());
    assert!(sample_book(&book, &heatmap, 100_000, 106_000).is_none());
}
