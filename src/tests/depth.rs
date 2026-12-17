use super::*;
fn sample(second: u64) -> DepthSample {
    DepthSample {
        timestamp: second * 1000,
        observed_ms: second * 1000,
        price: 100.0,
        tick: 1.0,
        levels: vec![(99.0, 1.0, true), (101.0, 2.0, false)],
    }
}
#[tokio::test]
async fn five_minute_bootstrap_incremental_overlap_and_reconnect() {
    let cache = DepthCache::default();
    let end = crate::now_ms() / 1000;
    cache.reset("BTCUSDT").await;
    for second in end - 400..=end - 1 {
        cache.push("BTCUSDT", sample(second)).await;
    }
    let full = cache.get("BTCUSDT", None, None).await.unwrap();
    full.validate("BTCUSDT", crate::now_ms() as i64).unwrap();
    assert!(full.reset);
    assert_eq!(full.samples.len(), 300);
    let generation = full.generation;
    cache.push("BTCUSDT", sample(end - 1)).await;
    cache.push("BTCUSDT", sample(end)).await;
    let next = cache
        .get("BTCUSDT", Some(generation), Some(end - 1))
        .await
        .unwrap();
    assert!(!next.reset);
    assert_eq!(next.samples.len(), 1);
    assert_eq!(next.samples[0].second(), end);
    assert!(cache
        .get("BTCUSDT", Some(generation), Some(end))
        .await
        .unwrap()
        .samples
        .is_empty());
    assert!(
        cache
            .get("BTCUSDT", Some(generation), Some(end - 500))
            .await
            .unwrap()
            .reset
    );
    cache.reset("BTCUSDT").await;
    let restart = cache
        .get("BTCUSDT", Some(generation), Some(end))
        .await
        .unwrap();
    assert!(restart.reset);
    assert_ne!(restart.generation, generation);
    assert_eq!(restart.latest_ms, 0);
    assert!(restart.samples.is_empty());
    assert!(cache.get("UNKNOWN", None, None).await.is_none());
}
#[tokio::test]
async fn observation_gap_and_tick_change_invalidate_previous_seconds() {
    let cache = DepthCache::default();
    let end = crate::now_ms() / 1000;
    cache.reset("BTCUSDT").await;
    cache.push("BTCUSDT", sample(end - 5)).await;
    let generation = cache.get("BTCUSDT", None, None).await.unwrap().generation;
    cache.push("BTCUSDT", sample(end - 1)).await;
    let gap = cache
        .get("BTCUSDT", Some(generation), Some(end - 5))
        .await
        .unwrap();
    assert!(gap.reset);
    assert_eq!(gap.samples.len(), 1);
    let mut changed = sample(end);
    changed.tick = 2.0;
    cache.push("BTCUSDT", changed).await;
    let tick = cache
        .get("BTCUSDT", Some(gap.generation), Some(end - 1))
        .await
        .unwrap();
    assert!(tick.reset);
    assert_eq!(tick.samples.len(), 1);
}
