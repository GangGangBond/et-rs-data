use super::*;
#[test]
fn rejects_stale_wrong_symbol_unsorted_future_and_nonfinite_windows() {
    let sample = DepthSample {
        timestamp: 1_000_000,
        observed_ms: 1_000_000,
        price: 100.0,
        tick: 1.0,
        levels: vec![(99.0, 1.0, true)],
    };
    let valid = DepthWindow {
        version: VERSION,
        symbol: "BTCUSDT".into(),
        generation: 1,
        reset: true,
        server_time: 1_000_000,
        latest_ms: 1_000_000,
        samples: vec![sample],
    };
    assert!(valid.validate("BTCUSDT", 1_000_000).is_ok());
    assert!(valid.validate("ETHUSDT", 1_000_000).is_err());
    assert!(valid.validate("BTCUSDT", 1_006_000).is_err());
    let mut bad = valid.clone();
    bad.samples.push(bad.samples[0].clone());
    assert!(bad.validate("BTCUSDT", 1_000_000).is_err());
    let mut bad = valid.clone();
    bad.samples[0].timestamp += 6000;
    assert!(bad.validate("BTCUSDT", 1_000_000).is_err());
    let mut bad = valid.clone();
    bad.samples[0].levels[0].1 = f64::NAN;
    assert!(bad.validate("BTCUSDT", 1_000_000).is_err());
    let mut bad = valid;
    bad.samples[0].timestamp -= 301000;
    assert!(bad.validate("BTCUSDT", 1_000_000).is_err());
}
