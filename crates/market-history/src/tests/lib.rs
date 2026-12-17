use super::*;
fn trade(id: u64, time: u64, price: &str, sell: bool) -> AggTrade {
    AggTrade {
        id,
        time,
        price: price.parse().unwrap(),
        quantity: "0.1".parse().unwrap(),
        buyer_is_maker: sell,
    }
}
#[test]
fn event_time_precision_and_side_survive_rollup() {
    let mut minute = Candle::new(&trade(2, 60_001, "0.00000123", true), MINUTE_MS);
    minute.apply(&trade(1, 60_000, "0.00000122", false));
    assert_eq!(minute.open.to_string(), "0.00000122");
    assert_eq!(minute.close.to_string(), "0.00000123");
    let next = Candle::new(&trade(3, 120_000, "0.00000123", false), MINUTE_MS);
    let bars = rollup([minute, next], period_ms("5m").unwrap());
    assert_eq!(bars[0].timestamp, 0);
    assert_eq!(bars[0].volume.to_string(), "0.3");
    let level = &bars[0].levels[&"0.00000123".parse::<Decimal>().unwrap()];
    assert_eq!(level.bid, level.ask);
    let json = serde_json::to_string(&bars[0]).unwrap();
    let decoded: Candle = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded.levels.len(), 2);
}
#[test]
fn handoff_deduplicates_and_rejects_missing_trades() {
    let t = trade(10, 60_001, "100", false);
    let mut live = LiveSeries {
        last_id: Some(10),
        interval: MINUTE_MS,
        current: Some(Candle::new(&t, MINUTE_MS)),
    };
    assert!(!live.apply(&t).unwrap());
    assert!(live.apply(&trade(12, 60_002, "101", true)).is_err());
    assert_eq!(live.last_id, Some(10));
    assert!(live.apply(&trade(11, 60_002, "101", true)).unwrap());
    assert_eq!(live.current.as_ref().unwrap().volume.to_string(), "0.2");
    assert!(live.apply(&trade(12, 120_000, "102", false)).unwrap());
    assert_eq!(live.current.as_ref().unwrap().timestamp, 120_000);
}
