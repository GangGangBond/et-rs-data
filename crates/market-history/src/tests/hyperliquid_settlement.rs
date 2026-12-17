use super::*;
#[test]
fn zero_price_settlement_does_not_reject_the_whole_address_history() {
    // Captured exchange settlement: losing outcome contracts settle at zero.
    let mut fill: Fill = serde_json::from_value(serde_json::json!({
        "coin":"#68320","px":"0.0","sz":"102.0","side":"A",
        "time":1791063726267_i64,"startPosition":"102.0","dir":"Settlement",
        "closedPnl":"-19.80636","fee":"0.0","tid":541992059932418_u64,"feeToken":"USDC"
    }))
    .unwrap();
    assert!(fill.valid());
    fill.dir = "Close Long".into();
    assert!(!fill.valid());
    fill.dir = "Settlement".into();
    fill.px = "-1".into();
    assert!(!fill.valid());
}
