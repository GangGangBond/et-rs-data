use super::*;
#[test]
fn snapshot_preserves_unknown_liquidation_and_rejects_stale_or_invalid_state() {
    let mut state: AccountState = serde_json::from_value(serde_json::json!({"time":100_000,"assetPositions":[{"position":{"coin":"BTC","szi":"-2","entryPx":"50000","liquidationPx":null,"marginUsed":"1000","leverage":{"type":"cross","value":10}}}]})).unwrap();
    state.validate(100_000).unwrap();
    assert_eq!(
        positive_optional(&state.asset_positions[0].position.liquidation_px).unwrap(),
        None
    );
    assert!(state.validate(200_000).is_err());
    state.asset_positions[0].position.szi = "NaN".into();
    assert!(state.validate(100_000).is_err());
}
#[test]
fn rejects_ambiguous_sides_and_bad_addresses() {
    let mut t: Trade = serde_json::from_value(serde_json::json!({"coin":"BTC","side":"B","px":"10","sz":"2","time":100,"tid":2,"users":["0x0000000000000000000000000000000000000001","0x0000000000000000000000000000000000000002"]})).unwrap();
    t.validate(100).unwrap();
    t.side = "Open Long".into();
    assert!(t.validate(100).is_err());
    assert!(address("0xINVALID").is_err());
}
