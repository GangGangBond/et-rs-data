use super::*;
#[test]
fn exact_snapshot_retains_small_changes_and_removes_zero_levels() {
    let mut book = LocalOrderBook::from_snapshot(
        BinanceDepthSnapshot {
            last_update_id: 10,
            bids: vec![["99.99".into(), "2".into()], ["99.98".into(), "3".into()]],
            asks: vec![["100.01".into(), "4".into()]],
        },
        0.01,
    )
    .unwrap();
    assert!(book
        .apply_delta(BinanceDepthDelta {
            event_time: 11,
            first_update_id: 11,
            final_update_id: 11,
            bids: vec![
                ["99.99".into(), "2.01".into()],
                ["99.98".into(), "0".into()]
            ],
            asks: vec![]
        })
        .unwrap());
    let snapshot = book.snapshot("TEST", 11);
    assert_eq!(snapshot.bids.len(), 1);
    assert!((snapshot.bids[0][0] - 99.99).abs() < 1e-9);
    assert_eq!(snapshot.bids[0][1], 2.01);
    assert!((snapshot.asks[0][0] - 100.01).abs() < 1e-9);
    assert_eq!(snapshot.asks[0][1], 4.0);
    assert!(book
        .apply_delta(BinanceDepthDelta {
            event_time: 13,
            first_update_id: 13,
            final_update_id: 13,
            bids: vec![],
            asks: vec![]
        })
        .is_err());
}
#[test]
fn exact_snapshot_is_bounded_and_sorted_nearest_first() {
    let book = LocalOrderBook::from_snapshot(
        BinanceDepthSnapshot {
            last_update_id: 1,
            bids: (1..=200).map(|p| [p.to_string(), "1".into()]).collect(),
            asks: (201..=400).map(|p| [p.to_string(), "1".into()]).collect(),
        },
        1.0,
    )
    .unwrap();
    let snapshot = book.snapshot("TEST", 1);
    assert_eq!(snapshot.bids.len(), 100);
    assert_eq!(snapshot.asks.len(), 100);
    assert_eq!(snapshot.bids[0][0], 200.0);
    assert_eq!(snapshot.asks[0][0], 201.0);
}
