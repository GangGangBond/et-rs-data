use super::*;
fn fill(tid: u64, start: f64, size: f64, side: &str, pnl: f64) -> Fill {
    Fill {
        address: "a".into(),
        coin: "BTC".into(),
        time: tid as i64,
        tid,
        side: side.into(),
        px: "100".into(),
        sz: size.to_string(),
        start_position: start.to_string(),
        closed_pnl: pnl.to_string(),
        fee: "1".into(),
        fee_token: "USDC".into(),
        dir: "".into(),
    }
}
fn current(quantity: f64, snapshot: i64, fills: Vec<Fill>) -> Evidence {
    Evidence {
        coin: "BTC".into(),
        positions: vec![Position {
            address: "a".into(),
            quantity,
            entry_price: Some(100.0),
            liquidation_price: None,
            observed_ms: snapshot,
            exchange_ms: snapshot,
        }],
        history: History {
            fills,
            ..Default::default()
        },
        ..Default::default()
    }
}
#[test]
fn entry_time_survives_adds_partial_closes_and_resets_on_reversal() {
    let mut data = current(
        2.0,
        10,
        vec![
            fill(1, 0.0, 2.0, "B", 0.0),
            fill(2, 2.0, 1.0, "B", 0.0),
            fill(3, 3.0, 1.0, "A", 5.0),
        ],
    );
    data.history.fills.push(data.history.fills[1].clone());
    data.history.fills.reverse();
    assert_eq!(position_entry_times(&data).get("a"), Some(&1));
    data.history.fills.push(fill(4, 2.0, 3.0, "A", 10.0));
    data.positions[0].quantity = -1.0;
    assert_eq!(position_entry_times(&data).get("a"), Some(&4));
    data.history.fills.push(fill(5, -1.0, 1.0, "B", 0.0));
    assert!(position_entry_times(&data).is_empty());
}
#[test]
fn entry_time_requires_matching_snapshot_and_witnessed_continuous_history() {
    assert!(position_entry_times(&current(1.0, 10, vec![fill(1, 2.0, 1.0, "A", 0.0)])).is_empty());
    assert!(position_entry_times(&current(
        1.0,
        10,
        vec![fill(1, 0.0, 2.0, "B", 0.0), fill(3, 3.0, 2.0, "A", 0.0)]
    ))
    .is_empty());
    assert!(position_entry_times(&current(3.0, 10, vec![fill(1, 0.0, 2.0, "B", 0.0)])).is_empty());
    let data = current(
        2.0,
        2,
        vec![
            fill(1, 0.0, 2.0, "B", 0.0),
            fill(3, 2.0, 2.0, "A", 0.0),
            fill(4, 0.0, 2.0, "B", 0.0),
        ],
    );
    assert_eq!(position_entry_times(&data).get("a"), Some(&1));
}
#[test]
fn partial_closes_are_one_trade_with_all_fees_and_deduplication() {
    let mut fills = vec![
        fill(1, 0.0, 2.0, "B", 0.0),
        fill(2, 2.0, 1.0, "A", 10.0),
        fill(3, 1.0, 1.0, "A", -2.0),
    ];
    fills.push(fills[1].clone());
    fills.reverse();
    let trades = closed_trades(&fills);
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].pnl, 5.0);
}
#[test]
fn reversals_split_fees_and_start_new_cycles() {
    let trades = closed_trades(&[
        fill(1, 0.0, 1.0, "B", 0.0),
        fill(2, 1.0, 2.0, "A", 10.0),
        fill(3, -1.0, 1.0, "B", -5.0),
    ]);
    assert_eq!(trades.len(), 2);
    assert_eq!(trades[0].pnl, 8.5);
    assert_eq!(trades[1].pnl, -6.5);
}
#[test]
fn missing_openings_gaps_open_cycles_and_non_usdc_fees_do_not_count() {
    assert!(closed_trades(&[fill(1, 1.0, 1.0, "A", 10.0)]).is_empty());
    assert!(closed_trades(&[fill(1, 0.0, 2.0, "B", 0.0), fill(3, 1.0, 1.0, "A", 10.0)]).is_empty());
    assert!(closed_trades(&[fill(1, 0.0, 2.0, "B", 0.0)]).is_empty());
    let mut open = fill(1, 0.0, 1.0, "B", 0.0);
    open.fee_token = "HYPE".into();
    assert!(closed_trades(&[open, fill(2, 1.0, 1.0, "A", 10.0)]).is_empty());
}
