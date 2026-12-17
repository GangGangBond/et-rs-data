use super::*;
#[test]
fn win_rate_priority_accounts_for_completed_sample_size() {
    assert!(performance_rank(20, 30) > performance_rank(1, 1));
    assert!(performance_rank(70, 100) > performance_rank(7, 10));
    assert_eq!(performance_rank(0, 0), 0.0);
    assert_eq!(performance_rank(0, 100), 0.0);
    assert!(performance_rank(70, 100) > performance_rank(50, 100));
}
fn busy() -> Features {
    Features {
        trades: 1000,
        maker_trades: 900,
        active_seconds: 500,
        active_minutes: 20,
        span_ms: 1_200_000,
        buy_notional: 100_000.0,
        sell_notional: 100_000.0,
        position_notional: 10_000.0,
        snapshot_known: true,
        ..Default::default()
    }
}
#[test]
fn exclusion_requires_sustained_two_sided_turnover_not_large_split_orders() {
    assert_eq!(
        busy().excluded_reason(),
        Some("maker_two_sided_high_turnover")
    );
    let mut f = busy();
    f.maker_trades = 200;
    assert_eq!(
        f.excluded_reason(),
        Some("frequent_two_sided_high_turnover")
    );
    f.buy_notional = 199_000.0;
    f.sell_notional = 1_000.0;
    assert_eq!(f.excluded_reason(), None);
    f = busy();
    f.active_seconds = 2;
    assert_eq!(f.excluded_reason(), None);
    f = busy();
    f.snapshot_known = false;
    assert_eq!(f.excluded_reason(), None);
    assert!(
        f.behavior_pattern().is_some(),
        "unknown inventory requires assessment, not automatic exclusion"
    );
    f = busy();
    f.position_notional = 100_000.0;
    assert_eq!(f.excluded_reason(), None);
}
#[test]
fn per_coin_sampling_preserves_holdings_and_deduplicates_multicoin_accounts() {
    let h = |address: &str, coin: &str, notional| Holding {
        address: address.into(),
        coin: coin.into(),
        notional,
        attempted_ms: None,
        performance: 0.0,
    };
    let holdings = vec![
        h("large", "BTC", 1000.0),
        h("large", "ETH", 2000.0),
        h("btc2", "BTC", 500.0),
        h("eth2", "ETH", 200.0),
        h("smallcoin", "SOL", 1.0),
    ];
    let selected = choose(&holdings, &["BTC".into(), "ETH".into(), "SOL".into()], 3);
    assert_eq!(
        selected,
        BTreeSet::from(["large".into(), "smallcoin".into(), "btc2".into()])
    );
}
