use super::*;
#[test]
fn distribution_keeps_sides_and_unknown_liquidations_separate() {
    let p = |quantity, entry_price, liquidation_price| Position {
        address: "x".into(),
        quantity,
        entry_price,
        liquidation_price,
        observed_ms: 1,
        exchange_ms: 1,
    };
    let positions = vec![
        p(2.0, Some(105.0), Some(80.0)),
        p(-3.0, Some(109.0), Some(130.0)),
        p(7.0, Some(100.0), None),
    ];
    let entries = distribution(&positions, 10.0, false);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].long_quantity, 9.0);
    assert_eq!(entries[0].short_quantity, 3.0);
    let liquidations = distribution(&positions, 10.0, true);
    assert_eq!(liquidations.len(), 2);
    assert_eq!(
        liquidations
            .iter()
            .map(|b| b.long_quantity + b.short_quantity)
            .sum::<f64>(),
        5.0
    );
    assert!(distribution(&positions, f64::NAN, true).is_empty());
}
