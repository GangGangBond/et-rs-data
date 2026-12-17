//! Versioned, factual perpetual evidence. Quantities are base units; USD notionals
//! use Hyperliquid's mark price, never the Binance spot price. No signal scores.
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Evidence {
    pub version: u32,
    pub source: String,
    pub market: String,
    pub coin: String,
    pub spot_symbol: String,
    pub server_time_ms: i64,
    pub started_ms: Option<i64>,
    pub enabled: bool,
    pub supported: bool,
    pub connected: bool,
    pub gap_count: i64,
    pub last_gap_ms: Option<i64>,
    pub error: Option<String>,
    pub mark_price: Option<f64>,
    pub open_interest: Option<f64>,
    pub funding_rate: Option<f64>,
    pub context_ms: Option<i64>,
    pub discovered_addresses: i64,
    pub sampled_addresses: i64,
    pub fresh_addresses: i64,
    pub stale_addresses: i64,
    pub oldest_snapshot_ms: Option<i64>,
    pub newest_snapshot_ms: Option<i64>,
    pub freshness_ms: i64,
    pub long_quantity: f64,
    pub short_quantity: f64,
    pub missing_entry_positions: usize,
    pub missing_liquidation_positions: usize,
    pub bucket_width: Option<f64>,
    pub entry_buckets: Vec<Bucket>,
    pub liquidation_buckets: Vec<Bucket>,
    pub largest_positions: Vec<Position>,
    #[serde(default)]
    pub positions: Vec<Position>,
    #[serde(default)]
    pub history: History,
    pub activity: Activity,
    #[serde(default)]
    pub selection: Selection,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Selection {
    pub version: u32,
    pub budget: i64,
    pub min_position_usd: f64,
    pub selected_addresses: i64,
    pub maker_excluded_addresses: i64,
    pub frequent_excluded_addresses: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Activity {
    pub start_ms: i64,
    pub end_ms: i64,
    pub trade_count: i64,
    pub buy_quantity: f64,
    pub sell_quantity: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Bucket {
    pub low: f64,
    pub high: f64,
    pub long_quantity: f64,
    pub short_quantity: f64,
    pub positions: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Position {
    pub address: String,
    pub quantity: f64,
    pub entry_price: Option<f64>,
    pub liquidation_price: Option<f64>,
    pub observed_ms: i64,
    pub exchange_ms: i64,
}

/// Exchange fills, retained separately from the public trade stream.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Fill {
    #[serde(default)]
    pub address: String,
    pub coin: String,
    pub time: i64,
    pub tid: u64,
    pub side: String,
    pub px: String,
    pub sz: String,
    pub start_position: String,
    pub closed_pnl: String,
    pub fee: String,
    pub fee_token: String,
    pub dir: String,
}
impl Fill {
    pub fn valid(&self) -> bool {
        let finite = |s: &str| s.parse::<f64>().is_ok_and(f64::is_finite);
        self.time > 0
            && !self.coin.is_empty()
            && matches!(self.side.as_str(), "B" | "A")
            && [
                &self.px,
                &self.sz,
                &self.start_position,
                &self.closed_pnl,
                &self.fee,
            ]
            .into_iter()
            .all(|s| finite(s))
            // Outcome settlement may have zero payout; ordinary executions require a price.
            && (self.px.parse::<f64>().unwrap() > 0.0
                || self.dir == "Settlement" && self.px.parse::<f64>().unwrap() == 0.0)
            && self.sz.parse::<f64>().unwrap() > 0.0
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct History {
    pub fills: Vec<Fill>,
    pub start_ms: i64,
    pub end_ms: i64,
    pub truncated: bool,
    pub sampled_addresses: usize,
    pub error: Option<String>,
}
#[derive(Clone, Debug)]
pub struct ClosedTrade {
    pub address: String,
    pub time: i64,
    pub pnl: f64,
}

/// Witnessed opening of each current position cycle, aligned to its snapshot.
/// Adds/partial closes preserve the opening; reversals start a new cycle.
/// Missing openings, discontinuities or quantity mismatches remain unknown.
pub fn position_entry_times(data: &Evidence) -> std::collections::BTreeMap<&str, i64> {
    use std::collections::{BTreeMap, HashSet};
    let positions = if data.positions.is_empty() {
        &data.largest_positions
    } else {
        &data.positions
    };
    let positions: BTreeMap<_, _> = positions.iter().map(|p| (p.address.as_str(), p)).collect();
    let mut fills: Vec<_> = data
        .history
        .fills
        .iter()
        .filter(|f| {
            f.coin == data.coin
                && f.valid()
                && positions
                    .get(f.address.as_str())
                    .is_some_and(|p| f.time <= p.exchange_ms)
        })
        .collect();
    fills.sort_by_key(|f| (f.time, f.tid));
    let mut seen = HashSet::new();
    let mut cycles = BTreeMap::<&str, (f64, Option<i64>)>::new();
    for f in fills {
        if !seen.insert((f.address.as_str(), f.tid)) {
            continue;
        }
        let start = f.start_position.parse::<f64>().unwrap();
        let size = f.sz.parse::<f64>().unwrap();
        let end = start + if f.side == "B" { size } else { -size };
        let eps = 1e-8_f64.max(size * 1e-8);
        let cycle = cycles.entry(&f.address).or_insert((start, None));
        if (cycle.0 - start).abs() > eps {
            cycle.1 = None;
        }
        if end.abs() < eps {
            cycle.1 = None;
        } else if start.abs() < eps || start * end < 0.0 {
            cycle.1 = Some(f.time);
        }
        cycle.0 = end;
    }
    cycles
        .into_iter()
        .filter_map(|(address, (quantity, opened))| {
            let p = positions[address];
            let eps = 1e-8_f64.max(p.quantity.abs() * 1e-8);
            ((p.quantity - quantity).abs() <= eps)
                .then_some(opened)
                .flatten()
                .map(|t| (address, t))
        })
        .collect()
}

/// Only flat-to-flat (or reversal) cycles with a witnessed opening qualify.
/// Partial closes accumulate; missing fills invalidate the current cycle.
/// Net USD results require USDC fees. Funding is outside this statistic.
pub fn closed_trades(fills: &[Fill]) -> Vec<ClosedTrade> {
    use std::collections::{BTreeMap, HashSet};
    let mut sorted: Vec<_> = fills.iter().filter(|f| f.valid()).collect();
    sorted.sort_by_key(|f| (f.time, f.tid));
    let mut seen = HashSet::new();
    let mut cycles = BTreeMap::<(&str, &str), (f64, f64, bool)>::new();
    let mut result = Vec::new();
    for f in sorted {
        if !seen.insert((&f.address, &f.coin, f.tid)) {
            continue;
        }
        let start = f.start_position.parse::<f64>().unwrap();
        let size = f.sz.parse::<f64>().unwrap();
        let signed = if f.side == "B" { size } else { -size };
        let end = start + signed;
        let eps = 1e-8_f64.max(size * 1e-8);
        let cycle = cycles
            .entry((&f.address, &f.coin))
            .or_insert((start, 0.0, false));
        if (cycle.0 - start).abs() > eps {
            *cycle = (start, 0.0, false);
        }
        if start.abs() < eps {
            *cycle = (start, 0.0, true);
        }
        cycle.2 &= f.fee_token == "USDC";
        let reversal = start * end < 0.0;
        let close_fee = if reversal {
            f.fee.parse::<f64>().unwrap() * start.abs() / size
        } else {
            f.fee.parse::<f64>().unwrap()
        };
        cycle.1 += f.closed_pnl.parse::<f64>().unwrap() - close_fee;
        if start.abs() >= eps && (end.abs() < eps || reversal) {
            if cycle.2 {
                result.push(ClosedTrade {
                    address: f.address.clone(),
                    time: f.time,
                    pnl: cycle.1,
                });
            }
            *cycle = (
                end,
                if reversal {
                    -(f.fee.parse::<f64>().unwrap() - close_fee)
                } else {
                    0.0
                },
                reversal && f.fee_token == "USDC",
            );
        } else {
            cycle.0 = end;
        }
    }
    result
}

#[cfg(test)]
#[path = "tests/hyperliquid_history.rs"]
mod history_tests;

#[cfg(test)]
#[path = "tests/hyperliquid_settlement.rs"]
mod settlement_tests;
