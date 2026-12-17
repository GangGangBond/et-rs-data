use std::collections::{BTreeMap, HashMap, VecDeque};

use crate::OrderBookSnapshot;
use serde::Deserialize;

use crate::{HeatmapData, HeatmapDepthUpdate, HeatmapOrderRun, HeatmapRunClose};

pub const HEATMAP_RETENTION_MS: u64 = 30 * 60 * 1_000;
pub const DEPTH_LEVELS_PER_SIDE: usize = 1_000;
const RUN_QUANTITY_TOLERANCE: f64 = 0.15;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BinanceDepthSnapshot {
    pub last_update_id: u64,
    pub bids: Vec<[String; 2]>,
    pub asks: Vec<[String; 2]>,
}

#[derive(Debug, Deserialize)]
pub struct BinanceDepthDelta {
    #[serde(rename = "E")]
    pub event_time: u64,
    #[serde(rename = "U")]
    pub first_update_id: u64,
    #[serde(rename = "u")]
    pub final_update_id: u64,
    #[serde(rename = "b")]
    pub bids: Vec<[String; 2]>,
    #[serde(rename = "a")]
    pub asks: Vec<[String; 2]>,
}

#[derive(Debug, Clone, Copy)]
pub struct GroupedDepthLevel {
    pub price_ticks: i64,
    pub quantity: f64,
    pub is_bid: bool,
}

pub struct LocalOrderBook {
    min_tick_size: f64,
    last_update_id: u64,
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
}

impl LocalOrderBook {
    pub fn from_snapshot(
        snapshot: BinanceDepthSnapshot,
        min_tick_size: f64,
    ) -> Result<Self, String> {
        let mut book = Self {
            min_tick_size,
            last_update_id: snapshot.last_update_id,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        };
        apply_raw_levels(&mut book.bids, &snapshot.bids, min_tick_size)?;
        apply_raw_levels(&mut book.asks, &snapshot.asks, min_tick_size)?;
        Ok(book)
    }

    pub fn apply_delta(&mut self, delta: BinanceDepthDelta) -> Result<bool, String> {
        if delta.final_update_id <= self.last_update_id {
            return Ok(false);
        }

        let expected = self.last_update_id.saturating_add(1);
        if delta.first_update_id > expected || delta.final_update_id < expected {
            return Err(format!(
                "Binance depth sequence gap: expected {expected}, received {}-{}",
                delta.first_update_id, delta.final_update_id
            ));
        }

        apply_raw_levels(&mut self.bids, &delta.bids, self.min_tick_size)?;
        apply_raw_levels(&mut self.asks, &delta.asks, self.min_tick_size)?;
        self.last_update_id = delta.final_update_id;
        Ok(true)
    }

    pub fn mid_price(&self) -> Option<f64> {
        let bid = self.bids.last_key_value()?.0;
        let ask = self.asks.first_key_value()?.0;
        Some((*bid + *ask) as f64 * self.min_tick_size / 2.0)
    }

    pub fn best_prices(&self) -> (Option<f64>, Option<f64>) {
        (
            self.bids
                .last_key_value()
                .map(|(ticks, _)| *ticks as f64 * self.min_tick_size),
            self.asks
                .first_key_value()
                .map(|(ticks, _)| *ticks as f64 * self.min_tick_size),
        )
    }

    pub fn snapshot(&self, symbol: &str, timestamp: u64) -> OrderBookSnapshot {
        OrderBookSnapshot {
            symbol: symbol.to_owned(),
            timestamp,
            tick_size: self.min_tick_size,
            bids: self
                .bids
                .iter()
                .rev()
                .take(100)
                .map(|(p, q)| [*p as f64 * self.min_tick_size, *q])
                .collect(),
            asks: self
                .asks
                .iter()
                .take(100)
                .map(|(p, q)| [*p as f64 * self.min_tick_size, *q])
                .collect(),
        }
    }

    pub fn grouped_levels(&self, heatmap_tick_size: f64) -> Vec<GroupedDepthLevel> {
        let group_ticks = (heatmap_tick_size / self.min_tick_size).round().max(1.0) as i64;
        let mut grouped = BTreeMap::<(i64, bool), f64>::new();

        for (ticks, quantity) in self.bids.iter().rev().take(DEPTH_LEVELS_PER_SIDE) {
            let price_ticks = ticks.div_euclid(group_ticks) * group_ticks;
            *grouped.entry((price_ticks, true)).or_default() += quantity;
        }
        for (ticks, quantity) in self.asks.iter().take(DEPTH_LEVELS_PER_SIDE) {
            let price_ticks = ticks.div_euclid(group_ticks) * group_ticks
                + i64::from(ticks.rem_euclid(group_ticks) != 0) * group_ticks;
            *grouped.entry((price_ticks, false)).or_default() += quantity;
        }

        grouped
            .into_iter()
            .map(|((price_ticks, is_bid), quantity)| GroupedDepthLevel {
                price_ticks: price_ticks / group_ticks,
                quantity,
                is_bid,
            })
            .collect()
    }
}

fn apply_raw_levels(
    side: &mut BTreeMap<i64, f64>,
    levels: &[[String; 2]],
    min_tick_size: f64,
) -> Result<(), String> {
    for [price_text, quantity_text] in levels {
        let price = price_text
            .parse::<f64>()
            .map_err(|error| format!("invalid Binance depth price: {error}"))?;
        let quantity = quantity_text
            .parse::<f64>()
            .map_err(|error| format!("invalid Binance depth quantity: {error}"))?;
        let ticks = (price / min_tick_size).round() as i64;
        if quantity == 0.0 {
            side.remove(&ticks);
        } else {
            side.insert(ticks, quantity);
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct RunKey {
    price_ticks: i64,
    is_bid: bool,
}

pub struct HeatmapCache {
    /// Latest exact book from the same depth connection; independent of heatmap tolerance.
    pub order_book: Option<OrderBookSnapshot>,
    tick_size: f64,
    latest_time: u64,
    best_bid: Option<f64>,
    best_ask: Option<f64>,
    next_run_id: u64,
    completed: VecDeque<HeatmapOrderRun>,
    active: HashMap<RunKey, HeatmapOrderRun>,
}

impl HeatmapCache {
    pub fn new(min_tick_size: f64) -> Self {
        Self {
            order_book: None,
            tick_size: min_tick_size,
            latest_time: 0,
            best_bid: None,
            best_ask: None,
            next_run_id: 1,
            completed: VecDeque::new(),
            active: HashMap::new(),
        }
    }

    pub fn configure_tick_size(&mut self, mid_price: f64, min_tick_size: f64) {
        if self.latest_time == 0 {
            self.tick_size = choose_heatmap_tick_size(mid_price, min_tick_size);
        }
    }

    pub fn tick_size(&self) -> f64 {
        self.tick_size
    }

    pub fn apply_levels(
        &mut self,
        symbol: &str,
        timestamp: u64,
        levels: Vec<GroupedDepthLevel>,
        best_bid: Option<f64>,
        best_ask: Option<f64>,
    ) -> HeatmapDepthUpdate {
        let mut previous = std::mem::take(&mut self.active);
        let mut next = HashMap::with_capacity(levels.len());
        let mut started_runs = Vec::new();
        let mut closed_runs = Vec::new();

        for level in levels {
            if !level.quantity.is_finite() || level.quantity <= 0.0 {
                continue;
            }
            let key = RunKey {
                price_ticks: level.price_ticks,
                is_bid: level.is_bid,
            };
            match previous.remove(&key) {
                Some(mut run) if quantities_are_similar(run.quantity, level.quantity) => {
                    run.end_time = timestamp;
                    next.insert(key, run);
                }
                Some(mut run) => {
                    close_run(&mut run, timestamp, &mut closed_runs);
                    self.completed.push_back(run);
                    let run = self.start_run(timestamp, level);
                    started_runs.push(run.clone());
                    next.insert(key, run);
                }
                None => {
                    let run = self.start_run(timestamp, level);
                    started_runs.push(run.clone());
                    next.insert(key, run);
                }
            }
        }

        for (_, mut run) in previous {
            close_run(&mut run, timestamp, &mut closed_runs);
            self.completed.push_back(run);
        }

        self.active = next;
        self.latest_time = timestamp;
        self.best_bid = best_bid;
        self.best_ask = best_ask;
        self.prune(timestamp.saturating_sub(HEATMAP_RETENTION_MS));

        HeatmapDepthUpdate {
            symbol: symbol.to_string(),
            tick_size: self.tick_size,
            timestamp,
            best_bid,
            best_ask,
            started_runs,
            closed_runs,
        }
    }

    /// The window collector only needs active quantities, not rendered run history.
    pub fn discard_completed(&mut self) {
        self.completed.clear();
    }

    /// Active tolerance-filtered quantities, identical to the desktop heatmap.
    pub fn active_levels(&self) -> Vec<(f64, f64, bool)> {
        let mut levels: Vec<_> = self
            .active
            .values()
            .map(|r| (r.price, r.quantity, r.is_bid))
            .collect();
        levels.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.2.cmp(&b.2)));
        levels
    }

    pub fn data(&self, symbol: &str) -> HeatmapData {
        let mut runs = Vec::with_capacity(self.completed.len() + self.active.len());
        runs.extend(self.completed.iter().cloned());
        runs.extend(self.active.values().cloned());
        HeatmapData {
            symbol: symbol.to_string(),
            tick_size: self.tick_size,
            latest_time: self.latest_time,
            best_bid: self.best_bid,
            best_ask: self.best_ask,
            runs,
        }
    }

    fn start_run(&mut self, timestamp: u64, level: GroupedDepthLevel) -> HeatmapOrderRun {
        let run = HeatmapOrderRun {
            id: self.next_run_id,
            start_time: timestamp,
            end_time: timestamp,
            price: level.price_ticks as f64 * self.tick_size,
            quantity: level.quantity,
            is_bid: level.is_bid,
            active: true,
        };
        self.next_run_id = self.next_run_id.saturating_add(1);
        run
    }

    fn prune(&mut self, oldest_time: u64) {
        while self
            .completed
            .front()
            .is_some_and(|run| run.end_time < oldest_time)
        {
            self.completed.pop_front();
        }
    }
}

fn close_run(run: &mut HeatmapOrderRun, timestamp: u64, closed: &mut Vec<HeatmapRunClose>) {
    run.end_time = timestamp;
    run.active = false;
    closed.push(HeatmapRunClose {
        id: run.id,
        end_time: timestamp,
    });
}

fn quantities_are_similar(left: f64, right: f64) -> bool {
    if left == right {
        return true;
    }
    let base = left.abs().max(f64::EPSILON);
    (left - right).abs() / base <= RUN_QUANTITY_TOLERANCE
}

fn choose_heatmap_tick_size(mid_price: f64, min_tick_size: f64) -> f64 {
    let target = (mid_price * 0.000025).max(min_tick_size);
    let multiplier = (target / min_tick_size).max(1.0);
    let magnitude = 10_f64.powf(multiplier.log10().floor());
    let normalized = multiplier / magnitude;
    let nice = if normalized <= 1.0 {
        1.0
    } else if normalized <= 2.0 {
        2.0
    } else if normalized <= 5.0 {
        5.0
    } else {
        10.0
    };
    min_tick_size * nice * magnitude
}

#[cfg(test)]
#[path = "tests/book.rs"]
mod tests;

#[cfg(test)]
#[path = "tests/book_order_book.rs"]
mod order_book_tests;
