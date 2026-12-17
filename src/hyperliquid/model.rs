use anyhow::{ensure, Result};
use market_history::Decimal;
use serde::Deserialize;
use serde_json::Value;
use std::str::FromStr;

pub fn address(value: &str) -> Result<String> {
    ensure!(
        value.len() == 42
            && value.starts_with("0x")
            && value[2..].bytes().all(|c| c.is_ascii_hexdigit()),
        "invalid Hyperliquid address"
    );
    Ok(value.to_ascii_lowercase())
}
pub fn decimal(value: &str) -> Result<Decimal> {
    Ok(Decimal::from_str(value)?)
}
pub fn positive_optional(value: &Option<String>) -> Result<Option<Decimal>> {
    value
        .as_deref()
        .map(decimal)
        .transpose()
        .map(|p| p.filter(|p| *p > Decimal::ZERO))
}

#[derive(Clone, Debug, Deserialize)]
pub struct Trade {
    pub coin: String,
    pub side: String,
    pub px: String,
    pub sz: String,
    pub time: u64,
    pub tid: u64,
    pub users: [String; 2],
}
impl Trade {
    pub fn validate(&self, now: u64) -> Result<()> {
        ensure!(
            !self.coin.is_empty() && self.coin.len() <= 80,
            "invalid trade coin"
        );
        ensure!(
            matches!(self.side.as_str(), "B" | "A"),
            "invalid trade side"
        );
        ensure!(
            self.time > 0 && self.time <= now + 5_000 && self.tid <= i64::MAX as u64,
            "invalid trade time/id"
        );
        ensure!(
            decimal(&self.px)? > Decimal::ZERO && decimal(&self.sz)? > Decimal::ZERO,
            "invalid trade price/size"
        );
        address(&self.users[0])?;
        address(&self.users[1])?;
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountState {
    pub time: u64,
    pub asset_positions: Vec<AssetPosition>,
}
#[derive(Debug, Deserialize)]
pub struct AssetPosition {
    pub position: Position,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Position {
    pub coin: String,
    pub szi: String,
    pub entry_px: Option<String>,
    pub liquidation_px: Option<String>,
    pub margin_used: String,
    pub leverage: Value,
}
impl AccountState {
    pub fn validate(&self, now: u64) -> Result<()> {
        ensure!(
            self.time > 0 && self.time <= now + 5_000 && now.saturating_sub(self.time) <= 60_000,
            "stale or future account state"
        );
        let mut coins = std::collections::HashSet::new();
        ensure!(
            self.asset_positions.len() <= 2_000,
            "oversized account state"
        );
        for item in &self.asset_positions {
            let p = &item.position;
            ensure!(
                !p.coin.is_empty() && p.coin.len() <= 80 && coins.insert(&p.coin),
                "invalid/duplicate position coin"
            );
            decimal(&p.szi)?;
            positive_optional(&p.entry_px)?;
            positive_optional(&p.liquidation_px)?;
            ensure!(
                decimal(&p.margin_used)? >= Decimal::ZERO,
                "negative margin used"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/model.rs"]
mod tests;
