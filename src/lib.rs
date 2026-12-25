#![recursion_limit = "256"]
#![forbid(unsafe_code)]
pub mod feed;
pub mod journal;
pub mod paper;
pub mod depth;
pub mod raw;
pub mod features;
pub mod strategy;
pub mod status;
pub mod maker;
pub mod rawpaper;
pub mod marketmaker;
pub mod portfolio;
pub mod continuous;
pub mod crossimpact;
pub mod toxicity;
pub mod leadlag;
pub mod leadlag_trace;
pub mod leadlag_execution;
#[cfg(test)]
mod ram_execution_model;
pub mod leadlag_paper;
pub mod demo_order;
pub mod demo_market;
pub mod demo_handoff;
pub mod signal_ipc;
pub mod leadlag_runtime;
pub mod leadlag_store;
pub mod leadlag_native_paper;
#[cfg(feature="testnet-execution")]
pub mod demo_writer;
#[cfg(feature="testnet-execution")]
pub mod demo_reconcile;
#[cfg(feature="testnet-execution")]
pub mod demo_accounting;
#[cfg(feature="testnet-execution")]
pub mod demo_recovery;
#[cfg(feature="testnet-execution")]
pub mod demo_owner;
#[cfg(feature="testnet-execution")]
pub mod fast_demo_owner;
#[cfg(feature="testnet-execution")]
mod demo_execution_match;
#[cfg(feature="testnet-execution")]
mod demo_latency;
#[cfg(feature="testnet-execution")]
pub mod demo_latency_shadow;
#[cfg(feature="testnet-execution")]
pub mod demo_private;
#[cfg(feature="testnet-execution")]
pub mod demo_diagnostics;
#[cfg(feature="testnet-execution")]
pub mod execution;
#[cfg(feature="testnet-execution")]
pub mod live_btc;
#[cfg(feature="live-orders")]
pub mod live_btc_private;
#[cfg(feature="live-orders")]
pub mod live_btc_signal_audit;
#[cfg(feature="live-orders")]
pub mod live_btc_owner;

pub const PRICE_SCALE: i64 = 1_000_000;
pub const SIZE_SCALE: i64 = 100_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
#[derive(serde::Serialize,serde::Deserialize)]
pub enum Venue { Delta = 0, Binance = 1, Bybit = 2 }
impl Venue {
    pub const ALL: [Self; 3] = [Self::Delta, Self::Binance, Self::Bybit];
    pub fn from_id(id: u8) -> Option<Self> { Self::ALL.get(id as usize).copied() }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[derive(serde::Serialize,serde::Deserialize)]
pub struct Quote {
    pub bid: i64, pub ask: i64, pub bid_size: i64, pub ask_size: i64,
    pub exchange_ns: u64, pub received_ns: u64, pub sequence: u64,
}
impl Quote {
    pub fn valid(self) -> bool {
        self.bid > 0 && self.ask > self.bid && self.bid_size > 0 && self.ask_size > 0
    }
    pub fn mid(self) -> i64 { self.bid + (self.ask - self.bid) / 2 }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Event { pub venue: Venue, pub at_ns: u64, pub quote: Option<Quote> }

// Exact decimal conversion; reject precision loss and overflow.
pub fn fixed(s: &str, digits: u32) -> Option<i64> {
    let scale = 10i64.checked_pow(digits)?;
    let (whole, fraction) = s.split_once('.').unwrap_or((s, ""));
    if whole.is_empty() || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit()) { return None; }
    let mut n = whole.parse::<i64>().ok()?.checked_mul(scale)?;
    for (i, b) in fraction.bytes().enumerate() {
        if i >= digits as usize {
            if b != b'0' { return None; }
        } else {
            n = n.checked_add((b - b'0') as i64 * 10i64.pow(digits - i as u32 - 1))?;
        }
    }
    Some(n)
}
#[derive(Clone, Copy, Debug)]
#[derive(serde::Serialize,serde::Deserialize)]
pub struct Config {
    pub max_age_ns: u64,
    pub max_skew_ns: u64,
    pub round_trip_fee_ppm: u32,
    pub extra_cost_ppm: u32,
    // USD per USDT scaled by PRICE_SCALE; zero disables cross-currency signals.
    pub usdt_usd: i64,
    // Expected reference minus Delta basis, in micro-USD.
    pub basis: i64,
}
impl Default for Config {
    fn default() -> Self { Self { max_age_ns: 300_000_000, max_skew_ns: 150_000_000,
        round_trip_fee_ppm: 1180, extra_cost_ppm: 100, usdt_usd: 0, basis: 0 } }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[derive(serde::Serialize,serde::Deserialize)]
pub enum Side { Long, Short }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Candidate { pub reference: Venue, pub side: Side, pub edge_ppm: i64 }

#[derive(Default)]
#[derive(serde::Serialize,serde::Deserialize)]
pub struct Engine { quotes: [Option<Quote>; 3], last_ns: u64 }
impl Engine {
    pub fn quote(&self,v:Venue)->Option<Quote>{self.quotes[v as usize]}
    pub fn apply(&mut self, e: Event, cfg: Config) -> [Option<Candidate>; 2] {
        if e.at_ns < self.last_ns { self.quotes = [None; 3]; return [None; 2]; }
        self.last_ns = e.at_ns;
        let slot = &mut self.quotes[e.venue as usize];
        match e.quote {
            Some(q) if q.valid() && q.received_ns == e.at_ns => {
                if slot.is_some_and(|old| (q.sequence != 0 && old.sequence != 0 && q.sequence < old.sequence)
                    || q.exchange_ns < old.exchange_ns) {
                    *slot = None;
                    return [None; 2];
                }
                *slot = Some(q);
            }
            _ => { *slot = None; return [None; 2]; }
        }
        let mut result = [None; 2];
        if cfg.usdt_usd <= 0 { return result; }
        let Some(delta) = self.quotes[0] else { return result; };
        for (i, v) in [Venue::Binance, Venue::Bybit].into_iter().enumerate() {
            if e.venue != Venue::Delta && e.venue != v { continue; }
            let Some(q) = self.quotes[v as usize] else { continue; };
            if e.at_ns.saturating_sub(delta.received_ns) > cfg.max_age_ns
                || e.at_ns.saturating_sub(q.received_ns) > cfg.max_age_ns
                || q.received_ns.abs_diff(delta.received_ns) > cfg.max_skew_ns { continue; }
            // Conservative reference bid for a long, ask for a short. This is
            // a directional convergence hypothesis, NOT a locked-in profit.
            let converted = |p: i64| p as i128 * cfg.usdt_usd as i128 / PRICE_SCALE as i128 - cfg.basis as i128;
            let cost = cfg.round_trip_fee_ppm as i128 + cfg.extra_cost_ppm as i128;
            let long = (converted(q.bid) - delta.ask as i128) * 1_000_000 / delta.ask as i128 - cost;
            let short = (delta.bid as i128 - converted(q.ask)) * 1_000_000 / delta.bid as i128 - cost;
            let (side, edge) = if long >= short { (Side::Long, long) } else { (Side::Short, short) };
            if edge > 0 { if let Ok(edge_ppm) = i64::try_from(edge) {
                result[i] = Some(Candidate { reference: v, side, edge_ppm });
            }}
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn e(v: Venue, at: u64, bid: i64, ask: i64) -> Event {
        Event { venue: v, at_ns: at, quote: Some(Quote { bid, ask, bid_size: 1,
            ask_size: 1, exchange_ns: at, received_ns: at, sequence: at }) }
    }
    #[test] fn exact_decimal() {
        assert_eq!(fixed("68518.125", 6), Some(68_518_125_000));
        assert_eq!(fixed("1.0000000", 6), Some(1_000_000));
        assert_eq!(fixed("1.0000001", 6), None);
        assert_eq!(fixed("-1", 6), None);
        assert_eq!(fixed("99999999999999999", 6), None);
    }
    #[test] fn fee_freshness_disconnect_and_fx() {
        let mut m = Engine::default();
        let cfg = Config { usdt_usd: PRICE_SCALE, max_age_ns: 100, max_skew_ns: 50, ..Config::default() };
        assert_eq!(m.apply(e(Venue::Delta, 1, 100_000, 100_010), cfg), [None; 2]);
        assert_eq!(m.apply(e(Venue::Binance, 2, 100_020, 100_030), cfg), [None; 2]);
        assert_eq!(m.apply(e(Venue::Binance, 3, 101_000, 101_010), cfg)[0].unwrap().side, Side::Long);
        assert_eq!(m.apply(e(Venue::Binance, 4, 99_000, 99_010), cfg)[0].unwrap().side, Side::Short);
        assert_eq!(m.apply(e(Venue::Binance, 200, 101_000, 101_010), cfg), [None; 2]);
        m.apply(Event { venue: Venue::Binance, at_ns: 201, quote: None }, cfg);
        assert_eq!(m.apply(e(Venue::Delta, 202, 100_000, 100_010), cfg), [None; 2]);
        assert_eq!(m.apply(e(Venue::Binance, 203, 101_000, 101_010), Config::default()), [None; 2]);
    }
}
