use crate::{fixed, Event, Quote, Venue};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::{sync::Arc, time::{Duration, Instant}};
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async_with_config, tungstenite::{Message,protocol::WebSocketConfig}};

pub fn endpoint(v: Venue) -> &'static str {
    match v {
        Venue::Delta => "wss://public-socket.india.delta.exchange",
        Venue::Binance => "wss://fstream.binance.com/public/ws/btcusdt@bookTicker",
        Venue::Bybit => "wss://stream.bybit.com/v5/public/linear",
    }
}
#[derive(Deserialize)]
struct Delta<'a> {
    #[serde(rename = "type")] kind: &'a str,
    sy: &'a str, bp: &'a str, ap: &'a str,
    bs: &'a str, #[serde(rename = "as")] ask_size: &'a str, ts: u64,
}
#[derive(Deserialize)]
struct Binance<'a> {
    e: &'a str, s: &'a str, b: &'a str, a: &'a str,
    #[serde(rename = "B")] bid_size: &'a str,
    #[serde(rename = "A")] ask_size: &'a str,
    #[serde(rename = "E")] event_time: u64, u: u64,
}
#[derive(Deserialize)]
struct Bybit<'a> {
    topic: &'a str, #[serde(rename = "type")] kind: &'a str,
    ts: u64, #[serde(borrow)] data: BybitData<'a>,
}
#[derive(Deserialize)]
struct BybitData<'a> {
    s: &'a str, #[serde(borrow)] b: Vec<[&'a str; 2]>,
    #[serde(borrow)] a: Vec<[&'a str; 2]>, u: u64,
}
pub fn parse(v: Venue, raw: &str, received_ns: u64) -> Option<Quote> {
    let (b, a, bs, ask_size, exchange_ns, sequence) = match v {
        Venue::Delta => {
            let d: Delta<'_> = serde_json::from_str(raw).ok()?;
            if d.kind != "ob_l1" || d.sy != "BTCUSD" { return None; }
            (d.bp, d.ap, d.bs, d.ask_size, d.ts.checked_mul(1_000)?, 0)
        }
        Venue::Binance => {
            let d: Binance<'_> = serde_json::from_str(raw).ok()?;
            if d.e != "bookTicker" || d.s != "BTCUSDT" { return None; }
            (d.b, d.a, d.bid_size, d.ask_size, d.event_time.checked_mul(1_000_000)?, d.u)
        }
        Venue::Bybit => {
            let d: Bybit<'_> = serde_json::from_str(raw).ok()?;
            if d.topic != "orderbook.1.BTCUSDT" || d.kind != "snapshot" || d.data.s != "BTCUSDT"
                || d.data.b.len() != 1 || d.data.a.len() != 1 { return None; }
            let b = d.data.b[0]; let a = d.data.a[0];
            (b[0], a[0], b[1], a[1], d.ts.checked_mul(1_000_000)?, d.data.u)
        }
    };
    let q = Quote { bid: fixed(b, 6)?, ask: fixed(a, 6)?, bid_size: fixed(bs, 8)?,
        ask_size: fixed(ask_size, 8)?, exchange_ns, received_ns, sequence };
    q.valid().then_some(q)
}
pub fn ns(start: &Instant) -> u64 { start.elapsed().as_nanos().min(u64::MAX as u128) as u64 }

pub async fn run(v: Venue, start: Arc<Instant>, tx: mpsc::Sender<Event>) -> Result<(), String> {
    let mut backoff = 1;
    loop {
        let mut valid = false;
        let cfg=WebSocketConfig::default().max_message_size(Some(256*1024)).max_frame_size(Some(256*1024));
        let connected = tokio::time::timeout(Duration::from_secs(10), connect_async_with_config(endpoint(v),Some(cfg),true)).await;
        match &connected { Ok(Err(e))=>eprintln!("{v:?} public connection failed: {e}"),Err(_)=>eprintln!("{v:?} public connection timed out"),_=>{} }
        if let Ok(Ok((mut ws, _))) = connected {
            let sub = match v {
                Venue::Delta => Some(r#"{"type":"subscribe","payload":{"channels":[{"name":"ob_l1","symbols":["BTCUSD"]}]}}"#),
                Venue::Bybit => Some(r#"{"op":"subscribe","args":["orderbook.1.BTCUSDT"]}"#),
                Venue::Binance => None,
            };
            let subscribed = if let Some(s) = sub {
                matches!(tokio::time::timeout(Duration::from_secs(5), ws.send(Message::Text(s.into()))).await, Ok(Ok(())))
            } else { true };
            if subscribed {
                let mut ping = tokio::time::interval(Duration::from_secs(15));
                ping.tick().await;
                let mut last_quote = Instant::now();
                loop {
                    tokio::select! {
                        msg = ws.next() => {
                            let at_ns = ns(&start);
                            match msg {
                                Some(Ok(Message::Text(raw))) => {
                                    if let Some(q) = parse(v, raw.as_ref(), at_ns) {
                                        last_quote = Instant::now(); valid = true;
                                        tx.try_send(Event { venue: v, at_ns, quote: Some(q) })
                                            .map_err(|e| format!("{v:?} queue failure: {e}"))?;
                                    }
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    if !matches!(tokio::time::timeout(Duration::from_secs(5), ws.send(Message::Pong(p))).await, Ok(Ok(()))) { break; }
                                }
                                Some(Err(e)) => { eprintln!("{v:?} websocket read: {e}"); break; }
                                Some(Ok(Message::Close(_))) | None => break,
                                _ => {}
                            }
                        }
                        _ = ping.tick() => {
                            if last_quote.elapsed() > Duration::from_secs(15) { break; }
                            let msg = if v == Venue::Bybit { Message::Text(r#"{"op":"ping"}"#.into()) }
                                else { Message::Ping(Vec::new().into()) };
                            if !matches!(tokio::time::timeout(Duration::from_secs(5), ws.send(msg)).await, Ok(Ok(()))) { break; }
                        }
                    }
                }
            }
        }
        tx.try_send(Event { venue: v, at_ns: ns(&start), quote: None })
            .map_err(|e| format!("{v:?} invalidation failure: {e}"))?;
        if valid { backoff = 1; }
        tokio::time::sleep(Duration::from_secs(backoff)).await;
        backoff = (backoff * 2).min(30);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn documented_payload_shapes() {
        let delta = r#"{"ap":"68519.0","as":"285","bp":"68518.0","bs":"2452","lts":1775037882675402,"sy":"BTCUSD","ts":1775037882748105,"type":"ob_l1"}"#;
        let binance = r#"{"e":"bookTicker","s":"BTCUSDT","b":"68518.1","a":"68519.2","B":"0.12","A":"0.3","E":1775037882748,"u":7}"#;
        let bybit = r#"{"topic":"orderbook.1.BTCUSDT","type":"snapshot","ts":1775037882748,"data":{"s":"BTCUSDT","b":[["68518","0.2"]],"a":[["68519","0.3"]],"u":9}}"#;
        assert_eq!(parse(Venue::Delta, delta, 10).unwrap().exchange_ns, 1775037882748105000);
        assert_eq!(parse(Venue::Binance, binance, 11).unwrap().sequence, 7);
        assert_eq!(parse(Venue::Bybit, bybit, 12).unwrap().bid_size, 20_000_000);
        assert!(parse(Venue::Delta, "{}", 0).is_none());
        assert!(parse(Venue::Binance, &binance.replace("BTCUSDT", "ETHUSDT"), 0).is_none());
    }
}
