//! Read-only bridge from the existing production collector status to Demo
//! executable quote evidence. No private API, order preparation, or writes.
use crate::{Quote,leadlag::{Asset,Signal,MAX_AGE_NS},demo_market::Feed};
use serde_json::{Value,json};
use std::{fs::File,io::Read,path::Path};
pub fn read_collector(path:&Path)->Option<Value>{
    let mut bytes=Vec::new();File::open(path).ok()?.take(4*1024*1024+1).read_to_end(&mut bytes).ok()?;
    if bytes.len()>4*1024*1024{return None}
    serde_json::from_slice(&bytes).ok()
}
pub fn signal(v:&Value,a:Asset,now:u64)->Option<Signal>{
    if v["state"]!="running"||v["native_leadlag"]["orders_enabled"]!=false||
        v["native_leadlag"]["paper_shadow"]["authoritative"]!=true||v["native_leadlag"]["paper_shadow"]["journal_failed"]!=false{return None}
    let updated=v["updated_ms"].as_u64()?.checked_mul(1_000_000)?;
    if updated>now||now-updated>MAX_AGE_NS{return None}
    let name=if a==Asset::Btc{"BTC"}else{"ETH"};
    let mut rows=v["native_leadlag"]["assets"].as_array()?.iter().filter(|x|x["asset"]==name);
    let row=rows.next()?;if rows.next().is_some()||row["fresh"]!=true{return None}
    let pair=&row["shared_quote_pair"];
    let b:Quote=serde_json::from_value(pair["binance"].clone()).ok()?;
    let d:Quote=serde_json::from_value(pair["delta"].clone()).ok()?;
    Signal::new(a,b,d,now)
}
pub fn report(v:Option<&Value>,f:&Feed,now:u64,connected:bool)->Value{
    let assets=[Asset::Btc,Asset::Eth].into_iter().map(|a|{
        let s=v.and_then(|v|signal(v,a,now));
        let q=if connected{f.quote(a,now)}else{None};
        json!({"asset":if a==Asset::Btc{"BTC"}else{"ETH"},"production_signal_fresh":s.is_some(),
            "demo_market_fresh":q.is_some(),"both_fresh":s.is_some()&&q.is_some(),
            "flat_candidate":s.map(|s|format!("{:?}",s.evaluate().flat)),
            "long_candidate":s.map(|s|format!("{:?}",s.evaluate().long)),
            "short_candidate":s.map(|s|format!("{:?}",s.evaluate().short))})
    }).collect::<Vec<_>>();
    json!({"mode":"read_only_shared_quote_verification","assets":assets,"orders_enabled":false,
        "execution_active":false,"authenticated":false,"orders_submitted":0})
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn stale_or_missing_handoff_fails_closed(){
        let t=10_000_000_000u64;
        let q=Quote{bid:50000000000,ask:50001000000,bid_size:500000000,ask_size:500000000,exchange_ns:t,received_ns:t,sequence:1};
        let mut v=json!({"state":"running","updated_ms":t/1_000_000,"native_leadlag":{"orders_enabled":false,
            "paper_shadow":{"authoritative":true,"journal_failed":false},"assets":[{"asset":"BTC","fresh":true,"shared_quote_pair":{"binance":q,"delta":q}}]}});
        assert!(signal(&v,Asset::Btc,t).is_some());assert!(signal(&v,Asset::Eth,t).is_none());
        assert!(signal(&v,Asset::Btc,t+MAX_AGE_NS+1).is_none());
        v["native_leadlag"]["paper_shadow"]["journal_failed"]=json!(true);assert!(signal(&v,Asset::Btc,t).is_none());
    }
}
