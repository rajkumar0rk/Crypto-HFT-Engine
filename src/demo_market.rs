//! Read-only Demo market data. The endpoint is hardcoded and is independent
//! of the production collector. This module cannot submit exchange orders.
use crate::{Quote,leadlag::{Asset,decode_l1},demo_order::DemoQuote};
const MAX_AGE_NS:u64=2_000_000_000;
use serde_json::{json,Value};
pub const DEMO_PUBLIC:&str="wss://socket-ind-pub.testnet.deltaex.org";
pub const SUBSCRIBE:&str=r#"{"type":"subscribe","payload":{"channels":[{"name":"ob_l1","symbols":["BTCUSD","ETHUSD"]},{"name":"mark_price","symbols":["MARK:BTCUSD","MARK:ETHUSD"]},{"name":"ticker","symbols":["BTCUSD","ETHUSD"]}]}}"#;
#[derive(Default)]
pub struct Feed{quote:[Option<Quote>;2],mark:[Option<(i64,u64)>;2],updates:[u64;2],marks:[u64;2],rejected:u64}
// Mark prices may contain more than eight decimal places. Convert explicitly
// to the engine's micro-dollar representation without rejecting valid precision.
fn mark_micro(s:&str)->Option<i64>{
    let (whole,fraction)=s.split_once('.').unwrap_or((s,""));
    if whole.is_empty()||!whole.bytes().all(|b|b.is_ascii_digit())||!fraction.bytes().all(|b|b.is_ascii_digit()){return None}
    let truncated=&fraction[..fraction.len().min(6)];
    crate::fixed(&format!("{whole}.{truncated}"),6)
}
fn idx(a:Asset)->usize{if a==Asset::Btc{0}else{1}}
impl Feed{
    pub fn gap(&mut self){self.quote=[None;2];self.mark=[None;2];}
    pub fn ingest(&mut self,raw:&[u8],now:u64){
        if raw.len()>65536{self.gap();self.rejected+=1;return}
        let Ok(v)=serde_json::from_slice::<Value>(raw)else{self.gap();self.rejected+=1;return};
        match v.get("type").and_then(Value::as_str){
            Some("ob_l1")=>{
                let Some((a,_,q))=decode_l1(0,raw,now)else{if let Some(i)=v["sy"].as_str().and_then(|s|match s{"BTCUSD"=>Some(0),"ETHUSD"=>Some(1),_=>None}){self.quote[i]=None;}self.rejected+=1;return};
                let i=idx(a);
                if q.bid<=0||q.ask<q.bid||q.bid_size<=0||q.ask_size<=0||q.exchange_ns>now||now-q.exchange_ns>MAX_AGE_NS||
                    self.quote[i].is_some_and(|old|q.exchange_ns<old.exchange_ns){
                    self.rejected+=1;return
                }
                self.quote[i]=Some(q);self.updates[i]+=1;
            }
            Some("ticker")=>{
                // Independent exchange timestamp, never replace an earlier
                // timestamp with local receipt time. Backup snapshots refresh before
                // the primary sample expires, avoiding artificial freshness gaps.
                let Some(at)=v["ts"].as_u64().or_else(||v["ts"].as_str()?.parse().ok()).and_then(|t|t.checked_mul(1000))else{return};
                if at>now||now-at>MAX_AGE_NS{return}
                let Some(rows)=v["d"].as_array()else{return};
                for row in rows{
                    let i=match row["s"].as_str(){Some("BTCUSD")=>0,Some("ETHUSD")=>1,_=>continue};
                    if let Some(p)=row["m"].as_str().and_then(mark_micro).filter(|p|*p>0){
                        if self.mark[i].is_none_or(|(_,old)|at>old&&now.saturating_sub(old)>=MAX_AGE_NS/2){self.mark[i]=Some((p,at));self.marks[i]+=1;}
                    }
                    let fields=(row["q"][0].as_str(),row["q"][1].as_str(),row["q"][2].as_str(),row["q"][3].as_str());
                    if let (Some(ap),Some(asz),Some(bp),Some(bs))=fields{
                        if let (Some(ask),Some(ask_size),Some(bid),Some(bid_size))=(crate::fixed(ap,6),crate::fixed(asz,8),crate::fixed(bp,6),crate::fixed(bs,8)){
                            if bid>0&&ask>=bid&&ask_size>0&&bid_size>0&&self.quote[i].is_none_or(|q|at>q.exchange_ns&&now.saturating_sub(q.exchange_ns)>=MAX_AGE_NS/2){
                                self.quote[i]=Some(Quote{bid,ask,bid_size,ask_size,exchange_ns:at,received_ns:now,sequence:at});self.updates[i]+=1;
                            }
                        }
                    }
                }
            }
            Some("mark_price")=>{
                let i=match v.get("sy").and_then(Value::as_str){Some("MARK:BTCUSD")=>0,Some("MARK:ETHUSD")=>1,_=>return};
                let at=v.get("ts").and_then(|x|x.as_u64().or_else(||x.as_str()?.parse().ok())).and_then(|x|x.checked_mul(1000));
                let price=v.get("p").and_then(|x|x.as_str()).and_then(mark_micro);
                match (price,at){
                    (Some(p),Some(t)) if p>0&&t<=now&&now-t<=MAX_AGE_NS&&!self.mark[i].is_some_and(|(_,old)|t<old)=>{
                        self.mark[i]=Some((p,t));self.marks[i]+=1;
                    }
                    _=>{self.rejected+=1;}
                }
            }
            _=>{}
        }
    }
    // Carry fresh BBO even when mark is unavailable; zero mark is explicitly
    // invalid for order preparation. The paper fill audit needs BBO only.
    pub fn handoff(&self,a:Asset,now:u64)->Option<DemoQuote>{
        let q=self.quote[idx(a)]?;
        if q.exchange_ns>q.received_ns||q.received_ns>now||now-q.exchange_ns>MAX_AGE_NS||q.bid<=0||q.ask<q.bid||q.bid_size<=0||q.ask_size<=0{return None}
        let (mark,at)=self.mark[idx(a)].filter(|(p,t)|*p>0&&*t<=now&&now-*t<=MAX_AGE_NS).unwrap_or((0,0));
        Some(DemoQuote{quote:q,mark_micro:mark,mark_at:at})
    }
    pub fn quote(&self,a:Asset,now:u64)->Option<DemoQuote>{
        let i=idx(a);let q=self.quote[i]?;let (mark,at)=self.mark[i]?;
        if q.exchange_ns>now||q.received_ns>now||now-q.exchange_ns>MAX_AGE_NS||at>now||now-at>MAX_AGE_NS{return None}
        Some(DemoQuote{quote:q,mark_micro:mark,mark_at:at})
    }
    pub fn report(&self,now:u64,connected:bool)->Value{
        let rows=[Asset::Btc,Asset::Eth].into_iter().map(|a|{
            let i=idx(a);let q=self.quote(a,now);
            json!({"asset":if i==0{"BTC"}else{"ETH"},"quote_updates":self.updates[i],"mark_updates":self.marks[i],
                "quote_age_ms":self.quote[i].map(|v|now.saturating_sub(v.exchange_ns)/1_000_000),"mark_age_ms":self.mark[i].map(|(_,t)|now.saturating_sub(t)/1_000_000),"fresh":connected&&q.is_some(),"quote":q.map(|d|d.quote),"mark_micro":q.map(|d|d.mark_micro),"mark_at_ns":q.map(|d|d.mark_at)})
        }).collect::<Vec<_>>();
        json!({"mode":"demo_public_read_only","endpoint":DEMO_PUBLIC,"updated_ns":now,"connected":connected,
            "assets":rows,"rejected":self.rejected,"orders_enabled":false,"orders_submitted":0,"authenticated":false})
    }
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn valid_high_precision_mark_and_ticker_backup(){
        let t=1775000000000000000;
        let mut f=Feed::default();
        f.ingest(br#"{"type":"ticker","ts":1775000000000000,"d":[{"s":"BTCUSD","m":"50000.123456789123","q":["50001","5","50000","5"]}]}"#,t);
        assert_eq!(f.quote(Asset::Btc,t).unwrap().mark_micro,50000123456);
        assert!(f.quote(Asset::Btc,t+MAX_AGE_NS+1).is_none());
        assert_eq!(mark_micro("1.123456789123"),Some(1123456));
        assert!(mark_micro("1.123456x").is_none());
    }
    #[test]fn ticker_backup_refreshes_before_primary_expires(){
        let t=1775000000000000000;
        let mut f=Feed::default();
        f.ingest(br#"{"type":"ticker","ts":1775000000000000,"d":[{"s":"BTCUSD","m":"50000","q":["50001","5","50000","5"]}]}"#,t);
        let now=t+1_500_000_000;
        f.ingest(br#"{"type":"ticker","ts":1775000001500000,"d":[{"s":"BTCUSD","m":"50002","q":["50003","5","50002","5"]}]}"#,now);
        let q=f.quote(Asset::Btc,t+MAX_AGE_NS+1).unwrap();
        assert_eq!(q.quote.exchange_ns,now);
        assert_eq!(q.mark_at,now);
        // Delayed ticker must not overwrite newer evidence.
        f.ingest(br#"{"type":"ticker","ts":1775000000000000,"d":[{"s":"BTCUSD","m":"40000","q":["40001","5","40000","5"]}]}"#,now);
        assert_eq!(f.quote(Asset::Btc,now).unwrap().mark_micro,50_002_000_000);
    }
    #[test]fn fresh_both_inputs_and_gap(){
        let t=1775000000000000000;
        let mut f=Feed::default();
        f.ingest(br#"{"type":"ob_l1","sy":"BTCUSD","bp":"50000","ap":"50001","bs":"5","as":"5","ts":1775000000000000}"#,t);
        assert!(f.quote(Asset::Btc,t).is_none());
        assert_eq!(f.handoff(Asset::Btc,t).unwrap().mark_micro,0);
        assert!(f.handoff(Asset::Btc,t+MAX_AGE_NS+1).is_none());
        f.ingest(br#"{"type":"mark_price","sy":"MARK:BTCUSD","p":"50000.12345678","ts":1775000000000000}"#,t);
        assert_eq!(f.quote(Asset::Btc,t).unwrap().mark_micro,50000123456);
        assert!(f.quote(Asset::Eth,t).is_none());assert!(f.quote(Asset::Btc,t+MAX_AGE_NS+1).is_none());
        f.gap();assert!(f.quote(Asset::Btc,t).is_none());assert!(f.handoff(Asset::Btc,t).is_none());
    }
}
