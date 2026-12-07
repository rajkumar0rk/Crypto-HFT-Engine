//! Public shared-feed native paper shadow. Does not replace the legacy ledger,
//! does not instantiate Demo execution. Missing evidence prevents entries.
use crate::{leadlag::{Asset,decode_l1},leadlag_runtime::{Runtime,PaperEvidence},
    leadlag_paper::{Lane,Mark,Funding,Terms},Venue};
use serde_json::{Value,json};
const SEC:u64=1_000_000_000;
fn idx(a:Asset)->usize{if a==Asset::Btc{0}else{1}}
fn asset(s:&str)->Option<Asset>{match s{"BTCUSD"|"MARK:BTCUSD"=>Some(Asset::Btc),"ETHUSD"|"MARK:ETHUSD"=>Some(Asset::Eth),_=>None}}
fn u(v:&Value)->Option<u64>{v.as_u64().or_else(||v.as_str()?.parse().ok())}
fn dec(v:&Value,d:u32)->Option<i64>{
    let s=v.as_str().map(str::to_owned).unwrap_or_else(||v.to_string());
    crate::fixed(&s,d)
}
fn signed(v:&Value,d:u32)->Option<i64>{
    let s=v.as_str().map(str::to_owned).unwrap_or_else(||v.to_string());
    if let Some(s)=s.strip_prefix('-'){crate::fixed(s,d)?.checked_neg()}else{crate::fixed(&s,d)}
}
#[derive(Clone,Copy,Default)]struct Evidence{mark:Option<Mark>,rate:Option<Funding>,previous_mark:Option<Mark>,previous_rate:Option<Funding>,terms:Option<Terms>}
pub struct Shadow{runtime:Runtime,e:[Evidence;2],updates:[u64;2],closed:[u64;2]}
impl Default for Shadow{fn default()->Self{Self{runtime:Runtime::new(1,2).unwrap(),e:[Evidence::default();2],updates:[0;2],closed:[0;2]}}}
impl Shadow{
    // Product terms supplied from verified public metadata only. No defaults.
    pub fn set_terms(&mut self,a:Asset,t:Option<Terms>){self.e[idx(a)].terms=t;}
    pub fn load_terms(&mut self,v:&Value,now:u64){
        for a in [Asset::Btc,Asset::Eth]{
            let key=if a==Asset::Btc{"BTCUSD"}else{"ETHUSD"};
            let t=(||{
                let x=v.get(key)?;let at=u(x.get("observed_ns")?)?;
                if at>now||now-at>600*SEC||x.get("symbol")?.as_str()!=Some(key)||
                   x.get("trading_status")?.as_str()!=Some("operational")||
                   x.get("contract_type")?.as_str()!=Some("perpetual_futures")||x.get("is_quanto")?.as_bool()!=Some(false)||
                   dec(x.get("contract_value")?,6)?!=if a==Asset::Btc{1000}else{10000}{return None}
                let fee=dec(x.get("taker_commission_rate")?,6)? as i128;
                Some(Terms{at,taker_gst_ppm:u32::try_from((fee*118+99)/100).ok()?,maintenance_ppm:u32::try_from(dec(x.get("maintenance_margin")?,4)?).ok()?,
                    initial_ppm:u32::try_from(dec(x.get("initial_margin")?,4)?).ok()?,max_notional_micro:dec(x.get("max_leverage_notional")?,6)?})
            })();
            self.set_terms(a,t);
        }
    }
    fn advance(&mut self,a:Asset,now:u64){
        let i=idx(a);let e=self.e[i];let p=&mut self.runtime.paper[i];
        if let Some(pos)=p.position{
            if pos.due<=now{
                let f=e.rate.filter(|f|f.due==pos.due).or(e.previous_rate.filter(|f|f.due==pos.due));
                let m=e.mark.filter(|m|m.at<pos.due).or(e.previous_mark.filter(|m|m.at<pos.due));
                p.settle(a,now,f,m);
            }
        }
    }
    fn evidence(&self,a:Asset)->PaperEvidence{let e=self.e[idx(a)];PaperEvidence{terms:e.terms,funding:e.rate,mark:e.mark}}
    pub(crate) fn on_quote(&mut self,a:Asset,v:Venue,q:crate::Quote,now:u64){
        self.advance(a,now);let ev=self.evidence(a);let i=idx(a);self.updates[i]+=1;
        if self.runtime.market(a,v,Some(q),now,ev).is_some(){self.closed[i]+=1;}
    }
    pub fn observe(&mut self,source:u8,received:u64,bytes:&[u8],now:u64){
        if source>1{return}
        let venue=if source==0{Venue::Delta}else{Venue::Binance};
        if bytes.is_empty(){
            for a in [Asset::Btc,Asset::Eth]{
                if source==0{let e=&mut self.e[idx(a)];e.mark=None;e.rate=None;e.previous_mark=None;e.previous_rate=None;}
                self.advance(a,now);let e=self.evidence(a);let _=self.runtime.market(a,venue,None,now,e);
            }return
        }
        if source==0&&(bytes.windows(12).any(|w|w==b"\"mark_price\"")||bytes.windows(14).any(|w|w==b"\"funding_rate\"")){
            let Ok(v)=serde_json::from_slice::<Value>(bytes)else{return};
            let Some(a)=v.get("sy").and_then(Value::as_str).and_then(asset)else{return};
            let Some(at)=v.get("ts").and_then(u).and_then(|t|t.checked_mul(1000))else{return};
            if at>received||received>now||now-at>5*SEC{return}
            self.advance(a,now);
            let e=&mut self.e[idx(a)];
            match v.get("type").and_then(Value::as_str){
                Some("mark_price")=>if let Some(p)=v.get("p").and_then(|x|dec(x,8)).map(|p|p/100).filter(|p|*p>0){
                    if e.mark.is_none_or(|m|at>=m.at){e.previous_mark=e.mark;e.mark=Some(Mark{at,price:p});}
                },
                Some("funding_rate")=>{
                    let Some(due)=v.get("nfr").and_then(u).and_then(|t|t.checked_mul(1000))else{return};
                    let Some(interval)=v.get("fi").and_then(u).and_then(|t|t.checked_mul(SEC))else{return};
                    let Some(rate)=v.get("fr").and_then(|x|signed(x,8)).and_then(|r|i32::try_from(r/10_000).ok())else{return};
                    if due<=at||!(3600*SEC..=86400*SEC).contains(&interval)||due-at>interval+10*SEC||rate.unsigned_abs()>100000{return}
                    if e.rate.is_none_or(|r|at>=r.at){if e.rate.is_some_and(|r|r.due!=due){e.previous_rate=e.rate;}e.rate=Some(Funding{at,due,interval,rate_ppm:rate});}
                }
                _=>{}
            }
            return
        }
        let marker=if source==0{b"\"ob_l1\"".as_slice()}else{b"\"bookTicker\"".as_slice()};
        if !bytes.windows(marker.len()).any(|w|w==marker){return}
        if let Some((a,v,q))=decode_l1(source,bytes,received){
            self.on_quote(a,v,q,now);
        }else{for a in [Asset::Btc,Asset::Eth]{let e=self.evidence(a);let _=self.runtime.market(a,venue,None,now,e);}}
    }
    pub fn report(&self,now:u64)->Value{
        let rows=[Asset::Btc,Asset::Eth].into_iter().map(|a|{
            let i=idx(a);let p=&self.runtime.paper[i];let e=self.e[i];
            json!({"asset":if i==0{"BTC"}else{"ETH"},"updates":self.updates[i],"entries":p.entries,"closed":p.closed,
                "cash_micro":p.cash_micro,"position":p.position,"mark_fresh":e.mark.is_some_and(|m|m.at<=now&&now-m.at<=5*SEC),
                "funding_fresh":e.rate.is_some_and(|f|f.at<=now&&now-f.at<=300*SEC&&f.due>now),
                "terms_fresh":e.terms.is_some_and(|t|t.at<=now&&now-t.at<=600*SEC)})
        }).collect::<Vec<_>>();
        json!({"mode":"native_paper_shadow","authoritative":false,"orders_enabled":false,"assets":rows})
    }
}
/// Validate a flat staged import. Existing paper balances are independent;
/// historical event payloads remain in the immutable SQLite/JSONL archive.
pub fn flat_seed(manifest:&Value)->Option<[Lane;2]>{
    if manifest.get("version")?.as_u64()!=Some(1)||manifest.get("flat_cutover_eligible")?.as_bool()!=Some(true)||
       manifest.get("authoritative")?.as_bool()!=Some(false){return None}
    let rows=manifest.get("lanes")?.as_array()?;if rows.len()!=2{return None}
    let mut out=[Lane::default();2];
    for (i,r) in rows.iter().enumerate(){
        if r.get("asset")?.as_str()!=Some(if i==0{"BTC"}else{"ETH"})||r.get("flat")?.as_bool()!=Some(true)||
            !r.get("legacy_state")?.get("position")?.is_null(){return None}
        let entries=r.get("entries")?.as_u64()?;let closed=r.get("closed")?.as_u64()?;let wins=r.get("wins")?.as_u64()?;
        let unknown=r.get("unknown_trades")?.as_u64()?;let missing=r.get("missing_funding")?.as_u64()?;
        if entries!=closed||wins>closed||unknown>closed{return None}
        let cash=if r.get("cash_micro")?.is_null(){None}else{Some(r.get("cash_micro")?.as_i64()? as i128)};
        out[i]=Lane{cash_micro:cash,position:None,entries,closed,wins,known_net_micro:r.get("known_net_micro")?.as_i64()? as i128,
            unknown_trades:unknown,missing_funding:missing,halted:cash.is_none_or(|x|x<=0),last_ns:0};
    }
    Some(out)
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn shared_public_marks_and_rates(){
        let mut s=Shadow::default();let t=1_775_000_000_000_000_000;
        s.observe(0,t,br#"{"type":"mark_price","sy":"MARK:ETHUSD","p":"2000","ts":1775000000000000}"#,t);
        s.observe(0,t,br#"{"type":"funding_rate","sy":"ETHUSD","fr":"0.01","fi":3600,"nfr":1775001000000000,"ts":1775000000000000}"#,t);
        let r=s.report(t);assert_eq!(r["assets"][1]["mark_fresh"],true);assert_eq!(r["assets"][1]["funding_fresh"],true);
        assert_eq!(r["assets"][0]["mark_fresh"],false);assert_eq!(r["assets"][1]["entries"],0);
        s.observe(0,t+1,b"",t+1);assert_eq!(s.report(t+1)["assets"][1]["mark_fresh"],false);
    }
    #[test]fn flat_import_preserves_counters_and_cash(){
        let row=|a|json!({"asset":a,"flat":true,"legacy_state":{"position":null},"cash_micro":100250000,"entries":1,"closed":1,"wins":1,"known_net_micro":250000,"unknown_trades":0,"missing_funding":0});
        let mut m=json!({"version":1,"authoritative":false,"flat_cutover_eligible":true,"lanes":[row("BTC"),row("ETH")]});
        let p=flat_seed(&m).unwrap();assert_eq!(p[0].cash_micro,Some(100250000));assert_eq!(p[1].closed,1);
        m["lanes"][0]["flat"]=json!(false);assert!(flat_seed(&m).is_none());
    }
}
