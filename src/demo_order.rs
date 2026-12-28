//! Demo order payload and stop evidence, shared with mock tests.
//! Order placement must be performed by a dedicated verified testnet owner.
use crate::{Quote,leadlag::{Asset,Signal,MAX_AGE_NS},leadlag_execution::{Intent,Direction,LOTS,OrderEvidence,Terminal}};
use serde_json::{Value,json};
const SCALE:i128=1_000_000;
pub const SHARED_CAPITAL_MICRO:i64=100_000_000;
pub const DEMO_LEVERAGE:u32=50;
// Single-owner admission budget. Reserve before issuing either asset's intent.
// An unresolved intent retains its reservation until confirmed terminal and
// reconciled. Never infer a release from a timeout or a failed HTTP response.
#[derive(Default,Debug,Clone,serde::Serialize,serde::Deserialize)]
pub struct SharedWallet{reserved:[i64;2]}
impl SharedWallet{
    pub fn reserve(&mut self,asset:Asset,amount:i64,available:i64)->bool{
        let i=if asset==Asset::Btc{0}else{1};
        if amount<=0||self.reserved[i]!=0{return false}
        let Some(total)=self.reserved[0].checked_add(self.reserved[1]).and_then(|n|n.checked_add(amount))else{return false};
        if total>SHARED_CAPITAL_MICRO||total>available{return false}
        self.reserved[i]=amount;true
    }
    pub fn release_reconciled_flat(&mut self,asset:Asset,owned:i32,pending:bool)->bool{
        if owned!=0||pending{return false}
        self.reserved[if asset==Asset::Btc{0}else{1}]=0;true
    }
    pub(crate) fn reserved_for(&self,a:Asset)->i64{self.reserved[if a==Asset::Btc{0}else{1}]}
    pub fn reserved(&self)->i64{self.reserved[0]+self.reserved[1]}
}
fn id_ok(s:&str)->bool{!s.is_empty()&&s.len()<=32&&s.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'||b==b'_')}
fn down(p:i128,t:i128)->i128{p/t*t}
fn up(p:i128,t:i128)->i128{(p+t-1)/t*t}
fn decimal(p:i128)->String{format!("{}.{:06}",p/SCALE,p%SCALE)}
fn num(v:&Value)->Option<i64>{v.as_i64().or_else(||v.as_str()?.parse().ok())}
fn price(v:&Value)->Option<i64>{crate::fixed(v.as_str()?,6)}
#[derive(Clone,Copy,Debug)]
pub struct Product{pub asset:Asset,pub id:u64,pub tick_micro:i64,pub maintenance_ppm:u32,pub fee_gst_ppm:u32}
#[derive(Clone,Copy,Debug,serde::Serialize,serde::Deserialize)]
pub struct DemoQuote{pub quote:Quote,pub mark_micro:i64,pub mark_at:u64}
#[derive(Clone,Debug)]
pub struct Prepared{
    pub intent:Intent,pub body:Value,pub limit_micro:i64,pub stop_micro:Option<i64>,
    pub valid_until_ns:u64,pub reserve_micro:i64,
    // Reference quote and cap are retained for the final Live pre-sign guard.
    // Shared Demo preparation sets cap to zero and does not change its payload.
    pub reference_bid_micro:i64,pub reference_ask_micro:i64,pub price_cap_ppm:u32,
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum SignalPriceSource{DemoBbo,ProductionSignalBbo}
impl SignalPriceSource{
    pub fn label(self)->&'static str{match self{Self::DemoBbo=>"demo_bbo",Self::ProductionSignalBbo=>"production_signal_bbo"}}
}
impl Product{
    pub fn prepare(self,i:&Intent,d:DemoQuote,now:u64,available_micro:i64)->Option<Prepared>{
        self.prepare_reference(i,d.quote,d.mark_micro,d.mark_at,now,available_micro,true,true,true,LOTS,SHARED_CAPITAL_MICRO,DEMO_LEVERAGE)
    }
    /// Build a bounded IOC directly from the accepted production signal.
    /// A fresh Demo BBO/mark is optional, not a separate permission. In its
    /// absence use the production Delta BBO and its midpoint as a *provisional
    /// reference*, never as an observed Demo mark or fill. The exchange may
    /// reject this limit/stop, and actual protection is verified after fill.
    /// Book depth is not an admission gate: IOC determines executable size.
    pub fn prepare_signal(self,i:&Intent,s:Signal,d:Option<DemoQuote>,now:u64,available_micro:i64)->Option<(Prepared,SignalPriceSource)>{
        if s.asset!=self.asset||Signal::new(s.asset,s.binance,s.delta,now).is_none(){return None}
        let (q,reference,at,source)=match d{
            Some(d) if d.quote.bid>0&&d.quote.ask>=d.quote.bid&&d.quote.exchange_ns<=d.quote.received_ns&&d.quote.received_ns<=now&&now-d.quote.exchange_ns<=MAX_AGE_NS&&d.mark_micro>0&&d.mark_at<=now&&now-d.mark_at<=MAX_AGE_NS=>
                (d.quote,d.mark_micro,d.mark_at,SignalPriceSource::DemoBbo),
            _=>{let q=s.delta;let midpoint=q.bid+(q.ask-q.bid)/2;(q,midpoint,q.exchange_ns,SignalPriceSource::ProductionSignalBbo)}
        };
        let mut p=self.prepare_reference(i,q,reference,at,now,available_micro,false,true,true,LOTS,SHARED_CAPITAL_MICRO,DEMO_LEVERAGE)?;
        p.valid_until_ns=p.valid_until_ns.min(s.binance.exchange_ns.min(s.delta.exchange_ns).saturating_add(MAX_AGE_NS));
        if p.valid_until_ns<=now{return None}
        Some((p,source))
    }
    /// Production BTC only; use the same bounded IOC and bracket math but never inherit the Demo five-lot/100 USD limits.
    pub fn prepare_live_btc(self,i:&Intent,s:Signal,now:u64,available_micro:i64)->Option<Prepared>{self.prepare_live_btc_config(i,s,now,available_micro,10_000_000,10,1)}
    pub fn prepare_live_btc_config(self,i:&Intent,s:Signal,now:u64,available_micro:i64,capital_micro:i64,leverage:u32,lots:i32)->Option<Prepared>{
        // The owner passes a signal already validated by the local IPC receiver.
        // Do not repeat timestamp/freshness or book-depth admission checks here.
        if !(1..=crate::leadlag_execution::LOTS).contains(&lots)||self.asset!=Asset::Btc||s.asset!=Asset::Btc{return None}
        let q=s.delta;
        let mut p=self.prepare_reference(i,q,q.mid(),q.exchange_ns,now,available_micro,false,false,false,lots,capital_micro,leverage)?;
        p.valid_until_ns=p.valid_until_ns.min(s.binance.exchange_ns.min(q.exchange_ns).saturating_add(MAX_AGE_NS));
        Some(p)
    }
    fn prepare_reference(self,i:&Intent,q:Quote,reference_micro:i64,reference_at:u64,now:u64,available_micro:i64,require_depth:bool,validate_freshness:bool,check_budget:bool,lots:i32,capital_micro:i64,leverage:u32)->Option<Prepared>{
        let tick=self.tick_micro as i128;
        let freshness_invalid=validate_freshness&&(
            q.received_ns>now||now.saturating_sub(q.exchange_ns)>MAX_AGE_NS||
            reference_at>now||now.saturating_sub(reference_at)>MAX_AGE_NS);
        if !(1..=50).contains(&leverage)||self.id==0||i.product_id!=self.id||tick<=0||!id_ok(&i.id)||i.size<=0||i.size>lots||
           q.bid<=0||q.ask<q.bid||q.exchange_ns>q.received_ns||freshness_invalid||
           reference_micro<=0||
           self.maintenance_ppm==0||self.maintenance_ppm>=100_000||self.fee_gst_ppm>100_000{return None}
        let buy=i.side==Direction::Buy;
        let depth=if buy{q.ask_size}else{q.bid_size};
        if require_depth&&depth<(i.size as i64)*100_000_000{return None}
        if i.reduce_only{
            if !((i.before>0&&!buy&&i.size==i.before)||(i.before<0&&buy&&i.size==-i.before)){return None}
        }else if i.before!=0||i.size!=lots{return None}
        // The shared base payload uses market execution for Demo. Live BTC
        // replaces it with a separately validated bounded marketable limit IOC.
        let limit=if i.reduce_only{0}else if buy{down(q.ask as i128*10005/10000,tick)}else{up((q.bid as i128*9995+9999)/10000,tick)};
        if !i.reduce_only&&(limit<=0||limit>i64::MAX as i128||(buy&&limit<q.ask as i128)||(!buy&&limit>q.bid as i128)){return None}
        let mut body=if i.reduce_only{
            json!({"product_id":self.id,"size":i.size,"side":if buy{"buy"}else{"sell"},"order_type":"market_order",
                "reduce_only":true,"time_in_force":"ioc","client_order_id":i.id})
        }else{
            // Demo entry uses market execution. Keep the reference limit
            // calculation above for conservative stop/reservation estimates,
            // but do not send a limit price or IOC time-in-force.
            json!({"product_id":self.id,"size":i.size,"side":if buy{"buy"}else{"sell"},"order_type":"market_order",
                "reduce_only":false,"client_order_id":i.id})
        };
        let mut stop=None;
        let mut reserve_micro=0;
        if !i.reduce_only{
            let denom=if self.asset==Asset::Btc{1000}else{100};
            let notional=(limit.max(q.ask as i128)*i.size as i128+denom-1)/denom;
            let fee_ppm=(self.fee_gst_ppm as i128*2).max(2000);
            let lev=leverage as i128;
            let required=(notional+lev-1)/lev+(notional*fee_ppm+999999)/1000000;
            if check_budget&&(required>capital_micro as i128||required>available_micro as i128){return None}
            reserve_micro=i64::try_from(required).ok()?;
            // Conservative provisional estimate, not exchange liquidation.
            // 0.5% extra cushion; verify exchange-reported liquidation after fill.
            let r=if buy{limit.max(reference_micro as i128)}else{limit.min(reference_micro as i128)};
            let m=self.maintenance_ppm as i128;
            let buffer=if self.asset==Asset::Btc{1_000_000}else{200_000};
            let cushion=(r*5+999)/1000+buffer;
            let im=SCALE/lev;
            let p=if buy{up(r*(SCALE-im+m)/SCALE+cushion,tick)}
                else{down(r*(SCALE+im-m)/SCALE-cushion,tick)};
            if p<=0||p>i64::MAX as i128||(buy&&(p>=reference_micro as i128||p>=limit))||(!buy&&(p<=reference_micro as i128||p<=limit)){return None}
            body["bracket_stop_loss_price"]=json!(decimal(p));
            body["bracket_stop_trigger_method"]=json!("mark_price");
            stop=Some(p as i64);
        }
        let valid_until=q.exchange_ns.min(reference_at).saturating_add(MAX_AGE_NS);
        Some(Prepared{intent:i.clone(),body,limit_micro:limit as i64,stop_micro:stop,valid_until_ns:valid_until,reserve_micro,
            reference_bid_micro:q.bid,reference_ask_micro:q.ask,price_cap_ppm:0})
    }
    // Native stop must be reduce-only, correct instrument, full owned size,
    // opposite direction, mark triggered, and outside the liquidation buffer.
    pub fn verify_stop(self,o:&Value,owned:i32,liquidation:i64,mark:i64)->bool{
        if owned==0||owned.unsigned_abs()>LOTS as u32||liquidation<=0||mark<=0{return false}
        let buffer=if self.asset==Asset::Btc{1_000_000}else{200_000};
        let Some(p)=o.get("stop_price").and_then(price)else{return false};
        o.get("product_id").and_then(Value::as_u64)==Some(self.id)&&
        o.get("id").and_then(Value::as_u64).is_some_and(|id|id>0)&&
        o.get("size").and_then(num)==Some(owned.unsigned_abs()as i64)&&
        o.get("side").and_then(Value::as_str)==Some(if owned>0{"sell"}else{"buy"})&&
        o.get("reduce_only").and_then(Value::as_bool)==Some(true)&&
        o.get("state").and_then(Value::as_str).is_some_and(|s|s=="open"||s=="pending")&&
        o.get("stop_order_type").and_then(Value::as_str)==Some("stop_loss_order")&&
        o.get("stop_trigger_method").and_then(Value::as_str)==Some("mark_price")&&
        if owned>0{p>=liquidation.saturating_add(buffer)&&p<mark}else{p<=liquidation.saturating_sub(buffer)&&p>mark}
    }
}
pub fn terminal_evidence(v:&Value)->Option<OrderEvidence>{
    let id=v.get("client_order_id")?.as_str()?.to_owned();if !id_ok(&id){return None}
    let size=i32::try_from(num(v.get("size")?)?).ok()?;
    let unfilled=i32::try_from(num(v.get("unfilled_size")?)?).ok()?;
    if size<=0||size>LOTS||unfilled<0||unfilled>size{return None}
    let terminal=match v.get("state")?.as_str()?{"closed" if unfilled==0=>Terminal::Filled,"cancelled"=>Terminal::Cancelled,_=>return None};
    Some(OrderEvidence{id,product_id:v.get("product_id")?.as_u64()?,side:match v.get("side")?.as_str()?{"buy"=>Direction::Buy,"sell"=>Direction::Sell,_=>return None},
        size,filled:size-unfilled,reduce_only:v.get("reduce_only")?.as_bool()?,terminal})
}
#[cfg(test)]mod tests{
    use super::*;
    fn prod(asset:Asset)->Product{Product{asset,id:12,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590}}
    fn quote(p:i64)->DemoQuote{DemoQuote{quote:Quote{bid:p,ask:p+100_000,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:1,received_ns:1,sequence:1},mark_micro:p,mark_at:1}}
    fn i(side:Direction,before:i32,reduce_only:bool)->Intent{Intent{id:"test-1".into(),product_id:12,side,size:5,reduce_only,before}}
    #[test]fn live_btc_does_not_inherit_demo_quantity_or_budget(){
        let p=prod(Asset::Btc);let d=quote(50_000_000_000);
        let s=Signal::new(Asset::Btc,quote(50_200_000_000).quote,d.quote,1).unwrap();
        let mut intent=i(Direction::Buy,0,false);intent.size=1;
        let prepared=p.prepare_live_btc(&intent,s,1,10_000_000).unwrap();
        assert_eq!(prepared.body["size"],1);assert!(prepared.reserve_micro<10_000_000);
        assert!(prepared.stop_micro.is_some());assert!(p.prepare(&intent,d,1,100_000_000).is_none());
        assert!(p.prepare_live_btc(&intent,s,1,1_000_000).is_some());
        intent.size=5;assert!(p.prepare_live_btc(&intent,s,1,10_000_000).is_none());
        assert!(prod(Asset::Eth).prepare_live_btc(&intent,s,1,10_000_000).is_none());
    }
    #[test]fn live_btc_uses_prevalidated_signal_without_freshness_or_depth_recheck(){
        let p=prod(Asset::Btc);
        let t=1u64;
        let mut delta=quote(50_000_000_000).quote;
        let mut binance=quote(50_200_000_000).quote;
        // The initial IPC signal is valid, even with very small displayed depth.
        delta.bid_size=1;delta.ask_size=1;
        binance.bid_size=1;binance.ask_size=1;
        let signal=Signal::new(Asset::Btc,binance,delta,t).unwrap();
        let mut intent=i(Direction::Buy,0,false);intent.size=1;
        // The owner must not re-run signal-age or depth admission after accepting it.
        let prepared=p.prepare_live_btc(&intent,signal,t+MAX_AGE_NS+1,10_000_000).unwrap();
        assert!(prepared.valid_until_ns<t+MAX_AGE_NS+1);
        assert!(prepared.stop_micro.is_some());
    }
    #[test]fn shared_wallet_cannot_double_spend(){
        let mut w=SharedWallet::default();
        assert!(w.reserve(Asset::Btc,60_000_000,100_000_000));
        assert!(!w.reserve(Asset::Eth,50_000_000,100_000_000));
        assert!(w.reserve(Asset::Eth,40_000_000,100_000_000));
        assert_eq!(w.reserved(),100_000_000);
        assert!(!w.release_reconciled_flat(Asset::Btc,0,true));
        assert!(!w.release_reconciled_flat(Asset::Btc,5,false));
        assert!(w.release_reconciled_flat(Asset::Btc,0,false));
        assert_eq!(w.reserved(),40_000_000);
    }
    #[test]fn both_assets_protected_bounded_entry(){
        for (a,p) in [(Asset::Btc,50_000_000_000),(Asset::Eth,2_000_000_000)]{
            for side in [Direction::Buy,Direction::Sell]{
                let q=quote(p);let x=prod(a).prepare(&i(side,0,false),q,1,100_000_000).unwrap();
                assert_eq!(x.body["size"],5);assert_eq!(x.body["bracket_stop_trigger_method"],"mark_price");assert_eq!(x.body["order_type"],"market_order");assert!(x.body.get("time_in_force").is_none());assert!(x.body.get("limit_price").is_none());
                assert!(x.stop_micro.is_some());
            }
        }
    }
    #[test]fn no_entry_on_stale_depth_or_margin(){
        let p=prod(Asset::Btc);let mut q=quote(50_000_000_000);
        assert!(p.prepare(&i(Direction::Buy,0,false),q,MAX_AGE_NS+2,100_000_000).is_none());
        assert!(p.prepare(&i(Direction::Buy,0,false),q,1,1).is_none());
        q.quote.ask_size=1;assert!(p.prepare(&i(Direction::Buy,0,false),q,1,100_000_000).is_none());
    }
    #[test]fn signal_payload_does_not_require_demo_market_or_depth(){
        for (a,px) in [(Asset::Btc,50_000_000_000),(Asset::Eth,2_000_000_000)]{
            let p=prod(a);let mut d=quote(px);let t=1;
            let s=Signal::new(a,quote(px+200_000_000).quote,d.quote,t).unwrap();
            for side in [Direction::Buy,Direction::Sell]{
                let intent=i(side,0,false);
                let (fallback,source)=p.prepare_signal(&intent,s,None,t,SHARED_CAPITAL_MICRO).unwrap();
                assert_eq!(source,SignalPriceSource::ProductionSignalBbo);
                assert_eq!(fallback.body["order_type"],"market_order");assert!(fallback.body.get("time_in_force").is_none());assert!(fallback.body.get("limit_price").is_none());
                assert!(fallback.stop_micro.is_some());
                d.quote.bid_size=1;d.quote.ask_size=1;
                assert!(p.prepare(&intent,d,t,SHARED_CAPITAL_MICRO).is_none());
                let (direct,source)=p.prepare_signal(&intent,s,Some(d),t,SHARED_CAPITAL_MICRO).unwrap();
                assert_eq!(source,SignalPriceSource::DemoBbo);
                assert_eq!(direct.limit_micro,fallback.limit_micro);
                assert!(p.prepare_signal(&intent,s,None,t+MAX_AGE_NS+1,SHARED_CAPITAL_MICRO).is_none());
                assert!(p.prepare_signal(&intent,s,None,t,1).is_none());
            }
        }
    }
    #[test]fn reduce_only_exit_no_new_bracket(){
        let x=prod(Asset::Eth).prepare(&i(Direction::Sell,5,true),quote(2_000_000_000),1,0).unwrap();
        assert_eq!(x.body["reduce_only"],true);assert_eq!(x.body["order_type"],"market_order");assert_eq!(x.body["time_in_force"],"ioc");assert!(x.body.get("limit_price").is_none());assert_eq!(x.limit_micro,0);assert!(x.stop_micro.is_none());
        assert!(prod(Asset::Eth).prepare(&i(Direction::Sell,0,true),quote(2_000_000_000),1,0).is_none());
    }
    #[test]fn stop_must_cover_liquidation_buffer(){
        let mut o=json!({"id":3,"product_id":12,"side":"sell","size":5,"reduce_only":true,"state":"pending","stop_order_type":"stop_loss_order","stop_trigger_method":"mark_price","stop_price":"45001"});
        let p=prod(Asset::Btc);
        assert!(p.verify_stop(&o,5,45_000_000_000,50_000_000_000));
        o["stop_price"]=json!("45000.5");assert!(!p.verify_stop(&o,5,45_000_000_000,50_000_000_000));
    }
    #[test]fn terminal_not_post_ack(){
        let mut o=json!({"client_order_id":"test-1","product_id":12,"side":"buy","size":5,"unfilled_size":5,"reduce_only":false,"state":"open"});
        assert!(terminal_evidence(&o).is_none());o["state"]=json!("cancelled");assert_eq!(terminal_evidence(&o).unwrap().filled,0);
    }
}
