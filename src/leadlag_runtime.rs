//! Shared runtime integration for offline/mock Demo execution.
//! Does not contact an exchange or submit orders. The external owner must
//! supply verified account/position/order/protection snapshots; do not use
//! this as an exchange adapter or treat mock executions as actual fills.
use crate::{Quote,Venue,leadlag::{Asset,Shared,Signal,MAX_AGE_NS},leadlag_paper::{Lane as Paper,Terms,Funding,Mark,Trade},
    leadlag_execution::{Lane,Outcome,OrderEvidence},demo_order::{Product,DemoQuote,Prepared,SharedWallet}};
use std::path::Path;
#[derive(Clone,Copy)]
pub struct PaperEvidence{pub terms:Option<Terms>,pub funding:Option<Funding>,pub mark:Option<Mark>}
#[derive(Clone,Copy)]
pub struct DemoEvidence{
    pub product:Product,pub quote:DemoQuote,pub account_verified:bool,pub isolated_10x:bool,
    pub position_lots:i32,pub available_micro:i64,pub snapshot_ns:u64,pub protection_verified:bool,
}
pub struct Runtime{
    shared:Shared,pub paper:[Paper;2],pub demo:[Lane;2],pub wallet:SharedWallet,
    delta:[Option<Quote>;2],signal:[Option<Signal>;2],
}
fn idx(a:Asset)->usize{if a==Asset::Btc{0}else{1}}
impl Runtime{
    pub fn new(btc:u64,eth:u64)->Option<Self>{
        if btc==eth{return None}
        Some(Self{shared:Shared::default(),paper:[Paper::default(),Paper::default()],
            demo:[Lane::new(btc)?,Lane::new(eth)?],wallet:SharedWallet::default(),delta:[None;2],signal:[None;2]})
    }
    pub fn market(&mut self,a:Asset,v:Venue,q:Option<Quote>,now:u64,p:PaperEvidence)->Option<Trade>{
        let i=idx(a);if v==Venue::Delta{self.delta[i]=q;}
        let decisions=self.shared.update(a,v,q,now,self.paper[i].position.as_ref().map(|p|p.side),self.demo[i].position());
        self.signal[i]=decisions.map(|d|d.signal);
        self.paper[i].step(a,now,self.signal[i],self.delta[i],p.terms,p.funding,p.mark)
    }
    // The mock caller explicitly requests preparation. Persist before returning a
    // payload. Unknown outcomes retain both the pending order and wallet reserve.
    pub fn prepare_mock(&mut self,a:Asset,e:DemoEvidence,now:u64,id:&str,dir:&Path)->std::io::Result<Option<Prepared>>{
        let i=idx(a);
        if !e.account_verified||!e.isolated_10x||e.product.asset!=a||e.product.id!=self.demo[i].product_id||
            e.snapshot_ns>now||now-e.snapshot_ns>MAX_AGE_NS||e.position_lots!=self.demo[i].owned||
            (e.position_lots!=0&&!e.protection_verified){return Ok(None)}
        let Some(s)=self.signal[i].and_then(|s|Signal::new(a,s.binance,s.delta,now))else{return Ok(None)};
        let Some(intent)=self.demo[i].plan(s,a,id,e.position_lots)else{return Ok(None)};
        let Some(p)=e.product.prepare(&intent,e.quote,now,e.available_micro)else{return Ok(None)};
        if now>p.valid_until_ns{return Ok(None)}
        if !intent.reduce_only&&!self.wallet.reserve(a,p.reserve_micro,e.available_micro){return Ok(None)}
        if let Err(err)=self.demo[i].persist_intent(intent.clone(),dir){
            // No transmission occurred. A partial durable file can exist: stop
            // this lane rather than silently reusing the intent after restart.
            self.demo[i].halted=true;return Err(err)
        }
        Ok(Some(p))
    }
    pub fn reconcile_mock(&mut self,a:Asset,e:DemoEvidence,now:u64,o:Option<&OrderEvidence>)->Outcome{
        let i=idx(a);
        if !e.account_verified||!e.isolated_10x||e.product.asset!=a||e.product.id!=self.demo[i].product_id||
            e.snapshot_ns>now||now-e.snapshot_ns>MAX_AGE_NS{return Outcome::Wait}
        let result=self.demo[i].reconcile(o,e.position_lots,e.protection_verified);
        if result==Outcome::Reconciled&&self.demo[i].owned==0&&self.demo[i].pending.is_none(){
            self.wallet.release_reconciled_flat(a,0,false);
        }
        result
    }
}
#[cfg(test)]mod tests{
    use super::*;
    use crate::leadlag_execution::{Direction,Terminal};
    const T:u64=1_000_000_000;
    fn q(b:i64,a:i64,t:u64)->Quote{Quote{bid:b,ask:a,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:t,received_ns:t,sequence:t}}
    fn evidence(t:u64)->PaperEvidence{PaperEvidence{terms:Some(Terms{at:t,taker_gst_ppm:590,maintenance_ppm:5000,initial_ppm:100000,max_notional_micro:1_000_000_000}),
        funding:Some(Funding{at:t,due:3600*T,interval:3600*T,rate_ppm:100}),mark:Some(Mark{at:t,price:50_000_000_000})}}
    fn demo(t:u64,position_lots:i32)->DemoEvidence{DemoEvidence{product:Product{asset:Asset::Btc,id:12,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590},
        quote:DemoQuote{quote:q(50_000_000_000,50_001_000_000,t),mark_micro:50_000_000_000,mark_at:t},account_verified:true,isolated_10x:true,
        position_lots,available_micro:100_000_000,snapshot_ns:t,protection_verified:position_lots!=0}}
    #[test]fn signal_to_paper_and_demo_intent_to_confirmed_exit(){
        let dir=std::env::temp_dir().join(format!("hft-runtime-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));std::fs::create_dir(&dir).unwrap();
        let mut r=Runtime::new(12,13).unwrap();
        r.market(Asset::Btc,Venue::Delta,Some(q(50_000_000_000,50_001_000_000,T)),T,evidence(T));
        r.market(Asset::Btc,Venue::Binance,Some(q(50_102_000_000,50_103_000_000,T)),T,evidence(T));
        assert_eq!(r.paper[0].entries,1);assert_eq!(r.paper[1].entries,0);
        let mut bad=demo(T,0);bad.account_verified=false;assert!(r.prepare_mock(Asset::Btc,bad,T,"bad",&dir).unwrap().is_none());
        let p=r.prepare_mock(Asset::Btc,demo(T,0),T,"entry",&dir).unwrap().unwrap();
        assert!(p.stop_micro.is_some());assert!(dir.join("entry.intent.json").is_file());assert!(r.wallet.reserved()>0);
        assert_eq!(r.reconcile_mock(Asset::Btc,demo(T,0),T,None),Outcome::Wait);
        assert!(r.prepare_mock(Asset::Btc,demo(T,0),T,"duplicate",&dir).unwrap().is_none());
        let entry=OrderEvidence{id:"entry".into(),product_id:12,side:Direction::Buy,size:5,filled:5,reduce_only:false,terminal:Terminal::Filled};
        assert_eq!(r.reconcile_mock(Asset::Btc,demo(T,5),T,Some(&entry)),Outcome::Reconciled);
        let t=T+100;
        r.market(Asset::Btc,Venue::Delta,Some(q(50_201_000_000,50_202_000_000,t)),t,evidence(t));
        r.market(Asset::Btc,Venue::Binance,Some(q(50_201_000_000,50_202_000_000,t)),t,evidence(t));
        assert_eq!(r.paper[0].closed,1);
        let p=r.prepare_mock(Asset::Btc,demo(t,5),t,"exit",&dir).unwrap().unwrap();assert!(p.intent.reduce_only);
        let exit=OrderEvidence{id:"exit".into(),product_id:12,side:Direction::Sell,size:5,filled:5,reduce_only:true,terminal:Terminal::Filled};
        assert_eq!(r.reconcile_mock(Asset::Btc,demo(t,0),t,Some(&exit)),Outcome::Reconciled);assert_eq!(r.wallet.reserved(),0);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
