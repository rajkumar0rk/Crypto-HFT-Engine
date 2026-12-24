//! Shared runtime integration for offline/mock Demo execution.
//! Does not contact an exchange or submit orders. The external owner must
//! supply verified account/position/order/protection snapshots; do not use
//! this as an exchange adapter or treat mock executions as actual fills.
use crate::{Quote,Venue,leadlag::{Action,Asset,Shared,Signal,Rules,MAX_AGE_NS},leadlag_paper::{Lane as Paper,Terms,Funding,Mark,Trade},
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
    signal:[Option<(Signal,Rules)>;2],
}
fn idx(a:Asset)->usize{if a==Asset::Btc{0}else{1}}
impl Runtime{
    pub fn new(btc:u64,eth:u64)->Option<Self>{
        if btc==eth{return None}
        Some(Self{shared:Shared::default(),paper:[Paper::default(),Paper::default()],
            demo:[Lane::new(btc)?,Lane::new(eth)?],wallet:SharedWallet::default(),signal:[None;2]})
    }
    pub fn market(&mut self,a:Asset,v:Venue,q:Option<Quote>,now:u64,p:PaperEvidence)->Option<Trade>{
        self.market_with_rules(a,v,q,now,p,None)
    }
    /// Apply the exact synchronized signal produced by the collector observer.
    /// The runtime still updates its local quote cache for paper fill pricing,
    /// but it does not independently reconstruct a second signal pair.
    pub(crate) fn market_percent_with_signal(&mut self,a:Asset,v:Venue,q:Option<Quote>,now:u64,p:PaperEvidence,gap_ppm:u32,canonical:Option<Signal>)->Option<Trade>{
        if !matches!(v,Venue::Delta|Venue::Binance){return None}
        let i=idx(a);
        let _=self.shared.update(a,v,q,now,self.paper[i].position.as_ref().map(|p|p.side),self.demo[i].position());
        let signal=canonical.filter(|s|s.asset==a&&Signal::new(a,s.binance,s.delta,now).is_some());
        self.signal[i]=signal.map(|s|(s,s.evaluate()));
        let action=signal.map(|s|s.evaluate_percent_paper(gap_ppm).for_position(self.paper[i].position.as_ref().map(|p|p.side))).unwrap_or(Action::Hold);
        let (signal_key,signal_ns)=signal.map(|s|(s.trace_key(),s.observed_ns)).unwrap_or_default();
        self.paper[i].step_action_traced(a,now,action,self.shared.quote(a,Venue::Delta,now),p.terms,p.funding,p.mark,signal_key,signal_ns)
    }
    pub(crate) fn market_percent(&mut self,a:Asset,v:Venue,q:Option<Quote>,now:u64,p:PaperEvidence,gap_ppm:u32)->Option<Trade>{
        self.market_with_rules(a,v,q,now,p,Some(gap_ppm))
    }
    fn market_with_rules(&mut self,a:Asset,v:Venue,q:Option<Quote>,now:u64,p:PaperEvidence,gap_ppm:Option<u32>)->Option<Trade>{
        if !matches!(v,Venue::Delta|Venue::Binance){return None}
        let i=idx(a);
        let decisions=self.shared.update(a,v,q,now,self.paper[i].position.as_ref().map(|p|p.side),self.demo[i].position());
        self.signal[i]=decisions.map(|d|(d.signal,d.rules));
        let action=decisions.map(|d|if let Some(gap)=gap_ppm{d.signal.evaluate_percent_paper(gap).for_position(self.paper[i].position.as_ref().map(|p|p.side))}else{d.paper}).unwrap_or(Action::Hold);
        let (signal_key,signal_ns)=decisions.map(|d|(d.signal.trace_key(),d.signal.observed_ns)).unwrap_or_default();
        self.paper[i].step_action_traced(a,now,action,self.shared.quote(a,Venue::Delta,now),p.terms,p.funding,p.mark,signal_key,signal_ns)
    }
    /// Decode the collector's raw BTC/ETH Level-1 frames once, including gaps.
    /// No new production WebSocket connections. No disk or network on this path.
    pub fn ingest_raw(&mut self,source:u8,received:u64,bytes:&[u8],now:u64,evidence:[PaperEvidence;2])->[Option<Trade>;2]{
        let mut out=[None,None];
        let venue=match source{0=>Venue::Delta,1=>Venue::Binance,_=>return out};
        if bytes.is_empty(){for asset in [Asset::Btc,Asset::Eth]{let i=idx(asset);out[i]=self.market(asset,venue,None,now,evidence[i]);}return out}
        let marker=if source==0{b"\"ob_l1\"".as_slice()}else{b"\"bookTicker\"".as_slice()};
        if !bytes.windows(marker.len()).any(|w|w==marker){return out}
        if let Some((a,v,q))=crate::leadlag::decode_l1(source,bytes,received){let i=idx(a);out[i]=self.market(a,v,Some(q),now,evidence[i]);}
        else{for asset in [Asset::Btc,Asset::Eth]{let i=idx(asset);out[i]=self.market(asset,venue,None,now,evidence[i]);}}
        out
    }
    /// Consume already decoded production quotes without executing paper
    /// accounting twice. A missing quote explicitly invalidates the signal.
    pub(crate) fn update_signal_only(&mut self,a:Asset,b:Option<Quote>,d:Option<Quote>,now:u64){
        let i=idx(a);
        self.signal[i]=Signal::new(a,match b{Some(q)=>q,None=>{self.signal[i]=None;return}},
            match d{Some(q)=>q,None=>{self.signal[i]=None;return}},now).map(|s|(s,s.evaluate()));
    }
    pub fn candidate(&self,a:Asset,now:u64)->Option<(Action,Action)>{
        let i=idx(a);let(s,r)=self.signal[i]?;Signal::new(a,s.binance,s.delta,now)?;
        Some((r.for_position(self.paper[i].position.as_ref().map(|p|p.side)),r.for_position(self.demo[i].position())))
    }
    // The mock caller explicitly requests preparation. Persist before returning a
    // payload. Unknown outcomes retain both the pending order and wallet reserve.
    pub fn prepare_mock(&mut self,a:Asset,e:DemoEvidence,now:u64,id:&str,dir:&Path)->std::io::Result<Option<Prepared>>{
        self.prepare_bounded(a,e,now,id,dir,u64::MAX,0)
    }
    pub(crate) fn prepare_bounded(&mut self,a:Asset,e:DemoEvidence,now:u64,id:&str,dir:&Path,deadline:u64,min_budget:u64)->std::io::Result<Option<Prepared>>{
        let i=idx(a);
        if !e.account_verified||!e.isolated_10x||e.product.asset!=a||e.product.id!=self.demo[i].product_id||
            e.snapshot_ns>now||now-e.snapshot_ns>MAX_AGE_NS||e.position_lots!=self.demo[i].owned||
            (e.position_lots!=0&&!e.protection_verified){return Ok(None)}
        let Some((_,action))=self.candidate(a,now)else{return Ok(None)};
        let Some(intent)=self.demo[i].plan_action(action,id,e.position_lots)else{return Ok(None)};
        let Some(mut p)=e.product.prepare(&intent,e.quote,now,e.available_micro)else{return Ok(None)};
        p.valid_until_ns=p.valid_until_ns.min(deadline);
        if now.saturating_add(min_budget)>p.valid_until_ns{return Ok(None)}
        if !intent.reduce_only&&!self.wallet.reserve(a,p.reserve_micro,e.available_micro){return Ok(None)}
        if let Err(err)=self.demo[i].persist_intent(intent.clone(),dir){
            // No transmission occurred. A partial durable file can exist: stop
            // this lane rather than silently reusing the intent after restart.
            self.demo[i].halted=true;return Err(err)
        }
        Ok(Some(p))
    }
    // The same persisted intent is consumable by the Step 1 writer. This
    // method deliberately has no automatic caller. Step 3 must verify live
    // evidence and Step 4 must restore durable ownership before wiring a task.
    #[cfg(feature="testnet-execution")]
    pub async fn submit_prepared(&mut self,a:Asset,p:&Prepared,writer:&mut crate::demo_writer::DemoWriter,dir:&Path)->Result<crate::demo_writer::Submission,Box<dyn std::error::Error>>{
        let i=idx(a);let now=crate::journal::utc_ns()?;
        let action=self.candidate(a,now).map(|(_,d)|d).ok_or("shared signal stale or unavailable")?;
        let expected=match (p.intent.side,p.intent.reduce_only){
            (crate::leadlag_execution::Direction::Buy,false)=>Action::OpenLong,
            (crate::leadlag_execution::Direction::Sell,false)=>Action::OpenShort,
            (crate::leadlag_execution::Direction::Buy,true)=>Action::CloseShort,
            (crate::leadlag_execution::Direction::Sell,true)=>Action::CloseLong,
        };
        if action!=expected{return Err("shared decision changed before submission; reconcile pending intent".into())}
        if !p.intent.reduce_only&&self.wallet.reserved_for(a)!=p.reserve_micro{return Err("margin reservation mismatch".into())}
        writer.submit(a,p,&self.demo[i],dir).await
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
    #[test]fn paper_percent_path_uses_the_observers_exact_signal_id(){
        let t=T;
        let delta=q(50_000_000_000,50_001_000_000,t);
        let binance=q(50_113_000_000,50_114_000_000,t+1);
        let mut canonical=Shared::default();
        assert!(canonical.update(Asset::Btc,Venue::Delta,Some(delta),t,None,None).is_none());
        let decision=canonical.update(Asset::Btc,Venue::Binance,Some(binance),t+1,None,None).unwrap();
        let mut runtime=Runtime::new(12,13).unwrap();
        let none=PaperEvidence{terms:None,funding:None,mark:None};
        runtime.market_percent_with_signal(Asset::Btc,Venue::Delta,Some(delta),t,none,1667,None);
        runtime.market_percent_with_signal(Asset::Btc,Venue::Binance,Some(binance),t+1,evidence(t+1),1667,Some(decision.signal));
        let position=runtime.paper[0].position.unwrap();
        assert_eq!(position.entry_signal_key,decision.signal.trace_key());
        assert_eq!(position.entry_signal_ns,decision.signal.observed_ns);
    }
    #[test]fn raw_ingestion_routes_both_assets_and_invalidates_gaps(){
        let mut r=Runtime::new(12,13).unwrap();
        let t=1_775_000_000_000_000_000;
        let none=PaperEvidence{terms:None,funding:None,mark:None};
        r.ingest_raw(0,t,br#"{"type":"ob_l1","sy":"ETHUSD","bp":"2000","ap":"2000","bs":"5","as":"5","ts":1775000000000000}"#,t,[none;2]);
        r.ingest_raw(1,t,br#"{"stream":"ethusdt@bookTicker","data":{"e":"bookTicker","s":"ETHUSDT","b":"2004.5","a":"2004.5","B":"1","A":"1","T":1775000000000,"u":1}}"#,t,[none;2]);
        assert_eq!(r.candidate(Asset::Eth,t),Some((Action::OpenLong,Action::OpenLong)));
        assert_eq!(r.candidate(Asset::Btc,t),None);
        assert_eq!(r.paper[1].entries,0);
        r.ingest_raw(1,t+1,b"",t+1,[none;2]);
        assert_eq!(r.candidate(Asset::Eth,t+1),None);
    }
    #[test]fn regressing_delta_quote_cannot_fill_risk_exit(){
        let mut r=Runtime::new(12,13).unwrap();
        r.market(Asset::Btc,Venue::Delta,Some(q(50_000_000_000,50_001_000_000,T)),T,evidence(T));
        r.market(Asset::Btc,Venue::Binance,Some(q(50_113_000_000,50_114_000_000,T)),T,evidence(T));
        assert_eq!(r.paper[0].entries,1);
        let t=T+100;let mut e=evidence(t);e.mark=Some(Mark{at:t,price:45_000_000_000});
        assert!(r.market(Asset::Btc,Venue::Delta,Some(q(45_000_000_000,45_001_000_000,T-1)),t,e).is_none());
        assert!(r.paper[0].position.is_some());
        assert!(r.market(Asset::Btc,Venue::Delta,Some(q(45_000_000_000,45_001_000_000,t+1)),t+1,e).is_some());
    }
    #[test]fn signal_to_paper_and_demo_intent_to_confirmed_exit(){
        let dir=std::env::temp_dir().join(format!("hft-runtime-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));std::fs::create_dir(&dir).unwrap();
        let mut r=Runtime::new(12,13).unwrap();
        r.market(Asset::Btc,Venue::Delta,Some(q(50_000_000_000,50_001_000_000,T)),T,evidence(T));
        r.market(Asset::Btc,Venue::Binance,Some(q(50_113_000_000,50_114_000_000,T)),T,evidence(T));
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
