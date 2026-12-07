//! M9 bounded single-owner lifecycle. Production signal pairs and separate
//! Demo executable BBO/mark are inputs. Network calls never run on the shared
//! collector's hot path. No service or CLI activates this writer.
use crate::{Quote,leadlag::{Asset,Signal,MAX_AGE_NS},leadlag_store::DurableRuntime,
    leadlag_runtime::DemoEvidence,demo_order::DemoQuote,demo_recovery::Reader,
    demo_writer::{DemoWriter,Submission},leadlag_execution::Outcome};
use std::path::Path;
type R<T>=Result<T,Box<dyn std::error::Error>>;
const ASSETS:[Asset;2]=[Asset::Btc,Asset::Eth];
fn idx(a:Asset)->usize{if a==Asset::Btc{0}else{1}}
#[derive(Clone,Copy)]
pub struct Market{
    pub signal:Signal,
    /// Must originate from Demo market data, NOT production quotes.
    pub demo:DemoQuote,
}
fn usable(m:Market,a:Asset,now:u64)->bool{
    let q=m.demo.quote;
    m.signal.asset==a&&Signal::new(a,m.signal.binance,m.signal.delta,now).is_some()&&
    q.bid>0&&q.ask>=q.bid&&q.bid_size>0&&q.ask_size>0&&q.exchange_ns<=q.received_ns&&q.received_ns<=now&&now-q.exchange_ns<=MAX_AGE_NS&&
    m.demo.mark_micro>0&&m.demo.mark_at<=now&&now-m.demo.mark_at<=MAX_AGE_NS
}
#[derive(Debug,PartialEq,Eq)]
pub enum Cycle{WaitingForRecovery,WaitingForMarket,Halted,NoIntent,Reconciled,SubmittedNotFill,UnknownRetained}
pub struct Owner{state:DurableRuntime,reader:Reader,writer:DemoWriter}
impl Owner{
    // Construction is explicitly gated, and only local Demo credentials may
    // be used. No deployment workflow calls this method.
    pub async fn connect(dir:&Path)->R<Self>{
        let reader=Reader::connect().await?;
        let writer=DemoWriter::connect().await?;
        let (account,products)=reader.identity();
        if writer.identity()!=(account,products){return Err("Demo reader/writer identity mismatch".into())}
        let state=DurableRuntime::open(dir,account,products)?;
        Ok(Self{state,reader,writer})
    }
    pub fn state(&self)->&DurableRuntime{&self.state}
    // Every cycle starts from read-only reconciliation. Pending intents are
    // never resubmitted, even after a timeout, a restart or an expired quote.
    pub async fn cycle(&mut self,markets:[Option<Market>;2],id:&str)->R<Cycle>{
        self.state.invalidate_recovery();
        for a in ASSETS{
            let i=idx(a);
            if self.state.runtime().demo[i].halted{return Ok(Cycle::Halted)}
            if let Some(start)=self.state.pending_start_us(a)?{
                let intent=self.state.runtime().demo[i].pending.clone().ok_or("pending identity")?;
                let e=self.reader.pending_evidence(a,&intent,start).await?;
                let r=self.state.reconcile_verified(a,&e,crate::journal::utc_ns()?)?;
                return Ok(match r{Outcome::Reconciled=>Cycle::Reconciled,Outcome::Wait=>Cycle::UnknownRetained,_=>Cycle::Halted});
            }
        }
        let available=self.reader.available_micro().await?;
        let mut snapshots=[(0,false,false,0);2];
        for a in ASSETS{
            let i=idx(a);snapshots[i]=self.reader.snapshot(a).await?;
        }
        let now=crate::journal::utc_ns()?;
        for a in ASSETS{
            let (owned,protected,isolated,at)=snapshots[idx(a)];
            if !isolated||!self.state.observe_recovery(a,owned,protected,at,now)?{return Ok(Cycle::WaitingForRecovery)}
        }
        let mut fresh=false;
        for a in ASSETS{
            let i=idx(a);let Some(m)=markets[i].filter(|m|usable(*m,a,now))else{
                self.state.shared_signal(a,None,None,now)?;continue
            };
            fresh=true;
            self.state.shared_signal(a,Some(m.signal.binance),Some(m.signal.delta),now)?;
            let (owned,protected,isolated,at)=snapshots[i];
            let e=DemoEvidence{product:self.reader.product_for(a),quote:m.demo,account_verified:true,isolated_10x:isolated,
                position_lots:owned,available_micro:available,snapshot_ns:at,protection_verified:protected};
            // At most one admission per cycle. Persist before transmission.
            let Some(p)=self.state.prepare_mock(a,e,now,id)?else{continue};
            let result=self.state.submit_persisted(a,&p,&mut self.writer).await;
            self.state.invalidate_recovery();
            return match result{
                Ok(Submission::Acknowledged{..})=>Ok(Cycle::SubmittedNotFill),
                Ok(Submission::Unknown)=>Ok(Cycle::UnknownRetained),
                Err(_)=>Ok(Cycle::UnknownRetained),
            }
        }
        Ok(if fresh{Cycle::NoIntent}else{Cycle::WaitingForMarket})
    }
}
#[cfg(test)]mod tests{
    use super::*;
    use crate::demo_order::Product;
    fn q(b:i64,a:i64,t:u64)->Quote{Quote{bid:b,ask:a,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:t,received_ns:t,sequence:t}}
    fn market(a:Asset,t:u64)->Market{
        let p=if a==Asset::Btc{50_000_000_000}else{2_000_000_000};
        let delta=q(p,p+100_000,t);let b=q(p+150_000_000,p+151_000_000,t);
        Market{signal:Signal::new(a,b,delta,t).unwrap(),demo:DemoQuote{quote:delta,mark_micro:p,mark_at:t}}
    }
    #[test]fn stale_demo_quote_blocks_even_fresh_production_signal(){
        let a=Asset::Btc;let t=10_000_000_000;let mut m=market(a,t);
        assert!(usable(m,a,t));m.demo.mark_at=t-MAX_AGE_NS-1;
        assert!(!usable(m,a,t));assert!(!usable(m,Asset::Eth,t));
    }
    #[test]fn handoff_and_durable_recovery_require_both_assets(){
        let d=std::env::temp_dir().join(format!("m9-owner-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));std::fs::create_dir(&d).unwrap();
        #[cfg(unix)]{use std::os::unix::fs::PermissionsExt;std::fs::set_permissions(&d,std::fs::Permissions::from_mode(0o700)).unwrap();}
        let t=10_000_000_000;let a=Asset::Btc;let m=market(a,t);
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        s.shared_signal(a,Some(m.signal.binance),Some(m.signal.delta),t).unwrap();
        let e=DemoEvidence{product:Product{asset:a,id:12,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590},quote:m.demo,
            account_verified:true,isolated_10x:true,position_lots:0,available_micro:100_000_000,snapshot_ns:t,protection_verified:false};
        assert!(s.observe_recovery(a,0,false,t,t).unwrap());
        assert!(s.prepare_mock(a,e,t,"m9-entry").unwrap().is_none());
        assert!(s.observe_recovery(Asset::Eth,0,false,t,t).unwrap());
        let p=s.prepare_mock(a,e,t,"m9-entry").unwrap().unwrap();assert_eq!(p.intent.size,5);
        assert!(s.runtime().wallet.reserved()>0);drop(s);
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert!(!s.recovery_ready());assert!(s.pending_start_us(a).unwrap().is_some());
        assert!(!s.observe_recovery(a,0,false,t,t).unwrap());
        assert!(s.runtime().demo[0].pending.is_some());assert!(s.runtime().wallet.reserved()>0);
        drop(s);std::fs::remove_dir_all(d).unwrap();
    }
}
