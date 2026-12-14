//! Pure reconciliation core for the native Lead-Lag B execution lane.
//! Does not contact the exchange, access credentials, or submit orders.
use crate::leadlag::{Action,Asset,Signal};
use crate::Side;
use std::{fs::{File,OpenOptions},io::{self,Write},path::Path};
use serde::{Serialize,Deserialize};
pub const LOTS:i32=5;
pub const LEVERAGE:u32=10;
pub const CAPITAL_MICRO:i64=100_000_000;
#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub enum Direction{Buy,Sell}
#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub struct Intent{pub id:String,pub product_id:u64,pub side:Direction,pub size:i32,pub reduce_only:bool,pub before:i32}
#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub enum Terminal{Filled,Cancelled}
#[derive(Clone,Debug,Serialize,Deserialize)]
pub struct OrderEvidence{pub id:String,pub product_id:u64,pub side:Direction,pub size:i32,pub filled:i32,pub reduce_only:bool,pub terminal:Terminal}
#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub struct Lane{pub product_id:u64,pub owned:i32,pub pending:Option<Intent>,pub halted:bool}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum Outcome{Wait,Reconciled,PartialHalt,IntegrityHalt}
impl Lane{
    pub fn new(product_id:u64)->Option<Self>{(product_id>0).then_some(Self{product_id,owned:0,pending:None,halted:false})}
    pub fn position(&self)->Option<Side>{if self.owned>0{Some(Side::Long)}else if self.owned<0{Some(Side::Short)}else{None}}
    // Call only on a verified current snapshot. Caller must also enforce
    // account identity, margin, protection and executable Demo quote gates.
    pub fn plan(&self,signal:Signal,asset:Asset,id:&str,actual:i32)->Option<Intent>{
        if signal.asset!=asset{return None}
        self.plan_action(signal.evaluate().for_position(self.position()),id,actual)
    }
    pub(crate) fn plan_action(&self,action:Action,id:&str,actual:i32)->Option<Intent>{
        if self.halted||self.pending.is_some()||self.owned!=actual||actual.unsigned_abs()>LOTS as u32||
            id.is_empty()||id.len()>32||!id.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'||b==b'_'){return None}
        let (side,size,reduce_only)=match action{
            Action::OpenLong if actual==0=>(Direction::Buy,LOTS,false),
            Action::OpenShort if actual==0=>(Direction::Sell,LOTS,false),
            Action::CloseLong if actual>0=>(Direction::Sell,actual,true),
            Action::CloseShort if actual<0=>(Direction::Buy,-actual,true),
            _=>return None,
        };
        Some(Intent{id:id.to_owned(),product_id:self.product_id,side,size,reduce_only,before:actual})
    }
    // Atomic create-new journal; even an ambiguous network failure must retain
    // the pending record. Never reuse an existing client ID or overwrite evidence.
    pub fn persist_intent(&mut self,intent:Intent,dir:&Path)->io::Result<()>{
        self.persist_intent_file(intent,dir)?;
        File::open(dir)?.sync_all()
    }
    // The direct owner commits the intent and its state record in the same
    // directory, then syncs that directory once before issuing any ticket.
    // Other callers retain the original fully durable standalone operation.
    pub(crate) fn persist_intent_file(&mut self,intent:Intent,dir:&Path)->io::Result<()>{
        if self.halted||self.pending.is_some()||intent.product_id!=self.product_id||intent.before!=self.owned||
            intent.id.is_empty()||intent.id.len()>32||!intent.id.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'||b==b'_')||
            intent.size<=0||intent.size>LOTS{return Err(io::Error::other("invalid or unresolved intent"))}
        let valid=if intent.reduce_only{(self.owned>0&&intent.side==Direction::Sell&&intent.size==self.owned)||(self.owned<0&&intent.side==Direction::Buy&&intent.size==-self.owned)}
            else{self.owned==0&&intent.size==LOTS};
        if !valid{return Err(io::Error::other("intent ownership mismatch"))}
        let path=dir.join(format!("{}.intent.json",intent.id));
        let mut f=OpenOptions::new().write(true).create_new(true).open(path)?;
        self.pending=Some(intent);
        serde_json::to_writer(&mut f,self.pending.as_ref().unwrap()).map_err(io::Error::other)?;
        f.flush()?;f.sync_all()?;Ok(())
    }
    // POST acknowledgement alone is not a fill. Only terminal order evidence
    // AND a matching independently observed position can resolve an intent.
    pub fn reconcile(&mut self,order:Option<&OrderEvidence>,actual:i32,protection_verified:bool)->Outcome{
        if self.halted{return Outcome::IntegrityHalt}
        let Some(i)=self.pending.as_ref()else{
            if actual!=self.owned||(actual!=0&&!protection_verified){self.halted=true;return Outcome::IntegrityHalt}
            return Outcome::Wait
        };
        let Some(o)=order else{return Outcome::Wait};
        if o.id!=i.id||o.product_id!=i.product_id||o.side!=i.side||o.size!=i.size||o.reduce_only!=i.reduce_only||
            o.filled<0||o.filled>i.size||(o.terminal==Terminal::Filled&&o.filled!=i.size){
            self.halted=true;return Outcome::IntegrityHalt
        }
        let expected=i.before+if i.side==Direction::Buy{o.filled}else{-o.filled};
        if actual!=expected{return Outcome::Wait}
        if actual.unsigned_abs()>LOTS as u32||(actual!=0&&!protection_verified){self.halted=true;return Outcome::IntegrityHalt}
        let partial=o.filled>0&&o.filled<i.size;
        self.owned=actual;self.pending=None;
        // Partial fills require explicit review; don't silently assume a full lot.
        if partial{self.halted=true;Outcome::PartialHalt}else{Outcome::Reconciled}
    }
}
#[cfg(test)]mod tests{
    use super::*;
    use crate::Quote;
    fn signal()->Signal{
        let q=|bid,ask|Quote{bid,ask,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:1,received_ns:1,sequence:1};
        Signal::new(Asset::Btc,q(50_101_000_000,50_102_000_000),q(50_000_000_000,50_001_000_000),1).unwrap()
    }
    fn pending()->Lane{let mut l=Lane::new(12).unwrap();l.pending=l.plan(signal(),Asset::Btc,"test-1",0);l}
    fn evidence(filled:i32)->OrderEvidence{OrderEvidence{id:"test-1".into(),product_id:12,side:Direction::Buy,size:5,filled,reduce_only:false,terminal:if filled==5{Terminal::Filled}else{Terminal::Cancelled}}}
    #[test]fn ambiguous_write_blocks_new_intents(){
        let mut l=pending();assert_eq!(l.reconcile(None,0,false),Outcome::Wait);
        assert!(l.plan(signal(),Asset::Btc,"test-2",0).is_none());
    }
    #[test]fn terminal_order_and_position_required(){
        let mut l=pending();let o=evidence(5);
        assert_eq!(l.reconcile(Some(&o),0,false),Outcome::Wait);
        assert_eq!(l.reconcile(Some(&o),5,true),Outcome::Reconciled);assert_eq!(l.owned,5);
    }
    #[test]fn unprotected_position_halts(){
        let mut l=pending();assert_eq!(l.reconcile(Some(&evidence(5)),5,false),Outcome::IntegrityHalt);assert!(l.halted);
    }
    #[test]fn partial_and_foreign_order_halt(){
        let mut l=pending();assert_eq!(l.reconcile(Some(&evidence(2)),2,true),Outcome::PartialHalt);assert_eq!(l.owned,2);
        let mut l=pending();let mut o=evidence(5);o.product_id=13;assert_eq!(l.reconcile(Some(&o),5,true),Outcome::IntegrityHalt);
    }
    #[test]fn zero_fill_cancel_reconciles_flat(){
        let mut l=pending();assert_eq!(l.reconcile(Some(&evidence(0)),0,false),Outcome::Reconciled);assert_eq!(l.owned,0);
    }
    #[test]fn durable_intent_cannot_be_reused(){
        let dir=std::env::temp_dir().join(format!("hft-intent-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        std::fs::create_dir(&dir).unwrap();
        let mut l=Lane::new(12).unwrap();let i=l.plan(signal(),Asset::Btc,"test-1",0).unwrap();
        l.persist_intent(i.clone(),&dir).unwrap();
        let mut other=Lane::new(12).unwrap();assert!(other.persist_intent(i,&dir).is_err());
        assert!(l.pending.is_some());std::fs::remove_dir_all(dir).unwrap();
    }
}
