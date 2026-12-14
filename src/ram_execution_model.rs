//! Offline acceptance model for the requested RAM-first execution architecture.
//! No exchange transport, environment flags, credentials, or production wiring.
//! Recovery booleans below are injected mock evidence, not an API verifier.
use crate::leadlag_execution::{Direction,Intent};

#[derive(Clone,Copy,Debug,PartialEq,Eq)]
enum Phase{Sending,JournalDue,VerifyDue}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
enum Response{Acknowledged,Unknown}
#[derive(Debug,PartialEq,Eq)]
enum Stage{RamReserved,PostReturned,JournalWritten,Verified}
struct Pending{intent:Intent,phase:Phase,response:Option<Response>}
#[derive(Default)]
struct Lane{owned:i32,pending:Option<Pending>,last_id:Option<String>,accounting_pending:bool}
#[derive(Default)]
struct Model{lanes:[Lane;2],recovered:bool,events:Vec<Stage>}
impl Model{
    fn recover(&mut self,identity:bool,complete_orders:bool,complete_fills:bool,positions_match:bool,unknown_orders:bool)->bool{
        self.recovered=identity&&complete_orders&&complete_fills&&positions_match&&!unknown_orders&&self.lanes.iter().all(|l|l.pending.is_none());
        self.recovered
    }
    fn reserve(&mut self,lane:usize,i:Intent)->bool{
        let l=&mut self.lanes[lane];
        if !self.recovered||l.pending.is_some()||l.last_id.as_deref()==Some(i.id.as_str())||i.before!=l.owned||i.size<=0{return false}
        if i.reduce_only{
            if i.size!=l.owned.abs()||!((l.owned>0&&i.side==Direction::Sell)||(l.owned<0&&i.side==Direction::Buy)){return false}
        }else if l.owned!=0||l.accounting_pending{return false}
        l.last_id=Some(i.id.clone());l.pending=Some(Pending{intent:i,phase:Phase::Sending,response:None});
        self.events.push(Stage::RamReserved);true
    }
    fn post_returned(&mut self,lane:usize,r:Response)->bool{
        let Some(p)=self.lanes[lane].pending.as_mut()else{return false};
        if p.phase!=Phase::Sending{return false}
        p.response=Some(r);p.phase=Phase::JournalDue;self.events.push(Stage::PostReturned);true
    }
    fn journal_written(&mut self,lane:usize)->bool{
        let Some(p)=self.lanes[lane].pending.as_mut()else{return false};
        if p.phase!=Phase::JournalDue{return false}
        p.phase=Phase::VerifyDue;self.events.push(Stage::JournalWritten);true
    }
    fn reconcile(&mut self,lane:usize,id:&str,filled:i32,actual:i32,terminal:bool,zero_proven:bool)->bool{
        let l=&mut self.lanes[lane];
        let Some(p)=l.pending.as_ref()else{return false};
        if p.phase!=Phase::VerifyDue||p.intent.id!=id||!terminal||filled<0||filled>p.intent.size||(filled==0&&!zero_proven){return false}
        let expected=l.owned+if p.intent.side==Direction::Buy{filled}else{-filled};
        if expected!=actual{return false}
        l.owned=actual;l.pending=None;l.accounting_pending|=filled!=0;self.events.push(Stage::Verified);true
    }
}
fn intent(id:&str,before:i32,side:Direction,size:i32,reduce_only:bool)->Intent{
    Intent{id:id.into(),product_id:12,side,size,reduce_only,before}
}
fn ready()->Model{let mut m=Model::default();assert!(m.recover(true,true,true,true,false));m}
#[test]fn strict_sequential_post_then_journal_and_no_double_send(){
    let mut m=ready();let i=intent("entry",0,Direction::Buy,1,false);
    assert!(m.reserve(0,i.clone()));assert!(!m.reserve(0,i.clone()));
    assert!(!m.journal_written(0));assert!(!m.reconcile(0,"entry",1,1,true,false));
    assert!(m.post_returned(0,Response::Acknowledged));assert!(!m.post_returned(0,Response::Acknowledged));
    assert!(m.journal_written(0));assert!(m.reconcile(0,"entry",1,1,true,false));
    assert_eq!(m.events,vec![Stage::RamReserved,Stage::PostReturned,Stage::JournalWritten,Stage::Verified]);
}
#[test]fn unknown_submission_never_retries_without_exact_terminal_evidence(){
    let mut m=ready();let i=intent("entry",0,Direction::Buy,1,false);
    assert!(m.reserve(0,i.clone()));assert!(m.post_returned(0,Response::Unknown));assert!(m.journal_written(0));
    assert!(!m.reserve(0,intent("retry",0,Direction::Buy,1,false)));
    assert!(!m.reconcile(0,"foreign",0,0,true,true));
    assert!(!m.reconcile(0,"entry",0,0,true,false));
    assert!(m.reconcile(0,"entry",0,0,true,true));assert!(!m.reserve(0,i));
}
#[test]fn exits_do_not_wait_for_accounting_or_other_lane_journal(){
    let mut m=ready();m.lanes[0].owned=1;m.lanes[0].accounting_pending=true;
    assert!(m.reserve(1,intent("other",0,Direction::Buy,1,false)));
    assert!(m.post_returned(1,Response::Unknown));
    assert!(m.reserve(0,intent("exit",1,Direction::Sell,1,true)));
    assert!(!m.reserve(0,intent("duplicate-exit",1,Direction::Sell,1,true)));
}
#[test]fn restarted_owner_requires_complete_recovery_not_just_flat_position(){
    let mut m=Model::default();
    let i=intent("new",0,Direction::Buy,1,false);
    assert!(!m.reserve(0,i.clone()));
    assert!(!m.recover(true,true,false,true,false));assert!(!m.reserve(0,i.clone()));
    assert!(!m.recover(true,true,true,true,true));assert!(!m.reserve(0,i.clone()));
    assert!(!m.recover(true,true,true,false,false));
    assert!(m.recover(true,true,true,true,false));assert!(m.reserve(0,i));
}
