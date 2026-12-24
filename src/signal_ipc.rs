//! Local latest-value market handoff. No order authority, no raw recording.
//! A full mailbox is dropped rather than stalling a market feed. The consumer
//! validates original exchange timestamps and clears data when producers stop.
use crate::{leadlag::{Asset,Signal,Rules,MAX_AGE_NS},demo_order::DemoQuote};
use serde::{Serialize,Deserialize};
use std::{collections::VecDeque,io,path::{Path,PathBuf},os::unix::{net::UnixDatagram,fs::{PermissionsExt,FileTypeExt}},fs::{self,File,OpenOptions}};
const MAX_PACKET:usize=65_536;
const LIVE_EVENT_CAP:usize=128;
pub const DEMO_REFRESH_NS:u64=2_000_000;
const LIVE_REFRESH_NS:u64=5_000_000;
fn due(last:u64,now:u64,changed:bool,interval:u64)->bool{
    changed||last==0||now<last||now-last>=interval
}
const HEARTBEAT_NS:u64=500_000_000;
#[derive(Clone,Copy,Debug,Serialize,Deserialize)]
pub enum Payload{Production([Option<Signal>;2]),Demo([Option<DemoQuote>;2])}
#[derive(Clone,Copy,Debug,Serialize,Deserialize)]
struct PublishedLiveEvent{sequence:u64,published_ns:u64,signal:Option<Signal>}
#[derive(Clone,Debug,Serialize,Deserialize)]
struct Packet{
    sent_ns:u64,payload:Payload,
    #[serde(default)] live_event_epoch:u64,
    #[serde(default)] live_event_sequence:u64,
    #[serde(default)] live_event_base_sequence:u64,
    #[serde(default)] live_events:Vec<PublishedLiveEvent>,
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub struct LiveSignalEvent{pub sequence:u64,pub published_ns:u64,pub received_ns:u64,pub signal:Option<Signal>}
pub struct Publisher{
    socket:UnixDatagram,target:PathBuf,live_target:PathBuf,last_ns:[u64;2],live_last_ns:u64,
    last_rules:[Option<Rules>;2],last_demo:[bool;2],
    live_event_epoch:u64,live_event_sequence:u64,live_event_events:VecDeque<PublishedLiveEvent>,
}
impl Publisher{
    pub fn new(data:&Path)->io::Result<Self>{
        let socket=UnixDatagram::unbound()?;socket.set_nonblocking(true)?;
        Ok(Self{socket,target:data.join("signal-ipc.sock"),live_target:data.join("live-btc-ipc.sock"),last_ns:[0;2],live_last_ns:0,last_rules:[None;2],last_demo:[false;2],
            live_event_epoch:crate::journal::utc_ns()?,live_event_sequence:0,live_event_events:VecDeque::with_capacity(LIVE_EVENT_CAP)})
    }
    fn publish(&mut self,payload:Payload,now:u64,changed:bool,live_transition:bool){
        let i=match payload{Payload::Production(_)=>0,Payload::Demo(_)=>1};
        let demo_due=due(self.last_ns[i],now,changed,DEMO_REFRESH_NS);
        // Production-live refresh falls back to 5ms; signal-action changes
        // are still published immediately.
        let live_due=i==0&&due(self.live_last_ns,now,changed,LIVE_REFRESH_NS);
        if !demo_due&&!live_due{return}
        let Ok(sent_ns)=crate::journal::utc_ns()else{return};
        if demo_due{
            self.last_ns[i]=now;
            if let Ok(v)=serde_json::to_vec(&Packet{sent_ns,payload,live_event_epoch:0,live_event_sequence:0,live_event_base_sequence:0,live_events:Vec::new()}){
                if v.len()<=MAX_PACKET{let _=self.socket.send_to(&v,&self.target);}
            }
        }
        if live_due{
            self.live_last_ns=now;
            if let Payload::Production(s)=payload{
                let signal=s[0];
                if live_transition{
                    if self.live_event_sequence==u64::MAX{
                        self.live_event_epoch=sent_ns;self.live_event_sequence=0;self.live_event_events.clear();
                    }
                    self.live_event_sequence+=1;
                    self.live_event_events.push_back(PublishedLiveEvent{sequence:self.live_event_sequence,published_ns:sent_ns,signal});
                    if self.live_event_events.len()>LIVE_EVENT_CAP{self.live_event_events.pop_front();}
                }
                let btc=Payload::Production([signal,None]);
                let base=self.live_event_events.front().map(|e|e.sequence.saturating_sub(1)).unwrap_or(self.live_event_sequence);
                let live_packet=Packet{sent_ns,payload:btc,live_event_epoch:self.live_event_epoch,
                    live_event_sequence:self.live_event_sequence,live_event_base_sequence:base,
                    live_events:self.live_event_events.iter().copied().collect()};
                if let Ok(v)=serde_json::to_vec(&live_packet){
                    if v.len()<=MAX_PACKET{let _=self.socket.send_to(&v,&self.live_target);}
                }
            }
        }
    }
    pub fn production(&mut self,p:[Option<Signal>;2],now:u64){
        let rules=p.map(|s|s.map(Signal::evaluate));let changed=rules!=self.last_rules;
        let live_transition=rules[0]!=self.last_rules[0];
        self.last_rules=rules;self.publish(Payload::Production(p),now,changed,live_transition);
    }
    pub fn demo(&mut self,d:[Option<DemoQuote>;2],now:u64){
        let valid=d.map(|q|q.is_some());let changed=valid!=self.last_demo;
        self.last_demo=valid;self.publish(Payload::Demo(d),now,changed,false);
    }
}
#[derive(Clone,Copy,Debug)]
pub struct Latest{
    production:[Option<Signal>;2],demo:[Option<DemoQuote>;2],prod_ns:u64,demo_ns:u64,prod_rx_ns:u64,demo_rx_ns:u64,
    live_event_epoch:u64,live_event_base_sequence:u64,live_event_head_sequence:u64,
    live_events:[Option<LiveSignalEvent>;LIVE_EVENT_CAP],
}
impl Default for Latest{
    fn default()->Self{
        Self{production:[None;2],demo:[None;2],prod_ns:0,demo_ns:0,prod_rx_ns:0,demo_rx_ns:0,
            live_event_epoch:0,live_event_base_sequence:0,live_event_head_sequence:0,live_events:[None;LIVE_EVENT_CAP]}
    }
}
impl Latest{
    fn accept(&mut self,p:Packet,now:u64)->bool{
        if p.sent_ns==0||p.sent_ns>now||now-p.sent_ns>HEARTBEAT_NS{return false}
        // Once an event-capable Paper publisher is observed, never downgrade
        // to a legacy latest-value-only publisher after a rollback/restart.
        if self.live_event_epoch!=0&&p.live_event_epoch==0{return false}
        if self.live_event_epoch!=0&&p.live_event_epoch<self.live_event_epoch{return false}
        match p.payload{
            Payload::Production(s)=>{
                let mut accepted=false;
                if p.live_event_epoch!=0&&p.live_event_epoch>self.live_event_epoch{
                    self.live_event_epoch=p.live_event_epoch;
                    self.live_event_base_sequence=p.live_event_base_sequence;
                    self.live_event_head_sequence=0;
                    self.live_events=[None;LIVE_EVENT_CAP];
                    accepted=true;
                }
                if p.sent_ns>=self.prod_ns{
                    self.production=s;self.prod_ns=p.sent_ns;self.prod_rx_ns=now;accepted=true;
                }
                if p.live_event_epoch!=0&&p.live_event_epoch==self.live_event_epoch{
                    self.live_event_base_sequence=self.live_event_base_sequence.max(p.live_event_base_sequence);
                    for event in p.live_events{
                        if event.sequence>self.live_event_head_sequence{
                            let slot=(event.sequence%LIVE_EVENT_CAP as u64)as usize;
                            self.live_events[slot]=Some(LiveSignalEvent{sequence:event.sequence,published_ns:event.published_ns,received_ns:now,signal:event.signal});
                            self.live_event_head_sequence=event.sequence;
                            accepted=true;
                        }
                    }
                    if p.live_event_sequence>self.live_event_head_sequence{
                        self.live_event_head_sequence=p.live_event_sequence;accepted=true;
                    }
                }
                accepted
            }
            Payload::Demo(d) if p.sent_ns>=self.demo_ns=>{self.demo=d;self.demo_ns=p.sent_ns;self.demo_rx_ns=now;true}
            _=>false,
        }
    }
    pub fn live_event_epoch(&self)->u64{self.live_event_epoch}
    pub fn live_event_base_sequence(&self)->u64{self.live_event_base_sequence}
    pub fn live_event_head_sequence(&self)->u64{self.live_event_head_sequence}
    pub fn live_event_after(&self,cursor:u64)->Result<Option<LiveSignalEvent>,()>{
        if cursor<self.live_event_base_sequence{return Err(())}
        let expected=cursor.saturating_add(1);
        if expected>self.live_event_head_sequence{return Ok(None)}
        let slot=(expected%LIVE_EVENT_CAP as u64)as usize;
        match self.live_events[slot]{
            Some(event)if event.sequence==expected=>Ok(Some(event)),
            _=>Err(()),
        }
    }
    pub fn has_live_event_after(&self,cursor:u64)->bool{cursor<self.live_event_head_sequence}

    pub fn signals(&self,now:u64)->[Option<Signal>;2]{
        if self.prod_ns==0||self.prod_ns>now||now-self.prod_ns>HEARTBEAT_NS{return [None;2]}
        [Asset::Btc,Asset::Eth].map(|a|{
            let i=if a==Asset::Btc{0}else{1};let s=self.production[i]?;
            if s.asset!=a{return None}Signal::new(a,s.binance,s.delta,now)
        })
    }
    // Independent BBO-only view for the Demo fill audit; not a risk reference.
    pub(crate) fn demo_bbo(&self,now:u64)->[Option<DemoQuote>;2]{
        if self.demo_ns==0||self.demo_ns>now||now-self.demo_ns>HEARTBEAT_NS{return [None;2]}
        self.demo.map(|d|d.filter(|d|{let q=d.quote;q.bid>0&&q.ask>=q.bid&&q.bid_size>0&&q.ask_size>0&&q.exchange_ns<=q.received_ns&&q.received_ns<=now&&now-q.exchange_ns<=MAX_AGE_NS}))
    }
    pub fn demos(&self,now:u64)->[Option<DemoQuote>;2]{
        if self.demo_ns==0||self.demo_ns>now||now-self.demo_ns>HEARTBEAT_NS{return [None;2]}
        self.demo.map(|d|d.filter(|d|{let q=d.quote;q.bid>0&&q.ask>=q.bid&&q.bid_size>0&&q.ask_size>0&&q.exchange_ns<=q.received_ns&&q.received_ns<=now&&now-q.exchange_ns<=MAX_AGE_NS&&d.mark_micro>0&&d.mark_at<=now&&now-d.mark_at<=MAX_AGE_NS}))
    }
    pub fn ages_ns(&self,now:u64)->[Option<u64>;2]{
        [self.prod_ns,self.demo_ns].map(|t|(t>0&&t<=now).then(||now-t))
    }
    pub fn ages_ms(&self,now:u64)->[Option<u64>;2]{
        self.ages_ns(now).map(|x|x.map(|n|n/1_000_000))
    }
    // Publisher and receiver timestamps use the same host clock. This pair
    // lets the live owner split datagram handoff from owner-loop pickup delay.
    pub fn production_timestamps_ns(&self)->Option<(u64,u64)>{
        (self.prod_ns>0&&self.prod_rx_ns>=self.prod_ns).then_some((self.prod_ns,self.prod_rx_ns))
    }
    // Same-host wall-clock timestamp difference: includes serialization,
    // datagram scheduling and decode, not exchange/network round-trip time.
    pub fn handoff_ns(&self)->[Option<u64>;2]{
        [(self.prod_ns,self.prod_rx_ns),(self.demo_ns,self.demo_rx_ns)].map(|(s,r)|(s>0&&r>=s).then(||r-s))
    }
}
pub struct Receiver{_lock:File,path:PathBuf,task:tokio::task::JoinHandle<()>,pub latest:tokio::sync::watch::Receiver<Latest>}
impl Receiver{
    pub fn bind(data:&Path)->io::Result<Self>{Self::bind_named(data,"signal-ipc")}
    pub fn bind_live_btc(data:&Path)->io::Result<Self>{Self::bind_named(data,"live-btc-ipc")}
    fn bind_named(data:&Path,name:&str)->io::Result<Self>{
        let md=fs::symlink_metadata(data)?;
        if !md.is_dir()||md.permissions().mode()&0o077!=0{return Err(io::Error::other("IPC directory must be private"))}
        let lock=OpenOptions::new().read(true).write(true).create(true).truncate(false).open(data.join(format!("{name}.lock")))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        let path=data.join(format!("{name}.sock"));
        match fs::symlink_metadata(&path){
            Ok(m) if m.file_type().is_socket()=>fs::remove_file(&path)?,
            Ok(_)=>return Err(io::Error::other("unexpected IPC path")),
            Err(e) if e.kind()==io::ErrorKind::NotFound=>{},
            Err(e)=>return Err(e),
        }
        let socket=tokio::net::UnixDatagram::bind(&path)?;
        fs::set_permissions(&path,fs::Permissions::from_mode(0o600))?;
        let (tx,latest)=tokio::sync::watch::channel(Latest::default());
        let task=tokio::spawn(async move{
            let mut buf=[0u8;MAX_PACKET+1];let mut current=Latest::default();
            while let Ok(n)=socket.recv(&mut buf).await{
                if n>MAX_PACKET{continue}
                if let (Ok(p),Ok(now))=(serde_json::from_slice::<Packet>(&buf[..n]),crate::journal::utc_ns()){
                    if current.accept(p,now){tx.send_replace(current);}
                }
            }
            tx.send_replace(Latest::default());
        });
        Ok(Self{_lock:lock,path,task,latest})
    }
}
impl Drop for Receiver{fn drop(&mut self){self.task.abort();let _=fs::remove_file(&self.path);}}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn demo_cadence_is_independent_and_live_refresh_is_five_ms(){
        let t=10_000_000_000;
        assert!(!due(t,t+DEMO_REFRESH_NS-1,false,DEMO_REFRESH_NS));
        assert!(due(t,t+DEMO_REFRESH_NS,false,DEMO_REFRESH_NS));
        assert!(!due(t,t+LIVE_REFRESH_NS-1,false,LIVE_REFRESH_NS));
        assert!(due(t,t+LIVE_REFRESH_NS,false,LIVE_REFRESH_NS));
        assert!(due(t,t+1,true,LIVE_REFRESH_NS));
        assert!(due(t,t-1,false,DEMO_REFRESH_NS));
        let mut latest=Latest::default();
        assert!(latest.accept(Packet{sent_ns:t,payload:Payload::Demo([None;2]),live_event_epoch:0,live_event_sequence:0,live_event_base_sequence:0,live_events:Vec::new()},t+137));
        assert_eq!(latest.handoff_ns(),[None,Some(137)]);
        assert_eq!(latest.ages_ns(t+251),[None,Some(251)]);
    }
    #[test]fn demo_bbo_without_mark_is_audit_only(){
        let t=10_000_000_000;
        let q=crate::Quote{bid:100,ask:101,bid_size:1,ask_size:1,exchange_ns:t,received_ns:t,sequence:1};
        let d=DemoQuote{quote:q,mark_micro:0,mark_at:0};
        let mut latest=Latest::default();
        assert!(latest.accept(Packet{sent_ns:t,payload:Payload::Demo([Some(d),None]),live_event_epoch:0,live_event_sequence:0,live_event_base_sequence:0,live_events:Vec::new()},t));
        assert!(latest.demo_bbo(t)[0].is_some());
        assert!(latest.demos(t)[0].is_none());
        assert!(latest.demo_bbo(t+HEARTBEAT_NS+1)[0].is_none());
    }
    #[tokio::test]async fn live_and_demo_receive_same_btc_signal_on_separate_sockets(){
        let d=std::env::temp_dir().join(format!("hft-live-ipc-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        fs::create_dir(&d).unwrap();fs::set_permissions(&d,fs::Permissions::from_mode(0o700)).unwrap();
        let mut demo=Receiver::bind(&d).unwrap();let mut live=Receiver::bind_live_btc(&d).unwrap();
        assert!(Receiver::bind_live_btc(&d).is_err());
        let mut tx=Publisher::new(&d).unwrap();let t=crate::journal::utc_ns().unwrap();
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:1,ask_size:1,exchange_ns:t,received_ns:t,sequence:1};
        let b=crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q};
        let btc=Signal::new(Asset::Btc,b,q,t).unwrap();let eth=Signal::new(Asset::Eth,b,q,t).unwrap();
        tx.production([Some(btc),Some(eth)],t);
        for rx in [&mut demo,&mut live]{tokio::time::timeout(std::time::Duration::from_secs(1),rx.latest.changed()).await.unwrap().unwrap();}
        assert_eq!(demo.latest.borrow().signals(crate::journal::utc_ns().unwrap()),[Some(btc),Some(eth)]);
        assert_eq!(live.latest.borrow().signals(crate::journal::utc_ns().unwrap()),[Some(btc),None]);
        tx.production([None;2],crate::journal::utc_ns().unwrap());
        tokio::time::timeout(std::time::Duration::from_secs(1),live.latest.changed()).await.unwrap().unwrap();
        assert_eq!(live.latest.borrow().signals(crate::journal::utc_ns().unwrap()),[None;2]);
        drop(live);drop(demo);fs::remove_dir_all(d).unwrap();
    }
    #[tokio::test]async fn live_event_history_preserves_rapid_signal_transitions(){
        let d=std::env::temp_dir().join(format!("hft-live-events-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        fs::create_dir(&d).unwrap();fs::set_permissions(&d,fs::Permissions::from_mode(0o700)).unwrap();
        let mut rx=Receiver::bind_live_btc(&d).unwrap();
        let mut tx=Publisher::new(&d).unwrap();let t=crate::journal::utc_ns().unwrap();
        let delta=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:1,ask_size:1,exchange_ns:t,received_ns:t,sequence:1};
        let long_binance=crate::Quote{bid:50_200_000_000,ask:50_201_000_000,bid_size:1,ask_size:1,exchange_ns:t,received_ns:t,sequence:2};
        let hold_binance=crate::Quote{bid:delta.bid,ask:delta.ask,bid_size:1,ask_size:1,exchange_ns:t+1,received_ns:t+1,sequence:3};
        let long=Signal::new(Asset::Btc,long_binance,delta,t).unwrap();
        let hold=Signal::new(Asset::Btc,hold_binance,delta,t+1).unwrap();
        assert_eq!(long.evaluate().flat,crate::leadlag::Action::OpenLong);
        assert_eq!(hold.evaluate().flat,crate::leadlag::Action::Hold);
        tx.production([Some(long),None],t);
        tx.production([Some(hold),None],t+1);
        tokio::time::timeout(std::time::Duration::from_secs(1),async{
            loop{
                if rx.latest.borrow().live_event_head_sequence()==2{break}
                rx.latest.changed().await.unwrap();
            }
        }).await.unwrap();
        let latest=*rx.latest.borrow();
        assert_eq!(latest.live_event_head_sequence(),2);
        assert_eq!(latest.live_event_base_sequence(),0);
        let first=latest.live_event_after(0).unwrap().unwrap();
        let second=latest.live_event_after(1).unwrap().unwrap();
        assert_eq!(first.signal.unwrap().trace_id(),long.trace_id());
        assert_eq!(second.signal.unwrap().trace_id(),hold.trace_id());
        assert!(matches!(latest.live_event_after(2),Ok(None)));
        drop(rx);fs::remove_dir_all(d).unwrap();
    }
    #[test]fn legacy_publisher_cannot_downgrade_a_ready_paper_event_channel(){
        let t=10_000_000_000u64;
        let q=crate::Quote{bid:100,ask:101,bid_size:1,ask_size:1,exchange_ns:t,received_ns:t,sequence:1};
        let signal=Signal::new(Asset::Btc,q,q,t).unwrap();
        let mut latest=Latest::default();
        let event=PublishedLiveEvent{sequence:1,published_ns:t,signal:Some(signal)};
        let paper_packet=Packet{sent_ns:t,payload:Payload::Production([Some(signal),None]),live_event_epoch:7,
            live_event_sequence:1,live_event_base_sequence:0,live_events:vec![event]};
        assert!(latest.accept(paper_packet,t+1));
        let legacy_packet=Packet{sent_ns:t+2,payload:Payload::Production([Some(signal),None]),
            live_event_epoch:0,live_event_sequence:0,live_event_base_sequence:0,live_events:Vec::new()};
        assert!(!latest.accept(legacy_packet,t+3));
        assert_eq!(latest.live_event_epoch(),7);
        assert_eq!(latest.live_event_head_sequence(),1);
        assert!(latest.live_event_after(1).unwrap().is_none());
    }
    #[test]fn live_event_sequence_gap_is_reported_instead_of_silently_skipped(){
        let t=10_000_000_000;
        let q=crate::Quote{bid:100,ask:101,bid_size:1,ask_size:1,exchange_ns:t,received_ns:t,sequence:1};
        let signal=Signal::new(Asset::Btc,q,q,t).unwrap();
        let mut latest=Latest::default();
        let event=PublishedLiveEvent{sequence:2,published_ns:t,signal:Some(signal)};
        let packet=Packet{sent_ns:t,payload:Payload::Production([Some(signal),None]),live_event_epoch:7,
            live_event_sequence:2,live_event_base_sequence:1,live_events:vec![event]};
        assert!(latest.accept(packet,t+1));
        assert!(latest.live_event_after(0).is_err());
        assert_eq!(latest.live_event_after(1).unwrap().unwrap().sequence,2);
    }
    #[tokio::test]async fn socket_delivers_signal_and_gap_without_disk_snapshot(){
        let d=std::env::temp_dir().join(format!("hft-ipc-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        fs::create_dir(&d).unwrap();fs::set_permissions(&d,fs::Permissions::from_mode(0o700)).unwrap();
        let mut rx=Receiver::bind(&d).unwrap();assert!(Receiver::bind(&d).is_err());
        let mut tx=Publisher::new(&d).unwrap();let t=crate::journal::utc_ns().unwrap();
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:1,ask_size:1,exchange_ns:t,received_ns:t,sequence:1};
        let b=crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q};
        let s=Signal::new(Asset::Btc,b,q,t).unwrap();
        tx.production([Some(s),None],t);
        tokio::time::timeout(std::time::Duration::from_secs(1),rx.latest.changed()).await.unwrap().unwrap();
        assert_eq!(rx.latest.borrow().signals(crate::journal::utc_ns().unwrap())[0],Some(s));
        let sent=rx.latest.borrow().prod_ns;
        assert!(rx.latest.borrow().signals(sent+HEARTBEAT_NS+1)[0].is_none());
        tx.production([None;2],crate::journal::utc_ns().unwrap());
        tokio::time::timeout(std::time::Duration::from_secs(1),rx.latest.changed()).await.unwrap().unwrap();
        assert!(rx.latest.borrow().signals(crate::journal::utc_ns().unwrap())[0].is_none());
        drop(rx);fs::remove_dir_all(d).unwrap();
    }
}
