//! Local latest-value market handoff. No order authority, no raw recording.
//! A full mailbox is dropped rather than stalling a market feed. The consumer
//! validates original exchange timestamps and clears data when producers stop.
use crate::{leadlag::{Asset,Signal,Rules,MAX_AGE_NS},demo_order::DemoQuote};
use serde::{Serialize,Deserialize};
use std::{io,path::{Path,PathBuf},os::unix::{net::UnixDatagram,fs::{PermissionsExt,FileTypeExt}},fs::{self,File,OpenOptions}};
const MAX_PACKET:usize=4096;
pub const DEMO_REFRESH_NS:u64=2_000_000;
const LIVE_REFRESH_NS:u64=5_000_000;
fn due(last:u64,now:u64,changed:bool,interval:u64)->bool{
    changed||last==0||now<last||now-last>=interval
}
const HEARTBEAT_NS:u64=500_000_000;
#[derive(Clone,Copy,Debug,Serialize,Deserialize)]
pub enum Payload{Production([Option<Signal>;2]),Demo([Option<DemoQuote>;2])}
#[derive(Clone,Copy,Debug,Serialize,Deserialize)]
struct Packet{sent_ns:u64,payload:Payload}
pub struct Publisher{socket:UnixDatagram,target:PathBuf,live_target:PathBuf,last_ns:[u64;2],live_last_ns:u64,last_rules:[Option<Rules>;2],last_demo:[bool;2]}
impl Publisher{
    pub fn new(data:&Path)->io::Result<Self>{
        let socket=UnixDatagram::unbound()?;socket.set_nonblocking(true)?;
        Ok(Self{socket,target:data.join("signal-ipc.sock"),live_target:data.join("live-btc-ipc.sock"),last_ns:[0;2],live_last_ns:0,last_rules:[None;2],last_demo:[false;2]})
    }
    fn publish(&mut self,payload:Payload,now:u64,changed:bool){
        let i=match payload{Payload::Production(_)=>0,Payload::Demo(_)=>1};
        let demo_due=due(self.last_ns[i],now,changed,DEMO_REFRESH_NS);
        // Production-live refresh falls back to 5ms; signal-action changes
        // are still published immediately.
        let live_due=i==0&&due(self.live_last_ns,now,changed,LIVE_REFRESH_NS);
        if !demo_due&&!live_due{return}
        let Ok(sent_ns)=crate::journal::utc_ns()else{return};
        if demo_due{
            self.last_ns[i]=now;
            if let Ok(v)=serde_json::to_vec(&Packet{sent_ns,payload}){
                if v.len()<=MAX_PACKET{let _=self.socket.send_to(&v,&self.target);}
            }
        }
        if live_due{
            self.live_last_ns=now;
            if let Payload::Production(s)=payload{
                let btc=Payload::Production([s[0],None]);
                if let Ok(v)=serde_json::to_vec(&Packet{sent_ns,payload:btc}){
                    if v.len()<=MAX_PACKET{let _=self.socket.send_to(&v,&self.live_target);}
                }
            }
        }
    }
    pub fn production(&mut self,p:[Option<Signal>;2],now:u64){
        let rules=p.map(|s|s.map(Signal::evaluate));let changed=rules!=self.last_rules;
        self.last_rules=rules;self.publish(Payload::Production(p),now,changed);
    }
    pub fn demo(&mut self,d:[Option<DemoQuote>;2],now:u64){
        let valid=d.map(|q|q.is_some());let changed=valid!=self.last_demo;
        self.last_demo=valid;self.publish(Payload::Demo(d),now,changed);
    }
}
#[derive(Clone,Copy,Default,Debug)]
pub struct Latest{production:[Option<Signal>;2],demo:[Option<DemoQuote>;2],prod_ns:u64,demo_ns:u64,prod_rx_ns:u64,demo_rx_ns:u64}
impl Latest{
    fn accept(&mut self,p:Packet,now:u64)->bool{
        if p.sent_ns==0||p.sent_ns>now||now-p.sent_ns>HEARTBEAT_NS{return false}
        match p.payload{
            Payload::Production(s) if p.sent_ns>=self.prod_ns=>{self.production=s;self.prod_ns=p.sent_ns;self.prod_rx_ns=now;}
            Payload::Demo(d) if p.sent_ns>=self.demo_ns=>{self.demo=d;self.demo_ns=p.sent_ns;self.demo_rx_ns=now;}
            _=>return false,
        }
        true
    }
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
        assert!(latest.accept(Packet{sent_ns:t,payload:Payload::Demo([None;2])},t+137));
        assert_eq!(latest.handoff_ns(),[None,Some(137)]);
        assert_eq!(latest.ages_ns(t+251),[None,Some(251)]);
    }
    #[test]fn demo_bbo_without_mark_is_audit_only(){
        let t=10_000_000_000;
        let q=crate::Quote{bid:100,ask:101,bid_size:1,ask_size:1,exchange_ns:t,received_ns:t,sequence:1};
        let d=DemoQuote{quote:q,mark_micro:0,mark_at:0};
        let mut latest=Latest::default();
        assert!(latest.accept(Packet{sent_ns:t,payload:Payload::Demo([Some(d),None])},t));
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
