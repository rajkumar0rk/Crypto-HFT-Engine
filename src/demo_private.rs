//! Demo private account notification stream. Notifications only wake the owner;
//! REST remains authoritative for identity, position, protection and receipts.
use crate::execution::{sign,TESTNET};
use futures_util::{SinkExt,StreamExt};
use serde_json::{json,Value};
use std::time::{Duration,Instant};
use tokio::sync::watch;
use tokio_tungstenite::{connect_async_with_config,tungstenite::{Message,protocol::WebSocketConfig}};
pub const ENDPOINT:&str="wss://socket-ind.testnet.deltaex.org";
#[derive(Clone,Copy,Default,Debug)]
pub struct Status{
    pub authenticated:bool,pub order_snapshots:[bool;2],pub position_snapshot:bool,
    pub notifications:u64,pub gaps:u64,pub reconnects:u64,
}
impl Status{pub fn ready(&self)->bool{self.authenticated&&self.order_snapshots==[true;2]&&self.position_snapshot}}
fn auth(key:&str,secret:&str,ts:u64)->Value{
    json!({"type":"key-auth","payload":{"api-key":key,"timestamp":ts,"signature":sign(secret.as_bytes(),"GET",&ts.to_string(),"/live","","")}})
}
fn subscription()->Value{
    json!({"type":"subscribe","payload":{"channels":[{"name":"orders","symbols":["BTCUSD","ETHUSD"]},{"name":"positions","symbols":["BTCUSD","ETHUSD"]},{"name":"margins"},{"name":"v2/user_trades","symbols":["BTCUSD","ETHUSD"]}]}})
}
fn idx(s:&str)->Option<usize>{match s{"BTCUSD"=>Some(0),"ETHUSD"=>Some(1),_=>None}}
fn num(v:&Value)->Option<u64>{v.as_u64().or_else(||v.as_str()?.parse().ok())}
#[derive(Default)]
struct Tracker{status:Status,orders:[Option<u64>;2],fills:[Option<u64>;2]}
impl Tracker{
    fn ingest(&mut self,v:&Value,account:u64)->bool{
        let kind=v["type"].as_str().unwrap_or("");
        let snapshot=v["action"]=="snapshot";
        if !self.status.authenticated{return false}
        if kind=="positions"&&snapshot{
            if v["success"]!=true||!v["result"].as_array().is_some_and(|rows|rows.iter().all(|r|num(&r["user_id"])==Some(account))){return false}
            self.status.position_snapshot=true;
        }else if kind=="orders"{
            let Some(i)=v["symbol"].as_str().and_then(idx)else{return false};
            if snapshot{
                if v["success"]!=true||!v["result"].as_array().is_some_and(|rows|rows.iter().all(|r|num(&r["user_id"])==Some(account))){return false}
                let Some(seq)=num(&v["meta"]["seq_no"])else{return false};
                self.orders[i]=Some(seq);self.status.order_snapshots[i]=true;
            }else{
                let Some(seq)=num(&v["seq_no"])else{return false};
                if self.orders[i].and_then(|n|n.checked_add(1))!=Some(seq){return false}
                self.orders[i]=Some(seq);
            }
        }else if kind=="v2/user_trades"{
            if num(&v["u"])!=Some(account){return false}
            let Some(i)=v["sy"].as_str().and_then(idx)else{return false};
            let Some(seq)=num(&v["se"])else{return false};
            if self.fills[i].is_some()&&self.fills[i].and_then(|n|n.checked_add(1))!=Some(seq){return false}
            self.fills[i]=Some(seq);
        }else if kind=="margins"{
            if num(&v["user_id"])!=Some(account){return false}
        }else if kind!="positions"{return true}
        self.status.notifications=self.status.notifications.saturating_add(1);
        true
    }
}
pub fn start(account:u64)->watch::Receiver<Status>{
    let (tx,rx)=watch::channel(Status::default());
    tokio::spawn(async move{
        if std::env::var("DELTA_BASE_URL").as_deref()!=Ok(TESTNET){return}
        let (Ok(key),Ok(secret))=(std::env::var("DELTA_DEMO_API_KEY"),std::env::var("DELTA_DEMO_API_SECRET"))else{return};
        if key.is_empty()||secret.is_empty(){return}
        let mut total=Status::default();let mut backoff=5;
        loop{
            if tx.is_closed(){return}
            total.authenticated=false;total.order_snapshots=[false;2];total.position_snapshot=false;
            total.reconnects=total.reconnects.saturating_add(1);
            let _=tx.send(total);
            let cfg=WebSocketConfig::default().max_message_size(Some(512*1024)).max_frame_size(Some(512*1024));
            let opened=tokio::time::timeout(Duration::from_secs(10),connect_async_with_config(ENDPOINT,Some(cfg),true)).await;
            if let Ok(Ok((mut ws,_)))=opened{
                let ts=crate::status::unix_ms()/1000;
                if matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Text(auth(&key,&secret,ts).to_string().into()))).await,Ok(Ok(()))){
                    let mut tracker=Tracker{status:total,..Default::default()};
                    let mut tick=tokio::time::interval(Duration::from_secs(5));let mut seen=Instant::now();let mut ping=Instant::now();let connected=Instant::now();
                    loop{
                        tokio::select!{
                            _=tx.closed()=>return,
                            msg=ws.next()=>match msg{
                                Some(Ok(Message::Text(raw)))=>{
                                    seen=Instant::now();
                                    let Ok(v)=serde_json::from_str::<Value>(&raw)else{break};
                                    if v["type"]=="key-auth"{
                                        if tracker.status.authenticated||v["success"]!=true||v["status_code"]!=200{break}
                                        if !matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Text(subscription().to_string().into()))).await,Ok(Ok(()))){break}
                                        tracker.status.authenticated=true;backoff=5;
                                    }else if !tracker.ingest(&v,account){
                                        if tracker.status.authenticated{tracker.status.gaps=tracker.status.gaps.saturating_add(1);total=tracker.status;break}
                                        continue
                                    }
                                    let next=tracker.status;
                                    if next.authenticated!=total.authenticated||next.notifications!=total.notifications||next.gaps!=total.gaps{total=next;let _=tx.send(total);}
                                },
                                Some(Ok(Message::Ping(p)))=>{seen=Instant::now();if !matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Pong(p))).await,Ok(Ok(()))){break}},
                                Some(Ok(Message::Pong(_)))=>{seen=Instant::now();},
                                Some(Ok(Message::Close(_)))|Some(Err(_))|None=>break,
                                _=>{}
                            },
                            _=tick.tick()=>{
                                if seen.elapsed()>Duration::from_secs(30)||(!tracker.status.ready()&&connected.elapsed()>Duration::from_secs(20)){break}
                                if ping.elapsed()>Duration::from_secs(10){
                                    if !matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Ping(Vec::new().into()))).await,Ok(Ok(()))){break}
                                    ping=Instant::now();
                                }
                            }
                        }
                    }
                }
            }
            total.authenticated=false;total.order_snapshots=[false;2];total.position_snapshot=false;let _=tx.send(total);
            tokio::time::sleep(Duration::from_secs(backoff)).await;backoff=(backoff*2).min(300);
        }
    });
    rx
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn auth_and_sequences(){
        let a=auth("key","secret",123);
        assert_eq!(a["type"],"key-auth");assert_eq!(a["payload"]["timestamp"],123);
        assert_eq!(a["payload"]["signature"],sign(b"secret","GET","123","/live","",""));
        let mut t=Tracker::default();t.status.authenticated=true;
        assert!(t.ingest(&json!({"type":"positions","action":"snapshot","success":true,"result":[]}),42));
        for s in ["BTCUSD","ETHUSD"]{assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"symbol":s,"meta":{"seq_no":7},"result":[]}),42));}
        assert!(t.status.ready());
        assert!(t.ingest(&json!({"type":"orders","action":"update","symbol":"BTCUSD","seq_no":8}),42));
        assert!(!t.ingest(&json!({"type":"orders","action":"update","symbol":"BTCUSD","seq_no":10}),42));
        assert!(!t.ingest(&json!({"type":"margins","user_id":43}),42));
    }
}
