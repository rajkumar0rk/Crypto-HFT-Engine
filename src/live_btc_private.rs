//! Production private-channel notifications for the Live BTC owner.
//! WebSocket events are wake-up hints only. REST order/fill/position and
//! protection reconciliation remains authoritative before state transitions.
use crate::execution::sign;
use futures_util::{SinkExt,StreamExt};
use serde_json::{json,Value};
use std::{sync::Arc,time::{Duration,Instant}};
use tokio::sync::{watch,Notify};
use tokio_tungstenite::{connect_async_with_config,tungstenite::{Message,protocol::WebSocketConfig}};

pub const ENDPOINT:&str="wss://socket.india.delta.exchange";

#[derive(Clone,Copy,Debug,Default,serde::Serialize)]
pub struct Status{
    pub authenticated:bool,
    pub orders_subscribed:bool,
    pub user_trades_subscribed:bool,
    pub heartbeats:u64,
    pub order_events:u64,
    pub user_trade_events:u64,
    pub sequence_gaps:u64,
    pub ignored_events:u64,
    pub last_ignored_event:&'static str,
    pub reconnects:u64,
    pub disconnects:u64,
    pub heartbeat_timeouts:u64,
    pub connected_at_ms:u64,
    pub heartbeat_at_ms:u64,
    pub last_order_event_ns:u64,
    pub last_user_trade_ns:u64,
    pub diagnostic:&'static str,
}
impl Status{
    pub fn ready(&self,now_ms:u64)->bool{
        self.authenticated&&self.orders_subscribed&&self.user_trades_subscribed&&
        self.heartbeat_at_ms>0&&self.heartbeat_at_ms<=now_ms&&now_ms-self.heartbeat_at_ms<=35_000
    }
    pub fn report(&self,now_ms:u64)->Value{
        json!({
            "endpoint":"delta_india_production_private",
            "authenticated":self.authenticated,
            "orders_subscribed":self.orders_subscribed,
            "user_trades_subscribed":self.user_trades_subscribed,
            "ready":self.ready(now_ms),
            "heartbeats":self.heartbeats,
            "order_events":self.order_events,
            "user_trade_events":self.user_trade_events,
            "sequence_gaps":self.sequence_gaps,
            "ignored_events":self.ignored_events,
            "last_ignored_event":self.last_ignored_event,
            "reconnects":self.reconnects,
            "disconnects":self.disconnects,
            "heartbeat_timeouts":self.heartbeat_timeouts,
            "connected_at_ms":self.connected_at_ms,
            "heartbeat_at_ms":self.heartbeat_at_ms,
            "last_order_event_ns":self.last_order_event_ns,
            "last_user_trade_ns":self.last_user_trade_ns,
            "diagnostic":self.diagnostic,
            "events_are_hints_only":true,
            "rest_reconciliation_authoritative":true
        })
    }
}

fn auth(key:&str,secret:&str,ts:u64)->Value{
    json!({"type":"key-auth","payload":{
        "api-key":key,"timestamp":ts,
        "signature":sign(secret.as_bytes(),"GET",&ts.to_string(),"/live","","")
    }})
}
fn num(v:&Value)->Option<u64>{v.as_u64().or_else(||v.as_str()?.parse().ok())}
fn sub_requests()->[Value;3]{
    [
        json!({"type":"subscribe","payload":{"channels":[{"name":"orders","symbols":["BTCUSD"]}]}}),
        json!({"type":"subscribe","payload":{"channels":[{"name":"v2/user_trades","symbols":["BTCUSD"]}]}}),
        json!({"type":"enable_heartbeat"})
    ]
}
#[derive(Default)]
struct Tracker{
    status:Status,
    account:u64,
    product_id:u64,
    last_trade_seq:Option<u64>,
}
impl Tracker{
    fn subscription_ack(&mut self,v:&Value)->bool{
        let Some(channels)=v["channels"].as_array() else{return false};
        for c in channels{
            if !c["error"].is_null(){self.status.diagnostic="subscription_rejected";return false}
            let Some(name)=c["name"].as_str() else{self.status.diagnostic="subscription_ack_invalid";return false};
            let symbols=c["symbols"].as_array();
            let has_btc=symbols.is_some_and(|xs|xs.iter().any(|x|x.as_str()==Some("BTCUSD")));
            match name{
                "orders" if has_btc=>self.status.orders_subscribed=true,
                "v2/user_trades" if has_btc=>self.status.user_trades_subscribed=true,
                _=>{}
            }
        }
        true
    }
    fn order_matches(&self,v:&Value)->bool{
        if num(&v["user_id"]).is_some_and(|id|id!=self.account){return false}
        let product=num(&v["product_id"]);
        let symbols=["symbol","product_symbol","sy"].iter()
            .filter_map(|k|v.get(*k).and_then(Value::as_str)).collect::<Vec<_>>();
        if product.is_some_and(|id|id!=self.product_id)||
            symbols.iter().any(|symbol|*symbol!="BTCUSD"){return false}
        product==Some(self.product_id)||symbols.iter().any(|symbol|*symbol=="BTCUSD")
    }
    fn ingest(&mut self,v:&Value,wake:&Notify)->bool{
        match v["type"].as_str(){
            Some("heartbeat")=>{
                self.status.heartbeats=self.status.heartbeats.saturating_add(1);
                self.status.heartbeat_at_ms=crate::status::unix_ms();
                self.status.diagnostic="connected";
                true
            },
            Some("subscriptions")=>self.subscription_ack(v),
            Some("orders")=>{
                if !self.order_matches(v){
                    self.status.ignored_events=self.status.ignored_events.saturating_add(1);
                    self.status.last_ignored_event="order_event_identity_mismatch";
                    self.status.diagnostic="ignored_non_btc_or_foreign_order_event";
                    return true
                }
                self.status.order_events=self.status.order_events.saturating_add(1);
                self.status.last_order_event_ns=crate::journal::utc_ns().unwrap_or_default();
                self.status.diagnostic="order_event_wakeup";
                wake.notify_one();
                true
            },
            Some("v2/user_trades")=>{
                if num(&v["u"])!=Some(self.account)||v["sy"].as_str()!=Some("BTCUSD"){
                    self.status.ignored_events=self.status.ignored_events.saturating_add(1);
                    self.status.last_ignored_event="user_trade_identity_mismatch";
                    self.status.diagnostic="ignored_non_btc_or_foreign_user_trade";
                    return true
                }
                let Some(seq)=num(&v["se"]) else{
                    self.status.ignored_events=self.status.ignored_events.saturating_add(1);
                    self.status.last_ignored_event="user_trade_sequence_missing";
                    self.status.diagnostic="ignored_user_trade_without_sequence";
                    return true
                };
                if let Some(previous)=self.last_trade_seq{
                    if seq<=previous{return true}
                    if previous.checked_add(1)!=Some(seq){
                        self.status.sequence_gaps=self.status.sequence_gaps.saturating_add(1);
                        self.status.diagnostic="user_trade_sequence_gap_wakeup_only";
                    }
                }
                self.last_trade_seq=Some(seq);
                self.status.user_trade_events=self.status.user_trade_events.saturating_add(1);
                self.status.last_user_trade_ns=crate::journal::utc_ns().unwrap_or_default();
                if self.status.diagnostic=="connected"{self.status.diagnostic="user_trade_wakeup"}
                wake.notify_one();
                true
            },
            _=>true
        }
    }
}

pub fn start(account:u64,product_id:u64,wake:Arc<Notify>)->watch::Receiver<Status>{
    let (tx,rx)=watch::channel(Status::default());
    tokio::spawn(async move{
        if account==0||product_id==0{return}
        let (Ok(key),Ok(secret))=(std::env::var("HFT_LIVE_API_KEY"),std::env::var("HFT_LIVE_API_SECRET"))else{return};
        if key.is_empty()||secret.is_empty(){return}
        let mut total=Status{diagnostic:"connecting",..Status::default()};
        let mut backoff=5u64;
        loop{
            if tx.is_closed(){return}
            total.authenticated=false;
            total.orders_subscribed=false;
            total.user_trades_subscribed=false;
            total.heartbeat_at_ms=0;
            total.reconnects=total.reconnects.saturating_add(1);
            total.diagnostic="connecting";
            let _=tx.send(total);
            let cfg=WebSocketConfig::default().max_message_size(Some(256*1024)).max_frame_size(Some(256*1024));
            let opened=tokio::time::timeout(Duration::from_secs(10),connect_async_with_config(ENDPOINT,Some(cfg),true)).await;
            if let Ok(Ok((mut ws,_)))=opened{
                let ts=crate::status::unix_ms()/1000;
                if matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Text(auth(&key,&secret,ts).to_string().into()))).await,Ok(Ok(()))){
                    let mut tracker=Tracker{status:total,account,product_id,..Tracker::default()};
                    let mut heartbeat=Instant::now();
                    let connected=Instant::now();
                    let mut tick=tokio::time::interval(Duration::from_secs(5));
                    loop{
                        tokio::select!{
                            _=tx.closed()=>return,
                            msg=ws.next()=>match msg{
                                Some(Ok(Message::Text(raw)))=>{
                                    let Ok(v)=serde_json::from_str::<Value>(&raw)else{
                                        total=tracker.status;total.diagnostic="invalid_json";break
                                    };
                                    if v["type"]=="key-auth"{
                                        if tracker.status.authenticated||v["success"]!=true||v["status_code"]!=200{
                                            total=tracker.status;total.diagnostic="authentication_rejected";break
                                        }
                                        tracker.status.authenticated=true;
                                        tracker.status.connected_at_ms=crate::status::unix_ms();
                                        tracker.status.diagnostic="awaiting_subscriptions";
                                        let mut sent=true;
                                        for request in sub_requests(){
                                            if !matches!(
                                                tokio::time::timeout(
                                                    Duration::from_secs(5),
                                                    ws.send(Message::Text(request.to_string().into()))
                                                ).await,
                                                Ok(Ok(()))
                                            ){sent=false;break}
                                        }
                                        if !sent{total=tracker.status;total.diagnostic="subscription_send_failed";break}
                                    }else if !tracker.ingest(&v,&wake){
                                        // Preserve the validator-specific reason (for example,
                                        // a rejected subscription acknowledgement) for diagnosis.
                                        total=tracker.status;
                                        if total.diagnostic.is_empty(){total.diagnostic="private_event_validation_failed";}
                                        break
                                    }
                                    if v["type"]=="heartbeat"{heartbeat=Instant::now()}
                                    total=tracker.status;
                                    let _=tx.send(total);
                                },
                                Some(Ok(Message::Ping(p)))=>{
                                    if !matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Pong(p))).await,Ok(Ok(()))){total=tracker.status;total.diagnostic="pong_send_failed";break}
                                },
                                Some(Ok(Message::Pong(_)))=>{},
                                Some(Ok(Message::Close(_)))|Some(Err(_))|None=>{
                                    total=tracker.status;total.diagnostic="socket_closed";break
                                },
                                _=>{}
                            },
                            _=tick.tick()=>{
                                if heartbeat.elapsed()>Duration::from_secs(35){
                                    total=tracker.status;total.heartbeat_timeouts=total.heartbeat_timeouts.saturating_add(1);
                                    total.diagnostic="heartbeat_timeout";break
                                }
                                if connected.elapsed()>=Duration::from_secs(60){backoff=5;}
                                if connected.elapsed()>Duration::from_secs(20)&&
                                    !(tracker.status.orders_subscribed&&tracker.status.user_trades_subscribed){
                                    total=tracker.status;total.diagnostic="subscription_ack_timeout";break
                                }
                            }
                        }
                    }
                }
            }
            total.disconnects=total.disconnects.saturating_add(1);
            total.authenticated=false;
            total.orders_subscribed=false;
            total.user_trades_subscribed=false;
            total.heartbeat_at_ms=0;
            let _=tx.send(total);
            tokio::time::sleep(Duration::from_secs(backoff)).await;
            backoff=(backoff*2).min(300);
        }
    });
    rx
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn production_endpoint_and_auth_are_not_demo(){
        assert_eq!(ENDPOINT,"wss://socket.india.delta.exchange");
        let a=auth("key","secret",123);
        assert_eq!(a["type"],"key-auth");
        assert_eq!(a["payload"]["signature"],sign(b"secret","GET","123","/live","",""));
    }
    #[test]
    fn subscriptions_are_btc_only_and_use_low_latency_user_trades(){
        let requests=sub_requests();
        assert_eq!(requests[0]["payload"]["channels"][0]["name"],"orders");
        assert_eq!(requests[1]["payload"]["channels"][0]["name"],"v2/user_trades");
        for request in &requests[..2]{
            assert_eq!(request["payload"]["channels"][0]["symbols"],json!(["BTCUSD"]));
        }
    }
    #[test]
    fn user_trade_event_wakes_but_does_not_confirm_fill(){
        let mut t=Tracker{status:Status{authenticated:true,..Status::default()},account:7,product_id:27,last_trade_seq:None};
        let wake=Notify::new();
        assert!(t.ingest(&json!({"type":"v2/user_trades","u":7,"sy":"BTCUSD","se":10}),&wake));
        assert_eq!(t.status.user_trade_events,1);
        assert_eq!(t.status.last_user_trade_ns>0,true);
        assert!(t.ingest(&json!({"type":"v2/user_trades","u":7,"sy":"BTCUSD","se":12}),&wake));
        assert_eq!(t.status.sequence_gaps,1);
        assert!(t.ingest(&json!({"type":"v2/user_trades","u":8,"sy":"BTCUSD","se":13}),&wake));
        assert!(t.ingest(&json!({"type":"v2/user_trades","u":7,"sy":"ETHUSD","se":14}),&wake));
        assert_eq!(t.status.ignored_events,2);
        assert_eq!(t.status.user_trade_events,2);
        assert_eq!(t.status.last_ignored_event,"user_trade_identity_mismatch");
    }
    #[test]
    fn ignored_foreign_events_do_not_drop_ready_private_socket(){
        let now=crate::status::unix_ms();
        let mut t=Tracker{
            status:Status{authenticated:true,orders_subscribed:true,user_trades_subscribed:true,heartbeat_at_ms:now,..Status::default()},
            account:7,product_id:27,last_trade_seq:None
        };
        let wake=Notify::new();
        assert!(t.status.ready(now));
        assert!(t.ingest(&json!({"type":"orders","user_id":8,"product_id":27}),&wake));
        assert!(t.ingest(&json!({"type":"v2/user_trades","u":8,"sy":"BTCUSD","se":1}),&wake));
        assert!(t.status.ready(now));
        assert_eq!(t.status.ignored_events,2);
        assert_eq!(t.status.order_events,0);
        assert_eq!(t.status.user_trade_events,0);
    }
    #[test]
    fn subscription_rejection_keeps_specific_diagnostic(){
        let mut t=Tracker::default();
        let rejected=json!({"type":"subscriptions","channels":[{"name":"orders","symbols":["BTCUSD"],"error":"unauthorized"}]});
        assert!(!t.ingest(&rejected,&Notify::new()));
        assert_eq!(t.status.diagnostic,"subscription_rejected");
    }
    #[test]
    fn order_event_requires_btc_product_and_wakes_rest(){
        let mut t=Tracker{status:Status{authenticated:true,..Status::default()},account:7,product_id:27,last_trade_seq:None};
        let wake=Notify::new();
        assert!(t.ingest(&json!({"type":"orders","user_id":7,"product_id":27,"action":"update"}),&wake));
        assert_eq!(t.status.order_events,1);
        assert!(t.ingest(&json!({"type":"orders","user_id":8,"product_id":27}),&wake));
        assert!(t.ingest(&json!({"type":"orders","user_id":7,"product_id":28}),&wake));
        assert_eq!(t.status.ignored_events,2);
        assert_eq!(t.status.order_events,1);
        assert_eq!(t.status.last_ignored_event,"order_event_identity_mismatch");
    }
}
