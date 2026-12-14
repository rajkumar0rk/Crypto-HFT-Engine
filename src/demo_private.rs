//! Demo private account notification stream. Strict sequenced terminal events
//! can replace the order lookup only; REST still verifies fills, position,
//! protection, account and wallet. Incomplete messages are wake hints only.
use crate::execution::{sign,TESTNET};
use futures_util::{SinkExt,StreamExt};
use serde_json::{json,Value};
use std::time::{Duration,Instant};
use tokio::sync::watch;
use tokio_tungstenite::{connect_async_with_config,tungstenite::{Message,protocol::WebSocketConfig}};
pub const ENDPOINT:&str="wss://socket-ind.testnet.deltaex.org";
use crate::{leadlag_execution::{Intent,OrderEvidence,Direction,Terminal},demo_reconcile::OrderDiagnostics};
#[derive(Clone,Copy,Debug)]
pub(crate) struct TerminalHint{
    client:[u8;32],len:u8,oid:u64,product:u64,side:Direction,size:i32,filled:i32,reduce_only:bool,
    terminal:Terminal,no_match:bool,at_ns:u64,
}
impl TerminalHint{
    fn parse(v:&Value,account:u64,product:u64)->Option<Self>{
        if num(&v["user_id"])!=Some(account)||num(&v["product_id"])!=Some(product){return None}
        let e=crate::demo_order::terminal_evidence(v)?;
        if e.product_id!=product{return None}
        let oid=order_id(v)?;
        // Only complete terminal messages can replace a REST lookup.
        // For cancellations require the explicit reason, otherwise REST
        // supplies the actual cancellation diagnostics.
        let no_match=v["cancellation_reason"]=="no_match_at_price";
        if e.terminal==Terminal::Cancelled&&!(e.filled==0&&no_match){return None}
        if v["time_in_force"]!="ioc"{return None}
        let mut client=[0;32];let bytes=e.id.as_bytes();client[..bytes.len()].copy_from_slice(bytes);
        Some(Self{client,len:bytes.len() as u8,oid,product,side:e.side,size:e.size,filled:e.filled,
            reduce_only:e.reduce_only,terminal:e.terminal,no_match,at_ns:crate::journal::utc_ns().ok()?})
    }
    pub(crate) fn evidence(self,i:&Intent,ack:Option<u64>,start_us:u64,now:u64)->Option<(OrderEvidence,u64,OrderDiagnostics)>{
        if ack!=Some(self.oid)||i.id.as_bytes()!=&self.client[..self.len as usize]||i.product_id!=self.product||
            i.side!=self.side||i.size!=self.size||i.reduce_only!=self.reduce_only||
            self.at_ns<start_us.saturating_mul(1000)||self.at_ns>now||now-self.at_ns>crate::leadlag::MAX_AGE_NS{return None}
        Some((OrderEvidence{id:i.id.clone(),product_id:self.product,side:self.side,size:self.size,filled:self.filled,
            reduce_only:self.reduce_only,terminal:self.terminal},self.oid,OrderDiagnostics{
            cancellation_reason:self.no_match.then(||"no_match_at_price".to_owned()),time_in_force:Some("ioc".to_owned()),..Default::default()}))
    }
}
#[derive(Clone,Copy,Default,Debug)]
pub struct Status{
    pub authenticated:bool,pub order_snapshots:[bool;2],pub order_snapshot_seen:[bool;2],pub position_snapshot:bool,
    pub notifications:u64,pub gaps:u64,pub reconnects:u64,pub diagnostic:&'static str,pub unattributed_orders:u64,pub last_order_shape:&'static str,pub incomplete_order_snapshots:u64,pub subscription_mask:u8,pub heartbeats:u64,pub order_shape_mask:u16,
    pub active_order_ids:[Option<u64>;2],pub active_order_known:[bool;2],
    pub(crate) terminal_hints:[Option<TerminalHint>;2],
    pub connected_at_ms:u64,pub heartbeat_at_ms:u64,pub transport_since_ms:u64,pub disconnects:u64,pub heartbeat_timeouts:u64,pub longest_healthy_ms:u64,
}
impl Status{
    pub fn ready(&self)->bool{self.authenticated&&self.order_snapshots==[true;2]&&self.position_snapshot}
    fn snapshots_received(&self)->bool{self.authenticated&&self.order_snapshot_seen==[true;2]&&self.position_snapshot}
    pub fn notification_transport_ready(&self)->bool{self.authenticated&&self.subscription_mask==127&&self.heartbeats>0}
    pub fn fresh_transport(&self,now_ms:u64)->bool{self.notification_transport_ready()&&self.heartbeat_at_ms>0&&self.heartbeat_at_ms<=now_ms&&now_ms-self.heartbeat_at_ms<=35_000}
    pub fn healthy_ms(&self,now_ms:u64)->u64{if self.fresh_transport(now_ms)&&self.transport_since_ms>0{now_ms.saturating_sub(self.transport_since_ms)}else{0}}
    pub fn same_account_epoch(&self,other:&Self,now_ms:u64)->bool{
        self.fresh_transport(now_ms)&&other.fresh_transport(now_ms)&&self.reconnects==other.reconnects&&self.gaps==other.gaps&&self.notifications==other.notifications
    }
    pub(crate) fn terminal_hint(&self,i:usize,now_ms:u64)->Option<TerminalHint>{
        if !self.fresh_transport(now_ms)||!self.order_snapshots[i]{return None}
        self.terminal_hints[i]
    }
    // A complete identity-bound notification can wake the REST reconciler
    // even when the initial snapshot was incomplete. It is not proof.
    pub(crate) fn terminal_wakeup(&self,i:usize,now_ms:u64)->Option<TerminalHint>{
        if !self.fresh_transport(now_ms){return None}
        self.terminal_hints[i]
    }
    pub fn order_match(&self,rest:[Option<u64>;2])->bool{
        self.ready()&&self.active_order_known==[true;2]&&self.active_order_ids==rest
    }
    fn update_health(&mut self,now_ms:u64){
        if self.fresh_transport(now_ms){
            if self.transport_since_ms==0{self.transport_since_ms=now_ms}
            self.longest_healthy_ms=self.longest_healthy_ms.max(self.healthy_ms(now_ms));
        }else{self.transport_since_ms=0;}
    }
    fn notification_only(&self)->bool{self.authenticated&&self.position_snapshot&&(self.unattributed_orders>0||self.incomplete_order_snapshots>0)}
}
fn auth(key:&str,secret:&str,ts:u64)->Value{
    json!({"type":"key-auth","payload":{"api-key":key,"timestamp":ts,"signature":sign(secret.as_bytes(),"GET",&ts.to_string(),"/live","","")}})
}
fn subscriptions()->[Value;4]{
    ["orders","positions","margins","v2/user_trades"].map(|name|{
        let channel=if name=="margins"{json!({"name":name})}else{json!({"name":name,"symbols":["BTCUSD","ETHUSD"]})};
        json!({"type":"subscribe","payload":{"channels":[channel]}})
    })
}
// Demo may acknowledge individual subscriptions rather than the full list.
// Accumulate positive acknowledgements within this connection only.
// Reject explicit errors; only known channel/symbol combinations count.
fn subscription_mask(v:&Value)->Option<u8>{
    let mut mask=0u8;
    for c in v["channels"].as_array()?{
        if !c["error"].is_null(){return None}
        let name=c["name"].as_str()?;
        if name=="margins"{mask|=16;continue}
        let base=match name{"orders"=>0,"positions"=>2,"v2/user_trades"=>5,_=>continue};
        for symbol in c["symbols"].as_array()?{
            if let Some(i)=symbol.as_str().and_then(idx){mask|=1<<(base+i);}
        }
    }
    Some(mask)
}
// Fixed bit positions reveal only field presence, never values or raw JSON.
fn order_shape(v:&Value)->u16{
    ["success","symbol","product_id","product_symbol","meta","seq_no","result","user_id","action","sy","timestamp"].iter().enumerate()
        .fold(0,|mask,(i,key)|if v.get(*key).is_some(){mask|(1<<i)}else{mask})
}
fn idx(s:&str)->Option<usize>{match s{"BTCUSD"=>Some(0),"ETHUSD"=>Some(1),_=>None}}
fn num(v:&Value)->Option<u64>{v.as_u64().or_else(||v.as_str()?.parse().ok())}
// Snapshot uses id; documented incremental messages use order_id.
// Reject conflicting aliases instead of guessing the order identity.
fn order_id(v:&Value)->Option<u64>{
    let a=num(&v["id"]);let b=num(&v["order_id"]);
    if a.is_some()&&b.is_some()&&a!=b{return None}
    a.or(b).filter(|x|*x>0)
}
#[derive(Default)]
struct Tracker{status:Status,orders:[Option<u64>;2],fills:[Option<u64>;2],products:[u64;2]}
impl Tracker{
    // Resolve only explicit, consistent identities, never infer a symbol from
    // subscription order. All values originate from the authenticated REST
    // product discovery; WS messages are notifications, not risk evidence.
    fn resolve_order(&self,v:&Value)->Result<Option<usize>,()>{
        let mut found=None;
        let mut consider=|i:usize|->Result<(),()>{
            if found.is_some_and(|x|x!=i){return Err(())}found=Some(i);Ok(())
        };
        for key in ["symbol","product_symbol","sy"]{
            if !v[key].is_null(){let i=v[key].as_str().and_then(idx).ok_or(())?;consider(i)?;}
        }
        if !v["product_id"].is_null(){
            let id=num(&v["product_id"]).filter(|id|*id>0).ok_or(())?;
            consider(self.products.iter().position(|p|*p==id).ok_or(())?)?;
        }
        if let Some(rows)=v["result"].as_array(){
            for row in rows{
                for key in ["symbol","product_symbol","sy"]{
                    if !row[key].is_null(){consider(row[key].as_str().and_then(idx).ok_or(())?)?;}
                }
                if !row["product_id"].is_null(){
                    let id=num(&row["product_id"]).filter(|id|*id>0).ok_or(())?;
                    consider(self.products.iter().position(|p|*p==id).ok_or(())?)?;
                }
            }
        }
        Ok(found)
    }
    fn clear_orders(&mut self){
        self.orders=[None;2];self.status.order_snapshots=[false;2];self.status.order_snapshot_seen=[false;2];
        self.status.active_order_ids=[None;2];self.status.active_order_known=[false;2];self.status.terminal_hints=[None;2];
    }
    fn track_snapshot(&mut self,i:usize,rows:&[Value]){
        self.status.active_order_known[i]=false;self.status.active_order_ids[i]=None;
        // A protected strategy lane may own at most one active order.
        if rows.is_empty(){self.status.active_order_known[i]=true;return}
        if rows.len()==1&&matches!(rows[0]["state"].as_str(),Some("open"|"pending")){
            if let Some(id)=num(&rows[0]["id"]).filter(|id|*id>0){
                self.status.active_order_ids[i]=Some(id);self.status.active_order_known[i]=true;
            }
        }
    }
    fn track_update(&mut self,i:usize,v:&Value,account:u64){
        if !self.status.active_order_known[i]{return}
        let Some(id)=order_id(v)else{self.status.active_order_known[i]=false;return};
        if num(&v["user_id"])!=Some(account){self.status.active_order_known[i]=false;return}
        let old=self.status.active_order_ids[i];
        match v["state"].as_str(){
            Some("open"|"pending") if v["action"]!="delete"=>{
                if old.is_none()||old==Some(id){self.status.active_order_ids[i]=Some(id)}
                else{self.status.active_order_known[i]=false;}
            },
            Some("closed"|"cancelled")=>{
                if old==Some(id){self.status.active_order_ids[i]=None;}
            },
            _ if v["action"]=="delete"=>{if old==Some(id){self.status.active_order_ids[i]=None}},
            _=>self.status.active_order_known[i]=false,
        }
    }
    fn ingest(&mut self,v:&Value,account:u64)->bool{
        let kind=v["type"].as_str().unwrap_or("");
        let snapshot=v["action"]=="snapshot";
        if !self.status.authenticated{return false}
        if kind=="error"||v["action"]=="error"||v["success"]==false{
            self.status.diagnostic=if kind=="orders"{"orders_exchange_error"}else{"subscription_or_protocol_error"};
            return false
        }
        if kind=="subscriptions"{
            let Some(mask)=subscription_mask(v)else{self.status.diagnostic="private_subscription_rejected";return false};
            self.status.subscription_mask|=mask;
            return true
        }
        if kind=="positions"&&snapshot{
            if v["success"]!=true||!v["result"].as_array().is_some_and(|rows|rows.iter().all(|r|num(&r["user_id"])==Some(account))){return false}
            self.status.position_snapshot=true;
        }else if kind=="orders"{
            // Report only an allowlisted message shape, never raw account data.
            self.status.order_shape_mask=order_shape(v);
            self.status.last_order_shape=if snapshot{
                if v["result"].as_array().is_some_and(|r|r.is_empty()){"empty_snapshot"}
                else if v["result"].is_array(){"nonempty_snapshot"}else{"snapshot_other"}
            }else if matches!(v["action"].as_str(),Some("create"|"update"|"delete")){"incremental"}else{"other"};
            if !v["user_id"].is_null()&&num(&v["user_id"])!=Some(account){self.status.diagnostic="orders_update_identity_invalid";return false}
            if snapshot{
                let Some(rows)=v["result"].as_array()else{self.status.diagnostic="orders_snapshot_result_not_array";return false};
                if !rows.iter().all(|r|num(&r["user_id"])==Some(account)){self.status.diagnostic="orders_snapshot_identity_invalid";return false}
                // Demo can omit success on an empty snapshot. This is only
                // a notification: do not certify per-product sequence state,
                // infer an empty account, or authorize an order from it.
                if v["success"]!=true{
                    if !rows.is_empty()||!v["success"].is_null(){self.status.diagnostic="orders_snapshot_success_invalid";return false}
                    match self.resolve_order(v){
                        Err(())=>{self.status.diagnostic="orders_product_identity_conflict_or_unknown";return false},
                        Ok(Some(i))=>{self.orders[i]=None;self.status.order_snapshot_seen[i]=true;self.status.order_snapshots[i]=false;self.status.active_order_known[i]=false;self.status.active_order_ids[i]=None;self.status.terminal_hints[i]=None;},
                        Ok(None)=>{self.clear_orders();self.status.unattributed_orders=self.status.unattributed_orders.saturating_add(1);}
                    }
                    self.status.incomplete_order_snapshots=self.status.incomplete_order_snapshots.saturating_add(1);
                    self.status.diagnostic="orders_empty_snapshot_missing_success_rest_only";
                    self.status.notifications=self.status.notifications.saturating_add(1);
                    return true
                }
            }
            let i=match self.resolve_order(v){
                Ok(Some(i))=>i,
                Err(())=>{self.status.diagnostic="orders_product_identity_conflict_or_unknown";return false},
                Ok(None)=>{
                    // A symbol-less snapshot or update cannot establish any
                    // per-product sequence. Invalidate both lanes, keep the
                    // authenticated notification connection, and rely on REST.
                    self.clear_orders();
                    self.status.unattributed_orders=self.status.unattributed_orders.saturating_add(1);
                    self.status.diagnostic="orders_unattributed_rest_only";
                    self.status.notifications=self.status.notifications.saturating_add(1);
                    return true
                }
            };
            if snapshot{
                self.status.terminal_hints[i]=None;
                if v["success"]!=true{self.status.diagnostic="orders_snapshot_success_missing";return false}
                let Some(rows)=v["result"].as_array()else{self.status.diagnostic="orders_snapshot_result_not_array";return false};
                if !rows.iter().all(|r|num(&r["user_id"])==Some(account)){self.status.diagnostic="orders_snapshot_identity_invalid";return false}
                self.status.order_snapshot_seen[i]=true;
                let Some(seq)=num(&v["meta"]["seq_no"])else{
                    // Some Demo snapshots may be empty and omit a usable sequence.
                    // Keep the notification transport alive, but do not declare
                    // sequence continuity or use the snapshot for order admission.
                    if rows.is_empty()&&v["meta"]["seq_no"].is_null(){
                        self.orders[i]=None;self.status.order_snapshots[i]=false;self.status.active_order_known[i]=false;self.status.active_order_ids[i]=None;
                        self.status.diagnostic="orders_empty_snapshot_unsequenced";
                        self.status.notifications=self.status.notifications.saturating_add(1);
                        return true
                    }
                    self.status.diagnostic="orders_snapshot_sequence_invalid";return false
                };
                self.orders[i]=Some(seq);self.status.order_snapshots[i]=true;self.track_snapshot(i,rows);
            }else{
                if !matches!(v["action"].as_str(),Some("create"|"update"|"delete")){self.status.diagnostic="orders_action_unknown";return false}
                if !v["user_id"].is_null()&&num(&v["user_id"])!=Some(account){self.status.diagnostic="orders_update_identity_invalid";return false}
                let Some(seq)=num(&v["seq_no"])else{self.status.diagnostic="orders_update_sequence_invalid";return false};
                if !self.status.order_snapshot_seen[i]{
                    self.orders[i]=None;self.status.order_snapshots[i]=false;self.status.active_order_known[i]=false;self.status.active_order_ids[i]=None;
                    self.status.terminal_hints[i]=TerminalHint::parse(v,account,self.products[i]);
                    self.status.diagnostic="orders_update_before_snapshot_rest_only";
                    self.status.notifications=self.status.notifications.saturating_add(1);return true
                }
                if let Some(previous)=self.orders[i]{
                    if previous.checked_add(1)!=Some(seq){self.status.diagnostic="orders_sequence_gap";return false}
                }else{
                    // First numbered update gives a baseline for subsequent
                    // gap detection, not proof of a complete initial snapshot.
                    self.status.order_snapshots[i]=false;
                }
                self.orders[i]=Some(seq);self.track_update(i,v,account);
                // Store only exact terminal messages; without a verified
                // snapshot they may wake REST but cannot replace its lookup.
                if let Some(h)=TerminalHint::parse(v,account,self.products[i]){self.status.terminal_hints[i]=Some(h);}
            }
        }else if kind=="v2/user_trades"{
            if num(&v["u"])!=Some(account){return false}
            let Some(i)=v["sy"].as_str().and_then(idx)else{return false};
            let Some(seq)=num(&v["se"])else{return false};
            if self.fills[i].is_some()&&self.fills[i].and_then(|n|n.checked_add(1))!=Some(seq){return false}
            self.fills[i]=Some(seq);
        }else if kind=="margins"{
            // A wallet snapshot may wrap rows instead of providing a top-level
            // identity. No wallet message is ever used as execution evidence.
            if let Some(id)=num(&v["user_id"]){
                if id!=account{return false}
            }else if let Some(rows)=v["result"].as_array(){
                if rows.iter().any(|r|num(&r["user_id"]).is_some_and(|id|id!=account)){return false}
                if !rows.iter().all(|r|num(&r["user_id"])==Some(account)){
                    self.status.diagnostic="wallet_snapshot_identity_unavailable";
                    self.status.notifications=self.status.notifications.saturating_add(1);
                    return true
                }
            }else{
                self.status.diagnostic="wallet_notification_shape_unknown";
                self.status.notifications=self.status.notifications.saturating_add(1);
                return true
            }
        }else if kind=="positions"{
            if num(&v["user_id"]).is_some_and(|id|id!=account){return false}
            // Unknown or symbol-less private updates are still wake signals.
            // Do not treat them as authoritative position evidence.
            if v["symbol"].as_str().and_then(idx).is_none(){self.status.notifications=self.status.notifications.saturating_add(1);self.status.diagnostic="position_notification_identity_unavailable";return true}
        }else{return true}
        self.status.diagnostic=if self.status.ready(){"none"}else if self.status.incomplete_order_snapshots>0{"orders_empty_snapshot_missing_success_rest_only"}else if self.status.unattributed_orders>0&&self.status.order_snapshot_seen!=[true;2]{"orders_unattributed_rest_only"}else if self.status.order_snapshot_seen.iter().zip(self.status.order_snapshots.iter()).any(|(seen,verified)|*seen&&!*verified){"orders_empty_snapshot_unsequenced"}else{"awaiting_snapshots"};
        self.status.notifications=self.status.notifications.saturating_add(1);
        true
    }
}
pub fn start(account:u64,products:[u64;2])->watch::Receiver<Status>{
    let (tx,rx)=watch::channel(Status::default());
    tokio::spawn(async move{
        if products[0]==0||products[1]==0||products[0]==products[1]{return}
        if std::env::var("DELTA_BASE_URL").as_deref()!=Ok(TESTNET){return}
        let (Ok(key),Ok(secret))=(std::env::var("DELTA_DEMO_API_KEY"),std::env::var("DELTA_DEMO_API_SECRET"))else{return};
        if key.is_empty()||secret.is_empty(){return}
        let mut total=Status::default();let mut backoff=5;
        loop{
            if tx.is_closed(){return}
            total.authenticated=false;total.order_snapshots=[false;2];total.order_snapshot_seen=[false;2];total.position_snapshot=false;total.unattributed_orders=0;total.incomplete_order_snapshots=0;total.subscription_mask=0;total.heartbeats=0;total.order_shape_mask=0;total.last_order_shape="none";total.active_order_known=[false;2];total.active_order_ids=[None;2];total.terminal_hints=[None;2];total.connected_at_ms=0;total.heartbeat_at_ms=0;total.transport_since_ms=0;
            total.reconnects=total.reconnects.saturating_add(1);
            if total.diagnostic.is_empty(){total.diagnostic="connecting";}
            let _=tx.send(total);
            let cfg=WebSocketConfig::default().max_message_size(Some(512*1024)).max_frame_size(Some(512*1024));
            let opened=tokio::time::timeout(Duration::from_secs(10),connect_async_with_config(ENDPOINT,Some(cfg),true)).await;
            if let Ok(Ok((mut ws,_)))=opened{
                let ts=crate::status::unix_ms()/1000;
                if matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Text(auth(&key,&secret,ts).to_string().into()))).await,Ok(Ok(()))){
                    let mut tracker=Tracker{status:total,products,..Default::default()};
                    let mut tick=tokio::time::interval(Duration::from_secs(5));let mut heartbeat=Instant::now();let connected=Instant::now();
                    loop{
                        tokio::select!{
                            _=tx.closed()=>return,
                            msg=ws.next()=>match msg{
                                Some(Ok(Message::Text(raw)))=>{
                                    let Ok(v)=serde_json::from_str::<Value>(&raw)else{total.diagnostic="invalid_json";break};
                                    if v["type"]=="heartbeat"{
                                        heartbeat=Instant::now();tracker.status.heartbeats=tracker.status.heartbeats.saturating_add(1);tracker.status.heartbeat_at_ms=crate::status::unix_ms();tracker.status.update_health(tracker.status.heartbeat_at_ms);
                                        total=tracker.status;let _=tx.send(total);continue
                                    }
                                    if v["type"]=="key-auth"{
                                        if tracker.status.authenticated||v["success"]!=true||v["status_code"]!=200{total.diagnostic="authentication_rejected";break}
                                        tracker.status.authenticated=true;tracker.status.connected_at_ms=crate::status::unix_ms();tracker.status.diagnostic="awaiting_snapshots";
                                        let mut sent=true;
                                        for request in subscriptions().into_iter().chain([json!({"type":"enable_heartbeat"})]){
                                            if !matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Text(request.to_string().into()))).await,Ok(Ok(()))){sent=false;break}
                                        }
                                        if !sent{total.diagnostic="subscription_send_failed";break}
                                        heartbeat=Instant::now();
                                    }else if !tracker.ingest(&v,account){
                                        if tracker.status.authenticated{
                                            tracker.status.gaps=tracker.status.gaps.saturating_add(1);
                                            tracker.status.diagnostic=match v["type"].as_str(){
                                                Some("orders")=>tracker.status.diagnostic,
                                                Some("positions")=>"positions_snapshot_invalid",
                                                Some("margins")=>"wallet_identity_or_message_error",
                                                Some("v2/user_trades")=>"fills_shape_or_sequence",
                                                _=>"subscription_or_protocol_error",
                                            };
                                            total=tracker.status;break
                                        }
                                        continue
                                    }
                                    tracker.status.update_health(crate::status::unix_ms());let next=tracker.status;
                                    if next.notification_transport_ready()&&next.healthy_ms(crate::status::unix_ms())>=60_000{backoff=5;}
                                    if next.authenticated!=total.authenticated||next.notifications!=total.notifications||next.gaps!=total.gaps||next.diagnostic!=total.diagnostic||next.ready()!=total.ready()||next.subscription_mask!=total.subscription_mask||next.order_shape_mask!=total.order_shape_mask{total=next;let _=tx.send(total);}
                                },
                                Some(Ok(Message::Ping(p)))=>{if !matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Pong(p))).await,Ok(Ok(()))){break}},
                                Some(Ok(Message::Pong(_)))=>{},
                                Some(Ok(Message::Close(_)))|Some(Err(_))|None=>{total.diagnostic="socket_closed";break},
                                _=>{}
                            },
                            _=tick.tick()=>{
                                if heartbeat.elapsed()>Duration::from_secs(35){total.diagnostic="heartbeat_timeout";total.heartbeat_timeouts=total.heartbeat_timeouts.saturating_add(1);break}
                                if tracker.status.subscription_mask!=127&&connected.elapsed()>Duration::from_secs(20){total.diagnostic="initial_snapshot_timeout";break}
                            }
                        }
                    }
                }
            }
            total.disconnects=total.disconnects.saturating_add(1);total.authenticated=false;total.order_snapshots=[false;2];total.order_snapshot_seen=[false;2];total.position_snapshot=false;total.active_order_known=[false;2];total.active_order_ids=[None;2];total.terminal_hints=[None;2];total.transport_since_ms=0;total.subscription_mask=0;let _=tx.send(total);
            tokio::time::sleep(Duration::from_secs(backoff)).await;backoff=(backoff*2).min(300);
        }
    });
    rx
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn order_update_id_alias_is_strict(){
        assert_eq!(order_id(&json!({"order_id":55})),Some(55));
        assert_eq!(order_id(&json!({"id":55,"order_id":55})),Some(55));
        assert_eq!(order_id(&json!({"id":55,"order_id":56})),None);
        assert_eq!(subscriptions()[0]["payload"]["channels"][0]["symbols"],json!(["BTCUSD","ETHUSD"]));
    }
    #[test]fn terminal_hint_requires_exact_identity_and_ack_and_freshness(){
        let v=json!({"id":55,"user_id":42,"product_id":13,"client_order_id":"hft-test","size":5,"unfilled_size":5,
            "state":"cancelled","side":"sell","reduce_only":false,"time_in_force":"ioc","cancellation_reason":"no_match_at_price"});
        let h=TerminalHint::parse(&v,42,13).unwrap();
        let i=Intent{id:"hft-test".into(),product_id:13,side:Direction::Sell,size:5,reduce_only:false,before:0};
        assert_eq!(h.evidence(&i,Some(55),h.at_ns/1000,h.at_ns).unwrap().0.filled,0);
        assert!(h.evidence(&i,None,h.at_ns/1000,h.at_ns).is_none());
        assert!(h.evidence(&i,Some(56),h.at_ns/1000,h.at_ns).is_none());
        assert!(h.evidence(&i,Some(55),h.at_ns/1000,h.at_ns+crate::leadlag::MAX_AGE_NS+1).is_none());
        assert!(TerminalHint::parse(&v,43,13).is_none());
        let mut bad=v.clone();bad["cancellation_reason"]=Value::Null;assert!(TerminalHint::parse(&bad,42,13).is_none());
        let status=Status::default();assert!(status.terminal_hint(1,crate::status::unix_ms()).is_none());
    }
    #[test]fn unsequenced_snapshot_terminal_can_wake_but_not_certify(){
        let mut t=Tracker{products:[12,13],..Default::default()};
        t.status.authenticated=true;t.status.subscription_mask=127;
        t.status.heartbeats=1;t.status.heartbeat_at_ms=crate::status::unix_ms();
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","result":[]}),42));
        let v=json!({"type":"orders","action":"update","seq_no":9,"id":55,"user_id":42,"product_id":13,"client_order_id":"hft-test","size":5,"unfilled_size":5,"state":"cancelled","side":"sell","reduce_only":false,"time_in_force":"ioc","cancellation_reason":"no_match_at_price"});
        assert!(t.ingest(&v,42));
        let now=crate::status::unix_ms();
        assert!(t.status.terminal_wakeup(1,now).is_some());
        assert!(t.status.terminal_hint(1,now).is_none());
        assert!(!t.status.order_match([None,None]));
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","symbol":"ETHUSD","result":[]}),42));
        assert!(t.status.terminal_wakeup(1,now).is_none());
    }
    #[test]fn subscription_ack_and_transport_are_distinct_from_sequence_readiness(){
        let mut t=Tracker{products:[12,13],..Default::default()};t.status.authenticated=true;
        let ack=json!({"type":"subscriptions","channels":[{"name":"orders","symbols":["BTCUSD","ETHUSD"]},{"name":"positions","symbols":["BTCUSD","ETHUSD"]},{"name":"margins"},{"name":"v2/user_trades","symbols":["BTCUSD","ETHUSD"]}]});
        for (name,symbol,bit) in [("orders","BTCUSD",1u8),("orders","ETHUSD",2),("positions","BTCUSD",4),("positions","ETHUSD",8),("margins","",16),("v2/user_trades","BTCUSD",32),("v2/user_trades","ETHUSD",64)]{
            let before=t.status.subscription_mask;
            let channel=if symbol.is_empty(){json!({"name":name})}else{json!({"name":name,"symbols":[symbol]})};
            assert!(t.ingest(&json!({"type":"subscriptions","channels":[channel]}),42));
            assert_eq!(t.status.subscription_mask,before|bit);
        }
        assert!(t.ingest(&ack,42));assert_eq!(t.status.subscription_mask,127);assert!(!t.status.notification_transport_ready());
        t.status.heartbeats=1;assert!(t.status.notification_transport_ready());assert!(!t.status.ready());
        assert!(!t.ingest(&json!({"type":"subscriptions","channels":[{"name":"orders","error":"forbidden"}]}),42));
        assert_eq!(order_shape(&json!({"type":"orders","action":"snapshot","result":[]})),(1<<6)|(1<<8));
    }
    #[test]fn verified_order_identity_and_health(){
        let mut t=Tracker{products:[12,13],..Default::default()};t.status.authenticated=true;
        t.status.subscription_mask=127;t.status.heartbeats=1;t.status.heartbeat_at_ms=1000;t.status.update_health(1000);
        assert!(t.status.fresh_transport(1000));assert_eq!(t.status.healthy_ms(2000),1000);
        assert!(!t.status.fresh_transport(36001));assert_eq!(t.status.healthy_ms(36001),0);
        assert!(t.ingest(&json!({"type":"positions","action":"snapshot","success":true,"result":[]}),42));
        for symbol in ["BTCUSD","ETHUSD"]{assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"symbol":symbol,"meta":{"seq_no":7},"result":[]}),42));}
        assert!(t.status.order_match([None,None]));
        let before=t.status;
        assert!(t.ingest(&json!({"type":"orders","action":"create","symbol":"BTCUSD","seq_no":8,"id":123,"user_id":42,"state":"open"}),42));
        assert!(t.status.order_match([Some(123),None]));assert!(!t.status.order_match([None,None]));
        assert!(!before.same_account_epoch(&t.status,2000));
        assert!(t.ingest(&json!({"type":"orders","action":"delete","symbol":"BTCUSD","seq_no":9,"id":123,"user_id":42,"state":"cancelled"}),42));
        assert!(t.status.order_match([None,None]));
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","result":[]}),42));
        assert!(!t.status.order_match([None,None]));
    }
    #[test]fn ambiguous_private_notifications_invalidate_account_epoch(){
        let mut t=Tracker{products:[12,13],..Default::default()};
        t.status.authenticated=true;t.status.subscription_mask=127;t.status.heartbeats=1;t.status.heartbeat_at_ms=1000;
        let old=t.status;
        assert!(t.ingest(&json!({"type":"margins","action":"snapshot","result":[{"asset_symbol":"USD"}]}),42));
        assert_eq!(t.status.notifications,old.notifications+1);
        assert!(!old.same_account_epoch(&t.status,1000));
        let old=t.status;
        assert!(t.ingest(&json!({"type":"positions","action":"update"}),42));
        assert!(!old.same_account_epoch(&t.status,1000));
        assert!(!t.status.ready());
    }
    #[test]fn auth_and_sequences(){
        let a=auth("key","secret",123);
        assert_eq!(a["type"],"key-auth");assert_eq!(a["payload"]["timestamp"],123);
        assert_eq!(a["payload"]["signature"],sign(b"secret","GET","123","/live","",""));
        let mut t=Tracker{products:[12,13],..Default::default()};t.status.authenticated=true;
        assert!(t.ingest(&json!({"type":"positions","action":"snapshot","success":true,"result":[]}),42));
        for s in ["BTCUSD","ETHUSD"]{assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"symbol":s,"meta":{"seq_no":7},"result":[]}),42));}
        assert!(t.status.ready());
        assert!(t.ingest(&json!({"type":"orders","action":"update","symbol":"BTCUSD","seq_no":8}),42));
        assert!(!t.ingest(&json!({"type":"orders","action":"update","symbol":"BTCUSD","seq_no":10}),42));
        assert!(!t.ingest(&json!({"type":"margins","user_id":43}),42));
        assert!(t.ingest(&json!({"type":"margins","action":"snapshot","result":[{"user_id":42}]}),42));
        assert!(t.ingest(&json!({"type":"margins","action":"snapshot","result":[{"asset_symbol":"USD"}]}),42));
        assert_eq!(t.status.diagnostic,"wallet_snapshot_identity_unavailable");
        assert!(!t.ingest(&json!({"type":"margins","action":"snapshot","result":[{"user_id":43}]}),42));
        assert!(t.ingest(&json!({"type":"margins","user_id":42}),42));
        assert_eq!(subscriptions().len(),4);
        assert!(t.status.ready());
    }
    #[test]fn product_id_and_unattributed_notifications(){
        let mut t=Tracker{products:[12,13],..Default::default()};t.status.authenticated=true;
        assert!(t.ingest(&json!({"type":"positions","action":"snapshot","success":true,"result":[]}),42));
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"product_id":12,"meta":{"seq_no":7},"result":[]}),42));
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"product_symbol":"ETHUSD","meta":{"seq_no":9},"result":[]}),42));
        assert!(t.status.ready());
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"meta":{"seq_no":0},"result":[]}),42));
        assert!(!t.status.ready());assert_eq!(t.status.diagnostic,"orders_unattributed_rest_only");
        assert_eq!(t.status.last_order_shape,"empty_snapshot");
        assert!(!t.ingest(&json!({"type":"orders","action":"update","symbol":"BTCUSD","product_id":13,"seq_no":8}),42));
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"meta":{"seq_no":7},"result":[{"user_id":42,"product_id":12}]}),42));
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"symbol":"ETHUSD","meta":{"seq_no":9},"result":[]}),42));
        assert!(t.status.ready());
    }
    #[test]fn demo_empty_snapshot_without_success_is_notification_only(){
        let mut t=Tracker{products:[12,13],..Default::default()};t.status.authenticated=true;
        assert!(t.ingest(&json!({"type":"positions","action":"snapshot","success":true,"result":[]}),42));
        for symbol in ["BTCUSD","ETHUSD"]{
            assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"symbol":symbol,"meta":{"seq_no":7},"result":[]}),42));
        }
        assert!(t.status.ready());
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","result":[]}),42));
        assert!(!t.status.ready());assert!(t.status.notification_only());
        assert_eq!(t.status.diagnostic,"orders_empty_snapshot_missing_success_rest_only");
        assert_eq!(t.status.incomplete_order_snapshots,1);
        assert!(!t.ingest(&json!({"type":"orders","action":"snapshot","success":false,"result":[]}),42));
        assert!(!t.ingest(&json!({"type":"orders","action":"snapshot","result":[{"user_id":42}]}),42));
        assert!(!t.ingest(&json!({"type":"orders","action":"snapshot","symbol":"BTCUSD","product_id":13,"result":[]}),42));
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","symbol":"BTCUSD","result":[]}),42));
        assert!(!t.status.ready());
    }
    #[test]fn empty_snapshot_does_not_fake_sequence_readiness(){
        let mut t=Tracker::default();t.status.authenticated=true;
        assert!(t.ingest(&json!({"type":"positions","action":"snapshot","success":true,"result":[]}),42));
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"symbol":"BTCUSD","meta":{"seq_no":null},"result":[]}),42));
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"symbol":"ETHUSD","meta":{"seq_no":"7"},"result":[]}),42));
        assert!(t.status.snapshots_received());assert!(!t.status.ready());
        assert!(t.ingest(&json!({"type":"orders","action":"create","symbol":"BTCUSD","seq_no":9}),42));assert!(!t.status.ready());
        assert!(t.ingest(&json!({"type":"orders","action":"update","symbol":"BTCUSD","seq_no":10}),42));
        assert!(!t.ingest(&json!({"type":"orders","action":"update","symbol":"BTCUSD","seq_no":12}),42));
        assert_eq!(t.status.diagnostic,"orders_sequence_gap");
        assert!(!t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"symbol":"BTCUSD","result":[{"user_id":42}]}),42));
        assert_eq!(t.status.diagnostic,"orders_snapshot_sequence_invalid");
        assert!(t.ingest(&json!({"type":"orders","action":"snapshot","success":true,"symbol":"BTCUSD","meta":{"seq_no":12},"result":[]}),42));assert!(t.status.ready());
    }
}
