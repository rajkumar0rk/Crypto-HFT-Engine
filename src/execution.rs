//! Explicitly testnet-only transport. Never instantiated by capture or paper replay.
use crate::{fixed,Side};
use reqwest::{Client,Method};
use serde_json::{Value,json};
use std::{time::{Duration,SystemTime,UNIX_EPOCH},io::Write,path::Path};
pub const TESTNET:&str="https://cdn-ind.testnet.deltaex.org";
type R<T>=Result<T,Box<dyn std::error::Error>>;
pub fn sign(secret:&[u8],method:&str,ts:&str,path:&str,query:&str,body:&str)->String{
    let key=ring::hmac::Key::new(ring::hmac::HMAC_SHA256,secret);
    let mut h=ring::hmac::Context::with_key(&key);
    for s in [method,ts,path,query,body]{h.update(s.as_bytes());}
    let tag=h.sign();let mut out=String::with_capacity(64);
    for b in tag.as_ref(){use std::fmt::Write;let _=write!(out,"{b:02x}");}out
}
fn id_valid(id:&str)->bool{!id.is_empty()&&id.len()<=32&&id.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'||b==b'_')}
pub fn intent(id:&str,side:Side,price:&str,reduce_only:bool,post_only:bool)->R<String>{
    if !id_valid(id)||fixed(price,6).filter(|p|*p>0).is_none(){return Err("invalid id or limit price".into());}
    Ok(json!({"product_symbol":"BTCUSD","size":1,"side":if side==Side::Long{"buy"}else{"sell"},"order_type":"limit_order","limit_price":price,"time_in_force":if post_only{"gtc"}else{"ioc"},"post_only":post_only,"reduce_only":reduce_only,"client_order_id":id}).to_string())
}
pub struct Testnet{client:Client,key:String,secret:String}
impl Testnet{
    pub fn from_env()->R<Self>{
        let key=std::env::var("HFT_TESTNET_API_KEY")?;
        let secret=std::env::var("HFT_TESTNET_API_SECRET")?;
        if key.is_empty()||secret.is_empty(){return Err("empty testnet credentials".into());}
        let client=Client::builder().https_only(true).redirect(reqwest::redirect::Policy::none()).connect_timeout(Duration::from_secs(3)).timeout(Duration::from_secs(5)).pool_max_idle_per_host(1).tcp_nodelay(true).build()?;
        Ok(Self{client,key,secret})
    }
    async fn request(&self,method:Method,path:&str,query:&str,body:&str)->R<Value>{
        let ts=SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs().to_string();
        let sig=sign(self.secret.as_bytes(),method.as_str(),&ts,path,query,body);
        let mut response=self.client.request(method,format!("{TESTNET}{path}{query}")).header("api-key",&self.key).header("timestamp",&ts).header("signature",sig).header("User-Agent","crypto-hft-testnet").header("Content-Type","application/json").header("Accept","application/json").body(body.to_owned()).send().await.map_err(|_|"testnet transport failure; order outcome may be unknown")?;
        let status=response.status();let mut buf=Vec::new();
        while let Some(chunk)=response.chunk().await.map_err(|_|"testnet response interrupted")?{
            if buf.len()+chunk.len()>1024*1024{return Err("testnet response exceeds limit".into());}
            buf.extend_from_slice(&chunk);
        }
        let v:Value=serde_json::from_slice(&buf).map_err(|_|"invalid testnet JSON")?;
        if !status.is_success()||v.get("success").and_then(Value::as_bool)!=Some(true){return Err(format!("testnet HTTP {status}; reconcile by client id before any retry").into());}
        Ok(v)
    }
    pub async fn open_orders(&self)->R<Value>{self.request(Method::GET,"/v2/orders","?state=open","").await}
    pub async fn reconcile(&self,id:&str)->R<Value>{
        if !id_valid(id){return Err("invalid client order id".into());}
        self.request(Method::GET,&format!("/v2/orders/client_order_id/{id}"),"","").await
    }
    // An immutable write-ahead record is created before sending. No automatic retry,
    // and the same audit path cannot be reused after success, rejection or timeout.
    pub async fn place(&self,id:&str,side:Side,price:&str,reduce_only:bool,post_only:bool,audit:&Path)->R<Value>{
        if std::env::var("HFT_TESTNET_WRITE").as_deref()!=Ok("YES"){return Err("testnet write gate is closed".into());}
        let body=intent(id,side,price,reduce_only,post_only)?;
        let mut f=std::fs::OpenOptions::new().write(true).create_new(true).open(audit)?;
        writeln!(f,"{body}")?;f.sync_all()?;
        // Fail closed if the audit cannot be made durable before submission.
        let parent=audit.parent().filter(|p|!p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        std::fs::File::open(parent)?.sync_all()?;
        let result=self.request(Method::POST,"/v2/orders","",&body).await;
        match &result{
            Ok(v)=>writeln!(f,"{v}")?,
            Err(_)=>writeln!(f,"UNKNOWN_OR_REJECTED; use reconcile; do not retry automatically")?,
        }
        f.sync_all()?;result
    }
    pub async fn cancel(&self,id:&str,product_id:u64)->R<Value>{
        if std::env::var("HFT_TESTNET_WRITE").as_deref()!=Ok("YES"){return Err("testnet write gate is closed".into());}
        if !id_valid(id)||product_id==0{return Err("invalid order identity".into());}
        // Confirm it is the intended BTC product, never cancel arbitrary account orders.
        let current=self.reconcile(id).await?;
        let order=current.get("result").ok_or("missing order")?;
        if order.get("product_symbol").and_then(Value::as_str)!=Some("BTCUSD")||order.get("product_id").and_then(Value::as_u64)!=Some(product_id){return Err("BTC product mismatch".into());}
        self.request(Method::DELETE,"/v2/orders","",&json!({"product_id":product_id,"client_order_id":id}).to_string()).await
    }
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn hmac_vector(){assert_eq!(sign(b"key","The quick brown fox jumps over the lazy dog","","","",""),"f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8");}
    #[test]fn order_is_btc_one_lot_and_bounded(){let v:Value=serde_json::from_str(&intent("test-1",Side::Long,"50000",false,true).unwrap()).unwrap();assert_eq!(v["product_symbol"],"BTCUSD");assert_eq!(v["size"],1);assert_eq!(v["post_only"],true);assert!(intent("../bad",Side::Long,"1",false,true).is_err());assert!(intent("ok",Side::Long,"0",false,true).is_err());}
}
