//! Production BTC readiness. Writes require an explicit separate build feature
//! and runtime arm. Never shares Demo keys.
use crate::{demo_order::{Product,Prepared},leadlag::{Asset,Action,Signal},leadlag_execution::{Direction,Intent},Side};
use serde_json::{Value,json};
use std::time::Duration;
type R<T>=Result<T,Box<dyn std::error::Error>>;
pub const BASE:&str="https://api.india.delta.exchange";
pub const CAPITAL_MICRO:i64=10_000_000;
pub const LOTS:i32=1;
pub const LEVERAGE:u32=10;
fn number(v:&Value)->Option<f64>{v.as_f64().or_else(||v.as_str()?.parse().ok()).filter(|x|x.is_finite())}
fn u(v:&Value)->Option<u64>{v.as_u64().or_else(||v.as_str()?.parse().ok())}
fn result(v:&Value)->R<&Value>{if v["success"]!=true{return Err("unsuccessful response".into())}v.get("result").ok_or_else(||"missing result".into())}
fn complete(v:&Value)->bool{match v.get("meta").and_then(|v|v.get("after")){None|Some(Value::Null)=>true,Some(Value::String(s))=>s.is_empty(),_=>false}}
fn rows(v:&Value)->R<&Vec<Value>>{if !complete(v){return Err("incomplete account response".into())}result(v)?.as_array().ok_or_else(||"invalid account response".into())}
fn positive_fixed(v:&Value,d:u32)->Option<i64>{crate::fixed(v.as_str()?,d).filter(|p|*p>0)}
fn percent_ppm(v:&Value)->Option<u32>{let n=number(v)?;if !(0.0..100.0).contains(&n){return None}Some((n*10_000.0).ceil()as u32)}
pub fn product(v:&Value)->R<Product>{
    let p=result(v)?;
    if p["symbol"]!="BTCUSD"||p["state"]!="live"||p["trading_status"]!="operational"||
       p["contract_type"]!="perpetual_futures"||number(&p["contract_value"])!=Some(0.001)||
       p["quoting_asset"]["symbol"]!="USD"||p["settling_asset"]["symbol"]!="USD"{
        return Err("unsupported production BTC contract or settlement currency".into())
    }
    let id=u(&p["id"]).filter(|n|*n>0).ok_or("invalid product id")?;
    let tick_micro=positive_fixed(&p["tick_size"],6).ok_or("invalid price tick")?;
    let maintenance_ppm=percent_ppm(&p["maintenance_margin"]).filter(|x|*x>0&&*x<100_000).ok_or("invalid maintenance margin")?;
    let fee=number(&p["taker_commission_rate"]).filter(|n|*n>=0.0&&*n<0.01).ok_or("invalid commission rate")?;
    let fee_gst_ppm=(fee*1_180_000.0).ceil()as u32;
    if percent_ppm(&p["initial_margin"]).is_none(){return Err("invalid initial margin".into())}
    Ok(Product{asset:Asset::Btc,id,tick_micro,maintenance_ppm,fee_gst_ppm})
}
pub fn verify_identity(profile:&Value,prefs:&Value,expected:u64)->R<()>{
    let p=result(profile)?;let t=result(prefs)?;
    if expected==0||u(&p["id"])!=Some(expected)||u(&t["user_id"])!=Some(expected)||
       p["margin_mode"]!="isolated"||t["default_auto_topup"]!=false||
       t.get("margin_mode").is_some_and(|m|m!="isolated"){
        return Err("live account identity, isolated margin or auto topup unverified".into())
    }
    Ok(())
}
pub fn verify_flat(positions:&Value,orders:&Value,account:u64)->R<()>{
    for p in rows(positions)?{
        if u(&p["user_id"])!=Some(account)||number(&p["size"])!=Some(0.0){return Err("open or unknown live position".into())}
    }
    if !rows(orders)?.is_empty(){return Err("live account has pending or open orders".into())}
    Ok(())
}
pub fn verify_wallet(wallet:&Value,account:u64)->R<i64>{
    let mut usd=rows(wallet)?.iter().filter(|r|r["asset_symbol"]=="USD");
    let r=usd.next().ok_or("USD settlement wallet absent")?;
    if usd.next().is_some()||u(&r["user_id"])!=Some(account){return Err("wallet identity mismatch".into())}
    // Minimum available collateral is a startup requirement, not a wallet maximum.
    // The full available amount is reported; plan() independently caps sizing.
    let b=number(&r["available_balance"]).filter(|n|*n>=10.0&&*n<(i64::MAX as f64)/1_000_000.0).ok_or("available balance below $10 or invalid")?;
    let _total=number(&r["balance"]).filter(|n|*n>=b).ok_or("wallet total below available balance or invalid")?;
    if rows(wallet)?.iter().any(|r|r["asset_symbol"]!="USD"&&number(&r["balance"])!=Some(0.0)){return Err("unexpected funded settlement wallet".into())}
    Ok((b*1_000_000.0).floor()as i64)
}
pub fn verify_leverage(v:&Value,pid:u64)->R<()>{
    let r=result(v)?;
    if u(&r["product_id"])!=Some(pid)||number(&r["leverage"])!=Some(10.0){return Err("live leverage is not verified at 10x".into())}Ok(())
}
pub struct Reader{client:reqwest::Client,key:String,secret:String}
impl Reader{
    pub fn from_env()->R<Self>{
        let key=std::env::var("HFT_LIVE_API_KEY")?;
        let secret=std::env::var("HFT_LIVE_API_SECRET")?;
        if key.is_empty()||secret.is_empty(){return Err("missing live credentials".into())}
        if std::env::var("HFT_TESTNET_API_KEY").ok().as_ref()==Some(&key){return Err("Demo key reuse prohibited".into())}
        let client=reqwest::Client::builder().https_only(true).no_proxy().redirect(reqwest::redirect::Policy::none()).retry(reqwest::retry::never()).connect_timeout(Duration::from_secs(3)).timeout(Duration::from_secs(5)).build()?;
        Ok(Self{client,key,secret})
    }
    // Errors never expose signed request metadata, API responses or credentials.
    pub(crate) async fn get(&self,path:&str,query:&str,public:bool)->R<Value>{
        let mut req=self.client.get(format!("{BASE}{path}{query}")).header("User-Agent","crypto-hft-live-preflight").header("Accept","application/json");
        if !public{
            let ts=(crate::journal::utc_ns()?/1_000_000_000).to_string();
            let sig=crate::execution::sign(self.secret.as_bytes(),"GET",&ts,path,query,"");
            req=req.header("api-key",&self.key).header("timestamp",ts).header("signature",sig);
        }
        let mut resp=req.send().await.map_err(|_|"live read transport failure")?;
        if !resp.status().is_success(){return Err("live read HTTP failure".into())}
        let mut buf=Vec::new();
        while let Some(c)=resp.chunk().await.map_err(|_|"live read response interrupted")?{if buf.len()+c.len()>1_048_576{return Err("live read response too large".into())}buf.extend_from_slice(&c);}
        serde_json::from_slice(&buf).map_err(|_|"invalid live read JSON".into())
    }
    pub async fn preflight(&self,account:u64)->R<(Product,i64)>{
        let p=self.identity_product(account).await?;
        let positions=self.get("/v2/positions/margined","",false).await?;
        let orders=self.get("/v2/orders","?state=open,pending&page_size=100",false).await?;
        verify_flat(&positions,&orders,account)?;
        verify_leverage(&self.get(&format!("/v2/products/{}/orders/leverage",p.id),"",false).await?,p.id)?;
        let available=verify_wallet(&self.get("/v2/wallet/balances","",false).await?,account)?;
        Ok((p,available))
    }
    pub(crate) async fn identity_product(&self,account:u64)->R<Product>{
        let p=product(&self.get("/v2/products/BTCUSD","",true).await?)?;
        let (profile,prefs)=tokio::try_join!(self.get("/v2/profile","",false),self.get("/v2/users/trading_preferences","",false))?;
        verify_identity(&profile,&prefs,account)?;
        verify_leverage(&self.get(&format!("/v2/products/{}/orders/leverage",p.id),"",false).await?,p.id)?;
        Ok(p)
    }
    #[cfg(feature="live-orders")]
    pub(crate) async fn post_ioc(&self,p:&Prepared)->R<Value>{
        if std::env::var("HFT_LIVE_WRITE").as_deref()!=Ok("YES")||!submission_shape(p,crate::journal::utc_ns()?){return Err("live submission gate closed".into())}
        let body=p.body.to_string();let path="/v2/orders";
        let ts=(crate::journal::utc_ns()?/1_000_000_000).to_string();
        let sig=crate::execution::sign(self.secret.as_bytes(),"POST",&ts,path,"",&body);
        // No retry, redirect, proxy, or arbitrary write route. The owner must
        // durably retain the pending intent before calling this function.
        let mut resp=self.client.post(format!("{BASE}{path}")).header("User-Agent","crypto-hft-live-btc")
            .header("api-key",&self.key).header("timestamp",ts).header("signature",sig)
            .header("Content-Type","application/json").header("Accept","application/json").body(body).send().await.map_err(|_|"live order outcome unknown")?;
        if !resp.status().is_success(){return Err("live order outcome unknown".into())}
        let mut buf=Vec::new();
        while let Some(c)=resp.chunk().await.map_err(|_|"live order outcome unknown")?{if buf.len()+c.len()>1_048_576{return Err("live order response exceeds limit".into())}buf.extend_from_slice(&c);}
        let v:Value=serde_json::from_slice(&buf).map_err(|_|"live order outcome unknown")?;
        if v["success"]!=true{return Err("live order outcome unknown".into())}Ok(v)
    }
    #[cfg(feature="live-orders")]
    pub(crate) async fn all(&self,path:&str,query:&str)->R<Vec<Value>>{
        if !matches!(path,"/v2/fills"|"/v2/wallet/transactions"|"/v2/orders/history"){return Err("unapproved live pagination route".into())}
        let mut out=Vec::new();let mut q=query.to_owned();let mut seen=std::collections::HashSet::new();
        for _ in 0..16{
            let v=self.get(path,&q,false).await?;
            out.extend(result(&v)?.as_array().ok_or("invalid result array")?.iter().cloned());
            if complete(&v){return Ok(out)}
            let c=v["meta"]["after"].as_str().ok_or("invalid cursor")?;
            if c.len()>1024||!seen.insert(c.to_owned()){return Err("invalid pagination".into())}
            let mut url=reqwest::Url::parse(&format!("https://invalid.example/{query}"))?;
            url.query_pairs_mut().append_pair("after",c);q=format!("?{}",url.query().ok_or("missing query")?);
        }Err("incomplete live evidence".into())
    }
}
// Last pure guard immediately before signing. Reject mismatches instead of
// silently repairing an immutable intent or allowing an unbounded market order.
#[cfg(feature="live-orders")]
fn submission_shape(p:&Prepared,now:u64)->bool{
    let i=&p.intent;let buy=i.side==Direction::Buy;
    if i.product_id==0||i.size!=1||p.body["size"]!=1||p.body["product_id"]!=i.product_id||
        p.body["side"]!=if buy{"buy"}else{"sell"}||p.body["time_in_force"]!="ioc"||
        p.body["order_type"]!="limit_order"||p.body["reduce_only"]!=i.reduce_only||p.body["client_order_id"]!=i.id||
        positive_fixed(&p.body["limit_price"],6)!=Some(p.limit_micro)||now>=p.valid_until_ns{return false}
    if i.reduce_only{
        i.before==if buy{-1}else{1}&&p.reserve_micro==0&&p.stop_micro.is_none()&&
            p.body.get("bracket_stop_loss_price").is_none()&&p.body.get("bracket_stop_trigger_method").is_none()
    }else{
        i.before==0&&p.reserve_micro>0&&p.reserve_micro<=CAPITAL_MICRO&&
        p.stop_micro.is_some_and(|stop|stop>0&&(if buy{stop<p.limit_micro}else{stop>p.limit_micro}))&&
        positive_fixed(&p.body["bracket_stop_loss_price"],6)==p.stop_micro&&p.body["bracket_stop_trigger_method"]=="mark_price"
    }
}
// This is a pure, locally verified intent. It cannot submit a real order.
// Reuse the exact original signal thresholds and Demo bounded IOC builder.
pub fn plan(p:Product,s:Signal,now:u64,available:i64,owned:i32,pending:bool,id:&str)->Option<Prepared>{
    if pending||owned.unsigned_abs()>1||s.asset!=Asset::Btc||p.asset!=Asset::Btc{return None}
    let side=match owned{1=>Some(Side::Long),-1=>Some(Side::Short),0=>None,_=>return None};
    let (direction,reduce_only)=match s.evaluate().for_position(side){
        Action::OpenLong=>(Direction::Buy,false),Action::OpenShort=>(Direction::Sell,false),
        Action::CloseLong=>(Direction::Sell,true),Action::CloseShort=>(Direction::Buy,true),Action::Hold=>return None
    };
    let intent=Intent{id:id.to_owned(),product_id:p.id,side:direction,size:LOTS,reduce_only,before:owned};
    let mut prepared=p.prepare_live_btc(&intent,s,now,available.min(CAPITAL_MICRO))?;
    if !reduce_only{
        // Keep the proposed $1 planned risk budget independent of the 10x
        // liquidation buffer. This is an estimate, never a guaranteed stop fill.
        let tick=p.tick_micro as i128;
        let limit=prepared.limit_micro as i128;
        let fee_ppm=(p.fee_gst_ppm as i128*2).max(2000);
        let notional=(limit+999)/1000;
        let fee=(notional*fee_ppm+999999)/1000000;
        let reserve_for_slippage=100_000i128;
        let distance=(1_000_000i128-fee-reserve_for_slippage).checked_mul(1000)?;
        if distance<=0{return None}
        let old=prepared.stop_micro? as i128;
        let stop=if direction==Direction::Buy{old.max((limit-distance+tick-1)/tick*tick)}
            else{old.min((limit+distance)/tick*tick)};
        if stop<=0||stop>i64::MAX as i128||
            (direction==Direction::Buy&&stop>=s.delta.bid as i128)||
            (direction==Direction::Sell&&stop<=s.delta.ask as i128){return None}
        prepared.stop_micro=Some(stop as i64);
        prepared.body["bracket_stop_loss_price"]=json!(format!("{}.{:06}",stop/1_000_000,stop%1_000_000));
    }
    Some(prepared)
}
pub fn report(now:u64,ready:bool,available:Option<i64>,fresh:bool,preview:Option<&Prepared>,reason:&str)->Value{
    json!({"mode":"live_btc_preflight","exchange":"delta_india_production","asset":"BTC","strategy":"lead-lag-b-bid-ask","state":reason,"updated_ns":now.to_string(),"updated_ms":now/1_000_000,"capital_micro":CAPITAL_MICRO,"minimum_available_micro":CAPITAL_MICRO,"lots":LOTS,"leverage":LEVERAGE,"margin_mode":"isolated","account_preflight_verified":ready,"available_micro":available,"signal_fresh":fresh,"order_candidate":preview.map(|p|json!({"size":p.intent.size,"side":p.body["side"],"reduce_only":p.intent.reduce_only,"reserve_micro":p.reserve_micro,"limit_micro":p.limit_micro,"stop_micro":p.stop_micro})),"orders_enabled":false,"actual_entries":null,"actual_closed":null,"actual_net_micro":null,"execution_validation_required":true})
}
#[cfg(test)]mod tests{
    use super::*;
    fn ok(v:Value)->Value{json!({"success":true,"result":v})}
    #[test]fn preflight_refuses_mixed_identity_margin_and_balance(){
        let mut profile=ok(json!({"id":42,"margin_mode":"isolated"}));
        let prefs=ok(json!({"user_id":42,"default_auto_topup":false}));
        assert!(verify_identity(&profile,&prefs,42).is_ok());
        profile["result"]["margin_mode"]=json!("cross");
        assert!(verify_identity(&profile,&prefs,42).is_err());
        let mut w=ok(json!([{"user_id":42,"asset_symbol":"USD","available_balance":"9.5","balance":"10"}]));
        assert!(verify_wallet(&w,42).is_err());
        w["result"][0]["available_balance"]=json!("10");assert_eq!(verify_wallet(&w,42).unwrap(),10_000_000);
        w["result"][0]["available_balance"]=json!("11.76");assert!(verify_wallet(&w,42).is_err());
        w["result"][0]["balance"]=json!("11.76");assert_eq!(verify_wallet(&w,42).unwrap(),11_760_000);
        w["result"][0]["balance"]=json!("100");assert_eq!(verify_wallet(&w,42).unwrap(),11_760_000);
        w["result"][0]["available_balance"]=json!("9.999999");assert!(verify_wallet(&w,42).is_err());
        assert!(verify_flat(&ok(json!([])),&ok(json!([])),42).is_ok());
        assert!(verify_flat(&ok(json!([{"user_id":42,"size":1}])),&ok(json!([])),42).is_err());
        assert!(verify_flat(&ok(json!([])),&ok(json!([{"id":1}])),42).is_err());
        assert!(verify_leverage(&ok(json!({"product_id":12,"leverage":"10"})),12).is_ok());
        assert!(verify_leverage(&ok(json!({"product_id":12,"leverage":"100"})),12).is_err());
    }
    #[test]fn signal_plan_uses_only_btc_and_one_lot(){
        let p=Product{asset:Asset::Btc,id:12,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590};
        let t=1_000_000_000;let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let s=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let a=plan(p,s,t,CAPITAL_MICRO,0,false,"live-test").unwrap();
        assert_eq!(a.body["size"],1);assert_eq!(a.body["reduce_only"],false);
        #[cfg(feature="live-orders")]{
            assert!(submission_shape(&a,t));
            for (key,value) in [("size",json!(2)),("side",json!("sell")),("time_in_force",json!("gtc")),("order_type",json!("market_order")),("bracket_stop_trigger_method",json!("last_traded_price")),("bracket_stop_loss_price",json!("1")),("limit_price",json!("1"))]{
                let mut bad=a.clone();bad.body[key]=value;assert!(!submission_shape(&bad,t),"{key}");
            }
            assert!(!submission_shape(&a,a.valid_until_ns));
        }
        assert!(a.limit_micro-a.stop_micro.unwrap()<=1_000_000_000);
        assert!(plan(p,s,t,CAPITAL_MICRO,0,true,"live-test").is_none());
        assert!(plan(p,s,t,1,0,false,"live-test").is_none());
        assert!(plan(p,s,t+crate::leadlag::MAX_AGE_NS+1,CAPITAL_MICRO,0,false,"live-test").is_none());
        let x=Signal::new(Asset::Btc,q,q,t).unwrap();
        assert_eq!(plan(p,x,t,0,1,false,"live-exit").unwrap().body["reduce_only"],true);
        assert!(plan(p,Signal{asset:Asset::Eth,..s},t,CAPITAL_MICRO,0,false,"live-test").is_none());
        assert_eq!(report(t,true,Some(CAPITAL_MICRO),true,Some(&a),"preview")["orders_enabled"],false);
    }
}
