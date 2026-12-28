//! Explicitly testnet-only transport. Never instantiated by capture or paper replay.
use crate::{fixed,Side};
use reqwest::{Client,Method};
use serde_json::{Value,json};
use std::{time::{Duration,SystemTime,UNIX_EPOCH},io::Write,path::Path};
use std::sync::atomic::{AtomicBool,AtomicU64,Ordering};
static READ_COOLDOWN_UNTIL_MS:AtomicU64=AtomicU64::new(0);
pub const TESTNET:&str="https://cdn-ind.testnet.deltaex.org";
type R<T>=Result<T,Box<dyn std::error::Error>>;
pub fn sign(secret:&[u8],method:&str,ts:&str,path:&str,query:&str,body:&str)->String{
    let key=ring::hmac::Key::new(ring::hmac::HMAC_SHA256,secret);
    sign_key(&key,method,ts,path,query,body)
}
fn sign_key(key:&ring::hmac::Key,method:&str,ts:&str,path:&str,query:&str,body:&str)->String{
    let mut h=ring::hmac::Context::with_key(key);
    for s in [method,ts,path,query,body]{h.update(s.as_bytes());}
    let tag=h.sign();let mut out=String::with_capacity(64);
    const HEX:&[u8;16]=b"0123456789abcdef";
    for &b in tag.as_ref(){out.push(HEX[(b>>4) as usize] as char);out.push(HEX[(b&15) as usize] as char);}out
}
fn number(v:&Value)->Option<f64>{v.as_f64().or_else(||v.as_str()?.parse().ok()).filter(|x|x.is_finite())}
pub(crate) fn verify_preferences(v:&Value,expected:u64)->R<()>{
    let id=v.get("user_id").and_then(|x|x.as_u64().or_else(||x.as_str()?.parse().ok()));
    if id!=Some(expected){return Err("Demo account identity mismatch".into());}
    if v.get("default_auto_topup").and_then(Value::as_bool)!=Some(false){return Err("disable Demo auto margin topup first".into());}
    if v.get("margin_mode").is_some_and(|m|m.as_str()!=Some("isolated")){return Err("Demo margin mode is not isolated".into());}
    Ok(())
}
// Match the existing Delta-Algo-Demo account_identity implementation:
// preferences identify the account, profile reports the actual margin mode.
fn verify_profile(prefs:&Value,profile:&Value,expected:u64)->R<bool>{
    verify_preferences(prefs,expected)?;
    let id=profile.get("id").and_then(|v|v.as_u64().or_else(||v.as_str()?.parse().ok()));
    if id!=Some(expected){return Err("Demo profile and preferences identity mismatch".into())}
    match profile.get("margin_mode").and_then(Value::as_str){
        Some("isolated")=>Ok(true),
        Some("portfolio")|Some("cross")=>Ok(false),
        _=>Err("Demo profile margin mode missing or unknown".into()),
    }
}
fn verify_flat(v:&Value)->R<()>{
    let rows=v.get("result").and_then(Value::as_array).ok_or("position response invalid")?;
    if rows.iter().any(|p|p.get("size").and_then(number)!=Some(0.0)){return Err("Demo account has open or unknown positions".into());}
    if v.get("meta").and_then(|m|m.get("after")).is_some_and(|a|!a.is_null()&&a.as_str()!=Some("")){return Err("position pagination not verified".into());}
    Ok(())
}
fn verify_no_orders(v:&Value)->R<()>{
    if !v.get("result").and_then(Value::as_array).is_some_and(Vec::is_empty){return Err("Demo account has active or unknown orders".into());}
    if v.get("meta").and_then(|m|m.get("after")).is_some_and(|a|!a.is_null()&&a.as_str()!=Some("")){return Err("order pagination not verified".into());}
    Ok(())
}
pub(crate) fn verify_product_identity(v:&Value,symbol:&str,contract:i64)->R<u64>{
    if v.get("symbol").and_then(Value::as_str)!=Some(symbol)||
       v.get("contract_value").and_then(number)!=Some(contract as f64/1_000_000.0){return Err("Demo product contract mismatch".into());}
    v.get("id").and_then(Value::as_u64).filter(|x|*x>0).ok_or_else(||"invalid product id".into())
}
pub(crate) fn demo_trading_status(v:&Value)->&'static str{
    if v.get("state").and_then(Value::as_str)!=Some("live"){return "not_live"}
    match v.get("trading_status").and_then(Value::as_str){
        Some("operational")=>"operational",
        Some("disrupted_cancel_only")=>"disrupted_cancel_only",
        Some("disrupted_post_only")=>"disrupted_post_only",
        _=>"unknown",
    }
}
pub(crate) fn verify_live_product_identity(v:&Value,symbol:&str,contract:i64)->R<u64>{
    let id=verify_product_identity(v,symbol,contract)?;
    if !matches!(demo_trading_status(v),"operational"|"disrupted_cancel_only"|"disrupted_post_only"){return Err("Demo product status not verified".into())}
    Ok(id)
}
pub(crate) fn verify_product(v:&Value,symbol:&str,contract:i64)->R<u64>{
    let id=verify_product_identity(v,symbol,contract)?;
    if v.get("trading_status").and_then(Value::as_str)!=Some("operational"){return Err("Demo product not operational".into())}
    Ok(id)
}
#[cfg(test)]
#[test]
fn temporary_halt_is_not_a_contract_mismatch(){
    let mut p=serde_json::json!({"id":12,"symbol":"BTCUSD","state":"live","trading_status":"disrupted_cancel_only","contract_value":"0.001"});
    assert_eq!(verify_live_product_identity(&p,"BTCUSD",1000).unwrap(),12);
    assert!(verify_product(&p,"BTCUSD",1000).is_err());
    assert_eq!(demo_trading_status(&p),"disrupted_cancel_only");
    p["trading_status"]=serde_json::json!("disrupted_post_only");
    assert!(verify_live_product_identity(&p,"BTCUSD",1000).is_ok());
    assert!(verify_product(&p,"BTCUSD",1000).is_err());
    p["trading_status"]=serde_json::json!("operational");
    assert!(verify_product(&p,"BTCUSD",1000).is_ok());
    assert!(verify_live_product_identity(&p,"BTCUSD",10000).is_err());
    p["state"]=serde_json::json!("expired");
    assert!(verify_live_product_identity(&p,"BTCUSD",1000).is_err());
}
pub(crate) fn read_leverage(v:&Value,pid:u64)->R<f64>{
    let p=v.get("result").ok_or("missing leverage result")?;
    if p.get("product_id").and_then(Value::as_u64)!=Some(pid){return Err("leverage product identity mismatch".into());}
    p.get("leverage").and_then(number).filter(|x|*x>0.0).ok_or_else(||"invalid leverage response".into())
}
fn id_valid(id:&str)->bool{!id.is_empty()&&id.len()<=32&&id.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'||b==b'_')}
pub fn intent(id:&str,side:Side,price:&str,reduce_only:bool,post_only:bool)->R<String>{
    if !id_valid(id)||fixed(price,6).filter(|p|*p>0).is_none(){return Err("invalid id or limit price".into());}
    Ok(json!({"product_symbol":"BTCUSD","size":1,"side":if side==Side::Long{"buy"}else{"sell"},"order_type":"limit_order","limit_price":price,"time_in_force":if post_only{"gtc"}else{"ioc"},"post_only":post_only,"reduce_only":reduce_only,"client_order_id":id}).to_string())
}
fn http_error_status(s:&str)->Option<u16>{
    s.strip_prefix("testnet HTTP ").and_then(|s|s.split(|c:char|c.is_ascii_whitespace()||c==';').next()).and_then(|s|s.parse::<u16>().ok()).filter(|n|(100..=599).contains(n))
}
fn fast_read_retry(method:&Method,elapsed:Duration,error:&str)->bool{
    *method==Method::GET&&elapsed<Duration::from_millis(250)&&
        (matches!(error,"testnet transport failure; order outcome may be unknown"|"testnet response interrupted")||matches!(http_error_status(error),Some(502|503|504)))
}
fn log_http(method:&Method,path:&str,started:std::time::Instant,attempt:u8,result:&R<Value>,recovery:bool){
    if result.is_ok()&&!recovery{return}
    let error=result.as_ref().err().map(|e|e.to_string());
    // Parse only the numeric status from our own fixed error format; no
    // endpoint parameters, exchange response text or secrets are emitted.
    let status=error.as_deref().and_then(http_error_status);
    let reason=error.as_deref().map(|s|if status.is_some(){"http_status_error"}else{crate::demo_diagnostics::reason(s)});
    crate::demo_diagnostics::emit(if result.is_ok(){"http_recovered"}else{"http_failed"},json!({"endpoint":crate::demo_latency::route(method,path),"method":if *method==Method::GET{"GET"}else if *method==Method::POST{"POST"}else{"other"},"reason":reason,"http_status":status,"attempt":attempt,"elapsed_ms":started.elapsed().as_millis(),"retry":recovery}));
}
pub struct Testnet{client:Client,order_client:Client,order_connection_warmed:AtomicBool,key:String,signing_key:ring::hmac::Key,latency:crate::demo_latency::HttpMetrics,catalog:tokio::sync::Mutex<Option<(std::time::Instant,Option<Value>)>>}
// Only these explicitly public GET routes omit credentials. Account and
// leverage requests always retain the authenticated path.
fn public_product_route(method:&Method,path:&str)->bool{
    *method==Method::GET&&matches!(path,"/v2/products"|"/v2/products/BTCUSD"|"/v2/products/ETHUSD")
}
const CATALOG_QUERIES:[&str;3]=[
    "?contract_types=perpetual_futures&states=live",
    "?contract_types=perpetual_futures&states=live&page_size=100",
    "?contract_types=perpetual_futures&page_size=100",
];
fn catalog_product(v:&Value,symbol:&str)->R<Option<Value>>{
    if v["success"]!=true{return Err("unsuccessful product catalog".into())}
    let rows=v["result"].as_array().ok_or("invalid product catalog")?;
    let mut matches=rows.iter().filter(|r|r["symbol"]==symbol);
    let found=matches.next().cloned();
    if matches.next().is_some(){return Err("duplicate product in catalog".into())}
    Ok(found)
}
impl Testnet{
    pub fn from_env()->R<Self>{
        let key=std::env::var("HFT_TESTNET_API_KEY")?;
        let secret=std::env::var("HFT_TESTNET_API_SECRET")?;
        if key.is_empty()||secret.is_empty(){return Err("empty testnet credentials".into());}
        Self::new(key,secret)
    }
    pub(crate) fn new(key:String,secret:String)->R<Self>{
        if key.is_empty()||secret.is_empty(){return Err("empty testnet credentials".into());}
        let client=Client::builder().https_only(true).no_proxy().retry(reqwest::retry::never()).redirect(reqwest::redirect::Policy::none()).connect_timeout(Duration::from_secs(3)).timeout(Duration::from_secs(5)).pool_max_idle_per_host(16).pool_idle_timeout(Duration::from_secs(120)).tcp_keepalive(Duration::from_secs(30)).tcp_nodelay(true).build()?;
        // Order writes get a dedicated, small persistent pool so background
        // account reads cannot compete for its idle connection slots.
        let order_client=Client::builder().https_only(true).no_proxy().retry(reqwest::retry::never()).redirect(reqwest::redirect::Policy::none()).connect_timeout(Duration::from_secs(3)).timeout(Duration::from_secs(5)).pool_max_idle_per_host(2).pool_idle_timeout(Duration::from_secs(90)).tcp_keepalive(Duration::from_secs(20)).tcp_nodelay(true).build()?;
        let signing_key=ring::hmac::Key::new(ring::hmac::HMAC_SHA256,secret.as_bytes());
        Ok(Self{client,order_client,order_connection_warmed:AtomicBool::new(false),key,signing_key,latency:Default::default(),catalog:tokio::sync::Mutex::new(None)})
    }
    /// The verified product-list route is shared by both assets for one
    /// second. If a symbol is missing or the list request fails, try its
    /// individual endpoint. Never substitute guessed contract metadata.
    pub(crate) async fn product_details(&self,symbol:&str)->R<Value>{
        if !matches!(symbol,"BTCUSD"|"ETHUSD"){return Err("unsupported product symbol".into())}
        {
            let mut cache=self.catalog.lock().await;
            if cache.as_ref().is_none_or(|(at,v)|at.elapsed()>=if v.is_some(){Duration::from_secs(1)}else{Duration::from_secs(2)}){
                let mut value=None;
                for query in CATALOG_QUERIES{
                    if let Ok(Ok(v))=tokio::time::timeout(Duration::from_millis(1200),self.request(Method::GET,"/v2/products",query,"")).await{
                        // Partial catalogs can initialize the available
                        // asset independently; the missing lane falls back
                        // to its individual route. Never accept duplicates.
                        if let (Ok(b),Ok(e))=(catalog_product(&v,"BTCUSD"),catalog_product(&v,"ETHUSD")){
                            if b.is_some()||e.is_some(){value=Some(v);break}
                        }
                    }
                }
                // Share failed catalog attempts too. Never use a stale
                // successful catalog as current market evidence.
                *cache=Some((std::time::Instant::now(),value));
            }
            if let Some((_,Some(v)))=cache.as_ref(){if let Some(p)=catalog_product(v,symbol)?{return Ok(json!({"success":true,"result":p}))}}
        }
        self.request(Method::GET,&format!("/v2/products/{symbol}"),"","").await
    }
    /// Read-only account identity and margin mode from the matched profile.
    pub(crate) async fn isolated_profile(&self,expected:u64)->R<bool>{
        let (p,profile)=tokio::try_join!(
            self.request(Method::GET,"/v2/users/trading_preferences","",""),
            self.request(Method::GET,"/v2/profile","",""))?;
        verify_profile(p.get("result").ok_or("missing preferences result")?,
            profile.get("result").ok_or("missing profile result")?,expected)
    }
    /// Local operator invokes this check. No trade orders. The optional setup changes only order leverage.
    /// Local operator read-only account snapshot. No write gate, POST,
    /// cancellation, leverage change, or credential disclosure.
    pub async fn demo_readiness()->R<Value>{
        if std::env::var("DELTA_BASE_URL").as_deref()!=Ok(TESTNET){return Err("explicit Demo endpoint required".into())}
        let id=|key:&str|->R<u64>{std::env::var(key).ok().and_then(|s|s.parse::<u64>().ok()).filter(|n|*n>0).ok_or_else(||"invalid expected account identity".into())};
        let expected=id("EXPECTED_DELTA_ACCOUNT_ID")?;let main=id("EXPECTED_DELTA_MAIN_ACCOUNT_ID")?;let other=id("EXPECTED_DELTA_OTHER_ACCOUNT_ID")?;
        if expected==main||expected==other||main==other{return Err("account identity collision".into())}
        let t=Self::new(std::env::var("DELTA_DEMO_API_KEY").map_err(|_|"missing Demo key")?,std::env::var("DELTA_DEMO_API_SECRET").map_err(|_|"missing Demo secret")?)?;
        let isolated=t.isolated_profile(expected).await?;
        let positions=t.request(Method::GET,"/v2/positions/margined","","").await?;
        let orders=t.request(Method::GET,"/v2/orders","?state=open,pending&page_size=100","").await?;
        let flat=verify_flat(&positions).is_ok();let no_orders=verify_no_orders(&orders).is_ok();
        let wallet=t.request(Method::GET,"/v2/wallet/balances","","").await?;
        let usd=wallet.get("result").and_then(Value::as_array).ok_or("wallet response invalid")?.iter().filter(|v|v.get("asset_symbol").and_then(Value::as_str)==Some("USD")).collect::<Vec<_>>();
        if usd.len()!=1{return Err("USD wallet identity unavailable".into())}
        let available=usd[0].get("available_balance").and_then(number).filter(|x|x.is_finite()&&*x>=0.0).ok_or("USD balance unavailable")?;
        let mut products=Vec::new();let mut all_fifty=true;let mut ids=Vec::new();
        for (symbol,contract) in [("BTCUSD",1000),("ETHUSD",10000)]{
            let p=t.product_details(symbol).await?;
            let pid=verify_product(p.get("result").ok_or("missing product result")?,symbol,contract)?;
            ids.push(pid);
            let l=t.request(Method::GET,&format!("/v2/products/{pid}/orders/leverage"),"","").await?;
            let leverage=read_leverage(&l,pid)?;all_fifty&=leverage==50.0;
            products.push(json!({"symbol":symbol,"product_id":pid,"leverage":leverage}));
        }
        if ids[0]==ids[1]{return Err("product identity collision".into())}
        Ok(json!({"mode":"demo_read_only","account_identity_verified":true,"isolated_verified":isolated,
            "flat_verified":flat,"no_active_orders_verified":no_orders,"available_usd":available,"products":products,
            "flat_start_checks_passed":isolated&&flat&&no_orders&&all_fifty&&available>=100.0,
            "orders_enabled":false,"orders_submitted":0}))
    }
    pub async fn demo_preflight()->R<Value>{Self::demo_check(false).await}
    pub async fn demo_setup_leverage()->R<Value>{Self::demo_check(true).await}
    async fn demo_check(set_leverage:bool)->R<Value>{
        if std::env::var("DELTA_BASE_URL").as_deref()!=Ok(TESTNET){return Err("explicit Demo endpoint required".into());}
        let id=|name:&str|->R<u64>{let v=std::env::var(name).map_err(|_|"missing expected account identity")?.parse::<u64>().map_err(|_|"invalid expected account identity")?;if v==0{return Err("invalid expected account identity".into())}Ok(v)};
        let expected=id("EXPECTED_DELTA_ACCOUNT_ID")?;
        let main=id("EXPECTED_DELTA_MAIN_ACCOUNT_ID")?;
        let other=id("EXPECTED_DELTA_OTHER_ACCOUNT_ID")?;
        if expected==main||expected==other||main==other{return Err("account isolation identity collision".into());}
        let t=Self::new(std::env::var("DELTA_DEMO_API_KEY").map_err(|_|"missing Demo API key")?,std::env::var("DELTA_DEMO_API_SECRET").map_err(|_|"missing Demo API secret")?)?;
        if !t.isolated_profile(expected).await?{return Err("Demo profile is not isolated".into())}
        let positions=t.request(Method::GET,"/v2/positions/margined","","").await?;
        verify_flat(&positions)?;
        let orders=t.request(Method::GET,"/v2/orders","?state=open,pending&page_size=50","").await?;
        verify_no_orders(&orders)?;
        let wallet=t.request(Method::GET,"/v2/wallet/balances","","").await?;
        let rows=wallet.get("result").and_then(Value::as_array).ok_or("wallet response invalid")?;
        let usd=rows.iter().filter(|x|x.get("asset_symbol").and_then(Value::as_str)==Some("USD")).collect::<Vec<_>>();
        if usd.len()!=1{return Err("USD wallet not verified".into());}
        let available=usd[0].get("available_balance").and_then(number).ok_or("USD available balance not verified")?;
        if available<100.0{return Err("Demo USD available balance below configured shared allocation of 100".into());}
        // Validate both products before making either change.
        let mut verified=Vec::new();
        for (symbol,contract) in [("BTCUSD",1000),("ETHUSD",10000)]{
            let p=t.product_details(symbol).await?;
            let pid=verify_product(p.get("result").ok_or("missing product result")?,symbol,contract)?;
            let path=format!("/v2/products/{pid}/orders/leverage");
            let l=t.request(Method::GET,&path,"","").await?;
            let leverage=read_leverage(&l,pid)?;
            verified.push((symbol,pid,path,leverage));
        }
        if verified[0].1==verified[1].1{return Err("Demo product identity collision".into());}
        let mut products=Vec::new();
        for (symbol,pid,path,old) in verified{
            if old!=50.0{
                if !set_leverage{return Err(format!("{symbol} current leverage {old}x; use the local --set-leverage command to configure 50x").into());}
                // Recheck identity and flat state immediately before each setting change.
                if !t.isolated_profile(expected).await?{return Err("Demo profile is not isolated".into())}
                verify_flat(&t.request(Method::GET,"/v2/positions/margined","","").await?)?;
                verify_no_orders(&t.request(Method::GET,"/v2/orders","?state=open,pending&page_size=50","").await?)?;
                let body=json!({"leverage":50}).to_string();
                t.request(Method::POST,&path,"",&body).await.map_err(|_|format!("{symbol} leverage change failed or uncertain; run --check to inspect current settings before retrying"))?;
            }
            let l=t.request(Method::GET,&path,"","").await?;
            if read_leverage(&l,pid)?!=50.0{return Err(format!("{symbol} 50x leverage not verified").into());}
            products.push(json!({"symbol":symbol,"contract_verified":true,"leverage":50,"changed":old!=50.0}));
        }
        Ok(json!({"result":if set_leverage{"DEMO_50X_LEVERAGE_SETUP_PASSED"}else{"DEMO_READ_ONLY_CHECK_PASSED"},"account_identity_verified":true,"flat":true,"no_open_orders":true,"auto_topup_disabled":true,"products":products,"available_usd":available,"shared_capital_usd":100,"margin_mode_verified":true,"operator_must_confirm_isolated":false,"orders_submitted":0}))
    }
    pub(crate) async fn request(&self,method:Method,path:&str,query:&str,body:&str)->R<Value>{
        let started=std::time::Instant::now();
        let sample=self.latency.begin(&method,path);
        let result=self.request_once(method.clone(),path,query,body).await;
        sample.finish(result.is_ok());
        log_http(&method,path,started,1,&result,false);
        // A single bounded read retry handles brief gateway failures.
        // Never retry POST, 429, authentication errors or slow requests.
        // Existing caller deadlines and background backoff remain in force.
        if result.as_ref().err().is_some_and(|e|fast_read_retry(&method,started.elapsed(),&e.to_string())){
            tokio::time::sleep(Duration::from_millis(75)).await;
            let sample=self.latency.begin(&method,path);
            let retry_started=std::time::Instant::now();
            let result=self.request_once(method.clone(),path,query,body).await;
            sample.finish(result.is_ok());
            log_http(&method,path,retry_started,2,&result,true);
            return result
        }
        result
    }
    pub(crate) fn latency_report(&self)->Value{self.latency.report()}
    /// Establish the dedicated order pool using a harmless public product read.
    /// No order, account mutation or write endpoint is involved.
    pub(crate) async fn warm_order_connection(&self)->R<()>{
        let started=std::time::Instant::now();
        let response=self.order_client.get(format!("{TESTNET}/v2/products/BTCUSD"))
            .header("User-Agent","crypto-hft-demo-order-warmup")
            .header("Accept","application/json")
            .send().await.map_err(|_|"Demo order connection warmup transport failed")?;
        let status=response.status();
        if !status.is_success(){return Err("Demo order connection warmup HTTP failure".into())}
        let mut buf=Vec::new();let mut response=response;
        while let Some(chunk)=response.chunk().await.map_err(|_|"Demo order connection warmup response interrupted")?{
            if buf.len()+chunk.len()>262_144{return Err("Demo order warmup response too large".into())}
            buf.extend_from_slice(&chunk);
        }
        let value:Value=serde_json::from_slice(&buf).map_err(|_|"Demo order warmup JSON invalid")?;
        if value["success"]!=true||value["result"]["symbol"]!="BTCUSD"||value["result"]["id"].as_u64().is_none(){
            return Err("Demo order warmup product identity invalid".into())
        }
        self.order_connection_warmed.store(true,Ordering::Relaxed);
        println!("DEMO_ORDER_POOL_WARM status={} elapsed_us={}",status.as_u16(),started.elapsed().as_micros());
        Ok(())
    }
    async fn request_once(&self,method:Method,path:&str,query:&str,body:&str)->R<Value>{
        if method==Method::GET&&crate::status::unix_ms()<READ_COOLDOWN_UNTIL_MS.load(Ordering::Relaxed){return Err("testnet read rate-limit cooldown".into())}
        let is_order=method==Method::POST&&path=="/v2/orders";let started=std::time::Instant::now();
        let setup_started=std::time::Instant::now();
        let public=public_product_route(&method,path);
        let client=if is_order{&self.order_client}else{&self.client};
        let mut req=client.request(method.clone(),format!("{TESTNET}{path}{query}")).header("User-Agent","crypto-hft-testnet").header("Accept","application/json");
        if !public{
            let ts=SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs().to_string();
            let sig=sign_key(&self.signing_key,method.as_str(),&ts,path,query,body);
            req=req.header("api-key",&self.key).header("timestamp",&ts).header("signature",sig).header("Content-Type","application/json").body(body.to_owned());
        }
        let request_setup_us=setup_started.elapsed().as_micros();
        let send_started=std::time::Instant::now();
        let mut response=req.send().await.map_err(|_|{
            if is_order{self.order_connection_warmed.store(false,Ordering::Relaxed);}
            "testnet transport failure; order outcome may be unknown"
        })?;
        let status=response.status();let send_to_headers_us=send_started.elapsed().as_micros();
        if status.as_u16()==429{let delay=response.headers().get("x-rate-limit-reset").and_then(|v|v.to_str().ok()).and_then(|v|v.parse::<u64>().ok()).unwrap_or(10_000).clamp(1000,300_000);READ_COOLDOWN_UNTIL_MS.fetch_max(crate::status::unix_ms().saturating_add(delay),Ordering::Relaxed);eprintln!("DEMO_READ_RATE_LIMIT_COOLDOWN delay_ms={delay}");}
        let body_read_started=std::time::Instant::now();
        let mut buf=Vec::new();
        while let Some(chunk)=response.chunk().await.map_err(|_|"testnet response interrupted")?{
            if buf.len()+chunk.len()>1024*1024{return Err("testnet response exceeds limit".into());}
            buf.extend_from_slice(&chunk);
        }
        let body_read_us=body_read_started.elapsed().as_micros();
        // Retain HTTP status even when an upstream proxy returns HTML.
        // Never serialize the response body to diagnostics.
        if !status.is_success(){return Err(format!("testnet HTTP {status}; reconcile by client id before any retry").into());}
        let parse_started=std::time::Instant::now();
        let v:Value=serde_json::from_slice(&buf).map_err(|_|"invalid testnet JSON")?;
        let json_parse_us=parse_started.elapsed().as_micros();
        if is_order{println!("DEMO_POST_HTTP status={} request_setup_us={} send_to_headers_us={} body_read_us={} json_parse_us={} total_us={} dedicated_pool=true warmup_verified={}",
            status.as_u16(),request_setup_us,send_to_headers_us,body_read_us,json_parse_us,started.elapsed().as_micros(),self.order_connection_warmed.load(Ordering::Relaxed));}
        if v.get("success").and_then(Value::as_bool)!=Some(true){return Err(format!("testnet HTTP {status}; reconcile by client id before any retry").into());}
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
    #[test]fn demo_preflight_schema_guards(){
        assert!(verify_preferences(&json!({"user_id":2,"default_auto_topup":false}),2).is_ok());
        assert!(verify_preferences(&json!({"user_id":1,"default_auto_topup":false}),2).is_err());
        assert!(verify_preferences(&json!({"user_id":2,"default_auto_topup":true}),2).is_err());
        assert!(verify_preferences(&json!({"user_id":2,"default_auto_topup":false,"margin_mode":"cross"}),2).is_err());
        assert!(verify_flat(&json!({"result":[{"size":"0"}]})).is_ok());
        assert!(verify_flat(&json!({"result":[{"size":5}]})).is_err());
        assert!(verify_no_orders(&json!({"result":[]})).is_ok());
        assert!(verify_no_orders(&json!({"result":[],"meta":{"after":"cursor"}})).is_err());
        assert!(verify_product(&json!({"id":4,"symbol":"ETHUSD","trading_status":"operational","contract_value":"0.01"}),"ETHUSD",10000).is_ok());
    }
    #[test]fn profile_is_authoritative_with_matched_identity(){
        let p=json!({"user_id":2,"default_auto_topup":false});
        assert!(verify_profile(&p,&json!({"id":"2","margin_mode":"isolated"}),2).unwrap());
        assert!(!verify_profile(&p,&json!({"id":2,"margin_mode":"portfolio"}),2).unwrap());
        assert!(!verify_profile(&p,&json!({"id":2,"margin_mode":"cross"}),2).unwrap());
        assert!(verify_profile(&p,&json!({"id":3,"margin_mode":"isolated"}),2).is_err());
        assert!(verify_profile(&p,&json!({"id":2}),2).is_err());
        assert!(verify_profile(&p,&json!({"id":2,"margin_mode":"unknown"}),2).is_err());
        assert!(verify_profile(&json!({"user_id":2,"default_auto_topup":true}),&json!({"id":2,"margin_mode":"isolated"}),2).is_err());
        assert!(verify_profile(&json!({"user_id":2,"default_auto_topup":false,"margin_mode":"cross"}),&json!({"id":2,"margin_mode":"isolated"}),2).is_err());
    }
    #[test]fn leverage_evidence_must_match_product(){
        assert_eq!(read_leverage(&json!({"result":{"product_id":12,"leverage":"10"}}),12).unwrap(),10.0);
        assert!(read_leverage(&json!({"result":{"product_id":13,"leverage":10}}),12).is_err());
        assert!(read_leverage(&json!({"result":{"product_id":12,"leverage":0}}),12).is_err());
    }
    #[test]fn read_retry_is_bounded_and_never_retries_order_writes(){
        assert_eq!(http_error_status("testnet HTTP 503 Service Unavailable; reconcile by client id before any retry"),Some(503));
        assert_eq!(http_error_status("testnet HTTP 503; reconcile by client id before any retry"),Some(503));
        for n in [502,503,504]{
            let e=format!("testnet HTTP {n}; reconcile by client id before any retry");
            assert!(fast_read_retry(&Method::GET,Duration::from_millis(160),&e));
            assert!(!fast_read_retry(&Method::POST,Duration::from_millis(160),&e));
            assert!(!fast_read_retry(&Method::GET,Duration::from_millis(250),&e));
        }
        for n in [400,401,403,404,429]{assert!(!fast_read_retry(&Method::GET,Duration::from_millis(10),&format!("testnet HTTP {n}; rejected")));}
    }
    #[test]fn public_metadata_routes_never_strip_private_auth(){
        assert!(public_product_route(&Method::GET,"/v2/products"));
        assert!(public_product_route(&Method::GET,"/v2/products/BTCUSD"));
        assert!(!public_product_route(&Method::POST,"/v2/products"));
        for p in ["/v2/products/12/orders/leverage","/v2/wallet/balances","/v2/positions","/v2/orders"]{
            assert!(!public_product_route(&Method::GET,p));
        }
        assert_eq!(CATALOG_QUERIES[0],"?contract_types=perpetual_futures&states=live");
    }
    #[test]fn catalog_requires_unique_exact_symbol(){
        let mut v=json!({"success":true,"result":[{"symbol":"BTCUSD","id":84},{"symbol":"ETHUSD","id":1699}]});
        assert_eq!(catalog_product(&v,"BTCUSD").unwrap().unwrap()["id"],84);
        assert!(catalog_product(&v,"X").unwrap().is_none());
        v["result"].as_array_mut().unwrap().push(json!({"symbol":"BTCUSD","id":99}));
        assert!(catalog_product(&v,"BTCUSD").is_err());
    }
    #[test]fn hmac_vector(){assert_eq!(sign(b"key","The quick brown fox jumps over the lazy dog","","","",""),"f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8");}
    #[test]fn order_is_btc_one_lot_and_bounded(){let v:Value=serde_json::from_str(&intent("test-1",Side::Long,"50000",false,true).unwrap()).unwrap();assert_eq!(v["product_symbol"],"BTCUSD");assert_eq!(v["size"],1);assert_eq!(v["post_only"],true);assert!(intent("../bad",Side::Long,"1",false,true).is_err());assert!(intent("ok",Side::Long,"0",false,true).is_err());}
}
