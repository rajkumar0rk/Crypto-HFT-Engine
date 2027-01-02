//! Production BTC readiness. Writes require an explicit separate build feature
//! and runtime arm. Never shares Demo keys.
use crate::{demo_order::{Product,Prepared},leadlag::{Asset,Action,Signal},leadlag_execution::{Direction,Intent}};
use serde_json::{Value,json};
use std::{time::{Duration,Instant},sync::atomic::{AtomicBool,Ordering}};
type R<T>=Result<T,Box<dyn std::error::Error>>;

/// Nanosecond-resolution local timing around the HTTP submission boundary.
/// These are local process durations, not exchange/network latency guarantees.
#[derive(Clone,Copy,Debug,Default)]
pub(crate) struct PostStageTiming{
    pub validation_ns:u64,
    pub serialization_ns:u64,
    pub signing_ns:u64,
    pub request_build_ns:u64,
    pub signal_to_post_invocation_ns:u64,
    pub preparation_to_post_invocation_ns:u64,
    pub publisher_to_post_invocation_ns:Option<u64>,
    pub post_invocation_utc_ns:Option<u64>,
    pub post_invoked:bool,
}
pub const BASE:&str="https://api.india.delta.exchange";
pub const CAPITAL_MICRO:i64=10_000_000;
pub const LOTS:i32=1;
// Shared receipt and risk validators currently support at most five lots.
pub const MAX_LIVE_LOTS:i32=crate::leadlag_execution::LOTS;
pub const LEVERAGE:u32=50;
// Live BTC-only thresholds: 0.1667% entry and 0.041675% exit.
// Exit uses the quarter-ppm denominator in the evaluator below.
pub const LIVE_ENTRY_GAP_PPM:i128=1667;
pub const LIVE_EXIT_GAP_QUARTER_PPM:i128=1667;
/// BTC IOC price allowances are symmetric around the accepted Delta execution-side BBO.
/// BUY is bounded from ask -0.10% through ask +0.10%; SELL from bid -0.10% through bid +0.10%.
/// Better-than-band actual fills remain possible as price improvement under the limit order.
pub const LIVE_IOC_BUY_FAVOURABLE_PPM:u32=1_000;
pub const LIVE_IOC_BUY_ADVERSE_PPM:u32=1_000;
pub const LIVE_IOC_SELL_ADVERSE_PPM:u32=1_000;
pub const LIVE_IOC_SELL_FAVOURABLE_PPM:u32=1_000;
/// `Prepared.price_cap_ppm` stores the maximum adverse-side limit protection (0.10%).
pub const LIVE_IOC_PRICE_CAP_PPM:u32=1_000;
/// Validated once at startup. Copyable integer values; no hot-path ENV access.
#[derive(Clone,Copy,Debug,PartialEq,Eq,serde::Serialize,serde::Deserialize)]
#[serde(default)]
pub struct LiveConfig {
    pub capital_micro:i64,pub leverage:u32,pub lots:i32,pub daily_loss_micro:i64,
}
impl Default for LiveConfig {
    fn default()->Self{Self{capital_micro:CAPITAL_MICRO,leverage:LEVERAGE,lots:LOTS,daily_loss_micro:1_000_000}}
}
impl LiveConfig {
    // Runtime and historical Live configuration both support up to 50x.
    // Environment parsing remains fail-closed for values above this ceiling.
    pub(crate) fn valid_for_journal(self)->bool{
        (1_000_000..=1_000_000_000).contains(&self.capital_micro)&&
        (1..=50).contains(&self.leverage)&&(1..=MAX_LIVE_LOTS).contains(&self.lots)&&
        self.daily_loss_micro>0&&self.daily_loss_micro<=self.capital_micro
    }
    pub fn valid(self)->bool{
        self.valid_for_journal()
    }
    pub fn from_env()->R<Self>{
        Self::parse(|k|match std::env::var(k){
            Ok(v)=>Ok(Some(v)),Err(std::env::VarError::NotPresent)=>Ok(None),
            Err(_)=>Err("invalid live configuration encoding".into()),
        })
    }
    fn parse(mut get:impl FnMut(&str)->R<Option<String>>)->R<Self>{
        let mut c=Self::default();
        fn fixed(v:String)->R<i64>{crate::fixed(&v,6).ok_or_else(||"invalid live decimal configuration".into())}
        if let Some(v)=get("HFT_LIVE_CAPITAL_USD")?{c.capital_micro=fixed(v)?;}
        if let Some(v)=get("HFT_LIVE_LEVERAGE")?{c.leverage=v.parse().map_err(|_|"invalid leverage")?;}
        if let Some(v)=get("HFT_LIVE_LOTS")?{c.lots=v.parse().map_err(|_|"invalid lots")?;}
        // Legacy absolute-dollar entry/exit gap variables are intentionally not read.
        // Live BTC thresholds are pinned to LIVE_ENTRY_GAP_PPM / LIVE_EXIT_GAP_QUARTER_PPM.
        if let Some(v)=get("HFT_LIVE_DAILY_LOSS_USD")?{c.daily_loss_micro=fixed(v)?;}
        if get("HFT_LIVE_MARGIN_MODE")?.is_some_and(|v|v!="isolated"){return Err("isolated margin required".into())}
        if !c.valid(){return Err("unsupported live configuration".into())}Ok(c)
    }
    #[inline]
    pub fn action(self,s:Signal,owned:i32)->Action{
        let position=match owned{
            0=>None,
            n if n>0=>Some(crate::Side::Long),
            _=>Some(crate::Side::Short),
        };
        // Use the same evaluator as the Paper Runtime; Live supplies its own position.
        s.evaluate().for_position(position)
    }
}
fn number(v:&Value)->Option<f64>{v.as_f64().or_else(||v.as_str()?.parse().ok()).filter(|x|x.is_finite())}
fn u(v:&Value)->Option<u64>{v.as_u64().or_else(||v.as_str()?.parse().ok())}
fn result(v:&Value)->R<&Value>{if v["success"]!=true{return Err("unsuccessful response".into())}v.get("result").ok_or_else(||"missing result".into())}
fn complete(v:&Value)->bool{match v.get("meta").and_then(|v|v.get("after")){None|Some(Value::Null)=>true,Some(Value::String(s))=>s.is_empty(),_=>false}}
fn rows(v:&Value)->R<&Vec<Value>>{if !complete(v){return Err("incomplete account response".into())}result(v)?.as_array().ok_or_else(||"invalid account response".into())}
fn positive_fixed(v:&Value,d:u32)->Option<i64>{crate::fixed(v.as_str()?,d).filter(|p|*p>0)}
/// Check the complete symmetric ±0.10% IOC limit-price band against the accepted Delta BBO.
/// BUY is measured from the Delta ask; SELL is measured from the Delta bid.
fn within_ioc_limit_band(side:Direction,limit:i128,bid:i128,ask:i128)->bool{
    if limit<=0||bid<=0||ask<bid{return false}
    let scale=1_000_000i128;
    let price=limit*scale;
    match side{
        Direction::Buy=>{
            price>=ask*(scale-LIVE_IOC_BUY_FAVOURABLE_PPM as i128)&&
            price<=ask*(scale+LIVE_IOC_BUY_ADVERSE_PPM as i128)
        }
        Direction::Sell=>{
            price>=bid*(scale-LIVE_IOC_SELL_ADVERSE_PPM as i128)&&
            price<=bid*(scale+LIVE_IOC_SELL_FAVOURABLE_PPM as i128)
        }
    }
}
/// Convert a Live BTC intent into a marketable limit IOC with symmetric ±0.10% allowances.
/// The submitted limit must sit inside the requested side-specific band and remain marketable.
/// As with any exchange limit order, BUY fills may be better (lower) than the lower band edge,
/// and SELL fills may be better (higher) than the upper band edge; the limit protects the
/// adverse side and does not reject favourable price improvement.
/// No Demo payload builder or Demo order settings are modified.
pub fn with_marketable_ioc(p:Product,s:Signal,mut prepared:Prepared)->Option<Prepared>{
    if p.asset!=Asset::Btc||s.asset!=Asset::Btc||prepared.intent.product_id!=p.id||
        p.tick_micro<=0||s.delta.bid<=0||s.delta.ask<s.delta.bid{return None}
    let tick=p.tick_micro as i128;
    let scale=1_000_000i128;
    let (raw,limit)=if prepared.intent.side==Direction::Buy{
        let raw=(s.delta.ask as i128).checked_mul(scale+LIVE_IOC_BUY_ADVERSE_PPM as i128)?/scale;
        (raw,raw/tick*tick)
    }else{
        let numerator=(s.delta.bid as i128).checked_mul(scale-LIVE_IOC_SELL_ADVERSE_PPM as i128)?;
        let raw=numerator.checked_add(scale-1)?/scale;
        let rounded=raw.checked_add(tick-1)?/tick*tick;
        (raw,rounded)
    };
    if raw<=0||limit<=0||limit>i64::MAX as i128||
        !within_ioc_limit_band(prepared.intent.side,limit,s.delta.bid as i128,s.delta.ask as i128)||
        (prepared.intent.side==Direction::Buy&&limit<s.delta.ask as i128)||
        (prepared.intent.side==Direction::Sell&&limit>s.delta.bid as i128){return None}
    let price=format!("{}.{:06}",limit/1_000_000,limit%1_000_000);
    prepared.limit_micro=i64::try_from(limit).ok()?;
    prepared.reference_bid_micro=s.delta.bid;
    prepared.reference_ask_micro=s.delta.ask;
    prepared.price_cap_ppm=LIVE_IOC_PRICE_CAP_PPM;
    prepared.body["order_type"]=json!("limit_order");
    prepared.body["limit_price"]=json!(price);
    prepared.body["time_in_force"]=json!("ioc");
    prepared.body["post_only"]=json!(false);
    Some(prepared)
}
pub(crate) fn ioc_signal_snapshot(
    signal:Signal,side:Direction,requested_lots:i32,limit_micro:i64,tick_micro:i64,
    phase:&str,captured_at_ns:u64
)->Value{
    let q=signal.delta;
    let buy=side==Direction::Buy;
    let reference=if buy{q.ask}else{q.bid};
    let executable_size=if buy{q.ask_size}else{q.bid_size};
    let scaled_offset=(limit_micro as i128-reference as i128)*1_000_000i128;
    // Round away from zero so the audit never understates the adverse price allowance.
    let signed_offset_ppm=if reference>0&&scaled_offset>=0{
        (scaled_offset+reference as i128-1)/reference as i128
    }else if reference>0{
        -((-scaled_offset+reference as i128-1)/reference as i128)
    }else{0};
    let adverse_offset_ppm=if buy{signed_offset_ppm}else{-signed_offset_ppm};
    let price=|v:i64|format!("{}.{:06}",v/1_000_000,v%1_000_000);
    let size=|v:i64|format!("{}.{:08}",v/100_000_000,v%100_000_000);
    json!({
        "phase":phase,
        "captured_at_ns":captured_at_ns,
        "signal_id":signal.trace_id(),
        "signal_observed_ns":signal.observed_ns,
        "signal_age_ns":captured_at_ns.saturating_sub(signal.observed_ns),
        "binance_quote":{
            "bid_micro":signal.binance.bid,"ask_micro":signal.binance.ask,
            "bid_price":price(signal.binance.bid),"ask_price":price(signal.binance.ask),
            "bid_size_raw":signal.binance.bid_size,"ask_size_raw":signal.binance.ask_size,
            "bid_size":size(signal.binance.bid_size),"ask_size":size(signal.binance.ask_size),
            "exchange_ns":signal.binance.exchange_ns,"received_ns":signal.binance.received_ns,
            "sequence":signal.binance.sequence
        },
        "delta_quote":{
            "bid_micro":q.bid,"ask_micro":q.ask,
            "bid_price":price(q.bid),"ask_price":price(q.ask),
            "bid_size_raw":q.bid_size,"ask_size_raw":q.ask_size,
            "bid_size":size(q.bid_size),"ask_size":size(q.ask_size),
            "spread_micro":q.ask.saturating_sub(q.bid),
            "exchange_ns":q.exchange_ns,"received_ns":q.received_ns,
            "sequence":q.sequence
        },
        "delta_quote_receive_age_ns":captured_at_ns.saturating_sub(q.received_ns),
        "delta_quote_exchange_age_ns":captured_at_ns.saturating_sub(q.exchange_ns),
        "binance_delta_exchange_skew_ns":signal.binance.exchange_ns.abs_diff(q.exchange_ns),
        "side":if buy{"buy"}else{"sell"},
        "execution_reference_price_micro":reference,
        "execution_reference_price":price(reference),
        "executable_top_of_book_size_raw":executable_size,
        "executable_top_of_book_size":size(executable_size),
        "requested_lots":requested_lots,
        "limit_price_micro":limit_micro,
        "limit_price":price(limit_micro),
        "limit_offset_from_reference_ppm":signed_offset_ppm,
        "adverse_offset_ppm":adverse_offset_ppm,
        "max_adverse_limit_ppm":LIVE_IOC_PRICE_CAP_PPM,
        "limit_marketable_on_captured_bbo":if buy{limit_micro>=q.ask}else{limit_micro<=q.bid},
        "tick_micro":tick_micro,
        "order_type":"limit_order",
        "time_in_force":"ioc",
        "post_only":false
    })
}
pub(crate) fn ioc_price_snapshot(
    signal:Signal,prepared:&Prepared,tick_micro:i64,phase:&str,captured_at_ns:u64
)->Value{
    let mut snapshot=ioc_signal_snapshot(signal,prepared.intent.side,prepared.intent.size,
        prepared.limit_micro,tick_micro,phase,captured_at_ns);
    snapshot["order_type"]=prepared.body.get("order_type").cloned().unwrap_or(Value::Null);
    snapshot["time_in_force"]=prepared.body.get("time_in_force").cloned().unwrap_or(Value::Null);
    snapshot["post_only"]=prepared.body.get("post_only").cloned().unwrap_or(Value::Null);
    snapshot
}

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
pub fn verify_wallet(wallet:&Value,account:u64)->R<i64>{verify_wallet_config(wallet,account,LiveConfig::default())}
fn verify_wallet_config(wallet:&Value,account:u64,c:LiveConfig)->R<i64>{
    let mut usd=rows(wallet)?.iter().filter(|r|r["asset_symbol"]=="USD");
    let r=usd.next().ok_or("USD settlement wallet absent")?;
    if usd.next().is_some()||u(&r["user_id"])!=Some(account){return Err("wallet identity mismatch".into())}
    // Minimum available collateral is a startup requirement, not a wallet maximum.
    // The full available amount is reported; plan() independently caps sizing.
    let b=number(&r["available_balance"]).filter(|n|*n>=0.0&&*n<(i64::MAX as f64)/1_000_000.0).ok_or("invalid available balance")?;
    let raw=r["available_balance"].as_str().ok_or("available balance must be decimal string")?;
    let (w,f)=raw.split_once('.').unwrap_or((raw,""));
    if !f.bytes().all(|x|x.is_ascii_digit()){return Err("invalid available precision".into())}
    let available=crate::fixed(&format!("{w}.{}",&f[..f.len().min(6)]),6).ok_or("invalid available balance")?;
    if available<c.capital_micro{return Err("available balance below configured allocation".into())}
    let _total=number(&r["balance"]).filter(|n|*n>=b).ok_or("wallet total below available balance or invalid")?;
    if rows(wallet)?.iter().any(|r|r["asset_symbol"]!="USD"&&number(&r["balance"])!=Some(0.0)){return Err("unexpected funded settlement wallet".into())}
    Ok(available)
}
pub fn verify_leverage(v:&Value,pid:u64)->R<()>{verify_leverage_config(v,pid,LiveConfig::default())}
fn verify_leverage_config(v:&Value,pid:u64,c:LiveConfig)->R<()>{
    let r=result(v)?;
    if u(&r["product_id"])!=Some(pid)||number(&r["leverage"])!=Some(c.leverage as f64){return Err("live leverage differs from configured leverage".into())}Ok(())
}
pub struct Reader{
    client:reqwest::Client,
    order_client:reqwest::Client,
    order_pool_warmed:AtomicBool,
    key:String,secret:String,config:LiveConfig
}
impl Reader{
    pub fn from_env()->R<Self>{Self::with_config(LiveConfig::from_env()?)}
    pub fn with_config(config:LiveConfig)->R<Self>{
        if !config.valid(){return Err("invalid configuration".into())}
        let key=std::env::var("HFT_LIVE_API_KEY")?;
        let secret=std::env::var("HFT_LIVE_API_SECRET")?;
        if key.is_empty()||secret.is_empty(){return Err("missing live credentials".into())}
        if std::env::var("HFT_TESTNET_API_KEY").ok().as_ref()==Some(&key){return Err("Demo key reuse prohibited".into())}
        let client=reqwest::Client::builder().https_only(true).no_proxy()
            .redirect(reqwest::redirect::Policy::none()).retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(3)).timeout(Duration::from_secs(5))
            .pool_max_idle_per_host(8).pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(30)).tcp_nodelay(true).build()?;
        // Production order traffic uses an isolated persistent pool. This
        // prevents background account/preflight reads from occupying its
        // idle connection slots.
        let order_client=reqwest::Client::builder().https_only(true).no_proxy()
            .redirect(reqwest::redirect::Policy::none()).retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(3)).timeout(Duration::from_secs(5))
            .pool_max_idle_per_host(2).pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(30)).tcp_nodelay(true).build()?;
        Ok(Self{client,order_client,order_pool_warmed:AtomicBool::new(false),key,secret,config})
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
        verify_leverage_config(&self.get(&format!("/v2/products/{}/orders/leverage",p.id),"",false).await?,p.id,self.config)?;
        let available=verify_wallet_config(&self.get("/v2/wallet/balances","",false).await?,account,self.config)?;
        Ok((p,available))
    }
    pub(crate) async fn identity_product(&self,account:u64)->R<Product>{
        let p=product(&self.get("/v2/products/BTCUSD","",true).await?)?;
        let (profile,prefs)=tokio::try_join!(self.get("/v2/profile","",false),self.get("/v2/users/trading_preferences","",false))?;
        verify_identity(&profile,&prefs,account)?;
        verify_leverage_config(&self.get(&format!("/v2/products/{}/orders/leverage",p.id),"",false).await?,p.id,self.config)?;
        Ok(p)
    }
    pub(crate) fn order_pool_warmed(&self)->bool{
        self.order_pool_warmed.load(Ordering::Relaxed)
    }
    /// Warm the dedicated production order pool using only a public BTC
    /// product read. This does not authenticate a write or submit/cancel an order.
    pub(crate) async fn warm_order_connection(&self)->R<()>{
        let started=Instant::now();
        let mut response=self.order_client.get(format!("{BASE}/v2/products/BTCUSD"))
            .header("User-Agent","crypto-hft-live-order-warmup")
            .header("Accept","application/json").send().await
            .map_err(|_|"live order connection warmup transport failed")?;
        let status=response.status();
        if !status.is_success(){self.order_pool_warmed.store(false,Ordering::Relaxed);return Err("live order connection warmup HTTP failure".into())}
        let mut buf=Vec::new();
        while let Some(chunk)=response.chunk().await.map_err(|_|"live order connection warmup response interrupted")?{
            if buf.len()+chunk.len()>262_144{return Err("live order warmup response too large".into())}
            buf.extend_from_slice(&chunk);
        }
        let value:Value=serde_json::from_slice(&buf).map_err(|_|"live order warmup JSON invalid")?;
        if value["success"]!=true||value["result"]["symbol"]!="BTCUSD"||
            value["result"]["state"]!="live"||u(&value["result"]["id"]).is_none(){
            self.order_pool_warmed.store(false,Ordering::Relaxed);
            return Err("live order warmup product verification failed".into())
        }
        self.order_pool_warmed.store(true,Ordering::Relaxed);
        println!("LIVE_ORDER_POOL_WARM status={} elapsed_us={}",status.as_u16(),started.elapsed().as_micros());
        Ok(())
    }
    #[cfg(feature="live-orders")]
    pub(crate) async fn post_ioc(&self,p:&Prepared,body:String,serialization_ns:u64,signal_started:Instant,prepared_at:Instant,signal_published_ns:Option<u64>)->(R<Value>,PostStageTiming){
        const RESPONSE_BUDGET_MS:u64=1_500;
        let mut timing=PostStageTiming::default();
        let validation_start=Instant::now();
        let validation_now=match crate::journal::utc_ns(){
            Ok(now)=>now,
            Err(e)=>return (Err(e.into()),timing),
        };
        if validation_now>=p.valid_until_ns||!submission_shape_config(p,validation_now,self.config){
            timing.validation_ns=validation_start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            return (Err("invalid or stale live marketable-limit IOC intent".into()),timing)
        }
        timing.validation_ns=validation_start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let total=Instant::now();
        let warm_before=self.order_pool_warmed.load(Ordering::Relaxed);

        // Serialize the immutable payload during local order preparation,
        // before the durable write-ahead gates. Do not allocate/encode JSON
        // after those gates have completed and the order is ready to submit.
        timing.serialization_ns=serialization_ns;
        let path="/v2/orders";
        let sign_start=Instant::now();
        let ts=match crate::journal::utc_ns(){
            Ok(now)=>(now/1_000_000_000).to_string(),
            Err(e)=>return (Err(e.into()),timing),
        };
        let sig=crate::execution::sign(self.secret.as_bytes(),"POST",&ts,path,"",&body);
        timing.signing_ns=sign_start.elapsed().as_nanos().min(u64::MAX as u128) as u64;

        let build_start=Instant::now();
        let request=match self.order_client.post(format!("{BASE}{path}"))
            .header("User-Agent","crypto-hft-live-btc")
            .header("api-key",&self.key).header("timestamp",ts).header("signature",sig)
            .header("Content-Type","application/json").header("Accept","application/json")
            .body(body).build(){
                Ok(request)=>request,
                Err(_)=>return (Err("live order outcome unknown".into()),timing),
            };
        timing.request_build_ns=build_start.elapsed().as_nanos().min(u64::MAX as u128) as u64;

        // An order may be accepted before its response is complete. Timeout is
        // ambiguous: reconcile this durable client ID; never retry the POST.
        let attempt=tokio::time::timeout(Duration::from_millis(RESPONSE_BUDGET_MS),async{
            // This is the final local boundary before the HTTP client's execute
            // future is polled. Response time and exchange matching are excluded.
            timing.post_invocation_utc_ns=crate::journal::utc_ns().ok();
            timing.publisher_to_post_invocation_ns=timing.post_invocation_utc_ns.zip(signal_published_ns).map(|(post,published)|post.saturating_sub(published));
            timing.signal_to_post_invocation_ns=signal_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            timing.preparation_to_post_invocation_ns=prepared_at.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            timing.post_invoked=true;
            let send_start=Instant::now();
            let mut resp=self.order_client.execute(request).await
                .map_err(|_|"live order outcome unknown")?;
            let status=resp.status();
            let send_to_headers_ns=send_start.elapsed().as_nanos();
            if !status.is_success(){return Err::<_,Box<dyn std::error::Error>>("live order outcome unknown".into())}
            let body_start=Instant::now();
            let mut buf=Vec::new();
            while let Some(chunk)=resp.chunk().await.map_err(|_|"live order outcome unknown")?{
                if buf.len()+chunk.len()>1_048_576{return Err("live order response exceeds limit".into())}
                buf.extend_from_slice(&chunk);
            }
            let body_read_ns=body_start.elapsed().as_nanos();
            let parse_start=Instant::now();
            let value:Value=serde_json::from_slice(&buf).map_err(|_|"live order outcome unknown")?;
            let json_parse_ns=parse_start.elapsed().as_nanos();
            if value["success"]!=true{return Err("live order outcome unknown".into())}
            Ok::<_,Box<dyn std::error::Error>>((value,status.as_u16(),send_to_headers_ns,body_read_ns,json_parse_ns))
        }).await;

        let result: R<Value>=match attempt{
            Ok(Ok((value,status,send_to_headers_ns,body_read_ns,json_parse_ns)))=>{
                self.order_pool_warmed.store(true,Ordering::Relaxed);
                println!("LIVE_POST_HTTP status={} validation_ns={} serialize_ns={} sign_ns={} request_build_ns={} signal_to_post_invocation_ns={} prepare_to_post_invocation_ns={} send_to_headers_ns={} body_read_ns={} json_parse_ns={} total_ns={} response_budget_ms={} warm_pool_before={}",
                    status,timing.validation_ns,timing.serialization_ns,timing.signing_ns,timing.request_build_ns,
                    timing.signal_to_post_invocation_ns,timing.preparation_to_post_invocation_ns,
                    send_to_headers_ns,body_read_ns,json_parse_ns,total.elapsed().as_nanos(),RESPONSE_BUDGET_MS,warm_before);
                Ok(value)
            }
            Ok(Err(_))=>{
                self.order_pool_warmed.store(false,Ordering::Relaxed);
                println!("LIVE_POST_RESPONSE_ERROR elapsed_ns={} response_budget_ms={} action=reconcile_client_order_id_no_retry",
                    total.elapsed().as_nanos(),RESPONSE_BUDGET_MS);
                Err("live order outcome unknown".into())
            }
            Err(_)=>{
                self.order_pool_warmed.store(false,Ordering::Relaxed);
                println!("LIVE_POST_RESPONSE_BUDGET_EXCEEDED elapsed_ns={} response_budget_ms={} warm_pool_before={} action=reconcile_client_order_id_no_retry",
                    total.elapsed().as_nanos(),RESPONSE_BUDGET_MS,warm_before);
                Err("live order outcome unknown".into())
            }
        };
        (result,timing)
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
#[cfg(test)]
fn submission_shape(p:&Prepared,now:u64)->bool{submission_shape_config(p,now,LiveConfig::default())}
#[cfg(feature="live-orders")]
fn submission_shape_config(p:&Prepared,_now:u64,c:LiveConfig)->bool{
    let i=&p.intent;let buy=i.side==Direction::Buy;
    if i.product_id==0||i.size<=0||i.size>c.lots||p.body["size"]!=i.size||p.body["product_id"]!=i.product_id||
        p.body["side"]!=if buy{"buy"}else{"sell"}||p.body["reduce_only"]!=i.reduce_only||p.body["client_order_id"]!=i.id||
        p.limit_micro<=0||positive_fixed(&p.body["limit_price"],6)!=Some(p.limit_micro)||
        p.price_cap_ppm!=LIVE_IOC_PRICE_CAP_PPM||p.reference_bid_micro<=0||p.reference_ask_micro<p.reference_bid_micro{return false}
    let limit=p.limit_micro as i128;
    let bid=p.reference_bid_micro as i128;
    let ask=p.reference_ask_micro as i128;
    let marketable=if buy{limit>=ask}else{limit<=bid};
    let within_price_band=within_ioc_limit_band(i.side,limit,bid,ask);
    if !marketable||!within_price_band||p.body["order_type"]!="limit_order"||
       p.body["time_in_force"]!="ioc"||p.body["post_only"]!=false{return false}
    if i.reduce_only{
        i.before==if buy{-i.size}else{i.size}&&p.reserve_micro==0&&p.stop_micro.is_none()&&
            p.body.get("bracket_stop_loss_price").is_none()&&p.body.get("bracket_stop_trigger_method").is_none()
    }else{
        i.before==0&&i.size==c.lots&&p.reserve_micro>0&&
        p.stop_micro.is_some_and(|stop|stop>0&&(if buy{stop<p.limit_micro}else{stop>p.limit_micro}))&&
        positive_fixed(&p.body["bracket_stop_loss_price"],6)==p.stop_micro&&p.body["bracket_stop_trigger_method"]=="mark_price"
    }
}
// This is a pure, locally verified intent. It cannot submit a real order.
// Reuse the exact original signal thresholds and Demo bounded IOC builder.
pub fn plan(p:Product,s:Signal,now:u64,available:i64,owned:i32,pending:bool,id:&str)->Option<Prepared>{plan_config(p,s,now,available,owned,pending,id,LiveConfig::default())}
pub fn plan_config(p:Product,s:Signal,now:u64,available:i64,owned:i32,pending:bool,id:&str,c:LiveConfig)->Option<Prepared>{
    plan_config_diagnostic(p,s,now,available,owned,pending,id,c).ok()
}
/// Same Live planner with a stable rejection reason for per-signal diagnostics.
/// This does not change the order payload or any Paper/Demo behavior.
pub fn plan_config_diagnostic(
    p:Product,s:Signal,now:u64,available:i64,owned:i32,pending:bool,id:&str,c:LiveConfig
)->Result<Prepared,&'static str>{
    if pending||owned.unsigned_abs()>c.lots as u32||s.asset!=Asset::Btc||p.asset!=Asset::Btc{
        return Err("invalid_position_or_pending")
    }
    let (direction,reduce_only)=match c.action(s,owned){
        Action::OpenLong=>(Direction::Buy,false),Action::OpenShort=>(Direction::Sell,false),
        Action::CloseLong=>(Direction::Sell,true),Action::CloseShort=>(Direction::Buy,true),
        Action::Hold=>return Err("signal_hold")
    };
    let intent=Intent{id:id.to_owned(),product_id:p.id,side:direction,size:if reduce_only{owned.abs()}else{c.lots},reduce_only,before:owned};
    let mut prepared=p.prepare_live_btc_config(&intent,s,now,available.min(c.capital_micro),c.capital_micro,c.leverage,c.lots)
        .ok_or("product_margin_or_initial_stop_rejected")?;
    if !reduce_only{
        // Keep the proposed $1 planned risk budget independent of the configured leverage
        // liquidation buffer. This is an estimate, never a guaranteed stop fill.
        let tick=p.tick_micro as i128;
        let limit=prepared.limit_micro as i128;
        let fee_ppm=(p.fee_gst_ppm as i128*2).max(2000);
        let notional=(limit.max(s.delta.ask as i128)*intent.size as i128+999)/1000;
        let fee=(notional*fee_ppm+999999)/1000000;
        let reserve_for_slippage=100_000i128;
        let distance=(1_000_000i128-fee-reserve_for_slippage).checked_mul(1000).ok_or("risk_budget_overflow")?/intent.size as i128;
        if distance<=0{return Err("risk_budget_non_positive")}
        let old=prepared.stop_micro.ok_or("initial_protective_stop_missing")? as i128;
        let stop=if direction==Direction::Buy{old.max((limit-distance+tick-1)/tick*tick)}
            else{old.min((limit+distance)/tick*tick)};
        if stop<=0||stop>i64::MAX as i128||
            (direction==Direction::Buy&&stop>=s.delta.bid as i128)||
            (direction==Direction::Sell&&stop<=s.delta.ask as i128){return Err("protective_stop_invalid")}
        prepared.stop_micro=Some(stop as i64);
        prepared.body["bracket_stop_loss_price"]=json!(format!("{}.{:06}",stop/1_000_000,stop%1_000_000));
    }
    let prepared=with_marketable_ioc(p,s,prepared).ok_or("ioc_price_band_or_marketability_rejected")?;
    if now>=prepared.valid_until_ns{return Err("signal_expired_before_post")}
    Ok(prepared)
}
pub fn report(now:u64,ready:bool,available:Option<i64>,fresh:bool,preview:Option<&Prepared>,reason:&str)->Value{report_config(now,ready,available,fresh,preview,reason,LiveConfig::default())}
pub fn report_config(now:u64,ready:bool,available:Option<i64>,fresh:bool,preview:Option<&Prepared>,reason:&str,c:LiveConfig)->Value{
    // Keep UI percentages derived from the same integer thresholds used by execution.
    json!({"mode":"live_btc_preflight","exchange":"delta_india_production","asset":"BTC","strategy":"lead-lag-b-bid-ask","state":reason,"updated_ns":now.to_string(),"updated_ms":now/1_000_000,"capital_micro":c.capital_micro,"minimum_available_micro":c.capital_micro,"lots":c.lots,"leverage":c.leverage,"entry_gap_ppm":LIVE_ENTRY_GAP_PPM,"entry_gap_pct":LIVE_ENTRY_GAP_PPM as f64/10_000.0,"exit_gap_quarter_ppm":LIVE_EXIT_GAP_QUARTER_PPM,"exit_gap_pct":LIVE_EXIT_GAP_QUARTER_PPM as f64/40_000.0,"daily_loss_micro":c.daily_loss_micro,"margin_mode":"isolated","account_preflight_verified":ready,"available_micro":available,"signal_fresh":fresh,"order_candidate":preview.map(|p|json!({"size":p.intent.size,"side":p.body["side"],"reduce_only":p.intent.reduce_only,"reserve_micro":p.reserve_micro,"limit_micro":p.limit_micro,"stop_micro":p.stop_micro})),"orders_enabled":false,"actual_entries":null,"actual_closed":null,"actual_net_micro":null,"execution_validation_required":true})
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn config_defaults_and_validation(){
        let read=|items:&[(&str,&str)]|LiveConfig::parse(|key|Ok(items.iter().find(|(k,_)|*k==key).map(|(_,v)|v.to_string())));
        assert_eq!(read(&[]).unwrap(),LiveConfig::default());
        let c=read(&[("HFT_LIVE_CAPITAL_USD","20.50"),("HFT_LIVE_LEVERAGE","5"),("HFT_LIVE_ENTRY_GAP","150"),("HFT_LIVE_EXIT_GAP","30"),("HFT_LIVE_DAILY_LOSS_USD","2")]).unwrap();
        assert_eq!((c.capital_micro,c.leverage,c.lots,c.daily_loss_micro),(20_500_000,5,LOTS,2_000_000));
        for (k,v) in [("HFT_LIVE_CAPITAL_USD","NaN"),("HFT_LIVE_LOTS","6"),("HFT_LIVE_LEVERAGE","51"),("HFT_LIVE_MARGIN_MODE","cross"),("HFT_LIVE_DAILY_LOSS_USD","0")]{assert!(read(&[(k,v)]).is_err());}
        let configured_50x=LiveConfig{leverage:50,..LiveConfig::default()};
        assert!(configured_50x.valid_for_journal());
        assert!(configured_50x.valid());
        assert_eq!(read(&[("HFT_LIVE_LEVERAGE","50")]).unwrap().leverage,50);
        assert!(read(&[("HFT_LIVE_LEVERAGE","51")]).is_err());
    }
    #[test]fn configurable_lots_budget_and_reduce_only_size(){
        let t=1_000_000_000;let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let p=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let c=LiveConfig{capital_micro:50_000_000,lots:5,..LiveConfig::default()};
        let s=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let a=plan_config(p,s,t,50_000_000,0,false,"multi",c).unwrap();assert_eq!(a.intent.size,5);
        assert!(a.reserve_micro>5_000_000&&a.reserve_micro<6_000_000); // 50x margin plus modeled entry fees
        let low_available=plan_config(p,s,t,10_000_000,0,false,"multi",c).unwrap();
        assert_eq!(low_available.reserve_micro,a.reserve_micro); // availability no longer gates Live admission
        let s=Signal::new(Asset::Btc,q,q,t).unwrap();
        for owned in [-3,2]{let a=plan_config(p,s,t,0,owned,false,"exit",c).unwrap();assert_eq!(a.intent.size,owned.abs());assert!(a.intent.reduce_only);assert_eq!(a.body["time_in_force"],"ioc");
            #[cfg(feature="live-orders")]assert!(submission_shape_config(&a,t,c));
        }
    }
    #[test]fn live_btc_percentage_gaps_are_exact(){
        let q=|bid,ask|crate::Quote{bid,ask,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:1,received_ns:1,sequence:1};
        let price=50_000_000_000i64;
        let delta=q(price,price);
        let entry=price*LIVE_ENTRY_GAP_PPM as i64/1_000_000;
        let exit=price*LIVE_EXIT_GAP_QUARTER_PPM as i64/4_000_000;
        let signal=|offset|Signal::new(Asset::Btc,q(price+offset,price+offset),delta,1).unwrap();
        let c=LiveConfig::default();
        assert_eq!(c.action(signal(entry),0),Action::OpenLong);
        assert_eq!(c.action(signal(entry-1),0),Action::Hold);
        assert_eq!(c.action(signal(-entry),0),Action::OpenShort);
        assert_eq!(c.action(signal(-entry+1),0),Action::Hold);
        assert_eq!(c.action(signal(exit),1),Action::CloseLong);
        assert_eq!(c.action(signal(exit+1),1),Action::Hold);
        assert_eq!(c.action(signal(-exit),-1),Action::CloseShort);
        assert_eq!(c.action(signal(-exit-1),-1),Action::Hold);
    }
    #[test]fn live_btc_gap_matches_single_paper_gap_and_demo_remains_separate(){
        assert_eq!(LIVE_ENTRY_GAP_PPM as i128,crate::leadlag::ENTRY_GAP_PPM);
        assert_eq!(LIVE_EXIT_GAP_QUARTER_PPM as i128,crate::leadlag::EXIT_GAP_QUARTER_PPM);
        assert_eq!(crate::leadlag::ENTRY_GAP_PPM,1667);
        assert_eq!(crate::leadlag::EXIT_GAP_QUARTER_PPM,1667);
        assert_eq!(crate::leadlag::DEMO_ENTRY_GAP_PPM,1250);
        assert_eq!(crate::leadlag::DEMO_EXIT_GAP_QUARTER_PPM,1250);
        let q=|bid,ask|crate::Quote{bid,ask,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:1,received_ns:1,sequence:1};
        let price=50_000_000_000i64;
        let entry=price*LIVE_ENTRY_GAP_PPM as i64/1_000_000;
        let long_entry=Signal::new(Asset::Btc,q(price+entry,price+entry),q(price,price),1).unwrap();
        let short_entry=Signal::new(Asset::Btc,q(price-entry,price-entry),q(price,price),1).unwrap();
        let live=LiveConfig::default();
        assert_eq!(live.action(long_entry,0),long_entry.evaluate().flat);
        assert_eq!(live.action(short_entry,0),short_entry.evaluate().flat);
    }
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
        assert!(verify_leverage(&ok(json!({"product_id":12,"leverage":"50"})),12).is_ok());
        assert!(verify_leverage(&ok(json!({"product_id":12,"leverage":"10"})),12).is_err());
    }
    #[test]fn symmetric_ioc_limit_bands_are_inclusive_and_fail_closed(){
        let scale=1_000_000i128;
        let bid=50_000_000_000i128;
        let ask=50_001_000_000i128;
        let buy_low=ask*(scale-LIVE_IOC_BUY_FAVOURABLE_PPM as i128)/scale;
        let buy_high=ask*(scale+LIVE_IOC_BUY_ADVERSE_PPM as i128)/scale;
        let sell_low=bid*(scale-LIVE_IOC_SELL_ADVERSE_PPM as i128)/scale;
        let sell_high=bid*(scale+LIVE_IOC_SELL_FAVOURABLE_PPM as i128)/scale;
        assert!(within_ioc_limit_band(Direction::Buy,buy_low,bid,ask));
        assert!(within_ioc_limit_band(Direction::Buy,buy_high,bid,ask));
        assert!(!within_ioc_limit_band(Direction::Buy,buy_low-1,bid,ask));
        assert!(!within_ioc_limit_band(Direction::Buy,buy_high+1,bid,ask));
        assert!(within_ioc_limit_band(Direction::Sell,sell_low,bid,ask));
        assert!(within_ioc_limit_band(Direction::Sell,sell_high,bid,ask));
        assert!(!within_ioc_limit_band(Direction::Sell,sell_low-1,bid,ask));
        assert!(!within_ioc_limit_band(Direction::Sell,sell_high+1,bid,ask));
        assert!(!within_ioc_limit_band(Direction::Buy,0,bid,ask));
    }
    #[test]fn all_live_directions_use_bounded_marketable_limit_ioc(){
        let p=Product{asset:Asset::Btc,id:12,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590};
        let t=1_000_000_000;
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let higher=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let lower=Signal::new(Asset::Btc,crate::Quote{bid:q.bid-150_000_000,ask:q.ask-150_000_000,..q},q,t).unwrap();
        let flat=Signal::new(Asset::Btc,q,q,t).unwrap();
        let config=LiveConfig::default();
        let buy=plan_config(p,higher,t,CAPITAL_MICRO,0,false,"ioc-buy",config).unwrap();
        let sell=plan_config(p,lower,t,CAPITAL_MICRO,0,false,"ioc-sell",config).unwrap();
        let close_long=plan_config(p,flat,t,CAPITAL_MICRO,1,false,"ioc-close-long",config).unwrap();
        let close_short=plan_config(p,flat,t,CAPITAL_MICRO,-1,false,"ioc-close-short",config).unwrap();
        for order in [&buy,&sell,&close_long,&close_short]{
            assert_eq!(order.body["order_type"],"limit_order");
            assert_eq!(order.body["time_in_force"],"ioc");
            assert_eq!(order.body["post_only"],false);
            assert_eq!(positive_fixed(&order.body["limit_price"],6),Some(order.limit_micro));
            assert!(order.limit_micro>0);
            #[cfg(feature="live-orders")]assert!(submission_shape_config(order,t,config));
        }
        // A buy must cross the current ask, but cannot pay more than the 10 bp adverse cap.
        assert_eq!(buy.intent.side,Direction::Buy);
        assert!(!buy.intent.reduce_only);
        assert!(buy.limit_micro>=q.ask);
        assert!((buy.limit_micro as i128)<=q.ask as i128*10_010/10_000);
        // A sell must cross the current bid, while staying within the 10 bp adverse cap.
        assert_eq!(sell.intent.side,Direction::Sell);
        assert!(!sell.intent.reduce_only);
        assert!(sell.limit_micro<=q.bid);
        assert!((sell.limit_micro as i128)>=((q.bid as i128*9_990+9_999)/10_000));
        assert_eq!(buy.limit_micro,50_051_000_000); // $50,001 ask +0.10%, rounded down to $0.10 tick.
        assert_eq!(sell.limit_micro,49_950_000_000); // $50,000 bid -0.10%, rounded up to $0.10 tick.
        assert_eq!(close_long.intent.side,Direction::Sell);
        assert!(close_long.intent.reduce_only);
        assert_eq!(close_long.body["reduce_only"],true);
        assert!(close_long.limit_micro<=q.bid);
        assert_eq!(close_short.intent.side,Direction::Buy);
        assert!(close_short.intent.reduce_only);
        assert_eq!(close_short.body["reduce_only"],true);
        assert!(close_short.limit_micro>=q.ask);
        assert!(close_long.body.get("bracket_stop_loss_price").is_none());
        assert!(close_short.body.get("bracket_stop_loss_price").is_none());
    }
    #[test]fn signal_plan_uses_only_btc_and_one_lot(){
        let p=Product{asset:Asset::Btc,id:12,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590};
        let t=1_000_000_000;let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let s=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let a=plan(p,s,t,CAPITAL_MICRO,0,false,"live-test").unwrap();
        assert_eq!(a.body["size"],1);assert_eq!(a.body["reduce_only"],false);
        #[cfg(feature="live-orders")]{
            assert!(submission_shape(&a,t));
            let mut wrong_cap=a.clone();wrong_cap.price_cap_ppm=LIVE_IOC_PRICE_CAP_PPM+1;
            assert!(!submission_shape(&wrong_cap,t));
            let mut non_marketable=a.clone();non_marketable.reference_ask_micro=a.limit_micro+1;
            assert!(!submission_shape(&non_marketable,t));
            for (key,value) in [("size",json!(2)),("side",json!("sell")),("time_in_force",json!("gtc")),("order_type",json!("market_order")),("post_only",json!(true)),("bracket_stop_trigger_method",json!("last_traded_price")),("bracket_stop_loss_price",json!("1")),("limit_price",json!("1"))]{
                let mut bad=a.clone();bad.body[key]=value;assert!(!submission_shape(&bad,t),"{key}");
            }
            let mut expired=a.clone();expired.valid_until_ns=0;
            assert!(submission_shape(&expired,a.valid_until_ns));
        }
        assert!(a.limit_micro-a.stop_micro.unwrap()<=1_000_000_000);
        assert!(plan(p,s,t,CAPITAL_MICRO,0,true,"live-test").is_none());
        assert!(plan(p,s,t,1,0,false,"live-test").is_some()); // cached availability is not a pre-entry gate
        // A quote that expired before admission is not journaled or submitted.
        assert!(plan(p,s,t+crate::leadlag::MAX_AGE_NS+1,CAPITAL_MICRO,0,false,"live-test").is_none());
        let x=Signal::new(Asset::Btc,q,q,t).unwrap();
        assert_eq!(plan(p,x,t,0,1,false,"live-exit").unwrap().body["reduce_only"],true);
        assert!(plan(p,Signal{asset:Asset::Eth,..s},t,CAPITAL_MICRO,0,false,"live-test").is_none());
        assert_eq!(report(t,true,Some(CAPITAL_MICRO),true,Some(&a),"preview")["orders_enabled"],false);
    }
    #[test]fn ioc_price_snapshot_records_signal_book_and_limit_distance(){
        let p=Product{asset:Asset::Btc,id:12,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590};
        let t=1_000_000_000u64;
        let delta=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:250_000_000,ask_size:400_000_000,exchange_ns:t,received_ns:t,sequence:7};
        let binance=crate::Quote{bid:50_150_000_000,ask:50_151_000_000,bid_size:500_000_000,ask_size:600_000_000,exchange_ns:t,received_ns:t,sequence:9};
        let signal=Signal::new(Asset::Btc,binance,delta,t).unwrap();
        let prepared=plan_config(p,signal,t,CAPITAL_MICRO,0,false,"snapshot-buy",LiveConfig::default()).unwrap();
        let snapshot=ioc_price_snapshot(signal,&prepared,p.tick_micro,"signal_admission",t+25);
        assert_eq!(snapshot["delta_quote"]["bid_micro"],delta.bid);
        assert_eq!(snapshot["delta_quote"]["ask_micro"],delta.ask);
        assert_eq!(snapshot["delta_quote"]["ask_size_raw"],delta.ask_size);
        assert_eq!(snapshot["execution_reference_price_micro"],delta.ask);
        assert_eq!(snapshot["executable_top_of_book_size_raw"],delta.ask_size);
        assert_eq!(snapshot["limit_offset_from_reference_ppm"],1_000);
        assert_eq!(snapshot["adverse_offset_ppm"],1_000);
        assert_eq!(snapshot["max_adverse_limit_ppm"],LIVE_IOC_PRICE_CAP_PPM);
        assert_eq!(snapshot["limit_marketable_on_captured_bbo"],true);
        assert_eq!(snapshot["phase"],"signal_admission");
        assert_eq!(snapshot["delta_quote_receive_age_ns"],25);

        let lower_binance=crate::Quote{bid:delta.bid-150_000_000,ask:delta.ask-150_000_000,..binance};
        let short_signal=Signal::new(Asset::Btc,lower_binance,delta,t).unwrap();
        let short_prepared=plan_config(p,short_signal,t,CAPITAL_MICRO,0,false,"snapshot-sell",LiveConfig::default()).unwrap();
        let short_snapshot=ioc_price_snapshot(short_signal,&short_prepared,p.tick_micro,"signal_admission",t+25);
        assert_eq!(short_prepared.intent.side,Direction::Sell);
        assert_eq!(short_snapshot["execution_reference_price_micro"],delta.bid);
        assert_eq!(short_snapshot["limit_offset_from_reference_ppm"],-1_000);
        assert_eq!(short_snapshot["adverse_offset_ppm"],1_000);
        assert_eq!(short_snapshot["max_adverse_limit_ppm"],LIVE_IOC_PRICE_CAP_PPM);
        assert_eq!(short_snapshot["limit_marketable_on_captured_bbo"],true);
    }
    #[test]fn terminal_quote_snapshot_shows_when_the_original_limit_is_no_longer_marketable(){
        let t=1_000_000_000u64;
        let before=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:250_000_000,ask_size:400_000_000,exchange_ns:t,received_ns:t,sequence:7};
        let binance_before=crate::Quote{bid:50_150_000_000,ask:50_151_000_000,bid_size:500_000_000,ask_size:600_000_000,exchange_ns:t,received_ns:t,sequence:9};
        let signal_before=Signal::new(Asset::Btc,binance_before,before,t).unwrap();
        let product=Product{asset:Asset::Btc,id:12,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590};
        let prepared=plan_config(product,signal_before,t,CAPITAL_MICRO,0,false,"cancel-snapshot",LiveConfig::default()).unwrap();
        assert_eq!(prepared.intent.side,Direction::Buy);

        // At terminal confirmation the synchronized book has moved above the
        // exact buy limit sent earlier, explaining a possible no-match IOC.
        let after=crate::Quote{bid:50_149_000_000,ask:50_150_000_000,bid_size:125_000_000,ask_size:175_000_000,exchange_ns:t+300_000_000,received_ns:t+310_000_000,sequence:11};
        let binance_after=crate::Quote{bid:50_299_000_000,ask:50_300_000_000,bid_size:450_000_000,ask_size:550_000_000,exchange_ns:t+300_000_000,received_ns:t+310_000_000,sequence:13};
        let signal_after=Signal::new(Asset::Btc,binance_after,after,t+310_000_000).unwrap();
        let snapshot=ioc_signal_snapshot(signal_after,prepared.intent.side,prepared.intent.size,
            prepared.limit_micro,product.tick_micro,"terminal_confirmation",t+320_000_000);
        assert_eq!(snapshot["phase"],"terminal_confirmation");
        assert_eq!(snapshot["limit_price_micro"],prepared.limit_micro);
        assert_eq!(snapshot["delta_quote"]["ask_micro"],after.ask);
        assert_eq!(snapshot["delta_quote"]["ask_size_raw"],after.ask_size);
        assert_eq!(snapshot["limit_marketable_on_captured_bbo"],false);
        assert_eq!(snapshot["signal_age_ns"],10_000_000);
        assert_eq!(snapshot["delta_quote_receive_age_ns"],10_000_000);
        assert_eq!(snapshot["binance_delta_exchange_skew_ns"],0);
    }
}
