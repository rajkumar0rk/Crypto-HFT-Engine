//! Read-only exchange evidence for Step 3. No order submission, cancellation,
//! margin changes or automatic recovery. Missing evidence never means zero.
use crate::{demo_order::{Product,terminal_evidence},leadlag::Asset,leadlag_execution::{Intent,OrderEvidence,Direction,LOTS},execution::{Testnet,read_leverage}};
use reqwest::Method;
use serde_json::Value;
use std::collections::HashSet;
type R<T>=Result<T,Box<dyn std::error::Error>>;
fn u(v:&Value)->Option<u64>{v.as_u64().or_else(||v.as_str()?.parse().ok())}
fn n(v:&Value)->Option<i32>{v.as_i64().and_then(|x|i32::try_from(x).ok()).or_else(||v.as_str()?.parse().ok())}
fn signed_decimal(v:&Value)->Option<i64>{
    let s=v.as_str()?;
    if let Some(s)=s.strip_prefix('-'){crate::fixed(s,8)?.checked_neg()}else{crate::fixed(s,8)}
}
fn price(v:&Value)->Option<i64>{
    // Preserve the exchange's eight decimal precision. For safety checks
    // the caller rounds away from the liquidation boundary, not toward it.
    signed_decimal(v).filter(|p|*p>0)
}
fn symbol(a:Asset)->&'static str{if a==Asset::Btc{"BTCUSD"}else{"ETHUSD"}}
fn result(v:&Value)->R<&Value>{
    if v.get("success").and_then(Value::as_bool)!=Some(true){return Err("unsuccessful exchange evidence".into())}
    v.get("result").ok_or_else(||"missing exchange result".into())
}
fn rows(v:&Value)->R<&Vec<Value>>{result(v)?.as_array().ok_or_else(||"invalid result array".into())}
fn complete(v:&Value)->R<bool>{
    match v.get("meta").and_then(|m|m.get("after")){
        None|Some(Value::Null)=>Ok(true),
        Some(Value::String(s))=>Ok(s.is_empty()),
        _=>Err("invalid pagination cursor".into())
    }
}
#[derive(Debug,Clone,serde::Serialize,serde::Deserialize)]
pub struct FillReceipt{pub id:String,pub lots:i32,pub price_e8:i64,pub commission_e8:i64,pub created_at:String}
#[derive(Debug,serde::Serialize,serde::Deserialize)]
pub struct FundingReceipt{pub id:u64,pub product_id:u64,pub amount_e8:i64,pub created_at:String}
#[derive(Debug,Clone,Default,serde::Serialize,serde::Deserialize)]
pub struct OrderDiagnostics{
    pub cancellation_reason:Option<String>,
    pub created_us:Option<u64>,pub updated_us:Option<u64>,
    pub time_in_force:Option<String>,
}
fn order_diagnostics(o:&Value)->OrderDiagnostics{
    let ts=|key:&str|o.get(key).and_then(u).filter(|t|*t>=1_000_000_000_000_000&&*t<10_000_000_000_000_000);
    let token=|key:&str|o.get(key).and_then(Value::as_str).filter(|s|!s.is_empty()&&s.len()<=64&&s.bytes().all(|c|c.is_ascii_lowercase()||c.is_ascii_digit()||c==b'_')).map(str::to_owned);
    OrderDiagnostics{cancellation_reason:if o["state"]=="cancelled"{token("cancellation_reason")}else{None},created_us:ts("created_at"),updated_us:ts("updated_at"),time_in_force:token("time_in_force")}
}
#[derive(Debug,serde::Serialize,serde::Deserialize)]
pub struct Evidence{
    pub order:OrderEvidence,pub exchange_order_id:u64,pub fills:Vec<FillReceipt>,
    pub actual_lots:i32,pub protection_verified:bool,pub isolated_verified:bool,
    pub available_e8:i64,pub observed_ns:u64,
    #[serde(default,skip_serializing_if="Option::is_none")] pub order_diagnostics:Option<OrderDiagnostics>,
}
fn order(v:&Value,i:&Intent,account:u64,asset:Asset)->R<(OrderEvidence,u64)>{
    let o=result(v)?;
    if o.get("user_id").and_then(u)!=Some(account)||o.get("product_symbol").and_then(Value::as_str)!=Some(symbol(asset)){return Err("foreign order evidence".into())}
    let e=terminal_evidence(o).ok_or("order not terminal")?;
    if i.reduce_only&&o.get("stop_order_type").and_then(Value::as_str).is_none()&&
        (o.get("order_type").and_then(Value::as_str)!=Some("market_order")||o.get("time_in_force").and_then(Value::as_str)!=Some("ioc")){
        return Err("reduce-only market exit is not explicitly IOC".into())
    }
    if e.id!=i.id||e.product_id!=i.product_id||e.side!=i.side||e.size!=i.size||e.reduce_only!=i.reduce_only{return Err("order identity mismatch".into())}
    Ok((e,o.get("id").and_then(u).filter(|v|*v>0).ok_or("missing exchange order id")?))
}
pub(crate) fn fills(rows:&[Value],i:&Intent,e:&OrderEvidence,oid:u64,asset:Asset)->R<Vec<FillReceipt>>{
    let mut ids=HashSet::new();let mut sum=0i32;let mut out=Vec::new();
    for f in rows{
        let order_id=f.get("order_id").and_then(u).ok_or("missing fill order identity")?;
        if order_id!=oid{continue}
        if f.get("product_id").and_then(u)!=Some(i.product_id)||f.get("product_symbol").and_then(Value::as_str)!=Some(symbol(asset))||
            f.get("side").and_then(Value::as_str)!=Some(if i.side==Direction::Buy{"buy"}else{"sell"})||
            f.get("fill_type").and_then(Value::as_str)!=Some("normal")||f.get("settling_asset_symbol").and_then(Value::as_str)!=Some("USD"){return Err("foreign or unsupported fill".into())}
        let id=f.get("id").and_then(Value::as_str).filter(|s|!s.is_empty()).ok_or("missing fill id")?;
        if !ids.insert(id){return Err("duplicate fill id".into())}
        let lots=f.get("size").and_then(n).filter(|s|*s>0&&*s<=LOTS).ok_or("invalid fill lots")?;
        sum=sum.checked_add(lots).ok_or("fill sum overflow")?;
        let commission=f.get("commission").and_then(signed_decimal).ok_or("missing or unsupported commission precision")?;
        out.push(FillReceipt{id:id.to_owned(),lots,price_e8:f.get("price").and_then(price).ok_or("missing fill price")?,commission_e8:commission,
            created_at:f.get("created_at").and_then(Value::as_str).filter(|s|!s.is_empty()).ok_or("missing fill timestamp")?.to_owned()});
    }
    if sum!=e.filled{return Err("fill quantity incomplete or inconsistent".into())}
    Ok(out)
}
fn funding(rows:&[Value],pid:u64)->R<Vec<FundingReceipt>>{
    let mut ids=HashSet::new();let mut out=Vec::new();
    for f in rows{
        let product=f.get("product_id").and_then(u).ok_or("missing funding product")?;
        if product!=pid{continue}
        if f.get("transaction_type").and_then(Value::as_str)!=Some("funding")||f.get("asset_symbol").and_then(Value::as_str)!=Some("USD"){return Err("unsupported funding evidence".into())}
        let id=f.get("id").and_then(u).filter(|x|*x>0).ok_or("missing funding id")?;
        if !ids.insert(id){return Err("duplicate funding transaction".into())}
        out.push(FundingReceipt{id,product_id:pid,amount_e8:f.get("amount").and_then(signed_decimal).ok_or("missing funding amount")?,
            created_at:f.get("created_at").and_then(Value::as_str).filter(|s|!s.is_empty()).ok_or("missing funding timestamp")?.to_owned()});
    }
    // An empty vector is an observation, not proof that funding was zero.
    Ok(out)
}
pub(crate) fn position(v:&Value)->R<i32>{
    result(v)?.get("size").and_then(n).filter(|x|x.unsigned_abs()<=LOTS as u32).ok_or_else(||"invalid real-time position".into())
}
// Split complete multi-product risk responses without dropping foreign rows
// or concealing a pagination cursor. The existing per-lane validator still
// verifies identity, position size, and protective stop.
pub(crate) fn split_risk(v:&Value,products:[u64;2],account:u64)->R<[Value;2]>{
    if products[0]==0||products[1]==0||products[0]==products[1]||!complete(v)?{return Err("incomplete batched risk evidence".into())}
    let mut lanes:[Vec<Value>;2]=[Vec::new(),Vec::new()];
    for row in rows(v)?{
        let id=row.get("product_id").and_then(u).ok_or("missing batched risk product")?;
        let i=products.iter().position(|p|*p==id).ok_or("foreign batched risk product")?;
        if row.get("user_id").and_then(u)!=Some(account){return Err("foreign batched risk account".into())}
        lanes[i].push(row.clone());
    }
    Ok(lanes.map(|result|serde_json::json!({"success":true,"result":result})))
}
#[cfg(test)]
#[test]
fn batch_risk_split_rejects_foreign_and_incomplete_rows(){
    let v=serde_json::json!({"success":true,"result":[{"product_id":12,"user_id":42},{"product_id":13,"user_id":42}]});
    let a=split_risk(&v,[12,13],42).unwrap();
    assert_eq!(a[0]["result"][0]["product_id"],12);
    assert_eq!(a[1]["result"][0]["product_id"],13);
    let mut bad=v.clone();bad["meta"]=serde_json::json!({"after":"next"});
    assert!(split_risk(&bad,[12,13],42).is_err());
    bad=v.clone();bad["result"][0]["user_id"]=serde_json::json!(43);
    assert!(split_risk(&bad,[12,13],42).is_err());
    bad=v.clone();bad["result"][0]["product_id"]=serde_json::json!(99);
    assert!(split_risk(&bad,[12,13],42).is_err());
}
fn risk_price_micro(v:&Value,ceil:bool)->Option<i64>{
    let s=v.as_str()?;
    let (whole,fraction)=s.split_once('.').unwrap_or((s,""));
    if whole.is_empty()||!whole.bytes().all(|b|b.is_ascii_digit())||!fraction.bytes().all(|b|b.is_ascii_digit()){return None}
    let k=fraction.len().min(6);
    let base=crate::fixed(&format!("{whole}.{}",&fraction[..k]),6)?;
    let rounded=base.checked_add(i64::from(ceil&&fraction.as_bytes()[k..].iter().any(|b|*b!=b'0')))?;
    (rounded>0).then_some(rounded)
}
#[cfg(test)]
#[test]
fn risk_rounding_is_conservative(){
    let v=serde_json::json!("45000.0000000001");
    assert_eq!(risk_price_micro(&v,true),Some(45000000001));
    assert_eq!(risk_price_micro(&v,false),Some(45000000000));
    assert!(risk_price_micro(&serde_json::json!("45000.bad"),true).is_none());
}
pub(crate) fn protection(v:&Value,orders:&Value,product:Product,account:u64,actual:i32)->R<bool>{
    if !complete(v)?||!complete(orders)?{return Err("incomplete risk evidence".into())}
    let positions=rows(v)?;let active=rows(orders)?;
    for o in active{
        if o.get("user_id").and_then(u)!=Some(account)||o.get("product_id").and_then(u)!=Some(product.id){return Err("foreign active order".into())}
    }
    if actual==0{
        if positions.iter().any(|p|p.get("size").and_then(n)!=Some(0)||p.get("product_id").and_then(u)!=Some(product.id)||p.get("user_id").and_then(u)!=Some(account))||!active.is_empty(){return Err("flat position has delayed or residual order evidence".into())}
        return Ok(false)
    }
    if positions.len()!=1{return Err("margin position not uniquely identified".into())}
    let p=&positions[0];
    if p.get("user_id").and_then(u)!=Some(account)||p.get("product_id").and_then(u)!=Some(product.id)||
        p.get("product_symbol").and_then(Value::as_str)!=Some(symbol(product.asset))||p.get("size").and_then(n)!=Some(actual)||
        p.get("margin_mode").and_then(Value::as_str)!=Some("isolated")||p.get("auto_topup").and_then(Value::as_bool)!=Some(false){return Err("position identity or isolated margin mismatch".into())}
    // Risk prices can carry more than eight decimal places. Round directly
    // to micro-USD away from the unsafe boundary, without changing receipt precision.
    let liq=risk_price_micro(&p["liquidation_price"],actual>0).ok_or("missing liquidation price")?;
    let mark=risk_price_micro(&p["mark_price"],actual<0).ok_or("missing mark price")?;
    // A second active order or an unverified bracket is not safe evidence.
    Ok(active.len()==1&&product.verify_stop(&active[0],actual,liq,mark))
}
// Available margin is a conservative budget, not an accounting receipt.
// Accept extra fractional precision by rounding down, never up.
fn available_e8(v:&Value)->Option<i64>{
    let s=v.as_str()?;
    let (whole,fraction)=s.split_once('.').unwrap_or((s,""));
    if whole.is_empty()||!whole.bytes().all(|b|b.is_ascii_digit())||!fraction.bytes().all(|b|b.is_ascii_digit()){return None}
    crate::fixed(&format!("{whole}.{}",&fraction[..fraction.len().min(8)]),8)
}
#[cfg(test)]
#[test]
fn available_margin_precision_never_overstates_balance(){
    use serde_json::json;
    let wallet_row=|balance:Value|json!({"success":true,"result":[{"user_id":42,"asset_symbol":"USD","available_balance":balance}]});
    assert_eq!(wallet(&wallet_row(json!("73.123456789123")),42).unwrap(),7312345678);
    assert_eq!(wallet(&wallet_row(json!("0.000000009")),42).unwrap(),0);
    assert!(wallet(&wallet_row(json!("-0.000000001")),42).is_err());
    assert!(wallet(&wallet_row(json!("73.123x")),42).is_err());
    assert!(wallet(&wallet_row(json!("73.123456789123")),43).is_err());
}
pub(crate) fn wallet(v:&Value,account:u64)->R<i64>{
    let a=rows(v)?.iter().filter(|r|r.get("asset_symbol").and_then(Value::as_str)==Some("USD")).collect::<Vec<_>>();
    if a.len()!=1||a[0].get("user_id").and_then(u)!=Some(account){return Err("wallet account identity mismatch".into())}
    a[0].get("available_balance").and_then(available_e8).ok_or_else(||"invalid available wallet balance".into())
}
// Bounded GET-only pagination. Exceeding the bound leaves evidence incomplete.
pub(crate) async fn all(t:&Testnet,path:&str,query:&str)->R<Vec<Value>>{
    let mut out=Vec::new();let mut seen=HashSet::new();let mut q=query.to_owned();
    for _ in 0..16{
        let v=t.request(Method::GET,path,&q,"").await?;
        out.extend(rows(&v)?.iter().cloned());
        if complete(&v)?{return Ok(out)}
        let cursor=v["meta"]["after"].as_str().ok_or("invalid cursor")?;
        if cursor.len()>1024||!seen.insert(cursor.to_owned()){return Err("pagination loop".into())}
        let mut url=reqwest::Url::parse(&format!("https://invalid.example/{query}"))?;
        url.query_pairs_mut().append_pair("after",cursor);
        q=format!("?{}",url.query().ok_or("invalid query")?);
    }
    Err("pagination limit reached; evidence incomplete".into())
}
pub(crate) async fn reconcile(t:&Testnet,account:u64,product:Product,i:&Intent,start_us:u64)->R<Evidence>{
    reconcile_ack(t,account,product,i,start_us,None).await
}
pub(crate) async fn reconcile_ack(t:&Testnet,account:u64,product:Product,i:&Intent,start_us:u64,ack:Option<u64>)->R<Evidence>{
    reconcile_ack_hint(t,account,product,i,start_us,ack,None).await
}
// Cache only immutable, identity-checked terminal order and complete fill
// receipts. Never cache wallet, position, leverage or stop evidence across
// attempts. A different intent, account, start or acknowledgement invalidates it.
#[derive(Default)]
pub(crate) struct ReceiptCache{
    key:Option<(u64,Intent,u64,Option<u64>)>,
    terminal:Option<(OrderEvidence,u64,OrderDiagnostics)>,
    fills:Option<Vec<FillReceipt>>,
}
impl ReceiptCache{
    fn bind(&mut self,account:u64,i:&Intent,start:u64,ack:Option<u64>){
        let key=(account,i.clone(),start,ack);
        if self.key.as_ref()!=Some(&key){*self=Self{key:Some(key),..Default::default()};}
    }
}
/// Immutable terminal order identity, independent of wallet or fee evidence.
#[derive(Debug,Clone,serde::Serialize,serde::Deserialize)]
pub(crate) struct TerminalReceipt{
    pub order:OrderEvidence,pub exchange_order_id:u64,pub diagnostics:OrderDiagnostics,
}
impl TerminalReceipt{
    pub(crate) fn matches(&self,i:&Intent)->bool{
        let o=&self.order;
        self.exchange_order_id>0&&o.id==i.id&&o.product_id==i.product_id&&o.side==i.side&&o.size==i.size&&o.reduce_only==i.reduce_only&&
        o.filled>=0&&o.filled<=o.size&&match o.terminal{
            crate::leadlag_execution::Terminal::Filled=>o.filled==o.size,
            crate::leadlag_execution::Terminal::Cancelled=>true,
        }
    }
}
pub(crate) fn terminal_receipt(v:&Value,i:&Intent,account:u64,asset:Asset)->R<TerminalReceipt>{
    let (o,id)=order(v,i,account,asset)?;
    let receipt=TerminalReceipt{order:o,exchange_order_id:id,diagnostics:order_diagnostics(result(v)?)};
    if !receipt.matches(i){return Err("invalid terminal receipt".into())}Ok(receipt)
}

/// Live BTC uses a strictly bounded marketable limit IOC for both entries and
/// reduce-only exits. Keep this validator separate from Demo's market-order
/// contract so a Live format change cannot weaken Demo reconciliation.
pub(crate) fn live_limit_ioc_terminal_receipt(
    v:&Value,i:&Intent,account:u64,expected_body:&Value
)->R<TerminalReceipt>{
    let o=result(v)?;
    if o.get("user_id").and_then(u)!=Some(account)||
       o.get("product_symbol").and_then(Value::as_str)!=Some("BTCUSD"){
        return Err("foreign Live BTC order evidence".into())
    }
    let expected_side=if i.side==Direction::Buy{"buy"}else{"sell"};
    if expected_body["order_type"]!="limit_order"||expected_body["time_in_force"]!="ioc"||
       expected_body["post_only"]!=false||expected_body["reduce_only"]!=i.reduce_only||
       expected_body["product_id"]!=i.product_id||expected_body["size"]!=i.size||
       expected_body["side"]!=expected_side||expected_body["client_order_id"]!=i.id{
        return Err("submitted Live BTC payload is not the expected marketable limit IOC".into())
    }
    // Delta's order response may omit optional request flags. If it echoes a
    // value, reject contradictions; the persisted signed payload is authoritative
    // for fields that the response schema does not echo.
    if o.get("order_type").and_then(Value::as_str)!=Some("limit_order")||
       o.get("time_in_force").is_some_and(|v|v.as_str()!=Some("ioc"))||
       o.get("post_only").is_some_and(|v|v.as_bool()!=Some(false))||
       o.get("reduce_only").and_then(Value::as_bool)!=Some(i.reduce_only){
        return Err("exchange Live BTC order contradicts the submitted limit IOC".into())
    }
    let fixed=|v:&Value|v.as_str().and_then(|s|crate::fixed(s,6)).filter(|p|*p>0);
    let expected=fixed(expected_body.get("limit_price").ok_or("missing submitted Live limit price")?)
        .ok_or("invalid submitted Live limit price")?;
    let actual=fixed(o.get("limit_price").ok_or("exchange order missing limit price")?)
        .ok_or("invalid exchange Live limit price")?;
    if actual!=expected{return Err("exchange limit price differs from submitted Live intent".into())}
    let evidence=terminal_evidence(o).ok_or("Live BTC order is not terminal")?;
    if evidence.id!=i.id||evidence.product_id!=i.product_id||evidence.side!=i.side||
       evidence.size!=i.size||evidence.reduce_only!=i.reduce_only{
        return Err("Live BTC terminal order identity mismatch".into())
    }
    let receipt=TerminalReceipt{
        order:evidence,
        exchange_order_id:o.get("id").and_then(u).filter(|id|*id>0).ok_or("missing Live exchange order id")?,
        diagnostics:order_diagnostics(o),
    };
    if !receipt.matches(i){return Err("invalid Live BTC terminal receipt".into())}
    Ok(receipt)
}

#[cfg(test)]
mod live_limit_ioc_receipt_tests{
    use super::*;
    use crate::leadlag_execution::{Direction,Intent};
    use serde_json::json;
    fn intent(reduce_only:bool)->Intent{
        Intent{id:"live-ioc-1".into(),product_id:27,side:Direction::Sell,size:1,reduce_only,before:if reduce_only{1}else{0}}
    }
    fn body()->Value{
        json!({"product_id":27,"size":1,"side":"sell","order_type":"limit_order",
            "limit_price":"49999.500000","time_in_force":"ioc","post_only":false,
            "reduce_only":false,"client_order_id":"live-ioc-1"})
    }
    fn response(i:&Intent)->Value{
        json!({"success":true,"result":{"id":123,"user_id":42,"product_symbol":"BTCUSD","product_id":27,
            "client_order_id":i.id,"side":"sell","size":1,"unfilled_size":0,"reduce_only":i.reduce_only,
            "order_type":"limit_order","limit_price":"49999.5","time_in_force":"ioc","post_only":false,"state":"closed"}})
    }
    #[test]
    fn accepts_only_exact_terminal_live_limit_ioc_receipt(){
        let i=intent(false);let receipt=live_limit_ioc_terminal_receipt(&response(&i),&i,42,&body()).unwrap();
        assert_eq!(receipt.exchange_order_id,123);assert_eq!(receipt.order.filled,1);
        let mut bad=response(&i);bad["result"]["order_type"]=json!("market_order");
        assert!(live_limit_ioc_terminal_receipt(&bad,&i,42,&body()).is_err());
        let mut bad=response(&i);bad["result"]["time_in_force"]=json!("gtc");
        assert!(live_limit_ioc_terminal_receipt(&bad,&i,42,&body()).is_err());
        let mut bad=response(&i);bad["result"]["post_only"]=json!(true);
        assert!(live_limit_ioc_terminal_receipt(&bad,&i,42,&body()).is_err());
        let mut bad=response(&i);bad["result"]["limit_price"]=json!("49999.4");
        assert!(live_limit_ioc_terminal_receipt(&bad,&i,42,&body()).is_err());
        let mut bad=response(&i);bad["result"]["user_id"]=json!(43);
        assert!(live_limit_ioc_terminal_receipt(&bad,&i,42,&body()).is_err());
        let mut bad=response(&i);bad["result"]["state"]=json!("open");
        assert!(live_limit_ioc_terminal_receipt(&bad,&i,42,&body()).is_err());
        // Some Delta response variants omit optional request flags; the
        // exact signed request body remains available in the pending journal.
        let mut echoed=response(&i);
        echoed["result"].as_object_mut().unwrap().remove("time_in_force");
        echoed["result"].as_object_mut().unwrap().remove("post_only");
        assert!(live_limit_ioc_terminal_receipt(&echoed,&i,42,&body()).is_ok());
    }
    #[test]
    fn live_reduce_only_ioc_receipt_is_not_confused_with_demo_market_exit(){
        let i=intent(true);let mut b=body();b["reduce_only"]=json!(true);
        let mut v=response(&i);v["result"]["reduce_only"]=json!(true);
        assert!(live_limit_ioc_terminal_receipt(&v,&i,42,&b).is_ok());
        assert!(terminal_receipt(&v,&i,42,Asset::Btc).is_err());
    }
    #[test]
    fn live_ioc_receipts_cover_partial_and_zero_fill_cancellations(){
        let mut i=intent(false);i.size=3;
        let mut b=body();b["size"]=json!(3);
        let mut partial=response(&i);
        partial["result"]["size"]=json!(3);
        partial["result"]["unfilled_size"]=json!(2);
        partial["result"]["state"]=json!("cancelled");
        let receipt=live_limit_ioc_terminal_receipt(&partial,&i,42,&b).unwrap();
        assert_eq!(receipt.order.filled,1);
        let mut zero=partial.clone();zero["result"]["unfilled_size"]=json!(3);
        let receipt=live_limit_ioc_terminal_receipt(&zero,&i,42,&b).unwrap();
        assert_eq!(receipt.order.filled,0);
    }
    #[test]
    fn live_short_reduce_only_ioc_is_identity_checked(){
        let i=Intent{id:"live-ioc-2".into(),product_id:27,side:Direction::Buy,size:1,reduce_only:true,before:-1};
        let mut b=body();b["side"]=json!("buy");b["client_order_id"]=json!("live-ioc-2");b["reduce_only"]=json!(true);
        let mut v=response(&i);v["result"]["side"]=json!("buy");
        v["result"]["client_order_id"]=json!("live-ioc-2");v["result"]["reduce_only"]=json!(true);
        assert!(live_limit_ioc_terminal_receipt(&v,&i,42,&b).is_ok());
        v["result"]["side"]=json!("sell");
        assert!(live_limit_ioc_terminal_receipt(&v,&i,42,&b).is_err());
    }
}
#[derive(Debug,Clone,serde::Serialize,serde::Deserialize)]
pub(crate) struct ExecutionProof{
    pub receipt:TerminalReceipt,pub actual_lots:i32,pub observed_ns:u64,pub zero_fills_verified:bool,
}
#[derive(Debug,Clone,serde::Serialize,serde::Deserialize)]
pub(crate) struct DeferredReceipt{
    pub intent:Intent,pub receipt:TerminalReceipt,pub start_us:u64,pub end_us:u64,
}
impl DeferredReceipt{
    pub(crate) fn valid(&self)->bool{
        self.receipt.matches(&self.intent)&&self.receipt.order.filled>0&&self.start_us>0&&self.end_us>self.start_us&&self.end_us-self.start_us<=86_400_000_000
    }
}
/// Verify the exact terminal IOC and independently read the current position.
/// No wallet, margin, fee or fill-history dependency for a confirmed full fill.
pub(crate) async fn confirm_execution(t:&Testnet,account:u64,product:Product,i:&Intent,start_us:u64,ack:Option<u64>,posted:Option<TerminalReceipt>,hint:Option<crate::demo_private::TerminalHint>,cache:&std::cell::RefCell<ReceiptCache>)->R<ExecutionProof>{
    if i.product_id!=product.id{return Err("invalid reconciliation identity".into())}
    let now=crate::journal::utc_ns()?;
    if start_us==0||start_us>=now/1000||now/1000-start_us>86_400_000_000{return Err("invalid bounded fill time window".into())}
    cache.borrow_mut().bind(account,i,start_us,ack);
    let cached=cache.borrow().terminal.clone();
    let receipt=if let Some((order,exchange_order_id,diagnostics))=cached{TerminalReceipt{order,exchange_order_id,diagnostics}}
        else if let Some(p)=posted{p}
        else if let Some((order,exchange_order_id,diagnostics))=hint.and_then(|h|h.evidence(i,ack,start_us,now)){TerminalReceipt{order,exchange_order_id,diagnostics}}
        else{
            let v=match ack{
                Some(id) if id>0=>t.request(Method::GET,&format!("/v2/orders/{id}"),"","").await?,
                Some(_)=>return Err("reconcile_invalid_ack".into()),
                None=>t.reconcile(&i.id).await?,
            };
            terminal_receipt(&v,i,account,product.asset)?
        };
    if !receipt.matches(i)||ack.is_some_and(|id|id!=receipt.exchange_order_id){return Err("reconcile_ack_id_mismatch".into())}
    cache.borrow_mut().terminal=Some((receipt.order.clone(),receipt.exchange_order_id,receipt.diagnostics.clone()));
    let zero=receipt.order.filled==0;
    let q=format!("?product_id={}",product.id);
    // Both independent reads start only after the exact terminal IOC is known.
    // Zero fill still requires exhaustive fill evidence AND the matching position.
    let actual=if zero{
        let end_us=crate::journal::utc_ns()?/1000;
        let fq=format!("?product_ids={}&start_time={}&end_time={}&page_size=50",product.id,start_us,end_us);
        let (rows,pos)=tokio::try_join!(
            all(t,"/v2/fills",&fq),
            async{Ok::<Value,Box<dyn std::error::Error>>(t.request(Method::GET,"/v2/positions",&q,"").await?)}
        )?;
        fills(&rows,i,&receipt.order,receipt.exchange_order_id,product.asset)?;
        position(&pos)?
    }else{position(&t.request(Method::GET,"/v2/positions",&q,"").await?)?};
    let expected=i.before+if i.side==Direction::Buy{receipt.order.filled}else{-receipt.order.filled};
    if actual!=expected{return Err("real-time position does not match terminal order and fills".into())}
    Ok(ExecutionProof{receipt,actual_lots:actual,observed_ns:crate::journal::utc_ns()?,zero_fills_verified:zero})
}
pub(crate) async fn deferred_fills(t:&Testnet,a:Asset,d:&DeferredReceipt)->R<Vec<FillReceipt>>{
    if !d.valid(){return Err("invalid deferred receipt".into())}
    let end=d.end_us.min(crate::journal::utc_ns()?/1000);
    if end<=d.start_us{return Err("deferred receipt window not ready".into())}
    let fq=format!("?product_ids={}&start_time={}&end_time={}&page_size=50",d.intent.product_id,d.start_us,end);
    let rows=all(t,"/v2/fills",&fq).await?;
    fills(&rows,&d.intent,&d.receipt.order,d.receipt.exchange_order_id,a)
}
pub(crate) async fn reconcile_ack_hint(t:&Testnet,account:u64,product:Product,i:&Intent,start_us:u64,ack:Option<u64>,hint:Option<crate::demo_private::TerminalHint>)->R<Evidence>{
    let cache=std::cell::RefCell::new(ReceiptCache::default());
    reconcile_cached(t,account,product,i,start_us,ack,hint,&cache).await
}
pub(crate) async fn reconcile_cached(t:&Testnet,account:u64,product:Product,i:&Intent,start_us:u64,ack:Option<u64>,hint:Option<crate::demo_private::TerminalHint>,cache:&std::cell::RefCell<ReceiptCache>)->R<Evidence>{
    if i.product_id!=product.id||i.id.is_empty()||i.id.len()>32||!i.id.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'||b==b'_'){return Err("invalid reconciliation identity".into())}
    let now=crate::journal::utc_ns()?;
    if start_us==0||start_us>=now/1000||now/1000-start_us>86_400_000_000{return Err("invalid bounded fill time window".into())}
    let path=format!("/v2/products/{}/orders/leverage",product.id);
    let q=format!("?product_id={}",product.id);
    // Independent order/fill and position/protection chains run concurrently.
    // All evidence must still agree, and the final position check remains.
    cache.borrow_mut().bind(account,i,start_us,ack);
    // join! deliberately keeps the receipt chain alive if a mutable
    // evidence request fails. The next attempt reuses only immutable proof.
    let (receipt_result,isolated_result,leverage_result,risk_result,wallet_result)=tokio::join!(
        async{
            let cached=cache.borrow().terminal.clone();
            let (e,oid,diagnostics)=if let Some(proof)=cached{proof}else if let Some(proof)=hint.and_then(|h|h.evidence(i,ack,start_us,now)){proof}else{
                let v=match ack{
                    Some(id) if id>0=>t.request(Method::GET,&format!("/v2/orders/{id}"),"","").await.map_err(|_|"reconcile_exchange_id_lookup_failed"),
                    Some(_)=>Err("reconcile_invalid_ack"),
                    None=>t.reconcile(&i.id).await.map_err(|_|"reconcile_client_id_lookup_failed"),
                }?;
                let (e,oid)=order(&v,i,account,product.asset)?;
                (e,oid,order_diagnostics(result(&v)?))
            };
            if ack.is_some_and(|id|id!=oid){return Err("reconcile_ack_id_mismatch".into())}
            cache.borrow_mut().terminal=Some((e.clone(),oid,diagnostics.clone()));
            let cached=cache.borrow().fills.clone();
            let receipts=if let Some(receipts)=cached{receipts}else{
                let end_us=crate::journal::utc_ns()?/1000;
                let fq=format!("?product_ids={}&start_time={}&end_time={}&page_size=50",product.id,start_us,end_us);
                let f=all(t,"/v2/fills",&fq).await.map_err(|_|Box::<dyn std::error::Error>::from("reconcile_fills_request_failed"))?;
                let receipts=fills(&f,i,&e,oid,product.asset)?;
                cache.borrow_mut().fills=Some(receipts.clone());
                receipts
            };
            Ok::<_,Box<dyn std::error::Error>>((e,oid,diagnostics,receipts))
        },
        async{t.isolated_profile(account).await.map_err(|_|Box::<dyn std::error::Error>::from("reconcile_profile_request_failed"))},
        async{t.request(Method::GET,&path,"","").await.map_err(|_|Box::<dyn std::error::Error>::from("reconcile_leverage_request_failed"))},
        async{
            let actual=position(&t.request(Method::GET,"/v2/positions",&q,"").await.map_err(|_|"reconcile_position_request_failed")?)?;
            let margin_query=format!("?product_ids={}",product.id);
            let order_query=format!("?product_ids={}&state=open,pending&page_size=100",product.id);
            let (margined,orders)=tokio::try_join!(
                async{t.request(Method::GET,"/v2/positions/margined",&margin_query,"").await.map_err(|_|Box::<dyn std::error::Error>::from("reconcile_margin_request_failed"))},
                async{t.request(Method::GET,"/v2/orders",&order_query,"").await.map_err(|_|Box::<dyn std::error::Error>::from("reconcile_active_orders_request_failed"))}
            )?;
            Ok::<_,Box<dyn std::error::Error>>((actual,margined,orders))
        },
        async{t.request(Method::GET,"/v2/wallet/balances","","").await.map_err(|_|Box::<dyn std::error::Error>::from("reconcile_wallet_request_failed"))}
    );
    let (e,oid,diagnostics,receipts)=receipt_result?;
    let isolated=isolated_result?;let l=leverage_result?;let (actual,margined,orders)=risk_result?;let w=wallet_result?;
    if !isolated{return Err("account profile margin mode not verified".into())}
    if read_leverage(&l,product.id)?!=50.0{return Err("Demo leverage changed".into())}
    let expected=i.before+if i.side==Direction::Buy{e.filled}else{-e.filled};
    if actual!=expected{return Err("real-time position does not match terminal order and fills".into())}
    let protected=protection(&margined,&orders,product,account,actual)?;
    let available=wallet(&w,account)?;
    // Keep a final independently observed position after the receipts and
    // wallet have arrived, so long fill pagination cannot age out the bracket.
    let checked=position(&t.request(Method::GET,"/v2/positions",&q,"").await.map_err(|_|"reconcile_final_position_request_failed")?)?;
    if checked!=actual{return Err("position changed during reconciliation".into())}
    Ok(Evidence{order:e,exchange_order_id:oid,fills:receipts,actual_lots:actual,protection_verified:protected,isolated_verified:true,available_e8:available,observed_ns:crate::journal::utc_ns()?,order_diagnostics:Some(diagnostics)})
}
pub(crate) async fn funding_window(t:&Testnet,account:u64,pid:u64,start_us:u64,end_us:u64)->R<Vec<FundingReceipt>>{
    if pid==0||start_us==0||start_us>=end_us||end_us-start_us>86_400_000_000||end_us>crate::journal::utc_ns()?/1000{return Err("invalid funding window".into())}
    if !t.isolated_profile(account).await?{return Err("account profile margin mode not verified".into())}
    let rows=all(t,"/v2/wallet/transactions",&format!("?transaction_types=funding&start_time={start_us}&end_time={end_us}&page_size=100")).await?;
    funding(&rows,pid)
}
#[cfg(test)]mod tests{
    use super::*;use serde_json::json;
    fn intent()->Intent{Intent{id:"entry".into(),product_id:12,side:Direction::Buy,size:5,reduce_only:false,before:0}}
    fn terminal()->Value{json!({"success":true,"result":{"id":77,"user_id":42,"product_id":12,"product_symbol":"BTCUSD","client_order_id":"entry","size":5,"unfilled_size":0,"state":"closed","side":"buy","reduce_only":false}})}
    fn fill(id:&str,lots:i32)->Value{json!({"id":id,"order_id":"77","product_id":12,"product_symbol":"BTCUSD","side":"buy","size":lots.to_string(),"fill_type":"normal","settling_asset_symbol":"USD","price":"50000.5","commission":"0.025","created_at":"2026-12-07T09:00:00Z"})}
    #[test]fn receipt_cache_is_bound_to_exact_pending_intent(){
        let i=intent();let mut c=ReceiptCache::default();c.bind(42,&i,123,Some(77));
        let (o,id)=order(&terminal(),&i,42,Asset::Btc).unwrap();
        c.terminal=Some((o,id,OrderDiagnostics::default()));c.fills=Some(vec![]);
        c.bind(42,&i,123,Some(77));assert!(c.terminal.is_some()&&c.fills.is_some());
        c.bind(42,&i,123,Some(78));assert!(c.terminal.is_none()&&c.fills.is_none());
        c.terminal=Some((order(&terminal(),&i,42,Asset::Btc).unwrap().0,77,OrderDiagnostics::default()));
        c.bind(43,&i,123,Some(78));assert!(c.terminal.is_none());
    }
    #[test]fn terminal_diagnostics_do_not_invent_fields(){
        let d=order_diagnostics(&json!({"state":"cancelled","cancellation_reason":"order_size_exceed_available","created_at":"1796866617560000","updated_at":"1796866617561000","time_in_force":"ioc"}));
        assert_eq!(d.cancellation_reason.as_deref(),Some("order_size_exceed_available"));assert_eq!(d.created_us,Some(1796866617560000));assert_eq!(d.updated_us,Some(1796866617561000));
        let d=order_diagnostics(&json!({"state":"cancelled","cancellation_reason":"unexpected text / account","created_at":"2026-12-10T01:00:00Z"}));assert!(d.cancellation_reason.is_none()&&d.created_us.is_none());
    }
    #[test]fn terminal_and_fills_must_agree(){
        let i=intent();let(e,oid)=order(&terminal(),&i,42,Asset::Btc).unwrap();
        assert_eq!(fills(&[fill("a",2),fill("b",3)],&i,&e,oid,Asset::Btc).unwrap().len(),2);
        assert!(fills(&[fill("a",2)],&i,&e,oid,Asset::Btc).is_err());
        assert!(fills(&[fill("a",2),fill("a",3)],&i,&e,oid,Asset::Btc).is_err());
        assert!(order(&terminal(),&i,43,Asset::Btc).is_err());
    }
    #[test]fn missing_funding_not_invented(){
        assert!(funding(&[],12).unwrap().is_empty());
        let f=json!({"id":1,"product_id":12,"asset_symbol":"USD","transaction_type":"funding","amount":"-0.00001234","created_at":"2026-12-07T09:00:00Z"});
        assert_eq!(funding(&[f.clone()],12).unwrap()[0].amount_e8,-1234);
        assert!(funding(&[f.clone(),f],12).is_err());
    }
    #[test]fn position_and_protection_must_match(){
        let p=Product{asset:Asset::Btc,id:12,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590};
        let m=json!({"success":true,"result":[{"user_id":42,"product_id":12,"product_symbol":"BTCUSD","size":5,"liquidation_price":"45000.00000001","mark_price":"50000","margin_mode":"isolated","auto_topup":false}]});
        let mut o=json!({"success":true,"result":[{"user_id":42,"id":3,"product_id":12,"side":"sell","size":5,"reduce_only":true,"state":"pending","stop_order_type":"stop_loss_order","stop_trigger_method":"mark_price","stop_price":"45002"}]});
        assert!(protection(&m,&o,p,42,5).unwrap());
        o["result"][0]["stop_price"]=json!("45001");assert!(!protection(&m,&o,p,42,5).unwrap());
        assert!(protection(&m,&o,p,42,0).is_err());
        assert!(!complete(&json!({"meta":{"after":"next"}})).unwrap());
        assert_eq!(position(&json!({"success":true,"result":{"size":5}})).unwrap(),5);
    }
}

#[cfg(test)]
mod end_to_end {
    // The actual writer validation/journal and reconciliation decoders are
    // exercised through a deterministic mock exchange. No HTTP or secrets.
    use super::*;
    use crate::{Quote,Venue,demo_order::{Prepared,DemoQuote},demo_writer::{Transport,Submission,submit_once},
        leadlag_store::DurableRuntime,leadlag_runtime::{PaperEvidence,DemoEvidence},
        leadlag_paper::{Terms,Funding,Mark},leadlag_execution::{Outcome,Direction}};
    use serde_json::json;
    use std::{fs,path::{Path,PathBuf}};
    #[cfg(unix)]use std::os::unix::fs::PermissionsExt;
    const T:u64=1_775_000_000_000_000_000;
    const ACCOUNT:u64=42;
    const PRODUCTS:[u64;2]=[12,13];
    fn index(a:Asset)->usize{if a==Asset::Btc{0}else{1}}
    fn base(a:Asset)->i64{if a==Asset::Btc{50_000_000_000}else{2_000_000_000}}
    fn product(a:Asset)->Product{Product{asset:a,id:PRODUCTS[index(a)],tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590}}
    fn q(p:i64,t:u64)->Quote{Quote{bid:p,ask:p+100_000,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:t,received_ns:t,sequence:t}}
    fn evidence(a:Asset,t:u64)->PaperEvidence{PaperEvidence{
        terms:Some(Terms{at:t,taker_gst_ppm:590,maintenance_ppm:5000,initial_ppm:100000,max_notional_micro:1_000_000_000}),
        funding:Some(Funding{at:t,due:T+3600_000_000_000,interval:3600_000_000_000,rate_ppm:100}),
        mark:Some(Mark{at:t,price:base(a)})}}
    fn demo(a:Asset,t:u64,owned:i32)->DemoEvidence{DemoEvidence{product:product(a),quote:DemoQuote{quote:q(base(a),t),mark_micro:base(a),mark_at:t},account_verified:true,
        leverage_50x_verified:true,position_lots:owned,available_micro:100_000_000,snapshot_ns:t,protection_verified:owned!=0}}
    struct Temp(PathBuf);
    impl Temp{fn new()->Self{static NEXT:std::sync::atomic::AtomicU64=std::sync::atomic::AtomicU64::new(0);let seq=NEXT.fetch_add(1,std::sync::atomic::Ordering::Relaxed);let p=std::env::temp_dir().join(format!("hft-e2e-{}-{}-{seq}",std::process::id(),crate::journal::utc_ns().unwrap()));fs::create_dir(&p).unwrap();#[cfg(unix)]fs::set_permissions(&p,fs::Permissions::from_mode(0o700)).unwrap();Self(p)}}
    impl Drop for Temp{fn drop(&mut self){let _=fs::remove_dir_all(&self.0);}}
    struct Mock{calls:usize,reply:Option<Value>,body:Option<Value>}
    impl Transport for Mock{
        async fn post(&mut self,body:&str)->R<Value>{
            self.calls+=1;self.body=Some(serde_json::from_str(body)?);
            self.reply.take().ok_or_else(||"simulated connection loss after POST".into())
        }
    }
    fn order_json(a:Asset,i:&Intent,oid:u64,filled:i32)->Value{
        json!({"success":true,"result":{"id":oid,"user_id":ACCOUNT,"product_id":i.product_id,"product_symbol":symbol(a),
        "client_order_id":i.id,"size":i.size,"unfilled_size":i.size-filled,"state":if filled==i.size{"closed"}else{"cancelled"},
        "side":if i.side==Direction::Buy{"buy"}else{"sell"},"reduce_only":i.reduce_only,"order_type":"market_order","time_in_force":if i.reduce_only{"ioc"}else{"gtc"}}})
    }
    // Use the real Step 3 parsers, not invented reconciliation booleans.
    fn receipts(a:Asset,i:&Intent,oid:u64,filled:i32,t:u64)->Evidence{
        let (order,exchange_order_id)=super::order(&order_json(a,i,oid,filled),i,ACCOUNT,a).unwrap();
        let actual=i.before+if i.side==Direction::Buy{filled}else{-filled};
        let actual_lots=position(&json!({"success":true,"result":{"size":actual}})).unwrap();
        let price=(base(a)/1_000_000).to_string();
        let fs=if filled==0{vec![]}else{vec![json!({"id":format!("fill-{oid}"),"order_id":oid,"product_id":i.product_id,"product_symbol":symbol(a),
            "side":if i.side==Direction::Buy{"buy"}else{"sell"},"size":filled,"fill_type":"normal","settling_asset_symbol":"USD","price":price,
            "commission":"0.125","created_at":"2026-04-02T00:00:00Z"})]};
        let fills=super::fills(&fs,i,&order,oid,a).unwrap();
        let (m,active)=if actual==0{(json!([]),json!([]))}else{
            let b=base(a)/1_000_000;
            let liq=if actual>0{b*9/10}else{b*11/10};
            let stop=if actual>0{liq+2}else{liq-2};
            (json!([{"user_id":ACCOUNT,"product_id":i.product_id,"product_symbol":symbol(a),"size":actual,"liquidation_price":liq.to_string(),"mark_price":b.to_string(),"margin_mode":"isolated","auto_topup":false}]),
             json!([{"user_id":ACCOUNT,"id":oid+1000,"product_id":i.product_id,"side":if actual>0{"sell"}else{"buy"},"size":actual.unsigned_abs(),"reduce_only":true,
                "state":"pending","stop_order_type":"stop_loss_order","stop_trigger_method":"mark_price","stop_price":stop.to_string()}]))
        };
        let protection_verified=protection(&json!({"success":true,"result":m}),&json!({"success":true,"result":active}),product(a),ACCOUNT,actual).unwrap();
        let available_e8=wallet(&json!({"success":true,"result":[{"user_id":ACCOUNT,"asset_symbol":"USD","available_balance":"100"}]}),ACCOUNT).unwrap();
        Evidence{order,exchange_order_id,fills,actual_lots,protection_verified,isolated_verified:true,available_e8,observed_ns:t,order_diagnostics:None}
    }
    fn verify(s:&mut DurableRuntime,t:u64){
        for a in [Asset::Btc,Asset::Eth]{let owned=s.runtime().demo[index(a)].owned;assert!(s.verify_recovered_mock(a,demo(a,t,owned),t).unwrap());}
    }
    // Keep both asset fixtures above the shared 0.2222% entry threshold after the helper's 0.1m quote spread.
    fn signal(s:&mut DurableRuntime,a:Asset,t:u64,open:bool){
        let b=base(a);let gap=if a==Asset::Btc{150_000_000}else{4_600_000};
        s.market(a,Venue::Delta,Some(q(b,t)),t,evidence(a,t)).unwrap();
        s.market(a,Venue::Binance,Some(q(b+if open{gap}else{0},t)),t,evidence(a,t)).unwrap();
    }
    fn prepare(s:&mut DurableRuntime,a:Asset,t:u64,id:&str)->Prepared{
        let owned=s.runtime().demo[index(a)].owned;
        s.prepare_mock(a,demo(a,t,owned),t,id).unwrap().unwrap()
    }
    async fn send(s:&DurableRuntime,a:Asset,p:&Prepared,d:&Path,t:u64,m:&mut Mock)->R<Submission>{
        submit_once(m,a,ACCOUNT,product(a).id,p,&s.runtime().demo[index(a)],d,||Ok(t)).await
    }
    #[tokio::test]
    async fn both_assets_entry_ack_fill_restart_and_reduce_only_exit(){
        let d=Temp::new();let mut s=DurableRuntime::open(&d.0,ACCOUNT,PRODUCTS).unwrap();verify(&mut s,T);
        for a in [Asset::Btc,Asset::Eth]{
            signal(&mut s,a,T,true);
            let p=prepare(&mut s,a,T,if a==Asset::Btc{"btc-entry"}else{"eth-entry"});
            let oid=100+index(a)as u64;
            let mut m=Mock{calls:0,reply:Some(order_json(a,&p.intent,oid,5)),body:None};
            assert_eq!(send(&s,a,&p,&d.0,T,&mut m).await.unwrap(),Submission::Acknowledged{exchange_order_id:oid});
            assert_eq!(m.body.as_ref().unwrap(),&p.body);
            assert_eq!(s.runtime().demo[index(a)].owned,0); // ack is not fill
            assert!(s.runtime().demo[index(a)].pending.is_some());
            assert!(send(&s,a,&p,&d.0,T,&mut m).await.is_err());assert_eq!(m.calls,1);
            let e=receipts(a,&p.intent,oid,5,T);
            assert_eq!(s.reconcile_verified(a,&e,T).unwrap(),Outcome::Reconciled);
            assert_eq!(s.runtime().demo[index(a)].owned,5);
        }
        let reserved=s.runtime().wallet.reserved();assert!(reserved>0&&reserved<100_000_000);
        drop(s);let mut s=DurableRuntime::open(&d.0,ACCOUNT,PRODUCTS).unwrap();
        assert_eq!(s.runtime().wallet.reserved(),reserved);assert!(!s.recovery_ready());
        for a in [Asset::Btc,Asset::Eth]{assert_eq!(s.runtime().demo[index(a)].owned,5);assert!(s.runtime().paper[index(a)].position.is_some());}
        let t=T+100_000_000;verify(&mut s,t);
        for a in [Asset::Btc,Asset::Eth]{
            signal(&mut s,a,t,false);
            let p=prepare(&mut s,a,t,if a==Asset::Btc{"btc-exit"}else{"eth-exit"});
            assert!(p.intent.reduce_only);assert!(p.stop_micro.is_none());
            let oid=200+index(a)as u64;let mut m=Mock{calls:0,reply:Some(order_json(a,&p.intent,oid,5)),body:None};
            assert_eq!(send(&s,a,&p,&d.0,t,&mut m).await.unwrap(),Submission::Acknowledged{exchange_order_id:oid});
            let e=receipts(a,&p.intent,oid,5,t);
            assert_eq!(s.reconcile_verified(a,&e,t).unwrap(),Outcome::Reconciled);
            assert_eq!(s.runtime().paper[index(a)].closed,1);
        }
        assert_eq!(s.runtime().wallet.reserved(),0);
        drop(s);let s=DurableRuntime::open(&d.0,ACCOUNT,PRODUCTS).unwrap();
        assert_eq!(s.runtime().wallet.reserved(),0);
        assert!(s.runtime().demo.iter().all(|l|l.owned==0&&l.pending.is_none()));
        assert!(s.runtime().paper.iter().all(|l|l.closed==1));
    }
    #[tokio::test]
    async fn lost_response_restart_partial_fill_and_no_resubmission(){
        let d=Temp::new();let mut s=DurableRuntime::open(&d.0,ACCOUNT,PRODUCTS).unwrap();verify(&mut s,T);
        signal(&mut s,Asset::Btc,T,true);let p=prepare(&mut s,Asset::Btc,T,"unknown");
        let mut m=Mock{calls:0,reply:None,body:None};
        assert_eq!(send(&s,Asset::Btc,&p,&d.0,T,&mut m).await.unwrap(),Submission::Unknown);
        let reserve=s.runtime().wallet.reserved();
        drop(s);let mut s=DurableRuntime::open(&d.0,ACCOUNT,PRODUCTS).unwrap();
        assert!(!s.recovery_ready());assert_eq!(s.runtime().wallet.reserved(),reserve);
        assert!(send(&s,Asset::Btc,&p,&d.0,T,&mut m).await.is_err());assert_eq!(m.calls,1);
        signal(&mut s,Asset::Btc,T+1,true);
        assert!(s.prepare_mock(Asset::Btc,demo(Asset::Btc,T+1,0),T+1,"duplicate").unwrap().is_none());
        let e=receipts(Asset::Btc,&p.intent,300,2,T+1);
        assert_eq!(s.reconcile_verified(Asset::Btc,&e,T+1).unwrap(),Outcome::PartialHalt);
        assert!(s.runtime().demo[0].halted);assert_eq!(s.runtime().demo[0].owned,2);
        assert_eq!(s.runtime().wallet.reserved(),reserve);
        drop(s);let s=DurableRuntime::open(&d.0,ACCOUNT,PRODUCTS).unwrap();
        assert!(s.runtime().demo[0].halted);assert_eq!(s.runtime().demo[0].owned,2);assert!(!s.recovery_ready());
    }
    #[tokio::test]
    async fn zero_fill_releases_margin_and_unprotected_fill_halts(){
        let d=Temp::new();let mut s=DurableRuntime::open(&d.0,ACCOUNT,PRODUCTS).unwrap();verify(&mut s,T);
        signal(&mut s,Asset::Eth,T,true);let p=prepare(&mut s,Asset::Eth,T,"zero");
        let mut m=Mock{calls:0,reply:Some(order_json(Asset::Eth,&p.intent,400,0)),body:None};
        send(&s,Asset::Eth,&p,&d.0,T,&mut m).await.unwrap();
        assert_eq!(s.reconcile_verified(Asset::Eth,&receipts(Asset::Eth,&p.intent,400,0,T),T).unwrap(),Outcome::Reconciled);
        assert_eq!(s.runtime().wallet.reserved(),0);
        let t=T+1;signal(&mut s,Asset::Eth,t,true);let p=prepare(&mut s,Asset::Eth,t,"unprotected");
        let mut m=Mock{calls:0,reply:Some(order_json(Asset::Eth,&p.intent,401,5)),body:None};
        send(&s,Asset::Eth,&p,&d.0,t,&mut m).await.unwrap();
        let mut e=receipts(Asset::Eth,&p.intent,401,5,t);e.protection_verified=false;
        assert_eq!(s.reconcile_verified(Asset::Eth,&e,t).unwrap(),Outcome::IntegrityHalt);
        assert!(s.runtime().demo[1].halted);assert!(s.runtime().demo[1].pending.is_some());assert!(s.runtime().wallet.reserved()>0);
        drop(s);let s=DurableRuntime::open(&d.0,ACCOUNT,PRODUCTS).unwrap();assert!(s.runtime().demo[1].halted);assert!(!s.recovery_ready());
    }
}
