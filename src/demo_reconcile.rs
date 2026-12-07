//! Read-only exchange evidence for Step 3. No order submission, cancellation,
//! margin changes or automatic recovery. Missing evidence never means zero.
use crate::{demo_order::{Product,terminal_evidence},leadlag::Asset,leadlag_execution::{Intent,OrderEvidence,Direction,LOTS},execution::{Testnet,verify_preferences,read_leverage}};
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
#[derive(Debug,serde::Serialize,serde::Deserialize)]
pub struct FillReceipt{pub id:String,pub lots:i32,pub price_e8:i64,pub commission_e8:i64,pub created_at:String}
#[derive(Debug,serde::Serialize,serde::Deserialize)]
pub struct FundingReceipt{pub id:u64,pub product_id:u64,pub amount_e8:i64,pub created_at:String}
#[derive(Debug,serde::Serialize,serde::Deserialize)]
pub struct Evidence{
    pub order:OrderEvidence,pub exchange_order_id:u64,pub fills:Vec<FillReceipt>,
    pub actual_lots:i32,pub protection_verified:bool,pub isolated_verified:bool,
    pub available_e8:i64,pub observed_ns:u64,
}
fn order(v:&Value,i:&Intent,account:u64,asset:Asset)->R<(OrderEvidence,u64)>{
    let o=result(v)?;
    if o.get("user_id").and_then(u)!=Some(account)||o.get("product_symbol").and_then(Value::as_str)!=Some(symbol(asset)){return Err("foreign order evidence".into())}
    let e=terminal_evidence(o).ok_or("order not terminal")?;
    if e.id!=i.id||e.product_id!=i.product_id||e.side!=i.side||e.size!=i.size||e.reduce_only!=i.reduce_only{return Err("order identity mismatch".into())}
    Ok((e,o.get("id").and_then(u).filter(|v|*v>0).ok_or("missing exchange order id")?))
}
fn fills(rows:&[Value],i:&Intent,e:&OrderEvidence,oid:u64,asset:Asset)->R<Vec<FillReceipt>>{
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
fn position(v:&Value)->R<i32>{
    result(v)?.get("size").and_then(n).filter(|x|x.unsigned_abs()<=LOTS as u32).ok_or_else(||"invalid real-time position".into())
}
fn protection(v:&Value,orders:&Value,product:Product,account:u64,actual:i32)->R<bool>{
    if !complete(v)?||!complete(orders)?{return Err("incomplete risk evidence".into())}
    let positions=rows(v)?;let active=rows(orders)?;
    for o in active{
        if o.get("user_id").and_then(u)!=Some(account)||o.get("product_id").and_then(u)!=Some(product.id){return Err("foreign active order".into())}
    }
    if actual==0{
        if !positions.is_empty()||!active.is_empty(){return Err("flat position has delayed or residual order evidence".into())}
        return Ok(false)
    }
    if positions.len()!=1{return Err("margin position not uniquely identified".into())}
    let p=&positions[0];
    if p.get("user_id").and_then(u)!=Some(account)||p.get("product_id").and_then(u)!=Some(product.id)||
        p.get("product_symbol").and_then(Value::as_str)!=Some(symbol(product.asset))||p.get("size").and_then(n)!=Some(actual)||
        p.get("margin_mode").and_then(Value::as_str)!=Some("isolated")||p.get("auto_topup").and_then(Value::as_bool)!=Some(false){return Err("position identity or isolated margin mismatch".into())}
    let liq=p.get("liquidation_price").and_then(price).ok_or("missing liquidation price")?;
    let mark=p.get("mark_price").and_then(price).ok_or("missing mark price")?;
    // Convert to micro-USD conservatively for Product::verify_stop.
    let (liq,mark)=if actual>0{((liq+99)/100,mark/100)}else{(liq/100,(mark+99)/100)};
    // A second active order or an unverified bracket is not safe evidence.
    Ok(active.len()==1&&product.verify_stop(&active[0],actual,liq,mark))
}
fn wallet(v:&Value,account:u64)->R<i64>{
    let a=rows(v)?.iter().filter(|r|r.get("asset_symbol").and_then(Value::as_str)==Some("USD")).collect::<Vec<_>>();
    if a.len()!=1||a[0].get("user_id").and_then(u)!=Some(account){return Err("wallet account identity mismatch".into())}
    a[0].get("available_balance").and_then(signed_decimal).filter(|x|*x>=0).ok_or_else(||"invalid available wallet balance".into())
}
// Bounded GET-only pagination. Exceeding the bound leaves evidence incomplete.
async fn all(t:&Testnet,path:&str,query:&str)->R<Vec<Value>>{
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
    if i.product_id!=product.id||i.id.is_empty()||i.id.len()>32||!i.id.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'||b==b'_'){return Err("invalid reconciliation identity".into())}
    let now=crate::journal::utc_ns()?;
    if start_us==0||start_us>=now/1000||now/1000-start_us>86_400_000_000{return Err("invalid bounded fill time window".into())}
    let p=t.request(Method::GET,"/v2/users/trading_preferences","","").await?;
    verify_preferences(result(&p)?,account)?;
    if result(&p)?.get("margin_mode").and_then(Value::as_str)!=Some("isolated"){return Err("account margin mode not verified".into())}
    let l=t.request(Method::GET,&format!("/v2/products/{}/orders/leverage",product.id),"","").await?;
    if read_leverage(&l,product.id)?!=10.0{return Err("Demo leverage changed".into())}
    let v=t.reconcile(&i.id).await?;let(e,oid)=order(&v,i,account,product.asset)?;
    let f=all(t,"/v2/fills",&format!("?product_ids={}&start_time={}&end_time={}&page_size=100",product.id,start_us,now/1000)).await?;
    let receipts=fills(&f,i,&e,oid,product.asset)?;
    let q=format!("?product_id={}",product.id);
    let actual=position(&t.request(Method::GET,"/v2/positions",&q,"").await?)?;
    let expected=i.before+if i.side==Direction::Buy{e.filled}else{-e.filled};
    if actual!=expected{return Err("real-time position does not match terminal order and fills".into())}
    let margined=t.request(Method::GET,"/v2/positions/margined",&format!("?product_ids={}",product.id),"").await?;
    let orders=t.request(Method::GET,"/v2/orders",&format!("?product_ids={}&state=open,pending&page_size=100",product.id),"").await?;
    let protected=protection(&margined,&orders,product,account,actual)?;
    let available=wallet(&t.request(Method::GET,"/v2/wallet/balances","","").await?,account)?;
    let checked=position(&t.request(Method::GET,"/v2/positions",&q,"").await?)?;
    if checked!=actual{return Err("position changed during reconciliation".into())}
    Ok(Evidence{order:e,exchange_order_id:oid,fills:receipts,actual_lots:actual,protection_verified:protected,isolated_verified:true,available_e8:available,observed_ns:crate::journal::utc_ns()?})
}
pub(crate) async fn funding_window(t:&Testnet,account:u64,pid:u64,start_us:u64,end_us:u64)->R<Vec<FundingReceipt>>{
    if pid==0||start_us==0||start_us>=end_us||end_us-start_us>86_400_000_000||end_us>crate::journal::utc_ns()?/1000{return Err("invalid funding window".into())}
    let p=t.request(Method::GET,"/v2/users/trading_preferences","","").await?;
    verify_preferences(result(&p)?,account)?;
    let rows=all(t,"/v2/wallet/transactions",&format!("?transaction_types=funding&start_time={start_us}&end_time={end_us}&page_size=100")).await?;
    funding(&rows,pid)
}
#[cfg(test)]mod tests{
    use super::*;use serde_json::json;
    fn intent()->Intent{Intent{id:"entry".into(),product_id:12,side:Direction::Buy,size:5,reduce_only:false,before:0}}
    fn terminal()->Value{json!({"success":true,"result":{"id":77,"user_id":42,"product_id":12,"product_symbol":"BTCUSD","client_order_id":"entry","size":5,"unfilled_size":0,"state":"closed","side":"buy","reduce_only":false}})}
    fn fill(id:&str,lots:i32)->Value{json!({"id":id,"order_id":"77","product_id":12,"product_symbol":"BTCUSD","side":"buy","size":lots.to_string(),"fill_type":"normal","settling_asset_symbol":"USD","price":"50000.5","commission":"0.025","created_at":"2026-12-07T09:00:00Z"})}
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
