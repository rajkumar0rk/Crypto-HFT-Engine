//! M9 local read-only owner for Demo recovery. No POST, no cancel, no
//! credentials in files or reports. Only an explicit operator invocation
//! may query the authenticated Demo account. No production account endpoint.
use crate::{execution::{Testnet,TESTNET,verify_live_product_identity,demo_trading_status,read_leverage},
    demo_order::Product,demo_reconcile,leadlag::Asset,leadlag_store::DurableRuntime,
    leadlag_execution::Outcome};
use reqwest::Method;
use serde_json::{json,Value};
use std::path::Path;
type R<T>=Result<T,Box<dyn std::error::Error>>;
fn index(a:Asset)->usize{if a==Asset::Btc{0}else{1}}
fn result(v:&Value)->R<&Value>{
    if v.get("success").and_then(Value::as_bool)!=Some(true){return Err("unsuccessful Demo read".into())}
    v.get("result").ok_or_else(||"missing Demo result".into())
}
fn fixed(v:&Value,d:u32)->Option<i64>{
    let s=v.as_str().map(str::to_owned).unwrap_or_else(||v.to_string());crate::fixed(&s,d)
}
fn product(v:&Value,a:Asset)->R<Product>{
    let (symbol,contract)=if a==Asset::Btc{("BTCUSD",1000)}else{("ETHUSD",10000)};
    let id=verify_live_product_identity(v,symbol,contract)?;
    if v.get("contract_type").and_then(Value::as_str)!=Some("perpetual_futures")||v.get("is_quanto").and_then(Value::as_bool)!=Some(false){return Err("unsupported Demo contract".into())}
    let tick_micro=v.get("tick_size").and_then(|x|fixed(x,6)).filter(|v|*v>0).ok_or("missing Demo tick")?;
    let maintenance_ppm=v.get("maintenance_margin").and_then(|x|fixed(x,4)).and_then(|x|u32::try_from(x).ok()).filter(|x|*x>0&&*x<100000).ok_or("invalid maintenance margin")?;
    let fee=v.get("taker_commission_rate").and_then(|x|fixed(x,6)).filter(|x|*x>=0&&*x<100000).ok_or("invalid commission rate")?;
    let fee_gst_ppm=u32::try_from((fee*118+99)/100)?;
    Ok(Product{asset:a,id,tick_micro,maintenance_ppm,fee_gst_ppm})
}
// Bounded, explicitly enabled Demo-only auto-recovery. The cooldown and
// repeated complete history observations are a testnet operating policy,
// not mathematical proof against indefinitely delayed exchange responses.
// Unknown, unjournaled or partial trades never qualify for this path.
pub(crate) async fn recover_reconciled_ram_session(dir:&Path)->R<DurableRuntime>{
    if std::env::var("DELTA_BASE_URL").as_deref()!=Ok(TESTNET)||
        std::env::var("HFT_DEMO_RAM_FIRST").as_deref()!=Ok("YES")||
        std::env::var("HFT_DEMO_RAM_AUTO_RECOVER").as_deref()!=Ok("YES"){
        return Err("RAM-first session requires read-only exchange recovery; do not reset journal".into())
    }
    let inspection=crate::leadlag_store::inspect_ram_fence(dir)?;
    let started=inspection.fence.started_ns;let identity=(inspection.fence.account,inspection.fence.products);
    let mut state=inspection.replay(dir)?;
    let expected=state.recovery_receipts(started)?;
    // Do not use an empty result as evidence that an unjournaled POST
    // never reached the exchange. Require positive terminal evidence.
    if expected.is_empty(){return Err("RAM recovery has no positive terminal evidence".into())}
    let reader=Reader::connect().await?;
    if reader.identity()!=identity{return Err("RAM recovery exchange identity mismatch".into())}
    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
    let begin=started/1000;
    for _ in 0..3{
        let end=crate::journal::utc_ns()?/1000;
        let query=format!("?product_ids={},{}&start_time={}&end_time={}&page_size=50",identity.1[0],identity.1[1],begin,end);
        let (orders,fills)=tokio::try_join!(
            demo_reconcile::all(&reader.transport,"/v2/orders/history",&query),
            demo_reconcile::all(&reader.transport,"/v2/fills",&query)
        )?;
        verify_recovery_history(&orders,&fills,identity.0,identity.1,&expected)?;
        reader.idle_flat_snapshot().await?;
        reader.config_snapshot().await?;
        reader.wallet_snapshot().await?;
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
    state.clear_verified_recovery_fence(started,3,crate::journal::utc_ns()?)?;
    crate::demo_diagnostics::emit("ram_session_recovered",json!({"checks":3,"cooldown_seconds":30,"terminal_receipts":expected.len(),"scope":"testnet_flat_reconciled_history"}));
    Ok(state)
}
fn verify_recovery_history(orders:&[Value],fills:&[Value],account:u64,products:[u64;2],
    expected:&[(crate::leadlag_execution::Intent,demo_reconcile::TerminalReceipt,Vec<demo_reconcile::FillReceipt>)])->R<()>{
    let local=expected.iter().map(|(i,_,_)|i.id.clone()).collect::<std::collections::HashSet<_>>();
    let (matched,unmatched,unattributed,unmatched_fills)=inspect_history(orders,fills,account,products,&local)?;
    if expected.is_empty()||local.len()!=expected.len()||matched!=expected.len()||unmatched!=0||unattributed!=0||unmatched_fills!=0{
        return Err("RAM recovery history not fully matched".into())
    }
    for (i,receipt,local_fills) in expected{
        let row=orders.iter().find(|o|o["client_order_id"].as_str()==Some(i.id.as_str())).ok_or("RAM recovery terminal order missing")?;
        let a=if i.product_id==products[0]{Asset::Btc}else if i.product_id==products[1]{Asset::Eth}else{return Err("RAM recovery product mismatch".into())};
        let actual=demo_reconcile::terminal_receipt(&json!({"success":true,"result":row}),i,account,a)?;
        if actual.exchange_order_id!=receipt.exchange_order_id||serde_json::to_value(&actual.order)?!=serde_json::to_value(&receipt.order)?{
            return Err("RAM recovery terminal order mismatch".into())
        }
        let mut exchange_fills=demo_reconcile::fills(fills,i,&actual.order,actual.exchange_order_id,a)?;
        let mut local_fills=local_fills.clone();
        exchange_fills.sort_by(|a,b|a.id.cmp(&b.id));local_fills.sort_by(|a,b|a.id.cmp(&b.id));
        if serde_json::to_value(exchange_fills)?!=serde_json::to_value(local_fills)?{
            return Err("RAM recovery fill history mismatch".into())
        }
    }
    Ok(())
}
#[cfg(test)]
#[test]
fn ram_auto_resume_requires_exact_positive_terminal_and_fill_history(){
    use crate::leadlag_execution::{Intent,Direction};
    let i=Intent{id:"known".into(),product_id:12,side:Direction::Buy,size:5,reduce_only:false,before:0};
    let row=json!({"id":77,"user_id":42,"product_id":12,"product_symbol":"BTCUSD","client_order_id":"known",
        "state":"closed","side":"buy","size":5,"unfilled_size":0,"reduce_only":false});
    let f=json!({"id":"f77","order_id":77,"product_id":12,"product_symbol":"BTCUSD","side":"buy",
        "fill_type":"normal","settling_asset_symbol":"USD","size":5,"commission":"0.10","price":"50000.00","created_at":"mock"});
    let receipt=demo_reconcile::terminal_receipt(&json!({"success":true,"result":row}),&i,42,Asset::Btc).unwrap();
    let legs=demo_reconcile::fills(&[f.clone()],&i,&receipt.order,77,Asset::Btc).unwrap();
    let expected=[(i,receipt,legs)];
    assert!(verify_recovery_history(&[row.clone()],&[f.clone()],42,[12,13],&expected).is_ok());
    assert!(verify_recovery_history(&[],&[],42,[12,13],&[]).is_err());
    assert!(verify_recovery_history(&[row.clone()],&[],42,[12,13],&expected).is_err());
    let mut foreign=row.clone();foreign["client_order_id"]=json!("lost");foreign["id"]=json!(88);
    assert!(verify_recovery_history(&[row.clone(),foreign],&[f.clone()],42,[12,13],&expected).is_err());
    let mut changed=f;changed["commission"]=json!("0.20");
    assert!(verify_recovery_history(&[row],&[changed],42,[12,13],&expected).is_err());
}
// Read-only crash diagnostic; a clean-looking snapshot is NOT proof that a
// timed-out order cannot appear later. This command never clears the fence.
pub async fn inspect_ram_recovery(dir:&Path)->R<Value>{
    let inspection=crate::leadlag_store::inspect_ram_fence(dir)?;
    let f=&inspection.fence;
    let reader=Reader::connect().await?;
    if reader.identity()!=(f.account,f.products){return Err("RAM recovery exchange identity mismatch".into())}
    let begin=f.started_ns.saturating_sub(1_000_000_000)/1000;
    let end=crate::journal::utc_ns()?/1000;
    let query=format!("?product_ids={},{}&start_time={}&end_time={}&page_size=50",f.products[0],f.products[1],begin,end);
    let (before,orders,fills)=tokio::try_join!(
        reader.risk_snapshot(false),
        demo_reconcile::all(&reader.transport,"/v2/orders/history",&query),
        demo_reconcile::all(&reader.transport,"/v2/fills",&query)
    )?;
    let after=reader.risk_snapshot(false).await?;
    let (matched,unmatched,unattributed,unmatched_fills)=inspect_history(&orders,&fills,f.account,f.products,&inspection.intent_ids)?;
    let recovered=reconstruct_missing_receipts(&orders,&fills,f.account,f.products,&inspection.intent_ids,f.started_ns);
    Ok(json!({"mode":"ram_first_recovery_read_only","fence_retained":true,"orders_enabled":false,
        "reconstructed_missing_terminal_receipts":recovered,
        "history_window_start_us":begin,"history_window_end_us":end,"history_rows":orders.len(),"fill_rows":fills.len(),
        "history_with_local_intent_file":matched,"history_without_local_intent_file":unmatched,
        "history_without_client_id":unattributed,"fills_without_matching_local_intent_history":unmatched_fills,
        "positions_before":before.0,"positions_after":after.0,
        "active_orders_before":before.2.map(|id|id.is_some()),"active_orders_after":after.2.map(|id|id.is_some()),
        "position_snapshot_stable":before.0==after.0&&before.2==after.2,
        "automatic_rearm":false,"reason":"manual_evidence_reconciliation_required"}))
}
// Read-only reconstruction of individual terminal receipts absent from the
// local intent files. Never infer the position before an exit from a receipt.
// Native stops, non-IOC orders, partial evidence and unknown namespaces stay
// unresolved. The reconstructed records do not authorize new orders.
fn reconstruct_missing_receipts(orders:&[Value],fills:&[Value],account:u64,products:[u64;2],
    local:&std::collections::HashSet<String>,started:u64)->Vec<Value>{
    use crate::leadlag_execution::{Intent,Direction};
    let mut out=Vec::new();
    for row in orders{
        let Some(e)=crate::demo_order::terminal_evidence(row)else{continue};
        if local.contains(&e.id)||row["time_in_force"]!="ioc"||row["order_type"]!="limit_order"{continue}
        let Some(i)=products.iter().position(|p|*p==e.product_id)else{continue};
        let a=[Asset::Btc,Asset::Eth][i];
        let Some(id)=e.id.strip_prefix("hft-")else{continue};
        let id=id.strip_suffix("-r").unwrap_or(id);
        let Some((ts,lane))=id.split_once('-')else{continue};
        if ts.len()!=16||lane!=i.to_string(){continue}
        let Ok(t)=u64::from_str_radix(ts,16)else{continue};
        if t<started{continue}
        // 'before' is intentionally a placeholder here: terminal_receipt
        // and fills verify identity/quantity only, not owned position.
        let intent=Intent{id:e.id.clone(),product_id:e.product_id,side:e.side,size:e.size,reduce_only:e.reduce_only,before:0};
        let Ok(receipt)=demo_reconcile::terminal_receipt(&json!({"success":true,"result":row}),&intent,account,a)else{continue};
        let Ok(legs)=demo_reconcile::fills(fills,&intent,&receipt.order,receipt.exchange_order_id,a)else{continue};
        let delta=if intent.side==Direction::Buy{e.filled}else{-e.filled};
        out.push(json!({"asset":if i==0{"BTC"}else{"ETH"},"client_order_id":intent.id,
            "exchange_order_id":receipt.exchange_order_id,"reduce_only":intent.reduce_only,
            "terminal_order":receipt.order,"fills":legs,"signed_filled_lots":delta,
            "position_before_verified":false,"journal_restored":false}));
    }
    out
}
#[cfg(test)]
#[test]
fn ram_recovery_reconstructs_terminal_missing_receipt_but_not_unproven_fills(){
    let t=1_795_000_000_000_000_000u64;
    let id=format!("hft-{:016x}-0",t);
    let order=json!({"id":77,"user_id":42,"product_id":12,"product_symbol":"BTCUSD",
        "client_order_id":id,"time_in_force":"ioc","order_type":"limit_order",
        "state":"closed","side":"buy","size":5,"unfilled_size":0,"reduce_only":false});
    let fill=json!({"id":"f77","order_id":77,"product_id":12,"product_symbol":"BTCUSD","side":"buy",
        "fill_type":"normal","settling_asset_symbol":"USD","size":5,"commission":"0.10",
        "price":"50000.00","created_at":"mock"});
    let local=std::collections::HashSet::new();
    let r=reconstruct_missing_receipts(&[order.clone()],&[fill.clone()],42,[12,13],&local,t);
    assert_eq!(r.len(),1);assert_eq!(r[0]["signed_filled_lots"],5);assert_eq!(r[0]["journal_restored"],false);
    assert!(reconstruct_missing_receipts(&[order.clone()],&[],42,[12,13],&local,t).is_empty());
    assert!(reconstruct_missing_receipts(&[order.clone()],&[fill.clone()],43,[12,13],&local,t).is_empty());
    assert!(reconstruct_missing_receipts(&[order],&[fill],42,[12,13],&local,t+1).is_empty());
}
fn inspect_history(orders:&[Value],fills:&[Value],account:u64,products:[u64;2],local:&std::collections::HashSet<String>)->R<(usize,usize,usize,usize)>{
    let num=|v:&Value|v.as_u64().or_else(||v.as_str()?.parse().ok());
    let mut ids=std::collections::HashSet::new();
    let mut matched_ids=std::collections::HashSet::new();
    let (mut matched,mut unmatched,mut unattributed)=(0,0,0);
    for o in orders{
        let id=num(&o["id"]).filter(|v|*v>0).ok_or("missing recovery order id")?;
        let pid=num(&o["product_id"]).ok_or("missing recovery product id")?;
        if num(&o["user_id"])!=Some(account)||!products.contains(&pid)||!ids.insert(id){return Err("invalid recovery order identity".into())}
        match o["client_order_id"].as_str().filter(|s|!s.is_empty()){
            Some(cid) if local.contains(cid)=>{matched+=1;matched_ids.insert(id);},
            Some(_)=>unmatched+=1,
            None=>unattributed+=1,
        }
    }
    let mut unmatched_fills=0;
    let mut fill_ids=std::collections::HashSet::new();
    for f in fills{
        let id=f["id"].as_str().filter(|s|!s.is_empty()).ok_or("missing recovery fill id")?;
        let oid=num(&f["order_id"]).filter(|v|*v>0).ok_or("missing recovery fill order id")?;
        let pid=num(&f["product_id"]).ok_or("missing recovery fill product id")?;
        if !products.contains(&pid)||!fill_ids.insert(id)||f.get("user_id").is_some_and(|v|num(v)!=Some(account)){return Err("invalid recovery fill identity".into())}
        if !matched_ids.contains(&oid){unmatched_fills+=1;}
    }
    Ok((matched,unmatched,unattributed,unmatched_fills))
}
#[cfg(test)]
#[test]
fn ram_recovery_history_never_ignores_unknown_or_unattributed_orders(){
    let local=std::collections::HashSet::from(["known".to_owned()]);
    let orders=[json!({"id":1,"user_id":42,"product_id":12,"client_order_id":"known"}),
        json!({"id":2,"user_id":42,"product_id":12,"client_order_id":"lost"}),
        json!({"id":3,"user_id":42,"product_id":13})];
    let fills=[json!({"id":"f1","order_id":1,"product_id":12}),json!({"id":"f2","order_id":2,"product_id":12})];
    assert_eq!(inspect_history(&orders,&fills,42,[12,13],&local).unwrap(),(1,1,1,1));
    assert!(inspect_history(&orders,&fills,43,[12,13],&local).is_err());
}
pub struct Reader{transport:Testnet,account:u64,products:std::cell::Cell<[Option<Product>;2]>,ids:[u64;2],startup_ready:std::cell::Cell<[bool;2]>,receipt_cache:[std::cell::RefCell<demo_reconcile::ReceiptCache>;2],active_orders:std::cell::Cell<[Option<u64>;2]>,market_state:std::cell::Cell<[(&'static str,u64);2]>}
impl Reader{
    pub(crate) fn latency_report(&self)->Value{self.transport.latency_report()}
    pub(crate) fn identity(&self)->(u64,[u64;2]){(self.account,self.ids)}
    pub(crate) fn active_order_ids(&self)->[Option<u64>;2]{self.active_orders.get()}
    pub(crate) fn market_state(&self)->[(&'static str,u64);2]{self.market_state.get()}
    async fn product_status(&self,a:Asset,transport:&Testnet)->R<(&'static str,u64)>{
        let begin=crate::journal::utc_ns()?;
        let symbol=if a==Asset::Btc{"BTCUSD"}else{"ETHUSD"};
        let reply=transport.product_details(symbol).await.map_err(|_|"product_status_request_failed")?;
        let v=result(&reply)?;
        let i=index(a);
        let p=match product(v,a){
            Ok(p)=>p,
            Err(e)=>{let mut ready=self.startup_ready.get();ready[i]=false;self.startup_ready.set(ready);return Err(e)}
        };
        let mut ready=self.startup_ready.get();
        let mut products=self.products.get();
        let changed=p.id!=self.ids[i]||products[i].is_some_and(|old|p.tick_micro!=old.tick_micro||p.maintenance_ppm!=old.maintenance_ppm||p.fee_gst_ppm!=old.fee_gst_ppm);
        if changed{ready[i]=false;self.startup_ready.set(ready);return Err("Demo product terms changed".into())}
        if !ready[i]{
            let l=transport.request(Method::GET,&format!("/v2/products/{}/orders/leverage",p.id),"","").await.map_err(|_|"startup_writer_leverage_request_failed")?;
            if read_leverage(&l,p.id)?!=50.0{return Err("Demo leverage changed".into())}
            // The two async lane tasks may have updated the other cell
            // while this lane awaited leverage; merge only our own slot.
            products=self.products.get();ready=self.startup_ready.get();
            products[i]=Some(p);ready[i]=true;self.products.set(products);self.startup_ready.set(ready);
            crate::demo_diagnostics::emit("product_lane_initialized",json!({"asset":symbol,"product_id":p.id,"leverage":50}));
        }
        Ok((demo_trading_status(v),begin))
    }
    pub(crate) fn product_for(&self,a:Asset)->Product{self.products.get()[index(a)].expect("legacy reader requires verified products")}
    pub(crate) fn known_product(&self,a:Asset)->Option<Product>{self.products.get()[index(a)]}
    pub(crate) fn startup_ready(&self)->[bool;2]{self.startup_ready.get()}
    fn require_product(&self,a:Asset)->R<Product>{self.known_product(a).ok_or_else(||"product_lane_uninitialized".into())}
    pub(crate) async fn available_micro(&self)->R<i64>{
        let w=self.transport.request(Method::GET,"/v2/wallet/balances","","").await.map_err(|_|"wallet_request_failed")?;
        Ok(demo_reconcile::wallet(&w,self.account)?/100)
    }
    pub(crate) async fn pending_evidence(&self,a:Asset,i:&crate::leadlag_execution::Intent,start:u64)->R<demo_reconcile::Evidence>{
        demo_reconcile::reconcile(&self.transport,self.account,self.require_product(a)?,i,start).await
    }
    pub(crate) async fn pending_evidence_ack(&self,a:Asset,i:&crate::leadlag_execution::Intent,start:u64,ack:Option<u64>)->R<demo_reconcile::Evidence>{
        demo_reconcile::reconcile_ack(&self.transport,self.account,self.require_product(a)?,i,start,ack).await
    }
    pub(crate) async fn pending_evidence_hint(&self,a:Asset,i:&crate::leadlag_execution::Intent,start:u64,ack:Option<u64>,hint:Option<crate::demo_private::TerminalHint>)->R<demo_reconcile::Evidence>{
        demo_reconcile::reconcile_cached(&self.transport,self.account,self.require_product(a)?,i,start,ack,hint,&self.receipt_cache[index(a)]).await
    }
    pub(crate) async fn confirm_execution(&self,a:Asset,i:&crate::leadlag_execution::Intent,start:u64,ack:Option<u64>,posted:Option<demo_reconcile::TerminalReceipt>,hint:Option<crate::demo_private::TerminalHint>)->R<demo_reconcile::ExecutionProof>{
        demo_reconcile::confirm_execution(&self.transport,self.account,self.require_product(a)?,i,start,ack,posted,hint,&self.receipt_cache[index(a)]).await
    }
    pub(crate) async fn deferred_fills(&self,a:Asset,d:&demo_reconcile::DeferredReceipt)->R<Vec<demo_reconcile::FillReceipt>>{
        if d.intent.product_id!=self.ids[index(a)]{return Err("deferred product mismatch".into())}
        demo_reconcile::deferred_fills(&self.transport,a,d).await
    }
    async fn preferences(&self)->R<bool>{
        self.transport.isolated_profile(self.account).await
    }
    async fn authenticated_transport()->R<(Testnet,u64)>{
        if std::env::var("DELTA_BASE_URL").as_deref()!=Ok(TESTNET){return Err("explicit Demo endpoint required".into())}
        let id=|k:&str|->R<u64>{std::env::var(k).ok().and_then(|x|x.parse().ok()).filter(|x|*x>0).ok_or_else(||"invalid expected account identity".into())};
        let account=id("EXPECTED_DELTA_ACCOUNT_ID")?;let main=id("EXPECTED_DELTA_MAIN_ACCOUNT_ID")?;let other=id("EXPECTED_DELTA_OTHER_ACCOUNT_ID")?;
        if account==main||account==other||main==other{return Err("account isolation mismatch".into())}
        let t=Testnet::new(std::env::var("DELTA_DEMO_API_KEY").map_err(|_|"missing Demo key")?,std::env::var("DELTA_DEMO_API_SECRET").map_err(|_|"missing Demo secret")?)?;
        if !t.isolated_profile(account).await.map_err(|_|"startup_reader_profile_request_failed")?{return Err("account profile is not isolated".into())}
        Ok((t,account))
    }
    pub async fn connect()->R<Self>{
        let (t,account)=Self::authenticated_transport().await?;
        let (b,e)=tokio::try_join!(
            async{t.product_details("BTCUSD").await.map_err(|_|"startup_reader_btc_product_request_failed")},
            async{t.product_details("ETHUSD").await.map_err(|_|"startup_reader_eth_product_request_failed")}
        )?;
        let products=[product(result(&b)?,Asset::Btc)?,product(result(&e)?,Asset::Eth)?];
        let ids=products.map(|p|p.id);
        if ids[0]==ids[1]{return Err("product collision".into())}
        Ok(Self::with_products(t,account,ids,products.map(Some),[true;2]))
    }
    // Fast owner loads identity from its existing journal, authenticates the
    // shared account, then initializes each asset independently in background.
    pub(crate) async fn connect_fast(dir:&Path)->R<Self>{
        let (expected,ids)=DurableRuntime::existing_identity(dir)?;
        let (t,account)=Self::authenticated_transport().await?;
        if expected!=account{return Err("account identity collision".into())}
        Ok(Self::with_products(t,account,ids,[None;2],[false;2]))
    }
    fn with_products(transport:Testnet,account:u64,ids:[u64;2],products:[Option<Product>;2],startup_ready:[bool;2])->Self{
        Self{transport,account,ids,products:std::cell::Cell::new(products),startup_ready:std::cell::Cell::new(startup_ready),receipt_cache:std::array::from_fn(|_|std::cell::RefCell::new(demo_reconcile::ReceiptCache::default())),active_orders:std::cell::Cell::new([None;2]),market_state:std::cell::Cell::new([("unknown",0);2])}
    }
    async fn position(&self,a:Asset)->R<i32>{
        let p=self.require_product(a)?;
        demo_reconcile::position(&self.transport.request(Method::GET,"/v2/positions",&format!("?product_id={}",p.id),"").await?)
    }
    // Both assets share the same account-level profile and wallet reads.
    // The position checks still bracket each asset's risk evidence.
    async fn position_snapshot(&self,a:Asset)->R<(i32,bool,bool)>{
        let p=self.require_product(a)?;
        let leverage_path=format!("/v2/products/{}/orders/leverage",p.id);
        let margin_query=format!("?product_ids={}",p.id);
        let order_query=format!("?product_ids={}&state=open,pending&page_size=100",p.id);
        // Leverage is independent of the position bracket. Keep its request
        // in flight through both bracket reads instead of blocking the first.
        let (l,(actual,protection))=tokio::try_join!(
            async{self.transport.request(Method::GET,&leverage_path,"","").await.map_err(|_|"leverage_request_failed".into())},
            async{
                let actual=self.position(a).await.map_err(|_|"position_initial_failed")?;
                let (margined,orders)=tokio::try_join!(
                    async{self.transport.request(Method::GET,"/v2/positions/margined",&margin_query,"").await.map_err(|_|"margined_position_request_failed")},
                    async{self.transport.request(Method::GET,"/v2/orders",&order_query,"").await.map_err(|_|"active_orders_request_failed")}
                )?;
                let protection=demo_reconcile::protection(&margined,&orders,p,self.account,actual).map_err(|_|"position_protection_evidence_invalid")?;
                if self.position(a).await.map_err(|_|"position_final_failed")?!=actual{return Err("position_changed_during_snapshot".into())}
                Ok::<_,Box<dyn std::error::Error>>((actual,protection))
            })?;
        let fifty=read_leverage(&l,p.id).map_err(|_|"leverage_evidence_invalid")?==50.0;
        Ok((actual,protection,fifty))
    }
    pub(crate) async fn snapshot(&self,a:Asset)->R<(i32,bool,bool,u64)>{
        let begin=crate::journal::utc_ns()?;
        let (isolated,(actual,protected,fifty))=tokio::try_join!(
            async{self.preferences().await.map_err(|_|"isolated_profile_failed".into())},
            self.position_snapshot(a))?;
        let end=crate::journal::utc_ns()?;
        check_snapshot_age(begin,end)?;
        Ok((actual,protected,isolated&&fifty,end))
    }
    async fn risk_pair(&self,ids:[u64;2],mq:&str,oq:&str)->R<([Value;2],[Value;2])>{
        let (m,o)=tokio::try_join!(
            async{self.transport.request(Method::GET,"/v2/positions/margined",mq,"").await.map_err(|_|"margined_position_request_failed")},
            async{self.transport.request(Method::GET,"/v2/orders",oq,"").await.map_err(|_|"active_orders_request_failed")})?;
        Ok((demo_reconcile::split_risk(&m,ids,self.account).map_err(|_|"position_protection_evidence_invalid")?,
            demo_reconcile::split_risk(&o,ids,self.account).map_err(|_|"position_protection_evidence_invalid")?))
    }
    async fn positions_pair(&self)->R<[i32;2]>{
        let (b,e)=tokio::try_join!(self.position(Asset::Btc),self.position(Asset::Eth))?;
        Ok([b,e])
    }
    /// An idle, reconciled flat journal needs only a fresh flat-risk check.
    /// This is NOT an order-admission snapshot and never authorizes a write.
    pub(crate) async fn idle_flat_snapshot(&self)->R<()>{
        self.market_state.set([("unknown",0);2]);
        self.active_orders.set([None;2]);
        let begin=crate::journal::utc_ns()?;
        let ids=self.ids;
        let mq=format!("?product_ids={},{}",ids[0],ids[1]);
        let oq=format!("?product_ids={},{}&state=open,pending&page_size=100",ids[0],ids[1]);
        tokio::time::timeout(std::time::Duration::from_nanos(crate::leadlag::MAX_AGE_NS),async{
            let (actual,(m,o))=tokio::try_join!(self.positions_pair(),self.risk_pair(ids,&mq,&oq))?;
            if actual!=[0,0]{return Err("flat_snapshot_unexpected_exposure".into())}
            for i in 0..2{
                demo_reconcile::protection(&m[i],&o[i],self.require_product([Asset::Btc,Asset::Eth][i])?,self.account,0)
                    .map_err(|_|"position_protection_evidence_invalid")?;
            }
            if self.positions_pair().await?!=actual{return Err("position_changed_during_snapshot".into())}
            Ok::<(),Box<dyn std::error::Error>>(())
        }).await.map_err(|_|"account_snapshot_expired")??;
        check_snapshot_age(begin,crate::journal::utc_ns()?)?;
        Ok(())
    }
    // Each independent read retains its own start timestamp. The owner
    // combines only same-epoch, same-generation evidence younger than 2s.
    pub(crate) async fn config_snapshot(&self)->R<([bool;2],u64)>{
        let begin=crate::journal::utc_ns()?;
        let lp=self.ids.map(|id|format!("/v2/products/{id}/orders/leverage"));
        let (isolated,l0,l1)=tokio::try_join!(
            async{self.preferences().await.map_err(|_|"isolated_profile_failed")},
            async{self.transport.request(Method::GET,&lp[0],"","").await.map_err(|_|"leverage_request_failed")},
            async{self.transport.request(Method::GET,&lp[1],"","").await.map_err(|_|"leverage_request_failed")})?;
        let verified=[isolated&&read_leverage(&l0,self.ids[0])?==50.0,isolated&&read_leverage(&l1,self.ids[1])?==50.0];
        if !verified.iter().all(|v|*v){return Err("account_configuration_not_verified".into())}
        check_snapshot_age(begin,crate::journal::utc_ns()?)?;
        Ok((verified,begin))
    }
    pub(crate) async fn wallet_snapshot(&self)->R<(i64,u64)>{
        let begin=crate::journal::utc_ns()?;let available=self.available_micro().await?;
        check_snapshot_age(begin,crate::journal::utc_ns()?)?;Ok((available,begin))
    }
    pub(crate) async fn market_snapshot(&self,a:Asset,transport:&Testnet)->R<(&'static str,u64)>{self.product_status(a,transport).await}
    pub(crate) async fn risk_snapshot(&self,flat_hint:bool)->R<([i32;2],[bool;2],[Option<u64>;2],u64)>{
        let begin=crate::journal::utc_ns()?;
        let ids=self.ids;
        let mq=format!("?product_ids={},{}",ids[0],ids[1]);
        let oq=format!("?product_ids={},{}&state=open,pending&page_size=100",ids[0],ids[1]);
        let (actual,(m,o))=if flat_hint{
            let (actual,risk)=tokio::try_join!(
                async{self.positions_pair().await.map_err(|_|"position_initial_failed".into())},
                self.risk_pair(ids,&mq,&oq))?;
            if actual!=[0,0]{return Err("flat_snapshot_unexpected_exposure".into())}
            (actual,risk)
        }else{
            let actual=self.positions_pair().await.map_err(|_|"position_initial_failed")?;
            (actual,self.risk_pair(ids,&mq,&oq).await?)
        };
        let mut protected=[false;2];let mut active=[None;2];
        for i in 0..2{
            protected[i]=demo_reconcile::protection(&m[i],&o[i],self.require_product([Asset::Btc,Asset::Eth][i])?,self.account,actual[i]).map_err(|_|"position_protection_evidence_invalid")?;
            let rows=o[i]["result"].as_array().ok_or("position_protection_evidence_invalid")?;
            if rows.len()>1{return Err("position_protection_evidence_invalid".into())}
            if let Some(row)=rows.first(){active[i]=Some(row["id"].as_u64().or_else(||row["id"].as_str()?.parse().ok()).filter(|id|*id>0).ok_or("position_protection_evidence_invalid")?);}
        }
        if actual!=self.positions_pair().await.map_err(|_|"position_final_failed")?{return Err("position_changed_during_snapshot".into())}
        check_snapshot_age(begin,crate::journal::utc_ns()?)?;
        Ok((actual,protected,active,begin))
    }
    pub(crate) async fn snapshot_pair(&self,flat_hint:bool)->R<(i64,[(i32,bool,bool,u64);2])>{self.snapshot_pair_with_transport(flat_hint,&self.transport).await}
    pub(crate) async fn snapshot_pair_with_transport(&self,flat_hint:bool,market_transport:&Testnet)->R<(i64,[(i32,bool,bool,u64);2])>{
        let begin=crate::journal::utc_ns()?;
        self.market_state.set([("unknown",0);2]);
        let ((available,_),(isolated,_),m0,m1,(actual,protected,active_orders,_))=tokio::time::timeout(
            std::time::Duration::from_nanos(crate::leadlag::MAX_AGE_NS),
            async{tokio::try_join!(self.wallet_snapshot(),self.config_snapshot(),self.market_snapshot(Asset::Btc,market_transport),self.market_snapshot(Asset::Eth,market_transport),self.risk_snapshot(flat_hint))}
        ).await.map_err(|_|"account_snapshot_expired")??;
        check_snapshot_age(begin,crate::journal::utc_ns()?)?;
        self.active_orders.set(active_orders);self.market_state.set([m0,m1]);
        Ok((available,[(actual[0],protected[0],isolated[0],begin),(actual[1],protected[1],isolated[1],begin)]))
    }
    /// Explicit local recovery of an existing journal. No new intents,
    /// no order submission, and no release on uncertain exchange evidence.
    pub async fn recover_existing(&self,dir:&Path)->R<Value>{
        if !dir.join("00000000000000000000.state.json").is_file(){return Err("existing Demo journal required; no account state initialized".into())}
        let mut d=DurableRuntime::open(dir,self.account,self.ids)?;
        let mut rows=Vec::new();
        for a in [Asset::Btc,Asset::Eth]{
            let i=index(a);let mut outcome="no_pending";
            if let Some(start)=d.pending_start_us(a)?{
                let intent=d.runtime().demo[i].pending.clone().ok_or("missing pending intent")?;
                // Any unresolved response stops this recovery cycle. A
                // missing order is not proof that it never reached exchange.
                let e=self.pending_evidence_ack(a,&intent,start,d.pending_ack_id(a)?).await?;
                let now=crate::journal::utc_ns()?;
                outcome=match d.reconcile_verified(a,&e,now)?{
                    Outcome::Wait=>"unresolved",Outcome::Reconciled=>"reconciled",
                    Outcome::PartialHalt=>"partial_halt",Outcome::IntegrityHalt=>"integrity_halt"};
            }
            let (actual,protected,isolated,observed)=self.snapshot(a).await?;
            let ready=isolated&&d.observe_recovery(a,actual,protected,observed,crate::journal::utc_ns()?)?;
            rows.push(json!({"asset":if i==0{"BTC"}else{"ETH"},"owned_lots":d.runtime().demo[i].owned,
                "actual_lots":actual,"pending":d.runtime().demo[i].pending.is_some(),"halted":d.runtime().demo[i].halted,
                "protection_verified":if actual==0{None}else{Some(protected)},"isolated_50x_verified":isolated,
                "reconciliation":outcome,"recovery_verified":ready}));
        }
        let w=self.transport.request(Method::GET,"/v2/wallet/balances","","").await?;
        let available=demo_reconcile::wallet(&w,self.account)?;
        Ok(json!({"mode":"local_read_only_recovery","account_identity_verified":true,"assets":rows,
            "available_e8":available,"reserved_micro":d.runtime().wallet.reserved(),"recovery_verified":d.recovery_ready()&&rows.iter().all(|r|r["recovery_verified"]==true),
            "gst_complete":false,"funding_complete":false,"orders_enabled":false,"orders_submitted":0}))
    }
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn contract_metadata_requires_identity_and_tick(){
        let mut v=json!({"id":12,"symbol":"BTCUSD","state":"live","trading_status":"operational","contract_value":"0.001","contract_type":"perpetual_futures","is_quanto":false,"tick_size":"0.5","maintenance_margin":"0.5","taker_commission_rate":"0.0005"});
        let p=product(&v,Asset::Btc).unwrap();assert_eq!(p.tick_micro,500000);assert_eq!(p.fee_gst_ppm,590);
        v["trading_status"]=json!("disrupted_cancel_only");assert_eq!(product(&v,Asset::Btc).unwrap().id,12);
        v["state"]=json!("expired");assert!(product(&v,Asset::Btc).is_err());
        v["state"]=json!("live");assert!(product(&v,Asset::Eth).is_err());v["is_quanto"]=json!(true);assert!(product(&v,Asset::Btc).is_err());
    }
}

fn check_snapshot_age(begin:u64,end:u64)->R<()>{
    if end<begin||end-begin>crate::leadlag::MAX_AGE_NS{return Err("account_snapshot_expired".into())}
    Ok(())
}
#[cfg(test)]mod snapshot_tests{
    use super::*;
    #[test]fn strict_shared_snapshot_deadline(){
        let t=10_000_000_000;
        assert!(check_snapshot_age(t,t+crate::leadlag::MAX_AGE_NS).is_ok());
        assert!(check_snapshot_age(t,t+crate::leadlag::MAX_AGE_NS+1).is_err());
        assert!(check_snapshot_age(t,t-1).is_err());
    }
}
