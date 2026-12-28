//! Native testnet order transport. No automatic strategy wiring or CLI.
//! Only called by an explicitly activated, single-owner runtime after
//! recovery, account checks and margin reservations. CI uses mock transport.
use crate::{demo_order::Prepared,leadlag::Asset,leadlag_execution::{Direction,Intent,Lane,LOTS},
    execution::{Testnet,TESTNET,verify_product,verify_live_product_identity,read_leverage}};
use reqwest::Method;
use serde_json::{json,Value};
use std::{fs::{File,OpenOptions},io::{Read,Write},path::Path};
#[cfg(unix)]use std::os::unix::fs::{OpenOptionsExt,PermissionsExt};
type R<T>=Result<T,Box<dyn std::error::Error>>;
#[derive(Debug,PartialEq,Eq)]
pub enum Submission{Acknowledged{exchange_order_id:u64},Unknown}
#[derive(Clone,Copy,Debug,Default)]
pub(crate) struct PostTiming{pub post_ns:u64,pub response_ns:u64}
fn valid_id(id:&str)->bool{!id.is_empty()&&id.len()<=32&&id.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'||b==b'_')}
fn decimal(p:i64)->String{format!("{}.{:06}",p/1_000_000,p%1_000_000)}
fn number(v:&Value)->Option<u64>{v.as_u64().or_else(||v.as_str()?.parse().ok())}
fn symbol(asset:Asset)->&'static str{if asset==Asset::Btc{"BTCUSD"}else{"ETHUSD"}}
pub(crate) fn validate(p:&Prepared,lane:&Lane,pid:u64,now:u64)->R<()>{
    let i=&p.intent;
    if pid==0||i.product_id!=pid||lane.product_id!=pid||lane.halted||lane.pending.as_ref()!=Some(i)||
       i.before!=lane.owned||i.before.unsigned_abs()>LOTS as u32||!valid_id(&i.id)||
       i.size<=0||i.size>LOTS||(!i.reduce_only&&p.limit_micro<=0)||(i.reduce_only&&p.limit_micro!=0)||p.valid_until_ns<now||
       p.valid_until_ns-now>crate::leadlag::MAX_AGE_NS{return Err("unverified or expired Demo intent".into());}
    let mut expected=if i.reduce_only{
        json!({"product_id":pid,"size":i.size,"side":if i.side==Direction::Buy{"buy"}else{"sell"},
            "order_type":"market_order","reduce_only":true,"time_in_force":"ioc","client_order_id":i.id})
    }else{
        json!({"product_id":pid,"size":i.size,"side":if i.side==Direction::Buy{"buy"}else{"sell"},
            "order_type":"market_order","reduce_only":false,"client_order_id":i.id})
    };
    if i.reduce_only{
        if p.stop_micro.is_some()||p.reserve_micro!=0||!((i.before>0&&i.side==Direction::Sell&&i.size==i.before)||(i.before<0&&i.side==Direction::Buy&&i.size==-i.before)){
            return Err("invalid reduce-only intent".into())
        }
    }else{
        let stop=p.stop_micro.filter(|s|*s>0).ok_or("missing native stop")?;
        if i.before!=0||i.size!=LOTS||p.reserve_micro<=0||p.reserve_micro>100_000_000||
           (i.side==Direction::Buy&&stop>=p.limit_micro)||(i.side==Direction::Sell&&stop<=p.limit_micro){return Err("invalid protected entry".into());}
        expected["bracket_stop_loss_price"]=json!(decimal(stop));
        expected["bracket_stop_trigger_method"]=json!("mark_price");
    }
    if p.body!=expected{return Err("Demo order payload differs from validated intent".into())}
    Ok(())
}
fn verify_ack(v:&Value,i:&Intent,account:u64,asset:Asset)->Option<u64>{
    let o=v.get("result")?;
    if v.get("success")?.as_bool()!=Some(true)||number(o.get("user_id")?)!=Some(account)||
       number(o.get("product_id")?)!=Some(i.product_id)||o.get("product_symbol")?.as_str()!=Some(symbol(asset))||
       o.get("client_order_id")?.as_str()!=Some(i.id.as_str())||number(o.get("size")?)!=Some(i.size as u64)||
       o.get("side")?.as_str()!=Some(if i.side==Direction::Buy{"buy"}else{"sell"})||
       o.get("reduce_only")?.as_bool()!=Some(i.reduce_only){return None}
    number(o.get("id")?).filter(|n|*n>0)
}
pub(crate) trait Transport{
    async fn post(&mut self,body:&str)->R<Value>;
}
struct ExchangeTransport<'a>(&'a Testnet);
impl Transport for ExchangeTransport<'_>{
    async fn post(&mut self,body:&str)->R<Value>{self.0.request(Method::POST,"/v2/orders","",body).await}
}
// A distinct write-ahead submission record prevents duplicate POSTs even
// if a previous response was lost. Never infer a fill from this record.
pub(crate) async fn submit_once<T:Transport>(transport:&mut T,asset:Asset,account:u64,pid:u64,p:&Prepared,lane:&Lane,dir:&Path,clock:impl Fn()->R<u64>)->R<Submission>{
    submit_guarded(transport,asset,account,pid,p,lane,dir,clock,||true,|_|{}).await
}
async fn submit_guarded<T:Transport>(transport:&mut T,asset:Asset,account:u64,pid:u64,p:&Prepared,lane:&Lane,dir:&Path,clock:impl Fn()->R<u64>,guard:impl Fn()->bool,observe:impl Fn(PostTiming))->R<Submission>{
    let now=clock()?;
    // Validate structure even if time expired so an explicit durable no-POST
    // terminal record can safely resolve the locally prepared intent.
    validate(p,lane,pid,now.min(p.valid_until_ns))?;
    let path=dir.join(format!("{}.intent.json",p.intent.id));
    let mut buf=Vec::new();File::open(path)?.take(4097).read_to_end(&mut buf)?;
    if buf.len()>4096||serde_json::from_slice::<Intent>(&buf)?!=p.intent{return Err("durable intent mismatch".into())}
    #[cfg(unix)]if std::fs::metadata(dir)?.permissions().mode()&0o077!=0{return Err("audit directory must be private".into())}
    submit_audited(transport,asset,account,p,dir,false,clock,guard,observe).await
}
// Shared write-ahead duplicate marker. The fast path consumes the
// coordinator's immutable ticket, without rebuilding or rereading its intent.
fn open_submission_audit(dir:&Path,p:&Prepared,asset:Asset,ram_first:bool)->R<File>{
    let path=dir.join(format!("{}.submission.jsonl",p.intent.id));
    let mut opts=OpenOptions::new();opts.write(true).create_new(true);
    #[cfg(unix)]opts.mode(0o600);
    let mut audit=opts.open(path)?;
    writeln!(audit,"{}",json!({"event":"prepared","client_order_id":p.intent.id,"endpoint":"delta-india-testnet","asset":symbol(asset),"body":p.body,"reserve_micro":p.reserve_micro,"valid_until_ns":p.valid_until_ns,"ram_first":ram_first}))?;
    audit.sync_all()?;File::open(dir)?.sync_all()?;
    Ok(audit)
}
async fn finish_submission_audit(audit:Option<File>,dir:&Path,p:&Prepared,asset:Asset,line:Value)->R<()>{
    if let Some(mut f)=audit{
        writeln!(f,"{}",line)?;f.sync_all()?;
    }else{
        // Testnet RAM-first: response (including timeout) has already
        // returned. Offload only the independent disk task.
        let dir=dir.to_owned();let p=p.clone();
        tokio::task::spawn_blocking(move||->Result<(),String>{
            let mut f=open_submission_audit(&dir,&p,asset,true).map_err(|e|e.to_string())?;
            writeln!(f,"{}",line).map_err(|e|e.to_string())?;
            f.sync_all().map_err(|e|e.to_string())
        }).await?.map_err(|e|->Box<dyn std::error::Error>{e.into()})?;
    }
    Ok(())
}
async fn submit_audited<T:Transport>(transport:&mut T,asset:Asset,account:u64,p:&Prepared,dir:&Path,ram_first:bool,clock:impl Fn()->R<u64>,guard:impl Fn()->bool,observe:impl Fn(PostTiming))->R<Submission>{
    // In the opt-in RAM mode the one-use coordinator ticket and durable
    // startup recovery fence replace per-order write-ahead duplicate I/O.
    // Never retry the POST; on ambiguity keep the pending ID.
    let audit=if ram_first{None}else{Some(open_submission_audit(dir,p,asset,false)?)};
    let body=p.body.to_string();
    let now=clock()?;
    if now>p.valid_until_ns||!guard(){
        finish_submission_audit(audit,dir,p,asset,json!({"event":"expired_before_post","at_ns":now})).await?;
        return Err("Demo admission invalidated before POST".into())
    }
    let post_at=clock()?;
    let mut terminal=None;
    let outcome=match transport.post(&body).await{
        Ok(v)=>{
            let ack=verify_ack(&v,&p.intent,account,asset);
            if let Some(id)=ack{terminal=crate::demo_reconcile::terminal_receipt(&v,&p.intent,account,asset).ok().filter(|r|r.exchange_order_id==id);}
            ack.map(|id|Submission::Acknowledged{exchange_order_id:id}).unwrap_or(Submission::Unknown)
        },
        Err(_)=>Submission::Unknown,
    };
    let ack_at=clock()?;
    observe(PostTiming{post_ns:post_at,response_ns:ack_at});
    // Sequential: only after the POST future returns do RAM-first orders
    // create a submission audit, including ambiguous transport outcomes.
    let line=match outcome{
        Submission::Acknowledged{exchange_order_id}=>json!({"event":"acknowledged_not_fill","exchange_order_id":exchange_order_id,"terminal_receipt":terminal,"post_at_ns":post_at,"ack_at_ns":ack_at}),
        Submission::Unknown=>json!({"event":"unknown_reconcile_before_any_retry","post_at_ns":post_at,"ack_at_ns":ack_at}),
    };
    finish_submission_audit(audit,dir,p,asset,line).await?;
    Ok(outcome)
}
pub struct DemoWriter{transport:Testnet,account:u64,products:[u64;2]}
impl DemoWriter{
    pub(crate) fn market_transport(&self)->&Testnet{&self.transport}
    pub(crate) fn latency_report(&self)->Value{self.transport.latency_report()}
    pub(crate) async fn warm_order_connection(&self)->R<()>{self.transport.warm_order_connection().await}
    pub(crate) fn identity(&self)->(u64,[u64;2]){(self.account,self.products)}
    /// Local runtime only. This method does not submit orders.
    pub async fn connect()->R<Self>{Self::connect_impl(false).await}
    pub(crate) async fn connect_recovery()->R<Self>{Self::connect_impl(true).await}
    async fn authenticated_transport()->R<(Testnet,u64)>{
        if std::env::var("DELTA_BASE_URL").as_deref()!=Ok(TESTNET){return Err("Demo-only endpoint required".into())}
        if std::env::var("HFT_DEMO_WRITE").as_deref()!=Ok("YES"){return Err("Demo write gate closed".into())}
        let id=|key:&str|->R<u64>{std::env::var(key).ok().and_then(|x|x.parse::<u64>().ok()).filter(|n|*n>0).ok_or_else(||"invalid expected account identity".into())};
        let account=id("EXPECTED_DELTA_ACCOUNT_ID")?;let main=id("EXPECTED_DELTA_MAIN_ACCOUNT_ID")?;let other=id("EXPECTED_DELTA_OTHER_ACCOUNT_ID")?;
        if account==main||account==other||main==other{return Err("account identity collision".into())}
        let transport=Testnet::new(std::env::var("DELTA_DEMO_API_KEY").map_err(|_|"missing Demo key")?,std::env::var("DELTA_DEMO_API_SECRET").map_err(|_|"missing Demo secret")?)?;
        if !transport.isolated_profile(account).await.map_err(|_|"startup_writer_profile_request_failed")?{return Err("isolated margin not verified by Demo profile".into())}
        Ok((transport,account))
    }
    pub(crate) async fn connect_fast(expected:(u64,[u64;2]))->R<Self>{
        let (transport,account)=Self::authenticated_transport().await?;
        if account!=expected.0||expected.1[0]==0||expected.1[1]==0||expected.1[0]==expected.1[1]{return Err("Demo reader/writer identity mismatch".into())}
        // Pre-establish the dedicated order connection before the signal loop.
        // This is a public read-only product lookup; it cannot place an order.
        transport.warm_order_connection().await?;
        // FastOwner independently initializes metadata and leverage for each
        // asset before admitting that lane. The writer never guesses IDs.
        Ok(Self{transport,account,products:expected.1})
    }
    async fn connect_impl(recovery:bool)->R<Self>{
        let (transport,account)=Self::authenticated_transport().await?;
        let mut products=[0;2];
        for (index,(s,contract)) in [("BTCUSD",1000),("ETHUSD",10000)].into_iter().enumerate(){
            let p=transport.product_details(s).await.map_err(|_|"startup_writer_product_request_failed")?;
            let v=p.get("result").ok_or("missing product")?;
            let pid=if recovery{verify_live_product_identity(v,s,contract)?}else{verify_product(v,s,contract)?};
            let l=transport.request(Method::GET,&format!("/v2/products/{pid}/orders/leverage"),"","").await.map_err(|_|"startup_writer_leverage_request_failed")?;
            if read_leverage(&l,pid)?!=crate::demo_order::DEMO_LEVERAGE as f64{return Err("50x Demo leverage not verified".into())}
            products[index]=pid;
        }
        if products[0]==products[1]{return Err("product identity collision".into())}
        Ok(Self{transport,account,products})
    }
    /// Read-only reconciliation for an already recorded pending intent.
    pub async fn reconcile_pending(&self,asset:Asset,product:crate::demo_order::Product,lane:&Lane,start_us:u64)->R<crate::demo_reconcile::Evidence>{
        let pid=self.products[if asset==Asset::Btc{0}else{1}];
        if product.asset!=asset||product.id!=pid||lane.product_id!=pid{return Err("reconciliation product mismatch".into())}
        let i=lane.pending.as_ref().ok_or("no pending intent")?;
        crate::demo_reconcile::reconcile(&self.transport,self.account,product,i,start_us).await
    }
    pub async fn funding_receipts(&self,asset:Asset,start_us:u64,end_us:u64)->R<Vec<crate::demo_reconcile::FundingReceipt>>{
        crate::demo_reconcile::funding_window(&self.transport,self.account,self.products[if asset==Asset::Btc{0}else{1}],start_us,end_us).await
    }
    /// Step 2 must provide the recovered, single-owner lane and verified
    /// current market/position/protection/wallet evidence. This only transports
    /// the already validated, persisted order. It never retries a submission.
    pub async fn submit(&self,asset:Asset,p:&Prepared,lane:&Lane,dir:&Path)->R<Submission>{
        if std::env::var("HFT_DEMO_WRITE").as_deref()!=Ok("YES"){return Err("Demo write gate closed".into())}
        let pid=self.products[if asset==Asset::Btc{0}else{1}];
        let mut transport=ExchangeTransport(&self.transport);
        submit_once(&mut transport,asset,self.account,pid,p,lane,dir,||Ok(crate::journal::utc_ns()?)).await
    }
    pub(crate) async fn submit_ticket(&self,ticket:crate::leadlag_store::DirectTicket,guard:impl Fn()->bool,observe:impl Fn(PostTiming))->R<Submission>{
        if std::env::var("HFT_DEMO_WRITE").as_deref()!=Ok("YES")||std::env::var("DELTA_BASE_URL").as_deref()!=Ok(TESTNET){return Err("Demo write gate closed".into())}
        let ram_first=ticket.ram_first();
        let (p,asset,account,dir)=ticket.into_parts();
        if account!=self.account||p.intent.product_id!=self.products[if asset==Asset::Btc{0}else{1}]{return Err("Demo ticket identity mismatch".into())}
        let mut transport=ExchangeTransport(&self.transport);
        submit_audited(&mut transport,asset,account,&p,&dir,ram_first,||Ok(crate::journal::utc_ns()?),guard,observe).await
    }
}
#[cfg(test)]mod tests{
    use super::*;
    use crate::{Quote,demo_order::{Product,DemoQuote}};
    struct Mock{calls:u32,response:Option<Value>}
    impl Transport for Mock{async fn post(&mut self,_:&str)->R<Value>{self.calls+=1;self.response.take().ok_or_else(||"mock timeout".into())}}
    fn fixture(asset:Asset)->(Prepared,Lane){
        let pid=if asset==Asset::Btc{12}else{13};let price=if asset==Asset::Btc{50_000_000_000}else{2_000_000_000};
        let i=Intent{id:"test-1".into(),product_id:pid,side:Direction::Buy,size:5,reduce_only:false,before:0};
        let q=Quote{bid:price,ask:price+100_000,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:1,received_ns:1,sequence:1};
        let p=Product{asset,id:pid,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590}.prepare(&i,DemoQuote{quote:q,mark_micro:price,mark_at:1},1,100_000_000).unwrap();
        (p,Lane::new(pid).unwrap())
    }
    fn dir()->std::path::PathBuf{
        let d=std::env::temp_dir().join(format!("hft-writer-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        std::fs::create_dir(&d).unwrap();
        #[cfg(unix)]std::fs::set_permissions(&d,std::fs::Permissions::from_mode(0o700)).unwrap();
        d
    }
    fn ack(asset:Asset,pid:u64)->Value{json!({"success":true,"result":{"id":77,"user_id":42,"product_id":pid,"product_symbol":symbol(asset),"client_order_id":"test-1","size":5,"side":"buy","reduce_only":false}})}
    #[tokio::test]async fn btc_eth_ack_not_fill_and_no_duplicate(){
        for a in [Asset::Btc,Asset::Eth]{
            let (p,mut l)=fixture(a);let d=dir();l.persist_intent(p.intent.clone(),&d).unwrap();
            let mut m=Mock{calls:0,response:Some(ack(a,l.product_id))};
            assert_eq!(submit_once(&mut m,a,42,l.product_id,&p,&l,&d,||Ok(1)).await.unwrap(),Submission::Acknowledged{exchange_order_id:77});
            assert!(l.pending.is_some());assert_eq!(l.owned,0);
            assert!(submit_once(&mut m,a,42,l.product_id,&p,&l,&d,||Ok(1)).await.is_err());assert_eq!(m.calls,1);
            std::fs::remove_dir_all(d).unwrap();
        }
    }
    #[tokio::test]async fn direct_transport_keeps_exclusive_duplicate_marker_and_expiry(){
        let (p,mut lane)=fixture(Asset::Btc);let d=dir();
        lane.persist_intent(p.intent.clone(),&d).unwrap();
        let mut m=Mock{calls:0,response:Some(ack(Asset::Btc,12))};
        assert!(submit_audited(&mut m,Asset::Btc,42,&p,&d,false,||Ok(1),||true,|_|{}).await.is_ok());
        assert!(submit_audited(&mut m,Asset::Btc,42,&p,&d,false,||Ok(1),||true,|_|{}).await.is_err());
        assert_eq!(m.calls,1);
        std::fs::remove_dir_all(d).unwrap();
        let (p,mut lane)=fixture(Asset::Btc);let d=dir();lane.persist_intent(p.intent.clone(),&d).unwrap();
        let mut m=Mock{calls:0,response:None};
        assert!(submit_audited(&mut m,Asset::Btc,42,&p,&d,false,||Ok(p.valid_until_ns+1),||true,|_|{}).await.is_err());
        assert_eq!(m.calls,0);std::fs::remove_dir_all(d).unwrap();
    }
    #[tokio::test]async fn ram_first_audit_is_created_only_after_transport_returns(){
        struct NoPrewrite{dir:std::path::PathBuf,calls:u32}
        impl Transport for NoPrewrite{
            async fn post(&mut self,_:&str)->R<Value>{
                assert_eq!(std::fs::read_dir(&self.dir)?.count(),0);
                self.calls+=1;Err("mock lost response".into())
            }
        }
        let (p,_)=fixture(Asset::Btc);let d=dir();let mut m=NoPrewrite{dir:d.clone(),calls:0};
        assert_eq!(submit_audited(&mut m,Asset::Btc,42,&p,&d,true,||Ok(1),||true,|_|{}).await.unwrap(),Submission::Unknown);
        assert_eq!(m.calls,1);
        let rows=std::fs::read_to_string(d.join("test-1.submission.jsonl")).unwrap();
        let last:Value=serde_json::from_str(rows.lines().last().unwrap()).unwrap();
        assert_eq!(last["event"],"unknown_reconcile_before_any_retry");
        std::fs::remove_dir_all(d).unwrap();
    }
    #[tokio::test]async fn guard_rejection_proves_no_post(){
        let (p,mut l)=fixture(Asset::Btc);let d=dir();l.persist_intent(p.intent.clone(),&d).unwrap();
        let mut m=Mock{calls:0,response:Some(ack(Asset::Btc,l.product_id))};
        assert!(submit_guarded(&mut m,Asset::Btc,42,12,&p,&l,&d,||Ok(1),||false,|_|{}).await.is_err());
        assert_eq!(m.calls,0);
        let rows=std::fs::read_to_string(d.join("test-1.submission.jsonl")).unwrap();
        let last:Value=serde_json::from_str(rows.lines().last().unwrap()).unwrap();
        assert_eq!(last["event"],"expired_before_post");
        std::fs::remove_dir_all(d).unwrap();
    }
    #[tokio::test]async fn timeout_and_foreign_ack_remain_unknown(){
        for response in [None,Some(ack(Asset::Btc,13))]{
            let (p,mut l)=fixture(Asset::Btc);let d=dir();l.persist_intent(p.intent.clone(),&d).unwrap();
            let mut m=Mock{calls:0,response};
            assert_eq!(submit_once(&mut m,Asset::Btc,42,12,&p,&l,&d,||Ok(1)).await.unwrap(),Submission::Unknown);
            assert!(l.pending.is_some());assert!(submit_once(&mut m,Asset::Btc,42,12,&p,&l,&d,||Ok(1)).await.is_err());assert_eq!(m.calls,1);
            std::fs::remove_dir_all(d).unwrap();
        }
    }
    #[tokio::test]async fn stale_tampered_or_unpersisted_never_post(){
        let (mut p,mut l)=fixture(Asset::Eth);let d=dir();let mut m=Mock{calls:0,response:None};
        assert!(submit_once(&mut m,Asset::Eth,42,13,&p,&l,&d,||Ok(1)).await.is_err());
        l.persist_intent(p.intent.clone(),&d).unwrap();
        assert!(submit_once(&mut m,Asset::Eth,42,13,&p,&l,&d,||Ok(p.valid_until_ns+1)).await.is_err());
        p.body["cancel_orders_accepted"]=json!(true);
        assert!(submit_once(&mut m,Asset::Eth,42,13,&p,&l,&d,||Ok(1)).await.is_err());
        assert_eq!(m.calls,0);std::fs::remove_dir_all(d).unwrap();
    }
}
