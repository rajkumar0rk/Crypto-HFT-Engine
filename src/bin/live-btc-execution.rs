//! Live BTC service in read-only commissioning mode. No production writes.
use crypto_hft_engine::{live_btc::{self,Reader},signal_ipc::Receiver,journal,status};
use std::{path::Path,time::{Duration,Instant},os::unix::fs::PermissionsExt};
type R<T>=Result<T,Box<dyn std::error::Error>>;
async fn run(root:&Path)->R<()>{
    let data=root.join("data");let public=root.join("public");
    let private=data.join("live-btc");std::fs::create_dir_all(&private)?;
    std::fs::set_permissions(&private,std::fs::Permissions::from_mode(0o700))?;
    let out=public.join("live-btc.json");
    let config=live_btc::LiveConfig::from_env()?;
    // Never accept an arm variable in commissioning mode.
    #[cfg(feature="live-orders")]
    if std::env::var("HFT_LIVE_WRITE").as_deref()==Ok("YES"){
        return tokio::task::LocalSet::new().run_until(crypto_hft_engine::live_btc_owner::run(root,config)).await
    }
    if std::env::var("HFT_LIVE_WRITE").is_ok_and(|v|v!="NO"){
        status::atomic_write(&out,&live_btc::report_config(journal::utc_ns()?,false,None,false,None,"write_arm_rejected",config).to_string())?;
        return Err("production order submission not validated".into())
    }
    let ipc=Receiver::bind_live_btc(&data)?;let mut events=ipc.latest.clone();
    let reader=Reader::with_config(config).ok();
    let account=std::env::var("HFT_LIVE_ACCOUNT_ID").ok().and_then(|s|s.parse::<u64>().ok()).filter(|n|*n>0);
    let mut snapshot=None;let mut refreshed=Instant::now()-Duration::from_secs(60);
    let mut published=Instant::now()-Duration::from_secs(60);
    let mut last_candidate=None;
    loop{
        if refreshed.elapsed()>=Duration::from_secs(30){
            refreshed=Instant::now();snapshot=None;
            if let (Some(r),Some(a))=(&reader,account){
                if let Ok(Ok(v))=tokio::time::timeout(Duration::from_secs(20),r.preflight(a)).await{snapshot=Some((Instant::now(),v));}
            }
        }
        let now=journal::utc_ns()?;
        let signal=ipc.latest.borrow().signals(now)[0];
        let verified=snapshot.as_ref().filter(|(t,_)|t.elapsed()<Duration::from_secs(35)).map(|(_,v)|*v);
        let preview=verified.and_then(|(p,b)|live_btc::plan_config(p,signal?,now,b,0,false,"live-preview",config));
        let reason=if reader.is_none()||account.is_none(){"awaiting_live_credentials"}else if verified.is_none(){"live_preflight_unverified"}else if signal.is_none(){"waiting_for_shared_btc_signal"}else{"preview_only"};
        // Record only state changes in commissioning, not every tick or fake fill.
        let key=preview.as_ref().map(|p|p.intent.side);
        if key!=last_candidate{
            let evidence=live_btc::report_config(now,verified.is_some(),verified.map(|(_,b)|b),signal.is_some(),preview.as_ref(),reason,config);
            let path=private.join("last-candidate.json");
            status::durable_write(&path,evidence.to_string().as_bytes())?;
            last_candidate=key;
        }
        if published.elapsed()>=Duration::from_secs(1){
            status::atomic_write(&out,&live_btc::report_config(now,verified.is_some(),verified.map(|(_,b)|b),signal.is_some(),preview.as_ref(),reason,config).to_string())?;
            published=Instant::now();
        }
        tokio::select!{_=events.changed()=>{},_=tokio::time::sleep(Duration::from_millis(100))=>{}}
    }
}
#[tokio::main(flavor="current_thread")]
async fn main(){
    let a=std::env::args().collect::<Vec<_>>();
    if a.len()!=2{eprintln!("live-btc-execution ROOT (read-only commissioning)");std::process::exit(2)}
    if rustls::crypto::CryptoProvider::get_default().is_none()&&rustls::crypto::ring::default_provider().install_default().is_err(){std::process::exit(1)}
    if let Err(error)=run(Path::new(&a[1])).await{eprintln!("LIVE_BTC_EXECUTION_STOPPED: {error:?}");std::process::exit(1)}
}
