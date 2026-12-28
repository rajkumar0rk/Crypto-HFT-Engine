//! M9 continuous authenticated Demo account verification, deliberately
//! read-only. No order submission, no leverage changes, no credential output.
use crypto_hft_engine::{execution::Testnet,demo_handoff::{read_collector,signal},journal,status,leadlag::Asset};
use serde_json::{Value,json};
use std::{path::Path,time::Duration};
type R<T>=Result<T,Box<dyn std::error::Error>>;
fn report(account:Option<&Value>,production:Option<&Value>,demo:Option<&Value>,now:u64)->Value{
    // Copy only whitelisted status fields, never a raw private response.
    let authenticated=account.is_some_and(|v|v["account_identity_verified"]==true);
    let rows=[("BTC",Asset::Btc),("ETH",Asset::Eth)].into_iter().map(|(name,a)|{
        let s=production.and_then(|p|signal(p,a,now));
        let d=demo.filter(|d|d["mode"]=="demo_public_read_only"&&d["connected"]==true&&d["orders_enabled"]==false)
            .filter(|d|d["updated_ns"].as_u64().is_some_and(|t|t<=now&&now-t<=2_000_000_000))
            .and_then(|d|d["assets"].as_array()).and_then(|xs|xs.iter().find(|x|x["asset"]==name))
            .is_some_and(|x|x["fresh"]==true&&x["mark_at_ns"].as_u64().is_some_and(|t|t<=now&&now-t<=2_000_000_000)
                &&x["quote"]["exchange_ns"].as_u64().is_some_and(|t|t<=now&&now-t<=2_000_000_000));
        let symbol=format!("{name}USD");
        let leverage=account.and_then(|v|v["products"].as_array()).and_then(|xs|xs.iter().find(|x|x["symbol"]==symbol)).and_then(|x|x["leverage"].as_f64());
        json!({"asset":name,"leverage":leverage,"production_signal_fresh":s.is_some(),"demo_market_fresh":d,
            "candidate":s.map(|s|format!("{:?}",s.evaluate().flat))})
    }).collect::<Vec<_>>();
    let flag=|key:&str|account.is_some_and(|v|v[key]==true);
    json!({"mode":"authenticated_demo_verification_only","updated_ns":now,"authenticated":authenticated,
        "account_identity_verified":authenticated,"available_usd":account.and_then(|v|v["available_usd"].as_f64()),
        "isolated_api_verified":flag("isolated_verified"),"flat_verified":flag("flat_verified"),
        "no_active_orders_verified":flag("no_active_orders_verified"),"flat_start_checks_passed":flag("flat_start_checks_passed"),
        "assets":rows,"orders_enabled":false,"orders_submitted":0,"execution_active":false,
        "account_error":if authenticated{None}else{Some("readiness_unavailable")}})
}
async fn run(root:&Path)->R<()>{
    let out=root.join("data/demo-account-verification.json");
    let prod=root.join("public/status.json");let demo=root.join("data/demo-public-market.json");
    // Clear stale success immediately before every private polling cycle.
    // Private requests are bounded and run separately from the paper collector.
    loop{
        let now=journal::utc_ns()?;
        status::atomic_write(&out,&report(None,None,None,now).to_string())?;
        let account=tokio::time::timeout(Duration::from_secs(30),Testnet::demo_readiness()).await.ok().and_then(Result::ok);
        let p=read_collector(&prod);let d=read_collector(&demo);
        let v=report(account.as_ref(),p.as_ref(),d.as_ref(),journal::utc_ns()?);
        status::atomic_write(&out,&v.to_string())?;
        // Logs contain only sanitized readiness; do not print API errors or bodies.
        println!("DEMO_ACCOUNT_VERIFICATION authenticated={} isolated_api_verified={} orders_enabled=false",v["authenticated"],v["isolated_api_verified"]);
        tokio::time::sleep(Duration::from_secs(30)).await;
    }
}
#[tokio::main(flavor="current_thread")]
async fn main(){
    let a=std::env::args().collect::<Vec<_>>();
    if a.len()==2&&a[1]=="--help"{println!("demo-account-monitor ROOT: continuous read-only Demo verification; no order transport");return}
    if a.len()!=2{std::process::exit(2)}
    if rustls::crypto::CryptoProvider::get_default().is_none()&&rustls::crypto::ring::default_provider().install_default().is_err(){std::process::exit(1)}
    if run(Path::new(&a[1])).await.is_err(){eprintln!("DEMO_ACCOUNT_MONITOR_FAILED");std::process::exit(1)}
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn absent_margin_and_account_never_enable_orders(){
        let a=json!({"account_identity_verified":true,"available_usd":100,"flat_verified":true,"no_active_orders_verified":true,
            "isolated_verified":false,"products":[{"symbol":"BTCUSD","leverage":10},{"symbol":"ETHUSD","leverage":10}]});
        let v=report(Some(&a),None,None,1);
        assert_eq!(v["authenticated"],true);assert_eq!(v["isolated_api_verified"],false);
        assert_eq!(v["orders_enabled"],false);assert_eq!(v["execution_active"],false);
        assert_eq!(v["assets"][0]["leverage"],10.0);assert_eq!(v["assets"][0]["demo_market_fresh"],false);
        assert_eq!(report(None,None,None,2)["authenticated"],false);
    }
}
