use crypto_hft_engine::{execution::Testnet,Side};
use std::{env,path::Path};
#[tokio::main(flavor="current_thread")]
async fn main()->Result<(),Box<dyn std::error::Error>>{
    if rustls::crypto::CryptoProvider::get_default().is_none(){rustls::crypto::ring::default_provider().install_default().map_err(|_|"TLS provider initialization failed")?;}
    let a:Vec<_>=env::args().collect();
    if a.len()<2{println!("TESTNET ONLY: demo-preflight | open | reconcile ID | place ID buy/sell PRICE entry/reduce maker/ioc AUDIT_PATH | cancel ID PRODUCT_ID");return Ok(());}
    if a[1]=="demo-preflight" && a.len()==2{println!("{}",Testnet::demo_preflight().await?);return Ok(());}
    let t=Testnet::from_env()?;
    let v=match a[1].as_str(){
        "open" if a.len()==2=>t.open_orders().await?,
        "reconcile" if a.len()==3=>t.reconcile(&a[2]).await?,
        "place" if a.len()==8=>{
            let side=match a[3].as_str(){"buy"=>Side::Long,"sell"=>Side::Short,_=>return Err("bad side".into())};
            let reduce=match a[5].as_str(){"entry"=>false,"reduce"=>true,_=>return Err("bad position intent".into())};
            let maker=match a[6].as_str(){"maker"=>true,"ioc"=>false,_=>return Err("bad order mode".into())};
            t.place(&a[2],side,&a[4],reduce,maker,Path::new(&a[7])).await?
        }
        "cancel" if a.len()==4=>t.cancel(&a[2],a[3].parse()?).await?,
        _=>return Err("invalid testnet command; run without arguments for usage".into()),
    };
    println!("{}",serde_json::to_string_pretty(&v)?);Ok(())
}
