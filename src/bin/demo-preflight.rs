use crypto_hft_engine::execution::Testnet;
#[tokio::main(flavor="current_thread")]
async fn main(){
    let a=std::env::args().collect::<Vec<_>>();
    if !((a.len()==2&&matches!(a[1].as_str(),"--check"|"--set-leverage"|"--readiness"))||(a.len()==3&&a[1]=="--recover-existing")){
        println!("Demo account preflight: --check (read-only), --readiness (account snapshot), --set-leverage (configure both products to 10x). --recover-existing DIR (read-only exchange reconciliation of an existing local journal). No order submission commands.");
        return
    }
    if rustls::crypto::CryptoProvider::get_default().is_none()&&rustls::crypto::ring::default_provider().install_default().is_err(){
        eprintln!("DEMO_PREFLIGHT_FAILED: TLS provider");std::process::exit(1)
    }
    let result=match a[1].as_str(){"--recover-existing"=>match crypto_hft_engine::demo_recovery::Reader::connect().await{Ok(r)=>r.recover_existing(std::path::Path::new(&a[2])).await,Err(e)=>Err(e)},"--set-leverage"=>Testnet::demo_setup_leverage().await,"--readiness"=>Testnet::demo_readiness().await,_=>Testnet::demo_preflight().await};
    match result{
        Ok(v)=>println!("{v}"),
        Err(e)=>{eprintln!("DEMO_PREFLIGHT_FAILED: {e}");std::process::exit(1)}
    }
}
