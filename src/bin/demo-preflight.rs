use crypto_hft_engine::execution::Testnet;
#[tokio::main(flavor="current_thread")]
async fn main(){
    let a=std::env::args().collect::<Vec<_>>();
    if a.len()!=2||a[1]!="--check"{
        println!("Demo account read-only preflight. Use --check locally; no order submission commands.");
        return
    }
    if rustls::crypto::CryptoProvider::get_default().is_none()&&rustls::crypto::ring::default_provider().install_default().is_err(){
        eprintln!("DEMO_PREFLIGHT_FAILED: TLS provider");std::process::exit(1)
    }
    match Testnet::demo_preflight().await{
        Ok(v)=>println!("{v}"),
        Err(e)=>{eprintln!("DEMO_PREFLIGHT_FAILED: {e}");std::process::exit(1)}
    }
}
