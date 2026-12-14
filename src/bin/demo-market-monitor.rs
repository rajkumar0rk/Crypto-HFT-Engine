//! Continuous public-only Demo market monitor, no authentication or writer.
use crypto_hft_engine::{demo_market::{Feed,DEMO_PUBLIC,SUBSCRIBE},journal,status};
use futures_util::{SinkExt,StreamExt};
use std::{path::Path,time::Duration};
use tokio_tungstenite::{connect_async_with_config,tungstenite::{Message,protocol::WebSocketConfig}};
type R<T>=Result<T,Box<dyn std::error::Error>>;
fn publish(f:&Feed,p:&Path,production:Option<&Path>,connected:bool)->R<()>{
    let now=journal::utc_ns()?;let mut v=f.report(now,connected);
    let prod=production.and_then(crypto_hft_engine::demo_handoff::read_collector);
    v["handoff"]=crypto_hft_engine::demo_handoff::report(prod.as_ref(),f,now,connected);
    status::atomic_write(p,&v.to_string())?;Ok(())
}
async fn run(path:&Path,production:Option<&Path>)->R<()>{
    if rustls::crypto::CryptoProvider::get_default().is_none(){rustls::crypto::ring::default_provider().install_default().map_err(|_|"TLS provider")?;}
    let mut ipc=crypto_hft_engine::signal_ipc::Publisher::new(path.parent().ok_or("missing market directory")?)?;
    let mut f=Feed::default();let mut backoff=5;
    loop{
        f.gap();ipc.demo([None;2],journal::utc_ns()?);publish(&f,path,production,false)?;
        let cfg=WebSocketConfig::default().max_message_size(Some(65536)).max_frame_size(Some(65536));
        let opened=tokio::time::timeout(Duration::from_secs(10),connect_async_with_config(DEMO_PUBLIC,Some(cfg),true)).await;
        if let Ok(Ok((mut ws,_)))=opened{
            if matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Text(SUBSCRIBE.into()))).await,Ok(Ok(()))){
                let mut tick=tokio::time::interval(Duration::from_millis(500));tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut seen=std::time::Instant::now();let mut ping=seen;let mut last_fresh=[seen;2];
                loop{
                    tokio::select!{
                        m=ws.next()=>match m{
                            Some(Ok(Message::Text(raw)))=>{seen=std::time::Instant::now();let now=journal::utc_ns()?;f.ingest(raw.as_bytes(),now);ipc.demo([crypto_hft_engine::leadlag::Asset::Btc,crypto_hft_engine::leadlag::Asset::Eth].map(|a|f.handoff(a,now)),now);}
                            Some(Ok(Message::Ping(p)))=>{if !matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Pong(p))).await,Ok(Ok(()))){break}}
                            Some(Ok(Message::Close(_)))|Some(Err(_))|None=>break,
                            _=>{}
                        },
                        _=tick.tick()=>{
                            if seen.elapsed()>Duration::from_secs(30){break}
                            if ping.elapsed()>Duration::from_secs(15){
                                if !matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Ping(Vec::new().into()))).await,Ok(Ok(()))){break}
                                ping=std::time::Instant::now();
                            }
                            let now=journal::utc_ns()?;
                            for (i,a) in [crypto_hft_engine::leadlag::Asset::Btc,crypto_hft_engine::leadlag::Asset::Eth].into_iter().enumerate(){
                                if f.quote(a,now).is_some(){last_fresh[i]=std::time::Instant::now();}
                                if last_fresh.iter().all(|t|t.elapsed()<Duration::from_secs(2)){backoff=5;}
                            }
                            if last_fresh.iter().any(|t|t.elapsed()>Duration::from_secs(30)){break}
                            ipc.demo([crypto_hft_engine::leadlag::Asset::Btc,crypto_hft_engine::leadlag::Asset::Eth].map(|a|f.handoff(a,now)),now);
                            publish(&f,path,production,true)?;
                        }
                    }
                }
            }
        }
        f.gap();ipc.demo([None;2],journal::utc_ns()?);publish(&f,path,production,false)?;
        // Respect public endpoint rate limits even during a prolonged outage.
        tokio::time::sleep(Duration::from_secs(backoff)).await;backoff=(backoff*2).min(300);
    }
}
#[tokio::main(flavor="current_thread")]
async fn main(){
    let args=std::env::args().collect::<Vec<_>>();
    if !(2..=3).contains(&args.len())||args[1]=="--help"{println!("demo-market-monitor STATUS_PATH [PRODUCTION_STATUS]: public-only testnet quote/mark monitor; never authenticates or sends orders");return}
    if let Err(e)=run(Path::new(&args[1]),args.get(2).map(Path::new)).await{eprintln!("DEMO_PUBLIC_MONITOR_FAILED: {e}");std::process::exit(1)}
}
