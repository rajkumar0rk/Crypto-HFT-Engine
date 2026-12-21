//! Optional raw research recorder. Never sends orders or uses credentials.
use crate::{depth::Book, feed};
use futures_util::{SinkExt, StreamExt};
use std::{fs::OpenOptions, io::{self, BufWriter, Write}, sync::Arc, time::{Duration,Instant,SystemTime,UNIX_EPOCH}};
use tokio::{sync::mpsc,task::JoinSet};
use tokio_tungstenite::{connect_async_with_config,tungstenite::{Message,protocol::WebSocketConfig}};
const MAX_FRAME: usize = 512*1024;
const LIMIT: u64 = 512*1024*1024;
const QUEUE: usize=64;
#[derive(Clone,Copy,Debug)]
struct Source { id:u8, url:&'static str, sub:Option<&'static str> }
const SOURCES:[Source;4]=[
    Source{id:0,url:"wss://public-socket.india.delta.exchange",sub:Some(r#"{"type":"subscribe","payload":{"channels":[{"name":"ob_updates","symbols":["BTCUSD"]},{"name":"trades","symbols":["BTCUSD"]},{"name":"ob_l1","symbols":["BTCUSD","ETHUSD"]},{"name":"ticker","symbols":["BTCUSD"]},{"name":"mark_price","symbols":["MARK:BTCUSD","MARK:ETHUSD"]},{"name":"funding_rate","symbols":["BTCUSD","ETHUSD"]},{"name":"spot_price","symbols":[".DEXBTUSD",".DEUSDTUSD"]}]}}"#)},
    Source{id:1,url:"wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker/btcusdt@depth@100ms/ethusdt@bookTicker",sub:None},
    Source{id:2,url:"wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade/btcusdt@markPrice@1s",sub:None},
    Source{id:3,url:"wss://stream.bybit.com/v5/public/linear",sub:Some(r#"{"op":"subscribe","args":["orderbook.1.BTCUSDT","orderbook.50.BTCUSDT","publicTrade.BTCUSDT","tickers.BTCUSDT"]}"#)},
];
pub(crate) struct Frame { pub source:u8, pub at:u64, pub bytes:Vec<u8> }
pub(crate) fn spawn_sources(start:Arc<Instant>,tx:mpsc::Sender<Frame>)->JoinSet<Result<(),String>>{
    let mut tasks=JoinSet::new();for s in SOURCES{tasks.spawn(source(s,start.clone(),tx.clone()));}tasks
}
pub(crate) fn spawn_live_sources(start:Arc<Instant>,tx:mpsc::Sender<Frame>)->JoinSet<Result<(),String>>{
    const LIVE_SOURCES:[Source;2]=[
        Source{id:0,url:"wss://public-socket.india.delta.exchange",sub:Some(r#"{"type":"subscribe","payload":{"channels":[{"name":"ob_l1","symbols":["BTCUSD"]},{"name":"mark_price","symbols":["MARK:BTCUSD"]},{"name":"funding_rate","symbols":["BTCUSD"]}]}}"#)},
        Source{id:1,url:"wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker",sub:None},
    ];
    let mut tasks=JoinSet::new();for s in LIVE_SOURCES{tasks.spawn(source(s,start.clone(),tx.clone()));}tasks
}
async fn source(s:Source,start:Arc<Instant>,tx:mpsc::Sender<Frame>)->Result<(),String> {
    let mut delay=1;
    loop {
        let cfg=WebSocketConfig::default().max_message_size(Some(MAX_FRAME)).max_frame_size(Some(MAX_FRAME));
        let connected=tokio::time::timeout(Duration::from_secs(10),connect_async_with_config(s.url,Some(cfg),true)).await;
        match &connected{Ok(Err(e))=>eprintln!("raw source {} connection failed: {e}",s.id),Err(_)=>eprintln!("raw source {} connection timed out",s.id),_=>{}}
        if let Ok(Ok((mut ws,_)))=connected {
            let mut book=Book::default();
            let mut heartbeat=tokio::time::interval(Duration::from_secs(10));
            let mut seen=Instant::now();
            heartbeat.tick().await;
            let ok=match s.sub {
                Some(sub)=>matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Text(sub.into()))).await,Ok(Ok(()))),
                None=>true,
            };
            if ok {
                loop {
                    // Reserve before reading; timestamp and enqueue synchronously on the one runtime thread.
                    let permit=match tokio::time::timeout(Duration::from_secs(2),tx.reserve()).await{
                        Ok(Ok(permit))=>permit,
                        Ok(Err(e))=>return Err(format!("raw queue closed: {e}")),
                        Err(_)=>{eprintln!("raw source {} ingress backpressure; reconnecting without terminating collector",s.id);break;}
                    };
                    tokio::select! {
                        m=ws.next()=>{
                            let at=feed::ns(&start);
                            match m {
                                Some(Ok(Message::Text(raw)))=>{
                                    seen=Instant::now(); delay=1;
                                    // Verify Delta depth before trusting subsequent updates.
                                    // Save every delivered text frame, including a corrupt frame for audit.
                                    let depth_error = if s.id==0 && raw.contains("\"ob_updates\"") && raw.contains("\"action\""){book.apply(raw.as_ref()).err()}else{None};
                                    permit.send(Frame{source:s.id,at,bytes:raw.as_bytes().to_vec()});
                                    if let Some(reason)=depth_error { eprintln!("Delta depth integrity failure: {reason}; reconnecting for snapshot"); break; }
                                }
                                Some(Ok(Message::Ping(p)))=>{
                                    if !matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(Message::Pong(p))).await,Ok(Ok(()))) {break;}
                                }
                                Some(Ok(Message::Close(_)))|Some(Err(_))|None=>break,
                                _=>{}
                            }
                        }
                        _=heartbeat.tick()=>{
                            if seen.elapsed()>Duration::from_secs(30){break;}
                            let msg=if s.id==3{Message::Text(r#"{"op":"ping"}"#.into())}else{Message::Ping(Vec::new().into())};
                            if !matches!(tokio::time::timeout(Duration::from_secs(5),ws.send(msg)).await,Ok(Ok(()))){break;}
                        }
                    }
                }
            }
        }
        // Zero-length frame is an explicit connection boundary; never bridge depth gaps.
        match tokio::time::timeout(Duration::from_secs(2),tx.reserve()).await{
            Ok(Ok(permit))=>permit.send(Frame{source:s.id,at:feed::ns(&start),bytes:Vec::new()}),
            Ok(Err(e))=>return Err(format!("raw gap queue closed: {e}")),
            Err(_)=>eprintln!("raw source {} gap marker deferred after backpressure",s.id),
        }
        tokio::time::sleep(Duration::from_secs(delay)).await;
        delay=(delay*2).min(30);
    }
}
pub async fn capture(path:&str,seconds:u64)->Result<(),Box<dyn std::error::Error>> {
    capture_with_paper(path,seconds,None).await
}
pub type PaperOptions=(crate::Config,crate::paper::PaperConfig,crate::strategy::Strategy,bool);
pub async fn capture_with_paper(path:&str,seconds:u64,options:Option<PaperOptions>)->Result<(),Box<dyn std::error::Error>> {
    if seconds==0 || seconds>86_400 {return Err("duration must be 1..86400 seconds".into());}
    let mut w=BufWriter::with_capacity(256*1024,OpenOptions::new().write(true).create_new(true).open(path)?);
    let start=Arc::new(Instant::now());
    let utc=SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos().try_into().map_err(|_|"UTC overflow")?;
    w.write_all(b"HFTRAW01")?; w.write_all(&u64::to_le_bytes(utc))?;
    let mut paper=match options{Some((c,p,s,fx))=>Some(crate::rawpaper::Session::new(utc,c,p,s,fx)?),None=>None};
    let (disk_tx,mut disk_rx)=mpsc::channel::<Frame>(QUEUE);
    let disk=std::thread::spawn(move||->io::Result<u64>{
        let mut total=16;
        let mut last=0;
        while let Some(f)=disk_rx.blocking_recv(){
            if f.at<last{return Err(io::Error::new(io::ErrorKind::InvalidData,"raw timestamp regression"));}last=f.at;
            let len=f.bytes.len() as u32;
            let next=total+13+len as u64;
            if next>LIMIT {return Err(io::Error::other("raw capture reached 512 MiB limit"));}
            w.write_all(&[f.source])?;w.write_all(&f.at.to_le_bytes())?;w.write_all(&len.to_le_bytes())?;w.write_all(&f.bytes)?;
            total=next;
        }
        w.flush()?;w.get_ref().sync_all()?;Ok(total)
    });
    let (tx,mut rx)=mpsc::channel(QUEUE);
    let mut tasks=JoinSet::new();
    for s in SOURCES {tasks.spawn(source(s,start.clone(),tx.clone()));}
    drop(tx);
    let deadline=tokio::time::sleep(Duration::from_secs(seconds));
    tokio::pin!(deadline);
    let mut count=[0u64;4];
    let mut gaps=[0u64;4];
    let outcome:Result<(),Box<dyn std::error::Error>>=loop{
        tokio::select!{
            _=&mut deadline=>break Ok(()),
            _=tokio::signal::ctrl_c()=>break Ok(()),
            task=tasks.join_next()=>break Err(format!("raw source terminated: {task:?}").into()),
            f=rx.recv()=>{
                let Some(f)=f else{break Err("raw sources closed".into());};
                if f.bytes.is_empty(){gaps[f.source as usize]+=1;}else{count[f.source as usize]+=1;}
                if let Some(p)=&mut paper{if let Err(e)=p.apply(f.source,f.at,&f.bytes){break Err(e);}}
                match tokio::time::timeout(Duration::from_secs(2),disk_tx.send(f)).await{Ok(Ok(()))=>{},Ok(Err(e))=>break Err(format!("raw disk queue: {e}").into()),Err(_)=>break Err("raw disk backpressure exceeded 2s".into())}
            }
        }
    };
    tasks.abort_all();while tasks.join_next().await.is_some(){}
    // On a normal timed stop, flush frames already accepted by the ingress queue.
    if outcome.is_ok(){while let Ok(f)=rx.try_recv(){if f.bytes.is_empty(){gaps[f.source as usize]+=1;}else{count[f.source as usize]+=1;}if let Some(p)=&mut paper{p.apply(f.source,f.at,&f.bytes)?;}disk_tx.send(f).await.map_err(|e|format!("raw drain: {e}"))?;}}
    drop(disk_tx);
    let bytes=disk.join().map_err(|_|"raw writer panicked")??;
    println!("raw frames={count:?} disconnects={gaps:?} bytes={bytes}");
    if let Some(p)=paper{p.print(false);}
    outcome
}

pub fn convert(input:&str,output:&str)->Result<(),Box<dyn std::error::Error>>{
    use std::io::{BufReader,Read};
    use crate::{Event,Venue,journal};
    let mut r=BufReader::with_capacity(256*1024,std::fs::File::open(input)?);
    let mut header=[0u8;16];r.read_exact(&mut header)?;
    if &header[..8]!=b"HFTRAW01"{return Err("invalid raw header".into());}
    let mut w=BufWriter::with_capacity(256*1024,OpenOptions::new().write(true).create_new(true).open(output)?);
    journal::write_header(&mut w,u64::from_le_bytes(header[8..16].try_into()?))?;
    let mut last=0;
    let mut count=0;
    loop{
        let mut h=[0u8;13];if r.read(&mut h[..1])?==0{break;}r.read_exact(&mut h[1..])?;
        let source=h[0];if source>3{return Err("invalid source".into());}
        let at=u64::from_le_bytes(h[1..9].try_into()?);
        if at<last{return Err("regressing timestamp".into());}last=at;
        let len=u32::from_le_bytes(h[9..13].try_into()?)as usize;
        if len>MAX_FRAME{return Err("raw frame too large".into());}
        let mut data=vec![0u8;len];r.read_exact(&mut data)?;
        let venue=match source{0=>Venue::Delta,1=>Venue::Binance,3=>Venue::Bybit,_=>continue};
        if len==0{journal::write_event(&mut w,Event{venue,at_ns:at,quote:None})?;continue;}
        let s=std::str::from_utf8(&data)?;
        let q=if source==1{
            let v:serde_json::Value=serde_json::from_str(s)?;
            v.get("data").and_then(|d|feed::parse(venue,&d.to_string(),at))
        }else{feed::parse(venue,s,at)};
        if let Some(q)=q{journal::write_event(&mut w,Event{venue,at_ns:at,quote:Some(q)})?;count+=1;}
    }
    w.flush()?;w.get_ref().sync_all()?;println!("converted quotes={count}");
    Ok(())
}

#[cfg(test)]
mod queue_tests{
    use super::*;
    #[tokio::test(flavor="current_thread")]
    async fn reservation_precedes_timestamp_even_under_backpressure(){
        let (tx,mut rx)=mpsc::channel(1);
        let start=Arc::new(Instant::now());
        let mut tasks=JoinSet::new();
        for id in 0..4{let tx=tx.clone();let start=start.clone();tasks.spawn(async move{
            for _ in 0..100{
                let permit=tx.reserve().await.unwrap();
                permit.send(Frame{source:id,at:feed::ns(&start),bytes:vec![1]});
            }
        });}
        drop(tx);let mut last=0;let mut count=0;
        while let Some(f)=rx.recv().await{assert!(f.at>=last);last=f.at;count+=1;tokio::task::yield_now().await;}
        assert_eq!(count,400);
        while let Some(t)=tasks.join_next().await{t.unwrap();}
    }
}
