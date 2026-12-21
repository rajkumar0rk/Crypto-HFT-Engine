//! Continuous live paper portfolio with asynchronous rotating journal.
use crate::{Config,paper::PaperConfig,portfolio::Portfolio,raw::{Frame,spawn_live_sources},status,feed,journal};
use std::{fs::{self,File,OpenOptions},io::{self,BufWriter,Write},path::{Path,PathBuf},process::Command,sync::{Arc,atomic::{AtomicBool,Ordering}},time::{Duration,Instant}};
use tokio::sync::mpsc;
type R<T>=Result<T,Box<dyn std::error::Error>>;
const SEGMENT_MAX:u64=128*1024*1024;
const QUEUE:usize=4096;
enum Item{Frame(Frame),Status(String,String),DurableResearch(String,tokio::sync::oneshot::Sender<()>),Finish}
const CHECKPOINT_VERSION:u32=1;
const CHECKPOINT_ONLY_VERSION:u32=2;
#[derive(serde::Serialize,serde::Deserialize)]
struct Checkpoint{version:u32,run:String,index:u64,offset:u64,portfolio:Portfolio}

struct Segment{dir:PathBuf,writer:BufWriter<File>,bytes:u64,last:u64,first:Option<u64>}
impl Segment{
    fn new(root:&Path,index:u64,anchor:u64)->io::Result<Self>{
        let dir=root.join(format!("{index:08}.partial"));
        fs::create_dir(&dir)?;
        let mut writer=BufWriter::with_capacity(256*1024,OpenOptions::new().create_new(true).write(true).open(dir.join("raw.ticks"))?);
        writer.write_all(b"HFTRAW01")?;writer.write_all(&anchor.to_le_bytes())?;writer.flush()?;writer.get_ref().sync_all()?;File::open(&dir)?.sync_all()?;File::open(root)?.sync_all()?;
        Ok(Self{dir,writer,bytes:16,last:0,first:None})
    }
    fn push(&mut self,f:&Frame)->io::Result<()>{
        if f.at<self.last{return Err(io::Error::other("journal timestamp regression"));}
        self.last=f.at;self.first.get_or_insert(f.at);
        self.writer.write_all(&[f.source])?;self.writer.write_all(&f.at.to_le_bytes())?;self.writer.write_all(&(f.bytes.len()as u32).to_le_bytes())?;self.writer.write_all(&f.bytes)?;
        self.bytes+=13+f.bytes.len()as u64;Ok(())
    }
    fn finish(mut self)->io::Result<()>{
        self.writer.flush()?;self.writer.get_ref().sync_all()?;drop(self.writer);
        let target=self.dir.with_extension("ready");fs::rename(self.dir,&target)?;File::open(target.parent().unwrap())?.sync_all()?;Ok(())
    }
}
fn number(command:&str,args:&[&str],last:bool)->io::Result<u64>{
    let out=Command::new(command).args(args).output()?;
    if !out.status.success(){return Err(io::Error::other("disk capacity probe failed"));}
    let s=String::from_utf8_lossy(&out.stdout);
    let n=if last{s.lines().last().and_then(|l|l.split_whitespace().nth(3))}else{s.split_whitespace().next()};
    n.and_then(|n|n.parse().ok()).ok_or_else(||io::Error::other("invalid disk capacity result"))
}
fn capacity(data:&Path,budget:u64)->io::Result<bool>{
    let s=data.to_str().ok_or_else(||io::Error::other("invalid data path"))?;
    let used=number("du",&["-sk",s],false)?;
    let free=number("df",&["-Pk",s],true)?;
    // Reserve two max-size segments and compression workspace before creating another file.
    Ok(used.saturating_add(512*1024)<budget&&free>4*1024*1024+512*1024)
}
fn read_segment(path:&Path,offset:u64,portfolio:&mut Portfolio,allow_partial:bool)->R<u64>{
    use std::io::{BufReader,Read};
    let mut child=None;
    // Open the file descriptor before the archive worker can rename the segment.
    let mut opened=None;
    for _ in 0..5{
        for candidate in [path.to_path_buf(),path.with_extension("done"),path.with_extension("ready")]{
            if let Ok(f)=File::open(candidate.join("raw.ticks")){opened=Some((f,false));break;}
            if let Ok(f)=File::open(candidate.join("raw.ticks.gz")){opened=Some((f,true));break;}
        }
        if opened.is_some(){break;}
        std::thread::sleep(Duration::from_millis(100));
    }
    let (f,compressed)=opened.ok_or("recovery archive missing")?;
    let input:Box<dyn Read>=if !compressed{Box::new(f)}else{
        let mut p=Command::new("gzip").arg("-dc").stdin(std::process::Stdio::from(f)).stdout(std::process::Stdio::piped()).spawn()?;
        let out=p.stdout.take().ok_or("gzip stdout missing")?;child=Some(p);Box::new(out)
    };
    let mut r=BufReader::with_capacity(256*1024,input);
    let mut head=[0u8;16];r.read_exact(&mut head)?;
    if &head[..8]!=b"HFTRAW01"||u64::from_le_bytes(head[8..].try_into()?)!=portfolio.anchor(){return Err("recovery journal anchor mismatch".into());}
    if offset<16{return Err("invalid checkpoint offset".into());}
    let skipped=io::copy(&mut r.by_ref().take(offset-16),&mut io::sink())?;
    if skipped!=offset-16{return Err("journal shorter than checkpoint".into());}
    let mut n=0;let mut bytes=Vec::new();
    loop{
        let mut h=[0u8;13];if r.read(&mut h[..1])?==0{break;}
        if let Err(e)=r.read_exact(&mut h[1..]){
            if allow_partial&&e.kind()==io::ErrorKind::UnexpectedEof{eprintln!("Recovery: incomplete final header discarded; source retained");break;}return Err(e.into());
        }
        let source=h[0];let at=u64::from_le_bytes(h[1..9].try_into()?);let len=u32::from_le_bytes(h[9..].try_into()?) as usize;
        if source>3||len>512*1024{return Err("invalid recovery frame".into());}
        bytes.resize(len,0);
        if let Err(e)=r.read_exact(&mut bytes){
            if allow_partial&&e.kind()==io::ErrorKind::UnexpectedEof{eprintln!("Recovery: incomplete final payload discarded; source retained");break;}return Err(e.into());
        }
        portfolio.apply(source,at,&bytes,at)?;n+=1;
    }
    drop(r);
    if let Some(mut p)=child{if !p.wait()?.success(){return Err("gzip recovery failed".into());}}
    Ok(n)
}
fn recover_run(root:&Path,first:u64,offset:u64,portfolio:&mut Portfolio)->R<u64>{
    let mut segments=std::collections::BTreeMap::new();
    for e in fs::read_dir(root)?{
        let p=e?.path();if !p.is_dir(){continue;}
        let Some(stem)=p.file_stem().and_then(|s|s.to_str())else{continue;};
        let Ok(index)=stem.parse::<u64>()else{continue;};
        if !matches!(p.extension().and_then(|s|s.to_str()),Some("done"|"ready"|"partial")){continue;}
        if index>=first&&segments.insert(index,p).is_some(){return Err("duplicate recovery segment".into());}
    }
    if segments.is_empty(){return Err("missing checkpoint journal segments".into());}
    let mut expected=first;let mut count=0;let total=segments.len();
    for (i,(index,p)) in segments.into_iter().enumerate(){
        if index!=expected{return Err("missing journal segment during recovery".into());}
        let partial=p.extension().and_then(|s|s.to_str())==Some("partial");
        if partial&&i+1!=total{return Err("nonterminal partial journal".into());}
        count+=read_segment(&p,if index==first{offset}else{16},portfolio,partial)?;
        expected+=1;
    }
    Ok(count)
}
fn restore(data:&Path,cfg:Config,p:PaperConfig,utc:u64)->R<(Portfolio,u64,u64)>{
    let cp=data.join("portfolio-checkpoint.json");
    if cp.exists(){
        let mut cp:Checkpoint=serde_json::from_reader(File::open(cp)?)?;
        if !matches!(cp.version,CHECKPOINT_VERSION|CHECKPOINT_ONLY_VERSION)||!cp.run.starts_with("live-")||!cp.run.bytes().all(|x|x.is_ascii_digit()||x==b'-'||b"live".contains(&x)){return Err("invalid checkpoint identity".into());}
        cp.portfolio.validate_checkpoint()?;
        let n=if cp.version==CHECKPOINT_ONLY_VERSION{
            if cp.index!=0||cp.offset!=0{return Err("invalid checkpoint-only cursor".into())}
            0
        }else{recover_run(&data.join("live").join(&cp.run),cp.index,cp.offset,&mut cp.portfolio)?};
        eprintln!("Recovered durable checkpoint plus {n} journal tail events");
        let offset=utc.checked_sub(cp.portfolio.anchor()).ok_or("wall clock before anchor")?;
        if offset<=cp.portfolio.last_event(){return Err("clock regressed across restart".into());}
        return Ok((cp.portfolio,offset,n));
    }
    // Migrate legacy continuous run by replaying its entire original journal, not resetting balances.
    let live=data.join("live");
    if live.exists(){
        let mut runs=fs::read_dir(&live)?.filter_map(Result::ok).map(|e|e.path()).filter(|p|p.is_dir()&&p.file_name().and_then(|s|s.to_str()).is_some_and(|s|s.starts_with("live-"))).collect::<Vec<_>>();
        runs.sort();
        if let Some(root)=runs.last(){
            let name=root.file_name().unwrap().to_str().unwrap();
            let anchor=name.strip_prefix("live-").ok_or("legacy run name")?.parse::<u64>()?;
            let mut portfolio=Portfolio::new(anchor,cfg,p)?;
            let n=recover_run(root,0,16,&mut portfolio)?;
            let final_path=root.join("final-status.json");
            if final_path.exists(){
                let old:serde_json::Value=serde_json::from_reader(File::open(final_path)?)?;
                let current=portfolio.snapshot(name,"recovered",portfolio.last_event());
                if old["events"]!=current["events"]||old["quotes"]!=current["quotes"]||old["strategies"]!=current["strategies"]{return Err("legacy replay differs from final portfolio; refusing reset".into());}
            }
            let offset=utc.checked_sub(anchor).ok_or("clock before legacy anchor")?;
            if offset<=portfolio.last_event(){return Err("clock regressed across legacy recovery".into());}
            eprintln!("Recovered legacy live portfolio from {n} events");
            return Ok((portfolio,offset,n));
        }
    }
    Ok((Portfolio::new(utc,cfg,p)?,0,0))
}
fn writer(mut rx:mpsc::Receiver<Item>,data:PathBuf,root:PathBuf,status_path:PathBuf,anchor:u64,rotate_ns:u64,budget:u64,stop:Arc<AtomicBool>)->io::Result<u64>{
    let mut index=0;let mut segment=Some(Segment::new(&root,index,anchor)?);
    let mut last=0;let mut stopped=false;
    while let Some(item)=rx.blocking_recv(){
        match item{
            Item::Frame(f)=>{
                if f.at<last{return Err(io::Error::other("global journal timestamp regression"));}last=f.at;
                let rotate=segment.as_ref().is_some_and(|s|s.first.is_some_and(|t|f.at-t>=rotate_ns)||s.bytes+13+f.bytes.len()as u64>SEGMENT_MAX);
                if rotate{
                    segment.take().unwrap().finish()?;index+=1;
                    // Request a clean stop but finish recording the bounded already accepted tail.
                    if !capacity(&data,budget)?{stop.store(true,Ordering::Release);stopped=true;}
                    segment=Some(Segment::new(&root,index,anchor)?);
                }
                segment.as_mut().unwrap().push(&f)?;
            }
            Item::Status(body,serialized)=>{
                let s=segment.as_mut().ok_or_else(||io::Error::other("missing journal segment"))?;
                s.writer.flush()?;s.writer.get_ref().sync_data()?;
                // Portfolio serialization is from exactly the preceding queued frames.
                let checkpoint=format!("{{\"version\":{},\"run\":{},\"index\":{},\"offset\":{},\"portfolio\":{}}}",CHECKPOINT_VERSION,
                    serde_json::to_string(root.file_name().unwrap().to_str().unwrap()).map_err(io::Error::other)?,index,s.bytes,serialized);
                status::durable_write(&data.join("portfolio-checkpoint.json"),checkpoint.as_bytes())?;
                status::atomic_write(&status_path,&body)?;
                if stopped{stop.store(true,Ordering::Release);}
            }
            Item::DurableResearch(_,_)=>return Err(io::Error::other("unexpected research checkpoint in raw writer")),
            Item::Finish=>break
        }
    }
    if let Some(s)=segment{s.finish()?;}
    Ok(index+1)
}
// No raw frames are sent to this writer. Native Lead-Lag paper state and
// Demo order state have independent durable event journals; research portfolio
// counters and indicators recover from the last checkpoint plus an explicit gap.
fn persist_forward_receipts(data:&Path,serialized:&str,audit_highwater:&mut std::collections::BTreeMap<String,u64>)->io::Result<()>{
    let v:serde_json::Value=serde_json::from_str(serialized).map_err(io::Error::other)?;
    let Some(families)=v["forward"].as_array()else{return Ok(())};
    if families.is_empty(){return Ok(())}
    let dir=data.join("forward-trades");fs::create_dir_all(&dir)?;
    let audit_dir=data.join("forward-audit");fs::create_dir_all(&audit_dir)?;
    let persist=|path:&Path,body:&serde_json::Value|->io::Result<()>{
        if path.exists(){let old:serde_json::Value=serde_json::from_reader(File::open(path)?).map_err(io::Error::other)?;if old!=*body{return Err(io::Error::other("forward receipt collision"));}}
        else{status::durable_write(path,body.to_string().as_bytes())?;}
        Ok(())
    };
    for f in families{
        let kind=f["kind"].as_str().filter(|x|x.bytes().all(|b|b.is_ascii_alphabetic())).ok_or_else(||io::Error::other("invalid forward family"))?;
        let mut accounts=vec![];
        for a in f["accounts"].as_array().ok_or_else(||io::Error::other("missing forward accounts"))?{
            let mode=a["mode"].as_str().filter(|x|matches!(*x,"Taker"|"MakerEntry")).ok_or_else(||io::Error::other("invalid forward mode"))?;
            accounts.push((mode,a));
        }
        if let Some(vs)=f["variants"].as_array(){for variant in vs{
            let style=variant["style"].as_str().filter(|x|!x.is_empty()&&x.bytes().all(|b|b.is_ascii_alphanumeric())).ok_or_else(||io::Error::other("invalid S9 variant identity"))?;
            accounts.push((style,&variant["account"]));
        }}
        for (mode,a) in accounts{
            let r=&a["last_receipt"];
            if !r.is_null(){
                let seq=r["seq"].as_u64().filter(|n|*n>0).ok_or_else(||io::Error::other("invalid forward receipt sequence"))?;
                let path=dir.join(format!("{kind}-{mode}-{seq:012}.json"));
                let body=serde_json::json!({"strategy":kind,"mode":mode,"trade":r});
                persist(&path,&body)?;
            }
            let key=format!("{kind}-{mode}");
            if let Some(events)=a["evidence"]["events"].as_array(){
                let high=audit_highwater.entry(key.clone()).or_default();
                for event in events{
                    let seq=event["seq"].as_u64().filter(|n|*n>0).ok_or_else(||io::Error::other("invalid forward audit sequence"))?;
                    if seq<=*high{continue}
                    // The synchronous research-transition checkpoint means an
                    // event cannot be overwritten in the bounded ring before
                    // its writer acknowledgement.
                    if *high!=0&&seq!=*high+1{return Err(io::Error::other("forward audit sequence gap"));}
                    let path=audit_dir.join(format!("{key}-{seq:012}.json"));
                    persist(&path,&serde_json::json!({"strategy":kind,"mode":mode,"audit":event}))?;
                    *high=seq;
                }
            }
        }
    }
    Ok(())
}
fn checkpoint_only_writer(mut rx:mpsc::Receiver<Item>,data:PathBuf,run:String,status_path:PathBuf,budget:u64,stop:Arc<AtomicBool>)->io::Result<u64>{
    let mut last_capacity=Instant::now();
    let mut audit_highwater=std::collections::BTreeMap::new();
    while let Some(item)=rx.blocking_recv(){
        match item{
            Item::Status(body,serialized)=>{
                if !serialized.is_empty(){
                    let checkpoint=format!("{{\"version\":{},\"run\":{},\"index\":0,\"offset\":0,\"portfolio\":{}}}",CHECKPOINT_ONLY_VERSION,
                        serde_json::to_string(&run).map_err(io::Error::other)?,serialized);
                    status::durable_write(&data.join("portfolio-checkpoint.json"),checkpoint.as_bytes())?;
                    persist_forward_receipts(&data,&serialized,&mut audit_highwater)?;
                }
                status::atomic_write(&status_path,&body)?;
                if budget>0&&last_capacity.elapsed()>=Duration::from_secs(60){
                    if !capacity(&data,budget)?{stop.store(true,Ordering::Release);}
                    last_capacity=Instant::now();
                }
            }
            Item::DurableResearch(serialized,ack)=>{
                let checkpoint=format!("{{\"version\":{},\"run\":{},\"index\":0,\"offset\":0,\"portfolio\":{}}}",CHECKPOINT_ONLY_VERSION,serde_json::to_string(&run).map_err(io::Error::other)?,serialized);
                status::durable_write(&data.join("portfolio-checkpoint.json"),checkpoint.as_bytes())?;
                persist_forward_receipts(&data,&serialized,&mut audit_highwater)?;
                let _=ack.send(());
            }
            Item::Frame(_)=>return Err(io::Error::other("raw frame sent to checkpoint-only writer")),
            Item::Finish=>break,
        }
    }
    Ok(0)
}
// Retain sampled decision labels, not raw quotes or order-book data.
// Hourly files older than the 24-hour boundary are removed as a whole;
// the earliest retained sample can be up to one hour newer than the cutoff.
fn record_signal_sample(data:&Path,snapshot:&serde_json::Value,now_ms:u64)->io::Result<()>{
    let dir=data.join("signal-samples");fs::create_dir_all(&dir)?;
    let hour=now_ms/3_600_000;
    let first_hour=now_ms.saturating_sub(86_400_000).div_ceil(3_600_000);
    for entry in fs::read_dir(&dir)?{
        let p=entry?.path();
        if p.extension().and_then(|s|s.to_str())!=Some("jsonl"){continue}
        let Some(h)=p.file_stem().and_then(|s|s.to_str()).and_then(|s|s.parse::<u64>().ok())else{continue};
        if h<first_hour&&p.is_file(){fs::remove_file(p)?;}
    }
    let assets=snapshot["native_leadlag"]["assets"].as_array().ok_or_else(||io::Error::other("missing signal sample"))?;
    let sample=serde_json::json!({"at_ms":now_ms,"assets":assets.iter().map(|a|serde_json::json!({
        "asset":a["asset"],"fresh":a["fresh"],"flat":a["flat_candidate"],"long":a["long_candidate"],"short":a["short_candidate"]
    })).collect::<Vec<_>>()});
    let mut f=OpenOptions::new().create(true).append(true).open(dir.join(format!("{hour}.jsonl")))?;
    writeln!(f,"{sample}")?;
    Ok(())
}
async fn send(tx:&mpsc::Sender<Item>,item:Item)->R<()>{
    tokio::time::timeout(Duration::from_secs(2),tx.send(item)).await.map_err(|_|"journal writer backpressure exceeded 2s")?.map_err(|_|"journal writer stopped")?;
    Ok(())
}
pub async fn run(data:&Path,status_path:&Path,rotate_secs:u64,duration:Option<u64>,cfg:Config,p:PaperConfig,budget:u64)->R<()>{
    if !(1..=3600).contains(&rotate_secs)||duration.is_some_and(|v|v==0||v>86400){return Err("invalid continuous run duration/rotation".into());}
    fs::create_dir_all(data)?;
    let record_raw=std::env::var("HFT_RECORD_RAW_TICKS").as_deref()!=Ok("0");
    let native_only=std::env::var("HFT_NATIVE_ONLY").as_deref()==Ok("1");
    if native_only&&record_raw{return Err("native-only mode cannot enable raw recording".into());}
    if native_only{
        let free=fs2::available_space(data)?;
        if free<512*1024{return Err("native-only storage guard: less than 512 KiB free".into());}
    }else if !capacity(data,budget)?{
        return Err("storage capacity guard: cannot start".into());
    }
    let utc=journal::utc_ns()?;
    let (mut portfolio,_,recovered)=if native_only{
        (Portfolio::new(utc,cfg,p)?,0,0)
    }else{restore(data,cfg,p,utc)?};
    let start=Arc::new(Instant::now());let boot=journal::utc_ns()?;let anchor=portfolio.anchor();
    let offset=boot.checked_sub(anchor).ok_or("clock before portfolio anchor")?;
    if !native_only{
        if offset<portfolio.last_event(){return Err("clock regressed while recovering".into());}
        if portfolio.event_count()>0{portfolio.recover_gap(offset)?;}
        portfolio.enable_funding(offset);
        if std::env::var("HFT_RETIRE_EXPERIMENTS").as_deref()==Ok("1"){portfolio.retire_experiments(offset);}
        portfolio.load_candidate(data)?;
        if !record_raw&&std::env::var("HFT_FORWARD_PAPER").as_deref()==Ok("1"){portfolio.enable_forward();}
    }
    let run=format!("live-{boot}");
    let root=data.join("live").join(&run);
    if record_raw{fs::create_dir_all(&root)?;File::open(root.parent().unwrap())?.sync_all()?;File::open(data)?.sync_all()?;}
    eprintln!("Portfolio startup: recovered_events={recovered} cumulative_events={} anchor={anchor}",portfolio.event_count());
    let (disk_tx,disk_rx)=mpsc::channel(QUEUE);
    let stop_flag=Arc::new(AtomicBool::new(false));
    let disk={let data=data.to_path_buf();let root=root.clone();let path=status_path.to_path_buf();let stop=stop_flag.clone();
        let run=run.clone();
        std::thread::spawn(move||if record_raw{writer(disk_rx,data,root,path,anchor,rotate_secs*1_000_000_000,budget,stop)}else{checkpoint_only_writer(disk_rx,data,run,path,if native_only{0}else{budget},stop)})};
    let mut initial=portfolio.snapshot(&run,"recovering",offset);
    initial["raw_tick_recording"]=record_raw.into();
    initial["legacy_research_paused"]=native_only.into();
    let initial_checkpoint=if native_only{String::new()}else{portfolio.checkpoint_json(record_raw)?};
    send(&disk_tx,Item::Status(initial.to_string(),initial_checkpoint)).await?;
    let (tx,mut rx)=mpsc::channel(QUEUE);let mut tasks=spawn_live_sources(start.clone(),tx);
    let paper_dir=data.join("native-paper");
    let mut leadlag=crate::leadlag::Observer::open_paper(&paper_dir)?;
    let mut ipc=crate::signal_ipc::Publisher::new(data)?;
    let mut terms_refresh=0u64;
    let mut last_sample=0u64;
    let mut tick=tokio::time::interval(Duration::from_secs(2));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let signal=tokio::signal::ctrl_c();tokio::pin!(signal);
    #[cfg(unix)]let mut term=tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let deadline=async{match duration{Some(s)=>tokio::time::sleep(Duration::from_secs(s)).await,None=>std::future::pending::<()>().await}};tokio::pin!(deadline);
    let result:R<()>=loop{
        if stop_flag.load(Ordering::Acquire){eprintln!("storage guard requested clean stop");break Ok(());}
        tokio::select!{
            _=&mut signal=>break Ok(()),
            _=term.recv()=>break Ok(()),
            _=&mut deadline=>break Ok(()),
            t=tasks.join_next()=>break Err(format!("raw source stopped: {t:?}").into()),
            _=tick.tick()=>{
                let now=offset.saturating_add(feed::ns(&start));
                let mut snapshot=portfolio.snapshot(&run,"running",now);
                if terms_refresh==0||now.saturating_sub(terms_refresh)>=30_000_000_000{
                    terms_refresh=now;
                    if let Ok(f)=File::open(data.join("leadlag-public-terms.json")){
                        use std::io::Read;
                        let v=serde_json::from_reader(f.take(65536)).unwrap_or(serde_json::Value::Null);
                        leadlag.load_paper_terms(&v,anchor.saturating_add(now));
                    }
                }
                leadlag.refresh_paper_activation();
                let utc=anchor.saturating_add(now);ipc.production(leadlag.live_signals(utc),utc);
                snapshot["native_leadlag"]=leadlag.report(anchor.saturating_add(now));
                snapshot["raw_tick_recording"]=record_raw.into();
                snapshot["legacy_research_paused"]=native_only.into();
                let now_ms=status::unix_ms();
                if !native_only&&std::env::var("HFT_RECORD_SIGNAL_SAMPLES").as_deref()==Ok("1")&&!record_raw&&now_ms.saturating_sub(last_sample)>=2_000{
                    if let Err(e)=record_signal_sample(data,&snapshot,now_ms){eprintln!("signal sample storage unavailable: {}",e.kind());}
                    last_sample=now_ms;
                }
                let checkpoint=if native_only{String::new()}else{portfolio.checkpoint_json(record_raw)?};
                if let Err(e)=send(&disk_tx,Item::Status(snapshot.to_string(),checkpoint)).await{break Err(e);}
            }
            f=rx.recv()=>{
                let Some(mut f)=f else{break Err("raw source queue closed".into());};
                f.at=f.at.saturating_add(offset);
                let utc=anchor.saturating_add(offset.saturating_add(feed::ns(&start)));
                leadlag.observe(f.source,anchor.saturating_add(f.at),&f.bytes,utc);
                if f.source<=1{ipc.production(leadlag.live_signals(utc),utc);}
                if !native_only{
                    let revision=portfolio.research_revision();
                    if let Err(e)=portfolio.apply(f.source,f.at,&f.bytes,offset.saturating_add(feed::ns(&start))){break Err(e);}
                    if !record_raw&&revision!=portfolio.research_revision(){
                        let (ack,done)=tokio::sync::oneshot::channel();
                        if let Err(e)=send(&disk_tx,Item::DurableResearch(portfolio.checkpoint_json(record_raw)?,ack)).await{break Err(e);}
                        if !matches!(tokio::time::timeout(Duration::from_secs(5),done).await,Ok(Ok(()))){break Err("research transition checkpoint failed".into());}
                    }
                }
                if record_raw{if let Err(e)=send(&disk_tx,Item::Frame(f)).await{break Err(e);}}
            }
        }
    };
    ipc.production([None;2],journal::utc_ns()?);
    tasks.abort_all();while tasks.join_next().await.is_some(){}
    let mut outcome=result;
    if outcome.is_ok(){
        while let Ok(mut f)=rx.try_recv(){
            f.at=f.at.saturating_add(offset);
            leadlag.observe(f.source,anchor.saturating_add(f.at),&f.bytes,anchor.saturating_add(offset.saturating_add(feed::ns(&start))));
            if !native_only{if let Err(e)=portfolio.apply(f.source,f.at,&f.bytes,offset.saturating_add(feed::ns(&start))){outcome=Err(e);break;}}
            if record_raw{if let Err(e)=send(&disk_tx,Item::Frame(f)).await{outcome=Err(e);break;}}
        }
    }
    // Final state is written after all recorded events and never claims unresolved orders were closed.
    let state=if outcome.is_err(){"error"}else if stop_flag.load(Ordering::Acquire){"storage-limit"}else{"stopped"};
    let mut final_status=portfolio.snapshot(&run,state,offset.saturating_add(feed::ns(&start)));
    final_status["raw_tick_recording"]=record_raw.into();
    final_status["native_leadlag"]=leadlag.report(anchor.saturating_add(offset.saturating_add(feed::ns(&start))));
    final_status["legacy_research_paused"]=native_only.into();
    let final_checkpoint=if native_only{String::new()}else{portfolio.checkpoint_json(record_raw)?};
    let _=send(&disk_tx,Item::Status(final_status.to_string(),final_checkpoint)).await;
    let _=send(&disk_tx,Item::Finish).await;drop(disk_tx);
    let segments=disk.join().map_err(|_|"journal writer panic")??;
    if record_raw{status::atomic_write(&root.join("final-status.json"),&final_status.to_string())?;}
    println!("continuous live paper stopped: run={run} segments={segments} state={state}");
    outcome
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn checkpoint_only_migrates_and_recovers_without_raw_files(){
        let data=std::env::temp_dir().join(format!("hft-no-raw-{}-{}",std::process::id(),journal::utc_ns().unwrap()));
        fs::create_dir_all(&data).unwrap();
        let mut p=Portfolio::new(123,Config::default(),PaperConfig::default()).unwrap();
        p.apply(0,1,b"{}",1).unwrap();
        let (tx,rx)=mpsc::channel(8);
        tx.try_send(Item::Status("{}".into(),serde_json::to_string(&p).unwrap())).ok().unwrap();
        drop(tx);
        assert_eq!(checkpoint_only_writer(rx,data.clone(),"live-123".into(),data.join("status"),u64::MAX,Arc::new(AtomicBool::new(false))).unwrap(),0);
        assert!(!data.join("live").exists());
        let (recovered,_,tail)=restore(&data,Config::default(),PaperConfig::default(),1000).unwrap();
        assert_eq!(tail,0);assert_eq!(recovered.event_count(),1);
        assert_eq!(recovered.snapshot("x","running",20)["strategies"],p.snapshot("x","running",20)["strategies"]);
        fs::remove_dir_all(data).unwrap();
    }
    #[test]fn signal_samples_expire_without_removing_other_files(){
        let data=std::env::temp_dir().join(format!("hft-samples-{}-{}",std::process::id(),journal::utc_ns().unwrap()));
        fs::create_dir_all(data.join("signal-samples")).unwrap();
        fs::write(data.join("signal-samples/1.jsonl"),"old").unwrap();
        fs::write(data.join("signal-samples/keep.txt"),"keep").unwrap();
        let v=serde_json::json!({"native_leadlag":{"assets":[{"asset":"BTC","fresh":true,"flat_candidate":"Hold"}]}});
        record_signal_sample(&data,&v,26*3_600_000).unwrap();
        assert!(!data.join("signal-samples/1.jsonl").exists());assert!(data.join("signal-samples/keep.txt").exists());
        assert!(data.join("signal-samples/26.jsonl").is_file());fs::remove_dir_all(data).unwrap();
    }
    #[test]fn checkpoint_restores_exact_tail_across_rotation(){
        let root=std::env::temp_dir().join(format!("hft-recover-{}-{}",std::process::id(),journal::utc_ns().unwrap()));
        fs::create_dir_all(root.join("live/live-123")).unwrap();
        let run=root.join("live/live-123");
        let mut p=Portfolio::new(123,Config::default(),PaperConfig::default()).unwrap();
        let raw=br#"{"ap":"68519.0","as":"285","bp":"68518.0","bs":"2452","sy":"BTCUSD","ts":1775037882748105,"type":"ob_l1"}"#.to_vec();
        let (tx,rx)=mpsc::channel(8);
        p.apply(0,1,&raw,1).unwrap();
        tx.try_send(Item::Frame(Frame{source:0,at:1,bytes:raw.clone()})).ok().unwrap();
        tx.try_send(Item::Status("{}".to_owned(),serde_json::to_string(&p).unwrap())).ok().unwrap();
        for at in [2,12]{p.apply(0,at,&raw,at).unwrap();tx.try_send(Item::Frame(Frame{source:0,at,bytes:raw.clone()})).ok().unwrap();}
        drop(tx);
        writer(rx,root.clone(),run,root.join("status"),123,10,u64::MAX,Arc::new(AtomicBool::new(false))).unwrap();
        let (recovered,_,tail)=restore(&root,Config::default(),PaperConfig::default(),1000).unwrap();
        assert_eq!(tail,2);
        assert_eq!(recovered.snapshot("x","running",20)["strategies"],p.snapshot("x","running",20)["strategies"]);
        assert_eq!(recovered.event_count(),3);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]fn rotated_journals_share_anchor_and_monotonic_clock(){
        let root=std::env::temp_dir().join(format!("hft-rotate-{}-{}",std::process::id(),journal::utc_ns().unwrap()));
        fs::create_dir(&root).unwrap();let (tx,rx)=mpsc::channel(8);
        for at in [1,2,12,13]{tx.try_send(Item::Frame(Frame{source:0,at,bytes:b"{}".to_vec()})).unwrap_or_else(|_|panic!("send"));}
        drop(tx);
        assert_eq!(writer(rx,root.clone(),root.clone(),root.join("status"),123,10,u64::MAX,Arc::new(AtomicBool::new(false))).unwrap(),2);
        for i in 0..2{
            let v=fs::read(root.join(format!("{i:08}.ready/raw.ticks"))).unwrap();
            assert_eq!(&v[..8],b"HFTRAW01");assert_eq!(u64::from_le_bytes(v[8..16].try_into().unwrap()),123);
            assert_eq!(u64::from_le_bytes(v[17..25].try_into().unwrap()),if i==0{1}else{12});
        }
        fs::remove_dir_all(root).unwrap();
    }
}
