//! Continuous live paper portfolio with asynchronous rotating journal.
use crate::{Config,paper::PaperConfig,portfolio::Portfolio,raw::{Frame,spawn_sources},status,feed,journal};
use std::{fs::{self,File,OpenOptions},io::{self,BufWriter,Write},path::{Path,PathBuf},process::Command,sync::{Arc,atomic::{AtomicBool,Ordering}},time::{Duration,Instant}};
use tokio::sync::mpsc;
type R<T>=Result<T,Box<dyn std::error::Error>>;
const SEGMENT_MAX:u64=128*1024*1024;
const QUEUE:usize=128;
enum Item{Frame(Frame),Status(String),Finish}
struct Segment{dir:PathBuf,writer:BufWriter<File>,bytes:u64,last:u64,first:Option<u64>}
impl Segment{
    fn new(root:&Path,index:u64,anchor:u64)->io::Result<Self>{
        let dir=root.join(format!("{index:08}.partial"));
        fs::create_dir(&dir)?;
        let mut writer=BufWriter::with_capacity(256*1024,OpenOptions::new().create_new(true).write(true).open(dir.join("raw.ticks"))?);
        writer.write_all(b"HFTRAW01")?;writer.write_all(&anchor.to_le_bytes())?;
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
        let target=self.dir.with_extension("ready");fs::rename(self.dir,target)?;Ok(())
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
            Item::Status(body)=>{
                if let Some(s)=&mut segment{s.writer.flush()?;}
                status::atomic_write(&status_path,&body)?;
                if stopped{stop.store(true,Ordering::Release);}
            }
            Item::Finish=>break
        }
    }
    if let Some(s)=segment{s.finish()?;}
    Ok(index+1)
}
async fn send(tx:&mpsc::Sender<Item>,item:Item)->R<()>{
    tokio::time::timeout(Duration::from_secs(2),tx.send(item)).await.map_err(|_|"journal writer backpressure exceeded 2s")?.map_err(|_|"journal writer stopped")?;
    Ok(())
}
pub async fn run(data:&Path,status_path:&Path,rotate_secs:u64,duration:Option<u64>,cfg:Config,p:PaperConfig,budget:u64)->R<()>{
    if !(1..=3600).contains(&rotate_secs)||duration.is_some_and(|v|v==0||v>86400){return Err("invalid continuous run duration/rotation".into());}
    fs::create_dir_all(data)?;
    if !capacity(data,budget)?{return Err("storage capacity guard: cannot start".into());}
    let start=Arc::new(Instant::now());let anchor=journal::utc_ns()?;
    let run=format!("live-{anchor}");
    let root=data.join("live").join(&run);fs::create_dir_all(&root)?;
    let mut portfolio=Portfolio::new(anchor,cfg,p)?;
    let (disk_tx,disk_rx)=mpsc::channel(QUEUE);
    let stop_flag=Arc::new(AtomicBool::new(false));
    let disk={let data=data.to_path_buf();let root=root.clone();let path=status_path.to_path_buf();let stop=stop_flag.clone();
        std::thread::spawn(move||writer(disk_rx,data,root,path,anchor,rotate_secs*1_000_000_000,budget,stop))};
    let (tx,mut rx)=mpsc::channel(QUEUE);let mut tasks=spawn_sources(start.clone(),tx);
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
                let snapshot=portfolio.snapshot(&run,"running",feed::ns(&start));
                if let Err(e)=send(&disk_tx,Item::Status(snapshot.to_string())).await{break Err(e);}
            }
            f=rx.recv()=>{
                let Some(f)=f else{break Err("raw source queue closed".into());};
                if let Err(e)=portfolio.apply(f.source,f.at,&f.bytes,feed::ns(&start)){break Err(e);}
                if let Err(e)=send(&disk_tx,Item::Frame(f)).await{break Err(e);}
            }
        }
    };
    tasks.abort_all();while tasks.join_next().await.is_some(){}
    let mut outcome=result;
    if outcome.is_ok(){
        while let Ok(f)=rx.try_recv(){
            if let Err(e)=portfolio.apply(f.source,f.at,&f.bytes,feed::ns(&start)){outcome=Err(e);break;}
            if let Err(e)=send(&disk_tx,Item::Frame(f)).await{outcome=Err(e);break;}
        }
    }
    // Final state is written after all recorded events and never claims unresolved orders were closed.
    let state=if outcome.is_err(){"error"}else if stop_flag.load(Ordering::Acquire){"storage-limit"}else{"stopped"};
    let final_status=portfolio.snapshot(&run,state,feed::ns(&start));
    let _=send(&disk_tx,Item::Status(final_status.to_string())).await;
    let _=send(&disk_tx,Item::Finish).await;drop(disk_tx);
    let segments=disk.join().map_err(|_|"journal writer panic")??;
    status::atomic_write(&root.join("final-status.json"),&final_status.to_string())?;
    println!("continuous live paper stopped: run={run} segments={segments} state={state}");
    outcome
}
#[cfg(test)]mod tests{
    use super::*;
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
