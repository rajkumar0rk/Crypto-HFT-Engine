//! Step 4: exclusive-owner, append-only durable state for native Lead-Lag.
//! Separate from the existing Python ledgers and collector checkpoints.
//! Recovery never posts orders; pending intents remain pending and all new
//! slow-path admissions require fresh account verification; direct Demo admissions
//! use durable local ownership and a bounded local capital reservation.
use crate::{Venue,Quote,leadlag::{Asset,MAX_AGE_NS},leadlag_runtime::{Runtime,DemoEvidence,PaperEvidence},
    leadlag_execution::{Intent,Lane,Outcome,OrderEvidence,LOTS},leadlag_paper::{Lane as Paper,Trade},
    demo_order::{SharedWallet,Prepared,SHARED_CAPITAL_MICRO}};
use serde::{Serialize,Deserialize};
use serde_json::{Value,json};
use std::{fs::{self,File,OpenOptions},io::{self,Read,Write},path::{Path,PathBuf},collections::HashSet};
#[cfg(unix)]use std::os::unix::fs::{OpenOptionsExt,PermissionsExt};
const MAX_RECORD:u64=1024*1024;
const VERSION:u32=1;
#[cfg(feature="testnet-execution")]
const RAM_SESSION_FENCE:&str="ram-first-session.pending";
#[cfg(feature="testnet-execution")]
#[derive(Serialize,Deserialize)]
pub(crate) struct RamSessionFence{pub version:u32,pub started_ns:u64,pub account:u64,pub products:[u64;2]}
#[cfg(feature="testnet-execution")]
pub(crate) struct RamInspection{pub fence:RamSessionFence,pub intent_ids:HashSet<String>,lock:File}
#[cfg(feature="testnet-execution")]
impl RamInspection{
    // Recovery holds the same exclusive lock through replay and reopening.
    // This does not clear the fence or permit any orders.
    pub(crate) fn replay(self,dir:&Path)->io::Result<DurableRuntime>{
        DurableRuntime::open_locked(dir,self.fence.account,self.fence.products,self.lock,true)
    }
}
#[cfg(feature="testnet-execution")]
pub(crate) fn inspect_ram_fence(dir:&Path)->io::Result<RamInspection>{
    // Inspection is mutually exclusive with every execution owner. Never
    // remove the fence, edit files, or authorize orders from this function.
    #[cfg(unix)]if fs::symlink_metadata(dir)?.permissions().mode()&0o077!=0{return Err(err("state directory must be private"))}
    let lock=OpenOptions::new().read(true).write(true).open(dir.join("owner.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock)?;
    let fence:RamSessionFence=read(&dir.join(RAM_SESSION_FENCE))?;
    let expected=DurableRuntime::existing_identity(dir)?;
    if fence.version!=1||fence.started_ns==0||fence.started_ns>crate::journal::utc_ns()?||(fence.account,fence.products)!=expected{return Err(err("RAM recovery fence identity invalid"))}
    let mut intent_ids=HashSet::new();
    for e in fs::read_dir(dir)?{
        let e=e?;let name=e.file_name().into_string().map_err(|_|err("invalid journal filename"))?;
        if let Some(id)=name.strip_suffix(".intent.json"){
            if !valid_id(id)||!e.file_type()?.is_file(){return Err(err("invalid intent filename"))}
            let intent:Intent=read(&e.path())?;
            if intent.id!=id||!fence.products.contains(&intent.product_id){return Err(err("RAM recovery intent identity invalid"))}
            intent_ids.insert(id.to_owned());
        }
    }
    Ok(RamInspection{fence,intent_ids,lock})
}
fn err(s:&str)->io::Error{io::Error::other(s)}
fn idx(a:Asset)->usize{if a==Asset::Btc{0}else{1}}
fn valid_id(s:&str)->bool{!s.is_empty()&&s.len()<=32&&s.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'||b==b'_')}
#[derive(Clone,Serialize,Deserialize)]
struct State{paper:[Paper;2],demo:[Lane;2],wallet:SharedWallet}
impl State{
    fn capture(r:&Runtime)->Self{Self{paper:r.paper.clone(),demo:r.demo.clone(),wallet:r.wallet.clone()}}
    fn restore(self)->io::Result<Runtime>{
        let mut r=Runtime::new(self.demo[0].product_id,self.demo[1].product_id).ok_or_else(||err("invalid product identity"))?;
        r.paper=self.paper;r.demo=self.demo;r.wallet=self.wallet;Ok(r)
    }
    fn check(&self,products:[u64;2])->io::Result<()>{
        let mut total=0i64;
        for (i,a) in [Asset::Btc,Asset::Eth].into_iter().enumerate(){
            let l=&self.demo[i];let reserve=self.wallet.reserved_for(a);let p=&self.paper[i];
            if l.product_id!=products[i]||l.owned.unsigned_abs()>LOTS as u32||reserve<0||reserve>SHARED_CAPITAL_MICRO||
                (l.owned!=0&&reserve==0)||(l.owned==0&&l.pending.is_none()&&reserve!=0&&!l.halted)||
                p.closed>p.entries||p.wins>p.closed||p.unknown_trades>p.closed||
                p.entries-p.closed!=u64::from(p.position.is_some()){return Err(err("state invariant failed"))}
            if let Some(p)=&p.position{if p.entry<=0||p.margin<=0||p.interval==0||p.due==0{return Err(err("invalid paper position"))}}
            if let Some(x)=&l.pending{
                if !valid_id(&x.id)||x.product_id!=l.product_id||x.before!=l.owned||x.size<=0||x.size>LOTS||reserve==0||
                   (!x.reduce_only&&(x.before!=0||x.size!=LOTS))||
                   (x.reduce_only&&(x.before==0||x.before.unsigned_abs()!=x.size as u32||
                    (x.before>0)!=(x.side==crate::leadlag_execution::Direction::Sell))){return Err(err("pending intent invariant failed"))}
            }
            total=total.checked_add(reserve).ok_or_else(||err("reserve overflow"))?;
        }
        if total>SHARED_CAPITAL_MICRO{return Err(err("shared wallet overreserved"))}
        Ok(())
    }
}
#[derive(Serialize,Deserialize)]
struct Record{version:u32,seq:u64,account:u64,products:[u64;2],state:State,event:Value}
fn read<T:serde::de::DeserializeOwned>(p:&Path)->io::Result<T>{
    let mut b=Vec::new();File::open(p)?.take(MAX_RECORD+1).read_to_end(&mut b)?;
    if b.len() as u64>MAX_RECORD{return Err(err("record size limit"))}
    serde_json::from_slice(&b).map_err(io::Error::other)
}
// Each accepted command is immutable and ordered by the sole coordinator.
#[cfg(feature="testnet-execution")]
enum JournalJob{Write(Record,Option<Intent>),Barrier(std::sync::mpsc::Sender<()>)}
#[cfg(feature="testnet-execution")]
struct JournalWorker{
    tx:Option<std::sync::mpsc::SyncSender<JournalJob>>,
    thread:Option<std::thread::JoinHandle<()>>,
    durable:std::sync::Arc<std::sync::atomic::AtomicU64>,
    failed:std::sync::Arc<std::sync::atomic::AtomicBool>,
}
#[cfg(feature="testnet-execution")]
impl JournalWorker{
    fn start(dir:PathBuf,seq:u64,notify:Option<std::sync::Arc<tokio::sync::Notify>>)->io::Result<Self>{
        use std::sync::{Arc,atomic::{AtomicU64,AtomicBool,Ordering}};
        let (tx,rx)=std::sync::mpsc::sync_channel(128);
        let durable=Arc::new(AtomicU64::new(seq));let failed=Arc::new(AtomicBool::new(false));
        let done=durable.clone();let error=failed.clone();
        let thread=std::thread::Builder::new().name("demo-state-journal".into()).spawn(move||{
            let mut last=seq;
            while let Ok(job)=rx.recv(){
                match job{
                    JournalJob::Write(record,intent)=>{
                        let result=(||{
                            if last.checked_add(1)!=Some(record.seq){return Err(err("journal worker sequence mismatch"))}
                            if let Some(i)=intent{
                                let mut f=OpenOptions::new().write(true).create_new(true).open(dir.join(format!("{}.intent.json",i.id)))?;
                                serde_json::to_writer(&mut f,&i).map_err(io::Error::other)?;f.sync_all()?;
                            }
                            write_record(&dir,&record)?;Ok::<(),io::Error>(())
                        })();
                        if result.is_err(){error.store(true,Ordering::Release);if let Some(n)=&notify{n.notify_one();}break}
                        last=record.seq;done.store(last,Ordering::Release);
                        if let Some(n)=&notify{n.notify_one();}
                    }
                    JournalJob::Barrier(reply)=>{let _=reply.send(());}
                }
            }
        })?;
        Ok(Self{tx:Some(tx),thread:Some(thread),durable,failed})
    }
    fn healthy(&self)->bool{!self.failed.load(std::sync::atomic::Ordering::Acquire)&&self.thread.as_ref().is_some_and(|t|!t.is_finished())}
    fn durable(&self)->u64{self.durable.load(std::sync::atomic::Ordering::Acquire)}
    fn enqueue(&self,r:Record,intent:Option<Intent>)->io::Result<()>{
        if !self.healthy(){return Err(err("journal worker failed"))}
        self.tx.as_ref().ok_or_else(||err("journal worker closed"))?.try_send(JournalJob::Write(r,intent))
            .map_err(|_|err("journal worker queue unavailable"))
    }
    // Only shutdown/tests may wait on the worker; never the signal loop.
    fn flush(&self)->io::Result<()>{
        let (tx,rx)=std::sync::mpsc::channel();
        self.tx.as_ref().ok_or_else(||err("journal worker closed"))?.send(JournalJob::Barrier(tx)).map_err(|_|err("journal worker failed"))?;
        rx.recv().map_err(|_|err("journal worker failed"))?;
        if !self.healthy(){return Err(err("journal worker failed"))}Ok(())
    }
}
#[cfg(feature="testnet-execution")]
impl Drop for JournalWorker{
    fn drop(&mut self){drop(self.tx.take());if let Some(t)=self.thread.take(){let _=t.join();}}
}
fn write_record(dir:&Path,r:&Record)->io::Result<()>{
    let bytes=serde_json::to_vec(r).map_err(io::Error::other)?;
    if bytes.len() as u64>MAX_RECORD{return Err(err("record size limit"))}
    let mut opt=OpenOptions::new();opt.write(true).create_new(true);
    #[cfg(unix)]opt.mode(0o600);
    let mut f=opt.open(dir.join(filename(r.seq)))?;
    f.write_all(&bytes)?;f.sync_all()?;File::open(dir)?.sync_all()?;Ok(())
}
fn filename(seq:u64)->String{format!("{seq:020}.state.json")}
// Only the durable coordinator can construct this immutable, one-use
// submission capability. A recovered pending intent cannot obtain one.
#[cfg(feature="testnet-execution")]
pub(crate) struct DirectTicket{prepared:Prepared,asset:Asset,account:u64,dir:PathBuf,ram_first:bool}
#[cfg(feature="testnet-execution")]
impl DirectTicket{
    pub(crate) fn prepared(&self)->&Prepared{&self.prepared}
    pub(crate) fn ram_first(&self)->bool{self.ram_first}
    pub(crate) fn into_parts(self)->(Prepared,Asset,u64,PathBuf){(self.prepared,self.asset,self.account,self.dir)}
}
pub struct DurableRuntime{
    runtime:Runtime,dir:PathBuf,account:u64,products:[u64;2],seq:u64,
    _owner:File,dir_handle:File,recovery:[bool;2],pending_risk:[bool;2],poisoned:bool,known_ids:HashSet<String>,
    #[cfg(feature="testnet-execution")] accounting:crate::demo_accounting::Ledger,
    #[cfg(feature="testnet-execution")] last_direct_intents:[Option<Intent>;2],
    #[cfg(feature="testnet-execution")] deferred:[std::collections::VecDeque<crate::demo_reconcile::DeferredReceipt>;2],
    #[cfg(feature="testnet-execution")] flat_check_pending:[bool;2],
    #[cfg(feature="testnet-execution")] ram_first:bool,
    #[cfg(feature="testnet-execution")] volatile:[Option<(Prepared,u64)>;2],
    #[cfg(feature="testnet-execution")] journal_worker:Option<JournalWorker>,
    #[cfg(feature="testnet-execution")] pending_record_seq:[u64;2],
}
impl Drop for DurableRuntime{
    fn drop(&mut self){
        // Keep exclusive ownership until all queued disk operations finish.
        #[cfg(feature="testnet-execution")]
        drop(self.journal_worker.take());
        // Explicit unlock before closing. A concurrent fork can briefly
        // retain the open file description despite close-on-exec. Unlocking
        // the owner's description permits an immediate clean restart without
        // weakening the exclusive lock while the runtime is alive.
        if let Err(e)=fs2::FileExt::unlock(&self._owner){
            eprintln!("Lead-Lag owner lock release failed: {}",e.kind());
        }
    }
}
impl DurableRuntime{
    // The caller supplies the expected account identity, never credentials.
    // Use a dedicated private directory; do not point at an old paper ledger.
    // Existing journal identity only: no authority to place orders until
    // live account and per-product metadata/leverage are independently verified.
    #[cfg(feature="testnet-execution")]
    pub(crate) fn existing_identity(dir:&Path)->io::Result<(u64,[u64;2])>{
        let r:Record=read(&dir.join(filename(0)))?;
        if r.version!=VERSION||r.seq!=0||r.account==0||r.products[0]==0||r.products[1]==0||r.products[0]==r.products[1]{return Err(err("journal identity/version mismatch"))}
        r.state.check(r.products)?;
        Ok((r.account,r.products))
    }
    pub fn open(dir:&Path,account:u64,products:[u64;2])->io::Result<Self>{
        if account==0||products[0]==0||products[1]==0||products[0]==products[1]{return Err(err("invalid state identity"))}
        if !dir.is_dir(){return Err(err("private state directory must exist"))}
        #[cfg(unix)]if fs::metadata(dir)?.permissions().mode()&0o077!=0{return Err(err("state directory must be private"))}
        let mut opt=OpenOptions::new();opt.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]opt.mode(0o600);
        let owner=opt.open(dir.join("owner.lock"))?;fs2::FileExt::try_lock_exclusive(&owner)?;
        Self::open_locked(dir,account,products,owner,false)
    }
    fn open_locked(dir:&Path,account:u64,products:[u64;2],owner:File,inspect_dirty:bool)->io::Result<Self>{
        let dir_handle=File::open(dir)?;
        #[cfg(feature="testnet-execution")]
        if !inspect_dirty&&dir.join(RAM_SESSION_FENCE).try_exists()?{return Err(err("RAM-first session requires read-only exchange recovery; do not reset journal"))}
        #[cfg(not(feature="testnet-execution"))]let _=inspect_dirty;
        let mut seqs=Vec::new();let mut intents=HashSet::new();let mut submissions=HashSet::new();
        for entry in fs::read_dir(dir)?{
            let entry=entry?;let name=entry.file_name().into_string().map_err(|_|err("invalid journal filename"))?;
            if !entry.file_type()?.is_file(){return Err(err("non-file in private journal"))}
            if name=="owner.lock"{continue}
            #[cfg(feature="testnet-execution")]
            if inspect_dirty&&name==RAM_SESSION_FENCE{continue}
            if let Some(s)=name.strip_suffix(".state.json"){
                let n=s.parse::<u64>().map_err(|_|err("invalid sequence"))?;
                if name!=filename(n){return Err(err("noncanonical sequence"))}seqs.push(n);
            }else if let Some(id)=name.strip_suffix(".intent.json"){
                if !valid_id(id){return Err(err("invalid intent filename"))}intents.insert(id.to_owned());
            }else if let Some(id)=name.strip_suffix(".submission.jsonl"){
                if !valid_id(id){return Err(err("invalid submission filename"))}submissions.insert(id.to_owned());
            }else{return Err(err("unexpected journal file; do not reset state"))}
        }
        seqs.sort_unstable();let mut last=None;let mut known_ids=HashSet::new();
        #[cfg(feature="testnet-execution")] let mut accounting=crate::demo_accounting::Ledger::default();
        #[cfg(feature="testnet-execution")] let mut last_direct_intents:[Option<Intent>;2]=[None,None];
        #[cfg(feature="testnet-execution")] let mut deferred:[std::collections::VecDeque<crate::demo_reconcile::DeferredReceipt>;2]=Default::default();
        #[cfg(feature="testnet-execution")] let mut flat_check_pending=[false;2];
        for (index,s) in seqs.iter().enumerate(){
            if *s!=index as u64{return Err(err("journal sequence gap"))}
            let r:Record=read(&dir.join(filename(*s)))?;
            if r.version!=VERSION||r.seq!=*s||r.account!=account||r.products!=products{return Err(err("journal identity/version mismatch"))}
            r.state.check(products)?;
            for l in &r.state.demo{if let Some(i)=&l.pending{
                if !intents.contains(&i.id)||read::<Intent>(&dir.join(format!("{}.intent.json",i.id)))?!=*i{return Err(err("pending journal missing or inconsistent"))}
                known_ids.insert(i.id.clone());
            }}
            #[cfg(feature="testnet-execution")] {
                if r.event["kind"]=="execution_confirmed"&&!r.event["deferred"].is_null(){
                    let i=r.event["asset"].as_u64().filter(|i|*i<2).ok_or_else(||err("invalid deferred asset"))? as usize;
                    let d:crate::demo_reconcile::DeferredReceipt=serde_json::from_value(r.event["deferred"].clone()).map_err(io::Error::other)?;
                    if !d.valid()||d.intent.product_id!=products[i]||!known_ids.contains(&d.intent.id)||deferred[i].len()>=2||deferred[i].iter().any(|x|x.intent.id==d.intent.id){return Err(err("invalid deferred journal receipt"))}
                    deferred[i].push_back(d);
                }
                if r.event["kind"]=="exchange_reconcile"&&r.event["deferred_accounting"]==true{
                    let i=r.event["asset"].as_u64().filter(|i|*i<2).ok_or_else(||err("invalid deferred asset"))? as usize;
                    let d=deferred[i].front().ok_or_else(||err("missing deferred receipt"))?;
                    if r.event["evidence"]["order"]["id"]!=d.intent.id||r.event["evidence"]["exchange_order_id"]!=d.receipt.exchange_order_id{return Err(err("deferred receipt replay mismatch"))}
                    deferred[i].pop_front();
                }
                if r.event["kind"]=="execution_confirmed"&&r.event["flat_check_pending"]==true{
                    let i=r.event["asset"].as_u64().filter(|i|*i<2).ok_or_else(||err("invalid flat-check asset"))? as usize;
                    if r.state.demo[i].owned!=0||r.state.demo[i].pending.is_some(){return Err(err("invalid flat-check transition"))}
                    flat_check_pending[i]=true;
                }
                if r.event["kind"]=="post_exit_flat_verified"{
                    let i=r.event["asset"].as_u64().filter(|i|*i<2).ok_or_else(||err("invalid flat-check asset"))? as usize;
                    if !flat_check_pending[i]||r.state.demo[i].owned!=0||r.state.demo[i].pending.is_some(){return Err(err("invalid flat-check completion"))}
                    flat_check_pending[i]=false;
                }
                accounting.replay(&r.event)?;
                if r.event["kind"]=="intent_prepared"{
                    let i=r.event["asset"].as_u64().filter(|i|*i<2).ok_or_else(||err("invalid admission asset"))? as usize;
                    last_direct_intents[i]=r.state.demo[i].pending.clone();
                }
            }
            last=Some(r);
        }
        if known_ids!=intents||!submissions.is_subset(&known_ids){return Err(err("orphan intent/submission; manual read-only reconciliation required"))}
        let fresh=last.is_none();
        let (runtime,seq)=match last{Some(r)=>(r.state.restore()?,r.seq),None=>(Runtime::new(products[0],products[1]).unwrap(),0)};
        let mut out=Self{runtime,dir:dir.to_owned(),account,products,seq,_owner:owner,dir_handle,recovery:[false;2],pending_risk:[false;2],poisoned:false,known_ids,#[cfg(feature="testnet-execution")] accounting,#[cfg(feature="testnet-execution")] last_direct_intents,#[cfg(feature="testnet-execution")] deferred,#[cfg(feature="testnet-execution")] flat_check_pending,#[cfg(feature="testnet-execution")] ram_first:false,#[cfg(feature="testnet-execution")] volatile:[None,None],#[cfg(feature="testnet-execution")] journal_worker:None,#[cfg(feature="testnet-execution")] pending_record_seq:[0;2]};
        if fresh&&inspect_dirty{return Err(err("missing recovery journal"))}
        if fresh{out.append(0,json!({"kind":"initialized"}))?;}
        Ok(out)
    }
    pub fn runtime(&self)->&Runtime{&self.runtime}
    #[cfg(feature="testnet-execution")]
    pub(crate) fn ram_first(&self)->bool{self.ram_first}
    // Startup fence is durable once per session, never on the order hot path.
    // An unexpected shutdown requires operator-assisted read-only recovery.
    #[cfg(feature="testnet-execution")]
    pub(crate) fn start_ram_session(&mut self,notify:Option<std::sync::Arc<tokio::sync::Notify>>)->io::Result<()>{
        self.healthy()?;
        if self.ram_first||self.runtime.demo.iter().any(|l|l.pending.is_some()||l.owned!=0||l.halted)||
            self.deferred.iter().any(|q|!q.is_empty())||self.flat_check_pending.iter().any(|x|*x){
            return Err(err("RAM-first requires a reconciled flat journal"))
        }
        let mut options=OpenOptions::new();options.write(true).create_new(true);
        #[cfg(unix)]options.mode(0o600);
        let mut f=options.open(self.dir.join(RAM_SESSION_FENCE))?;
        let fence=RamSessionFence{version:1,started_ns:crate::journal::utc_ns()?,account:self.account,products:self.products};
        serde_json::to_writer(&mut f,&fence).map_err(io::Error::other)?;f.sync_all()?;self.dir_handle.sync_all()?;
        self.journal_worker=Some(JournalWorker::start(self.dir.clone(),self.seq,notify)?);
        self.ram_first=true;Ok(())
    }
    #[cfg(feature="testnet-execution")]
    pub(crate) fn finish_ram_session(&mut self)->io::Result<()>{
        self.healthy()?;
        if !self.ram_first{return Ok(())}
        if self.volatile.iter().any(Option::is_some)||self.runtime.demo.iter().any(|l|l.pending.is_some()||l.owned!=0||l.halted)||
            self.deferred.iter().any(|q|!q.is_empty())||self.flat_check_pending.iter().any(|x|*x)||!self.recovery_ready(){
            return Err(err("RAM-first shutdown requires verified flat state"))
        }
        if let Some(worker)=&self.journal_worker{worker.flush()?;}
        drop(self.journal_worker.take());
        fs::remove_file(self.dir.join(RAM_SESSION_FENCE))?;self.dir_handle.sync_all()?;self.ram_first=false;Ok(())
    }
    // Only a fully replayed, flat, accounted session can take the bounded
    // Demo auto-resume path. No missing or partially committed trade is
    // repaired by guessing at balances, order size or the pre-order state.
    #[cfg(feature="testnet-execution")]
    pub(crate) fn recovery_receipts(&self,started:u64)->io::Result<Vec<(Intent,crate::demo_reconcile::TerminalReceipt,Vec<crate::demo_reconcile::FillReceipt>)>>{
        self.healthy()?;
        if self.runtime.demo.iter().any(|l|l.owned!=0||l.pending.is_some()||l.halted)||
            self.runtime.wallet.reserved()!=0||self.deferred.iter().any(|q|!q.is_empty())||
            self.flat_check_pending.iter().any(|p|*p){return Err(err("RAM recovery journal not fully reconciled flat"))}
        use std::collections::BTreeMap;
        let mut intents=BTreeMap::new();let mut receipts=BTreeMap::new();let mut fills=BTreeMap::new();let mut unsent=HashSet::new();
        for seq in 0..=self.seq{
            let r:Record=read(&self.dir.join(filename(seq)))?;let e=&r.event;
            match e["kind"].as_str(){
                Some("intent_prepared") if e["admitted_ns"].as_u64().is_some_and(|t|t>=started)=>{
                    let i=e["asset"].as_u64().filter(|v|*v<2).ok_or_else(||err("invalid recovery asset"))? as usize;
                    let intent=r.state.demo[i].pending.clone().ok_or_else(||err("missing recovery intent"))?;
                    if intents.insert(intent.id.clone(),intent).is_some(){return Err(err("duplicate recovery intent"))}
                }
                Some("execution_confirmed")=>{
                    let proof:crate::demo_reconcile::ExecutionProof=serde_json::from_value(e["proof"].clone()).map_err(io::Error::other)?;
                    let id=proof.receipt.order.id.clone();
                    if intents.contains_key(&id)&&receipts.insert(id,proof.receipt).is_some(){return Err(err("duplicate recovery receipt"))}
                }
                Some("exchange_reconcile") if e["deferred_accounting"]==true=>{
                    let id=e["evidence"]["order"]["id"].as_str().ok_or_else(||err("missing recovery receipt id"))?;
                    if intents.contains_key(id){
                        let rows=serde_json::from_value(e["evidence"]["fills"].clone()).map_err(io::Error::other)?;
                        if fills.insert(id.to_owned(),rows).is_some(){return Err(err("duplicate recovery fills"))}
                    }
                }
                Some("intent_not_transmitted")=>{
                    if let Some(id)=e["id"].as_str(){if intents.contains_key(id){unsent.insert(id.to_owned());}}
                }
                _=>{}
            }
        }
        let mut expected=Vec::new();
        for (id,intent) in intents{
            if unsent.contains(&id){
                if receipts.contains_key(&id)||fills.contains_key(&id){return Err(err("conflicting unsent receipt"))}
                continue
            }
            let receipt=receipts.remove(&id).ok_or_else(||err("missing recovery terminal receipt"))?;
            if !receipt.matches(&intent){return Err(err("recovery receipt identity mismatch"))}
            let rows:Vec<crate::demo_reconcile::FillReceipt>=if receipt.order.filled==0{
                if fills.contains_key(&id){return Err(err("unexpected zero-fill accounting"))}Vec::new()
            }else{fills.remove(&id).ok_or_else(||err("missing recovery fill accounting"))?};
            expected.push((intent,receipt,rows));
        }
        Ok(expected)
    }
    #[cfg(feature="testnet-execution")]
    pub(crate) fn clear_verified_recovery_fence(&mut self,started:u64,checks:u8,now:u64)->io::Result<()>{
        self.healthy()?;
        let f:RamSessionFence=read(&self.dir.join(RAM_SESSION_FENCE))?;
        if self.ram_first||checks!=3||f.started_ns!=started||f.account!=self.account||f.products!=self.products||
            now<started||now-started<30_000_000_000{return Err(err("RAM recovery confirmation invalid"))}
        if self.recovery_receipts(started)?.is_empty(){return Err(err("RAM recovery has no positive terminal evidence"))}
        self.record(json!({"kind":"ram_session_recovered","previous_started_ns":started,"verified_checks":checks,
            "observed_ns":now,"scope":"testnet_flat_reconciled_history"}))?;
        fs::remove_file(self.dir.join(RAM_SESSION_FENCE))?;self.dir_handle.sync_all()?;Ok(())
    }
    #[cfg(feature="testnet-execution")] pub fn accounting_report(&self)->Value{let mut report=self.accounting.report();report["pending_receipts"]=json!(self.deferred.each_ref().map(|q|q.len()));report["post_exit_flat_check_pending"]=json!(self.flat_check_pending);report}
    #[cfg(feature="testnet-execution")] pub(crate) fn last_direct_intents(&self)->[Option<Intent>;2]{self.last_direct_intents.clone()}
    pub fn account_identity(&self)->u64{self.account}
    pub fn product_ids(&self)->[u64;2]{self.products}
    pub fn pending_start_us(&self,a:Asset)->io::Result<Option<u64>>{
        let Some(p)=self.runtime.demo[idx(a)].pending.as_ref()else{return Ok(None)};
        // A pending intent may be old after a restart. Preserve its actual
        // admission time rather than treating the restart as a new order.
        let mut durable_seq=self.seq;
        #[cfg(feature="testnet-execution")]
        if let Some(worker)=&self.journal_worker{
            if !self.pending_record_ready(a){return Err(err("pending intent journal not committed"))}
            durable_seq=worker.durable();
        }
        for seq in (0..=durable_seq).rev(){
            let r:Record=read(&self.dir.join(filename(seq)))?;
            if r.event.get("kind").and_then(Value::as_str)==Some("intent_prepared")&&r.event.get("id").and_then(Value::as_str)==Some(p.id.as_str()){
                let expiry=r.event.get("valid_until_ns").and_then(Value::as_u64).ok_or_else(||err("missing admission time"))?;
                let admitted=r.event.get("admitted_ns").and_then(Value::as_u64).unwrap_or(expiry.saturating_sub(MAX_AGE_NS));
                return Ok(Some(admitted.saturating_sub(1_000_000_000)/1000));
            }
        }
        Err(err("missing pending intent record"))
    }
    #[cfg(feature="testnet-execution")]
    pub(crate) fn pending_terminal_receipt(&self,a:Asset)->io::Result<Option<crate::demo_reconcile::TerminalReceipt>>{
        let Some(ack)=self.pending_ack_id(a)? else{return Ok(None)};
        let i=self.runtime.demo[idx(a)].pending.as_ref().ok_or_else(||err("missing pending intent"))?;
        let raw=fs::read_to_string(self.dir.join(format!("{}.submission.jsonl",i.id)))?;
        let last:Value=serde_json::from_str(raw.lines().last().ok_or_else(||err("missing ack"))?).map_err(io::Error::other)?;
        if last["terminal_receipt"].is_null(){return Ok(None)}
        let r:crate::demo_reconcile::TerminalReceipt=serde_json::from_value(last["terminal_receipt"].clone()).map_err(io::Error::other)?;
        if !r.matches(i)||r.exchange_order_id!=ack{return Err(err("invalid persisted terminal receipt"))}
        Ok(Some(r))
    }
    #[cfg(feature="testnet-execution")]
    pub(crate) fn pending_ack_id(&self,a:Asset)->io::Result<Option<u64>>{
        let Some(i)=self.runtime.demo[idx(a)].pending.as_ref()else{return Ok(None)};
        let path=self.dir.join(format!("{}.submission.jsonl",i.id));
        let file=match File::open(path){Ok(f)=>f,Err(e) if e.kind()==io::ErrorKind::NotFound=>return Ok(None),Err(e)=>return Err(e)};
        let mut raw=String::new();file.take(16385).read_to_string(&mut raw)?;
        if raw.len()>16384{return Err(err("invalid submission audit"))}
        let mut lines=raw.lines();
        let first:Value=serde_json::from_str(lines.next().ok_or_else(||err("invalid submission audit"))?).map_err(io::Error::other)?;
        if first["event"]!="prepared"||first["client_order_id"]!=i.id||first["endpoint"]!="delta-india-testnet"||
            first["body"]["product_id"].as_u64()!=Some(i.product_id)||first["body"]["client_order_id"]!=i.id{return Err(err("invalid submission audit"))}
        let Some(line)=lines.next()else{return Ok(None)};
        let last:Value=serde_json::from_str(line).map_err(io::Error::other)?;
        if lines.next().is_some(){return Err(err("invalid submission audit"))}
        match last["event"].as_str(){
            Some("acknowledged_not_fill")=>last["exchange_order_id"].as_u64().filter(|v|*v>0).map(Some).ok_or_else(||err("invalid submission audit")),
            Some("unknown_reconcile_before_any_retry"|"expired_before_post")=>Ok(None),
            _=>Err(err("invalid submission audit")),
        }
    }
    /// Check recovered ownership against fresh read-only account evidence.
    /// No new order or intent is created by this method.
    pub(crate) fn observe_recovery(&mut self,a:Asset,actual:i32,protected:bool,observed:u64,now:u64)->io::Result<bool>{
        self.healthy()?;let i=idx(a);let lane=&self.runtime.demo[i];
        self.recovery[i]=observed<=now&&now-observed<=MAX_AGE_NS&&lane.pending.is_none()&&!lane.halted&&actual==lane.owned&&(actual==0||protected);
        Ok(self.recovery[i])
    }
    pub fn recovery_ready(&self)->bool{!self.poisoned&&self.recovery==[true;2]}
    #[cfg(feature="testnet-execution")]
    pub(crate) fn observe_pending_risk(&mut self,a:Asset,actual:i32,protected:bool,observed:u64,now:u64)->io::Result<bool>{
        self.healthy()?;let i=idx(a);let lane=&self.runtime.demo[i];
        self.pending_risk[i]=lane.pending.as_ref().is_some_and(|p|{
            let end=p.before+if p.side==crate::leadlag_execution::Direction::Buy{p.size}else{-p.size};
            !lane.halted&&observed<=now&&now-observed<=MAX_AGE_NS&&
            actual>=p.before.min(end)&&actual<=p.before.max(end)&&actual.unsigned_abs()<=LOTS as u32&&
            (actual==0||protected)&&self.runtime.wallet.reserved_for(a)>0
        });
        Ok(self.pending_risk[i])
    }
    fn admission_ready(&self,a:Asset)->bool{
        let i=idx(a);!self.poisoned&&self.recovery[i]&&(self.recovery[1-i]||self.pending_risk[1-i])
    }
    pub(crate) fn invalidate_recovery(&mut self){self.recovery=[false;2];self.pending_risk=[false;2];}
    #[cfg(feature="testnet-execution")]
    pub(crate) async fn submit_persisted(&mut self,a:Asset,p:&Prepared,writer:&mut crate::demo_writer::DemoWriter)->Result<crate::demo_writer::Submission,Box<dyn std::error::Error>>{
        self.healthy()?;
        if !self.admission_ready(a)||writer.identity()!=(self.account,self.products){return Err("Demo owner identity or recovery not verified".into())}
        // The intent and reservation already exist in the durable journal.
        // Never make a new POST on behalf of a recovered pending intent.
        self.runtime.submit_prepared(a,p,writer,&self.dir).await
    }
    fn healthy(&self)->io::Result<()>{
        #[cfg(feature="testnet-execution")]
        if self.journal_worker.as_ref().is_some_and(|w|!w.healthy()){return Err(err("journal worker failed"))}
        if self.poisoned{Err(err("journal write failed; stop and recover"))}else{Ok(())}
    }
    #[cfg(feature="testnet-execution")]
    pub(crate) fn poll_journal_health(&self)->io::Result<()>{self.healthy()}
    #[cfg(feature="testnet-execution")]
    pub(crate) fn journal_backlog(&self)->u64{self.journal_worker.as_ref().map_or(0,|w|self.seq.saturating_sub(w.durable()))}
    #[cfg(feature="testnet-execution")]
    pub(crate) fn pending_record_ready(&self,a:Asset)->bool{
        self.volatile[idx(a)].is_none()&&self.journal_worker.as_ref().map_or(true,|w|w.healthy()&&w.durable()>=self.pending_record_seq[idx(a)])
    }
    fn append(&mut self,seq:u64,event:Value)->io::Result<()>{self.append_intent(seq,event,None)}
    fn append_intent(&mut self,seq:u64,event:Value,intent:Option<Intent>)->io::Result<()>{
        self.healthy()?;
        let result=(||{
            let mut state=State::capture(&self.runtime);
            // Never accidentally persist a second lane's unsubmitted intent
            // while committing a completed lane or background receipt.
            #[cfg(feature="testnet-execution")]
            for a in [Asset::Btc,Asset::Eth]{
                let i=idx(a);
                if self.volatile[i].is_some(){
                    state.demo[i].pending=None;
                    if state.demo[i].owned==0{state.wallet.release_reconciled_flat(a,0,false);}
                }
            }
            state.check(self.products)?;
            let r=Record{version:VERSION,seq,account:self.account,products:self.products,state,event};
            #[cfg(feature="testnet-execution")]
            if let Some(worker)=&self.journal_worker{return worker.enqueue(r,intent)}
            if intent.is_some(){return Err(err("RAM journal worker unavailable"))}
            write_record(&self.dir,&r)
        })();
        match result{Ok(())=>{self.seq=seq;Ok(())},Err(e)=>{self.poisoned=true;self.recovery=[false;2];Err(e)}}
    }
    fn record(&mut self,event:Value)->io::Result<()>{self.append(self.seq.checked_add(1).ok_or_else(||err("journal sequence overflow"))?,event)}
    // Persist only actual paper state changes, not every quote timestamp.
    pub fn market(&mut self,a:Asset,v:Venue,q:Option<Quote>,now:u64,p:PaperEvidence)->io::Result<Option<Trade>>{
        self.healthy()?;let i=idx(a);let before=self.runtime.paper[i];
        let trade=self.runtime.market(a,v,q,now,p);
        if self.runtime.paper[i].durable_changed(before){
            self.record(json!({"kind":"paper_transition","asset":i,"trade":trade}))?;
        }
        Ok(trade)
    }
    // The supplied snapshot must come from a verified account reader.
    // No recovered position is silently treated as flat.
    pub fn verify_recovered_mock(&mut self,a:Asset,e:DemoEvidence,now:u64)->io::Result<bool>{
        self.healthy()?;let i=idx(a);let l=&self.runtime.demo[i];
        self.recovery[i]=e.account_verified&&e.leverage_50x_verified&&e.product.asset==a&&e.product.id==l.product_id&&
            e.snapshot_ns<=now&&now-e.snapshot_ns<=MAX_AGE_NS&&l.pending.is_none()&&!l.halted&&
            e.position_lots==l.owned&&(l.owned==0||e.protection_verified);
        Ok(self.recovery[i])
    }
    // Mock-only admission while Step 5/7 are incomplete. Recovered pending
    // intents never enter this path, and cannot be resubmitted by this wrapper.
    pub fn prepare_mock(&mut self,a:Asset,e:DemoEvidence,now:u64,id:&str)->io::Result<Option<Prepared>>{
        self.prepare_bounded(a,e,now,id,u64::MAX,0)
    }
    pub(crate) fn prepare_bounded(&mut self,a:Asset,e:DemoEvidence,now:u64,id:&str,deadline:u64,min_budget:u64)->io::Result<Option<Prepared>>{
        self.healthy()?;
        if !self.admission_ready(a)||!valid_id(id)||self.known_ids.contains(id){return Ok(None)}
        let p=match self.runtime.prepare_bounded(a,e,now,id,&self.dir,deadline,min_budget){Ok(p)=>p,Err(e)=>{self.poisoned=true;self.recovery=[false;2];return Err(e)}};
        if let Some(p)=&p{self.known_ids.insert(id.to_owned());self.record(json!({"kind":"intent_prepared","asset":idx(a),"id":id,"body":p.body,"valid_until_ns":p.valid_until_ns,"reserve_micro":p.reserve_micro,"admitted_ns":now}))?;}
        Ok(p)
    }
    // Fast-path admission: the owner has already built the exact IOC payload
    // from a fresh signal and local configured capital. Background REST/WS
    // readiness is not an admission requirement. Preserve durable ownership,
    // identity, payload expiry and shared local reservation invariants.
    #[cfg(feature="testnet-execution")]
    pub(crate) fn admit_local(&mut self,a:Asset,mut p:Prepared,available:i64,now:u64,deadline:u64)->io::Result<Option<Prepared>>{
        self.healthy()?;let i=idx(a);let intent=&p.intent;let lane=&self.runtime.demo[i];
        p.valid_until_ns=p.valid_until_ns.min(deadline);
        if lane.halted||lane.pending.is_some()||(!intent.reduce_only&&(!self.deferred[i].is_empty()||self.flat_check_pending[i]||self.journal_backlog()>=16))||
           !valid_id(&intent.id)||self.known_ids.contains(&intent.id)||intent.product_id!=self.products[i]||
           intent.before!=lane.owned||intent.size<=0||intent.size>LOTS||p.valid_until_ns<=now||
           p.valid_until_ns-now>MAX_AGE_NS||(!intent.reduce_only&&p.limit_micro<=0)||(intent.reduce_only&&p.limit_micro!=0)||available<0{return Ok(None)}
        let action=match (intent.side,intent.reduce_only){
            (crate::leadlag_execution::Direction::Buy,false)=>crate::leadlag::Action::OpenLong,
            (crate::leadlag_execution::Direction::Sell,false)=>crate::leadlag::Action::OpenShort,
            (crate::leadlag_execution::Direction::Buy,true)=>crate::leadlag::Action::CloseShort,
            (crate::leadlag_execution::Direction::Sell,true)=>crate::leadlag::Action::CloseLong,
        };
        if lane.plan_action(action,&intent.id,lane.owned).as_ref()!=Some(intent){return Ok(None)}
        if intent.reduce_only{
            if p.reserve_micro!=0||p.stop_micro.is_some()||self.runtime.wallet.reserved_for(a)<=0{return Ok(None)}
        }else{
            if p.stop_micro.is_none()||!self.runtime.wallet.reserve(a,p.reserve_micro,available){return Ok(None)}
        }
        if self.ram_first{
            self.runtime.demo[i].pending=Some(intent.clone());
            self.known_ids.insert(intent.id.clone());
            self.volatile[i]=Some((p.clone(),now));
            return Ok(Some(p))
        }
        // Both files are synced before the directory sync in record().
        if let Err(e)=self.runtime.demo[i].persist_intent_file(intent.clone(),&self.dir){
            self.poisoned=true;self.invalidate_recovery();return Err(e)
        }
        self.known_ids.insert(intent.id.clone());
        self.last_direct_intents[i]=Some(intent.clone());
        self.record(json!({"kind":"intent_prepared","asset":i,"id":intent.id,"body":p.body,"valid_until_ns":p.valid_until_ns,"reserve_micro":p.reserve_micro,"admitted_ns":now,"admission":"local_state_only"}))?;
        Ok(Some(p))
    }
    // The coordinator owns the journal and reserves collateral synchronously.
    // Network tasks receive only the immutable, already-persisted lane ticket.
    #[cfg(feature="testnet-execution")]
    pub(crate) fn admit_ticket(&mut self,a:Asset,preview:Prepared,available:i64,now:u64,deadline:u64,writer:&crate::demo_writer::DemoWriter)->io::Result<Option<DirectTicket>>{
        self.healthy()?;
        if writer.identity()!=(self.account,self.products){return Err(err("Demo writer identity mismatch"))}
        let Some(p)=self.admit_local(a,preview,available,now,deadline)? else{return Ok(None)};
        let l=&self.runtime.demo[idx(a)];
        if l.halted||writer.identity()!=(self.account,self.products)||l.pending.as_ref()!=Some(&p.intent)||
           (!p.intent.reduce_only&&self.runtime.wallet.reserved_for(a)!=p.reserve_micro){return Err(err("invalid prepared submission ticket"))}
        // Validate the fully constructed payload exactly once, in the
        // coordinator. No reread of the just-synced intent on the writer path.
        crate::demo_writer::validate(&p,l,self.products[idx(a)],p.valid_until_ns).map_err(|_|err("invalid prepared payload"))?;
        Ok(Some(DirectTicket{prepared:p,asset:a,account:self.account,dir:self.dir.clone(),ram_first:self.ram_first}))
    }
    // Commit RAM admission only once the POST future has returned. The
    // session fence prevents a restart if any of these writes fail or are lost.
    #[cfg(feature="testnet-execution")]
    pub(crate) fn persist_ram_admission(&mut self,a:Asset)->io::Result<()>{
        self.healthy()?;let i=idx(a);
        let Some((p,now))=self.volatile[i].take()else{return Ok(())};
        if self.runtime.demo[i].pending.as_ref()!=Some(&p.intent){self.poisoned=true;return Err(err("RAM intent mismatch"))}
        // Already reserved and identity checked in RAM. Enqueue the intent
        // file and its exact state snapshot as one ordered worker command.
        let next=self.seq.checked_add(1).ok_or_else(||err("journal sequence overflow"))?;
        self.last_direct_intents[i]=Some(p.intent.clone());
        self.append_intent(next,json!({"kind":"intent_prepared","asset":i,"id":p.intent.id,"body":p.body,"valid_until_ns":p.valid_until_ns,"reserve_micro":p.reserve_micro,"admitted_ns":now,"admission":"ram_first_post_returned"}),Some(p.intent))?;
        self.pending_record_seq[i]=next;Ok(())
    }
    // Only a durable, explicit before-POST terminal marker proves that no
    // order was sent. A timeout, missing file or missing exchange order does not.
    #[cfg(feature="testnet-execution")]
    pub(crate) fn clear_proven_unsent(&mut self,a:Asset)->io::Result<bool>{
        self.healthy()?;
        let i=idx(a);let Some(intent)=self.runtime.demo[i].pending.clone()else{return Ok(false)};
        let path=self.dir.join(format!("{}.submission.jsonl",intent.id));
        let file=match File::open(&path){Ok(f)=>f,Err(e) if e.kind()==io::ErrorKind::NotFound=>return Ok(false),Err(e)=>return Err(e)};
        let mut raw=String::new();file.take(16385).read_to_string(&mut raw)?;
        if raw.len()>16384{return Err(err("invalid submission audit"))}
        let mut lines=raw.lines();let Some(first)=lines.next()else{return Ok(false)};
        let Some(last)=lines.next()else{return Ok(false)};
        if lines.next().is_some(){return Err(err("invalid submission audit"))}
        let first:Value=serde_json::from_str(first).map_err(io::Error::other)?;
        let last:Value=serde_json::from_str(last).map_err(io::Error::other)?;
        if first["event"]!="prepared"||first["client_order_id"]!=intent.id||first["endpoint"]!="delta-india-testnet"||
           first["body"]["product_id"].as_u64()!=Some(intent.product_id)||first["body"]["client_order_id"]!=intent.id{return Err(err("invalid submission audit"))}
        if last["event"]!="expired_before_post"{return Ok(false)}
        // The writer is the sole owner of this audit; its terminal marker is
        // fsynced before returning. There is no synthetic exchange receipt.
        self.runtime.demo[i].pending=None;
        if self.runtime.demo[i].owned==0{self.runtime.wallet.release_reconciled_flat(a,0,false);}
        self.invalidate_recovery();
        self.record(json!({"kind":"intent_not_transmitted","asset":i,"id":intent.id,"reason":"durable_before_post_marker"}))?;
        Ok(true)
    }
    pub fn reconcile_mock(&mut self,a:Asset,e:DemoEvidence,now:u64,o:Option<&OrderEvidence>)->io::Result<Outcome>{
        self.healthy()?;let i=idx(a);let old=self.runtime.demo[i].clone();let r=self.runtime.reconcile_mock(a,e,now,o);
        if self.runtime.demo[i]!=old{self.record(json!({"kind":"mock_reconcile","asset":i,"outcome":format!("{r:?}"),"order":o}))?;}
        if matches!(r,Outcome::PartialHalt|Outcome::IntegrityHalt){self.recovery[i]=false;}
        Ok(r)
    }
    /// Shared signal handoff, not a second production socket. This updates
    /// only the signal cache, never the independent paper account.
    pub fn shared_signal(&mut self,a:Asset,b:Option<Quote>,d:Option<Quote>,now:u64)->io::Result<()>{
        self.healthy()?;
        self.runtime.update_signal_only(a,b,d,now);
        Ok(())
    }
    #[cfg(feature="testnet-execution")]
    pub(crate) fn deferred_count(&self,a:Asset)->usize{self.deferred[idx(a)].len()}
    #[cfg(feature="testnet-execution")]
    pub(crate) fn flat_check_pending(&self,a:Asset)->bool{self.flat_check_pending[idx(a)]}
    #[cfg(feature="testnet-execution")]
    pub(crate) fn post_exit_flat_verified(&mut self,a:Asset,observed:u64,now:u64)->io::Result<bool>{
        let i=idx(a);let l=&self.runtime.demo[i];
        if !self.flat_check_pending[i]||l.owned!=0||l.pending.is_some()||observed>now||now-observed>MAX_AGE_NS{return Ok(false)}
        self.record(json!({"kind":"post_exit_flat_verified","asset":i,"observed_ns":observed}))?;
        self.flat_check_pending[i]=false;Ok(true)
    }
    #[cfg(feature="testnet-execution")]
    pub(crate) fn deferred_front(&self,a:Asset)->Option<crate::demo_reconcile::DeferredReceipt>{self.deferred[idx(a)].front().cloned()}
    /// Commit execution ownership only after an exact terminal receipt and
    /// independent real-time position agree. Fee and protection evidence
    /// are deliberately NOT claimed by this event.
    #[cfg(feature="testnet-execution")]
    pub(crate) fn confirm_execution(&mut self,a:Asset,p:&crate::demo_reconcile::ExecutionProof,start_us:u64,now:u64)->io::Result<Outcome>{
        self.healthy()?;let i=idx(a);
        let Some(intent)=self.runtime.demo[i].pending.clone()else{return Ok(Outcome::Wait)};
        let o=&p.receipt.order;
        if !p.receipt.matches(&intent)||p.observed_ns>now||now-p.observed_ns>MAX_AGE_NS||
            self.runtime.demo[i].halted||intent.before!=self.runtime.demo[i].owned||
            (o.filled==0&&!p.zero_fills_verified){return Ok(Outcome::Wait)}
        let actual=intent.before+if intent.side==crate::leadlag_execution::Direction::Buy{o.filled}else{-o.filled};
        if actual!=p.actual_lots||actual.unsigned_abs()>LOTS as u32{return Ok(Outcome::Wait)}
        let deferred=if o.filled>0{
            let d=crate::demo_reconcile::DeferredReceipt{intent:intent.clone(),receipt:p.receipt.clone(),start_us,end_us:p.observed_ns/1000+1_000_000};
            if !d.valid()||self.deferred[i].len()>=2{return Ok(Outcome::Wait)}
            Some(d)
        }else{None};
        let partial=o.filled>0&&o.filled<o.size;
        let lane=&mut self.runtime.demo[i];lane.owned=actual;lane.pending=None;
        // Preserve the existing partial-fill halt policy; do not authorize
        // more entries or infer that a partially executed order is complete.
        if partial{lane.halted=true;}
        let outcome=if partial{Outcome::PartialHalt}else{Outcome::Reconciled};
        if actual==0&&!partial{self.runtime.wallet.release_reconciled_flat(a,0,false);}
        let flat_check=intent.reduce_only&&actual==0&&!partial;
        self.record(json!({"kind":"execution_confirmed","asset":i,"proof":p,"deferred":deferred,"outcome":format!("{outcome:?}"),"protection_verified":false,"accounting_pending":deferred.is_some(),"flat_check_pending":flat_check}))?;
        if flat_check{self.flat_check_pending[i]=true;}
        if let Some(d)=deferred{self.deferred[i].push_back(d);}
        self.invalidate_recovery();Ok(outcome)
    }
    #[cfg(feature="testnet-execution")]
    pub(crate) fn complete_deferred(&mut self,a:Asset,d:&crate::demo_reconcile::DeferredReceipt,fills:&[crate::demo_reconcile::FillReceipt])->io::Result<bool>{
        self.healthy()?;let i=idx(a);
        let Some(front)=self.deferred[i].front()else{return Ok(false)};
        if front.intent!=d.intent||front.receipt.exchange_order_id!=d.receipt.exchange_order_id{return Ok(false)}
        let Some(leg)=crate::demo_accounting::Leg::from_receipts(&d.receipt.order,d.receipt.exchange_order_id,fills)else{return Ok(false)};
        let mut ledger=self.accounting.clone();
        let closed=match ledger.apply(a,d.intent.reduce_only,&leg){
            Ok(c)=>c,
            Err(_)=>{crate::demo_diagnostics::emit("deferred_accounting_integrity_error",json!({"asset":i,"client_order_id":d.intent.id}));return Ok(false)}
        };
        self.record(json!({"kind":"exchange_reconcile","asset":i,"outcome":"Reconciled","deferred_accounting":true,
            "evidence":{"order":d.receipt.order,"exchange_order_id":d.receipt.exchange_order_id,"fills":fills,"order_diagnostics":d.receipt.diagnostics},
            "accounting_leg":leg,"accounting_accepted":true,"closed_accounting":closed,"gst_verified":false,"funding_complete":false}))?;
        self.accounting=ledger;self.deferred[i].pop_front();Ok(true)
    }
    // Persist read-only exchange evidence before reporting resolution.
    // Funding completeness is not inferred from an empty receipt list.
    #[cfg(feature="testnet-execution")]
    pub fn reconcile_verified(&mut self,a:Asset,e:&crate::demo_reconcile::Evidence,now:u64)->io::Result<Outcome>{
        self.healthy()?;let i=idx(a);
        if !e.isolated_verified||e.observed_ns>now||now-e.observed_ns>MAX_AGE_NS||e.order.product_id!=self.products[i]{return Ok(Outcome::Wait)}
        // Do not advance owned quantity if the receipts cannot account for
        // every reported filled lot. Persist raw verified evidence alongside
        // the normalized leg; GST and complete funding remain unknown here.
        let leg=if e.order.filled==0{
            if !e.fills.is_empty(){return Ok(Outcome::Wait)}
            None
        }else{
            let Some(l)=crate::demo_accounting::Leg::from_evidence(e)else{return Ok(Outcome::Wait)};
            Some(l)
        };
        let old=self.runtime.demo[i].clone();
        // A terminal receipt may be queried repeatedly; it must never count
        // twice, nor be used for a different pending order.
        let mut next=old.clone();
        let r=next.reconcile(Some(&e.order),e.actual_lots,e.protection_verified);
        let accepted=matches!(r,Outcome::Reconciled|Outcome::PartialHalt)&&old.pending.is_some()&&next.pending.is_none();
        let mut ledger=self.accounting.clone();
        let mut closed=None;
        if accepted{
            if let Some(l)=&leg{
                closed=match ledger.apply(a,e.order.reduce_only,l){Ok(c)=>c,Err(_)=>return Ok(Outcome::Wait)};
            }
        }
        self.runtime.demo[i]=next;
        if r==Outcome::Reconciled&&self.runtime.demo[i].owned==0&&self.runtime.demo[i].pending.is_none(){self.runtime.wallet.release_reconciled_flat(a,0,false);}
        if self.runtime.demo[i]!=old{self.record(json!({"kind":"exchange_reconcile","asset":i,"outcome":format!("{r:?}"),"evidence":e,"accounting_leg":leg,"accounting_accepted":accepted,"closed_accounting":closed,"gst_verified":false,"funding_complete":false}))?;self.accounting=ledger;}
        if matches!(r,Outcome::PartialHalt|Outcome::IntegrityHalt){self.recovery[i]=false;}
        Ok(r)
    }
}
#[cfg(test)]mod tests{
    use super::*;use crate::{demo_order::{Product,DemoQuote},leadlag_execution::{Direction,Terminal},leadlag_paper::{Terms,Funding,Mark}};
    const T:u64=1_000_000_000;
    fn dir()->PathBuf{let p=std::env::temp_dir().join(format!("hft-store-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));fs::create_dir(&p).unwrap();#[cfg(unix)]fs::set_permissions(&p,fs::Permissions::from_mode(0o700)).unwrap();p}
    fn q(b:i64,a:i64,t:u64)->Quote{Quote{bid:b,ask:a,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:t,received_ns:t,sequence:t}}
    fn paper(t:u64)->PaperEvidence{PaperEvidence{terms:Some(Terms{at:t,taker_gst_ppm:590,maintenance_ppm:5000,initial_ppm:100000,max_notional_micro:1_000_000_000}),funding:Some(Funding{at:t,due:3600*T,interval:3600*T,rate_ppm:100}),mark:Some(Mark{at:t,price:50_000_000_000})}}
    fn ev(a:Asset,t:u64,owned:i32)->DemoEvidence{let (pid,p)=if a==Asset::Btc{(12,50_000_000_000)}else{(13,2_000_000_000)};DemoEvidence{product:Product{asset:a,id:pid,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590},quote:DemoQuote{quote:q(p,p+100_000,t),mark_micro:p,mark_at:t},account_verified:true,leverage_50x_verified:true,position_lots:owned,available_micro:100_000_000,snapshot_ns:t,protection_verified:owned!=0}}
    #[cfg(feature="testnet-execution")]
    #[test]fn confirmed_entry_can_exit_during_accounting_outage_and_restart(){
        use crate::demo_reconcile::{ExecutionProof,TerminalReceipt,OrderDiagnostics,FillReceipt};
        let a=Asset::Btc;let d=dir();let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        let t=10*T;let product=ev(a,t,0).product;
        let entry=Intent{id:"split-entry".into(),product_id:12,side:Direction::Buy,size:5,reduce_only:false,before:0};
        let p=product.prepare(&entry,ev(a,t,0).quote,t,100_000_000).unwrap();
        assert!(s.admit_local(a,p,100_000_000,t,t+MAX_AGE_NS).unwrap().is_some());
        let receipt=|i:&Intent,oid:u64|TerminalReceipt{order:OrderEvidence{id:i.id.clone(),product_id:i.product_id,side:i.side,size:i.size,filled:i.size,reduce_only:i.reduce_only,terminal:Terminal::Filled},exchange_order_id:oid,diagnostics:OrderDiagnostics::default()};
        let mut proof=ExecutionProof{receipt:receipt(&entry,77),actual_lots:0,observed_ns:t+1,zero_fills_verified:false};
        assert_eq!(s.confirm_execution(a,&proof,t/1000-1000,t+1).unwrap(),Outcome::Wait);
        assert!(s.runtime().demo[0].pending.is_some());
        proof.actual_lots=5;
        assert_eq!(s.confirm_execution(a,&proof,t/1000-1000,t+1).unwrap(),Outcome::Reconciled);
        assert_eq!(s.deferred_count(a),1);assert_eq!(s.runtime().demo[0].owned,5);
        drop(s);let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert_eq!(s.deferred_count(a),1);assert_eq!(s.runtime().demo[0].owned,5);
        let exit=Intent{id:"split-exit".into(),product_id:12,side:Direction::Sell,size:5,reduce_only:true,before:5};
        let t=t+1000;let p=product.prepare(&exit,ev(a,t,5).quote,t,100_000_000).unwrap();
        assert!(s.admit_local(a,p.clone(),100_000_000,t,t+MAX_AGE_NS).unwrap().is_some());
        assert!(s.admit_local(a,p,100_000_000,t,t+MAX_AGE_NS).unwrap().is_none());
        let proof=ExecutionProof{receipt:receipt(&exit,78),actual_lots:0,observed_ns:t+1,zero_fills_verified:false};
        assert_eq!(s.confirm_execution(a,&proof,t/1000-1000,t+1).unwrap(),Outcome::Reconciled);
        assert_eq!(s.runtime().demo[0].owned,0);assert_eq!(s.deferred_count(a),2);
        let new=Intent{id:"split-next".into(),..entry.clone()};
        let p=product.prepare(&new,ev(a,t,0).quote,t,100_000_000).unwrap();
        assert!(s.admit_local(a,p,100_000_000,t,t+MAX_AGE_NS).unwrap().is_none());
        drop(s);let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();assert_eq!(s.deferred_count(a),2);
        for (id,price) in [("f77",5_000_000_000_000),("f78",5_020_000_000_000)]{
            let pending=s.deferred_front(a).unwrap();
            let fills=[FillReceipt{id:id.into(),lots:5,price_e8:price,commission_e8:10_000_000,created_at:"mock".into()}];
            assert!(s.complete_deferred(a,&pending,&fills).unwrap());
            assert!(!s.complete_deferred(a,&pending,&fills).unwrap());
        }
        drop(s);let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert_eq!(s.deferred_count(a),0);assert!(s.flat_check_pending(a));assert_eq!(s.accounting_report()["assets"][0]["closed_receipt_pairs"],1);
        assert_eq!(s.accounting_report()["assets"][0]["gross_e8"],100_000_000);
        assert!(s.post_exit_flat_verified(a,t,t+1).unwrap());
        drop(s);let s=DurableRuntime::open(&d,42,[12,13]).unwrap();assert!(!s.flat_check_pending(a));
        drop(s);fs::remove_dir_all(d).unwrap();
    }
    #[cfg(feature="testnet-execution")]
    #[test]fn ram_admission_does_not_write_and_other_lane_commit_masks_volatile_state(){
        let d=dir();let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        s.start_ram_session(None).unwrap();
        let before=fs::read_dir(&d).unwrap().count();let seq=s.seq;
        let make=|a:Asset,id:&str|{
            let e=ev(a,T,0);let i=Intent{id:id.into(),product_id:e.product.id,side:Direction::Buy,size:5,reduce_only:false,before:0};
            e.product.prepare(&i,e.quote,T,SHARED_CAPITAL_MICRO).unwrap()
        };
        let btc=make(Asset::Btc,"ram-btc");let eth=make(Asset::Eth,"ram-eth");
        assert!(s.admit_local(Asset::Btc,btc.clone(),SHARED_CAPITAL_MICRO,T,T+MAX_AGE_NS).unwrap().is_some());
        assert!(s.admit_local(Asset::Btc,btc,SHARED_CAPITAL_MICRO,T,T+MAX_AGE_NS).unwrap().is_none());
        assert!(s.admit_local(Asset::Eth,eth,SHARED_CAPITAL_MICRO,T,T+MAX_AGE_NS).unwrap().is_some());
        assert_eq!(fs::read_dir(&d).unwrap().count(),before);assert_eq!(s.seq,seq);
        assert!(s.runtime.demo.iter().all(|l|l.pending.is_some()));
        s.persist_ram_admission(Asset::Eth).unwrap();
        s.journal_worker.as_ref().unwrap().flush().unwrap();
        assert!(s.pending_record_ready(Asset::Eth));assert!(!s.pending_record_ready(Asset::Btc));
        let persisted:Record=read(&d.join(filename(s.seq))).unwrap();
        assert!(persisted.state.demo[0].pending.is_none());assert_eq!(persisted.state.wallet.reserved_for(Asset::Btc),0);
        assert!(persisted.state.demo[1].pending.is_some());
        assert!(s.runtime.demo[0].pending.is_some());
        s.persist_ram_admission(Asset::Btc).unwrap();
        s.journal_worker.as_ref().unwrap().flush().unwrap();
        assert!(s.pending_record_ready(Asset::Btc));
        let persisted:Record=read(&d.join(filename(s.seq))).unwrap();
        assert!(persisted.state.demo.iter().all(|l|l.pending.is_some()));
        assert!(s.finish_ram_session().is_err());
        assert!(inspect_ram_fence(&d).is_err());drop(s);
        let inspected=inspect_ram_fence(&d).unwrap();
        assert_eq!(inspected.intent_ids.len(),2);assert_eq!(inspected.fence.products,[12,13]);drop(inspected);
        assert!(DurableRuntime::open(&d,42,[12,13]).is_err());
        fs::remove_dir_all(d).unwrap();
    }
    #[cfg(feature="testnet-execution")]
    #[test]fn ram_journal_disk_failure_retains_fence_and_stops_admissions(){
        let d=dir();let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();s.start_ram_session(None).unwrap();
        let a=Asset::Btc;let e=ev(a,T,0);
        let i=Intent{id:"worker-failure".into(),product_id:e.product.id,side:Direction::Buy,size:5,reduce_only:false,before:0};
        let p=e.product.prepare(&i,e.quote,T,SHARED_CAPITAL_MICRO).unwrap();
        assert!(s.admit_local(a,p,SHARED_CAPITAL_MICRO,T,T+MAX_AGE_NS).unwrap().is_some());
        // Occupy the target sequence with a conflicting file. The worker
        // must not overwrite it or release the startup recovery fence.
        fs::write(d.join(filename(s.seq+1)),b"conflict").unwrap();
        s.persist_ram_admission(a).unwrap();
        assert!(s.journal_worker.as_ref().unwrap().flush().is_err());
        assert!(s.poll_journal_health().is_err());assert!(!s.pending_record_ready(a));
        drop(s);assert!(d.join(RAM_SESSION_FENCE).exists());assert!(DurableRuntime::open(&d,42,[12,13]).is_err());
        fs::remove_dir_all(d).unwrap();
    }
    #[cfg(feature="testnet-execution")]
    #[test]fn ram_fence_releases_only_after_verified_flat_shutdown(){
        let d=dir();let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();s.start_ram_session(None).unwrap();
        assert!(s.finish_ram_session().is_err());
        for a in [Asset::Btc,Asset::Eth]{assert!(s.observe_recovery(a,0,true,T,T).unwrap());}
        s.finish_ram_session().unwrap();drop(s);
        assert!(DurableRuntime::open(&d,42,[12,13]).is_ok());fs::remove_dir_all(d).unwrap();
    }
    #[cfg(feature="testnet-execution")]
    #[test]fn dirty_ram_session_replays_completed_roundtrip_and_preserves_fence_until_verified(){
        use crate::demo_reconcile::{ExecutionProof,TerminalReceipt,OrderDiagnostics,FillReceipt};
        let d=dir();let a=Asset::Btc;
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();s.start_ram_session(None).unwrap();
        let fence:RamSessionFence=read(&d.join(RAM_SESSION_FENCE)).unwrap();
        let t=fence.started_ns+1;
        for (offset,side,before,reduce_only,oid,price) in [
            (0,Direction::Buy,0,false,77,5_000_000_000_000i64),
            (1_000_000,Direction::Sell,5,true,78,5_020_000_000_000i64)]{
            let now=t+offset;let e=ev(a,now,before);
            let i=Intent{id:format!("recovery-{}",oid),product_id:12,side,size:5,reduce_only,before};
            let p=e.product.prepare(&i,e.quote,now,SHARED_CAPITAL_MICRO).unwrap();
            assert!(s.admit_local(a,p,SHARED_CAPITAL_MICRO,now,now+MAX_AGE_NS).unwrap().is_some());
            s.persist_ram_admission(a).unwrap();
            let proof=ExecutionProof{receipt:TerminalReceipt{order:OrderEvidence{id:i.id.clone(),product_id:12,side,size:5,filled:5,reduce_only,terminal:Terminal::Filled},
                exchange_order_id:oid,diagnostics:OrderDiagnostics::default()},actual_lots:if reduce_only{0}else{5},observed_ns:now+1,zero_fills_verified:false};
            assert_eq!(s.confirm_execution(a,&proof,now/1000-1000,now+1).unwrap(),Outcome::Reconciled);
            let deferred=s.deferred_front(a).unwrap();
            let fill=FillReceipt{id:format!("fill-{}",oid),lots:5,price_e8:price,commission_e8:10_000_000,created_at:"mock".into()};
            assert!(s.complete_deferred(a,&deferred,&[fill]).unwrap());
            if reduce_only{assert!(s.post_exit_flat_verified(a,now,now+1).unwrap());}
        }
        // Simulated interrupted session: worker drains, but no clean shutdown.
        drop(s);assert!(d.join(RAM_SESSION_FENCE).exists());
        let inspected=inspect_ram_fence(&d).unwrap();
        let mut recovered=inspected.replay(&d).unwrap();
        assert_eq!(recovered.recovery_receipts(fence.started_ns).unwrap().len(),2);
        assert!(DurableRuntime::open(&d,42,[12,13]).is_err());
        assert!(recovered.clear_verified_recovery_fence(fence.started_ns,2,fence.started_ns+31*T).is_err());
        assert!(recovered.clear_verified_recovery_fence(fence.started_ns,3,fence.started_ns+29*T).is_err());
        assert!(d.join(RAM_SESSION_FENCE).exists());
        recovered.clear_verified_recovery_fence(fence.started_ns,3,fence.started_ns+31*T).unwrap();
        assert!(!d.join(RAM_SESSION_FENCE).exists());
        drop(recovered);let reopened=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert_eq!(reopened.accounting_report()["assets"][0]["closed_receipt_pairs"],1);
        assert_eq!(reopened.runtime.demo[0].owned,0);drop(reopened);fs::remove_dir_all(d).unwrap();
    }
    #[cfg(feature="testnet-execution")]
    #[test]fn dirty_empty_session_cannot_prove_no_unjournaled_post(){
        let d=dir();let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        s.start_ram_session(None).unwrap();let f:RamSessionFence=read(&d.join(RAM_SESSION_FENCE)).unwrap();
        drop(s);let mut s=inspect_ram_fence(&d).unwrap().replay(&d).unwrap();
        assert!(s.recovery_receipts(f.started_ns).unwrap().is_empty());
        assert!(s.clear_verified_recovery_fence(f.started_ns,3,f.started_ns+31*T).is_err());
        drop(s);assert!(d.join(RAM_SESSION_FENCE).exists());fs::remove_dir_all(d).unwrap();
    }
    #[test]fn simultaneous_lane_reservations_are_durable_and_bounded(){
        let d=dir();let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        for a in [Asset::Btc,Asset::Eth]{
            let p=if a==Asset::Btc{50_000_000_000}else{2_000_000_000};
            s.shared_signal(a,Some(q(p+150_000_000,p+151_000_000,T)),Some(q(p,p+100_000,T)),T).unwrap();
            assert!(s.observe_recovery(a,0,false,T,T).unwrap());
        }
        let btc=s.prepare_bounded(Asset::Btc,ev(Asset::Btc,T,0),T,"both-btc",T+MAX_AGE_NS,100).unwrap().unwrap();
        let eth=s.prepare_bounded(Asset::Eth,ev(Asset::Eth,T,0),T,"both-eth",T+MAX_AGE_NS,100).unwrap().unwrap();
        assert_eq!(s.runtime().wallet.reserved(),btc.reserve_micro+eth.reserve_micro);
        assert!(s.runtime().wallet.reserved()<=SHARED_CAPITAL_MICRO);
        drop(s);let s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert!(s.runtime().demo.iter().all(|l|l.pending.is_some()));
        assert!(!s.recovery_ready());drop(s);std::fs::remove_dir_all(d).unwrap();
    }
    fn open_signal(s:&mut DurableRuntime,t:u64){s.market(Asset::Btc,Venue::Delta,Some(q(50_000_000_000,50_001_000_000,t)),t,paper(t)).unwrap();s.market(Asset::Btc,Venue::Binance,Some(q(50_113_000_000,50_114_000_000,t)),t,paper(t)).unwrap();}
    #[test]fn unchanged_quotes_do_not_write_and_risk_transitions_do(){
        let d=dir();let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        let initial=s.seq;
        for t in T..T+1000{
            s.market(Asset::Btc,Venue::Delta,Some(q(50_000_000_000,50_001_000_000,t)),t,paper(t)).unwrap();
        }
        assert_eq!(s.seq,initial);
        let t=T+1001;open_signal(&mut s,t);
        assert_eq!(s.seq,initial+1);
        let mut p=paper(t+1);p.mark=Some(Mark{at:t+1,price:45_000_000_000});
        // A gap blocks the fill, but the pending risk exit must be durable.
        assert!(s.market(Asset::Btc,Venue::Delta,None,t+1,p).unwrap().is_none());
        assert_eq!(s.seq,initial+2);
        assert!(s.runtime().paper[0].position.as_ref().unwrap().pending_exit);
        drop(s);let s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert!(s.runtime().paper[0].position.as_ref().unwrap().pending_exit);
        drop(s);fs::remove_dir_all(d).unwrap();
    }
    #[test]fn clean_shutdown_explicitly_releases_owner_lock(){
        let d=dir();
        for _ in 0..32{
            let s=DurableRuntime::open(&d,42,[12,13]).unwrap();
            assert!(DurableRuntime::open(&d,42,[12,13]).is_err());
            // A duplicate file descriptor models a temporarily inherited
            // open description. Closing the owner alone is insufficient.
            let inherited=s._owner.try_clone().unwrap();
            drop(s);
            let next=DurableRuntime::open(&d,42,[12,13]).unwrap();
            drop(inherited);
            assert!(DurableRuntime::open(&d,42,[12,13]).is_err());
            drop(next);
        }
        fs::remove_dir_all(d).unwrap();
    }
    #[test]fn restart_keeps_pending_reserve_and_paper(){
        let d=dir();let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert!(DurableRuntime::open(&d,42,[12,13]).is_err());
        for a in [Asset::Btc,Asset::Eth]{assert!(s.verify_recovered_mock(a,ev(a,T,0),T).unwrap());}
        open_signal(&mut s,T);assert!(s.prepare_mock(Asset::Btc,ev(Asset::Btc,T,0),T,"entry").unwrap().is_some());
        let reserve=s.runtime().wallet.reserved();drop(s);
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();assert_eq!(s.runtime().wallet.reserved(),reserve);
        assert_eq!(s.runtime().paper[0].entries,1);assert!(s.runtime().paper[0].position.is_some());
        assert!(s.runtime().demo[0].pending.is_some());assert!(!s.recovery_ready());
        assert!(s.prepare_mock(Asset::Btc,ev(Asset::Btc,T,0),T,"new").unwrap().is_none());
        let o=OrderEvidence{id:"entry".into(),product_id:12,side:Direction::Buy,size:5,filled:5,reduce_only:false,terminal:Terminal::Filled};
        assert_eq!(s.reconcile_mock(Asset::Btc,ev(Asset::Btc,T,5),T,Some(&o)).unwrap(),Outcome::Reconciled);
        drop(s);let s=DurableRuntime::open(&d,42,[12,13]).unwrap();assert_eq!(s.runtime().demo[0].owned,5);assert_eq!(s.runtime().wallet.reserved(),reserve);drop(s);
        assert!(DurableRuntime::open(&d,43,[12,13]).is_err());fs::remove_dir_all(d).unwrap();
    }
    #[test]fn orphan_and_torn_record_fail_closed(){
        let d=dir();drop(DurableRuntime::open(&d,42,[12,13]).unwrap());
        fs::write(d.join("orphan.intent.json"),b"{}").unwrap();
        assert!(DurableRuntime::open(&d,42,[12,13]).is_err());fs::remove_file(d.join("orphan.intent.json")).unwrap();
        fs::write(d.join(filename(1)),b"{").unwrap();assert!(DurableRuntime::open(&d,42,[12,13]).is_err());fs::remove_dir_all(d).unwrap();
    }
    #[test]fn no_snapshot_no_admission_and_no_old_signals(){
        let d=dir();let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();open_signal(&mut s,T);
        assert!(s.prepare_mock(Asset::Btc,ev(Asset::Btc,T,0),T,"entry").unwrap().is_none());drop(s);
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        for a in [Asset::Btc,Asset::Eth]{s.verify_recovered_mock(a,ev(a,T,0),T).unwrap();}
        assert!(s.prepare_mock(Asset::Btc,ev(Asset::Btc,T,0),T,"entry").unwrap().is_none());drop(s);fs::remove_dir_all(d).unwrap();
    }
}
