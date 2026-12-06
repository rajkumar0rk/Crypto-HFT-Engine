//! Single research-backed candidate: causal cross-venue return/queue features,
//! fixed 1s holding horizon, fitted linear forecast, executable-price validation.
//! Inspired by Albers et al. (2022), not a reproduction of their full L2 model.
use crate::{Quote,Venue,rawpaper::{self,Decoded},status,SIZE_SCALE};
use serde::{Serialize,Deserialize};
use serde_json::{Value,json};
use std::{collections::{VecDeque,BTreeMap},fs::{self,File},io::{BufRead,BufReader,BufWriter,Read,Write},path::{Path,PathBuf},process::{Command,Stdio}};
type R<T>=Result<T,Box<dyn std::error::Error>>;
const N:usize=7;
const MS:u64=1_000_000;
const SEC:u64=1000*MS;
const DAY:u64=86400*SEC;
const LOOKBACK:u64=500*MS;
const SAMPLE:u64=500*MS;
const LATENCY:u64=100*MS;
const TIMEOUT:u64=500*MS;
const HOLD:u64=SEC;
const FEE:f64=0.00059; // per taker side including GST
const SLIP:f64=0.00005; // per side
const BUFFER_BPS:f64=1.0;
const VERSION:u32=1;
const NAME:&str="cross-impact-ols-1s";
#[derive(Clone,Default,Serialize,Deserialize)]
struct Features{
    history:[VecDeque<Quote>;3],
    last_sample:Option<u64>,
}
impl Features{
    fn clear(&mut self){for h in &mut self.history{h.clear();}self.last_sample=None;}
    fn update(&mut self,v:Venue,q:Quote)->bool{
        let h=&mut self.history[v as usize];
        if h.back().is_some_and(|p|q.received_ns<p.received_ns||q.exchange_ns<p.exchange_ns||(p.sequence!=0&&q.sequence!=0&&q.sequence<p.sequence)){self.clear();return false;}
        // Keep a bounded causal series. Preserve a representative last observation in each 50ms bucket.
        if h.back().is_some_and(|p|p.received_ns/(50*MS)==q.received_ns/(50*MS)){h.pop_back();}
        h.push_back(q);
        while h.front().is_some_and(|p|q.received_ns.saturating_sub(p.received_ns)>2*SEC){h.pop_front();}
        true
    }
    fn sample(&mut self,at:u64)->Option<[f64;N]>{
        if self.last_sample.is_some_and(|p|at.saturating_sub(p)<SAMPLE){return None;}
        let mut x=[1.0;N];let target=at.checked_sub(LOOKBACK)?;
        for (i,h) in self.history.iter().enumerate(){
            let q=h.back()?;
            if at.checked_sub(q.received_ns)?>300*MS{return None;}
            let prev=h.iter().rev().find(|p|p.received_ns<=target)?;
            if target-prev.received_ns>300*MS{return None;}
            x[1+i]=(q.mid() as f64/prev.mid() as f64-1.0)*10000.0;
            x[4+i]=10.0*(q.bid_size as f64-q.ask_size as f64)/(q.bid_size as f64+q.ask_size as f64);
        }
        self.last_sample=Some(at);
        x.iter().all(|v|v.is_finite()).then_some(x)
    }
}
#[derive(Clone,Serialize,Deserialize)]
struct Trial{start:u64,x:[f64;N],signal:Quote,entry:Option<Quote>}
#[derive(Clone,Serialize,Deserialize)]
struct Row{trial:Trial,end:u64,exit:Option<Quote>,reason:String}
impl Trial{
    fn new(at:u64,x:[f64;N],q:Quote)->Self{Self{start:at,x,signal:q,entry:None}}
    fn finish(&self,at:u64,exit:Option<Quote>,reason:&str)->Row{Row{trial:self.clone(),end:at,exit,reason:reason.to_owned()}}
    fn advance(&mut self,q:Quote)->Option<Row>{
        let at=q.received_ns;
        if let Some(e)=self.entry{
            let ready=e.received_ns.saturating_add(HOLD+LATENCY);
            if at<ready{return None;}
            if at>ready.saturating_add(TIMEOUT){return Some(self.finish(at,None,"exit_timeout"));}
            // One contract must fit on either side, making the same sample valid for either direction.
            if q.bid_size<SIZE_SCALE||q.ask_size<SIZE_SCALE{return None;}
            if e.received_ns/(8*3600*SEC)!=at/(8*3600*SEC){return Some(self.finish(at,None,"funding_boundary_unknown"));}
            return Some(self.finish(at,Some(q),"closed"));
        }
        if at>self.start.saturating_add(TIMEOUT){return Some(self.finish(at,None,"entry_timeout"));}
        if at>=self.start.saturating_add(LATENCY)&&q.bid_size>=SIZE_SCALE&&q.ask_size>=SIZE_SCALE{self.entry=Some(q);}
        None
    }
}
impl Row{
    fn label(&self)->Option<f64>{Some((self.exit?.mid()as f64/self.trial.entry?.mid()as f64-1.0)*10000.0)}
    fn pnl(&self,side:i8,promo:bool,slip:f64)->Option<(f64,f64,f64)>{
        let e=self.trial.entry?;let x=self.exit?;
        let (buy,sell)=if side>0{(e.ask as f64*(1.0+slip),x.bid as f64*(1.0-slip))}else{(x.ask as f64*(1.0+slip),e.bid as f64*(1.0-slip))};
        let gross=(sell-buy)*1e-9; // fixed micro USD * 0.001 BTC
        let open=if side>0{buy}else{sell};let close=if side>0{sell}else{buy};
        let fee=(open*FEE+close*if promo{0.0}else{FEE})*1e-9;
        Some((gross-fee,fee,gross))
    }
}
fn predict(b:&[f64;N],x:&[f64;N])->f64{b.iter().zip(x).map(|(b,x)|b*x).sum()}
fn side(b:&[f64;N],t:&Trial,promo:bool)->i8{
    let f=predict(b,&t.x);
    let spread=(t.signal.ask-t.signal.bid)as f64/t.signal.mid()as f64*10000.0;
    let threshold=spread+(if promo{FEE}else{2.0*FEE})*10000.0+2.0*SLIP*10000.0+BUFFER_BPS;
    if f>threshold{1}else if f< -threshold{-1}else{0}
}
#[derive(Clone,Default,Serialize,Deserialize)]
struct Metrics{
    signals:u64,trades:u64,wins:u64,rejected:u64,unresolved:u64,net:f64,fees:f64,gross:f64,stress:f64,peak:f64,max_dd:f64,busy_until:u64,
    days:BTreeMap<u64,Day>,
}
#[derive(Clone,Default,Serialize,Deserialize)]
struct Day{samples:u64,first:u64,last:u64,trades:u64,net:f64,stress:f64}
impl Metrics{
    fn observe(&mut self,r:&Row){
        let d=self.days.entry(r.trial.start/DAY).or_default();
        if d.samples==0{d.first=r.trial.start;}d.last=r.trial.start;d.samples+=1;
    }
    fn record(&mut self,r:&Row,side:i8,promo:bool){
        if side==0||r.trial.start<=self.busy_until{return;}
        self.signals+=1;self.busy_until=r.end;
        if let Some((net,fee,gross))=r.pnl(side,promo,SLIP){
            let stress=r.pnl(side,promo,SLIP*2.0).unwrap().0;
            self.trades+=1;self.wins+=u64::from(net>0.0);self.net+=net;self.fees+=fee;self.gross+=gross;self.stress+=stress;
            self.peak=self.peak.max(self.net);self.max_dd=self.max_dd.max(self.peak-self.net);
            let d=self.days.entry(r.trial.start/DAY).or_default();d.trades+=1;d.net+=net;d.stress+=stress;
        }else if r.trial.entry.is_some(){self.unresolved+=1;}else{self.rejected+=1;}
    }
    fn valid_days(&self)->usize{self.days.values().filter(|d|d.last.saturating_sub(d.first)>=6*3600*SEC&&d.trades>0&&d.net>0.0&&d.stress>0.0).count()}
    fn passes(&self)->bool{self.trades>=100&&self.unresolved==0&&self.net>0.0&&self.stress>0.0&&self.max_dd<10.0&&self.valid_days()>=3&&self.days.values().filter(|d|d.trades>0).all(|d|d.net>0.0&&d.stress>0.0)}
}
#[derive(Clone,Serialize,Deserialize)]
pub struct Model{version:u32,coefficients:[f64;N],first:u64,split:u64,last:u64,train_samples:u64,train_days:u64,normal:Metrics,approved:bool}
impl Model{
    fn valid(&self)->bool{self.version==VERSION&&self.approved&&self.coefficients.iter().all(|x|x.is_finite())&&self.first<self.split&&self.split<self.last&&self.last-self.first>=7*DAY&&self.train_samples>=10000&&self.train_days>=3&&self.normal.passes()}
}
pub fn load_model(path:&Path)->R<Model>{
    let m:Model=serde_json::from_reader(File::open(path)?)?;
    if !m.valid(){return Err("cross-impact model has not passed frozen validation gate".into());}
    Ok(m)
}
#[derive(Default,Serialize,Deserialize)]
pub struct Live{features:Features,model:Option<Model>,trial:Option<(Trial,i8)>,metrics:Metrics,halted:bool}
impl Live{
    pub fn install(&mut self,m:Model)->R<()>{
        if !m.valid(){return Err("invalid model".into());}
        if let Some(old)=&self.model{if old.last!=m.last{return Err("model replacement requires explicit migration".into());}return Ok(());}
        self.model=Some(m);Ok(())
    }
    pub fn enabled(&self)->bool{self.model.is_some()&&!self.halted}
    pub fn apply(&mut self,anchor:u64,at:u64,d:&Decoded)->R<()>{
        if self.model.is_none(){return Ok(());}
        let utc=anchor.checked_add(at).ok_or("candidate clock overflow")?;
        if matches!(d,Decoded::Gap(_)){
            self.features.clear();
            if let Some((t,s))=self.trial.take(){let r=t.finish(utc,None,"feed_gap");self.metrics.record(&r,s,false);if t.entry.is_some(){self.halted=true;}}
            return Ok(());
        }
        let Decoded::Quote(v,q)=d else{return Ok(());};
        let q=Quote{received_ns:utc,..*q};
        if !self.features.update(*v,q){
            if let Some((t,s))=self.trial.take(){let r=t.finish(utc,None,"quote_regression");self.metrics.record(&r,s,false);if t.entry.is_some(){self.halted=true;}}return Ok(());
        }
        if *v!=Venue::Delta{return Ok(());}
        if let Some((t,s))=&mut self.trial{
            if let Some(r)=t.advance(q){
                self.metrics.observe(&r);self.metrics.record(&r,*s,false);
                self.trial=None;
                if self.metrics.unresolved>0||self.metrics.max_dd>=10.0||self.metrics.net<= -10.0{self.halted=true;}
            }
        }
        let Some(x)=self.features.sample(utc)else{return Ok(());};
        let m=self.model.as_ref().unwrap();
        if self.halted||self.trial.is_some()||utc<=self.metrics.busy_until||utc<=m.last{return Ok(());}
        let t=Trial::new(utc,x,q);let s=side(&m.coefficients,&t,false);
        if s!=0{self.trial=Some((t,s));}
        Ok(())
    }
    pub fn report(&self)->Value{
        json!({"strategy":NAME,"mode":if self.model.is_some(){"taker"}else{"validation-pending"},"state":if self.halted{"halted"}else if self.model.is_some(){"paper-enabled"}else{"awaiting-validation"},"entries":self.metrics.trades+u64::from(self.trial.as_ref().is_some_and(|(t,_)|t.entry.is_some()))+self.metrics.unresolved,"closed":self.metrics.trades,"wins":self.metrics.wins,"net_micro":(self.metrics.net*1e6).round().to_string(),"fees_micro":(self.metrics.fees*1e6).round().to_string(),"funding_micro":"0","missing_funding_events":null,"unresolved_trades":self.metrics.unresolved,"halted":self.halted,"unresolved":self.trial.is_some()||self.metrics.unresolved>0,"capital_micro":100000000,"validation_passed":self.model.is_some()})
    }
}
struct Samples{features:Features,pending:VecDeque<Trial>,out:BufWriter<File>,first:u64,last:u64,rows:u64}
impl Samples{
    fn emit(&mut self,r:Row)->R<()>{
        if self.rows==0{self.first=r.trial.start;}else{self.first=self.first.min(r.trial.start);}self.last=self.last.max(r.trial.start);self.rows+=1;
        serde_json::to_writer(&mut self.out,&r)?;self.out.write_all(b"\n")?;Ok(())
    }
    fn gap(&mut self,at:u64)->R<()>{
        self.features.clear();
        while let Some(t)=self.pending.pop_front(){self.emit(t.finish(at,None,"feed_gap"))?;}
        Ok(())
    }
    fn apply(&mut self,at:u64,d:Decoded)->R<()>{
        if matches!(d,Decoded::Gap(_)){return self.gap(at);}
        let Decoded::Quote(v,q)=d else{return Ok(());};let q=Quote{received_ns:at,..q};
        if !self.features.update(v,q){return self.gap(at);}
        if v!=Venue::Delta{return Ok(());}
        let mut done=Vec::new();
        for (i,t) in self.pending.iter_mut().enumerate(){if let Some(r)=t.advance(q){done.push((i,r));}}
        // Rows must be emitted in signal order. Later trials can finish before an earlier
        // trial only on missed entries; preserve chronological order during the read stage.
        for (i,_) in done.iter().rev(){self.pending.remove(*i);}
        for (_,r) in done{self.emit(r)?;}
        if let Some(x)=self.features.sample(at){self.pending.push_back(Trial::new(at,x,q));}
        Ok(())
    }
}
fn segments(data:&Path)->R<Vec<(String,u64,PathBuf)>>{
    let mut out=Vec::new();
    for r in fs::read_dir(data.join("live"))?{
        let r=r?;if !r.path().is_dir(){continue;}let name=r.file_name().to_string_lossy().into_owned();
        if !name.starts_with("live-"){continue;}
        for s in fs::read_dir(r.path())?{
            let s=s?;let p=s.path();
            if p.extension().and_then(|s|s.to_str())!=Some("done"){continue;}
            let Some(i)=p.file_stem().and_then(|s|s.to_str()).and_then(|s|s.parse().ok())else{continue;};
            if p.join("raw.ticks.gz").is_file()&&p.join("raw.sha256").is_file(){out.push((name.clone(),i,p));}
        }
    }
    out.sort_by(|a,b|(&a.0,a.1).cmp(&(&b.0,b.1)));Ok(out)
}
fn relevant(source:u8,bytes:&[u8])->bool{
    if bytes.is_empty(){return true;}
    let pattern:&[u8]=match source{0=>b"\"ob_l1\"",1=>b"bookTicker",3=>b"orderbook.1.BTCUSDT",_=>return false};
    bytes.windows(pattern.len()).any(|x|x==pattern)
}
fn extract(data:&Path,tmp:&Path)->R<(u64,u64,u64,usize,u64)>{
    let files=segments(data)?;if files.is_empty(){return Err("no verified completed live journals".into());}
    let mut s=Samples{features:Features::default(),pending:VecDeque::new(),out:BufWriter::new(File::create(tmp)?),first:0,last:0,rows:0};
    let mut prior:Option<(String,u64)>=None;let mut last=0;let mut frames=0;
    for (run,i,p) in &files{
        if prior.as_ref().is_some_and(|(r,j)|r!=run||j+1!=*i){s.gap(last)?;}
        prior=Some((run.clone(),*i));
        let f=File::open(p.join("raw.ticks.gz"))?;
        let mut child=Command::new("gzip").arg("-dc").stdin(Stdio::from(f)).stdout(Stdio::piped()).spawn()?;
        let mut r=BufReader::with_capacity(256*1024,child.stdout.take().ok_or("gzip stdout missing")?);
        let mut head=[0u8;16];r.read_exact(&mut head)?;
        if &head[..8]!=b"HFTRAW01"{return Err("invalid journal".into());}
        let anchor=u64::from_le_bytes(head[8..].try_into()?);
        let mut bytes=Vec::new();
        loop{
            let mut h=[0u8;13];if r.read(&mut h[..1])?==0{break;}r.read_exact(&mut h[1..])?;
            let source=h[0];let at=anchor.checked_add(u64::from_le_bytes(h[1..9].try_into()?)).ok_or("UTC overflow")?;
            let len=u32::from_le_bytes(h[9..].try_into()?)as usize;
            if source>3||len>512*1024||at<last{return Err("invalid or unordered raw journal".into());}
            bytes.resize(len,0);r.read_exact(&mut bytes)?;last=at;frames+=1;
            if relevant(source,&bytes){s.apply(at,rawpaper::decode(source,at,&bytes)?)?;}
        }
        drop(r);if !child.wait()?.success(){return Err("gzip invalid".into());}
    }
    s.gap(last)?;s.out.flush()?;
    if s.rows==0{return Err("no valid three-venue samples".into());}
    Ok((s.first,s.last,s.rows,files.len(),frames))
}
fn solve(mut a:[[f64;N];N],mut b:[f64;N])->Option<[f64;N]>{
    for i in 0..N{
        // Small predeclared numerical ridge on non-intercept coefficients only.
        if i>0{a[i][i]+=1e-6*a[0][0].max(1.0);}
    }
    for i in 0..N{
        let k=(i..N).max_by(|x,y|a[*x][i].abs().total_cmp(&a[*y][i].abs()))?;
        if a[k][i].abs()<1e-12{return None;}a.swap(i,k);b.swap(i,k);
        let d=a[i][i];for j in i..N{a[i][j]/=d;}b[i]/=d;
        for k in 0..N{if k==i{continue;}let m=a[k][i];for j in i..N{a[k][j]-=m*a[i][j];}b[k]-=m*b[i];}
    }
    b.iter().all(|x|x.is_finite()).then_some(b)
}
// Rows are emitted with bounded delay. Sort only a small rolling window; memory stays bounded.
fn rows(path:&Path,mut f:impl FnMut(Row)->R<()>)->R<()>{
    let mut pending:Vec<Row>=Vec::new();let mut watermark=0;
    for l in BufReader::new(File::open(path)?).lines(){
        let r:Row=serde_json::from_str(&l?)?;watermark=watermark.max(r.end);pending.push(r);
        pending.sort_by_key(|r|r.trial.start);
        while pending.first().is_some_and(|r|r.trial.start.saturating_add(4*SEC)<watermark){f(pending.remove(0))?;}
    }
    pending.sort_by_key(|r|r.trial.start);for r in pending{f(r)?;}Ok(())
}
pub fn research(data:&Path,output:&Path)->R<()>{
    let tmp=output.with_extension(format!("samples-{}.tmp",std::process::id()));
    let result=(||->R<()>{
        let (first,last,n,files,frames)=extract(data,&tmp)?;
        if last<=first{return Err("insufficient time span".into());}
        let split=first+(last-first)*3/5;
        let mut a=[[0.0;N];N];let mut b=[0.0;N];let mut train=0;
        let mut training_days:BTreeMap<u64,(u64,u64)>=BTreeMap::new();
        rows(&tmp,|r|{
            if r.end>=split{return Ok(());}
            if let Some(y)=r.label(){
                train+=1;let day=training_days.entry(r.trial.start/DAY).or_insert((r.trial.start,r.trial.start));day.1=r.trial.start;
                for i in 0..N{b[i]+=r.trial.x[i]*y;for j in 0..N{a[i][j]+=r.trial.x[i]*r.trial.x[j];}}
            }Ok(())
        })?;
        let coeff=solve(a,b).ok_or("training matrix not identifiable")?;
        let mut normal=Metrics::default();let mut promo=Metrics::default();let mut sse=0.0;let mut sy=0.0;let mut sy2=0.0;let mut valid=0;
        rows(&tmp,|r|{
            if r.trial.start<split{return Ok(());}
            if let Some(y)=r.label(){let e=y-predict(&coeff,&r.trial.x);sse+=e*e;sy+=y;sy2+=y*y;valid+=1;}
            normal.observe(&r);promo.observe(&r);
            normal.record(&r,side(&coeff,&r.trial,false),false);promo.record(&r,side(&coeff,&r.trial,true),true);
            Ok(())
        })?;
        let train_days=training_days.values().filter(|(a,b)|b-a>=6*3600*SEC).count()as u64;
        let mut m=Model{version:VERSION,coefficients:coeff,first,split,last,train_samples:train,train_days,normal,approved:false};
        m.approved=last-first>=7*DAY&&train>=10000&&train_days>=3&&m.normal.passes();
        let denom=if valid>0{sy2-sy*sy/valid as f64}else{0.0};
        let report=json!({"strategy":NAME,"research_source":"https://doi.org/10.1080/1350486X.2022.2080083","method":"chronological 60/40 train/holdout; one frozen model, no parameter search","coverage_seconds":(last-first)/SEC,"segments":files,"raw_frames":frames,"samples":n,"test_labels":valid,"test_r2":if denom>0.0{Some(1.0-sse/denom)}else{None},"model":m,"scalper_offer_sensitivity":promo,"activation":"manual validated model only","minimum_gate":{"span_days":7,"training_days_with_6h":3,"holdout_profitable_days_with_6h":3,"closed_trades":100,"positive_normal_fee_and_double_slippage":true,"unresolved_trades":0},"limitations":["L1 feature adaptation, not full L2 paper replication","public data only; simulated fills","funding-boundary exposures flagged incomplete","Scalper Offer is conditional and not required for approval"]});
        status::durable_write(output,serde_json::to_string_pretty(&report)?.as_bytes())?;
        println!("CROSSIMPACT_RESEARCH {}",serde_json::to_string(&report)?);
        Ok(())
    })();
    let _=fs::remove_file(tmp);result
}
#[cfg(test)]mod tests{
    use super::*;
    fn q(at:u64,mid:i64)->Quote{Quote{bid:mid-100000,ask:mid+100000,bid_size:2*SIZE_SCALE,ask_size:2*SIZE_SCALE,exchange_ns:at,received_ns:at,sequence:0}}
    #[test]fn filters_all_three_l1_streams(){
        assert!(relevant(0,br#"{"type":"ob_l1"}"#));
        assert!(relevant(1,br#"{"e":"bookTicker"}"#));
        assert!(relevant(3,br#"{"topic":"orderbook.1.BTCUSDT"}"#));
        assert!(relevant(2,b""));assert!(!relevant(3,br#"{"topic":"orderbook.50.BTCUSDT"}"#));
    }
    #[test]fn trial_has_delayed_fill_and_exit(){
        let mut t=Trial::new(SEC,[1.0;N],q(SEC,50_000_000_000));
        assert!(t.advance(q(SEC+99*MS,50_000_000_000)).is_none());assert!(t.entry.is_none());
        assert!(t.advance(q(SEC+100*MS,50_000_000_000)).is_none());assert!(t.entry.is_some());
        assert!(t.advance(q(2*SEC+199*MS,50_000_000_000)).is_none());
        let r=t.advance(q(2*SEC+200*MS,50_100_000_000)).unwrap();
        assert!(r.pnl(1,false,SLIP).unwrap().0>0.0);assert!(r.pnl(-1,false,SLIP).unwrap().0<0.0);
    }
    #[test]fn no_approval_without_real_holdout(){let m=Model{version:VERSION,coefficients:[0.0;N],first:1,split:2,last:3,train_samples:100000,train_days:4,normal:Metrics::default(),approved:true};assert!(!m.valid());}
    #[test]fn price_forecast_must_cover_cost(){let t=Trial::new(SEC,[1.0;N],q(SEC,50_000_000_000));let mut b=[0.0;N];b[0]=5.0;assert_eq!(side(&b,&t,false),0);b[0]=20.0;assert_eq!(side(&b,&t,false),1);}
}
