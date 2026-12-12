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
const MIN_PAPER_TRADES:u64=20;
fn paper_evidence(train:u64,labels:u64,m:&Metrics)->bool{train>=200&&labels>=100&&m.trades>=MIN_PAPER_TRADES&&m.unresolved==0&&m.net>0.0&&m.stress>0.0&&m.max_dd<10.0}
const NAME:&str="cross-impact-ols-1s";
#[derive(Clone,Copy,Debug,Default,PartialEq,Eq,Serialize,Deserialize)]
pub enum Kind{#[default] CrossImpact,OrderFlow,TradeFlow,MultiDepth,Spread,Sweep,Vacuum,Momentum,Reversion,Breakout}
impl Kind{
    pub const ALL:[Self;10]=[Self::CrossImpact,Self::OrderFlow,Self::TradeFlow,Self::MultiDepth,Self::Spread,Self::Sweep,Self::Vacuum,Self::Momentum,Self::Reversion,Self::Breakout];
    pub fn parse(s:&str)->Option<Self>{match s{"cross-impact"=>Some(Self::CrossImpact),"order-flow"=>Some(Self::OrderFlow),"trade-flow"=>Some(Self::TradeFlow),"multi-depth"=>Some(Self::MultiDepth),"spread-reversion"=>Some(Self::Spread),"sweep-reversal"=>Some(Self::Sweep),"vacuum-breakout"=>Some(Self::Vacuum),"momentum-continuation"=>Some(Self::Momentum),"mean-reversion"=>Some(Self::Reversion),"volatility-breakout"=>Some(Self::Breakout),_=>None}}
    pub fn name(self)->&'static str{match self{Self::CrossImpact=>NAME,Self::OrderFlow=>"aggregated-ofi-15s",Self::TradeFlow=>"signed-trade-flow-60s",Self::MultiDepth=>"multi-level-ofi-30s",Self::Spread=>"statistical-spread-60s",Self::Sweep=>"liquidity-sweep-reversal-60s",Self::Vacuum=>"liquidity-vacuum-30s",Self::Momentum=>"momentum-continuation-300s",Self::Reversion=>"mean-reversion-300s",Self::Breakout=>"volatility-breakout-300s"}}
    pub fn slug(self)->&'static str{match self{Self::CrossImpact=>"cross-impact",Self::OrderFlow=>"order-flow",Self::TradeFlow=>"trade-flow",Self::MultiDepth=>"multi-depth",Self::Spread=>"spread-reversion",Self::Sweep=>"sweep-reversal",Self::Vacuum=>"vacuum-breakout",Self::Momentum=>"momentum-continuation",Self::Reversion=>"mean-reversion",Self::Breakout=>"volatility-breakout"}}
    fn hold(self)->u64{match self{Self::CrossImpact=>HOLD,Self::OrderFlow=>15*SEC,Self::TradeFlow=>60*SEC,Self::MultiDepth=>30*SEC,Self::Spread=>60*SEC,Self::Sweep=>60*SEC,Self::Vacuum=>30*SEC,Self::Momentum=>300*SEC,Self::Reversion=>300*SEC,Self::Breakout=>300*SEC}}
    fn window(self)->u64{match self{Self::CrossImpact=>LOOKBACK,Self::OrderFlow=>5*SEC,Self::TradeFlow=>60*SEC,Self::MultiDepth=>10*SEC,Self::Spread=>60*SEC,Self::Sweep=>60*SEC,Self::Vacuum=>15*SEC,Self::Momentum=>300*SEC,Self::Reversion=>300*SEC,Self::Breakout=>300*SEC}}
    fn sample(self)->u64{match self{Self::CrossImpact=>SAMPLE,Self::OrderFlow=>SEC,Self::TradeFlow=>5*SEC,Self::MultiDepth=>2*SEC,Self::Spread=>5*SEC,Self::Sweep=>5*SEC,Self::Vacuum=>2*SEC,Self::Momentum=>5*SEC,Self::Reversion=>5*SEC,Self::Breakout=>5*SEC}}
    fn bucket(self)->u64{match self{Self::CrossImpact=>50*MS,Self::OrderFlow=>100*MS,Self::TradeFlow=>250*MS,Self::MultiDepth=>250*MS,Self::Spread=>250*MS,Self::Sweep=>250*MS,Self::Vacuum=>250*MS,Self::Momentum=>500*MS,Self::Reversion=>500*MS,Self::Breakout=>500*MS}}
    pub fn needs_depth(self)->bool{matches!(self,Self::MultiDepth|Self::Sweep|Self::Vacuum)}
    fn needs_trades(self)->bool{matches!(self,Self::TradeFlow|Self::Sweep)}
    fn source(self)->&'static str{match self{Self::CrossImpact=>"https://doi.org/10.1080/1350486X.2022.2080083",Self::OrderFlow=>"https://academic.oup.com/jfec/article-abstract/12/1/47/816163",Self::TradeFlow=>"https://link.springer.com/article/10.1007/s42521-023-00095-9",Self::MultiDepth=>"https://arxiv.org/abs/1907.06230",Self::Spread=>"https://mitsloan.mit.edu/cfi/trading-and-arbitrage-cryptocurrency-markets",Self::Sweep=>"https://arxiv.org/abs/1907.06230",Self::Vacuum=>"https://arxiv.org/abs/1907.06230",Self::Momentum=>"https://doi.org/10.1111/fire.12290",Self::Reversion=>"https://www.sciencedirect.com/science/article/pii/S1062940822000833",Self::Breakout=>"https://www.sciencedirect.com/science/article/pii/S1544612319300315"}}
}
fn default_hold()->u64{HOLD}
mod dislocation;
#[cfg(feature="testnet-execution")]
mod replay_audit;
#[cfg(feature="testnet-execution")]
mod latency_grid;
#[cfg(feature="testnet-execution")]
mod independent;
#[cfg(feature="testnet-execution")]
mod adaptive_replay;
mod forward;
pub(crate) use forward::Forward;
#[derive(Clone,Default,Serialize,Deserialize)]
struct Features{
    history:[VecDeque<Quote>;3],
    last_sample:Option<u64>,
    #[serde(default)] kind:Kind,
    #[serde(default)] ofi:VecDeque<(u64,f64,f64,u64)>,
    #[serde(default)] trades:VecDeque<(u64,f64,f64)>,
    #[serde(default)] depth_last:Option<(u64,crate::depth::Levels)>,
    #[serde(default)] depth_flow:VecDeque<(u64,[f64;5])>,
    #[serde(default)] depth_history:VecDeque<(u64,f64,f64)>,
    #[serde(default)] fx:Option<(u64,i64)>,
}
impl Features{
    fn clear(&mut self){for h in &mut self.history{h.clear();}self.ofi.clear();self.trades.clear();self.depth_last=None;self.depth_flow.clear();self.depth_history.clear();self.fx=None;self.last_sample=None;}
    fn trade(&mut self,at:u64,t:&crate::maker::Trade){
        if !self.kind.needs_trades()||t.size<=0{return;}
        let bucket=at/SEC*SEC;let volume=t.size as f64;let signed=if t.aggressor==crate::Side::Long{volume}else{-volume};
        if let Some(b)=self.trades.back_mut().filter(|b|b.0==bucket){b.1+=signed;b.2+=volume;}else{self.trades.push_back((bucket,signed,volume));}
        while self.trades.front().is_some_and(|b|at.saturating_sub(b.0)>62*SEC){self.trades.pop_front();}
    }
    fn depth(&mut self,at:u64,level:Option<crate::depth::Levels>){
        if !self.kind.needs_depth(){return;}
        let Some(l)=level else{self.depth_last=None;self.depth_flow.clear();self.depth_history.clear();return;};
        let (bid,ask)=l.totals();
        if let Some((prev_at,prev))=&self.depth_last{
            if at.saturating_sub(*prev_at)>SEC{self.depth_flow.clear();self.depth_history.clear();}
            else {
                let flow=l.ofi(prev);
                let bucket=at/(100*MS)*(100*MS);
                if let Some(b)=self.depth_flow.back_mut().filter(|b|b.0==bucket){for i in 0..5{b.1[i]+=flow[i];}}
                else{self.depth_flow.push_back((bucket,flow));}
            }
        }
        self.depth_last=Some((at,l));
        let bucket=at/(250*MS)*(250*MS);
        if self.depth_history.back().is_some_and(|b|b.0==bucket){self.depth_history.pop_back();}
        self.depth_history.push_back((bucket,bid,ask));
        while self.depth_history.front().is_some_and(|b|at.saturating_sub(b.0)>62*SEC){self.depth_history.pop_front();}
        while self.depth_flow.front().is_some_and(|b|at.saturating_sub(b.0)>12*SEC){self.depth_flow.pop_front();}
    }
    fn update(&mut self,v:Venue,q:Quote)->bool{
        let kind=self.kind;
        let h=&mut self.history[v as usize];
        if h.back().is_some_and(|p|q.received_ns<p.received_ns||q.exchange_ns<p.exchange_ns||(p.sequence!=0&&q.sequence!=0&&q.sequence<p.sequence)){self.clear();return false;}
        // Cont-Kukanov-Stoikov event OFI, aggregated over five seconds, normalized by depth.
        if kind==Kind::OrderFlow&&v==Venue::Delta{
            if let Some(p)=h.back(){
                let e=if q.bid>p.bid{q.bid_size as f64}else if q.bid==p.bid{(q.bid_size-p.bid_size) as f64}else{-(p.bid_size as f64)};
                let a=if q.ask<p.ask{q.ask_size as f64}else if q.ask==p.ask{(q.ask_size-p.ask_size) as f64}else{-(p.ask_size as f64)};
                let depth=(q.bid_size as f64+q.ask_size as f64)/2.0;
                let bucket=q.received_ns/(100*MS)*(100*MS);
                if let Some(b)=self.ofi.back_mut().filter(|b|b.0==bucket){b.1+=e-a;b.2+=depth;b.3+=1;}else{self.ofi.push_back((bucket,e-a,depth,1));}
            }
            while self.ofi.front().is_some_and(|b|q.received_ns.saturating_sub(b.0)>6*SEC){self.ofi.pop_front();}
        }
        if h.back().is_some_and(|p|p.received_ns/kind.bucket()==q.received_ns/kind.bucket()){h.pop_back();}
        h.push_back(q);
        while h.front().is_some_and(|p|q.received_ns.saturating_sub(p.received_ns)>kind.window()+2*SEC){h.pop_front();}
        true
    }
    fn range(&self,target:u64)->Option<(f64,f64,f64,f64)>{
        let h=&self.history[0];let current=h.back()?;
        let (mut low,mut high,mut sum,mut ss,mut n,mut prev)=(f64::INFINITY,0.0f64,0.0,0.0,0u64,None::<f64>);
        // Exclude the current quote from range/volatility computation.
        for p in h.iter().filter(|p|p.received_ns>=target&&p.received_ns<current.received_ns){
            let m=p.mid() as f64;low=low.min(m);high=high.max(m);sum+=m;n+=1;
            if let Some(v)=prev{ss+=((m/v-1.0)*10000.0).powi(2);}prev=Some(m);
        }
        if n<3{return None;}Some((low,high,sum/n as f64,ss.sqrt()))
    }
    fn sample(&mut self,at:u64)->Option<[f64;N]>{
        if self.last_sample.is_some_and(|p|at.saturating_sub(p)<self.kind.sample()){return None;}
        let mut x=[1.0;N];let target=at.checked_sub(self.kind.window())?;
        for (i,h) in self.history.iter().enumerate(){
            let q=h.back()?;
            if at.checked_sub(q.received_ns)?>300*MS{return None;}
            let prev=h.iter().rev().find(|p|p.received_ns<=target)?;
            if target-prev.received_ns>300*MS+if matches!(self.kind,Kind::CrossImpact|Kind::OrderFlow|Kind::TradeFlow){0}else{self.kind.bucket()}{return None;}
            x[1+i]=(q.mid() as f64/prev.mid() as f64-1.0)*10000.0;
            x[4+i]=10.0*(q.bid_size as f64-q.ask_size as f64)/(q.bid_size as f64+q.ask_size as f64);
        }
        match self.kind{
            Kind::CrossImpact=>{},
            Kind::OrderFlow=>{
                let (flow,depth,n)=self.ofi.iter().filter(|b|b.0>=target).fold((0.0,0.0,0u64),|(e,d,n),b|(e+b.1,d+b.2,n+b.3));
                if depth<=0.0||n==0{return None;}
                x=[1.0,(flow*n as f64/depth).clamp(-100.0,100.0),x[1],x[4],(x[2]+x[3])/2.0,x[5],x[6]];
            },
            Kind::TradeFlow=>{
                let (s,v)=self.trades.iter().filter(|b|b.0>=target).fold((0.0,0.0),|(s,v),b|(s+b.1,v+b.2));
                let (s5,v5)=self.trades.iter().filter(|b|b.0>=at.saturating_sub(5*SEC)).fold((0.0,0.0),|(s,v),b|(s+b.1,v+b.2));
                if v<=0.0||v5<=0.0{return None;}
                x=[1.0,10.0*s/v,10.0*s5/v5,x[1],(x[2]+x[3])/2.0,x[4],(x[5]+x[6])/2.0];
            }
            Kind::MultiDepth=>{
                let (t,l)=self.depth_last.as_ref()?;
                if at.saturating_sub(*t)>300*MS||self.depth_flow.front().is_none_or(|b|b.0>target+SEC){return None;}
                let mut flow=[0.0;5];for (_,f) in self.depth_flow.iter().filter(|b|b.0>=target){for i in 0..5{flow[i]+=f[i];}}
                let (bid,ask)=l.totals();
                x=[1.0,flow[0].clamp(-100.0,100.0),flow[1].clamp(-100.0,100.0),flow[2].clamp(-100.0,100.0),flow[3].clamp(-100.0,100.0),flow[4].clamp(-100.0,100.0),10.0*(bid-ask)/(bid+ask)];
            },
            Kind::Spread=>{
                let (ft,fx)=self.fx?;if at.saturating_sub(ft)>15*SEC{return None;}
                let h=&self.history[0];let q=h.back()?;let b=self.history[1].back()?;let y=self.history[2].back()?;
                let basis=((b.mid() as f64+y.mid() as f64)*0.5*fx as f64/1e6/q.mid() as f64-1.0)*10000.0;
                // Estimate prior basis using relative returns over the same window (FX assumed stable over 60s).
                x=[1.0,basis,(x[2]+x[3])*0.5-x[1],x[1],x[4],x[5],x[6]];
            },
            Kind::Sweep|Kind::Vacuum=>{
                let (t,l)=self.depth_last.as_ref()?;
                if at.saturating_sub(*t)>300*MS{return None;}
                let (bid,ask)=l.totals();
                let (_,pb,pa)=self.depth_history.iter().rev().find(|b|b.0<=target)?;
                if *pb<=0.0||*pa<=0.0{return None;}
                let (bd,ad)=((bid/pb).ln(),(ask/pa).ln());
                let (low,high,mean,vol)=self.range(target)?;
                let q=self.history[0].back()?.mid() as f64;
                let reclaim=(q-low).min(high-q).max(0.0)/q*10000.0;
                if self.kind==Kind::Sweep{
                    let (s,v)=self.trades.iter().filter(|b|b.0>=at.saturating_sub(5*SEC)).fold((0.0,0.0),|(s,v),b|(s+b.1,v+b.2));
                    if v<=0.0{return None;}
                    x=[1.0,x[1],10.0*s/v,bd,ad,reclaim,(q-mean)/q*10000.0];
                }else{x=[1.0,x[1],bd,ad,10.0*(bid-ask)/(bid+ask),vol,(q-mean)/q*10000.0];}
            },
            Kind::Momentum|Kind::Reversion|Kind::Breakout=>{
                let (low,high,mean,vol)=self.range(target)?;
                let q=self.history[0].back()?.mid() as f64;
                let trend=x[1];let reference=(x[2]+x[3])*0.5;
                let deviation=(q-mean)/mean*10000.0;
                let above=(q-high)/high*10000.0;let below=(q-low)/low*10000.0;
                x=match self.kind{
                    Kind::Momentum=>[1.0,trend,reference,deviation,vol,trend*vol/10.0,x[4]],
                    Kind::Reversion=>[1.0,deviation,trend,vol,deviation*vol/10.0,x[4],reference-trend],
                    _=>[1.0,above,below,vol,(high-low)/mean*10000.0,trend,reference],
                };
            }
        }
        self.last_sample=Some(at);
        x.iter().all(|v|v.is_finite()).then_some(x)
    }
}
#[derive(Clone,Serialize,Deserialize)]
struct Trial{start:u64,x:[f64;N],signal:Quote,entry:Option<Quote>,#[serde(default="default_hold")] hold_ns:u64}
#[derive(Clone,Serialize,Deserialize)]
struct Row{trial:Trial,end:u64,exit:Option<Quote>,reason:String}
impl Trial{
    fn new(at:u64,x:[f64;N],q:Quote)->Self{Self{start:at,x,signal:q,entry:None,hold_ns:HOLD}}
    fn for_kind(at:u64,x:[f64;N],q:Quote,kind:Kind)->Self{Self{hold_ns:kind.hold(),..Self::new(at,x,q)}}
    fn finish(&self,at:u64,exit:Option<Quote>,reason:&str)->Row{Row{trial:self.clone(),end:at,exit,reason:reason.to_owned()}}
    fn advance(&mut self,q:Quote)->Option<Row>{
        let at=q.received_ns;
        if let Some(e)=self.entry{
            let ready=e.received_ns.saturating_add(self.hold_ns+LATENCY);
            if at<ready{return None;}
            if at>ready.saturating_add(TIMEOUT){return Some(self.finish(at,None,"exit_timeout"));}
            // One contract must fit on either side, making the same sample valid for either direction.
            if q.bid_size<SIZE_SCALE||q.ask_size<SIZE_SCALE{return None;}
            if e.received_ns/(8*3600*SEC)!=at/(8*3600*SEC){return Some(self.finish(at,None,"funding_boundary_unknown"));}
            return Some(self.finish(at,Some(q),"closed"));
        }
        if at>self.start.saturating_add(TIMEOUT){return Some(self.finish(at,None,"entry_timeout"));}
        if at>=self.start.saturating_add(LATENCY)&&q.bid_size>=SIZE_SCALE&&q.ask_size>=SIZE_SCALE&&(q.ask as f64*1.0007)*1e-9<=100.0{self.entry=Some(q);}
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
fn side_kind(b:&[f64;N],t:&Trial,promo:bool,kind:Kind)->i8{
    let f=predict(b,&t.x);
    let spread=(t.signal.ask-t.signal.bid)as f64/t.signal.mid()as f64*10000.0;
    let threshold=spread+(if promo{FEE}else{2.0*FEE})*10000.0+2.0*SLIP*10000.0+BUFFER_BPS;
    let s=if f>threshold{1}else if f< -threshold{-1}else{0};
    // Distinct economic hypotheses; regression alone cannot turn one into another.
    match kind{
        Kind::Momentum if t.x[1]*s as f64<=0.0=>0,
        Kind::Reversion if t.x[1]*s as f64>=0.0=>0,
        Kind::Breakout if (s>0&&t.x[1]<=0.0)||(s<0&&t.x[2]>=0.0)=>0,
        Kind::Sweep if t.x[1]*s as f64>=0.0||t.x[2]*s as f64>=0.0=>0,
        Kind::Vacuum if (s>0&&t.x[3]>=0.0)||(s<0&&t.x[2]>=0.0)=>0,
        _=>s,
    }
}
#[derive(Clone,Default,Serialize,Deserialize)]
struct Metrics{
    signals:u64,trades:u64,wins:u64,rejected:u64,unresolved:u64,net:f64,fees:f64,gross:f64,stress:f64,peak:f64,max_dd:f64,busy_until:u64,
    days:BTreeMap<u64,Day>,
    #[serde(default)] capital_rejects:u64,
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
            if r.trial.entry.unwrap().ask as f64*1.0007*1e-9>100.0+self.net{self.capital_rejects+=1;return;}
            self.trades+=1;self.wins+=u64::from(net>0.0);self.net+=net;self.fees+=fee;self.gross+=gross;self.stress+=stress;
            self.peak=self.peak.max(self.net);self.max_dd=self.max_dd.max(self.peak-self.net);
            let d=self.days.entry(r.trial.start/DAY).or_default();d.trades+=1;d.net+=net;d.stress+=stress;
        }else if r.trial.entry.is_some(){self.unresolved+=1;}else{self.rejected+=1;}
    }
    fn valid_days(&self)->usize{self.days.values().filter(|d|d.last.saturating_sub(d.first)>=6*3600*SEC&&d.trades>0&&d.net>0.0&&d.stress>0.0).count()}
    fn passes(&self)->bool{self.trades>=100&&self.unresolved==0&&self.net>0.0&&self.stress>0.0&&self.max_dd<10.0&&self.valid_days()>=3&&self.days.values().filter(|d|d.trades>0).all(|d|d.net>0.0&&d.stress>0.0)}
}
#[derive(Clone,Serialize,Deserialize)]
pub struct Model{version:u32,coefficients:[f64;N],first:u64,split:u64,last:u64,train_samples:u64,train_days:u64,normal:Metrics,approved:bool,#[serde(default)] kind:Kind,#[serde(default)] test_labels:u64,#[serde(default)] paper_eligible:bool,#[serde(default,skip_serializing_if="Option::is_none")] selected_hold_ns:Option<u64>}
impl Model{
    fn qualified(&self)->bool{self.valid()&&paper_evidence(self.train_samples,self.test_labels,&self.normal)}
    fn hold(&self)->u64{self.selected_hold_ns.unwrap_or(self.kind.hold())}
    fn valid(&self)->bool{self.version==VERSION&&self.selected_hold_ns.is_none_or(|h|matches!(h/SEC,1|5|15|30|60|120|300)&&h%SEC==0)&&self.paper_eligible&&self.coefficients.iter().all(|x|x.is_finite())&&self.first<self.split&&self.split<self.last&&self.train_samples>=200&&self.test_labels>=100&&self.normal.unresolved==0&&self.normal.net>=0.0&&self.normal.stress>=0.0&&self.normal.max_dd<10.0}
}
pub fn load_model(path:&Path)->R<Model>{
    let m:Model=serde_json::from_reader(File::open(path)?)?;
    if !m.valid(){return Err("model has not passed initial paper eligibility gate".into());}
    Ok(m)
}
#[derive(Clone,Default,Serialize,Deserialize)]
pub struct Live{features:Features,model:Option<Model>,trial:Option<(Trial,i8)>,metrics:Metrics,halted:bool,#[serde(default)] kind:Kind,#[serde(default)] evaluations:u64,#[serde(default)] max_abs_forecast_bps:f64,#[serde(default)] halt_reason:Option<String>,#[serde(default)] recovery_pending:bool,#[serde(default)] recovery_exit:Option<Row>,#[serde(default)] recovered_exits:u64}
impl Live{
    pub fn new(kind:Kind)->Self{Self{kind,features:Features{kind,..Features::default()},..Self::default()}}
    pub fn kind(&self)->Kind{self.kind}
    pub fn install(&mut self,m:Model)->R<()>{
        if !m.valid()||m.kind!=self.kind{return Err("invalid model or family".into());}
        if let Some(old)=&self.model{if old.last!=m.last{return Err("model replacement requires explicit migration".into());}return Ok(());}
        self.model=Some(m);Ok(())
    }
    pub(crate) fn has_validated_revision(&self)->bool{self.model.as_ref().is_some_and(|m|m.selected_hold_ns.is_some())}
    pub(crate) fn install_validated_revision(&mut self,m:Model)->R<bool>{
        if !m.qualified()||m.kind!=self.kind||m.selected_hold_ns.is_none(){return Err("unqualified research revision".into())}
        if self.halted||self.recovery_pending||self.trial.is_some()||self.metrics.unresolved!=0{return Ok(false)}
        if self.model.as_ref().is_some_and(|old|old.last>m.last||old.qualified()){return Ok(false)}
        self.model=Some(m);self.features.clear();Ok(true)
    }
    pub(crate) fn needs_position_management(&self)->bool{self.trial.is_some()||self.recovery_pending}
    pub fn enabled(&self)->bool{self.model.as_ref().is_some_and(|m|m.qualified())&&!self.halted}
    // Existing positions are never discarded during a gap. Cancel only an
    // unfilled simulated entry, clear feature history and forbid new entries
    // until the retained position has an executable exit.
    fn interrupt(&mut self,utc:u64,reason:&str){
        self.features.clear();
        if self.trial.as_ref().is_some_and(|(t,_)|t.entry.is_some()){
            self.recovery_pending=true;
            if !self.halted{self.halt_reason=Some(reason.to_owned());}
        }else if let Some((t,s))=self.trial.take(){
            self.metrics.record(&t.finish(utc,None,reason),s,false);
        }
    }
    pub(crate) fn recovery_marker(&self)->(Option<u64>,Option<u64>,u64,u64,u64,bool,bool){
        (self.trial.as_ref().map(|(t,_)|t.start),self.trial.as_ref().and_then(|(t,_)|t.entry.map(|q|q.received_ns)),self.metrics.trades,self.metrics.unresolved,self.metrics.rejected,self.halted,self.recovery_pending)
    }
    fn risk_after_close(&mut self){
        if self.metrics.unresolved>0||self.metrics.max_dd>=10.0||self.metrics.net<= -10.0{
            self.halted=true;
            self.halt_reason=Some(if self.metrics.unresolved>0{"unresolved_trade"}else if self.metrics.max_dd>=10.0{"drawdown_limit"}else{"loss_limit"}.to_owned());
        }else{self.halt_reason=None;}
    }
    fn recover_exit(&mut self,q:Quote){
        if self.halted||!self.recovery_pending{return}
        let Some((t,side))=self.trial.as_ref()else{return};
        let Some(e)=t.entry else{return};
        let at=q.received_ns;
        if at<e.received_ns.saturating_add(t.hold_ns+LATENCY)||q.exchange_ns>at||at-q.exchange_ns>2*SEC||q.bid<=0||q.ask<q.bid||q.bid_size<SIZE_SCALE||q.ask_size<SIZE_SCALE{return}
        // Prices are observable, but funding across a missed settlement is
        // not. Preserve both quotes and the original trial; do not book
        // a fictitious fully accounted return.
        if e.received_ns/(8*3600*SEC)!=at/(8*3600*SEC){
            let r=t.finish(at,Some(q),"recovery_funding_unknown");
            let unresolved=t.finish(at,None,"recovery_funding_unknown");
            self.metrics.record(&unresolved,*side,false);
            self.recovery_exit=Some(r);self.trial=None;self.recovery_pending=false;
            self.halted=true;self.halt_reason=Some("recovery_funding_unknown".into());return
        }
        let r=t.finish(at,Some(q),"recovered_exit");
        self.metrics.observe(&r);self.metrics.record(&r,*side,false);
        self.trial=None;self.recovery_pending=false;self.recovered_exits+=1;self.risk_after_close();
    }
    pub fn apply(&mut self,anchor:u64,at:u64,d:&Decoded)->R<()>{
        if self.model.is_none(){return Ok(());}
        let utc=anchor.checked_add(at).ok_or("candidate clock overflow")?;
        if matches!(d,Decoded::Gap(_)){self.interrupt(utc,"feed_gap");return Ok(());}
        if let Decoded::DeltaTrade(t)=d{self.features.trade(utc,t);return Ok(());}
        if let Decoded::Depth(l)=d{self.features.depth(utc,*l);return Ok(());}
        if let Decoded::Fx(f)=d{self.features.fx=Some((utc,*f));return Ok(());}
        let Decoded::Quote(v,q)=d else{return Ok(());};
        let q=Quote{received_ns:utc,..*q};
        if !self.features.update(*v,q){self.interrupt(utc,"quote_regression");return Ok(());}
        if *v!=Venue::Delta{return Ok(());}
        if self.recovery_pending{self.recover_exit(q);return Ok(());}
        if let Some((t,side))=&mut self.trial{
            if let Some(r)=t.advance(q){
                if r.exit.is_none()&&t.entry.is_some(){
                    self.recovery_pending=true;self.halt_reason=Some(r.reason.clone());
                    self.recover_exit(q);return Ok(());
                }
                self.metrics.observe(&r);self.metrics.record(&r,*side,false);self.trial=None;self.risk_after_close();
            }
        }
        let Some(x)=self.features.sample(utc)else{return Ok(());};
        let m=self.model.as_ref().unwrap();
        if self.halted||self.trial.is_some()||utc<=self.metrics.busy_until||utc<=m.last{return Ok(());}
        self.evaluations+=1;self.max_abs_forecast_bps=self.max_abs_forecast_bps.max(predict(&m.coefficients,&x).abs());
        if !m.qualified(){return Ok(());}
        let t=Trial{hold_ns:m.hold(),..Trial::for_kind(utc,x,q,self.kind)};let side=side_kind(&m.coefficients,&t,false,self.kind);
        if side!=0&&q.ask as f64*1.0007*1e-9<=100.0+self.metrics.net{self.trial=Some((t,side));}
        Ok(())
    }
    fn legacy_apply(&mut self,anchor:u64,at:u64,d:&Decoded)->R<()>{
        if self.model.is_none(){return Ok(());}
        let utc=anchor.checked_add(at).ok_or("candidate clock overflow")?;
        if matches!(d,Decoded::Gap(_)){
            self.features.clear();
            if let Some((t,s))=self.trial.take(){let r=t.finish(utc,None,"feed_gap");self.metrics.record(&r,s,false);if t.entry.is_some(){self.halted=true;self.halt_reason=Some(r.reason.clone());}}
            return Ok(());
        }
        if let Decoded::DeltaTrade(t)=d{self.features.trade(utc,t);return Ok(());}
        if let Decoded::Depth(l)=d{self.features.depth(utc,*l);return Ok(());}
        if let Decoded::Fx(f)=d{self.features.fx=Some((utc,*f));return Ok(());}
        let Decoded::Quote(v,q)=d else{return Ok(());};
        let q=Quote{received_ns:utc,..*q};
        if !self.features.update(*v,q){
            if let Some((t,s))=self.trial.take(){let r=t.finish(utc,None,"quote_regression");self.metrics.record(&r,s,false);if t.entry.is_some(){self.halted=true;self.halt_reason=Some(r.reason.clone());}}return Ok(());
        }
        if *v!=Venue::Delta{return Ok(());}
        if let Some((t,s))=&mut self.trial{
            if let Some(r)=t.advance(q){
                self.metrics.observe(&r);self.metrics.record(&r,*s,false);
                self.trial=None;
                if self.metrics.unresolved>0||self.metrics.max_dd>=10.0||self.metrics.net<= -10.0{self.halted=true;self.halt_reason=Some(if self.metrics.unresolved>0{r.reason.clone()}else if self.metrics.max_dd>=10.0{"drawdown_limit".into()}else{"loss_limit".into()});}
            }
        }
        let Some(x)=self.features.sample(utc)else{return Ok(());};
        let m=self.model.as_ref().unwrap();
        if self.halted||self.trial.is_some()||utc<=self.metrics.busy_until||utc<=m.last{return Ok(());}
        self.evaluations+=1;self.max_abs_forecast_bps=self.max_abs_forecast_bps.max(predict(&m.coefficients,&x).abs());
        let t=Trial::for_kind(utc,x,q,self.kind);let s=side_kind(&m.coefficients,&t,false,self.kind);
        if s!=0&&q.ask as f64*1.0007*1e-9<=100.0+self.metrics.net{self.trial=Some((t,s));}
        Ok(())
    }
    pub fn report(&self)->Value{
        json!({"strategy":self.kind.name(),"mode":if self.model.is_some(){"taker"}else{"validation-pending"},"state":if self.halted{"halted"}else if self.recovery_pending{"recovering_exit"}else if self.model.as_ref().is_some_and(|m|m.qualified()){"experimental-paper"}else if self.model.is_some(){"research-only-unqualified"}else{"awaiting-initial-validation"},"evaluations":self.evaluations,"max_abs_forecast_bps":self.max_abs_forecast_bps,"signals":self.metrics.signals,"rejected":self.metrics.rejected,"reliability_validated":self.model.as_ref().is_some_and(|m|m.approved),"entries":self.metrics.trades+u64::from(self.trial.as_ref().is_some_and(|(t,_)|t.entry.is_some()))+self.metrics.unresolved,"closed":self.metrics.trades,"wins":self.metrics.wins,"net_micro":(self.metrics.net*1e6).round().to_string(),"fees_micro":(self.metrics.fees*1e6).round().to_string(),"funding_micro":"0","missing_funding_events":null,"unresolved_trades":self.metrics.unresolved,"halted":self.halted,"recovery_pending":self.recovery_pending,"recovered_exits":self.recovered_exits,"recovery_exit_price_observed":self.recovery_exit.is_some(),"halt_reason":if self.recovery_pending{self.halt_reason.as_deref()}else if self.halted{self.halt_reason.as_deref().or(Some(if self.metrics.unresolved>0{"legacy_unresolved_trade"}else{"legacy_risk_halt"}))}else{None},"unresolved":self.trial.is_some()||self.metrics.unresolved>0,"capital_micro":100000000,"validation_passed":self.model.as_ref().is_some_and(|m|m.approved),"initial_paper_gate_passed":self.model.as_ref().is_some_and(|m|m.qualified()),"model_installed":self.model.is_some(),"selected_hold_seconds":self.model.as_ref().map(|m|m.hold()/SEC),"historical_trade_count":self.metrics.trades})
    }
}
// Read-only forensic replay: reconstruct the exact legacy halt from the
// immutable model and complete verified segments. Never guess a starting
// position, skip missing segments, or turn a replay mismatch into a fill.
#[derive(Serialize,Deserialize)]
struct HistoricalRecovery{model_last:u64,halt_ns:u64,old_metrics:Metrics,pre_metrics:Metrics,trial:(Trial,i8),exit:Quote}
impl Live{
    fn import_recovery(&mut self,path:&Path)->R<bool>{
        if self.kind!=Kind::Spread||!self.halted||self.metrics.unresolved!=1||self.trial.is_some()||!path.is_file(){return Ok(false)}
        let e:HistoricalRecovery=serde_json::from_reader(File::open(path)?)?;
        let mut check=e.pre_metrics.clone();
        check.record(&e.trial.0.finish(e.halt_ns,None,"feed_gap"),e.trial.1,false);
        if self.model.as_ref().map(|m|m.last)!=Some(e.model_last)||self.metrics.busy_until!=e.halt_ns||
            serde_json::to_vec(&self.metrics)?!=serde_json::to_vec(&e.old_metrics)?||
            serde_json::to_vec(&check)?!=serde_json::to_vec(&e.old_metrics)?||
            e.pre_metrics.unresolved!=0||e.trial.0.entry.is_none()||!matches!(e.trial.1,-1|1){return Err("historical recovery evidence mismatch".into())}
        let entry=e.trial.0.entry.unwrap();
        if e.exit.received_ns<e.halt_ns||e.exit.received_ns<entry.received_ns.saturating_add(e.trial.0.hold_ns+LATENCY)||
           e.exit.exchange_ns>e.exit.received_ns||e.exit.received_ns-e.exit.exchange_ns>2*SEC||
           e.exit.bid<=0||e.exit.ask<e.exit.bid||e.exit.bid_size<SIZE_SCALE||e.exit.ask_size<SIZE_SCALE||
           entry.received_ns/(8*3600*SEC)!=e.exit.received_ns/(8*3600*SEC){return Err("historical exit evidence not fully accounted".into())}
        let old_trades=self.metrics.trades;
        let mut next=self.clone();
        next.metrics=e.pre_metrics;next.trial=Some(e.trial);next.halted=false;next.recovery_pending=true;next.features.clear();
        next.recover_exit(e.exit);
        if next.trial.is_some()||next.metrics.unresolved!=0||next.metrics.trades!=old_trades+1{return Err("historical recovery did not close with complete accounting".into())}
        *self=next;
        eprintln!("Historical paper exit reconstructed from verified archives; original halt audit retained");
        Ok(true)
    }
    pub(crate) fn restore_historical(&mut self,data:&Path)->R<bool>{self.import_recovery(&data.join("spread-recovery-evidence.json"))}
}
/// Validate the exact evidence against a copy of the current checkpoint.
pub fn verify_spread_import(data:&Path,evidence:&Path)->R<()>{
    let cp:Value=serde_json::from_reader(File::open(data.join("portfolio-checkpoint.json"))?)?;
    let mut live:Live=serde_json::from_value(cp["portfolio"]["additional"].as_array().ok_or("missing research lanes")?.iter().find(|v|v["kind"]=="Spread").ok_or("missing Spread lane")?.clone())?;
    let prior=live.metrics.net;
    if !live.import_recovery(evidence)?{return Err("historical evidence was not applicable".into())}
    println!("SPREAD_IMPORT_PREVIEW {}",serde_json::json!({"old_net":prior,"new_net":live.metrics.net,"closed":live.metrics.trades,"unresolved":live.metrics.unresolved,"halted":live.halted,"recovered_exits":live.recovered_exits}));
    Ok(())
}
#[cfg(not(feature="testnet-execution"))]
pub fn forensic_spread(_data:&Path,_output:&Path)->R<()>{Err("forensic replay requires checksum-enabled build".into())}
#[cfg(feature="testnet-execution")]
pub fn forensic_spread(data:&Path,output:&Path)->R<()>{
    let cp:Value=serde_json::from_reader(File::open(data.join("portfolio-checkpoint.json"))?)?;
    let old:Live=serde_json::from_value(cp["portfolio"]["additional"].as_array().ok_or("missing research lanes")?.iter().find(|v|v["kind"]=="Spread").ok_or("missing Spread lane")?.clone())?;
    if !old.halted||old.metrics.unresolved!=1||old.trial.is_some(){return Err("no legacy unresolved spread trade".into())}
    let halt=old.metrics.busy_until;
    let model_path=data.join("spread-reversion-paper-model.json");
    let model=load_model(&model_path)?;
    let installed=fs::metadata(&model_path)?.modified()?.duration_since(std::time::UNIX_EPOCH)?.as_nanos() as u64;
    let model_last=model.last;
    if old.model.as_ref().map(serde_json::to_vec).transpose()?!=Some(serde_json::to_vec(&model)?){return Err("frozen model differs from halted checkpoint".into())}
    let mut replay=Live::new(Kind::Spread);replay.install(model)?;
    let files=segments(data)?.into_iter().filter(|(run,_,_)|run.strip_prefix("live-").and_then(|x|x.parse::<u64>().ok()).is_some_and(|x|x>=installed&&x<=halt)).collect::<Vec<_>>();
    if files.is_empty()||files.len()>320{return Err("complete replay range missing or exceeds bounded forensic budget".into())}
    eprintln!("FORENSIC_START model_installed_ns={installed} halt_ns={halt} segments={}",files.len());
    let mut prev=None::<(String,u64)>;let mut last=0u64;let mut found=None::<(Metrics,(Trial,i8))>;let mut exit=None;
    for (run,index,path) in files{
        let boot=run.strip_prefix("live-").ok_or("run name")?.parse::<u64>()?;
        if prev.as_ref().is_none_or(|(r,_)|r!=&run){
            // The live collector deserializes its durable checkpoint at each
            // restart. Reproduce the serialization boundary instead of
            // carrying uninterrupted in-memory floating-point state.
            if let Some((prior,_))=&prev{
                let final_status=data.join("live").join(prior).join("final-status.json");
                let saved=if final_status.is_file(){
                    let v:Value=serde_json::from_reader(File::open(final_status)?)?;
                    v["strategies"].as_array().and_then(|rows|rows.iter().find(|r|r["strategy"]=="statistical-spread-60s")).cloned()
                }else{None};
                eprintln!("FORENSIC_RUN_BOUNDARY run={prior} next_boot={boot} replay_metrics={} saved_final_report={}",
                    serde_json::to_string(&replay.metrics)?,serde_json::to_string(&saved)?);
                replay=serde_json::from_slice(&serde_json::to_vec(&replay)?)?;
            }
            if index!=0{return Err("missing initial archived segment".into())}
            if boot==halt{
                let t=replay.trial.clone().filter(|(t,_)|t.entry.is_some()).ok_or("replay did not reconstruct open trade at restart")?;
                let pre=replay.metrics.clone();
                replay.legacy_apply(0,boot,&Decoded::Gap(0))?;
                if serde_json::to_vec(&replay.metrics)?!=serde_json::to_vec(&old.metrics)?{
                    let actual=serde_json::to_value(&replay.metrics)?;
                    let expected=serde_json::to_value(&old.metrics)?;
                    let mut differences=serde_json::Map::new();
                    for (k,v) in expected.as_object().ok_or("metrics shape")?{
                        if actual.get(k)!=Some(v){
                            differences.insert(k.clone(),serde_json::json!({"checkpoint":v,"replay":actual.get(k)}));
                        }
                    }
                    eprintln!("FORENSIC_METRIC_DIFFERENCES {}",serde_json::to_string(&differences)?);
                    return Err("legacy replay metrics do not exactly match checkpoint".into())
                }
                found=Some((pre,t));
            }else if prev.is_some(){replay.legacy_apply(0,boot,&Decoded::Gap(0))?;}
        }else if prev.as_ref().is_some_and(|(_,i)|i+1!=index){return Err("missing archive segment".into())}
        prev=Some((run.clone(),index));
        let mut child=Command::new("gzip").arg("-dc").stdin(Stdio::from(File::open(path.join("raw.ticks.gz"))?)).stdout(Stdio::piped()).spawn()?;
        let mut r=BufReader::with_capacity(256*1024,child.stdout.take().ok_or("gzip pipe")?);
        let mut head=[0u8;16];r.read_exact(&mut head)?;
        if &head[..8]!=b"HFTRAW01"{return Err("invalid archive header".into())}
        let anchor=u64::from_le_bytes(head[8..].try_into()?);
        let mut digest=ring::digest::Context::new(&ring::digest::SHA256);digest.update(&head);
        let mut bytes=Vec::new();
        loop{
            let mut h=[0u8;13];if r.read(&mut h[..1])?==0{break}r.read_exact(&mut h[1..])?;
            let source=h[0];let at=u64::from_le_bytes(h[1..9].try_into()?);let utc=anchor.checked_add(at).ok_or("archive clock overflow")?;
            let len=u32::from_le_bytes(h[9..].try_into()?) as usize;
            if source>3||len>512*1024||utc<last{return Err("invalid archive sequence".into())}
            bytes.resize(len,0);r.read_exact(&mut bytes)?;last=utc;digest.update(&h);digest.update(&bytes);
            if let Some((_,(trial,_)))=&found{
                if exit.is_none()&&source==0&&relevant(source,&bytes){
                    if let Decoded::Quote(Venue::Delta,q)=rawpaper::decode(source,at,&bytes)?{
                        let q=Quote{received_ns:utc,..q};let e=trial.entry.unwrap();
                        if utc>=halt&&utc>=e.received_ns.saturating_add(trial.hold_ns+LATENCY)&&q.exchange_ns<=utc&&utc-q.exchange_ns<=2*SEC&&q.bid_size>=SIZE_SCALE&&q.ask_size>=SIZE_SCALE{
                            if e.received_ns/(8*3600*SEC)!=utc/(8*3600*SEC){return Err("historical funding unknown".into())}
                            exit=Some(q);
                        }
                    }
                }
            }else if utc<halt&&(relevant(source,&bytes)||(source==0&&bytes.windows(10).any(|b|b==b".DEUSDTUSD"))){
                let d=rawpaper::decode(source,at,&bytes)?;replay.legacy_apply(anchor,at,&d)?;
            }
        }
        drop(r);if !child.wait()?.success(){return Err("archive decompression failed".into())}
        let hash=digest.finish().as_ref().iter().map(|b|format!("{b:02x}")).collect::<String>();
        let expected=fs::read_to_string(path.join("raw.sha256"))?;
        if expected.split_whitespace().next()!=Some(hash.as_str()){return Err("historical archive checksum mismatch".into())}
        if index%25==0{eprintln!("FORENSIC_VERIFIED_SEGMENT {run} {index}");}
        if found.is_some()&&exit.is_some(){break}
    }
    let (pre_metrics,trial)=found.ok_or("historical halt evidence unavailable")?;
    let exit=exit.ok_or("no fully accounted historical recovery quote")?;
    let evidence=HistoricalRecovery{model_last,halt_ns:halt,old_metrics:old.metrics,pre_metrics,trial,exit};
    status::durable_write(output,&serde_json::to_vec(&evidence)?)?;
    println!("HISTORICAL_RECOVERY_EVIDENCE_VERIFIED");
    Ok(())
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
        if let Decoded::DeltaTrade(t)=d{self.features.trade(at,&t);return Ok(());}
        if let Decoded::Depth(l)=d{self.features.depth(at,l);return Ok(());}
        if let Decoded::Fx(f)=d{self.features.fx=Some((at,f));return Ok(());}
        let Decoded::Quote(v,q)=d else{return Ok(());};let q=Quote{received_ns:at,..q};
        if !self.features.update(v,q){return self.gap(at);}
        if v!=Venue::Delta{return Ok(());}
        let mut done=Vec::new();
        for (i,t) in self.pending.iter_mut().enumerate(){if let Some(r)=t.advance(q){done.push((i,r));}}
        // Rows must be emitted in signal order. Later trials can finish before an earlier
        // trial only on missed entries; preserve chronological order during the read stage.
        for (i,_) in done.iter().rev(){self.pending.remove(*i);}
        for (_,r) in done{self.emit(r)?;}
        if let Some(x)=self.features.sample(at){self.pending.push_back(Trial::for_kind(at,x,q,self.features.kind));}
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
fn extract(data:&Path,tmp:&Path,kind:Kind)->R<(u64,u64,u64,usize,u64)>{
    let mut files=segments(data)?;
    // Bound initial research to the latest 30 completed segments (~1h); do not claim all-history coverage.
    if files.len()>30{files.drain(..files.len()-30);}if files.is_empty(){return Err("no verified completed live journals".into());}
    let mut s=Samples{features:Features{kind,..Features::default()},pending:VecDeque::new(),out:BufWriter::new(File::create(tmp)?),first:0,last:0,rows:0};
    let mut prior:Option<(String,u64)>=None;let mut last=0;let mut frames=0;let mut book=crate::depth::Book::default();
    for (run,i,p) in &files{
        if prior.as_ref().is_some_and(|(r,j)|r!=run||j+1!=*i){s.gap(last)?;book.reset();}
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
            if relevant(source,&bytes)||(kind.needs_trades()&&source==0&&bytes.windows(8).any(|b|b==b"\"trades\""))||(kind.needs_depth()&&source==0&&crate::rawpaper::is_depth(&bytes))||(kind==Kind::Spread&&source==0&&bytes.windows(10).any(|b|b==b".DEUSDTUSD")){
                let d=if kind.needs_depth(){rawpaper::decode_depth(source,at,&bytes,&mut book)?}else{rawpaper::decode(source,at,&bytes)?};
                s.apply(at,d)?;
            }
        }
        drop(r);if !child.wait()?.success(){return Err("gzip invalid".into());}
    }
    s.gap(last)?;s.out.flush()?;
    if s.rows==0{return Err("no valid three-venue samples".into());}
    Ok((s.first,s.last,s.rows,files.len(),frames))
}
/// Read-only, chronological replay of all twenty V2 lanes. Verify each
/// archive's uncompressed SHA-256; no synthetic tick or terminal fill.
#[cfg(feature="testnet-execution")]
pub fn replay_dislocations(data:&Path,output:&Path,max_segments:usize,mode:&str)->R<()>{
    if !(1..=300).contains(&max_segments){return Err("segment limit must be 1..300".into())}
    if output.exists(){return Err("refuse to overwrite replay output".into())}
    let mut files=segments(data)?;
    if files.len()>max_segments{files.drain(..files.len()-max_segments);}
    if files.is_empty(){return Err("no completed verified archive segments".into())}
    if !matches!(mode,"binance-only"|"binance-bybit"|"binance-points"|"binance-latency-grid"|"independent-latency-grid"|"adaptive-forecast"){return Err("invalid replay reference mode".into())}
    let adaptive=mode=="adaptive-forecast";
    let mut adaptive_lanes:Vec<_>=if adaptive{Kind::ALL.into_iter().map(adaptive_replay::Adaptive::new).collect()}else{vec![]};
    let independent=mode=="independent-latency-grid";
    let matched=independent||mode=="binance-latency-grid";
    let mut grid=if independent{Some(latency_grid::Grid::independent())}else{matched.then(latency_grid::Grid::new)};
    let mut lanes:Vec<_>=if matched||adaptive{vec![]}else{Kind::ALL.into_iter().map(|k|match mode{"binance-points"=>Forward::points(k),"binance-only"=>Forward::binance_only(k),_=>Forward::new(k)}).collect()};
    let mut audit=replay_audit::Audit::new(if matched{"binance-points"}else{mode});
    let mut book=crate::depth::Book::default();
    let(mut first,mut last,mut frames,mut gaps,mut funding,mut fx,mut depth,mut signed_ref)=(0u64,0u64,0u64,0u64,0u64,0u64,0u64,0u64);
    let mut prior:Option<(String,u64)>=None;
    for (run,index,path) in &files{
        if prior.as_ref().is_some_and(|(r,i)|r!=run||i+1!=*index){
            for l in &mut lanes{l.apply(0,last,&Decoded::Gap(0))?;}
            for l in &mut adaptive_lanes{l.apply(0,last,&Decoded::Gap(0))?;}
            audit.apply(last,&Decoded::Gap(0));audit.apply(last,&Decoded::Gap(1));if let Some(g)=grid.as_mut(){g.apply(last,&Decoded::Gap(0));}book.reset();gaps+=1;
        }
        prior=Some((run.clone(),*index));
        let mut child=Command::new("gzip").arg("-dc").stdin(Stdio::from(File::open(path.join("raw.ticks.gz"))?)).stdout(Stdio::piped()).spawn()?;
        let mut r=BufReader::with_capacity(256*1024,child.stdout.take().ok_or("gzip output missing")?);
        let mut head=[0u8;16];r.read_exact(&mut head)?;
        if &head[..8]!=b"HFTRAW01"{return Err("invalid archive header".into())}
        let anchor=u64::from_le_bytes(head[8..].try_into()?);
        let mut digest=ring::digest::Context::new(&ring::digest::SHA256);digest.update(&head);
        let mut bytes=Vec::new();
        loop{
            let mut h=[0u8;13];if r.read(&mut h[..1])?==0{break}r.read_exact(&mut h[1..])?;
            let source=h[0];let at=u64::from_le_bytes(h[1..9].try_into()?);let utc=anchor.checked_add(at).ok_or("archive clock overflow")?;
            let len=u32::from_le_bytes(h[9..13].try_into()?)as usize;
            if source>3||len>512*1024||utc<last{return Err("invalid or unordered archive".into())}
            bytes.resize(len,0);r.read_exact(&mut bytes)?;digest.update(&h);digest.update(&bytes);
            if first==0{first=utc}last=utc;frames+=1;
            let d=rawpaper::decode_depth(source,at,&bytes,&mut book)?;
            audit.apply(utc,&d);
            if let Some(g)=grid.as_mut(){g.apply(utc,&d);}
            match &d{
                Decoded::Gap(_)=>gaps+=1,Decoded::Funding(Some(_))=>funding+=1,Decoded::Fx(_)=>fx+=1,
                Decoded::Depth(Some(_))=>depth+=1,Decoded::ReferenceTrades(_,ts)=>signed_ref+=ts.len() as u64,
                Decoded::Ignore|Decoded::Spot(_)|Decoded::Mark(_)|Decoded::Reference(_,_)=>continue,
                _=>{}
            }
            for l in &mut lanes{l.apply(anchor,at,&d)?;}
            for l in &mut adaptive_lanes{l.apply(anchor,at,&d)?;}
        }
        drop(r);if !child.wait()?.success(){return Err("archive decompression failed".into())}
        let hash=digest.finish().as_ref().iter().map(|b|format!("{b:02x}")).collect::<String>();
        let expected=fs::read_to_string(path.join("raw.sha256"))?;
        if expected.split_whitespace().next()!=Some(hash.as_str()){return Err("archive checksum mismatch".into())}
    }
    let rows=lanes.iter().flat_map(|f|f.report(last)).chain(adaptive_lanes.iter().flat_map(|f|f.report(last))).collect::<Vec<_>>();
    let report=json!({"mode":"historical_dislocation_replay","asset":"BTCUSD","execution":"paper_only_delta",
        "strategy_version":if adaptive{"adaptive-regression-v1-replay"}else if independent{"independent-point-target-v3"}else{"dislocation-convergence-v2"},"reference_mode":mode,"point_entry":if !independent&&(matched||mode=="binance-points"){Some(100)}else{None},"point_exit":if !independent&&(matched||mode=="binance-points"){Some(25)}else{None},"segments":files.len(),"first_ns":first,"last_ns":last,
        "coverage_seconds":last.saturating_sub(first)/SEC,"raw_frames":frames,"gaps":gaps,"fx_updates":fx,
        "funding_updates":funding,"valid_depth_updates":depth,"signed_reference_trades":signed_ref,
        "checksums_verified":true,"terminal_open_positions_not_closed":true,"strategies":rows,"entry_diagnostics":audit.report(),"latency_grid":grid.as_ref().map(|g|g.report()),
        "limitations":["selected available raw archives only; wall-clock span includes gaps","simulated latency and fills; no authenticated orders","no profitability or reliability approval"]});
    status::durable_write(output,serde_json::to_string_pretty(&report)?.as_bytes())?;
    Ok(())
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
        while pending.first().is_some_and(|r|r.trial.start.saturating_add(305*SEC)<watermark){f(pending.remove(0))?;}
    }
    pending.sort_by_key(|r|r.trial.start);for r in pending{f(r)?;}Ok(())
}
pub fn research(data:&Path,output:&Path,kind:Kind)->R<()>{
    let tmp=output.with_extension(format!("samples-{}.tmp",std::process::id()));
    let result=(||->R<()>{
        let (first,last,n,files,frames)=extract(data,&tmp,kind)?;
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
            normal.record(&r,side_kind(&coeff,&r.trial,false,kind),false);promo.record(&r,side_kind(&coeff,&r.trial,true,kind),true);
            Ok(())
        })?;
        let train_days=training_days.values().filter(|(a,b)|b-a>=6*3600*SEC).count()as u64;
        let mut m=Model{version:VERSION,coefficients:coeff,first,split,last,train_samples:train,train_days,normal,approved:false,kind,test_labels:valid,paper_eligible:false,selected_hold_ns:None};
        m.approved=last-first>=7*DAY&&train>=10000&&train_days>=3&&m.normal.passes();
        m.paper_eligible=paper_evidence(train,valid,&m.normal);
        let denom=if valid>0{sy2-sy*sy/valid as f64}else{0.0};
        let report=json!({"strategy":kind.name(),"research_source":kind.source(),"hold_seconds":kind.hold()/SEC,"lookback_ms":kind.window()/MS,"method":"chronological 60/40 train/holdout; one frozen model, no parameter search","coverage_seconds":(last-first)/SEC,"segments":files,"raw_frames":frames,"samples":n,"test_labels":valid,"test_r2":if denom>0.0{Some(1.0-sse/denom)}else{None},"model":m,"scalper_offer_sensitivity":promo,"activation":"initial paper eligibility, not profitability approval","paper_gate":{"min_training_labels":200,"min_holdout_labels":100,"no_unresolved":true,"positive_normal_and_double_slippage":true,"minimum_closed_trades":MIN_PAPER_TRADES,"zero_trades_allowed_for_exploration":false},"reliability_gate":{"span_days":7,"training_days_with_6h":3,"holdout_profitable_days_with_6h":3,"closed_trades":100,"positive_normal_fee_and_double_slippage":true,"unresolved_trades":0},"limitations":["Research adaptations, not exact published model reproductions","public data only; simulated fills","funding-boundary exposures flagged incomplete","Scalper Offer is conditional and not required for approval"]});
        status::durable_write(output,serde_json::to_string_pretty(&report)?.as_bytes())?;
        println!("CROSSIMPACT_RESEARCH {}",serde_json::to_string(&report)?);
        Ok(())
    })();
    let _=fs::remove_file(tmp);result
}
#[cfg(feature="testnet-execution")]
mod grid;
#[cfg(feature="testnet-execution")]
pub use grid::research_grid;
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
    fn open_trial(at:u64)->Live{
        let mut live=Live::new(Kind::Spread);
        live.model=Some(Model{version:VERSION,coefficients:[0.0;N],first:1,split:2,last:3,train_samples:200,train_days:0,normal:Metrics::default(),approved:false,kind:Kind::Spread,test_labels:100,paper_eligible:true,selected_hold_ns:None});
        let mut t=Trial::for_kind(at,[0.0;N],q(at,50_000_000_000),Kind::Spread);
        t.entry=Some(q(at+LATENCY,50_000_000_000));live.trial=Some((t,1));live
    }
    #[test]fn interrupted_position_survives_serialization_and_exits_only_on_valid_quote(){
        let mut live=open_trial(SEC);
        live.apply(0,2*SEC,&Decoded::Gap(0)).unwrap();
        assert!(live.recovery_pending);assert_eq!(live.metrics.unresolved,0);
        let mut live:Live=serde_json::from_str(&serde_json::to_string(&live).unwrap()).unwrap();
        live.apply(0,3*SEC,&Decoded::Quote(Venue::Delta,q(3*SEC,50_000_000_000))).unwrap();
        assert!(live.trial.is_some());
        live.apply(0,65*SEC,&Decoded::Quote(Venue::Delta,q(65*SEC,50_200_000_000))).unwrap();
        assert!(live.trial.is_none());assert!(!live.halted);assert_eq!(live.metrics.trades,1);assert_eq!(live.recovered_exits,1);
    }
    #[test]fn recovery_across_funding_boundary_keeps_unknown_accounting(){
        let mut live=open_trial(8*3600*SEC-10*SEC);
        live.apply(0,8*3600*SEC,&Decoded::Gap(0)).unwrap();
        let at=8*3600*SEC+100*SEC;
        live.apply(0,at,&Decoded::Quote(Venue::Delta,q(at,50_200_000_000))).unwrap();
        assert!(live.halted);assert_eq!(live.metrics.unresolved,1);assert_eq!(live.metrics.trades,0);assert!(live.recovery_exit.is_some());
        assert_eq!(live.metrics.net,0.0);
    }
    #[test]fn no_approval_without_real_holdout(){let m=Model{version:VERSION,coefficients:[0.0;N],first:1,split:2,last:3,train_samples:100000,train_days:4,normal:Metrics::default(),approved:true,kind:Kind::CrossImpact,test_labels:0,paper_eligible:false,selected_hold_ns:None};assert!(!m.valid());}
    #[test]fn revision_preserves_existing_account_and_can_restart(){
        let mut l=open_trial(SEC);l.trial=None;l.metrics.trades=32;l.metrics.net=-1.589701589;
        let old=l.model.clone().unwrap();assert!(!old.qualified());assert!(!l.enabled());
        let mut m=old.clone();m.last=10;m.normal.trades=20;m.normal.net=2.0;m.normal.stress=1.0;m.selected_hold_ns=Some(120*SEC);
        assert!(l.install_validated_revision(m.clone()).unwrap());assert!(l.enabled());assert!(l.has_validated_revision());
        assert_eq!(l.metrics.trades,32);assert_eq!(l.metrics.net,-1.589701589);
        let mut l:Live=serde_json::from_slice(&serde_json::to_vec(&l).unwrap()).unwrap();
        assert!(!l.install_validated_revision(m).unwrap());assert_eq!(l.metrics.trades,32);assert!(l.enabled());
    }
    #[test]fn zero_trade_holdout_is_not_new_paper_evidence(){
        assert!(!paper_evidence(1000,500,&Metrics::default()));
        let mut m=Metrics{trades:20,net:1.0,stress:0.1,..Metrics::default()};assert!(paper_evidence(1000,500,&m));m.unresolved=1;assert!(!paper_evidence(1000,500,&m));
    }
    #[test]fn initial_gate_does_not_require_seven_days(){
        let m=Model{version:VERSION,coefficients:[0.0;N],first:1,split:2,last:3,train_samples:200,train_days:0,normal:Metrics::default(),approved:false,kind:Kind::CrossImpact,test_labels:100,paper_eligible:true,selected_hold_ns:None};
        assert!(m.valid());assert!(!m.approved);
    }
    #[test]fn price_forecast_must_cover_cost(){let t=Trial::new(SEC,[1.0;N],q(SEC,50_000_000_000));let mut b=[0.0;N];b[0]=5.0;assert_eq!(side_kind(&b,&t,false,Kind::CrossImpact),0);b[0]=20.0;assert_eq!(side_kind(&b,&t,false,Kind::CrossImpact),1);}
}
