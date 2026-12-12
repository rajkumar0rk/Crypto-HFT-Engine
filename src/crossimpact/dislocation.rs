//! Causal, BTC-only, cross-venue dislocation signals for independent paper lanes.
//! Reference quotes are not executable on Delta. The target is a conditional
//! convergence estimate, not locked arbitrage profit. All values are micro USD.
use super::*;
use crate::{Side,maker::Trade};
const QUOTE_AGE:u64=500*MS;
const FX_AGE:u64=15*SEC;
const BASIS_WINDOW:u64=120*SEC;
const MIN_BASIS:usize=60;
const MIN_EDGE_BPS:f64=1.0;
const EXIT_RESIDUAL_BPS:f64=1.0;
const MAX_REF_DISAGREEMENT_BPS:f64=5.0;
const ENTRY_POINTS:f64=100.0;
const EXIT_POINTS:f64=25.0;
const MICRO:f64=1_000_000.0;
#[derive(Clone,Copy)]
struct Sample{at:u64,reference:f64,refs:[f64;2],delta:f64,basis:f64,depth:Option<(f64,f64)>}
#[derive(Clone,Copy,Default)]
struct Flow{at:u64,signed:f64,total:f64}
#[derive(Clone,Copy,Debug)]
pub(super) struct View{
    pub fair:f64,pub long_target:f64,pub short_target:f64,pub gap_bps:f64,pub std_bps:f64,
    reference:f64,refs:[f64;2],delta:f64,depth:Option<(f64,f64)>,
    points_mode:bool,raw_long_points:f64,raw_short_points:f64,raw_long_exit_points:f64,raw_short_exit_points:f64,
}
#[derive(Clone,Copy,Debug,Serialize,Deserialize)]
pub(super) struct Edge{pub side:i8,pub fair:f64,pub gap_bps:f64,pub expected_bps:f64,pub funding_at:u64}
#[derive(Default)]
pub(super) struct Engine{
    binance_only:bool,
    points_mode:bool,
    delta_only:bool,
    quotes:[Option<Quote>;3],fx:Option<(u64,i64)>,funding:Option<(u64,u64)>,
    history:VecDeque<Sample>,basis:Option<(f64,f64)>,
    depth:Option<(u64,crate::depth::Levels)>,
    ofi:[VecDeque<Flow>;2],depth_ofi:[VecDeque<Flow>;5],trades:[VecDeque<Flow>;3],last_trade:[u64;3],
}
fn bps(a:f64,b:f64)->f64{(a/b-1.0)*10000.0}
fn push_flow(q:&mut VecDeque<Flow>,at:u64,signed:f64,total:f64){
    if !signed.is_finite()||!total.is_finite()||total<=0.0{return}
    let t=at/SEC*SEC;
    if let Some(x)=q.back_mut().filter(|x|x.at==t){x.signed+=signed;x.total+=total}
    else{q.push_back(Flow{at:t,signed,total})}
    while q.front().is_some_and(|x|at.saturating_sub(x.at)>305*SEC){q.pop_front();}
}
fn flow(q:&VecDeque<Flow>,at:u64,window:u64)->Option<f64>{
    let (s,n)=q.iter().filter(|x|x.at>=at.saturating_sub(window)&&x.at<=at).fold((0.0,0.0),|(s,n),x|(s+x.signed,n+x.total));
    (n>0.0).then(||s/n)
}
pub(super) fn quote_ok(q:Quote,now:u64)->bool{
    q.bid>0&&q.ask>q.bid&&q.bid_size>0&&q.ask_size>0&&q.exchange_ns<=q.received_ns&&q.received_ns<=now&&now-q.exchange_ns<=QUOTE_AGE
}
fn imbalance(q:Quote)->f64{(q.bid_size as f64-q.ask_size as f64)/(q.bid_size as f64+q.ask_size as f64)}
fn ofi(p:Quote,q:Quote)->f64{
    let b=if q.bid>p.bid{q.bid_size as f64}else if q.bid==p.bid{q.bid_size as f64-p.bid_size as f64}else{-(p.bid_size as f64)};
    let a=if q.ask<p.ask{q.ask_size as f64}else if q.ask==p.ask{q.ask_size as f64-p.ask_size as f64}else{-(p.ask_size as f64)};
    b-a
}
impl Engine{
    pub fn binance_only()->Self{Self{binance_only:true,..Self::default()}}
    pub fn is_binance_only(&self)->bool{self.binance_only}
    pub fn points()->Self{Self{binance_only:true,points_mode:true,..Self::default()}}
    pub fn delta_only()->Self{Self{delta_only:true,..Self::default()}}
    pub fn mode(&self)->&'static str{if self.points_mode{"binance-points"}else if self.binance_only{"binance-only"}else{"binance-bybit"}}
    pub fn is_points(&self)->bool{self.points_mode}
    pub fn ignores(&self,d:&Decoded)->bool{(self.delta_only&&matches!(d,Decoded::Gap(1..=3)|Decoded::Quote(Venue::Binance|Venue::Bybit,_)|Decoded::ReferenceTrades(_,_)|Decoded::Reference(_,_)))||self.binance_only&&matches!(d,Decoded::Gap(3)|Decoded::Quote(Venue::Bybit,_)|Decoded::ReferenceTrades(Venue::Bybit,_)|Decoded::Reference(Venue::Bybit,_))}
    pub fn clear(&mut self){*self=Self{binance_only:self.binance_only,points_mode:self.points_mode,delta_only:self.delta_only,..Self::default()}}
    pub fn invalidate_quote(&mut self,v:Venue){self.quotes[v as usize]=None;}
    pub fn funding_at(&self,at:u64)->Option<u64>{self.funding.filter(|(seen,_)|*seen<=at&&at-*seen<=300*SEC).map(|(_,next)|next)}
    fn trade(&mut self,at:u64,i:usize,t:&Trade){
        if t.exchange_ns>at||at-t.exchange_ns>2*SEC||t.exchange_ns<self.last_trade[i]||t.size<=0||t.price<=0{return}
        self.last_trade[i]=t.exchange_ns;
        let v=t.size as f64;
        push_flow(&mut self.trades[i],at,if t.aggressor==Side::Long{v}else{-v},v);
    }
    pub fn update(&mut self,at:u64,d:&Decoded)->bool{
        if self.ignores(d){return true}
        match d{
            Decoded::Gap(_)=>{self.clear();return false}
            Decoded::Fx(f)=>{if *f>0{self.fx=Some((at,*f))}else{self.fx=None}}
            Decoded::Funding(f)=>{self.funding=f.and_then(|(next,_,_)|(next>at).then_some((at,next)));}
            Decoded::Depth(d)=>{
                if let Some((seen,prev))=self.depth{
                    if let Some(next)=d.filter(|_|at.saturating_sub(seen)<=SEC){
                        for (i,f) in next.ofi(&prev).into_iter().enumerate(){
                            push_flow(&mut self.depth_ofi[i],at,f,f.abs().max(1.0));
                        }
                    }else{for q in &mut self.depth_ofi{q.clear();}}
                }
                if d.is_none(){for q in &mut self.depth_ofi{q.clear();}}
                self.depth=d.map(|l|(at,l));
            }
            Decoded::DeltaTrade(t)=>self.trade(at,0,t),
            Decoded::ReferenceTrades(v,ts)=>{if *v!=Venue::Delta{for t in ts{self.trade(at,*v as usize,t)}}}
            Decoded::Quote(v,q)=>{
                let q=Quote{received_ns:at,..*q};let i=*v as usize;
                if !quote_ok(q,at){return false}
                if let Some(p)=self.quotes[i]{
                    if q.exchange_ns<p.exchange_ns||q.received_ns<p.received_ns||
                        (p.sequence!=0&&q.sequence!=0&&q.sequence<p.sequence){self.clear();return false}
                    if i>0{let f=ofi(p,q);push_flow(&mut self.ofi[i-1],at,f,f.abs().max(1.0));}
                }
                self.quotes[i]=Some(q);
                if i==0{self.sample(at)}
            },_=>{}
        }
        true
    }
    fn raw(&self,at:u64)->Option<(Quote,[Quote;2],f64)>{
        let d=self.quotes[0]?;let b=self.quotes[1]?;let y=if self.binance_only{b}else{self.quotes[2]?};
        if ![d,b,y].iter().all(|q|quote_ok(*q,at)){return None}
        let fx=if self.points_mode{1.0}else{
            let (ft,fx)=self.fx?;
            if ft>at||at-ft>FX_AGE{return None}
            let fx=fx as f64/1e6;
            if !(0.9..=1.1).contains(&fx){return None}fx
        };
        if !self.binance_only&&bps(b.mid() as f64,y.mid() as f64).abs()>MAX_REF_DISAGREEMENT_BPS{return None}
        Some((d,[b,y],fx))
    }
    fn depth(&self,at:u64)->Option<(f64,f64)>{let (t,l)=self.depth?;if at.checked_sub(t)?>QUOTE_AGE{return None}let (b,a)=l.totals();(b>0.0&&a>0.0).then_some((b,a))}
    fn sample(&mut self,at:u64){
        if self.history.back().is_some_and(|s|at.saturating_sub(s.at)<SEC){return}
        let Some((d,[b,y],fx))=self.raw(at)else{return};
        let refs=[b.mid() as f64*fx,y.mid() as f64*fx];
        let r=(refs[0]+refs[1])*0.5;
        // Strictly prior snapshots; current outlier never sets its own target.
        while self.history.front().is_some_and(|s|at.saturating_sub(s.at)>305*SEC){self.history.pop_front();}
        let (sum,ss,n)=self.history.iter().filter(|s|s.at>=at.saturating_sub(BASIS_WINDOW)&&s.at<at).fold((0.0,0.0,0usize),|(s,ss,n),x|(s+x.basis,ss+x.basis*x.basis,n+1));
        self.basis=if n>=MIN_BASIS{let m=sum/n as f64;Some((m,(ss/n as f64-m*m).max(0.0).sqrt()))}else{None};
        self.history.push_back(Sample{at,reference:r,refs,delta:d.mid() as f64,basis:bps(r,d.mid() as f64),depth:self.depth(at)});
    }
    pub fn view(&self,at:u64)->Option<View>{
        let (d,[b,y],fx)=self.raw(at)?;let (m,std)=self.basis?;
        if at.checked_sub(self.history.back()?.at)?>2*SEC{return None}
        let ratio=if self.points_mode{1.0}else{1.0+m/10000.0};if !(0.9..=1.1).contains(&ratio){return None}
        let refs=[b.mid() as f64*fx,y.mid() as f64*fx];let reference=(refs[0]+refs[1])*0.5;
        let fair=reference/ratio;let delta=d.mid() as f64;
        let long_target=if self.points_mode{b.ask as f64-EXIT_POINTS*MICRO}else{b.bid.min(y.bid) as f64*fx/ratio*(1.0-EXIT_RESIDUAL_BPS/10000.0)};
        let short_target=if self.points_mode{b.bid as f64+EXIT_POINTS*MICRO}else{b.ask.max(y.ask) as f64*fx/ratio*(1.0+EXIT_RESIDUAL_BPS/10000.0)};
        Some(View{fair,long_target,short_target,gap_bps:bps(fair,delta),std_bps:std,reference,refs,delta,depth:self.depth(at),points_mode:self.points_mode,raw_long_points:(b.bid-d.ask) as f64/MICRO,raw_short_points:(d.bid-b.ask) as f64/MICRO,raw_long_exit_points:(b.ask-d.bid) as f64/MICRO,raw_short_exit_points:(d.ask-b.bid) as f64/MICRO})
    }
    fn previous(&self,at:u64,window:u64)->Option<Sample>{
        let target=at.checked_sub(window.max(SEC))?;
        self.history.iter().rev().find(|s|s.at<=target&&target-s.at<=3*SEC).copied()
    }
    fn confirms(&self,kind:Kind,at:u64,v:View,side:i8)->bool{
        let Some(p)=self.previous(at,kind.window())else{return false};
        let s=side as f64;let dr=bps(v.delta,p.delta);let rr=bps(v.reference,p.reference);
        let both=if self.binance_only{s*bps(v.refs[0],p.refs[0])>0.5}else{v.refs.iter().zip(p.refs).all(|(n,o)|s*bps(*n,o)>0.5)};
        let lead=s*(rr-dr)>1.0;
        let rf=|i|flow(&self.ofi[i],at,5*SEC).unwrap_or(0.0)*s;
        let tf=|i|flow(&self.trades[i],at,kind.window().max(5*SEC)).unwrap_or(0.0)*s;
        let ref_book=if self.binance_only{self.quotes[1].is_some_and(|b|s*imbalance(b)>0.05)}else{self.quotes[1].zip(self.quotes[2]).is_some_and(|(b,y)|s*(imbalance(b)+imbalance(y))*0.5>0.05)};
        let depth_imb=v.depth.is_some_and(|(b,a)|s*(b-a)/(b+a)>0.15);
        let depletion=|opposite:bool|v.depth.zip(p.depth).is_some_and(|((b,a),(pb,pa))|{
            if (side>0)^opposite{a<pa*0.65}else{b<pb*0.65}
        });
        match kind{
            Kind::CrossImpact=>both&&lead,
            Kind::OrderFlow=>lead&&rf(0)>0.10&&(self.binance_only||rf(1)>0.10)&&ref_book,
            Kind::TradeFlow=>lead&&tf(1)>0.15&&(self.binance_only||tf(2)>0.15),
            Kind::MultiDepth=>depth_imb&&lead&&ref_book&&self.depth_ofi.iter().filter(|q|flow(q,at,kind.window()).is_some_and(|x|s*x>0.10)).count()>=3,
            Kind::Spread=>v.gap_bps.abs()>=2.0*v.std_bps.max(1.0),
            Kind::Sweep=>s*dr< -1.0&&rr.abs()<dr.abs()*0.5&&tf(0)< -0.15&&depletion(true),
            Kind::Vacuum=>both&&lead&&depletion(false),
            Kind::Momentum=>both&&lead&&s*rr>3.0,
            Kind::Reversion=>s*dr< -2.0&&rr.abs()<dr.abs()*0.5,
            Kind::Breakout=>{
                let start=at.saturating_sub(kind.window());let mut hi=f64::NEG_INFINITY;let mut lo=f64::INFINITY;let mut n=0;
                for x in self.history.iter().filter(|x|x.at>=start&&x.at<at.saturating_sub(SEC)){hi=hi.max(x.reference);lo=lo.min(x.reference);n+=1}
                n>=30&&both&&lead&&(if side>0{v.reference>hi}else{v.reference<lo})
            }
        }
    }
    // Replay-only accessors: cached quotes are causal and must still be fresh
    // at the simulated decision/fill event. No Bybit or FX input in points mode.
    pub(super) fn delta_quote(&self,at:u64)->Option<Quote>{self.quotes[0].filter(|q|quote_ok(*q,at))}
    pub(super) fn point_pair(&self,at:u64)->Option<crate::leadlag::Signal>{
        let (d,[b,_],_)=self.raw(at)?;
        crate::leadlag::Signal::new(crate::leadlag::Asset::Btc,b,d,at)
    }
    pub(super) fn control_edge(&self,at:u64,q:Quote,maker:bool,fee:f64)->Option<Edge>{
        use crate::leadlag::Action;
        let pair=self.point_pair(at)?;
        let side=match pair.evaluate().flat{Action::OpenLong=>1,Action::OpenShort=>-1,_=>return None};
        let next=self.funding_at(at)?;
        if next<=at.saturating_add(10*SEC){return None}
        // Exact original entry rule, without extra confirmation or cost
        // gate. Common funding protection and identical fill model apply.
        let fair=pair.binance.mid() as f64;
        let target=if side>0{pair.binance.ask as f64-EXIT_POINTS*MICRO}else{pair.binance.bid as f64+EXIT_POINTS*MICRO};
        let target=target*(1.0-side as f64*SLIP);
        let price=entry_price(q,side,maker);
        let expected=((target-price)*side as f64-price*fee-target*FEE)/price*10000.0;
        Some(Edge{side,fair,gap_bps:bps(fair,q.mid() as f64),expected_bps:expected,funding_at:next})
    }
    pub(super) fn raw_gap_points(&self,v:View)->f64{v.raw_long_points.max(v.raw_short_points).max(0.0)}
    pub(super) fn gate_points(&self,v:View,side:i8)->bool{!self.points_mode||(if side>0{v.raw_long_points}else{v.raw_short_points})>=ENTRY_POINTS}
    pub fn edge(&self,kind:Kind,at:u64,q:Quote,maker:bool,entry_fee:f64)->Option<Edge>{
        let v=self.view(at)?;let side=if v.gap_bps>0.0{1}else{-1};
        let (ft,next)=self.funding?;
        if ft>at||at-ft>300*SEC||next<=at.saturating_add(kind.hold()+10*SEC){return None}
        if !self.gate_points(v,side)||!self.confirms(kind,at,v,side){return None}
        let price=entry_price(q,side,maker);
        let expected=expected_bps(price,side,v,entry_fee)?;
        (expected>=MIN_EDGE_BPS).then_some(Edge{side,fair:v.fair,gap_bps:v.gap_bps,expected_bps:expected,funding_at:next})
    }
    pub fn recheck(&self,at:u64,edge:Edge,price:f64,entry_fee:f64)->bool{
        self.view(at).is_some_and(|v|expected_bps(price,edge.side,v,entry_fee).is_some_and(|x|x>=MIN_EDGE_BPS))&&
            self.funding.is_some_and(|(seen,next)|seen<=at&&at-seen<=300*SEC&&next==edge.funding_at&&next>at)
    }
    // Observational diagnostics only: same ordering and predicates as the
    // production edge gate. Independent cost statistics do not bypass gates.
    pub(super) fn gate_status(&self,at:u64)->Result<View,&'static str>{
        let [Some(d),Some(b),y]=self.quotes else{return Err("missing_quote")};
        let y=if self.binance_only{b}else{y.ok_or("missing_quote")?};
        if ![d,b,y].iter().all(|q|quote_ok(*q,at)){return Err("stale_or_invalid_quote")}
        if !self.points_mode{
            let Some((ft,fx))=self.fx else{return Err("missing_fx")};
            if ft>at||at-ft>FX_AGE{return Err("stale_fx")}
            if !(0.9..=1.1).contains(&(fx as f64/1e6)){return Err("invalid_fx")}
        }
        if !self.binance_only&&bps(b.mid() as f64,y.mid() as f64).abs()>MAX_REF_DISAGREEMENT_BPS{return Err("reference_disagreement")}
        if self.basis.is_none(){return Err("basis_warmup")}
        self.view(at).ok_or("basis_stale_or_invalid")
    }
    pub(super) fn gate_funding(&self,kind:Kind,at:u64)->Result<(),&'static str>{
        let Some((ft,next))=self.funding else{return Err("missing_funding")};
        if ft>at||at-ft>300*SEC{return Err("stale_funding")}
        if next<=at.saturating_add(kind.hold()+10*SEC){return Err("funding_too_close")}
        Ok(())
    }
    pub(super) fn gate_confirm(&self,kind:Kind,at:u64,v:View,side:i8)->Result<(),&'static str>{
        if self.previous(at,kind.window()).is_none(){return Err("strategy_history_missing")}
        if kind.needs_depth()&&v.depth.is_none(){return Err("strategy_depth_missing")}
        if self.confirms(kind,at,v,side){Ok(())}else{Err("strategy_confirmation")}
    }
    pub(super) fn gate_cost(&self,q:Quote,v:View,side:i8,maker:bool,fee:f64)->Option<f64>{
        expected_bps(entry_price(q,side,maker),side,v,fee)
    }
    pub(super) fn gate_min_edge()->f64{MIN_EDGE_BPS}
    pub(super) fn reference_disagreement(&self,at:u64)->Option<f64>{
        if self.binance_only{return None}
        let b=self.quotes[1]?;let y=self.quotes[2]?;
        if !quote_ok(b,at)||!quote_ok(y,at){return None}
        Some(bps(b.mid() as f64,y.mid() as f64).abs())
    }
    pub fn ready(&self,at:u64)->bool{self.view(at).is_some()&&self.funding_at(at).is_some_and(|next|next>at)}
}
pub(super) fn entry_price(q:Quote,side:i8,maker:bool)->f64{
    match (side>0,maker){(true,true)=>q.bid as f64,(false,true)=>q.ask as f64,(true,false)=>q.ask as f64*(1.0+SLIP),(false,false)=>q.bid as f64*(1.0-SLIP)}
}
pub(super) fn exit_price(q:Quote,side:i8)->f64{if side>0{q.bid as f64*(1.0-SLIP)}else{q.ask as f64*(1.0+SLIP)}}
fn expected_bps(entry:f64,side:i8,v:View,fee:f64)->Option<f64>{
    if side as f64*v.gap_bps<=0.0||entry<=0.0{return None}
    let target=if side>0{v.long_target*(1.0-SLIP)}else{v.short_target*(1.0+SLIP)};
    let net=(target-entry)*side as f64-entry*fee-target*FEE;
    Some(net/entry*10000.0)
}
pub(super) fn exit_reason(at:u64,entry_at:u64,entry:f64,edge:Edge,view:Option<View>,q:Quote,hold:u64,fee:f64)->Option<&'static str>{
    let p=exit_price(q,edge.side);
    let net_bps=((p-entry)*edge.side as f64-entry*fee-p*FEE)/entry*10000.0;
    // Stop and expiry are emergency risk controls, not entry predictions.
    if net_bps<= -25.0{return Some("risk_stop_25bps")}
    if at>=edge.funding_at.saturating_sub(2*SEC){return Some("funding_boundary_exit")}
    if at>=entry_at.saturating_add(hold){return Some("maximum_hold")}
    let Some(v)=view else{return Some("reference_stale")};
    if if v.points_mode{(if edge.side>0{v.raw_long_exit_points}else{v.raw_short_exit_points})<=EXIT_POINTS}else{edge.side as f64*v.gap_bps<=EXIT_RESIDUAL_BPS}{return Some("converged")}
    if edge.side as f64*bps(v.fair,edge.fair)< -edge.gap_bps.abs()*0.5{return Some("reference_invalidation")}
    None
}
#[cfg(test)]
mod tests{
    use super::*;
    fn q(mid:i64,at:u64)->Quote{Quote{bid:mid-50_000,ask:mid+50_000,bid_size:2*SIZE_SCALE,ask_size:2*SIZE_SCALE,exchange_ns:at,received_ns:at,sequence:at}}
    fn setup()->(Engine,u64){
        let mut e=Engine::default();let t=1000*SEC;
        for n in 0..=120{
            let a=t+n*SEC;e.update(a,&Decoded::Fx(1_000_000));
            for v in [Venue::Binance,Venue::Bybit,Venue::Delta]{e.update(a,&Decoded::Quote(v,q(50_000_000_000,a)));}
        }
        e.update(t+120*SEC,&Decoded::Funding(Some((t+3600*SEC,3600*SEC,0))));
        (e,t+120*SEC+100*MS)
    }
    #[test]fn raw_points_mode_exact_entry_exit_and_no_fx_requirement(){
        let mut e=Engine::points();let t=1000*SEC;
        for n in 0..=120{
            let a=t+n*SEC;
            for v in [Venue::Binance,Venue::Delta]{e.update(a,&Decoded::Quote(v,q(50_000_000_000,a)));}
        }
        let t=t+120*SEC+100*MS;e.update(t,&Decoded::Funding(Some((t+3600*SEC,3600*SEC,0))));
        let d=q(50_000_000_000,t);
        e.update(t,&Decoded::Quote(Venue::Binance,q(50_100_000_000,t)));
        e.update(t,&Decoded::Quote(Venue::Delta,d));
        assert!(!e.gate_points(e.view(t).unwrap(),1));
        let n=t+100*MS;let d=q(50_000_000_000,n);
        e.update(n,&Decoded::Quote(Venue::Binance,q(50_100_100_000,n)));e.update(n,&Decoded::Quote(Venue::Delta,d));
        let edge=e.edge(Kind::Spread,n,d,false,FEE).unwrap();assert_eq!(edge.side,1);
        let x=n+100*MS;let d=q(50_075_200_000,x);
        e.update(x,&Decoded::Quote(Venue::Delta,d));
        assert_eq!(exit_reason(x,n,entry_price(q(50_000_000_000,n),1,false),edge,e.view(x),d,60*SEC,FEE),Some("converged"));
        e.clear();assert!(e.is_points());
    }
    #[test]fn binance_only_ignores_bybit_and_preserves_cost_gate(){
        let mut e=Engine::binance_only();let t=1000*SEC;
        for n in 0..=120{
            let a=t+n*SEC;e.update(a,&Decoded::Fx(1_000_000));
            for v in [Venue::Binance,Venue::Delta]{e.update(a,&Decoded::Quote(v,q(50_000_000_000,a)));}
        }
        let t=t+120*SEC+100*MS;
        e.update(t,&Decoded::Funding(Some((t+3600*SEC,3600*SEC,0))));
        assert!(e.update(t,&Decoded::Gap(3)));
        e.update(t,&Decoded::Quote(Venue::Bybit,q(55_000_000_000,t)));
        e.update(t,&Decoded::Quote(Venue::Binance,q(50_010_000_000,t)));
        let d=q(50_000_000_000,t);e.update(t,&Decoded::Quote(Venue::Delta,d));
        assert!(e.ready(t));assert!(e.edge(Kind::Spread,t,d,false,FEE).is_none());
        let n=t+100*MS;e.update(n,&Decoded::Quote(Venue::Binance,q(50_100_000_000,n)));
        let d=q(50_000_000_000,n);e.update(n,&Decoded::Quote(Venue::Delta,d));
        assert!(e.edge(Kind::Spread,n,d,false,FEE).is_some());
        e.clear();assert!(e.is_binance_only());assert!(e.ignores(&Decoded::Gap(3)));
    }
    #[test]fn prior_basis_and_cost_filter(){
        let (mut e,t)=setup();
        for v in [Venue::Binance,Venue::Bybit]{e.update(t,&Decoded::Quote(v,q(50_100_000_000,t)));}
        let d=q(50_000_000_000,t);e.update(t,&Decoded::Quote(Venue::Delta,d));
        let edge=e.edge(Kind::Spread,t,d,false,FEE).unwrap();assert_eq!(edge.side,1);assert!(edge.expected_bps>1.0);
        assert!(!e.recheck(t,edge,50_099_000_000.0,FEE));
        assert!(e.view(t+QUOTE_AGE+1).is_none());
        e.update(t,&Decoded::Gap(1));assert!(!e.ready(t));
    }
    #[test]fn no_trade_when_cost_exceeds_gap(){
        let (mut e,t)=setup();for v in [Venue::Binance,Venue::Bybit]{e.update(t,&Decoded::Quote(v,q(50_010_000_000,t)));}
        let d=q(50_000_000_000,t);e.update(t,&Decoded::Quote(Venue::Delta,d));
        assert!(e.edge(Kind::Spread,t,d,false,FEE).is_none());
    }
    #[test]fn convergence_exit_not_timer(){
        let (mut e,t)=setup();for v in [Venue::Binance,Venue::Bybit]{e.update(t,&Decoded::Quote(v,q(50_100_000_000,t)));}
        let d=q(50_000_000_000,t);e.update(t,&Decoded::Quote(Venue::Delta,d));let edge=e.edge(Kind::Spread,t,d,false,FEE).unwrap();
        let n=t+100*MS;for v in [Venue::Binance,Venue::Bybit,Venue::Delta]{e.update(n,&Decoded::Quote(v,q(50_100_000_000,n)));}
        assert_eq!(exit_reason(n,t,entry_price(d,1,false),edge,e.view(n),q(50_100_000_000,n),60*SEC,FEE),Some("converged"));
    }
}
