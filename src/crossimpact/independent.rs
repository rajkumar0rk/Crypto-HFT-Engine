//! Predeclared, causal independent price-point research signals. Targets
//! are heuristic projections, not fitted or calibrated expected returns.
//! S1 and S5 alone read Binance. All other signals use Delta-only state.
use super::*;
use super::dislocation::{self,Edge};
use crate::Side;
const MICRO:f64=1e6;
#[derive(Clone,Copy,Default)]
struct Bucket{at:u64,mid:f64,hi:f64,lo:f64,ofi:f64,ofi_total:f64,trade:f64,volume:f64,depth:Option<(f64,f64)>,depth_ofi:[f64;5]}
#[derive(Clone,Copy,Default)]
struct Stats{first:f64,hi:f64,lo:f64,mean:f64,sd:f64,ofi:f64,trade:f64,volume:f64,depth_ofi:[f64;5],depth:Option<(f64,f64)>,n:usize}
#[derive(Default)]
struct History{past:VecDeque<Bucket>,cur:Option<Bucket>,stats:[Stats;4]}
impl History{
    fn roll(&mut self,at:u64,mid:f64,depth:Option<(f64,f64)>){
        let t=at/SEC*SEC;
        if self.cur.is_some_and(|x|x.at==t){return}
        if let Some(x)=self.cur.take(){self.past.push_back(x)}
        while self.past.front().is_some_and(|x|t.saturating_sub(x.at)>300*SEC){self.past.pop_front();}
        for (i,w) in [5,15,60,300].into_iter().enumerate(){
            let mut s=Stats{hi:f64::NEG_INFINITY,lo:f64::INFINITY,..Stats::default()};
            let(mut sum,mut sq,mut f,mut ft,mut tr)=(0.0,0.0,0.0,0.0,0.0);
            for b in self.past.iter().filter(|b|b.at>=t.saturating_sub(w*SEC)){
                if s.n==0{s.first=b.mid;s.depth=b.depth}
                s.n+=1;sum+=b.mid;sq+=b.mid*b.mid;s.hi=s.hi.max(b.hi);s.lo=s.lo.min(b.lo);
                f+=b.ofi;ft+=b.ofi_total;tr+=b.trade;s.volume+=b.volume;
                for j in 0..5{s.depth_ofi[j]+=b.depth_ofi[j]}
            }
            if s.n>0{s.mean=sum/s.n as f64;s.sd=(sq/s.n as f64-s.mean*s.mean).max(0.0).sqrt()}
            s.ofi=if ft>0.0{f/ft}else{0.0};s.trade=if s.volume>0.0{tr/s.volume}else{0.0};
            self.stats[i]=s;
        }
        self.cur=Some(Bucket{at:t,mid,hi:mid,lo:mid,depth,..Bucket::default()});
    }
    fn quote(&mut self,at:u64,q:Quote,prev:Option<Quote>,depth:Option<(f64,f64)>){
        let mid=q.mid() as f64;self.roll(at,mid,depth);
        let c=self.cur.as_mut().unwrap();c.mid=mid;c.hi=c.hi.max(mid);c.lo=c.lo.min(mid);c.depth=depth;
        if let Some(p)=prev{
            let b=if q.bid>p.bid{q.bid_size as f64}else if q.bid==p.bid{(q.bid_size-p.bid_size)as f64}else{-(p.bid_size as f64)};
            let a=if q.ask<p.ask{q.ask_size as f64}else if q.ask==p.ask{(q.ask_size-p.ask_size)as f64}else{-(p.ask_size as f64)};
            c.ofi+=b-a;c.ofi_total+=b.abs()+a.abs();
        }
    }
}
#[derive(Default)]
pub(super) struct Signals{
    delta:Option<Quote>,reference:Option<Quote>,local:History,binance:History,basis:History,
    depth:Option<(u64,crate::depth::Levels)>,last_trade:u64,
}
fn sign(x:f64)->i8{if x>0.0{1}else if x<0.0{-1}else{0}}
fn imbalance(b:f64,a:f64)->f64{(b-a)/(b+a).max(1.0)}
fn enough(s:Stats,n:usize)->bool{s.n>=n&&s.first.is_finite()&&s.first!=0.0}
impl Signals{
    pub fn uses_reference(k:Kind)->bool{matches!(k,Kind::CrossImpact|Kind::Spread)}
    pub fn update(&mut self,at:u64,d:&Decoded){
        match d{
            Decoded::Gap(0)=>{*self=Self::default()},
            Decoded::Gap(1)=>{self.reference=None;self.binance=History::default();self.basis=History::default()},
            Decoded::Quote(Venue::Delta,q)=>{
                let q=Quote{received_ns:at,..*q};
                if !dislocation::quote_ok(q,at){self.delta=None;return}
                if self.delta.is_some_and(|p|q.exchange_ns<p.exchange_ns){*self=Self::default();return}
                let dep=self.depth.filter(|(t,_)|at.saturating_sub(*t)<=500*MS).map(|(_,l)|l.totals());
                self.local.quote(at,q,self.delta,dep);self.delta=Some(q);
            },
            Decoded::Quote(Venue::Binance,q)=>{
                let q=Quote{received_ns:at,..*q};
                if !dislocation::quote_ok(q,at){self.reference=None;return}
                if self.reference.is_some_and(|p|q.exchange_ns<p.exchange_ns){self.reference=None;self.binance=History::default();self.basis=History::default();return}
                self.binance.quote(at,q,self.reference,None);self.reference=Some(q);
            },
            Decoded::DeltaTrade(t)=>{
                if t.exchange_ns>at||at-t.exchange_ns>2*SEC||t.exchange_ns<self.last_trade||t.size<=0{return}
                self.last_trade=t.exchange_ns;
                if let Some(q)=self.delta.filter(|q|dislocation::quote_ok(*q,at)){
                    let dep=self.depth.filter(|(t,_)|at.saturating_sub(*t)<=500*MS).map(|(_,l)|l.totals());
                    self.local.roll(at,q.mid()as f64,dep);
                    if let Some(c)=self.local.cur.as_mut(){let v=t.size as f64;c.volume+=v;c.trade+=if t.aggressor==Side::Long{v}else{-v}}
                }
            },
            Decoded::Depth(next)=>{
                let prev=self.depth;
                if let Some(q)=self.delta.filter(|q|dislocation::quote_ok(*q,at)){
                    self.local.roll(at,q.mid()as f64,next.map(|l|l.totals()));
                    if let Some(c)=self.local.cur.as_mut(){
                        if let (Some((t,p)),Some(n))=(prev,*next){if at.saturating_sub(t)<=SEC{for (i,x) in n.ofi(&p).into_iter().enumerate(){c.depth_ofi[i]+=x}}}
                        c.depth=next.map(|l|l.totals());
                    }
                }
                self.depth=next.map(|l|(at,l));
            },_=>{}
        }
        if matches!(d,Decoded::Quote(Venue::Delta|Venue::Binance,_)){
            if let (Some(q),Some(b))=(self.delta.filter(|q|dislocation::quote_ok(*q,at)),self.reference.filter(|q|dislocation::quote_ok(*q,at))){
                let gap=b.mid()as f64-q.mid()as f64;
                self.basis.roll(at,gap,None);let c=self.basis.cur.as_mut().unwrap();c.mid=gap;c.hi=c.hi.max(gap);c.lo=c.lo.min(gap);
            }
        }
    }
    pub fn reference_ready(&self,at:u64)->bool{self.reference.is_some_and(|q|dislocation::quote_ok(q,at))}
    // Return side and a fixed price target, calculated entirely from observed
    // movements, ranges and imbalance. No mandatory cross-market gap.
    pub fn target(&self,k:Kind,at:u64,q:Quote)->Option<(i8,f64)>{
        let mid=q.mid()as f64;
        let [s5,s15,s60,s300]=self.local.stats;
        let c=self.local.cur?;
        let book=imbalance(q.bid_size as f64,q.ask_size as f64);
        let dep=self.depth.filter(|(t,_)|at.saturating_sub(*t)<=500*MS).map(|(_,l)|l.totals());
        let range=|s:Stats|(s.hi.max(mid)-s.lo.min(mid)).max(0.0);
        let momentum=|s:Stats|mid-s.first;
        let continuation=|dir:i8,dist:f64|(dir,mid+dir as f64*dist);
        let (dir,target)=match k{
            Kind::CrossImpact=>{
                let b=self.reference.filter(|q|dislocation::quote_ok(*q,at))?;
                let bs=self.binance.stats[0];if !enough(bs,4)||!enough(s5,4){return None}
                let lead=(b.mid()as f64-bs.first)-momentum(s5);
                let dir=sign(lead);if (b.mid()as f64-bs.first)*(dir as f64)<5.0*MICRO{return None}
                continuation(dir,lead.abs())
            },
            Kind::OrderFlow=>{
                if !enough(s5,4)||!enough(s15,10){return None}
                let f=(s5.ofi+c.ofi/(c.ofi_total.max(1.0)))*0.5;
                let dir=sign(f);if f.abs()<0.25||book*(dir as f64)<0.15{return None}
                continuation(dir,range(s15)*f.abs().min(1.0))
            },
            Kind::TradeFlow=>{
                if !enough(s15,10)||!enough(s60,45)||s15.volume<=0.0{return None}
                let f=s15.trade;let dir=sign(f);if f.abs()<0.35||momentum(s15)*(dir as f64)<=0.0{return None}
                continuation(dir,range(s60)*f.abs().min(1.0))
            },
            Kind::MultiDepth=>{
                let (b,a)=dep?;if !enough(s15,10)||!enough(s60,45){return None}
                let f=imbalance(b,a);let dir=sign(f);if f.abs()<0.25||s15.depth_ofi.iter().filter(|x|**x*dir as f64>0.10).count()<3{return None}
                continuation(dir,range(s60)*f.abs().min(1.0))
            },
            Kind::Spread=>{
                let b=self.reference.filter(|q|dislocation::quote_ok(*q,at))?;
                let s=self.basis.stats[2];if s.n<45{return None}
                let deviation=b.mid()as f64-mid-s.mean;
                if deviation.abs()<2.0*s.sd.max(MICRO){return None}
                continuation(sign(deviation),deviation.abs())
            },
            Kind::Sweep=>{
                if !enough(s15,10)||!enough(s60,45){return None}
                let (b,a)=dep?;let (pb,pa)=s15.depth?;
                let dir=-sign(momentum(s15));
                if dir==0||s15.trade*dir as f64> -0.25{return None}
                let depleted=if dir>0{b<pb*0.65}else{a<pa*0.65};
                let reversed=if dir>0{mid>c.lo+2.0*MICRO}else{mid<c.hi-2.0*MICRO};
                if !depleted||!reversed||book*(dir as f64)<=0.0{return None}
                (dir,s60.mean)
            },
            Kind::Vacuum=>{
                if !enough(s15,10)||!enough(s60,45){return None}
                let (b,a)=dep?;let (pb,pa)=s15.depth?;
                let dir=if a<pa*0.65&&b>=pb*0.8{1}else if b<pb*0.65&&a>=pa*0.8{-1}else{return None};
                if book*(dir as f64)<0.15{return None}
                continuation(dir,range(s60))
            },
            Kind::Momentum=>{
                if !enough(s15,10)||!enough(s60,45){return None}
                let m=momentum(s15);let dir=sign(m);
                if m.abs()<5.0*MICRO||m*momentum(s60)<=0.0||m.abs()<range(s60)*0.25{return None}
                continuation(dir,m.abs())
            },
            Kind::Reversion=>{
                if !enough(s60,45)||!enough(s300,225){return None}
                let dev=mid-s300.mean;let dir=-sign(dev);
                if dev.abs()<2.0*s300.sd.max(MICRO)||momentum(s5)*(dir as f64)<=0.0{return None}
                (dir,s300.mean)
            },
            Kind::Breakout=>{
                if !enough(s60,45)||!enough(s300,225){return None}
                let dir=if mid>s60.hi+MICRO{1}else if mid<s60.lo-MICRO{-1}else{return None};
                if momentum(s15)*(dir as f64)<=0.0{return None}
                continuation(dir,(s60.hi-s60.lo).max(0.0))
            }
        };
        if dir==0||!target.is_finite()||target<=0.0||(target-mid)*(dir as f64)<=0.0{return None}
        Some((dir,target))
    }
    pub fn edge(k:Kind,at:u64,q:Quote,target:(i8,f64),maker:bool,fee:f64,funding:Option<u64>)->Option<Edge>{
        let (side,fair)=target;let funding_at=funding?;
        if funding_at<=at.saturating_add(k.hold()+10*SEC){return None}
        let price=dislocation::entry_price(q,side,maker);
        let exit=fair*(1.0-side as f64*SLIP);
        let net=((exit-price)*side as f64-price*fee-exit*FEE)/price*10000.0;
        (net>=1.0).then_some(Edge{side,fair,gap_bps:(fair/q.mid()as f64-1.0)*10000.0,expected_bps:net,funding_at})
    }
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn local_momentum_without_binance(){
        let mut s=Signals::default();
        for i in 0..=80{let at=(1000+i)*SEC;let p=50_000_000_000+2_000_000*i as i64;
            s.update(at,&Decoded::Quote(Venue::Delta,Quote{bid:p,ask:p+100_000,bid_size:SIZE_SCALE*10,ask_size:SIZE_SCALE*5,received_ns:at,exchange_ns:at,sequence:i}));}
        let at=1080*SEC;let q=s.delta.unwrap();
        assert!(s.target(Kind::Momentum,at,q).is_some());
        assert!(s.target(Kind::CrossImpact,at,q).is_none());
        s.update(at,&Decoded::Gap(1));assert!(s.target(Kind::Momentum,at,q).is_some());
    }
    #[test]fn fee_gate_in_points(){
        let q=Quote{bid:50_000_000_000,ask:50_000_100_000,bid_size:SIZE_SCALE*10,ask_size:SIZE_SCALE*10,received_ns:SEC,exchange_ns:SEC,sequence:1};
        assert!(Signals::edge(Kind::Momentum,SEC,q,(1,50_010_000_000.0),false,FEE,Some(3600*SEC)).is_none());
        assert!(Signals::edge(Kind::Momentum,SEC,q,(1,50_100_000_000.0),false,FEE,Some(3600*SEC)).is_some());
    }
}
