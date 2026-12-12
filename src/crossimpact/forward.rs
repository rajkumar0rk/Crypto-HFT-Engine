//! Live-only causal learning and separate paper accounts. Rolling market
//! windows and matured training labels are memory-only; no raw recording.
//! This is experimental research, never an authenticated order source.
use super::*;
use crate::{Side,maker::{Resting,Trade}};
const MIN_LABELS:u64=100;
const MAX_PENDING:usize=128;
const MAKER_FEE:f64=0.000236;
const MAKER_WAIT:u64=5*SEC;
const FUNDING:u64=8*3600*SEC;
const CAP:f64=100.0;
const RISK:f64=10.0;
mod s9;
use s9::{Evidence,Variant};
#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
enum Mode{Taker,MakerEntry}
impl Mode{fn label(self)->&'static str{match self{Self::Taker=>"forward-taker",Self::MakerEntry=>"forward-maker-entry"}}}
#[derive(Clone,Copy,Serialize,Deserialize)]
struct Order{side:i8,signal_at:u64,ready:u64,expires:u64,limit:i64,resting:Option<Resting>}
#[derive(Clone,Copy,Serialize,Deserialize)]
struct Position{side:i8,entry_at:u64,entry_price:f64,entry_fee:f64}
#[derive(Clone,Serialize,Deserialize)]
struct Receipt{seq:u64,side:i8,entry_ns:u64,exit_ns:u64,entry_price:f64,exit_price:f64,gross:f64,fees:f64,net:f64,reason:String}
#[derive(Serialize,Deserialize)]
struct Account{
    mode:Mode,order:Option<Order>,position:Option<Position>,
    signals:u64,entries:u64,closed:u64,wins:u64,rejected:u64,net:f64,fees:f64,peak:f64,dd:f64,
    halted:bool,reason:Option<String>,gap_exit:bool,unresolved:u64,last_receipt:Option<Receipt>,
    #[serde(default)] evidence:Evidence,
    #[serde(default)] review_retired:bool
}
impl Account{
    fn new(mode:Mode)->Self{Self{mode,order:None,position:None,signals:0,entries:0,closed:0,wins:0,rejected:0,net:0.0,fees:0.0,peak:0.0,dd:0.0,halted:false,reason:None,gap_exit:false,unresolved:0,last_receipt:None,evidence:Evidence::default(),review_retired:false}}
    fn marker(&self)->(u64,u64,u64,bool,bool,bool,u64){(self.entries,self.closed,self.rejected,self.order.is_some(),self.halted,self.gap_exit,self.unresolved)}
    fn gap(&mut self){if let Some(o)=self.order.take(){self.rejected+=1;self.evidence.event("reject",o.signal_at,json!({"reason":"market_gap_or_retirement","timestamp_kind":"original_signal"}));}if self.position.is_some(){self.gap_exit=true;}}
    fn retire_unprofitable(&mut self){if self.closed==0||self.net<=0.0{self.review_retired=true;self.gap();}}
    fn cost(&self)->f64{match self.mode{Mode::Taker=>FEE,Mode::MakerEntry=>MAKER_FEE}}
    fn signal(&mut self,at:u64,q:Quote,side:i8,hold:u64){
        if self.review_retired||self.halted||self.order.is_some()||self.position.is_some()||side==0{return}
        // Avoid opening within a full hold + entry window of unknown funding.
        if at/FUNDING!=at.saturating_add(hold+MAKER_WAIT+2*SEC)/FUNDING{return}
        let limit=if side>0{q.bid}else{q.ask};
        let cost=q.ask as f64*1e-9*(1.0+FEE+SLIP);
        if cost>CAP+self.net{return}
        self.signals+=1;
        self.order=Some(Order{side,signal_at:at,ready:at+LATENCY,expires:at+if self.mode==Mode::Taker{TIMEOUT}else{MAKER_WAIT},limit,resting:None});
    }
    fn enter(&mut self,at:u64,price:f64,side:i8){
        let fee=price*self.cost()*1e-9;
        if price*1e-9+fee>CAP+self.net{self.order=None;self.rejected+=1;return}
        self.order=None;self.entries+=1;
        self.position=Some(Position{side,entry_at:at,entry_price:price,entry_fee:fee});
    }
    fn close(&mut self,at:u64,price:f64,reason:&str){self.close_with_fee(at,price,reason,FEE);}
    fn close_with_fee(&mut self,at:u64,price:f64,reason:&str,exit_fee:f64){
        let Some(p)=self.position else{return};
        if at/FUNDING!=p.entry_at/FUNDING{
            if self.unresolved==0{self.unresolved+=1;}
            self.halted=true;self.reason=Some("funding_boundary_unknown".into());return
        }
        let gross=(price-p.entry_price)*p.side as f64*1e-9;
        let fees=p.entry_fee+price*exit_fee*1e-9;let net=gross-fees;
        self.closed+=1;self.wins+=u64::from(net>0.0);self.net+=net;self.fees+=fees;self.peak=self.peak.max(self.net);self.dd=self.dd.max(self.peak-self.net);
        self.last_receipt=Some(Receipt{seq:self.closed,side:p.side,entry_ns:p.entry_at,exit_ns:at,entry_price:p.entry_price*1e-6,exit_price:price*1e-6,gross,fees,net,reason:reason.into()});
        self.position=None;self.gap_exit=false;
        if self.net<=-RISK||self.dd>=RISK{self.halted=true;self.reason=Some("paper_risk_limit".into());}
    }
    fn quote(&mut self,at:u64,q:Quote,hold:u64){
        if self.halted{return}
        if let Some(p)=self.position{
            // A gap does not create a fictitious fill. Exit on the first
            // fresh executable quote after the planned hold.
            if at>=p.entry_at.saturating_add(hold+LATENCY){
                let (depth,price)=if p.side>0{(q.bid_size,q.bid as f64*(1.0-SLIP))}else{(q.ask_size,q.ask as f64*(1.0+SLIP))};
                if depth>=SIZE_SCALE{let reason=if self.gap_exit{"gap_recovery_exit"}else{"timed_exit"};self.close(at,price,reason);}
            }
            return
        }
        let Some(mut o)=self.order else{return};
        if at>o.expires{self.order=None;self.rejected+=1;return}
        if at<o.ready{return}
        if self.mode==Mode::Taker{
            let(depth,price)=if o.side>0{(q.ask_size,q.ask as f64*(1.0+SLIP))}else{(q.bid_size,q.bid as f64*(1.0-SLIP))};
            if depth>=SIZE_SCALE{self.enter(at,price,o.side);}
        }else if o.resting.is_none(){
            let side=if o.side>0{Side::Long}else{Side::Short};
            // Activate only if still passive at the originally observed price.
            // Count all displayed queue ahead plus our own lot. No touch fills.
            if let Some(r)=Resting::activate(side,o.limit,q,o.expires,0,0){o.resting=Some(r);self.order=Some(o)}
            else{self.order=None;self.rejected+=1;}
        }else{
            // Do not infer that queue cancellations filled us; cancel if our
            // price is no longer the same-side best quote.
            let same=if o.side>0{q.bid==o.limit}else{q.ask==o.limit};
            if !same{self.order=None;self.rejected+=1;}
        }
    }
    fn trade(&mut self,at:u64,t:&Trade){
        let Some(mut o)=self.order else{return};
        if self.halted||self.mode!=Mode::MakerEntry{return}
        if at>o.expires{self.order=None;self.rejected+=1;return}
        let Some(mut r)=o.resting else{return};
        if r.trade(Trade{at_ns:at,..*t}){self.enter(at,r.price as f64,o.side);}
        else{o.resting=Some(r);self.order=Some(o);}
    }
    fn report(&self,kind:Kind,learn:&Learner,now:u64)->Value{
        let state=if self.halted{"forward-risk-halt"}else if self.position.is_some(){"forward-position"}else if self.order.is_some(){"forward-order"}else if !learn.fresh(now){"forward-warming-or-stale"}else{"forward-paper"};
        json!({"strategy":kind.name(),"mode":self.mode.label(),"state":state,"evaluations":learn.evaluations,"training_labels":learn.labels,"model_ready":learn.fresh(now),"signals":self.signals,"entries":self.entries,"closed":self.closed,"wins":self.wins,"rejected":self.rejected,"net_micro":(self.net*1e6).round().to_string(),"fees_micro":(self.fees*1e6).round().to_string(),"funding_micro":"0","missing_funding_events":self.unresolved,"unresolved":self.unresolved>0||self.gap_exit,"halted":self.halted,"halt_reason":self.reason,"capital_micro":100000000,"hold_seconds":kind.hold()/SEC,"entry_fee_percent":self.cost()*100.0,"exit_fee_percent":FEE*100.0,"maker_fill_model":"trade_print_queue_ahead","live_orders":false,"reliability_validated":false,"last_trade":self.last_receipt,"max_drawdown_usd":self.dd})
    }
}
// The only training state is the rolling sufficient statistics and a bounded
// number of delayed labels. Neither is serialized into the paper checkpoint.
#[derive(Default)]
struct Learner{features:Features,pending:VecDeque<Trial>,a:[[f64;N];N],b:[f64;N],labels:u64,coeff:Option<[f64;N]>,evaluations:u64,last_features:u64,last_label:u64}
impl Learner{
    fn new(kind:Kind)->Self{Self{features:Features{kind,..Features::default()},..Self::default()}}
    fn fresh(&self,now:u64)->bool{self.coeff.is_some()&&now.saturating_sub(self.last_features)<=10*SEC&&now.saturating_sub(self.last_label)<=600*SEC}
    fn gap(&mut self){self.features.clear();self.pending.clear();self.last_features=0;}
    fn observe(&mut self,r:Row){
        let Some(y)=r.label()else{return};
        if !y.is_finite(){return}
        // Exponentially weighted sufficient statistics, no stored historical
        // observations; fixed decay, not tuned on forward outcomes.
        for i in 0..N{self.b[i]=self.b[i]*0.999+r.trial.x[i]*y;for j in 0..N{self.a[i][j]=self.a[i][j]*0.999+r.trial.x[i]*r.trial.x[j];}}
        self.labels+=1;self.last_label=r.end;
        if self.labels>=MIN_LABELS&&(self.coeff.is_none()||self.labels%20==0){self.coeff=solve(self.a,self.b);}
    }
}
#[derive(Serialize,Deserialize)]
pub(crate) struct Forward{
    kind:Kind,accounts:[Account;2],#[serde(skip)] learner:Learner,
    #[serde(default)] focused:bool,
    #[serde(default)] performance_reviewed:bool,
    #[serde(default)] variants:Vec<Variant>,
}
impl Forward{
    pub fn new(kind:Kind)->Self{Self{kind,accounts:[Account::new(Mode::Taker),Account::new(Mode::MakerEntry)],learner:Learner::new(kind),focused:false,performance_reviewed:false,variants:vec![]}}
    pub fn kind(&self)->Kind{self.kind}
    pub fn reset_market(&mut self){self.learner=Learner::new(self.kind);for a in &mut self.accounts{a.gap();}for v in &mut self.variants{v.reset_market();}}
    pub fn focus_s9(&mut self){self.focused=true;for (i,a) in self.accounts.iter_mut().enumerate(){if self.kind!=Kind::Reversion||i==0{a.gap();}}if self.kind==Kind::Reversion&&self.variants.is_empty(){self.variants=s9::variants();}}
    pub fn review_s9_once(&mut self){
        if self.kind!=Kind::Reversion||self.performance_reviewed||!self.focused||self.variants.len()!=12{return}
        self.accounts[1].retire_unprofitable();
        for v in &mut self.variants{v.account.retire_unprofitable();if v.account.review_retired{v.reset_market();}}
        self.performance_reviewed=true;
    }
    fn retained(&self,i:usize)->bool{!self.accounts[i].review_retired&&(!self.focused||(self.kind==Kind::Reversion&&i==1))}
    pub fn marker(&self)->([(u64,u64,u64,bool,bool,bool,u64);2],[u64;2],[(u64,u64,u64,bool,bool,bool,u64,u64);12]){let mut vs=[(0,0,0,false,false,false,0,0);12];for (i,v) in self.variants.iter().take(12).enumerate(){let a=&v.account;let m=a.marker();vs[i]=(m.0,m.1,m.2,m.3,m.4,m.5,m.6,a.evidence.seq)}(self.accounts.each_ref().map(|a|a.marker()),self.accounts.each_ref().map(|a|a.evidence.seq),vs)}
    pub fn active(&self)->usize{self.accounts.iter().enumerate().filter(|(i,a)|self.retained(*i)&&!a.halted).count()+self.variants.iter().filter(|v|!v.account.halted&&!v.account.review_retired).count()}
    pub fn report(&self,now:u64)->Vec<Value>{let mut rows=self.accounts.iter().enumerate().map(|(i,a)|{let mut r=a.report(self.kind,&self.learner,now);r["audit_events"]=json!(a.evidence.seq);r["review_retired"]=json!(a.review_retired);r["retired"]=json!(!self.retained(i));if !self.retained(i){r["state"]=json!(if a.position.is_some(){"retired-draining"}else{"retired"});}r}).collect::<Vec<_>>();rows.extend(self.variants.iter().map(|v|v.report(&self.learner,now)));rows}
    pub fn apply(&mut self,anchor:u64,at:u64,d:&Decoded)->R<()>{
        let utc=anchor.checked_add(at).ok_or("forward clock overflow")?;
        if self.focused&&self.kind!=Kind::Reversion{
            if let Decoded::Quote(Venue::Delta,q)=d{let q=Quote{received_ns:utc,..*q};if s9::valid(q,utc){for a in &mut self.accounts{if a.position.is_some(){a.quote(utc,q,self.kind.hold());}}}}
            return Ok(())
        }
        if self.focused{for v in &mut self.variants{v.apply(utc,d);}}
        match d{
            Decoded::Gap(_)=>{self.learner.gap();for a in &mut self.accounts{a.gap();}},
            Decoded::Depth(l)=>self.learner.features.depth(utc,*l),
            Decoded::Fx(f)=>self.learner.features.fx=Some((utc,*f)),
            Decoded::DeltaTrade(t)=>{
                if t.exchange_ns>utc||utc-t.exchange_ns>2*SEC{return Ok(())}
                self.learner.features.trade(utc,t);for a in &mut self.accounts{let before=a.marker();let order=a.order;let p=a.position;a.trade(utc,t);if self.focused{let after=a.marker();a.evidence.transition(utc,before,order,p,after,a.order,a.position,a.last_receipt.as_ref(),None,true);}}
            },
            Decoded::Quote(v,q)=>{
                let q=Quote{received_ns:utc,..*q};
                if q.exchange_ns>utc||utc-q.exchange_ns>2*SEC||q.bid<=0||q.ask<q.bid||q.bid_size<=0||q.ask_size<=0{return Ok(())}
                if !self.learner.features.update(*v,q){self.learner.gap();for a in &mut self.accounts{a.gap();}for variant in &mut self.variants{variant.feed_regression(*v);}return Ok(())}
                if *v!=Venue::Delta{return Ok(())}
                for a in &mut self.accounts{let before=a.marker();let order=a.order;let p=a.position;if self.focused{a.evidence.mark(q,p);}a.quote(utc,q,self.kind.hold());if self.focused{let after=a.marker();a.evidence.transition(utc,before,order,p,after,a.order,a.position,a.last_receipt.as_ref(),Some(q),false);}}
                let mut done=Vec::new();
                for(i,t)in self.learner.pending.iter_mut().enumerate(){if let Some(r)=t.advance(q){done.push((i,r));}}
                for(i,_)in done.iter().rev(){self.learner.pending.remove(*i);}
                for(_,r)in done{self.learner.observe(r);}
                if let Some(x)=self.learner.features.sample(utc){
                    self.learner.last_features=utc;self.learner.evaluations+=1;
                    let trial=Trial::for_kind(utc,x,q,self.kind);
                    if self.learner.fresh(utc){if let Some(b)=self.learner.coeff{
                        for (i,a) in self.accounts.iter_mut().enumerate(){
                            if a.review_retired||(self.focused&&i!=1){continue}
                            let f=predict(&b,&x);
                            // Maker-entry uses the actual maker-entry + taker
                            // exit cost, but still budgets full spread/slippage.
                            let threshold=(q.ask-q.bid)as f64/q.mid()as f64*10000.0+(a.cost()+FEE+2.0*SLIP)*10000.0+BUFFER_BPS;
                            let side=if f>threshold{1}else if f< -threshold{-1}else{0};
                            let side=match self.kind{
                                Kind::Momentum if x[1]*side as f64<=0.0=>0,
                                Kind::Reversion if x[1]*side as f64>=0.0=>0,
                                Kind::Breakout if (side>0&&x[1]<=0.0)||(side<0&&x[2]>=0.0)=>0,
                                Kind::Sweep if x[1]*side as f64>=0.0||x[2]*side as f64>=0.0=>0,
                                Kind::Vacuum if (side>0&&x[3]>=0.0)||(side<0&&x[2]>=0.0)=>0,
                                _=>side,
                            };
                            let before=a.signals;a.signal(utc,q,side,self.kind.hold());if self.focused&&a.signals>before{a.evidence.signal(utc,q,side,f,threshold,&b,&x,self.learner.labels);}
                        }
                    }}
                    if self.focused{for v in &mut self.variants{v.shared_sample(utc,q,x,&self.learner);}}
                    if self.learner.pending.len()<MAX_PENDING{self.learner.pending.push_back(trial);}
                }
            },_=>{}
        }
        Ok(())
    }
}
#[cfg(test)]mod tests{
 use super::*;
 fn q(at:u64)->Quote{Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:2*SIZE_SCALE,ask_size:2*SIZE_SCALE,exchange_ns:at,received_ns:at,sequence:0}}
 #[test]fn maker_requires_queue_consumption_and_taker_exit(){let mut a=Account::new(Mode::MakerEntry);let t=SEC;a.signal(t,q(t),1,SEC);a.quote(t+LATENCY,q(t+LATENCY),SEC);assert_eq!(a.entries,0);let tr=Trade{at_ns:t+LATENCY+1,exchange_ns:t+LATENCY+1,price:q(t).bid,size:2*SIZE_SCALE,aggressor:Side::Short};a.trade(tr.at_ns,&tr);assert_eq!(a.entries,0);a.trade(tr.at_ns+1,&Trade{exchange_ns:tr.exchange_ns+1,size:SIZE_SCALE,..tr});assert_eq!(a.entries,1);a.quote(t+2*SEC,q(t+2*SEC),SEC);assert_eq!(a.closed,1);assert!(a.last_receipt.unwrap().fees>0.0);}
 #[test]fn restart_keeps_position_but_not_learning(){let mut f=Forward::new(Kind::TradeFlow);f.learner.labels=100;f.learner.pending.push_back(Trial::new(SEC,[1.0;N],q(SEC)));f.accounts[0].enter(SEC,50_000_000_000.0,1);let s=serde_json::to_string(&f).unwrap();assert!(!s.contains("learner"));let mut g:Forward=serde_json::from_str(&s).unwrap();g.reset_market();assert_eq!(g.learner.labels,0);assert_eq!(g.learner.features.kind,Kind::TradeFlow);assert!(g.accounts[0].position.is_some());assert!(g.accounts[0].gap_exit);}
 #[test]fn performance_review_is_one_shot_preserves_ledgers_and_blocks_entries(){let mut f=Forward::new(Kind::Reversion);f.focus_s9();f.accounts[1].closed=3;f.accounts[1].wins=3;f.accounts[1].net=0.27;f.variants[0].account.closed=2;f.variants[0].account.net=-0.1;f.variants[1].account.closed=1;f.variants[1].account.net=0.1;f.variants[2].account.signal(SEC,q(SEC),1,SEC);f.review_s9_once();assert_eq!(f.active(),2);assert_eq!(f.variants[0].account.net,-0.1);assert!(f.variants[2].account.order.is_none());assert_eq!(f.variants[2].account.rejected,1);let s=serde_json::to_string(&f).unwrap();let mut g:Forward=serde_json::from_str(&s).unwrap();g.focus_s9();g.accounts[1].net=-0.2;g.review_s9_once();assert_eq!(g.active(),2);g.variants[0].account.signal(SEC,q(SEC),1,SEC);assert!(g.variants[0].account.order.is_none());}
 #[test]fn labels_only_after_observed_exit(){let mut l=Learner::new(Kind::CrossImpact);let mut t=Trial::new(SEC,[1.0;N],q(SEC));l.observe(t.finish(SEC+1,None,"gap"));assert_eq!(l.labels,0);t.entry=Some(q(SEC+LATENCY));l.observe(t.finish(3*SEC,Some(q(3*SEC)),"closed"));assert_eq!(l.labels,1);assert!(l.coeff.is_none());}
}
