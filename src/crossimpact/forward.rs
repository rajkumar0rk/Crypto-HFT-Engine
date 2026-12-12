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
    halted:bool,reason:Option<String>,gap_exit:bool,unresolved:u64,last_receipt:Option<Receipt>
}
impl Account{
    fn new(mode:Mode)->Self{Self{mode,order:None,position:None,signals:0,entries:0,closed:0,wins:0,rejected:0,net:0.0,fees:0.0,peak:0.0,dd:0.0,halted:false,reason:None,gap_exit:false,unresolved:0,last_receipt:None}}
    fn marker(&self)->(u64,u64,u64,bool,bool,bool,u64){(self.entries,self.closed,self.rejected,self.order.is_some(),self.halted,self.gap_exit,self.unresolved)}
    fn gap(&mut self){if self.order.take().is_some(){self.rejected+=1;}if self.position.is_some(){self.gap_exit=true;}}
    fn cost(&self)->f64{match self.mode{Mode::Taker=>FEE,Mode::MakerEntry=>MAKER_FEE}}
    fn signal(&mut self,at:u64,q:Quote,side:i8,hold:u64){
        if self.halted||self.order.is_some()||self.position.is_some()||side==0{return}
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
    fn close(&mut self,at:u64,price:f64,reason:&str){
        let Some(p)=self.position else{return};
        if at/FUNDING!=p.entry_at/FUNDING{
            if self.unresolved==0{self.unresolved+=1;}
            self.halted=true;self.reason=Some("funding_boundary_unknown".into());return
        }
        let gross=(price-p.entry_price)*p.side as f64*1e-9;
        let fees=p.entry_fee+price*FEE*1e-9;let net=gross-fees;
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
// Separate V2 account epoch. Legacy accounts are retained and any old
// inventory is managed to a fresh executable exit before the new lane trades.
use super::dislocation::{self,Edge,Engine};
#[derive(Serialize,Deserialize)]
struct ConvergenceAccount{
    ledger:Account,order_edge:Option<Edge>,position_edge:Option<Edge>,
    cancel_at:Option<u64>,exit_at:Option<(u64,String)>,
}
impl ConvergenceAccount{
    fn new(mode:Mode)->Self{Self{ledger:Account::new(mode),order_edge:None,position_edge:None,cancel_at:None,exit_at:None}}
    fn marker(&self)->((u64,u64,u64,bool,bool,bool,u64),bool,bool){(self.ledger.marker(),self.cancel_at.is_some(),self.exit_at.is_some())}
    fn gap(&mut self){self.ledger.gap();self.order_edge=None;self.cancel_at=None;}
    fn signal(&mut self,at:u64,q:Quote,edge:Edge,hold:u64){
        self.ledger.signal(at,q,edge.side,hold);
        if let Some(o)=self.ledger.order.as_mut(){
            if self.ledger.mode==Mode::Taker{
                // IOC limit includes up to 5 bps price deterioration from signal.
                o.limit=if edge.side>0{(q.ask as f64*1.0005).ceil() as i64}else{(q.bid as f64*0.9995).floor() as i64};
            }
            self.order_edge=Some(edge);self.cancel_at=None;
        }
    }
    fn cancel(&mut self){if self.ledger.order.take().is_some(){self.ledger.rejected+=1;}self.order_edge=None;self.cancel_at=None;}
    fn entered(&mut self){
        if self.ledger.position.is_some(){self.position_edge=self.order_edge.take();self.cancel_at=None;}
        else if self.ledger.order.is_none(){self.order_edge=None;self.cancel_at=None;}
    }
    fn check_pending(&mut self,at:u64,engine:&Engine){
        let Some(o)=self.ledger.order else{return};
        if at>o.expires||self.cancel_at.is_some_and(|t|at>=t){self.cancel();return}
        if self.ledger.mode==Mode::MakerEntry{
            if let Some(edge)=self.order_edge{
                if !engine.recheck(at,edge,o.limit as f64,self.ledger.cost())&&self.cancel_at.is_none(){
                    // A fill may still occur before simulated cancellation arrives.
                    self.cancel_at=Some(at.saturating_add(LATENCY));
                }
            }else{self.cancel()}
        }
    }
    fn quote(&mut self,at:u64,q:Quote,engine:&Engine,hold:u64){
        if self.ledger.halted{return}
        if let Some(p)=self.ledger.position{
            let Some(edge)=self.position_edge else{self.ledger.halted=true;self.ledger.reason=Some("missing_position_dislocation".into());return};
            let boundary=engine.funding_at(at).unwrap_or(edge.funding_at).min(edge.funding_at);
            if at>=boundary{
                self.ledger.unresolved=self.ledger.unresolved.max(1);self.ledger.halted=true;self.ledger.reason=Some("funding_boundary_unknown".into());return
            }
            if self.exit_at.is_none(){
                let reason=if self.ledger.gap_exit{Some("gap_recovery_exit")}else if at>=boundary.saturating_sub(2*SEC)||engine.funding_at(at).is_none(){Some("funding_schedule_exit")}else{
                    dislocation::exit_reason(at,p.entry_at,p.entry_price,edge,engine.view(at),q,hold,self.ledger.cost())
                };
                if let Some(reason)=reason{self.exit_at=Some((at.saturating_add(LATENCY),reason.into()));}
            }
            if let Some((ready,reason))=self.exit_at.clone(){
                let depth=if p.side>0{q.bid_size}else{q.ask_size};
                if at>=ready&&depth>=SIZE_SCALE{
                    self.ledger.close(at,dislocation::exit_price(q,p.side),&reason);
                    if self.ledger.position.is_none(){self.position_edge=None;self.exit_at=None;}
                }
            }
            return
        }
        self.check_pending(at,engine);
        let Some(o)=self.ledger.order else{return};
        if at<o.ready{return}
        if self.ledger.mode==Mode::Taker{
            let price=dislocation::entry_price(q,o.side,false);
            let depth=if o.side>0{q.ask_size}else{q.bid_size};
            if depth>=SIZE_SCALE&&(if o.side>0{price<=o.limit as f64}else{price>=o.limit as f64}){
                self.ledger.enter(at,price,o.side);self.entered();
            }else{self.cancel();}
        }else{
            self.ledger.quote(at,q,hold);self.entered();
        }
    }
    fn trade(&mut self,at:u64,t:&Trade,engine:&Engine){
        self.check_pending(at,engine);
        if self.ledger.order.is_some(){self.ledger.trade(at,t);self.entered();}
    }
    fn report(&self,kind:Kind,learner:&Learner,engine:&Engine,now:u64,blocked:bool)->Value{
        let mut r=self.ledger.report(kind,learner,now);
        r["strategy_version"]=json!("dislocation-convergence-v2");
        r["model_ready"]=json!(engine.ready(now));
        r["entry_logic"]=json!("observed_fx_basis_adjusted_dislocation_plus_strategy_confirmation");
        r["exit_logic"]=json!("convergence_invalidation_stop_or_maximum_hold");
        r["hold_seconds"]=json!(kind.hold()/SEC);
        r["training_required"]=json!(false);
        r["estimated_edge_bps"]=json!(self.order_edge.or(self.position_edge).map(|e|e.expected_bps));
        r["exit_pending"]=json!(self.exit_at.is_some());
        r["legacy_position_blocks_entry"]=json!(blocked);
        r["state"]=json!(if self.ledger.halted{"forward-risk-halt"}else if blocked{"legacy-position-recovery"}else if self.ledger.position.is_some(){"forward-position"}else if self.ledger.order.is_some(){"forward-order"}else if !engine.ready(now){"forward-warming-or-stale"}else{"forward-paper"});
        r
    }
}
#[derive(Serialize,Deserialize)]
pub(crate) struct Forward{
    kind:Kind,accounts:[Account;2],#[serde(skip)] learner:Learner,
    #[serde(default)] convergence_accounts:Option<[ConvergenceAccount;2]>,
    #[serde(skip)] dislocation:Engine,
    #[serde(skip)] last_evaluation:u64,
    #[serde(default)] dislocation_evaluations:u64,
}
impl Forward{
    pub fn new(kind:Kind)->Self{Self{kind,accounts:[Account::new(Mode::Taker),Account::new(Mode::MakerEntry)],learner:Learner::new(kind),convergence_accounts:Some([ConvergenceAccount::new(Mode::Taker),ConvergenceAccount::new(Mode::MakerEntry)]),dislocation:Engine::default(),last_evaluation:0,dislocation_evaluations:0}}
    pub fn binance_only(kind:Kind)->Self{Self{dislocation:Engine::binance_only(),..Self::new(kind)}}
    pub fn points(kind:Kind)->Self{Self{dislocation:Engine::points(),..Self::new(kind)}}
    pub fn kind(&self)->Kind{self.kind}
    pub fn reset_market(&mut self){
        self.learner=Learner::new(self.kind);self.dislocation.clear();self.last_evaluation=0;
        for a in &mut self.accounts{a.gap();}
        let new=self.convergence_accounts.get_or_insert_with(||[ConvergenceAccount::new(Mode::Taker),ConvergenceAccount::new(Mode::MakerEntry)]);
        for a in new{a.gap();}
    }
    fn blocked(&self,i:usize)->bool{self.accounts[i].position.is_some()||self.accounts[i].unresolved>0}
    pub fn marker(&self)->([(u64,u64,u64,bool,bool,bool,u64);2],Option<[((u64,u64,u64,bool,bool,bool,u64),bool,bool);2]>){
        (self.accounts.each_ref().map(|a|a.marker()),self.convergence_accounts.as_ref().map(|a|a.each_ref().map(|a|a.marker())))
    }
    pub fn active(&self)->usize{self.convergence_accounts.as_ref().map_or(0,|a|a.iter().enumerate().filter(|(i,a)|!a.ledger.halted&&!self.blocked(*i)).count())}
    pub fn report(&self,now:u64)->[Value;2]{
        [0,1].map(|i|{
            let mut old=self.accounts[i].report(self.kind,&self.learner,now);
            old["strategy_version"]=json!("legacy-forecast-v1");
            if let Some(a)=self.convergence_accounts.as_ref(){
                let mut r=a[i].report(self.kind,&self.learner,&self.dislocation,now,self.blocked(i));
                r["legacy_forecast"]=old;r["evaluations"]=json!(self.dislocation_evaluations);r["reference_mode"]=json!(self.dislocation.mode());r
            }else{old}
        })
    }
    pub fn apply(&mut self,anchor:u64,at:u64,d:&Decoded)->R<()>{
        let utc=anchor.checked_add(at).ok_or("forward clock overflow")?;
        if self.dislocation.ignores(d){return Ok(())}
        if self.convergence_accounts.is_none(){self.reset_market();}
        if let Decoded::Quote(v,q)=d{
            if !dislocation::quote_ok(Quote{received_ns:utc,..*q},utc){
                self.dislocation.invalidate_quote(*v);
                for a in self.convergence_accounts.as_mut().unwrap(){a.check_pending(utc,&self.dislocation);}
                return Ok(())
            }
        }
        let valid=self.dislocation.update(utc,d);
        if !valid{
            self.dislocation.clear();
            for a in &mut self.accounts{a.gap();}
            for a in self.convergence_accounts.as_mut().unwrap(){a.gap();}
            return Ok(())
        }
        match d{
            Decoded::DeltaTrade(t)=>{
                if t.exchange_ns>utc||utc-t.exchange_ns>2*SEC{return Ok(())}
                for a in self.convergence_accounts.as_mut().unwrap(){a.trade(utc,t,&self.dislocation);}
            },
            Decoded::Quote(v,q)=>{
                let q=Quote{received_ns:utc,..*q};
                if *v!=Venue::Delta{
                    for a in self.convergence_accounts.as_mut().unwrap(){a.check_pending(utc,&self.dislocation);}
                    return Ok(())
                }
                for a in &mut self.accounts{
                    // Retired positions may only close on fresh executable
                    // quotes; never invent a fill or clear unresolved history.
                    if !a.halted{if let Some(p)=a.position{
                        if utc>=p.entry_at.saturating_add(LATENCY)&&(if p.side>0{q.bid_size}else{q.ask_size})>=SIZE_SCALE{
                            a.close(utc,dislocation::exit_price(q,p.side),"legacy_retirement_exit");
                        }
                    }}
                }
                let blocked=[self.blocked(0),self.blocked(1)];
                let evaluate=utc.saturating_sub(self.last_evaluation)>=50*MS;
                if evaluate{self.last_evaluation=utc;self.dislocation_evaluations=self.dislocation_evaluations.saturating_add(1);}
                for (i,a) in self.convergence_accounts.as_mut().unwrap().iter_mut().enumerate(){
                    a.quote(utc,q,&self.dislocation,self.kind.hold());
                    if evaluate&&!blocked[i]&&!a.ledger.halted&&a.ledger.position.is_none()&&a.ledger.order.is_none(){
                        if let Some(edge)=self.dislocation.edge(self.kind,utc,q,a.ledger.mode==Mode::MakerEntry,a.ledger.cost()){
                            a.signal(utc,q,edge,self.kind.hold());
                        }
                    }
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
 #[test]fn legacy_checkpoint_migrates_all_twenty_without_resetting_old_history(){
    for kind in Kind::ALL{
        let mut old=Forward::new(kind);old.convergence_accounts=None;
        old.accounts[0].net=-1.25;old.accounts[0].closed=3;old.accounts[0].fees=0.2;
        let mut raw=serde_json::to_value(&old).unwrap();raw.as_object_mut().unwrap().remove("convergence_accounts");
        let mut f:Forward=serde_json::from_value(raw).unwrap();f.reset_market();
        let report=f.report(1000*SEC);
        assert_eq!(report[0]["strategy_version"],"dislocation-convergence-v2");
        assert_eq!(report[0]["net_micro"],"0");assert_eq!(report[1]["closed"],0);
        assert_eq!(report[0]["legacy_forecast"]["net_micro"],"-1250000");assert_eq!(report[0]["legacy_forecast"]["closed"],3);
        f.convergence_accounts.as_mut().unwrap()[0].ledger.closed=1;
        let mut restart:Forward=serde_json::from_value(serde_json::to_value(f).unwrap()).unwrap();
        restart.reset_market();assert_eq!(restart.report(1000*SEC)[0]["closed"],1);
        assert_eq!(restart.report(1000*SEC)[0]["legacy_forecast"]["closed"],3);
    }
 }
 #[test]fn v2_ioc_limit_prevents_worse_than_five_bps_fill(){
    let t=SEC;let mut a=ConvergenceAccount::new(Mode::Taker);
    let edge=Edge{side:1,fair:50_100_000_000.0,gap_bps:20.0,expected_bps:5.0,funding_at:3600*SEC};
    a.signal(t,q(t),edge,SEC);
    let moved=Quote{bid:50_100_000_000,ask:50_101_000_000,..q(t+LATENCY)};
    a.quote(t+LATENCY,moved,&Engine::default(),SEC);
    assert_eq!(a.ledger.entries,0);assert!(a.ledger.order.is_none());assert_eq!(a.ledger.rejected,1);
 }
 #[test]fn v2_risk_exit_requires_later_executable_quote(){
    let t=SEC;let mut a=ConvergenceAccount::new(Mode::Taker);
    let edge=Edge{side:1,fair:50_100_000_000.0,gap_bps:20.0,expected_bps:5.0,funding_at:3600*SEC};
    a.signal(t,q(t),edge,SEC);
    a.quote(t+LATENCY,q(t+LATENCY),&Engine::default(),SEC);
    assert_eq!(a.ledger.entries,1);
    a.quote(t+2*LATENCY,q(t+2*LATENCY),&Engine::default(),SEC);
    assert!(a.exit_at.is_some());assert_eq!(a.ledger.closed,0);
    let thin=Quote{bid_size:0,..q(t+3*LATENCY)};
    a.quote(t+3*LATENCY,thin,&Engine::default(),SEC);assert_eq!(a.ledger.closed,0);
    a.quote(t+4*LATENCY,q(t+4*LATENCY),&Engine::default(),SEC);assert_eq!(a.ledger.closed,1);
 }
 #[test]fn v2_legacy_open_inventory_blocks_new_lane(){
    let mut f=Forward::new(Kind::Spread);f.convergence_accounts=None;
    f.accounts[0].enter(SEC,50_000_000_000.0,1);
    f.reset_market();assert!(f.blocked(0));assert_eq!(f.active(),1);
    assert_eq!(f.report(SEC)[0]["legacy_position_blocks_entry"],true);
 }
 #[test]fn labels_only_after_observed_exit(){let mut l=Learner::new(Kind::CrossImpact);let mut t=Trial::new(SEC,[1.0;N],q(SEC));l.observe(t.finish(SEC+1,None,"gap"));assert_eq!(l.labels,0);t.entry=Some(q(SEC+LATENCY));l.observe(t.finish(3*SEC,Some(q(3*SEC)),"closed"));assert_eq!(l.labels,1);assert!(l.coeff.is_none());}
}
