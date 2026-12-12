//! Research-only matched execution experiment; one market engine, independent
//! accounts for each strategy/mode/latency. No exchange I/O or live state.
use super::*;
use super::dislocation::{self,Edge,Engine};
use super::independent::Signals;
use crate::{Side,leadlag::Action,maker::{Resting,Trade}};
const LOTS:i64=5;
const DEPTH:i64=LOTS*SIZE_SCALE;
const QTY_MICRO:f64=5e-9; // micro USD price times 0.005 BTC
const CAP:f64=100.0;
const LEVERAGE:f64=10.0;
const MAKER:f64=0.000236;
const LATENCIES:[u64;5]=[0,10,25,50,100];
const WAIT_TAKER:u64=500*MS;
const WAIT_MAKER:u64=5*SEC;
#[derive(Clone,Copy)]
struct Pending{edge:Edge,at:u64,ready:u64,expires:u64,limit:i64,resting:Option<Resting>,cancel_at:Option<u64>,signal_bid:i64,signal_ask:i64}
#[derive(Clone,Copy)]
struct Position{edge:Edge,entry:f64,at:u64,fee:f64}
struct Lane{
    independent:bool,next_submit:u64,
    kind:Option<Kind>,maker:bool,delay:u64,pending:Option<Pending>,position:Option<Position>,exit:Option<(u64,&'static str)>,
    signals:u64,entries:u64,closed:u64,wins:u64,net:f64,gross:f64,fees:f64,peak:f64,dd:f64,halted:bool,
    unresolved:u64,rejections:BTreeMap<&'static str,u64>,exit_reasons:BTreeMap<&'static str,u64>,
    examples:Vec<Value>,last_trade:Option<Value>,gap_exit:bool,
}
impl Lane{
    fn new(kind:Option<Kind>,maker:bool,ms:u64)->Self{
        Self{independent:false,next_submit:0,kind,maker,delay:ms*MS,pending:None,position:None,exit:None,signals:0,entries:0,closed:0,wins:0,net:0.0,gross:0.0,fees:0.0,peak:0.0,dd:0.0,halted:false,unresolved:0,rejections:BTreeMap::new(),exit_reasons:BTreeMap::new(),examples:vec![],last_trade:None,gap_exit:false}
    }
    fn fee(&self)->f64{if self.maker{MAKER}else{FEE}}
    fn busy(&self)->bool{self.pending.is_some()||self.position.is_some()}
    fn reject(&mut self,at:u64,why:&'static str,q:Option<Quote>){
        if let Some(p)=self.pending.take(){
            *self.rejections.entry(why).or_default()+=1;
            if self.examples.len()<20{self.examples.push(json!({"reason":why,"signal_ns":p.at,"ready_ns":p.ready,"observed_ns":at,"side":p.edge.side,"signal_bid":p.signal_bid as f64/1e6,"signal_ask":p.signal_ask as f64/1e6,"limit":p.limit as f64/1e6,"observed_bid":q.map(|q|q.bid as f64/1e6),"observed_ask":q.map(|q|q.ask as f64/1e6),"observed_bid_lots":q.map(|q|q.bid_size as f64/SIZE_SCALE as f64),"observed_ask_lots":q.map(|q|q.ask_size as f64/SIZE_SCALE as f64),"queue_remaining_lots":p.resting.map(|r|r.ahead as f64/SIZE_SCALE as f64)}));}
        }
    }
    fn gap(&mut self,at:u64){self.reject(at,"market_data_gap",None);if self.position.is_some(){self.gap_exit=true}}
    fn submit(&mut self,at:u64,q:Quote,edge:Edge){
        if self.halted||self.busy()||at<self.next_submit{return}
        if self.independent{self.next_submit=at.saturating_add(5*SEC);}
        let limit=match (self.maker,edge.side>0){
            (true,true)=>q.bid,(true,false)=>q.ask,
            (false,true)=>(q.ask as f64*1.0005).ceil() as i64,
            (false,false)=>(q.bid as f64*0.9995).floor() as i64,
        };
        self.signals+=1;self.pending=Some(Pending{edge,at,ready:at.saturating_add(self.delay),expires:at.saturating_add(if self.maker{WAIT_MAKER}else{WAIT_TAKER}),limit,resting:None,cancel_at:None,signal_bid:q.bid,signal_ask:q.ask});
    }
    fn enter(&mut self,at:u64,price:f64,q:Option<Quote>){
        let Some(p)=self.pending else{return};
        let fee=price*QTY_MICRO*self.fee();
        if price*QTY_MICRO/LEVERAGE+fee>CAP+self.net{self.reject(at,"insufficient_margin",q);return}
        self.pending=None;self.entries+=1;self.position=Some(Position{edge:p.edge,entry:price,at,fee});self.gap_exit=false;
    }
    fn close(&mut self,at:u64,q:Quote,reason:&'static str){
        let Some(p)=self.position else{return};
        let px=dislocation::exit_price(q,p.edge.side);
        let gross=(px-p.entry)*QTY_MICRO*p.edge.side as f64;
        let fees=p.fee+px*QTY_MICRO*FEE;let net=gross-fees;
        self.gross+=gross;self.fees+=fees;self.net+=net;self.closed+=1;self.wins+=u64::from(net>0.0);
        self.peak=self.peak.max(self.net);self.dd=self.dd.max(self.peak-self.net);
        self.last_trade=Some(json!({"entry_ns":p.at,"exit_ns":at,"side":p.edge.side,"entry":p.entry/1e6,"exit":px/1e6,"gross_usd":gross,"fees_usd":fees,"net_usd":net,"reason":reason}));
        *self.exit_reasons.entry(reason).or_default()+=1;
        self.position=None;self.exit=None;self.gap_exit=false;
        if self.net<=-10.0||self.dd>=10.0{self.halted=true}
    }
    fn pending_step(&mut self,at:u64,engine:&Engine,trade:Option<&Trade>,delta_event:bool){
        let Some(mut p)=self.pending else{return};
        let q=engine.delta_quote(at);
        if at>p.expires{
            self.reject(at,if self.maker&&p.resting.is_some(){"maker_queue_not_consumed_before_expiry"}else{"expired_before_executable_quote"},q);return
        }
        if at>=p.edge.funding_at{self.reject(at,"funding_boundary",q);return}
        if p.cancel_at.is_some_and(|t|at>=t){self.reject(at,"maker_edge_invalidated_cancel",q);return}
        if at<p.ready{return}
        if !self.maker{
            // The first observed market event at or after order arrival uses
            // only the latest already observed, fresh Delta executable book.
            // If no valid quote exists, wait until expiry; never fill stale.
            let Some(q)=q else{return};
            let price=dislocation::entry_price(q,p.edge.side,false);
            let depth=if p.edge.side>0{q.ask_size}else{q.bid_size};
            if depth<DEPTH{self.reject(at,"ioc_insufficient_five_lot_depth",Some(q));return}
            if if p.edge.side>0{price>p.limit as f64}else{price<p.limit as f64}{self.reject(at,"ioc_price_outside_5bps_limit",Some(q));return}
            self.enter(at,price,Some(q));return
        }
        if p.resting.is_none(){
            let Some(q)=q else{return};
            let side=if p.edge.side>0{Side::Long}else{Side::Short};
            let Some(mut r)=Resting::activate(side,p.limit,q,p.expires,0,0)else{
                self.reject(at,"maker_limit_not_same_passive_best_on_arrival",Some(q));return
            };
            r.ahead+=((LOTS-1)*SIZE_SCALE) as i128;r.active_ns=at;r.min_exchange_ns=r.min_exchange_ns.max(at);
            p.resting=Some(r);self.pending=Some(p);
        }else if delta_event{
            if let Some(q)=q{
                let same=if p.edge.side>0{q.bid==p.limit}else{q.ask==p.limit};
                if !same{self.reject(at,"maker_passive_best_changed",Some(q));return}
            }
        }
        // Common maker cancellation model: edge must still pay costs;
        // the cancellation takes the same configured latency as entry.
        let Some(mut p)=self.pending else{return};
        let edge_ok=if self.independent{
            let target=p.edge.fair*(1.0-p.edge.side as f64*SLIP);
            let price=p.limit as f64;
            let net=((target-price)*p.edge.side as f64-price*self.fee()-target*FEE)/price*10000.0;
            q.is_some_and(|q|(p.edge.fair-q.mid() as f64)*p.edge.side as f64>0.0)&&net>=1.0&&engine.funding_at(at)==Some(p.edge.funding_at)
        }else{engine.recheck(at,p.edge,p.limit as f64,self.fee())};
        if !edge_ok&&p.cancel_at.is_none(){
            p.cancel_at=Some(at.saturating_add(self.delay));
            if self.delay==0{self.pending=Some(p);self.reject(at,"maker_edge_invalidated_cancel",q);return}
        }
        if let Some(t)=trade{
            if t.exchange_ns<=at&&at-t.exchange_ns<=2*SEC{
                if let Some(mut r)=p.resting{
                    if r.trade(Trade{at_ns:at,..*t}){self.pending=Some(p);self.enter(at,r.price as f64,q);return}
                    p.resting=Some(r);
                }
            }
        }
        self.pending=Some(p);
    }
    fn step(&mut self,at:u64,engine:&Engine,trade:Option<&Trade>,delta_event:bool){
        if self.halted{return}
        if self.pending.is_some(){self.pending_step(at,engine,trade,delta_event);return}
        let Some(p)=self.position else{return};
        let boundary=engine.funding_at(at).unwrap_or(p.edge.funding_at).min(p.edge.funding_at);
        if at>=boundary{
            self.unresolved+=1;self.halted=true;return
        }
        let Some(q)=engine.delta_quote(at)else{return};
        if self.exit.is_none(){
            let reason=if self.gap_exit{Some("gap_recovery_exit")}else if at>=boundary.saturating_sub(2*SEC)||engine.funding_at(at).is_none(){Some("funding_schedule_exit")}else if let Some(k)=self.kind{
                if self.independent{
                    let px=dislocation::exit_price(q,p.edge.side);
                    let net_bps=((px-p.entry)*p.edge.side as f64-p.entry*self.fee()-px*FEE)/p.entry*10000.0;
                    if net_bps<=-25.0{Some("risk_stop_25bps")}
                    else if (q.mid() as f64-p.edge.fair)*p.edge.side as f64>=0.0{Some("strategy_price_target")}
                    else if at>=p.at.saturating_add(k.hold()){Some("maximum_hold")}
                    else{None}
                }else{dislocation::exit_reason(at,p.at,p.entry,p.edge,engine.view(at),q,k.hold(),self.fee())}
            }else{
                // Control retains exact 25-point original exit rule with
                // shared emergency stop and funding/stale safety, no timer.
                let px=dislocation::exit_price(q,p.edge.side);
                let net_bps=((px-p.entry)*p.edge.side as f64-p.entry*self.fee()-px*FEE)/p.entry*10000.0;
                if net_bps<=-25.0{Some("risk_stop_25bps")}else if let Some(pair)=engine.point_pair(at){
                    let side=if p.edge.side>0{Side::Long}else{Side::Short};
                    if matches!(pair.evaluate().for_position(Some(side)),Action::CloseLong|Action::CloseShort){Some("converged")}else{None}
                }else{Some("reference_stale")}
            };
            if let Some(r)=reason{self.exit=Some((at.saturating_add(self.delay),r))}
        }
        if let Some((ready,reason))=self.exit{
            let depth=if p.edge.side>0{q.bid_size}else{q.ask_size};
            if at>=ready&&depth>=DEPTH{self.close(at,q,reason)}
        }
    }
    fn report(&self)->Value{
        json!({"strategy":self.kind.map(Kind::name).unwrap_or("leadlag-b-matched-control"),"mode":if self.maker{"maker-entry"}else{"taker"},"latency_ms":self.delay/MS,
            "signal_source":if self.kind.is_none()||self.kind.is_some_and(Signals::uses_reference){"binance+delta"}else if self.independent{"delta-only"}else{"binance+delta"},"independent":self.independent,"capital_usd":CAP,"lots":LOTS,"leverage":LEVERAGE,"signals":self.signals,"entries":self.entries,"closed":self.closed,"wins":self.wins,
            "net_usd":self.net,"gross_usd":self.gross,"fees_usd":self.fees,"max_drawdown_usd":self.dd,"unresolved":self.unresolved,
            "position_open":self.position.is_some(),"order_pending":self.pending.is_some(),"exit_pending":self.exit.is_some(),
            "halted":self.halted,"rejections":self.rejections,"rejection_examples":self.examples,"exit_reasons":self.exit_reasons,"last_trade":self.last_trade})
    }
}
pub(super) struct Grid{engine:Engine,local_engine:Engine,independent:Option<Signals>,raw_signal_events:[u64;10],cost_pass_events:[[u64;2];10],lanes:Vec<Lane>,active:Vec<usize>,valid_pairs:u64,candidate_events:u64,eligible_events:[u64;10],first_candidate:Option<u64>,last_candidate:Option<u64>,max_gap_points:f64}
impl Grid{
    pub fn new()->Self{
        let mut lanes=Vec::new();
        for kind in Kind::ALL.into_iter().map(Some).chain(std::iter::once(None)){
            for maker in [false,true]{for ms in LATENCIES{lanes.push(Lane::new(kind,maker,ms));}}
        }
        Self{engine:Engine::points(),local_engine:Engine::delta_only(),independent:None,raw_signal_events:[0;10],cost_pass_events:[[0;2];10],lanes,active:vec![],valid_pairs:0,candidate_events:0,eligible_events:[0;10],first_candidate:None,last_candidate:None,max_gap_points:0.0}
    }
    pub fn independent()->Self{
        let mut g=Self::new();g.independent=Some(Signals::default());
        for lane in &mut g.lanes{lane.independent=lane.kind.is_some()}
        g
    }
    fn apply_independent(&mut self,at:u64,d:&Decoded){
        // Ignore Bybit altogether; a Binance discontinuity must not cancel,
        // reset, or suppress any Delta-only lane.
        if matches!(d,Decoded::Gap(2|3)|Decoded::Quote(Venue::Bybit,_)|Decoded::ReferenceTrades(Venue::Bybit,_)|Decoded::Reference(Venue::Bybit,_)){return}
        let signals=self.independent.as_mut().unwrap();
        signals.update(at,d);
        let local_event=matches!(d,Decoded::Gap(0)|Decoded::Quote(Venue::Delta,_)|Decoded::DeltaTrade(_)|Decoded::Depth(_)|Decoded::Funding(_)|Decoded::Fx(_)|Decoded::Mark(_));
        let reference_event=matches!(d,Decoded::Gap(1)|Decoded::Quote(Venue::Binance,_));
        let valid_quote=if let Decoded::Quote(v,q)=d{
            let valid=dislocation::quote_ok(Quote{received_ns:at,..*q},at);
            if !valid{self.engine.invalidate_quote(*v);if *v==Venue::Delta{self.local_engine.invalidate_quote(*v);}}
            valid
        }else{true};
        if !valid_quote{return}
        let local_ok=if local_event{self.local_engine.update(at,d)}else{true};
        let ref_ok=if local_event||reference_event{self.engine.update(at,d)}else{true};
        if !local_ok||!ref_ok{
            for &i in &self.active{
                let lane=&mut self.lanes[i];
                let cross=lane.kind.is_none()||lane.kind.is_some_and(Signals::uses_reference);
                if !local_ok||(!ref_ok&&cross){lane.gap(at)}
            }
            self.active.retain(|&i|self.lanes[i].busy()&&!self.lanes[i].halted);
            if !local_ok{return}
        }
        let trade=if let Decoded::DeltaTrade(t)=d{Some(t)}else{None};
        let delta_event=matches!(d,Decoded::Quote(Venue::Delta,_));
        for &i in &self.active{
            let lane=&mut self.lanes[i];
            let cross=lane.kind.is_none()||lane.kind.is_some_and(Signals::uses_reference);
            if !local_event&&!(reference_event&&cross){continue}
            if lane.kind.is_none(){lane.step(at,&self.engine,trade,delta_event)}
            else{lane.step(at,&self.local_engine,trade,delta_event)}
        }
        self.active.retain(|&i|self.lanes[i].busy()&&!self.lanes[i].halted);
        let evaluate_local=matches!(d,Decoded::Quote(Venue::Delta,_)|Decoded::DeltaTrade(_)|Decoded::Depth(Some(_)));
        let evaluate_cross=delta_event||matches!(d,Decoded::Quote(Venue::Binance,_));
        if !evaluate_local&&!evaluate_cross{return}
        let Some(q)=self.local_engine.delta_quote(at)else{return};
        if evaluate_cross{
            if let Some(pair)=self.engine.point_pair(at){
                self.valid_pairs+=1;
                let gap=(pair.binance.bid-pair.delta.ask).max(pair.delta.bid-pair.binance.ask).max(0) as f64/1e6;
                self.max_gap_points=self.max_gap_points.max(gap);
                if matches!(pair.evaluate().flat,Action::OpenLong|Action::OpenShort){
                    self.candidate_events+=1;self.first_candidate.get_or_insert(at);self.last_candidate=Some(at);
                }
            }
        }
        for (k,kind) in Kind::ALL.into_iter().map(Some).chain(std::iter::once(None)).enumerate(){
            if kind.is_none()&&!evaluate_cross{continue}
            if let Some(k)=kind{if Signals::uses_reference(k){if !evaluate_cross{continue}}else if !evaluate_local{continue}}
            let target=kind.and_then(|kind|signals.target(kind,at,q));
            if k<10&&target.is_some(){self.raw_signal_events[k]+=1}
            let mut eligible=false;
            for (m,maker) in [false,true].into_iter().enumerate(){
                let fee=if maker{MAKER}else{FEE};
                let edge=if let Some(kind)=kind{
                    target.and_then(|t|Signals::edge(kind,at,q,t,maker,fee,self.local_engine.funding_at(at)))
                }else{self.engine.control_edge(at,q,maker,fee)};
                let Some(edge)=edge else{continue};eligible=true;
                if k<10{self.cost_pass_events[k][m]+=1}
                for j in 0..LATENCIES.len(){
                    let i=k*10+m*5+j;
                    if self.lanes[i].busy()||self.lanes[i].halted||at<self.lanes[i].next_submit{continue}
                    self.lanes[i].submit(at,q,edge);
                    if self.lanes[i].delay==0{
                        let engine=if kind.is_none(){&self.engine}else{&self.local_engine};
                        self.lanes[i].step(at,engine,None,delta_event)
                    }
                    if self.lanes[i].busy()&&!self.lanes[i].halted{self.active.push(i)}
                }
            }
            if eligible&&k<10{self.eligible_events[k]+=1}
        }
    }
    pub fn apply(&mut self,at:u64,d:&Decoded){
        if self.independent.is_some(){self.apply_independent(at,d);return}
        if self.engine.ignores(d){return}
        if let Decoded::Quote(v,q)=d{
            if !dislocation::quote_ok(Quote{received_ns:at,..*q},at){self.engine.invalidate_quote(*v);return}
        }
        if !self.engine.update(at,d){
            for &i in &self.active{self.lanes[i].gap(at)}
            self.active.retain(|&i|self.lanes[i].busy()&&!self.lanes[i].halted);
            return
        }
        let trade=if let Decoded::DeltaTrade(t)=d{Some(t)}else{None};
        let delta_event=matches!(d,Decoded::Quote(Venue::Delta,_));
        for &i in &self.active{self.lanes[i].step(at,&self.engine,trade,delta_event)}
        self.active.retain(|&i|self.lanes[i].busy()&&!self.lanes[i].halted);
        // Every valid Binance OR Delta quote, no 50 ms throttle.
        if !matches!(d,Decoded::Quote(Venue::Delta|Venue::Binance,_)){return}
        let Some(pair)=self.engine.point_pair(at)else{return};
        self.valid_pairs+=1;
        let q=pair.delta;
        let gap=(pair.binance.bid-q.ask).max(q.bid-pair.binance.ask).max(0) as f64/1e6;
        self.max_gap_points=self.max_gap_points.max(gap);
        if !matches!(pair.evaluate().flat,Action::OpenLong|Action::OpenShort){return}
        self.candidate_events+=1;self.first_candidate.get_or_insert(at);self.last_candidate=Some(at);
        for (k,kind) in Kind::ALL.into_iter().map(Some).chain(std::iter::once(None)).enumerate(){
            let mut eligible=false;
            for (m,maker) in [false,true].into_iter().enumerate(){
                let fee=if maker{MAKER}else{FEE};
                let edge=if let Some(kind)=kind{self.engine.edge(kind,at,q,maker,fee)}else{self.engine.control_edge(at,q,maker,fee)};
                let Some(edge)=edge else{continue};eligible=true;
                for j in 0..LATENCIES.len(){
                    let i=k*10+m*5+j;
                    if self.lanes[i].busy()||self.lanes[i].halted{continue}
                    self.lanes[i].submit(at,q,edge);
                    if self.lanes[i].delay==0{self.lanes[i].step(at,&self.engine,None,delta_event)}
                    if self.lanes[i].busy()&&!self.lanes[i].halted{self.active.push(i)}
                }
            }
            if eligible&&k<10{self.eligible_events[k]+=1}
        }
    }
    pub fn report(&self)->Value{
        json!({"valid_pair_events":self.valid_pairs,"raw_100_point_candidate_events":self.candidate_events,
            "first_candidate_ns":self.first_candidate,"last_candidate_ns":self.last_candidate,"max_raw_gap_points":self.max_gap_points,
            "independent_signals":self.independent.is_some(),"raw_signal_events_by_strategy":self.raw_signal_events,"cost_and_funding_pass_events_by_strategy_taker_maker":self.cost_pass_events,"eligible_events_by_strategy":self.eligible_events,"rows":self.lanes.iter().map(Lane::report).collect::<Vec<_>>(),
            "independent_assumptions":if self.independent.is_some(){Some(["Only S1/S5 use Binance; S2/S3/S4/S6/S7/S8/S9/S10 use Delta BBO/trades/depth only","No universal gap threshold; fixed causal point-target projections, uncalibrated; require projected net >=1bp after fees/slippage","Independent target exits, 25bp net risk stop, strategy hold cap, funding protection","5-second re-entry cooldown from submit; one order/position per lane; local fills use observed Delta events, cross lanes also reference clock events"])}else{None},"assumptions":["Every Binance/Delta valid quote; 500ms maximum age for all matched lanes","5 lots (0.005 BTC), 100 USD capital, 10x margin; 0.5bp marketable-side slippage, fees including GST","First observed event at or after arrival, using latest causal fresh Delta BBO, not actual execution","IOC 5bp limit; passive queue ahead plus five lots; no touch fills","Control original 100/25 signals without entry confirmation or cost gate, common stop/funding/staleness safety; no maximum hold","V2 preserves strategy confirmation, cost gate and maximum hold","Unknown funding stops accounting; terminal open inventory and orders not fabricated as closed"]})
    }
}
#[cfg(test)]mod tests{
    use super::*;
    fn q(at:u64,price:i64,depth:i64)->Quote{Quote{bid:price,ask:price+100_000,bid_size:depth,ask_size:depth,received_ns:at,exchange_ns:at,sequence:at}}
    fn edge()->Edge{Edge{side:1,fair:50_150_000_000.0,gap_bps:30.0,expected_bps:10.0,funding_at:3600*SEC}}
    #[test]fn five_lot_and_latency_guards(){
        let at=SEC;let mut e=Engine::points();let mut l=Lane::new(None,false,25);
        let x=q(at,50_000_000_000,DEPTH);e.update(at,&Decoded::Quote(Venue::Delta,x));l.submit(at,x,edge());
        l.step(at,&e,None,true);assert_eq!(l.entries,0);
        let n=at+25*MS;e.update(n,&Decoded::Quote(Venue::Delta,q(n,50_000_000_000,DEPTH-1)));
        l.step(n,&e,None,true);assert_eq!(l.rejections["ioc_insufficient_five_lot_depth"],1);
    }
    #[test]fn zero_latency_and_price_limit(){
        let at=SEC;let mut e=Engine::points();let x=q(at,50_000_000_000,DEPTH);e.update(at,&Decoded::Quote(Venue::Delta,x));
        let mut a=Lane::new(None,false,0);a.submit(at,x,edge());a.step(at,&e,None,true);assert_eq!(a.entries,1);
        let mut b=Lane::new(None,false,10);b.submit(at,x,edge());let n=at+10*MS;
        e.update(n,&Decoded::Quote(Venue::Delta,q(n,50_100_000_000,DEPTH)));b.step(n,&e,None,true);
        assert_eq!(b.rejections["ioc_price_outside_5bps_limit"],1);
    }
    #[test]fn grid_has_independent_lanes(){let g=Grid::new();assert_eq!(g.lanes.len(),110);}
}
