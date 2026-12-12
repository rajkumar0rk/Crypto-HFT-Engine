//! Paper-only S9 variants. Baseline remains in parent Forward; variants
//! isolate their capital, order queue, model and receipt sequence.
use super::*;
use std::collections::VecDeque;
#[derive(Default,Serialize,Deserialize)]
pub(super) struct Evidence{
    pub seq:u64,pub events:VecDeque<Value>,mfe:f64,mae:f64,
    forecast:f64,#[serde(default)] last_model:Option<Value>,
}
impl Evidence{
    pub fn event(&mut self,kind:&str,at:u64,body:Value){
        self.seq+=1;self.events.push_back(json!({"seq":self.seq,"event":kind,"at_ns":at,"data":body}));
        while self.events.len()>16{self.events.pop_front();}
    }
    pub fn signal(&mut self,at:u64,q:Quote,side:i8,f:f64,threshold:f64,b:&[f64;N],x:&[f64;N],labels:u64){
        self.forecast=f;let data=json!({"side":side,"forecast_bps":f,"forecast_points":f*q.mid() as f64/1e10,"threshold_bps":threshold,"coefficients":b,"features":x,"training_labels":labels,"quote":q});
        self.last_model=Some(data.clone());self.event("signal",at,data);
    }
    pub fn mark(&mut self,q:Quote,p:Option<Position>){
        if let Some(p)=p{let px=if p.side>0{q.bid as f64*(1.0-SLIP)}else{q.ask as f64*(1.0+SLIP)};
            let pts=(px-p.entry_price)*p.side as f64/1e6;
            self.mfe=self.mfe.max(pts);self.mae=self.mae.min(pts);
        }
    }
    #[allow(clippy::too_many_arguments)]
    pub fn transition(&mut self,at:u64,before:(u64,u64,u64,bool,bool,bool,u64),order:Option<Order>,_p:Option<Position>,after:(u64,u64,u64,bool,bool,bool,u64),new_order:Option<Order>,position:Option<Position>,receipt:Option<&Receipt>,q:Option<Quote>,trade:bool){
        if after.0>before.0{
            self.mfe=0.0;self.mae=0.0;
            self.event("fill",at,json!({"side":position.map(|p|p.side),"price":position.map(|p|p.entry_price/1e6),"queue_before":order.and_then(|o|o.resting).map(|r|r.ahead),"quote":q,"trade_print":trade}));
        }
        if after.2>before.2{
            let reason=if order.is_some_and(|o|at>o.expires){"expired"}else if order.is_some_and(|o|o.resting.is_some()){"passive_best_changed"}else if trade{"capital_rejected"}else{"passive_activation_or_capital_rejected"};
            self.event("reject",at,json!({"reason":reason,"queue_remaining":order.and_then(|o|o.resting).map(|r|r.ahead),"quote":q}));
        }
        if order.is_some_and(|o|o.resting.is_none())&&new_order.is_some_and(|o|o.resting.is_some()){
            self.event("queue_activated",at,json!({"queue_ahead":new_order.and_then(|o|o.resting).map(|r|r.ahead),"quote":q}));
        }
        if after.1>before.1{self.event("exit",at,json!({"receipt":receipt,"quote":q,"mfe_points":self.mfe,"mae_points":self.mae,"entry_model":self.last_model}));}
    }
}
pub(super) fn valid(q:Quote,at:u64)->bool{q.exchange_ns<=at&&at-q.exchange_ns<=2*SEC&&q.bid>0&&q.ask>=q.bid&&q.bid_size>0&&q.ask_size>0}
#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
enum Style{MakerExit,Target,Trailing,Confidence,Reprice,Hold60,Hold120,Hold600,FastLearning,SlowLearning,Volatility,DeltaOnly}
impl Style{
    fn name(self)->&'static str{match self{Self::MakerExit=>"V2-maker-exit",Self::Target=>"V3-adaptive-target",Self::Trailing=>"V4-fee-trailing",Self::Confidence=>"V5-confidence",Self::Reprice=>"V6-reprice",Self::Hold60=>"V7-hold-60s",Self::Hold120=>"V7-hold-120s",Self::Hold600=>"V7-hold-600s",Self::FastLearning=>"V8-fast-learning",Self::SlowLearning=>"V8-slow-learning",Self::Volatility=>"V9-volatility",Self::DeltaOnly=>"V10-delta-only"}}
    fn hold(self)->u64{match self{Self::Hold60=>60*SEC,Self::Hold120=>120*SEC,Self::Hold600=>600*SEC,_=>300*SEC}}
    fn own(self)->bool{matches!(self,Self::Hold60|Self::Hold120|Self::Hold600|Self::FastLearning|Self::SlowLearning|Self::DeltaOnly)}
    fn decay(self)->f64{match self{Self::FastLearning=>0.99,Self::SlowLearning=>0.9999,_=>0.999}}
}
#[derive(Serialize,Deserialize)]
pub(super) struct Variant{
    style:Style,pub account:Account,
    #[serde(skip)] learner:Learner,#[serde(skip)] residual_sq:f64,#[serde(skip)] residual_n:u64,
    #[serde(skip)] pending_forecasts:BTreeMap<u64,f64>,#[serde(skip)] last_delta:Option<Quote>,
    #[serde(default)] exit_order:Option<Resting>,#[serde(default)] exit_ready:Option<u64>,
    #[serde(default)] exit_intent:Option<(u64,i64)>,#[serde(default)] exit_reason:Option<String>,
    #[serde(default)] target_bps:f64,#[serde(default)] repriced:bool,
}
pub(super) fn variants()->Vec<Variant>{
    [Style::MakerExit,Style::Target,Style::Trailing,Style::Confidence,Style::Reprice,Style::Hold60,Style::Hold120,Style::Hold600,Style::FastLearning,Style::SlowLearning,Style::Volatility,Style::DeltaOnly].into_iter().map(Variant::new).collect()
}
impl Variant{
    fn new(style:Style)->Self{Self{style,account:Account::new(Mode::MakerEntry),learner:Learner::new(Kind::Reversion),residual_sq:0.0,residual_n:0,pending_forecasts:BTreeMap::new(),last_delta:None,exit_order:None,exit_ready:None,exit_intent:None,exit_reason:None,target_bps:0.0,repriced:false}}
    pub fn reset_market(&mut self){self.learner=Learner::new(Kind::Reversion);self.residual_sq=0.0;self.residual_n=0;self.gap();}
    fn gap(&mut self){self.learner.gap();self.pending_forecasts.clear();self.last_delta=None;self.account.gap();self.exit_order=None;self.exit_ready=None;self.exit_intent=None;self.exit_reason=None;}
    pub fn feed_regression(&mut self,v:Venue){if v==Venue::Delta||self.style!=Style::DeltaOnly{self.gap();}}
    fn predict_signal(&mut self,at:u64,q:Quote,x:[f64;N],coeff:[f64;N],labels:u64,confidence:Option<f64>){
        let f=predict(&coeff,&x);
        let threshold=(q.ask-q.bid)as f64/q.mid()as f64*10000.0+(MAKER_FEE+FEE+2.0*SLIP)*10000.0+BUFFER_BPS;
        let side=if f>threshold{1}else if f< -threshold{-1}else{0};
        if x[1]*side as f64>=0.0{return}
        if self.style==Style::Confidence&&confidence.is_none_or(|rmse|f.abs()<threshold+rmse){return}
        if self.style==Style::Volatility&&!(5.0..=80.0).contains(&x[3]){return}
        let before=self.account.signals;self.account.signal(at,q,side,self.style.hold());
        if self.account.signals>before{
            self.target_bps=f.abs();self.repriced=false;
            self.account.evidence.signal(at,q,side,f,threshold,&coeff,&x,labels);
            if let Some(rmse)=confidence{self.account.evidence.event("confidence",at,json!({"prequential_rmse_bps":rmse}));}
        }
    }
    pub fn shared_sample(&mut self,at:u64,q:Quote,x:[f64;N],base:&Learner){
        if self.account.review_retired||self.style==Style::DeltaOnly{return}
        if self.style.own()||self.style==Style::Confidence{
            // Different hold horizons are trained against their own matured
            // labels, not against a reused 300-second outcome.
            let l=&mut self.learner;l.last_features=at;l.evaluations+=1;
            if l.pending.len()<128{let mut t=Trial::for_kind(at,x,q,Kind::Reversion);t.hold_ns=self.style.hold();l.pending.push_back(t);if self.style==Style::Confidence{if let Some(b)=l.coeff{self.pending_forecasts.insert(at,predict(&b,&x));}}}
            if l.fresh(at){if let Some(b)=l.coeff{let n=l.labels;let rmse=(self.residual_n>=100).then(||(self.residual_sq/self.residual_n as f64).sqrt());self.predict_signal(at,q,x,b,n,rmse);}}
        }else if base.fresh(at){if let Some(b)=base.coeff{self.predict_signal(at,q,x,b,base.labels,None)}}
    }
    fn mature(&mut self,q:Quote){
        let mut done=vec![];
        for (i,t) in self.learner.pending.iter_mut().enumerate(){if let Some(r)=t.advance(q){done.push((i,r));}}
        for (i,_) in done.iter().rev(){self.learner.pending.remove(*i);}
        for (_,r) in done{
            let prediction=self.pending_forecasts.remove(&r.trial.start);
            let Some(y)=r.label()else{continue};if !y.is_finite(){continue}
            let l=&mut self.learner;
            if let Some(f)=prediction{let err=y-f;self.residual_sq+=err*err;self.residual_n+=1;}
            let decay=self.style.decay();
            for i in 0..N{l.b[i]=l.b[i]*decay+r.trial.x[i]*y;for j in 0..N{l.a[i][j]=l.a[i][j]*decay+r.trial.x[i]*r.trial.x[j];}}
            l.labels+=1;l.last_label=r.end;
            if l.labels>=100&&(l.coeff.is_none()||l.labels%20==0){l.coeff=solve(l.a,l.b);}
        }
    }
    fn local_sample(&mut self,at:u64,q:Quote){
        let l=&mut self.learner;
        if !l.features.update(Venue::Delta,q){l.gap();return}
        if l.features.last_sample.is_some_and(|p|at.saturating_sub(p)<5*SEC){return}
        let Some(target)=at.checked_sub(300*SEC)else{return};
        let Some(prev)=l.features.history[0].iter().rev().find(|p|p.received_ns<=target)else{return};
        if target-prev.received_ns>800*MS{return}
        let Some((_,_,mean,vol))=l.features.range(target)else{return};
        let mid=q.mid() as f64;let trend=(mid/prev.mid()as f64-1.0)*10000.0;
        let dev=(mid/mean-1.0)*10000.0;let imb=10.0*(q.bid_size-q.ask_size)as f64/(q.bid_size+q.ask_size)as f64;
        let x=[1.0,dev,trend,vol,dev*vol/10.0,imb,-trend];
        l.features.last_sample=Some(at);l.last_features=at;l.evaluations+=1;
        if l.pending.len()<128{l.pending.push_back(Trial::for_kind(at,x,q,Kind::Reversion));}
        if l.fresh(at){if let Some(b)=l.coeff{let n=l.labels;self.predict_signal(at,q,x,b,n,None);}}
    }
    fn quote(&mut self,at:u64,q:Quote){
        let a=&mut self.account;
        if a.halted{return}
        if let Some(p)=a.position{
            a.evidence.mark(q,Some(p));
            if at/FUNDING!=p.entry_at/FUNDING{a.close(at,p.entry_price,"funding_boundary_unknown");return}
            let px=if p.side>0{q.bid as f64*(1.0-SLIP)}else{q.ask as f64*(1.0+SLIP)};
            let net_bps=((px-p.entry_price)*p.side as f64-p.entry_fee*1e9-px*FEE)/p.entry_price*10000.0;
            let hold=self.style.hold();let timed=at>=p.entry_at.saturating_add(hold);
            let target=self.style==Style::Target&&net_bps>= (self.target_bps-9.26).max(1.0);
            let peak_bps=a.evidence.mfe*1e6/p.entry_price*10000.0-(MAKER_FEE+FEE)*10000.0;
            let trail=self.style==Style::Trailing&&peak_bps>=5.0&&net_bps<=peak_bps-3.0;
            let stop=net_bps<=-25.0;
            let funding_near=at/FUNDING!=at.saturating_add(MAKER_WAIT+2*SEC)/FUNDING;
            if self.style==Style::MakerExit&&timed&&self.exit_ready.is_none()&&!a.gap_exit&&!stop&&!funding_near{
                if self.exit_intent.is_none()&&self.exit_order.is_none(){
                    let limit=if p.side>0{q.ask}else{q.bid};
                    self.exit_intent=Some((at+LATENCY,limit));
                    a.evidence.event("maker_exit_signal",at,json!({"limit":limit,"quote":q}));return
                }
                if let Some((ready,limit))=self.exit_intent{
                    if at<ready{return}
                    self.exit_intent=None;
                    let side=if p.side>0{Side::Short}else{Side::Long};
                    self.exit_order=Resting::activate(side,limit,q,at+MAKER_WAIT,0,0);
                    if let Some(r)=self.exit_order{a.evidence.event("maker_exit_resting",at,json!({"queue_ahead":r.ahead,"quote":q}));return}
                }
                if let Some(r)=self.exit_order{
                    let same=if p.side>0{q.ask==r.price}else{q.bid==r.price};
                    if same&&at<=r.expires{return}
                }
                a.evidence.event("maker_exit_fallback",at,json!({"quote":q,"reason":"passive_price_changed_or_expired"}));
                self.exit_order=None;self.exit_ready=Some(at+LATENCY);self.exit_reason=Some("maker_exit_fallback".into());
            }
            let due=timed||target||trail||stop||a.gap_exit||funding_near;
            if due&&self.exit_ready.is_none(){
                self.exit_ready=Some(at+LATENCY);self.exit_order=None;self.exit_intent=None;
                self.exit_reason=Some(if a.gap_exit{"gap_recovery_exit"}else if funding_near{"funding_guard"}else if stop{"risk_stop_25bps"}else if target{"adaptive_target"}else if trail{"fee_protected_trail"}else{"timed_exit"}.into());
                a.evidence.event("exit_signal",at,json!({"reason":self.exit_reason,"quote":q}));
            }
            if self.exit_ready.is_some_and(|t|at>=t)&&(if p.side>0{q.bid_size}else{q.ask_size})>=SIZE_SCALE{
                a.close(at,px,self.exit_reason.as_deref().unwrap_or("timed_exit"));
                self.exit_ready=None;self.exit_order=None;self.exit_intent=None;self.exit_reason=None;
            }
            return
        }
        if self.style==Style::Reprice&&!self.repriced{
            if let Some(mut o)=a.order{
                let new=if o.side>0{q.bid}else{q.ask};
                let adverse=(new-o.limit)as f64*o.side as f64/o.limit as f64*10000.0;
                if at>=o.ready&&at+LATENCY<o.expires&&new!=o.limit&&adverse.abs()<=1.0{
                    self.repriced=true;o.limit=new;o.ready=at+LATENCY;o.resting=None;a.order=Some(o);
                    a.evidence.event("reprice",at,json!({"limit":new,"quote":q}));return
                }
            }
        }
        a.quote(at,q,self.style.hold());
    }
    pub fn apply(&mut self,at:u64,d:&Decoded){
        if self.account.review_retired&&self.account.position.is_none(){return}
        if matches!(d,Decoded::Gap(_)){
            if self.style==Style::DeltaOnly&&!matches!(d,Decoded::Gap(0)){return}
            self.gap();return
        }
        let a=&self.account;let before=a.marker();let order=a.order;let p=a.position;
        let mut observed=None;let mut printed=false;
        match d{
            Decoded::Quote(Venue::Delta,q)=>{
                let q=Quote{received_ns:at,..*q};if !valid(q,at){return}
                if self.last_delta.is_some_and(|p|q.exchange_ns<p.exchange_ns||q.received_ns<p.received_ns||(q.sequence!=0&&p.sequence!=0&&q.sequence<p.sequence)){self.gap();return}
                self.last_delta=Some(q);observed=Some(q);self.quote(at,q);
                if !self.account.review_retired&&(self.style.own()||self.style==Style::Confidence){self.mature(q);}
                if !self.account.review_retired&&self.style==Style::DeltaOnly{self.local_sample(at,q);}
            }
            Decoded::DeltaTrade(t)=>{
                if t.exchange_ns>at||at-t.exchange_ns>2*SEC{return}
                printed=true;
                if let Some(mut r)=self.exit_order{
                    if r.trade(Trade{at_ns:at,..*t}){self.account.close_with_fee(at,r.price as f64,"maker_exit",MAKER_FEE);self.exit_order=None;self.exit_ready=None;self.exit_intent=None;self.exit_reason=None;}
                    else{self.exit_order=Some(r);}
                }else{self.account.trade(at,t);}
            }
            _=>return
        }
        let a=&mut self.account;
        let after=a.marker();a.evidence.transition(at,before,order,p,after,a.order,a.position,a.last_receipt.as_ref(),observed,printed);
    }
    pub fn report(&self,base:&Learner,at:u64)->Value{
        let learner=if self.style.own()||self.style==Style::Confidence{&self.learner}else{base};
        let mut r=self.account.report(Kind::Reversion,learner,at);
        r["mode"]=json!(self.style.name());r["hold_seconds"]=json!(self.style.hold()/SEC);r["review_retired"]=json!(self.account.review_retired);r["retired"]=json!(self.account.review_retired);if self.account.review_retired{r["state"]=json!(if self.account.position.is_some(){"retired-draining"}else{"retired"});}
        r["signal_source"]=json!(if self.style==Style::DeltaOnly{"delta-only"}else{"delta-binance-bybit"});
        r["exit_policy"]=json!(if self.style==Style::MakerExit{"maker-with-taker-fallback"}else{"taker"});
        if self.style==Style::MakerExit{r["exit_fee_percent"]=json!(null);}
        r["audit_events"]=json!(self.account.evidence.seq);r
    }
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn unique_variants_and_horizons(){let v=variants();assert_eq!(v.len(),12);let mut n=v.iter().map(|v|v.style.name()).collect::<Vec<_>>();n.sort();n.dedup();assert_eq!(n.len(),12);assert_eq!(Style::Hold600.hold(),600*SEC);}
    #[test]fn retire_preserves_ledger(){let mut f=Forward::new(Kind::Reversion);f.accounts[1].closed=3;f.accounts[1].net=0.27;f.focus_s9();assert_eq!(f.accounts[1].net,0.27);assert_eq!(f.accounts[1].closed,3);assert_eq!(f.active(),13);assert!(f.report(0)[0]["retired"].as_bool().unwrap());}
}
