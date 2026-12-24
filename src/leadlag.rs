//! Shared native Lead-Lag B signal kernel. No I/O, private API or heap allocation.
use crate::{Quote,Side,Venue};
use std::time::Instant;
pub const MAX_AGE_NS:u64=300_000_000;
pub const MAX_SKEW_NS:u64=150_000_000;
pub const ENTRY_GAP_PPM:i128=1667;
pub const EXIT_GAP_QUARTER_PPM:i128=1667;
pub const DEMO_ENTRY_GAP_PPM:i128=1250;
pub const DEMO_EXIT_GAP_QUARTER_PPM:i128=1250;
pub const PAPER_GAPS_PPM:[u32;1]=[1667];
#[derive(Clone,Copy,Debug,PartialEq,Eq,serde::Serialize,serde::Deserialize)] pub enum Asset{Btc,Eth}
#[derive(Clone,Copy,Debug,PartialEq,Eq)] pub enum Action{Hold,OpenLong,OpenShort,CloseLong,CloseShort}
#[derive(Clone,Copy,Debug,PartialEq,Eq,serde::Serialize,serde::Deserialize)] pub struct Signal{pub asset:Asset,pub binance:Quote,pub delta:Quote,pub observed_ns:u64}
fn valid(q:Quote,now:u64)->bool{
    q.bid>0&&q.ask>=q.bid&&q.bid_size>0&&q.ask_size>0&&
    q.exchange_ns<=q.received_ns&&q.received_ns<=now&&now-q.received_ns<=MAX_AGE_NS&&now-q.exchange_ns<=MAX_AGE_NS
}
impl Signal{
    pub fn new(asset:Asset,b:Quote,d:Quote,now:u64)->Option<Self>{
        if !valid(b,now)||!valid(d,now)||b.exchange_ns.abs_diff(d.exchange_ns)>MAX_SKEW_NS{return None}
        Some(Self{asset,binance:b,delta:d,observed_ns:b.received_ns.max(d.received_ns)})
    }
    /// Stable correlation key for this exact synchronized two-venue quote pair.
    /// The consumer clock is excluded, so Paper and Live independently agree.
    pub fn trace_key(self)->u64{
        let mut h=0xcbf29ce484222325u64;
        let asset=if self.asset==Asset::Btc{0u64}else{1u64};
        let values=[asset,self.binance.exchange_ns,self.binance.sequence,
            self.binance.bid as u64,self.binance.ask as u64,self.binance.bid_size as u64,self.binance.ask_size as u64,
            self.delta.exchange_ns,self.delta.sequence,
            self.delta.bid as u64,self.delta.ask as u64,self.delta.bid_size as u64,self.delta.ask_size as u64];
        for value in values{for byte in value.to_le_bytes(){h^=byte as u64;h=h.wrapping_mul(0x100000001b3);}}
        h
    }
    pub fn trace_id(self)->String{Self::trace_id_from_key(self.asset,self.trace_key())}
    pub fn trace_id_from_key(asset:Asset,key:u64)->String{
        format!("llb1-{}-{key:016x}",if asset==Asset::Btc{"btc"}else{"eth"})
    }
    // Shared production/Paper rule. Demo uses its own explicit gap pair.
    pub fn evaluate(self)->Rules{
        self.evaluate_with_gaps(ENTRY_GAP_PPM,EXIT_GAP_QUARTER_PPM)
    }
    /// Exact percentage-gap evaluation; exit comparisons use a 4x denominator.
    pub(crate) fn evaluate_with_gaps(self,entry_gap_ppm:i128,exit_gap_quarter_ppm:i128)->Rules{
        let l=self.binance.bid as i128-self.delta.ask as i128;
        let s=self.binance.ask as i128-self.delta.bid as i128;
        let ask=self.delta.ask as i128;
        let bid=self.delta.bid as i128;
        Rules{
            flat:if l*1_000_000>=ask*entry_gap_ppm{Action::OpenLong}
                 else if s*1_000_000<=-bid*entry_gap_ppm{Action::OpenShort}
                 else{Action::Hold},
            long:if s*4_000_000<=bid*exit_gap_quarter_ppm{Action::CloseLong}else{Action::Hold},
            short:if l*4_000_000>=-ask*exit_gap_quarter_ppm{Action::CloseShort}else{Action::Hold}
        }
    }
    /// Independent percentage-gap paper research. Entry ppm and exact quarter exit.
    pub(crate) fn evaluate_percent_paper(self,gap_ppm:u32)->Rules{
        let gap=gap_ppm as i128;
        self.evaluate_with_gaps(gap,gap)
    }
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]pub struct Rules{pub flat:Action,pub long:Action,pub short:Action}
impl Rules{pub fn for_position(self,p:Option<Side>)->Action{match p{None=>self.flat,Some(Side::Long)=>self.long,Some(Side::Short)=>self.short}}}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]pub struct Decisions{pub signal:Signal,pub rules:Rules,pub paper:Action,pub demo:Action}
#[derive(Default)]pub struct Shared{quotes:[[Option<Quote>;2];2],last_ns:[u64;2]}
impl Shared{
    pub(crate) fn quote(&self,a:Asset,v:Venue,now:u64)->Option<Quote>{
        let ai=if a==Asset::Btc{0}else{1};let vi=match v{Venue::Delta=>0,Venue::Binance=>1,_=>return None};
        self.quotes[ai][vi].filter(|q|valid(*q,now))
    }
    pub fn update(&mut self,a:Asset,v:Venue,q:Option<Quote>,now:u64,paper:Option<Side>,demo:Option<Side>)->Option<Decisions>{
        let ai=match a{Asset::Btc=>0,Asset::Eth=>1};
        let vi=match v{Venue::Delta=>0,Venue::Binance=>1,_=>return None};
        if now<self.last_ns[ai]{self.quotes[ai]=[None;2];return None}
        self.last_ns[ai]=now;
        let slot=&mut self.quotes[ai][vi];
        if let Some(q)=q{
            if !valid(q,now)||slot.is_some_and(|old|q.exchange_ns<old.exchange_ns||
                (q.sequence!=0&&old.sequence!=0&&q.sequence<old.sequence)){
                *slot=None;return None
            }
            *slot=Some(q)
        }else{*slot=None;return None}
        let signal=Signal::new(a,self.quotes[ai][1]?,self.quotes[ai][0]?,now)?;
        let rules=signal.evaluate();
        Some(Decisions{signal,rules,paper:rules.for_position(paper),demo:rules.for_position(demo)})
    }
}
fn q(bid:i64,ask:i64,t:u64)->Quote{Quote{bid,ask,bid_size:5,ask_size:5,exchange_ns:t,received_ns:t,sequence:t}}
pub fn benchmark(n:u64){
    let mut shared=Shared::default();let start=Instant::now();let mut count=0;
    for i in 1..=n{
        let a=if i%2==0{Asset::Btc}else{Asset::Eth};
        let d=if a==Asset::Btc{50_000_000_000}else{2_000_000_000};
        let b=d+150_000_000;
        let _=shared.update(a,Venue::Delta,Some(q(d,d+1_000_000,i)),i,None,Some(Side::Short));
        count+=u64::from(std::hint::black_box(shared.update(a,Venue::Binance,Some(q(b,b+1_000_000,i)),i,None,Some(Side::Short))).is_some());
    }
    println!("synthetic shared signal pairs={n} valid={count} mean_ns_per_pair={:.2}; excludes feed parse, journal, signing and network",start.elapsed().as_nanos() as f64/n.max(1) as f64);
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn btc_thresholds_and_independent_positions(){
        let mut s=Shared::default();
        assert!(s.update(Asset::Btc,Venue::Delta,Some(q(50_000_000_000,50_001_000_000,1)),1,None,None).is_none());
        let x=s.update(Asset::Btc,Venue::Binance,Some(q(50_113_000_000,50_114_000_000,2)),2,None,Some(Side::Short)).unwrap();
        assert_eq!((x.paper,x.demo),(Action::OpenLong,Action::CloseShort));
        let x=s.update(Asset::Btc,Venue::Binance,Some(q(49_887_000_000,49_888_000_000,3)),3,None,Some(Side::Long)).unwrap();
        assert_eq!((x.paper,x.demo),(Action::OpenShort,Action::CloseLong));
    }
    #[test]fn percentage_paper_exact_boundaries_all_gaps_both_assets(){
        for gap in PAPER_GAPS_PPM{
            for (a,p) in [(Asset::Btc,48_000_000_000i64),(Asset::Eth,2_000_000_000i64)]{
                let d=q(p,p,1);let en=p*gap as i64/1_000_000;let ex=p*gap as i64/4_000_000;
                let rules=|x:i64|Signal::new(a,q(p+x,p+x,1),d,1).unwrap().evaluate_percent_paper(gap);
                assert_eq!(rules(en).flat,Action::OpenLong);assert_eq!(rules(en-1).flat,Action::Hold);
                assert_eq!(rules(-en).flat,Action::OpenShort);assert_eq!(rules(-en+1).flat,Action::Hold);
                assert_eq!(rules(ex).long,Action::CloseLong);assert_eq!(rules(ex+1).long,Action::Hold);
                assert_eq!(rules(-ex).short,Action::CloseShort);assert_eq!(rules(-ex-1).short,Action::Hold);
            }
        }
    }
    #[test]fn demo_gap_pair_is_independent_and_exact_for_btc_and_eth(){
        for (asset,price) in [(Asset::Btc,50_000_000_000i64),(Asset::Eth,2_000_000_000i64)]{
            let d=q(price,price,1);
            let entry=price*DEMO_ENTRY_GAP_PPM as i64/1_000_000;
            let exit=price*DEMO_EXIT_GAP_QUARTER_PPM as i64/4_000_000;
            let rules=|offset:i64|Signal::new(asset,q(price+offset,price+offset,1),d,1).unwrap()
                .evaluate_with_gaps(DEMO_ENTRY_GAP_PPM,DEMO_EXIT_GAP_QUARTER_PPM);
            assert_eq!(rules(entry).flat,Action::OpenLong);
            assert_eq!(rules(entry-1).flat,Action::Hold);
            assert_eq!(rules(-entry).flat,Action::OpenShort);
            assert_eq!(rules(-entry+1).flat,Action::Hold);
            assert_eq!(rules(exit).long,Action::CloseLong);
            assert_eq!(rules(exit+1).long,Action::Hold);
            assert_eq!(rules(-exit).short,Action::CloseShort);
            assert_eq!(rules(-exit-1).short,Action::Hold);
        }
        assert_eq!(ENTRY_GAP_PPM,1667);
        assert_eq!(EXIT_GAP_QUARTER_PPM,1667);
    }
    #[test]fn shared_percentage_gaps_exact_for_btc_and_eth(){
        for (asset,price) in [(Asset::Btc,50_000_000_000i64),(Asset::Eth,2_000_000_000i64)]{
            let d=q(price,price,1);
            let entry=price*ENTRY_GAP_PPM as i64/1_000_000;
            let exit=price*EXIT_GAP_QUARTER_PPM as i64/4_000_000;
            let rules=|offset:i64|Signal::new(asset,q(price+offset,price+offset,1),d,1).unwrap().evaluate();
            assert_eq!(rules(entry).flat,Action::OpenLong);
            assert_eq!(rules(entry-1).flat,Action::Hold);
            assert_eq!(rules(-entry).flat,Action::OpenShort);
            assert_eq!(rules(-entry+1).flat,Action::Hold);
            assert_eq!(rules(exit).long,Action::CloseLong);
            assert_eq!(rules(exit+1).long,Action::Hold);
            assert_eq!(rules(-exit).short,Action::CloseShort);
            assert_eq!(rules(-exit-1).short,Action::Hold);
        }
    }
    #[test]fn stale_future_skew_and_crossed_rejected(){
        let d=q(100,101,1);
        assert!(Signal::new(Asset::Btc,d,d,MAX_AGE_NS+2).is_none());
        assert!(Signal::new(Asset::Btc,d,q(100,101,2),1).is_none());
        assert!(Signal::new(Asset::Btc,d,q(100,101,MAX_SKEW_NS+2),MAX_SKEW_NS+2).is_none());
        assert!(Signal::new(Asset::Btc,q(102,101,1),d,1).is_none());
    }
    #[test]fn gaps_and_assets_do_not_bridge(){
        let mut s=Shared::default();let a=Asset::Btc;
        s.update(a,Venue::Delta,Some(q(100,101,1)),1,None,None);
        assert!(s.update(Asset::Eth,Venue::Binance,Some(q(200,201,2)),2,None,None).is_none());
        assert!(s.update(a,Venue::Binance,Some(q(200,201,2)),2,None,None).is_some());
        s.update(a,Venue::Delta,None,3,None,None);
        assert!(s.update(a,Venue::Binance,Some(q(200,201,4)),4,None,None).is_none());
    }
}

// Read-only collector integration. All timestamps in this observer are UTC ns.
// Never treat collector-relative receipt time as an exchange timestamp.
#[derive(serde::Deserialize)]
struct DeltaL1<'a>{
    #[serde(rename="type")]kind:&'a str,sy:&'a str,bp:&'a str,ap:&'a str,bs:&'a str,
    #[serde(rename="as")]ask_size:&'a str,ts:u64,
}
#[derive(serde::Deserialize)]
struct BinanceL1<'a>{
    e:&'a str,s:&'a str,b:&'a str,a:&'a str,
    #[serde(rename="B")]bid_size:&'a str,#[serde(rename="A")]ask_size:&'a str,
    #[serde(rename="T",default)]trade_ms:Option<u64>,
    #[serde(rename="E",default)]event_ms:Option<u64>,u:u64,
}
#[derive(serde::Deserialize)]
struct Combined<'a>{#[serde(borrow)]data:BinanceL1<'a>}
pub(crate) fn decode_l1(source:u8,bytes:&[u8],received:u64)->Option<(Asset,Venue,Quote)>{
    let (asset,venue,b,a,bs,asz,exchange_ns,sequence)=match source{
        0=>{
            let d:DeltaL1=serde_json::from_slice(bytes).ok()?;
            if d.kind!="ob_l1"{return None}
            let asset=match d.sy{"BTCUSD"=>Asset::Btc,"ETHUSD"=>Asset::Eth,_=>return None};
            (asset,Venue::Delta,d.bp,d.ap,d.bs,d.ask_size,d.ts.checked_mul(1_000)?,0)
        }
        1=>{
            let d:Combined=serde_json::from_slice(bytes).ok()?;let d=d.data;
            if d.e!="bookTicker"{return None}
            let asset=match d.s{"BTCUSDT"=>Asset::Btc,"ETHUSDT"=>Asset::Eth,_=>return None};
            (asset,Venue::Binance,d.b,d.a,d.bid_size,d.ask_size,d.trade_ms.or(d.event_ms)?.checked_mul(1_000_000)?,d.u)
        }
        _=>return None,
    };
    Some((asset,venue,Quote{bid:crate::fixed(b,6)?,ask:crate::fixed(a,6)?,bid_size:crate::fixed(bs,8)?,ask_size:crate::fixed(asz,8)?,exchange_ns,received_ns:received,sequence}))
}
#[derive(Default)]pub struct Observer{
    engine:Shared,updates:[u64;2],valid_pairs:[u64;2],last:[Option<Signal>;2],
    hist:crate::status::Hist,shadow:crate::leadlag_native_paper::Shadow,
}
impl Observer{
    pub fn open_paper(dir:&std::path::Path)->std::io::Result<Self>{
        let paper_dir=dir.with_file_name("native-paper-live-1667");
        if !paper_dir.join("active").is_file(){return Err(std::io::Error::other("Live-matched BTC paper ledger is not activated"));}
        let mut s=Self::default();
        s.shadow=crate::leadlag_native_paper::Shadow::open_percent(&paper_dir,1667)?;
        Ok(s)
    }
    pub fn refresh_paper_activation(&mut self){self.shadow.refresh_activation();}
    pub fn load_paper_terms(&mut self,v:&serde_json::Value,now:u64){self.shadow.load_terms(v,now);}
    pub fn observe(&mut self,source:u8,received:u64,bytes:&[u8],now:u64){
        if source>1{return}
        let venue=if source==0{Venue::Delta}else{Venue::Binance};
        if bytes.is_empty(){
            self.shadow.observe(source,received,bytes,now);
            for asset in [Asset::Btc,Asset::Eth]{self.engine.update(asset,venue,None,now,None,None);}
            self.last=[None;2];return
        }
        let marker=if source==0{b"\"ob_l1\"".as_slice()}else{b"\"bookTicker\"".as_slice()};
        if !bytes.windows(marker.len()).any(|w|w==marker){
            if source==0{self.shadow.observe(source,received,bytes,now);}
            return
        }
        let begin=Instant::now();
        if let Some((asset,v,q))=decode_l1(source,bytes,received){
            let i=if asset==Asset::Btc{0}else{1};
            self.updates[i]+=1;
            let signal=if asset==Asset::Btc{
                self.shadow.on_quote(asset,v,q,now);
                self.shadow.paper_signal(asset,now)
            }else{
                self.engine.update(asset,v,Some(q),now,None,None).map(|d|d.signal)
            };
            self.last[i]=signal;
            self.valid_pairs[i]+=u64::from(signal.is_some());
        }else{
            self.shadow.observe(source,received,b"",now);
            for asset in [Asset::Btc,Asset::Eth]{self.engine.update(asset,venue,None,now,None,None);}
            self.last=[None;2];
        }
        self.hist.add(begin.elapsed().as_nanos().min(u64::MAX as u128)as u64);
    }
    pub fn live_signals(&self,now:u64)->[Option<Signal>;2]{
        if !self.shadow.authoritative(){return [None;2]}
        let mut signals=self.last.map(|s|s.and_then(|s|Signal::new(s.asset,s.binance,s.delta,now)));
        // BTC is sourced only from the actual Paper Shadow Runtime.
        signals[0]=self.shadow.paper_signal(Asset::Btc,now);
        signals
    }
    pub fn report(&self,now:u64)->serde_json::Value{
        let rows=[Asset::Btc,Asset::Eth].into_iter().enumerate().map(|(i,asset)|{
            let fresh=if asset==Asset::Btc{self.shadow.paper_signal(asset,now)}
                else{self.last[i].and_then(|s|Signal::new(asset,s.binance,s.delta,now))};
            let rules=fresh.map(|s|s.evaluate());
            let flat=rules.map(|r|format!("{:?}",r.flat));
            serde_json::json!({"asset":if i==0{"BTC"}else{"ETH"},"quote_updates":self.updates[i],"valid_pairs":self.valid_pairs[i],
                "fresh":fresh.is_some(),"flat_candidate":flat,"long_candidate":rules.map(|r|format!("{:?}",r.long)),"short_candidate":rules.map(|r|format!("{:?}",r.short)),"signal_age_ms":fresh.map(|s|(now-s.observed_ns)/1_000_000),"shared_quote_pair":fresh.map(|s|serde_json::json!({"binance":s.binance,"delta":s.delta,"observed_ns":s.observed_ns}))})
        }).collect::<Vec<_>>();
        serde_json::json!({"mode":"read_only_native_observer","orders_enabled":false,"paper_positions_migrated":self.shadow.authoritative(),
            "execution_readiness":{"native_writer":"built_in_testnet_feature_only","live_execution_wired":false,"authenticated_demo_verified":false,"native_paper_authoritative":self.shadow.authoritative(),"recovery":"offline_tested_not_started","wallet_usd":10,"lots_per_asset":1,"leverage":10,"activation":"disabled"},
            "includes_parse_p95_ns_upper":self.hist.quantile(95),"includes_parse_p99_ns_upper":self.hist.quantile(99),"assets":rows,"paper_shadow":self.shadow.report(now),"paper_gap_variants":[]})
    }
}
#[cfg(test)]mod observer_tests{
    use super::*;
    #[test]fn live_btc_signal_is_the_authoritative_paper_shadow_signal(){
        let t=1_775_000_000_000_000_000u64;
        let paper_dir=std::env::temp_dir().join(format!("observer-paper-signal-{}-{}",std::process::id(),t));
        let mut o=Observer::default();
        o.shadow=crate::leadlag_native_paper::Shadow::open_percent(&paper_dir,1667).unwrap();
        std::fs::write(paper_dir.join("active"),b"paper-only").unwrap();o.refresh_paper_activation();
        o.observe(0,t,br#"{"type":"ob_l1","sy":"BTCUSD","bp":"50000","ap":"50000.5","bs":"5","as":"5","ts":1775000000000000}"#,t);
        o.observe(1,t,br#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","s":"BTCUSDT","b":"50113","a":"50114","B":"1","A":"1","T":1775000000000,"E":1775000000000,"u":2}}"#,t);
        let live=o.live_signals(t)[0].unwrap();
        let paper=o.shadow.paper_signal(Asset::Btc,t).unwrap();
        assert_eq!(live.trace_id(),paper.trace_id());
        assert_eq!(live.evaluate().flat,Action::OpenLong);
        drop(o);std::fs::remove_dir_all(paper_dir).unwrap();
    }
    #[test]fn observer_is_btc_only_and_rejects_old_quote_pairs(){
        let mut o=Observer::default();let t=1_775_000_000_000_000_000u64;
        o.observe(0,t,br#"{"type":"ob_l1","sy":"BTCUSD","bp":"50000","ap":"50000.5","bs":"5","as":"5","ts":1775000000000000}"#,t);
        o.observe(1,t,br#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","s":"BTCUSDT","b":"50100.5","a":"50101","B":"1","A":"1","T":1775000000000,"E":1775000000000,"u":1}}"#,t);
        let report=o.report(t);
        assert_eq!(report["assets"][0]["fresh"],true);
        assert_eq!(report["assets"][1]["fresh"],false);
        assert_eq!(report["paper_gap_variants"].as_array().unwrap().len(),0);
        assert_eq!(report["execution_readiness"]["live_execution_wired"],false);
        assert_eq!(report["execution_readiness"]["authenticated_demo_verified"],false);
        assert_eq!(o.report(t+MAX_AGE_NS+1)["assets"][0]["fresh"],false);
        o.observe(1,t+1,b"",t+1);
        assert_eq!(o.report(t+1)["assets"][0]["fresh"],false);
    }
}


#[cfg(test)]
mod trace_id_tests{
    use super::*;
    fn q(bid:i64,ask:i64,t:u64,seq:u64)->Quote{Quote{bid,ask,bid_size:10,ask_size:11,exchange_ns:t,received_ns:t+1,sequence:seq}}
    #[test]fn signal_trace_id_is_stable_and_quote_pair_specific(){
        let b=q(50_100,50_101,100_000_000,7);let d=q(50_000,50_001,101_000_000,8);
        let a=Signal::new(Asset::Btc,b,d,200_000_000).unwrap();
        let same=Signal::new(Asset::Btc,Quote{received_ns:120_000_000,..b},Quote{received_ns:130_000_000,..d},200_000_000).unwrap();
        let changed=Signal::new(Asset::Btc,q(50_100,50_101,100_000_000,9),d,200_000_000).unwrap();
        assert_eq!(a.trace_id(),same.trace_id(),"local receive clocks must not change the exchange signal ID");
        assert_ne!(a.trace_id(),changed.trace_id());
        assert!(a.trace_id().starts_with("llb1-btc-"));
        assert_ne!(a.trace_id(),Signal::new(Asset::Eth,b,d,200_000_000).unwrap().trace_id());
    }
}
