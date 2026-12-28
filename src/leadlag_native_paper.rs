//! Public shared-feed native paper shadow. Does not replace the legacy ledger,
//! does not instantiate Demo execution. Missing evidence prevents entries.
use crate::{leadlag::{Asset,decode_l1},leadlag_runtime::{Runtime,PaperEvidence},
    leadlag_paper::{Lane,Mark,Funding,Terms},Venue};
use serde_json::{Value,json};
use std::{fs::{self,File,OpenOptions},io::{self,Read,Write},path::{Path,PathBuf},collections::VecDeque};
use serde::{Serialize,Deserialize};
use crate::leadlag_paper::Trade;
const SEC:u64=1_000_000_000;
fn idx(a:Asset)->usize{if a==Asset::Btc{0}else{1}}
fn asset(s:&str)->Option<Asset>{match s{"BTCUSD"|"MARK:BTCUSD"=>Some(Asset::Btc),"ETHUSD"|"MARK:ETHUSD"=>Some(Asset::Eth),_=>None}}
fn u(v:&Value)->Option<u64>{v.as_u64().or_else(||v.as_str()?.parse().ok())}
fn dec(v:&Value,d:u32)->Option<i64>{
    let s=v.as_str().map(str::to_owned).unwrap_or_else(||v.to_string());
    crate::fixed(&s,d)
}
fn funding_ppm(v:&Value)->Option<i32>{
    // Delta publishes percent as a JSON number with floating point tails
    // (e.g. 0.010000000000000002). Round to the nearest fractional ppm.
    let p=v.as_f64().or_else(||v.as_str()?.parse().ok())?;
    (p.is_finite()&&p.abs()<=10.0).then(||(p*10_000.0).round() as i32)
}
#[derive(Clone,Copy,Default)]struct Evidence{mark:Option<Mark>,rate:Option<Funding>,previous_mark:Option<Mark>,previous_rate:Option<Funding>,terms:Option<Terms>}
#[derive(Serialize,Deserialize)]
struct Record{seq:u64,lanes:[Lane;2],asset:Option<usize>,trade:Option<Trade>}
struct Journal{dir:PathBuf,seq:u64,initial:[Lane;2],recent:[VecDeque<Trade>;2],_lock:File}
impl Journal{
    fn open(dir:&Path,seed:[Lane;2])->io::Result<(Self,[Lane;2])>{
        let lock=OpenOptions::new().read(true).write(true).create(true).truncate(false).open(dir.join("owner.lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        let mut seqs=Vec::new();
        for x in fs::read_dir(dir)?{
            let x=x?;let n=x.file_name().into_string().map_err(|_|io::Error::other("invalid journal filename"))?;
            if n=="owner.lock"||n=="manifest.json"||n=="active"{continue}
            if let Some(s)=n.strip_suffix(".paper.json"){seqs.push(s.parse::<u64>().map_err(io::Error::other)?);}
            else{return Err(io::Error::other("unexpected native journal file"))}
        }
        seqs.sort_unstable();let mut lanes=seed;let mut recent=[VecDeque::new(),VecDeque::new()];
        for (i,seq) in seqs.iter().enumerate(){
            if *seq!=i as u64{return Err(io::Error::other("native journal sequence gap"))}
            let r:Record=serde_json::from_reader(File::open(dir.join(format!("{seq:020}.paper.json")))?)?;
            if r.seq!=*seq||r.lanes.iter().any(|l|l.closed>l.entries||l.entries-l.closed!=u64::from(l.position.is_some())){return Err(io::Error::other("invalid native paper record"))}
            if *seq==0&&(r.lanes!=seed||r.trade.is_some()){return Err(io::Error::other("native seed mismatch"))}
            if let Some(t)=r.trade{let a=r.asset.filter(|a|*a<2).ok_or_else(||io::Error::other("invalid trade asset"))?;recent[a].push_back(t);if recent[a].len()>100{recent[a].pop_front();}}
            lanes=r.lanes;
        }
        let fresh=seqs.is_empty();
        let mut j=Self{dir:dir.to_owned(),seq:seqs.last().copied().unwrap_or(0),initial:seed,recent,_lock:lock};
        if fresh{j.write(0,seed,None,None)?;}
        Ok((j,lanes))
    }
    fn write(&mut self,seq:u64,lanes:[Lane;2],asset:Option<usize>,trade:Option<Trade>)->io::Result<()>{
        let r=Record{seq,lanes,asset,trade};
        let mut f=OpenOptions::new().write(true).create_new(true).open(self.dir.join(format!("{seq:020}.paper.json")))?;
        serde_json::to_writer(&mut f,&r)?;f.flush()?;f.sync_all()?;File::open(&self.dir)?.sync_all()?;
        self.seq=seq;
        if let (Some(a),Some(t))=(r.asset,r.trade){self.recent[a].push_back(t);if self.recent[a].len()>100{self.recent[a].pop_front();}}
        Ok(())
    }
}
impl Drop for Journal{fn drop(&mut self){let _=fs2::FileExt::unlock(&self._lock);}}
pub struct Shadow{runtime:Runtime,e:[Evidence;2],updates:[u64;2],closed:[u64;2],journal:Option<Journal>,active:bool,failed:bool,gap_ppm:Option<u32>}
impl Default for Shadow{fn default()->Self{Self{runtime:Runtime::new(1,2).unwrap(),e:[Evidence::default();2],updates:[0;2],closed:[0;2],journal:None,active:false,failed:false,gap_ppm:None}}}
impl Shadow{
    pub fn open(dir:&Path)->io::Result<Self>{
        let mut buf=Vec::new();File::open(dir.join("manifest.json"))?.take(1_048_577).read_to_end(&mut buf)?;
        if buf.len()>1_048_576{return Err(io::Error::other("migration manifest too large"))}
        let m:Value=serde_json::from_slice(&buf)?;
        let seed=flat_seed(&m).ok_or_else(||io::Error::other("invalid flat migration seed"))?;
        let (j,lanes)=Journal::open(dir,seed)?;
        let mut s=Self::default();s.runtime.paper=lanes;s.journal=Some(j);s.refresh_activation();Ok(s)
    }
    /// Brand-new, independent research ledger. Never seed from or write to
    /// the baseline journal. An explicit marker prevents accidental activation.
    pub fn open_percent(dir:&Path,gap_ppm:u32)->io::Result<Self>{
        if !crate::leadlag::PAPER_GAPS_PPM.contains(&gap_ppm){return Err(io::Error::other("unsupported paper gap"))}
        fs::create_dir_all(dir)?;
        #[cfg(unix)]{use std::os::unix::fs::PermissionsExt;fs::set_permissions(dir,fs::Permissions::from_mode(0o700))?;}
        let seed=[Lane::default();2];
        let (j,lanes)=Journal::open(dir,seed)?;
        let mut s=Self::default();s.gap_ppm=Some(gap_ppm);s.runtime.paper=lanes;s.journal=Some(j);
        s.refresh_activation();Ok(s)
    }
    fn market(&mut self,a:Asset,v:Venue,q:Option<crate::Quote>,now:u64,ev:PaperEvidence)->Option<Trade>{
        if let Some(gap)=self.gap_ppm{self.runtime.market_percent(a,v,q,now,ev,gap)}else{self.runtime.market(a,v,q,now,ev)}
    }
    pub fn refresh_activation(&mut self){
        if let Some(j)=&self.journal{self.active=j.dir.join("active").is_file()&&!self.failed;}
    }
    pub fn authoritative(&self)->bool{self.active&&self.journal.is_some()&&!self.failed}
    /// Read-only access to the latest signal generated by the Paper Runtime.
    pub(crate) fn paper_signal(&self,a:Asset,now:u64)->Option<crate::leadlag::Signal>{
        if !self.can_step(){return None}
        self.runtime.paper_signal(a,now)
    }
    fn persist(&mut self,before:[Lane;2],asset:usize,trade:Option<Trade>){
        if !self.authoritative(){return}
        if !self.runtime.paper.iter().zip(before).any(|(a,b)|a.durable_changed(b))&&trade.is_none(){return}
        let j=self.journal.as_mut().unwrap();
        let result=j.seq.checked_add(1).ok_or_else(||io::Error::other("native paper sequence overflow"))
            .and_then(|seq|j.write(seq,self.runtime.paper,Some(asset),trade));
        if let Err(e)=result{self.failed=true;self.active=false;self.runtime.paper=before;eprintln!("native paper journal halted: {e}");}
    }
    fn can_step(&self)->bool{!self.failed&&(self.journal.is_none()||self.active)}
    // Product terms supplied from verified public metadata only. No defaults.
    pub fn set_terms(&mut self,a:Asset,t:Option<Terms>){self.e[idx(a)].terms=t;}
    pub fn load_terms(&mut self,v:&Value,now:u64){
        for a in [Asset::Btc,Asset::Eth]{
            let key=if a==Asset::Btc{"BTCUSD"}else{"ETHUSD"};
            let t=(||{
                let x=v.get(key)?;let at=u(x.get("observed_ns")?)?;
                if at>now||now-at>600*SEC||x.get("symbol")?.as_str()!=Some(key)||
                   x.get("trading_status")?.as_str()!=Some("operational")||
                   x.get("contract_type")?.as_str()!=Some("perpetual_futures")||x.get("is_quanto")?.as_bool()!=Some(false)||
                   dec(x.get("contract_value")?,6)?!=if a==Asset::Btc{1000}else{10000}{return None}
                let fee=dec(x.get("taker_commission_rate")?,6)? as i128;
                Some(Terms{at,taker_gst_ppm:u32::try_from((fee*118+99)/100).ok()?,maintenance_ppm:u32::try_from(dec(x.get("maintenance_margin")?,4)?).ok()?,
                    initial_ppm:u32::try_from(dec(x.get("initial_margin")?,4)?).ok()?,max_notional_micro:dec(x.get("max_leverage_notional")?,6)?})
            })();
            self.set_terms(a,t);
        }
    }
    fn advance(&mut self,a:Asset,now:u64){
        let i=idx(a);let e=self.e[i];let p=&mut self.runtime.paper[i];
        if let Some(pos)=p.position{
            if pos.due<=now{
                let f=e.rate.filter(|f|f.due==pos.due).or(e.previous_rate.filter(|f|f.due==pos.due));
                let m=e.mark.filter(|m|m.at<pos.due).or(e.previous_mark.filter(|m|m.at<pos.due));
                p.settle(a,now,f,m);
            }
        }
    }
    fn evidence(&self,a:Asset)->PaperEvidence{let e=self.e[idx(a)];PaperEvidence{terms:e.terms,funding:e.rate,mark:e.mark}}
    pub(crate) fn on_quote(&mut self,a:Asset,v:Venue,q:crate::Quote,now:u64){
        let i=idx(a);self.updates[i]+=1;
        if !self.can_step(){return}
        let before=self.runtime.paper;self.advance(a,now);let ev=self.evidence(a);
        let trade=self.market(a,v,Some(q),now,ev);
        if trade.is_some(){self.closed[i]+=1;}
        self.persist(before,i,trade);
    }
    pub fn observe(&mut self,source:u8,received:u64,bytes:&[u8],now:u64){
        if source>1{return}
        let venue=if source==0{Venue::Delta}else{Venue::Binance};
        if bytes.is_empty(){
            for a in [Asset::Btc,Asset::Eth]{
                if source==0{let e=&mut self.e[idx(a)];e.mark=None;e.rate=None;e.previous_mark=None;e.previous_rate=None;}
                if self.can_step(){let before=self.runtime.paper;self.advance(a,now);let e=self.evidence(a);let trade=self.market(a,venue,None,now,e);self.persist(before,idx(a),trade);}
            }return
        }
        if source==0&&(bytes.windows(12).any(|w|w==b"\"mark_price\"")||bytes.windows(14).any(|w|w==b"\"funding_rate\"")){
            let Ok(v)=serde_json::from_slice::<Value>(bytes)else{return};
            let Some(a)=v.get("sy").and_then(Value::as_str).and_then(asset)else{return};
            let Some(at)=v.get("ts").and_then(u).and_then(|t|t.checked_mul(1000))else{return};
            if at>received||received>now||now-at>5*SEC{return}
            if self.can_step(){let before=self.runtime.paper;self.advance(a,now);self.persist(before,idx(a),None);}
            let e=&mut self.e[idx(a)];
            match v.get("type").and_then(Value::as_str){
                Some("mark_price")=>if let Some(p)=v.get("p").and_then(|x|dec(x,8)).map(|p|p/100).filter(|p|*p>0){
                    if e.mark.is_none_or(|m|at>=m.at){e.previous_mark=e.mark;e.mark=Some(Mark{at,price:p});}
                },
                Some("funding_rate")=>{
                    let Some(due)=v.get("nfr").and_then(u).and_then(|t|t.checked_mul(1000))else{return};
                    let Some(interval)=v.get("fi").and_then(u).and_then(|t|t.checked_mul(SEC))else{return};
                    let Some(rate)=v.get("fr").and_then(funding_ppm)else{return};
                    if due<=at||!(3600*SEC..=86400*SEC).contains(&interval)||due-at>interval+10*SEC||rate.unsigned_abs()>100000{return}
                    if e.rate.is_none_or(|r|at>=r.at){if e.rate.is_some_and(|r|r.due!=due){e.previous_rate=e.rate;}e.rate=Some(Funding{at,due,interval,rate_ppm:rate});}
                }
                _=>{}
            }
            return
        }
        let marker=if source==0{b"\"ob_l1\"".as_slice()}else{b"\"bookTicker\"".as_slice()};
        if !bytes.windows(marker.len()).any(|w|w==marker){return}
        if let Some((a,v,q))=decode_l1(source,bytes,received){
            self.on_quote(a,v,q,now);
        }else{self.observe(source,received,b"",now);}
    }
    pub fn report(&self,now:u64)->Value{
        let rows=[Asset::Btc,Asset::Eth].into_iter().map(|a|{
            let i=idx(a);let p=&self.runtime.paper[i];let e=self.e[i];
            json!({"asset":if i==0{"BTC"}else{"ETH"},"updates":self.updates[i],"entries":p.entries,"closed":p.closed,
                "cash_micro":p.cash_micro,"position":p.position,"wins":p.wins,"known_net_micro":p.known_net_micro,"unknown_trades":p.unknown_trades,"missing_funding":p.missing_funding,"halted":p.halted,"native_history":self.journal.as_ref().map(|j|&j.recent[i]),"legacy_closed":self.journal.as_ref().map(|j|j.initial[i].closed),"mark_fresh":e.mark.is_some_and(|m|m.at<=now&&now-m.at<=5*SEC),
                "funding_fresh":e.rate.is_some_and(|f|f.at<=now&&now-f.at<=300*SEC&&f.due>now),
                "terms_fresh":e.terms.is_some_and(|t|t.at<=now&&now-t.at<=600*SEC)})
        }).collect::<Vec<_>>();
        json!({"strategy":self.gap_ppm.map(|gap|format!("leadlag-b-{gap}-paper")).unwrap_or_else(||"leadlag-b-original".into()),"entry_gap_ppm":self.gap_ppm,"entry_gap_pct":self.gap_ppm.map(|g|g as f64/10000.0),"exit_gap_pct":self.gap_ppm.map(|g|g as f64/40000.0),"lots_per_asset":1,"initial_capital_usd_per_asset":10,"leverage":crate::leadlag_paper::PAPER_LEVERAGE,"mode":if self.authoritative(){"native_paper"}else if self.journal.is_some(){"native_paper_staged"}else{"native_paper_shadow"},"authoritative":self.authoritative(),"journal_failed":self.failed,"orders_enabled":false,"assets":rows})
    }
}
/// Validate a flat staged import. Existing paper balances are independent;
/// historical event payloads remain in the immutable SQLite/JSONL archive.
pub fn flat_seed(manifest:&Value)->Option<[Lane;2]>{
    if manifest.get("version")?.as_u64()!=Some(1)||manifest.get("flat_cutover_eligible")?.as_bool()!=Some(true)||
       manifest.get("authoritative")?.as_bool()!=Some(false){return None}
    let rows=manifest.get("lanes")?.as_array()?;if rows.len()!=2{return None}
    let mut out=[Lane::default();2];
    for (i,r) in rows.iter().enumerate(){
        if r.get("asset")?.as_str()!=Some(if i==0{"BTC"}else{"ETH"})||r.get("flat")?.as_bool()!=Some(true)||
            !r.get("legacy_state")?.get("position")?.is_null(){return None}
        let entries=r.get("entries")?.as_u64()?;let closed=r.get("closed")?.as_u64()?;let wins=r.get("wins")?.as_u64()?;
        let unknown=r.get("unknown_trades")?.as_u64()?;let missing=r.get("missing_funding")?.as_u64()?;
        if entries!=closed||wins>closed||unknown>closed{return None}
        let cash=if r.get("cash_micro")?.is_null(){None}else{Some(r.get("cash_micro")?.as_i64()? as i128)};
        out[i]=Lane{cash_micro:cash,position:None,entries,closed,wins,known_net_micro:r.get("known_net_micro")?.as_i64()? as i128,
            unknown_trades:unknown,missing_funding:missing,halted:cash.is_none_or(|x|x<=0),last_ns:0};
    }
    Some(out)
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn funding_float_tail_and_negative_rate(){
        assert_eq!(funding_ppm(&json!(0.010000000000000002)),Some(100));
        assert_eq!(funding_ppm(&json!("-0.0023456789")),Some(-23));
    }
    #[test]fn paper_signal_export_uses_the_paper_runtime_quote_pair(){
        let d=std::env::temp_dir().join(format!("paper-signal-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        let mut shadow=Shadow::open_percent(&d,1667).unwrap();
        fs::write(d.join("active"),b"paper-only").unwrap();shadow.refresh_activation();
        assert!(shadow.authoritative());
        let t=crate::journal::utc_ns().unwrap();
        let delta=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:5,ask_size:5,exchange_ns:t,received_ns:t,sequence:1};
        let binance=crate::Quote{bid:50_113_000_000,ask:50_114_000_000,bid_size:5,ask_size:5,exchange_ns:t,received_ns:t,sequence:2};
        shadow.on_quote(Asset::Btc,Venue::Delta,delta,t);
        shadow.on_quote(Asset::Btc,Venue::Binance,binance,t);
        let paper=shadow.paper_signal(Asset::Btc,t).unwrap();
        assert_eq!(paper,crate::leadlag::Signal::new(Asset::Btc,binance,delta,t).unwrap());
        assert_eq!(paper.evaluate(),paper.evaluate_percent_paper(1667));
        drop(shadow);fs::remove_dir_all(d).unwrap();
    }
    #[test]fn percent_variant_has_own_zero_seed_and_restart_ledger(){
        let d=std::env::temp_dir().join(format!("paper-2222-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        let mut s=Shadow::open_percent(&d,1667).unwrap();assert!(!s.authoritative());
        fs::write(d.join("active"),b"paper-only").unwrap();s.refresh_activation();
        assert!(s.authoritative());assert_eq!(s.runtime.paper,[Lane::default();2]);
        let before=s.runtime.paper;s.runtime.paper[1].halted=true;s.persist(before,1,None);drop(s);
        let s=Shadow::open_percent(&d,1667).unwrap();assert!(s.authoritative());assert!(s.runtime.paper[1].halted);
        assert!(!s.runtime.paper[0].halted);assert_eq!(s.report(1)["entry_gap_pct"],json!(0.1667));
        drop(s);fs::remove_dir_all(d).unwrap();
    }
    #[test]fn authoritative_seed_restart(){
        let row=|a|json!({"asset":a,"flat":true,"legacy_state":{"position":null},"cash_micro":100250000,"entries":1,"closed":1,"wins":1,"known_net_micro":250000,"unknown_trades":0,"missing_funding":0});
        let m=json!({"version":1,"authoritative":false,"flat_cutover_eligible":true,"lanes":[row("BTC"),row("ETH")]});
        let d=std::env::temp_dir().join(format!("native-paper-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));fs::create_dir(&d).unwrap();
        fs::write(d.join("manifest.json"),m.to_string()).unwrap();
        let mut s=Shadow::open(&d).unwrap();assert!(!s.authoritative());assert_eq!(s.runtime.paper[0].cash_micro,Some(100250000));
        fs::write(d.join("active"),b"paper-only").unwrap();s.refresh_activation();assert!(s.authoritative());
        let before=s.runtime.paper;s.runtime.paper[0].halted=true;s.persist(before,0,None);drop(s);
        let s=Shadow::open(&d).unwrap();assert!(s.authoritative());assert!(s.runtime.paper[0].halted);assert_eq!(s.runtime.paper[0].closed,1);
        drop(s);fs::remove_dir_all(d).unwrap();
    }
    #[test]fn shared_public_marks_and_rates(){
        let mut s=Shadow::default();let t=1_775_000_000_000_000_000;
        s.observe(0,t,br#"{"type":"mark_price","sy":"MARK:ETHUSD","p":"2000","ts":1775000000000000}"#,t);
        s.observe(0,t,br#"{"type":"funding_rate","sy":"ETHUSD","fr":"0.01","fi":3600,"nfr":1775001000000000,"ts":1775000000000000}"#,t);
        let r=s.report(t);assert_eq!(r["assets"][1]["mark_fresh"],true);assert_eq!(r["assets"][1]["funding_fresh"],true);
        assert_eq!(r["assets"][0]["mark_fresh"],false);assert_eq!(r["assets"][1]["entries"],0);
        s.observe(0,t+1,b"",t+1);assert_eq!(s.report(t+1)["assets"][1]["mark_fresh"],false);
    }
    #[test]fn flat_import_preserves_counters_and_cash(){
        let row=|a|json!({"asset":a,"flat":true,"legacy_state":{"position":null},"cash_micro":100250000,"entries":1,"closed":1,"wins":1,"known_net_micro":250000,"unknown_trades":0,"missing_funding":0});
        let mut m=json!({"version":1,"authoritative":false,"flat_cutover_eligible":true,"lanes":[row("BTC"),row("ETH")]});
        let p=flat_seed(&m).unwrap();assert_eq!(p[0].cash_micro,Some(100250000));assert_eq!(p[1].closed,1);
        m["lanes"][0]["flat"]=json!(false);assert!(flat_seed(&m).is_none());
    }
}
