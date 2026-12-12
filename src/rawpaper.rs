//! Replay all raw L1 and Delta trade frames in recorded arrival order.
use crate::{fixed,feed,Event,Venue,Side,Config,paper::{Paper,PaperConfig},maker::Trade,strategy::Strategy};
use std::{io::{BufReader,BufRead,Read},fs::File};
use serde_json::Value;
type R<T>=Result<T,Box<dyn std::error::Error>>;
const MAX_FRAME:usize=512*1024;
const FX_MAX_AGE:u64=15_000_000_000;
fn delta_trade(v:&Value,at:u64)->Option<Trade>{
    if v.get("type")?.as_str()? !="trades"||v.get("sy")?.as_str()? !="BTCUSD"{return None;}
    let size=v.get("s")?;
    let size=fixed(&size.as_str().map(str::to_owned).unwrap_or_else(||size.to_string()),8)?;
    let aggressor=match v.get("r")?.as_str()?{"m"=>Side::Short,"t"=>Side::Long,_=>return None};
    Some(Trade{at_ns:at,exchange_ns:v.get("t")?.as_u64()?.checked_mul(1000)?,price:fixed(v.get("p")?.as_str()?,6)?,size,aggressor})
}
// Preserve signed reference prints, in addition to the legacy price-only fallback.
fn reference_trade(v:&Value,at:u64,venue:Venue)->Option<Trade>{
    let (price,size,t,aggressor)=match venue{
        Venue::Binance=>(v.get("p")?,v.get("q")?,v.get("T")?,if v.get("m")?.as_bool()?{Side::Short}else{Side::Long}),
        Venue::Bybit=>(v.get("p")?,v.get("v")?,v.get("T")?,match v.get("S")?.as_str()?{"Buy"=>Side::Long,"Sell"=>Side::Short,_=>return None}),
        _=>return None,
    };
    let price=fixed(price.as_str()?,6)?;let size=fixed(size.as_str()?,8)?;
    let exchange_ns=t.as_u64()?.checked_mul(1_000_000)?;
    if price<=0||size<=0{return None}
    Some(Trade{at_ns:at,exchange_ns,price,size,aggressor})
}
fn index_price(s:&str)->Option<i64>{
    if let Some((whole,frac))=s.split_once('.'){
        if !frac.bytes().all(|b|b.is_ascii_digit()){return None;}
        let n=frac.len().min(6);let mut t=String::with_capacity(whole.len()+1+n);t.push_str(whole);t.push('.');t.push_str(&frac[..n]);fixed(&t,6).filter(|p|*p>0)
    }else{fixed(s,6).filter(|p|*p>0)}
}
fn fx(v:&Value)->Option<i64>{
    if v.get("type")?.as_str()? !="spot_price"||v.get("sy")?.as_str()? !=".DEUSDTUSD"{return None;}
    let p=index_price(v.get("p")?.as_str()?)?;
    (p>0).then_some(p)
}
#[derive(Clone,Copy)]
struct Settlement{utc:u64,rate:i64,mark:i64}
fn next_settlement(lines:&mut std::io::Lines<BufReader<File>>)->R<Option<Settlement>>{
    let Some(line)=lines.next()else{return Ok(None);};let line=line?;
    let mut v=line.split(',');
    let s=Settlement{utc:v.next().ok_or("missing funding time")?.parse()?,rate:v.next().ok_or("missing funding rate")?.parse()?,mark:fixed(v.next().ok_or("missing funding mark")?,6).ok_or("invalid mark")?};
    if v.next().is_some()||s.mark<=0||s.rate.unsigned_abs()>100_000{return Err("bad funding row".into());}Ok(Some(s))
}
// Decode a raw event once, then fan out the typed event to independent portfolios.
#[derive(Debug)]
pub enum Decoded{
    Gap(u8),Depth(Option<crate::depth::Levels>),Quote(Venue,crate::Quote),DeltaTrade(Trade),Fx(i64),Spot(i64),Funding(Option<(u64,u64,i64)>),Mark(i64),Reference(Venue,Vec<i64>),ReferenceTrades(Venue,Vec<Trade>),Ignore
}
pub fn is_depth(data:&[u8])->bool{
    data.windows(12).any(|b|b==b"\"ob_updates\"")&&data.windows(8).any(|b|b==b"\"action\"")
}
pub fn decode_depth(source:u8,at:u64,data:&[u8],book:&mut crate::depth::Book)->R<Decoded>{
    if source==0&&data.is_empty(){book.reset();}
    if source==0&&is_depth(data){
        let r=book.apply(std::str::from_utf8(data)?);
        return Ok(Decoded::Depth(if r.is_ok(){book.levels()}else{None}));
    }
    decode(source,at,data)
}
pub fn decode(source:u8,at:u64,data:&[u8])->R<Decoded>{
    if source>3||data.len()>MAX_FRAME{return Err("invalid raw frame".into());}
    if data.is_empty(){return Ok(Decoded::Gap(source));}
    let s=std::str::from_utf8(data)?;
    let v:Value=serde_json::from_slice(data)?;
    let string=|k:&str|v.get(k).and_then(Value::as_str);
    let result=match source{
        0=>{
            if let Some(f)=fx(&v){Decoded::Fx(f)}
            else if let Some(t)=delta_trade(&v,at){Decoded::DeltaTrade(t)}
            else if string("type")==Some("ob_l1"){
                feed::parse(Venue::Delta,s,at).map(|q|Decoded::Quote(Venue::Delta,q)).unwrap_or(Decoded::Ignore)
            }else if (string("type")==Some("spot_price")&&string("sy")==Some(".DEXBTUSD"))||(string("type")==Some("ticker")&&string("sy")==Some("BTCUSD")){
                string(if string("type")==Some("ticker"){"sp"}else{"p"}).and_then(index_price).map(Decoded::Spot).unwrap_or(Decoded::Ignore)
            }else if string("type")==Some("funding_rate")&&string("sy")==Some("BTCUSD"){
                // Delta WS fr is a percent, e.g. 0.01 means 100 ppm.
                let sample=(||{
                    let rate=v.get("fr")?.as_f64()?;
                    if !rate.is_finite()||rate.abs()>10.0{return None;}
                    let next=v.get("nfr")?.as_u64()?.checked_mul(1000)?;
                    let interval=v.get("fi")?.as_u64()?.checked_mul(1_000_000_000)?;
                    if !(3_600_000_000_000..=86_400_000_000_000).contains(&interval){return None;}
                    Some((next,interval,(rate*10_000.0).round() as i64))
                })();Decoded::Funding(sample)
            }else if string("type")==Some("mark_price")&&string("sy")==Some("MARK:BTCUSD"){
                string("p").and_then(index_price).map(Decoded::Mark).unwrap_or(Decoded::Ignore)
            }else{Decoded::Ignore}
        }
        1=>{
            if let Some(d)=v.get("data").filter(|d|d.get("e").and_then(Value::as_str)==Some("bookTicker")){
                feed::parse(Venue::Binance,&d.to_string(),at).map(|q|Decoded::Quote(Venue::Binance,q)).unwrap_or(Decoded::Ignore)
            }else{Decoded::Ignore}
        }
        2=>{
            if let Some(price)=v.get("data").filter(|d|d.get("e").and_then(Value::as_str)==Some("aggTrade")&&d.get("s").and_then(Value::as_str)==Some("BTCUSDT")).and_then(|d|d.get("p")).and_then(Value::as_str).and_then(|s|fixed(s,6)){
                match v.get("data").and_then(|d|reference_trade(d,at,Venue::Binance)){
                    Some(t)=>Decoded::ReferenceTrades(Venue::Binance,vec![t]),
                    None=>Decoded::Reference(Venue::Binance,vec![price]),
                }
            }else{Decoded::Ignore}
        }
        3=>{
            if string("topic")==Some("orderbook.1.BTCUSDT"){
                feed::parse(Venue::Bybit,s,at).map(|q|Decoded::Quote(Venue::Bybit,q)).unwrap_or(Decoded::Ignore)
            }else if string("topic")==Some("publicTrade.BTCUSDT"){
                let prices=v.get("data").and_then(Value::as_array).into_iter().flatten().filter(|t|t.get("s").and_then(Value::as_str)==Some("BTCUSDT")).filter_map(|t|t.get("p").and_then(Value::as_str).and_then(|s|fixed(s,6))).collect();
                let trades:Vec<_>=v.get("data").and_then(Value::as_array).into_iter().flatten()
                    .filter(|t|t.get("s").and_then(Value::as_str)==Some("BTCUSDT"))
                    .filter_map(|t|reference_trade(t,at,Venue::Bybit)).collect();
                if !trades.is_empty(){Decoded::ReferenceTrades(Venue::Bybit,trades)}else{Decoded::Reference(Venue::Bybit,prices)}
            }else{Decoded::Ignore}
        }
        _=>unreachable!()
    };
    Ok(result)
}
#[derive(serde::Serialize,serde::Deserialize)]
pub struct Session{
    paper:Paper,market:Option<crate::marketmaker::MarketMaker>,strategy:Strategy,dynamic_fx:bool,last_fx:Option<u64>,last:u64,
    trades:u64,quotes:u64,fx_count:u64,funding_count:u64,prior_ref:[Option<(u64,i64)>;2],ref_trades:u64,spot_updates:u64,funding_updates:u64,
}
impl Session{
    pub fn new(anchor:u64,cfg:Config,p:PaperConfig,strategy:Strategy,dynamic_fx:bool)->R<Self>{
        let mut paper=Paper::with_strategy(cfg,p,strategy)?;paper.set_anchor(anchor);
        if dynamic_fx{paper.set_fx(0);}
        let market=if strategy==Strategy::MarketMaking{Some(crate::marketmaker::MarketMaker::new(anchor,cfg,p)?)}else{None};
        Ok(Self{paper,market,strategy,dynamic_fx,last_fx:None,last:0,trades:0,quotes:0,fx_count:0,funding_count:0,prior_ref:[None;2],ref_trades:0,spot_updates:0,funding_updates:0})
    }
    pub fn apply(&mut self,source:u8,at:u64,data:&[u8])->R<()>{
        let decoded=decode(source,at,data)?;
        self.apply_decoded(at,&decoded)
    }
    pub fn apply_decoded(&mut self,at:u64,decoded:&Decoded)->R<()>{
        if at<self.last{return Err("regressing raw timestamp".into());}
        self.last=at;
        if self.dynamic_fx&&self.last_fx.is_some_and(|t|at.saturating_sub(t)>FX_MAX_AGE){self.paper.set_fx(0);self.last_fx=None;}
        match decoded{
            Decoded::Gap(source)=>{
                if *source==2{self.prior_ref[0]=None;return Ok(());}
                let venue=match source{0=>Venue::Delta,1=>Venue::Binance,3=>Venue::Bybit,_=>return Err("invalid source".into())};
                if *source==0{if let Some(m)=&mut self.market{m.gap();}if self.dynamic_fx{self.paper.set_fx(0);self.last_fx=None;}}
                if *source==1{self.prior_ref[0]=None;}if *source==3{self.prior_ref[1]=None;}
                self.paper.apply(Event{venue,at_ns:at,quote:None});
            }
            Decoded::Quote(venue,q)=>{
                self.quotes+=1;
                if let Some(m)=&mut self.market{if *venue==Venue::Delta{m.quote(*q);}}
                else{self.paper.apply(Event{venue:*venue,at_ns:at,quote:Some(*q)});}
            }
            Decoded::DeltaTrade(t)=>{
                self.trades+=1;
                if let Some(m)=&mut self.market{m.trade(*t);}else{self.paper.trade(*t);}
            }
            Decoded::Fx(f)=>{self.fx_count+=1;if self.dynamic_fx{self.paper.set_fx(*f);self.last_fx=Some(at);}}
            Decoded::Spot(price)=>{self.spot_updates+=1;self.paper.spot_basis_signal(at,*price);}
            Decoded::Funding(_)=>self.funding_updates+=1,
            Decoded::Mark(_)=>{},
            Decoded::Reference(venue,prices)=>{
                if self.strategy==Strategy::TradeLeadLag{for price in prices{self.reference(*venue,at,*price);}}
            }
            Decoded::ReferenceTrades(venue,trades)=>{
                if self.strategy==Strategy::TradeLeadLag{for t in trades{self.reference(*venue,at,t.price);}}
            }
            Decoded::Ignore|Decoded::Depth(_)=>{}
        }
        Ok(())
    }
    pub fn position_open(&self)->bool{self.market.as_ref().map(|m|m.position_open()).unwrap_or_else(||self.paper.position_open())}
    pub fn funding_ambiguous(&self)->bool{self.market.as_ref().is_some_and(|m|m.report().invalid_gap)}
    pub fn retire(&mut self,at:u64){self.paper.retire(at);if let Some(m)=&mut self.market{m.retire();}}
    pub fn needs_retirement_exit(&self)->bool{self.market.is_none()&&self.paper.position_open()}
    pub fn recover_gap(&mut self,at:u64){self.paper.recover_gap(at);}
    pub fn report_json(&self)->Value{
        let mut v=if let Some(m)=&self.market{
            let r=m.report();
            serde_json::json!({"entries":r.entries,"closed":r.maker_exits+r.taker_exits,"wins":r.wins,"net_micro":r.net_micro.to_string(),"fees_micro":r.fees_micro.to_string(),"funding_micro":r.funding_micro.to_string(),"max_dd_micro":r.max_dd_micro.to_string(),"unresolved":r.unresolved,"halted":r.halted,"invalid_gap":r.invalid_gap,"quote_pairs":r.quote_pairs,"maker_exits":r.maker_exits,"taker_exits":r.taker_exits})
        }else{
            let r=self.paper.report();
            serde_json::json!({"entries":r.entries,"closed":r.closed,"wins":r.wins,"expired":r.expired,"rejected":r.rejected,"net_micro":r.net_micro.to_string(),"fees_micro":r.fees_micro.to_string(),"funding_micro":r.funding_micro.to_string(),"max_dd_micro":r.max_dd_micro.to_string(),"unresolved":r.unresolved,"halted":r.halted,"position_open":self.paper.position_open(),"entry_pending":self.paper.entry_pending()})
        };
        v["delta_trades"]=self.trades.into();v["reference_trades"]=self.ref_trades.into();v["fx_updates"]=self.fx_count.into();v["spot_updates"]=self.spot_updates.into();v["funding_updates"]=self.funding_updates.into();v
    }
    fn reference(&mut self,venue:Venue,at:u64,price:i64){
        let i=if venue==Venue::Binance{0}else{1};
        if let Some((prev_at,prev_price))=self.prior_ref[i]{
            if at>prev_at&&at-prev_at<=300_000_000{self.paper.reference_trade_signal(venue,at,price,prev_price);}
        }
        self.prior_ref[i]=Some((at,price));self.ref_trades+=1;
    }
    pub fn funding(&mut self,at:u64,rate:i64,mark:i64)->R<()>{if let Some(m)=&mut self.market{m.funding(at,rate,mark)?;}else{self.paper.funding(at,rate,mark)?;}self.funding_count+=1;Ok(())}
    pub fn print(&self,funding_file:bool){
        if let Some(m)=&self.market{println!("raw market-making quotes={} delta_trades={} settlements={} funding_file={} report={:?}",self.quotes,self.trades,self.funding_count,funding_file,m.report());return;}
        println!("raw paper strategy={:?} quotes={} delta_trades={} fx_updates={} settlements={} funding_file={} reference_trades={} spot_updates={} funding_updates={} report={:?}",self.strategy,self.quotes,self.trades,self.fx_count,self.funding_count,funding_file,self.ref_trades,self.spot_updates,self.funding_updates,self.paper.report());
    }
}
pub fn replay(path:&str,cfg:Config,p:PaperConfig,strategy:Strategy,funding:Option<&str>,dynamic_fx:bool)->R<()>{
    let mut r=BufReader::with_capacity(256*1024,File::open(path)?);
    let mut head=[0u8;16];r.read_exact(&mut head)?;
    if &head[..8]!=b"HFTRAW01"{return Err("invalid raw journal".into());}
    let anchor=u64::from_le_bytes(head[8..].try_into()?);
    let mut session=Session::new(anchor,cfg,p,strategy,dynamic_fx)?;
    let mut funding_lines=match funding{Some(f)=>Some(BufReader::new(File::open(f)?).lines()),None=>None};
    let mut settlement=match &mut funding_lines{Some(l)=>next_settlement(l)?,None=>None};
    let mut last_settlement=None;
    let mut data=Vec::new();
    loop{
        let mut h=[0u8;13];if r.read(&mut h[..1])?==0{break;}r.read_exact(&mut h[1..])?;
        let source=h[0];let at=u64::from_le_bytes(h[1..9].try_into()?);
        let len=u32::from_le_bytes(h[9..].try_into()?)as usize;if len>MAX_FRAME{return Err("oversized raw frame".into());}
        data.resize(len,0);r.read_exact(&mut data)?;
        while let Some(s)=settlement.filter(|s|s.utc<=anchor.saturating_add(at)){
            if last_settlement.is_some_and(|x|s.utc<=x){return Err("funding file not strictly sorted".into());}
            last_settlement=Some(s.utc);
            if s.utc>=anchor{session.funding(s.utc-anchor,s.rate,s.mark)?;}
            settlement=next_settlement(funding_lines.as_mut().unwrap())?;
        }
        session.apply(source,at,&data)?;
    }
    session.print(funding.is_some());Ok(())
}
#[cfg(test)]mod tests{use super::*;#[test]fn documented_trade_and_fx(){
    let v:Value=serde_json::from_str(r#"{"p":"72141.5","r":"m","s":1.0,"sy":"BTCUSD","t":1775800366578410,"ts":1775800367003029,"type":"trades"}"#).unwrap();
    let t=delta_trade(&v,1).unwrap();assert_eq!(t.size,100_000_000);assert_eq!(t.aggressor,Side::Short);
    let v:Value=serde_json::from_str(r#"{"p":"0.9998","sy":".DEUSDTUSD","ts":1775818505952018,"type":"spot_price"}"#).unwrap();assert_eq!(fx(&v),Some(999800));
}}
