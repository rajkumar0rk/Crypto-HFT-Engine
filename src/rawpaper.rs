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
fn fx(v:&Value)->Option<i64>{
    if v.get("type")?.as_str()? !="spot_price"||v.get("sy")?.as_str()? !=".DEUSDTUSD"{return None;}
    let p=fixed(v.get("p")?.as_str()?,6)?;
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
pub fn replay(path:&str,cfg:Config,p:PaperConfig,strategy:Strategy,funding:Option<&str>,dynamic_fx:bool)->R<()>{
    let mut r=BufReader::with_capacity(256*1024,File::open(path)?);
    let mut head=[0u8;16];r.read_exact(&mut head)?;
    if &head[..8]!=b"HFTRAW01"{return Err("invalid raw journal".into());}
    let anchor=u64::from_le_bytes(head[8..].try_into()?);
    let mut paper=Paper::with_strategy(cfg,p,strategy)?;paper.set_anchor(anchor);
    if dynamic_fx{paper.set_fx(0);}
    let mut funding_lines=match funding{Some(f)=>Some(BufReader::new(File::open(f)?).lines()),None=>None};
    let mut settlement=match &mut funding_lines{Some(l)=>next_settlement(l)?,None=>None};
    let mut last_settlement=None;
    let mut last=0;let mut last_fx=None;let mut trades=0;let mut quotes=0;let mut fx_count=0;let mut funding_count=0;
    let mut data=Vec::new();
    loop{
        let mut h=[0u8;13];if r.read(&mut h[..1])?==0{break;}r.read_exact(&mut h[1..])?;
        let source=h[0];if source>3{return Err("invalid raw source".into());}
        let at=u64::from_le_bytes(h[1..9].try_into()?);if at<last{return Err("regressing raw timestamp".into());}last=at;
        let len=u32::from_le_bytes(h[9..].try_into()?)as usize;if len>MAX_FRAME{return Err("oversized raw frame".into());}
        data.resize(len,0);r.read_exact(&mut data)?;
        // Settlement rows are known ex-post inputs, never available to signals.
        while let Some(s)=settlement.filter(|s|s.utc<=anchor.saturating_add(at)){
            if last_settlement.is_some_and(|x|s.utc<=x){return Err("funding file not strictly sorted".into());}
            last_settlement=Some(s.utc);
            if s.utc>=anchor{paper.funding(s.utc-anchor,s.rate,s.mark)?;funding_count+=1;}
            settlement=next_settlement(funding_lines.as_mut().unwrap())?;
        }
        if dynamic_fx&&last_fx.is_some_and(|t|at.saturating_sub(t)>FX_MAX_AGE){paper.set_fx(0);last_fx=None;}
        let venue=match source{0=>Venue::Delta,1=>Venue::Binance,3=>Venue::Bybit,_=>continue};
        if len==0{if source==0&&dynamic_fx{paper.set_fx(0);last_fx=None;}paper.apply(Event{venue,at_ns:at,quote:None});continue;}
        let s=std::str::from_utf8(&data)?;
        if source==0{
            let v:Value=serde_json::from_str(s)?;
            if let Some(f)=fx(&v){fx_count+=1;if dynamic_fx{paper.set_fx(f);last_fx=Some(at);}}
            if let Some(t)=delta_trade(&v,at){trades+=1;paper.trade(t);continue;}
        }
        let quote=if source==1{
            let v:Value=serde_json::from_str(s)?;v.get("data").and_then(|d|feed::parse(venue,&d.to_string(),at))
        }else{feed::parse(venue,s,at)};
        if let Some(q)=quote{quotes+=1;paper.apply(Event{venue,at_ns:at,quote:Some(q)});}
    }
    println!("raw paper strategy={strategy:?} quotes={quotes} delta_trades={trades} fx_updates={fx_count} settlements={funding_count} funding_file={} report={:?}",funding.is_some(),paper.report());
    Ok(())
}
#[cfg(test)]mod tests{use super::*;#[test]fn documented_trade_and_fx(){
    let v:Value=serde_json::from_str(r#"{"p":"72141.5","r":"m","s":1.0,"sy":"BTCUSD","t":1775800366578410,"ts":1775800367003029,"type":"trades"}"#).unwrap();
    let t=delta_trade(&v,1).unwrap();assert_eq!(t.size,100_000_000);assert_eq!(t.aggressor,Side::Short);
    let v:Value=serde_json::from_str(r#"{"p":"0.9998","sy":".DEUSDTUSD","ts":1775818505952018,"type":"spot_price"}"#).unwrap();assert_eq!(fx(&v),Some(999800));
}}
