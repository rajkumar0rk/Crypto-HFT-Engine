//! Delta full-depth snapshot/update reconstruction with sequence and CRC validation.
use crate::fixed;
use serde::Deserialize;
use std::collections::BTreeMap;
#[derive(Deserialize)]
struct Frame<'a> {
    action: &'a str, sy: &'a str, #[serde(rename="type")] kind: &'a str,
    seq: u64, cs: u32, #[serde(borrow)] a: Vec<[&'a str;2]>, #[serde(borrow)] b: Vec<[&'a str;2]>,
}
#[derive(Default,serde::Serialize,serde::Deserialize)]
pub struct Book {
    bids: BTreeMap<i64,(String,String)>, asks: BTreeMap<i64,(String,String)>, seq: Option<u64>,
}
#[derive(Clone,Copy,Debug,serde::Serialize,serde::Deserialize)]
pub struct Levels{pub bids:[(i64,i64);5],pub asks:[(i64,i64);5]}
impl Levels{
    pub fn totals(&self)->(f64,f64){(self.bids.iter().map(|x|x.1 as f64).sum(),self.asks.iter().map(|x|x.1 as f64).sum())}
    pub fn ofi(&self,p:&Self)->[f64;5]{
        std::array::from_fn(|i|{
            let (b,bs)=self.bids[i];let (a,asize)=self.asks[i];let (pb,pbs)=p.bids[i];let (pa,pas)=p.asks[i];
            let e=if b>pb{bs as f64}else if b==pb{(bs-pbs)as f64}else{-(pbs as f64)};
            let f=if a<pa{asize as f64}else if a==pa{(asize-pas)as f64}else{-(pas as f64)};
            (e-f)/((bs as f64+asize as f64+pbs as f64+pas as f64)/4.0).max(1.0)
        })
    }
}
const MAX_LEVELS: usize=100_000;
fn apply_side(side: &mut BTreeMap<i64,(String,String)>, updates: Vec<[&str;2]>) -> Option<()> {
    for [p,s] in updates {
        let price=fixed(p,6)?; let size=fixed(s,8)?;
        if price==0 { return None; }
        if size==0 { side.remove(&price); } else { side.insert(price,(p.to_owned(),s.to_owned())); }
        if side.len()>MAX_LEVELS { return None; }
    }
    Some(())
}
fn crc32(data: &[u8]) -> u32 {
    let mut crc=!0u32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 { crc=(crc>>1) ^ (0xedb88320 & 0u32.wrapping_sub(crc&1)); }
    }
    !crc
}
impl Book {
    pub fn reset(&mut self) { self.bids.clear(); self.asks.clear(); self.seq=None; }
    pub fn levels(&self)->Option<Levels>{
        self.seq?;
        if self.bids.len()<5||self.asks.len()<5{return None;}
        let mut bids=[(0,0);5];let mut asks=[(0,0);5];
        for (i,(&p,(_,s))) in self.bids.iter().rev().take(5).enumerate(){bids[i]=(p,fixed(s,8)?);}
        for (i,(&p,(_,s))) in self.asks.iter().take(5).enumerate(){asks[i]=(p,fixed(s,8)?);}
        Some(Levels{bids,asks})
    }
    pub fn top(&self) -> Option<(i64,i64)> {
        self.seq?;
        Some((*self.bids.last_key_value()?.0,*self.asks.first_key_value()?.0))
    }
    fn checksum(&self) -> u32 {
        let format = |pairs: Vec<&(String,String)>| pairs.into_iter().map(|(p,s)|format!("{p}:{s}")).collect::<Vec<_>>().join(",");
        crc32(format!("{}|{}",format(self.asks.values().take(10).collect()),format(self.bids.values().rev().take(10).collect())).as_bytes())
    }
    pub fn apply(&mut self, raw:&str) -> Result<(), &'static str> {
        let result=self.inner(raw);
        if result.is_err() { self.reset(); }
        result
    }
    fn inner(&mut self,raw:&str)->Result<(), &'static str> {
        let f:Frame<'_>=serde_json::from_str(raw).map_err(|_|"invalid depth frame")?;
        if f.sy!="BTCUSD" || f.kind!="ob_updates" { return Err("unexpected channel"); }
        match f.action {
            "snapshot"=>self.reset(),
            "update" if self.seq.and_then(|x|x.checked_add(1))==Some(f.seq)=>{},
            _=>return Err("sequence gap or missing snapshot"),
        }
        apply_side(&mut self.asks,f.a).ok_or("invalid asks")?;
        apply_side(&mut self.bids,f.b).ok_or("invalid bids")?;
        if self.checksum()!=f.cs { return Err("checksum mismatch"); }
        self.seq=Some(f.seq);
        if let Some((b,a))=self.top() { if b>=a { return Err("crossed book"); } }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn multi_level_ofi_sign(){
        let prev=Levels{bids:std::array::from_fn(|i|(100-i as i64,10)),asks:std::array::from_fn(|i|(101+i as i64,10))};
        let mut next=prev;next.bids[2].1=20;next.asks[3].1=5;
        let f=next.ofi(&prev);assert_eq!(f[0],0.0);assert!(f[2]>0.0&&f[3]>0.0);
    }
    #[test] fn crc_reference() { assert_eq!(crc32(b"123456789"),0xcbf43926); }
    #[test] fn snapshot_gap_checksum() {
        let mut b=Book::default();
        let s=format!(r#"{{"action":"snapshot","sy":"BTCUSD","type":"ob_updates","seq":10,"cs":{},"a":[["100","2"]],"b":[["99","1"]]}}"#,crc32(b"100:2|99:1"));
        b.apply(&s).unwrap(); assert_eq!(b.top(),Some((99_000_000,100_000_000)));
        let u=format!(r#"{{"action":"update","sy":"BTCUSD","type":"ob_updates","seq":11,"cs":{},"a":[["100","0"],["101","3"]],"b":[]}}"#,crc32(b"101:3|99:1"));
        b.apply(&u).unwrap(); assert_eq!(b.top(),Some((99_000_000,101_000_000)));
        assert!(b.apply(&u).is_err()); assert!(b.top().is_none());
        b.apply(&s).unwrap(); assert!(b.apply(&u.replace(&crc32(b"101:3|99:1").to_string(),"0")).is_err());
        assert!(b.top().is_none());
    }
}
