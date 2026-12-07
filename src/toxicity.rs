//! Signed volume bucket imbalance monitor, not a trading signal or exact VPIN replication.
use serde::{Serialize,Deserialize};
use std::collections::VecDeque;
use crate::{Side,SIZE_SCALE,rawpaper::Decoded};
const BUCKET:i128=100*SIZE_SCALE as i128; // predeclared 100-contract buckets
const WINDOW:usize=50;
#[derive(Default,Serialize,Deserialize)]
pub struct Toxicity{filled:i128,signed:i128,buckets:VecDeque<f64>,complete:u64,last_at:Option<u64>,gaps:u64}
impl Toxicity{
 pub fn apply(&mut self,at:u64,d:&Decoded){
    match d{
        Decoded::Gap(0)=>{self.filled=0;self.signed=0;self.buckets.clear();self.last_at=None;self.gaps+=1;},
        Decoded::DeltaTrade(t) if t.size>0=>{
            let mut left=t.size as i128;
            let sign=if t.aggressor==Side::Long{1}else{-1};
            // Bound malicious input and preserve accounting of an oversized same-direction print.
            if left>BUCKET*1000{self.filled=0;self.signed=0;self.buckets.clear();self.last_at=None;self.gaps+=1;return;}
            while left>0{
                let n=left.min(BUCKET-self.filled);self.filled+=n;self.signed+=sign*n;left-=n;
                if self.filled==BUCKET{
                    self.buckets.push_back(self.signed.abs()as f64/BUCKET as f64);
                    if self.buckets.len()>WINDOW{self.buckets.pop_front();}
                    self.complete+=1;self.filled=0;self.signed=0;
                }
            }
            self.last_at=Some(at);
        },_=>{}
    }
 }
 pub fn report(&self,now:u64)->serde_json::Value{
    let fresh=self.last_at.is_some_and(|t|now.saturating_sub(t)<=60_000_000_000);
    serde_json::json!({"strategy":"signed-volume-toxicity","state":if fresh&&self.buckets.len()==WINDOW{"monitoring"}else{"warming-up"},"bucket_lots":100,"window_buckets":WINDOW,"complete_buckets":self.complete,"fresh":fresh,"value":if fresh&&self.buckets.len()==WINDOW{Some(self.buckets.iter().sum::<f64>()/WINDOW as f64)}else{None},"gaps":self.gaps,"directional_trades":false})
 }
}
#[cfg(test)]mod tests{
 use super::*;
 #[test]fn large_trade_splits_buckets_and_gap_resets(){
    let mut t=Toxicity::default();
    let tr=crate::maker::Trade{at_ns:1,exchange_ns:1,price:1,size:250*SIZE_SCALE,aggressor:Side::Long};
    t.apply(1,&Decoded::DeltaTrade(tr));assert_eq!(t.complete,2);assert_eq!(t.filled,50*SIZE_SCALE as i128);
    t.apply(2,&Decoded::Gap(0));assert!(t.buckets.is_empty());assert_eq!(t.filled,0);
 }
}
