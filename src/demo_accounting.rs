//! M9 exact receipt-based accounting. No inferred commissions, GST or funding.
use crate::{leadlag::Asset,demo_reconcile::{Evidence,FundingReceipt},leadlag_execution::Direction};
use serde::{Serialize,Deserialize};
use std::collections::HashSet;
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Leg{
    pub product_id:u64,pub exchange_order_id:u64,pub client_order_id:String,pub side:Direction,
    pub lots:i32,pub price_times_lots_e8:i128,pub commission_e8:i128,pub fill_ids:Vec<String>,
}
impl Leg{
    pub fn from_evidence(e:&Evidence)->Option<Self>{
        if e.exchange_order_id==0||e.order.filled<=0||e.order.filled>e.order.size||e.order.size>5{return None}
        let mut ids=HashSet::new();let mut lots=0i32;let mut value=0i128;let mut fees=0i128;
        for f in &e.fills{
            if f.id.is_empty()||!ids.insert(f.id.as_str())||f.lots<=0||f.price_e8<=0{return None}
            lots=lots.checked_add(f.lots)?;
            value=value.checked_add((f.price_e8 as i128).checked_mul(f.lots as i128)?)?;
            fees=fees.checked_add(f.commission_e8 as i128)?;
        }
        if lots!=e.order.filled{return None}
        Some(Self{product_id:e.order.product_id,exchange_order_id:e.exchange_order_id,client_order_id:e.order.id.clone(),
            side:e.order.side,lots,price_times_lots_e8:value,commission_e8:fees,fill_ids:e.fills.iter().map(|f|f.id.clone()).collect()})
    }
}
#[derive(Debug,PartialEq,Eq,Serialize,Deserialize)]
pub struct ClosedAccounting{
    pub gross_e8:i128,pub reported_commission_e8:i128,pub verified_gst_e8:Option<i128>,
    pub verified_funding_e8:Option<i128>,pub net_e8:Option<i128>,
}
/// Funding is supplied only after the owner proves completeness of all
/// settlement boundaries; an empty receipt list alone cannot prove this.
/// GST is an independent verified ledger charge, not a guessed percentage
/// applied to an exchange commission that might already include tax.
pub fn closed(asset:Asset,entry:&Leg,exit:&Leg,verified_gst_e8:Option<i128>,funding:Option<&[FundingReceipt]>)->Option<ClosedAccounting>{
    if entry.product_id==0||entry.product_id!=exit.product_id||entry.side==exit.side||
       entry.exchange_order_id==exit.exchange_order_id||entry.client_order_id==exit.client_order_id||
       entry.lots!=exit.lots||entry.lots<=0||entry.lots>5{return None}
    let mut ids=HashSet::new();
    for id in entry.fill_ids.iter().chain(&exit.fill_ids){if id.is_empty()||!ids.insert(id){return None}}
    let divisor=if asset==Asset::Btc{1000}else{100};
    let delta=exit.price_times_lots_e8.checked_sub(entry.price_times_lots_e8)?;
    // Truncate only at the final 8-decimal settlement unit.
    let gross=if entry.side==Direction::Buy{delta}else{delta.checked_neg()?}/divisor;
    let fees=entry.commission_e8.checked_add(exit.commission_e8)?;
    let settled=match funding{
        None=>None,
        Some(rows)=>{
            let mut seen=HashSet::new();let mut sum=0i128;
            for f in rows{if f.product_id!=entry.product_id||f.id==0||!seen.insert(f.id){return None}sum=sum.checked_add(f.amount_e8 as i128)?;}
            Some(sum)
        }
    };
    if verified_gst_e8.is_some_and(|v|v<0){return None}
    let net=match (verified_gst_e8,settled){(Some(g),Some(f))=>Some(gross.checked_sub(fees)?.checked_sub(g)?.checked_add(f)?),_=>None};
    Some(ClosedAccounting{gross_e8:gross,reported_commission_e8:fees,verified_gst_e8,verified_funding_e8:settled,net_e8:net})
}
#[cfg(test)]mod tests{
    use super::*;
    fn leg(side:Direction,oid:u64,p:i128)->Leg{Leg{product_id:12,exchange_order_id:oid,client_order_id:oid.to_string(),side,lots:5,price_times_lots_e8:p*5,commission_e8:10_000_000,fill_ids:vec![oid.to_string()]}}
    #[test]fn gross_and_unknown_costs(){
        let a=leg(Direction::Buy,1,5_000_000_000_000);let b=leg(Direction::Sell,2,5_020_000_000_000);
        let x=closed(Asset::Btc,&a,&b,None,None).unwrap();assert_eq!(x.gross_e8,100_000_000);assert_eq!(x.net_e8,None);
        let f=FundingReceipt{id:7,product_id:12,amount_e8:-1_000_000,created_at:"mock".into()};
        let x=closed(Asset::Btc,&a,&b,Some(3_600_000),Some(&[f])).unwrap();
        assert_eq!(x.net_e8,Some(75_400_000));
    }
    #[test]fn duplicate_and_mismatched_receipts_rejected(){
        let a=leg(Direction::Sell,1,5_000_000_000_000);let mut b=leg(Direction::Buy,2,4_980_000_000_000);
        assert_eq!(closed(Asset::Btc,&a,&b,Some(0),Some(&[])).unwrap().gross_e8,100_000_000);
        b.fill_ids=vec!["1".into()];assert!(closed(Asset::Btc,&a,&b,Some(0),Some(&[])).is_none());
    }
}
