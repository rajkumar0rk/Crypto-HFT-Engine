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
        Self::from_receipts(&e.order,e.exchange_order_id,&e.fills)
    }
    pub(crate) fn from_receipts(order:&crate::leadlag_execution::OrderEvidence,exchange_order_id:u64,fills:&[crate::demo_reconcile::FillReceipt])->Option<Self>{
        if exchange_order_id==0||order.filled<=0||order.filled>order.size||order.size>5{return None}
        let mut ids=HashSet::new();let mut lots=0i32;let mut value=0i128;let mut fees=0i128;
        for f in fills{
            if f.id.is_empty()||!ids.insert(f.id.as_str())||f.lots<=0||f.price_e8<=0{return None}
            lots=lots.checked_add(f.lots)?;
            value=value.checked_add((f.price_e8 as i128).checked_mul(f.lots as i128)?)?;
            fees=fees.checked_add(f.commission_e8 as i128)?;
        }
        if lots!=order.filled{return None}
        Some(Self{product_id:order.product_id,exchange_order_id:exchange_order_id,client_order_id:order.id.clone(),
            side:order.side,lots,price_times_lots_e8:value,commission_e8:fees,fill_ids:fills.iter().map(|f|f.id.clone()).collect()})
    }
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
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
/// Durable receipt index is rebuilt from committed journal events on restart.
/// A partial exit is deliberately unresolved and cannot be reported as a
/// fully closed trade. No estimates are substituted for unknown GST/funding.
#[derive(Clone,Default)]
pub struct Ledger{
    entry:[Option<Leg>;2],seen:HashSet<(u64,String)>,orders:HashSet<(u64,u64)>,
    closed:[u64;2],gross:[i128;2],commission:[i128;2],partial:[bool;2],
}
impl Ledger{
    pub fn apply(&mut self,a:Asset,reduce:bool,l:&Leg)->std::io::Result<Option<ClosedAccounting>>{
        let i=if a==Asset::Btc{0}else{1};
        let bad=||std::io::Error::other("duplicate or unmatched accounting evidence");
        if self.partial[i]||l.fill_ids.is_empty()||self.orders.contains(&(l.product_id,l.exchange_order_id))||
            l.fill_ids.iter().any(|id|self.seen.contains(&(l.product_id,id.clone()))){return Err(bad())}
        let mut local=HashSet::new();if l.fill_ids.iter().any(|id|id.is_empty()||!local.insert(id)){return Err(bad())}
        let mut closed_trade=None;
        if reduce{
            let entry=self.entry[i].as_ref().ok_or_else(bad)?;
            if l.lots<entry.lots&&l.side!=entry.side&&l.product_id==entry.product_id{
                self.partial[i]=true;
            }else{
                let c=closed(a,entry,l,None,None).ok_or_else(bad)?;
                let n=self.closed[i].checked_add(1).ok_or_else(bad)?;
                let g=self.gross[i].checked_add(c.gross_e8).ok_or_else(bad)?;
                let f=self.commission[i].checked_add(c.reported_commission_e8).ok_or_else(bad)?;
                self.closed[i]=n;self.gross[i]=g;self.commission[i]=f;self.entry[i]=None;
                closed_trade=Some(c);
            }
        }else{
            if self.entry[i].is_some(){return Err(bad())}
            self.entry[i]=Some(l.clone());
        }
        self.orders.insert((l.product_id,l.exchange_order_id));
        for id in &l.fill_ids{self.seen.insert((l.product_id,id.clone()));}
        Ok(closed_trade)
    }
    pub(crate) fn replay(&mut self,v:&serde_json::Value)->std::io::Result<()>{
        if v["kind"]!="exchange_reconcile"{return Ok(())}
        let accepted=v.get("accounting_accepted").and_then(serde_json::Value::as_bool)
            .unwrap_or_else(||v["outcome"]=="Reconciled"||v["outcome"]=="PartialHalt");
        if !accepted||v["accounting_leg"].is_null(){return Ok(())}
        let a=match v["asset"].as_u64(){Some(0)=>Asset::Btc,Some(1)=>Asset::Eth,_=>return Err(std::io::Error::other("unknown accounting asset"))};
        let l:Leg=serde_json::from_value(v["accounting_leg"].clone()).map_err(std::io::Error::other)?;
        let reduce=v["evidence"]["order"]["reduce_only"].as_bool().ok_or_else(||std::io::Error::other("missing accounting order side"))?;
        let c=self.apply(a,reduce,&l)?;
        if let Some(saved)=v.get("closed_accounting"){
            if *saved!=serde_json::to_value(c).map_err(std::io::Error::other)?{return Err(std::io::Error::other("accounting replay mismatch"))}
        }
        Ok(())
    }
    pub fn report(&self)->serde_json::Value{
        let rows=(0..2).map(|i|serde_json::json!({"asset":if i==0{"BTC"}else{"ETH"},"closed_receipt_pairs":self.closed[i],
            "gross_e8":self.gross[i],"reported_commission_e8":self.commission[i],"entry_receipt_retained":self.entry[i].is_some(),
            "partial_exit_unresolved":self.partial[i],"gst_complete":false,"funding_complete":false,"net_e8":null})).collect::<Vec<_>>();
        serde_json::json!({"assets":rows,"actual_net_verified":false})
    }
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
    #[test]fn ledger_links_legs_and_rejects_reused_receipts(){
        let mut l=Ledger::default();let a=leg(Direction::Buy,1,5_000_000_000_000);let b=leg(Direction::Sell,2,5_020_000_000_000);
        assert!(l.apply(Asset::Btc,false,&a).unwrap().is_none());
        assert!(l.apply(Asset::Btc,false,&a).is_err());
        let c=l.apply(Asset::Btc,true,&b).unwrap().unwrap();
        assert_eq!(c.gross_e8,100_000_000);assert_eq!(c.net_e8,None);
        assert!(l.apply(Asset::Btc,true,&b).is_err());
        assert_eq!(l.report()["assets"][0]["closed_receipt_pairs"],1);
    }
    #[test]fn duplicate_and_mismatched_receipts_rejected(){
        let a=leg(Direction::Sell,1,5_000_000_000_000);let mut b=leg(Direction::Buy,2,4_980_000_000_000);
        assert_eq!(closed(Asset::Btc,&a,&b,Some(0),Some(&[])).unwrap().gross_e8,100_000_000);
        b.fill_ids=vec!["1".into()];assert!(closed(Asset::Btc,&a,&b,Some(0),Some(&[])).is_none());
    }
}
