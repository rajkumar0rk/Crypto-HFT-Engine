//! Conservative one-lot passive entry model; trade prints, not quote touches.
use crate::{Side,Quote,SIZE_SCALE};
#[derive(Clone,Copy,Debug)]
pub struct Trade {pub at_ns:u64,pub exchange_ns:u64,pub price:i64,pub size:i64,pub aggressor:Side}
#[derive(Clone,Copy,Debug)]
#[derive(serde::Serialize,serde::Deserialize)]
pub struct Resting {pub side:Side,pub price:i64,pub expires:u64,pub active_ns:u64,pub min_exchange_ns:u64,pub ahead:i128,pub last_exchange_ns:u64}
impl Resting{
    pub fn activate(side:Side,price:i64,q:Quote,expires:u64,anchor:u64,clock_guard_ns:u64)->Option<Self>{
        // Do not invent depth at a price no longer at the top. Reject a marketable order.
        let ahead=match side{Side::Long if price==q.bid=>q.bid_size,Side::Short if price==q.ask=>q.ask_size,_=>return None};
        Some(Self{side,price,expires,active_ns:q.received_ns,min_exchange_ns:q.exchange_ns.max(anchor.checked_add(q.received_ns)?).checked_add(clock_guard_ns)?,ahead:ahead as i128+SIZE_SCALE as i128,last_exchange_ns:0})
    }
    pub fn trade(&mut self,t:Trade)->bool{
        if t.at_ns<=self.active_ns||t.at_ns>self.expires||t.exchange_ns<=self.min_exchange_ns||t.exchange_ns<self.last_exchange_ns||t.size<=0{return false;}
        self.last_exchange_ns=t.exchange_ns;
        if t.price==self.price&&t.aggressor!=self.side{self.ahead-=t.size as i128;}
        self.ahead<=0
    }
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn no_touch_or_old_trade_fill(){
        let q=Quote{bid:100,ask:101,bid_size:2*SIZE_SCALE,ask_size:SIZE_SCALE,received_ns:10,exchange_ns:1010,sequence:1};
        let mut r=Resting::activate(Side::Long,100,q,100,1000,5).unwrap();
        let t=Trade{at_ns:11,exchange_ns:1014,price:100,size:3*SIZE_SCALE,aggressor:Side::Short};
        assert!(!r.trade(t));assert!(!r.trade(Trade{exchange_ns:1016,aggressor:Side::Long,..t}));
        assert!(!r.trade(Trade{exchange_ns:1017,size:2*SIZE_SCALE,..t}));
        assert!(r.trade(Trade{exchange_ns:1018,size:SIZE_SCALE,..t}));
        assert!(Resting::activate(Side::Long,101,q,100,1000,5).is_none());
    }
}
