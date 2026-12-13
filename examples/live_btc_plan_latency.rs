//! Offline CPU benchmark. No credentials, network, order submission or journal.
use crypto_hft_engine::{Quote,leadlag::{Asset,Signal},demo_order::Product,live_btc};
use std::{hint::black_box,time::Instant};
fn main(){
    let t=1_000_000_000u64;
    let q=Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
    let shifted=|x:i64|Quote{bid:q.bid+x,ask:q.ask+x,..q};
    let p=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
    for (label,gap,owned,expected) in [("hold",0,0,false),("entry",150_000_000,0,true),("exit",0,1,true)]{
        let s=Signal::new(Asset::Btc,shifted(gap),q,t).unwrap();
        assert_eq!(live_btc::plan(p,s,t,10_000_000,owned,false,"bench").is_some(),expected);
        let run=||black_box(live_btc::plan(black_box(p),black_box(s),black_box(t),black_box(10_000_000),black_box(owned),false,black_box("bench")));
        for _ in 0..10_000{let _=run();}
        let mut samples=[0f64;7];
        for sample in &mut samples{
            let start=Instant::now();for _ in 0..100_000{let _=run();}
            *sample=start.elapsed().as_nanos()as f64/100_000.0;
        }
        samples.sort_by(f64::total_cmp);
        println!("{label} {:.3}",samples[3]);
    }
}
