//! Synthetic benchmark, no private API or exchange orders.
//! Separates state comparison from quote processing and durable disk writes.
use crypto_hft_engine::{Quote,Venue,leadlag::Asset,leadlag_paper::Lane,
    leadlag_runtime::{Runtime,PaperEvidence}};
use std::{hint::black_box,time::Instant};
fn main(){
    let n=std::env::args().nth(1).and_then(|s|s.parse::<u64>().ok()).unwrap_or(1_000_000).clamp(1,10_000_000);
    let previous=Lane::default();
    let mut count_old=0u64;let begin=Instant::now();
    for i in 0..n{
        let mut current=previous;current.last_ns=i;current.halted=i%1024==0;
        let mut before=previous;before.last_ns=i;
        count_old+=u64::from(black_box(serde_json::to_vec(&black_box(current)).unwrap()!=serde_json::to_vec(&black_box(before)).unwrap()));
    }
    let old=begin.elapsed().as_nanos();
    let mut count_new=0u64;let begin=Instant::now();
    for i in 0..n{
        let mut current=previous;current.last_ns=i;current.halted=i%1024==0;
        count_new+=u64::from(black_box(black_box(current).durable_changed(black_box(previous))));
    }
    let new=begin.elapsed().as_nanos();assert_eq!(count_old,count_new);
    println!("state_compare samples={n} changes={count_new} old_json_mean_ns={:.2} direct_mean_ns={:.2} speedup={:.2}x",old as f64/n as f64,new as f64/n as f64,old as f64/new.max(1)as f64);
    let mut rt=Runtime::new(12,13).unwrap();let evidence=PaperEvidence{terms:None,funding:None,mark:None};
    let mut hist=crypto_hft_engine::status::Hist::default();
    let begin=Instant::now();
    for i in 1..=n{
        let a=if i%2==0{Asset::Btc}else{Asset::Eth};
        let price=if a==Asset::Btc{50_000_000_000}else{2_000_000_000};
        let q=Quote{bid:price,ask:price+100_000,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:i,received_ns:i,sequence:i};
        let start=Instant::now();
        let _=black_box(rt.market(a,Venue::Delta,Some(q),i,evidence));
        let _=black_box(rt.market(a,Venue::Binance,Some(q),i,evidence));
        hist.add(start.elapsed().as_nanos().min(u64::MAX as u128) as u64);
    }
    println!("runtime_quote_pairs={n} mean_ns_per_pair={:.2} p95_ns_upper={:?} p99_ns_upper={:?} runtime_struct_bytes={} paper_lane_bytes={} excludes_parse_disk_http=true",begin.elapsed().as_nanos()as f64/n as f64,hist.quantile(95),hist.quantile(99),std::mem::size_of::<Runtime>(),std::mem::size_of::<Lane>());
    assert!(rt.paper.iter().all(|p|p.entries==0));assert!(rt.demo.iter().all(|p|p.pending.is_none()));
}
