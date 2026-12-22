//! Offline CPU benchmark for Live BTC local preparation stages.
//! No credentials, live network calls, order submission, or journal access.
//! It does NOT measure the owner's durable journal gates or Delta exchange latency.
use crypto_hft_engine::{
    Quote, leadlag::{Asset,Signal}, demo_order::Product, live_btc, execution,
};
use std::{hint::black_box,time::Instant};
use tokio::task::LocalSet;

const BATCH:usize=64;
const SAMPLES:usize=2048;
const WARMUP:usize=20_000;
const URL:&str="https://api.india.delta.exchange/v2/orders";

fn measure(mut f:impl FnMut()){
    for _ in 0..WARMUP { f(); }
    let mut samples=Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let start=Instant::now();
        for _ in 0..BATCH { f(); }
        samples.push(start.elapsed().as_nanos() as f64/BATCH as f64);
    }
    samples.sort_by(f64::total_cmp);
    let quantile=|pct:usize|{
        let rank=(SAMPLES*pct).div_ceil(100).max(1);
        samples[rank-1]
    };
    println!("p50_ns {:.3}",quantile(50));
    println!("p95_ns {:.3}",quantile(95));
    println!("p99_ns {:.3}",quantile(99));
}
fn report(label:&str,f:impl FnMut()){
    let mut output=Vec::new();
    // Capture the three percentile lines so each measurement has a stable key.
    let _=(&mut output,f);
    run_metric(label,f);
}
fn run_metric(label:&str,mut f:impl FnMut()){
    for _ in 0..WARMUP { f(); }
    let mut samples=Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let start=Instant::now();
        for _ in 0..BATCH { f(); }
        samples.push(start.elapsed().as_nanos() as f64/BATCH as f64);
    }
    samples.sort_by(f64::total_cmp);
    for (name,pct) in [("p50",50usize),("p95",95),("p99",99)]{
        let rank=(SAMPLES*pct).div_ceil(100).max(1);
        println!("{label}_{name}_ns {:.3}",samples[rank-1]);
    }
}

async fn task_schedule_distribution(){
    const N:usize=10_000;
    let mut samples=Vec::with_capacity(N);
    for _ in 0..N{
        let spawned=Instant::now();
        let task=tokio::task::spawn_local(async move{
            spawned.elapsed().as_nanos() as f64
        });
        samples.push(task.await.expect("local task join"));
    }
    samples.sort_by(f64::total_cmp);
    for (name,pct) in [("p50",50usize),("p95",95),("p99",99)]{
        let rank=(N*pct).div_ceil(100).max(1);
        println!("local_task_schedule_{name}_ns {:.3}",samples[rank-1]);
    }
}

async fn run(){
    let t=1_000_000_000u64;
    let q=Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
    let shifted=|x:i64|Quote{bid:q.bid+x,ask:q.ask+x,..q};
    let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
    let client=reqwest::Client::new();

    let hold=Signal::new(Asset::Btc,shifted(0),q,t).unwrap();
    let entry=Signal::new(Asset::Btc,shifted(150_000_000),q,t).unwrap();
    let exit=Signal::new(Asset::Btc,shifted(0),q,t).unwrap();
    let entry_prepared=live_btc::plan(product,entry,t,10_000_000,0,false,"bench-entry")
        .expect("entry scenario must prepare");
    let exit_prepared=live_btc::plan(product,exit,t,10_000_000,1,false,"bench-exit")
        .expect("exit scenario must prepare");
    assert!(live_btc::plan(product,hold,t,10_000_000,0,false,"bench-hold").is_none());

    println!("benchmark_scope offline_cpu_only");
    println!("batch_size {BATCH}");
    println!("samples {SAMPLES}");
    report("signal_evaluate",||{black_box(black_box(entry).evaluate());});
    report("hold_plan",||{black_box(live_btc::plan(black_box(product),black_box(hold),black_box(t),10_000_000,0,false,"bench-hold"));});
    report("entry_plan",||{black_box(live_btc::plan(black_box(product),black_box(entry),black_box(t),10_000_000,0,false,"bench-entry"));});
    report("exit_plan",||{black_box(live_btc::plan(black_box(product),black_box(exit),black_box(t),10_000_000,1,false,"bench-exit"));});

    let body=entry_prepared.body.to_string();
    report("entry_serialize",||{black_box(entry_prepared.body.to_string());});
    report("entry_sign",||{
        black_box(execution::sign(b"offline-benchmark-key","POST","1770000000","/v2/orders","",black_box(&body)));
    });
    report("entry_request_build",||{
        black_box(client.post(URL)
            .header("User-Agent","crypto-hft-offline-benchmark")
            .header("api-key","offline")
            .header("timestamp","1770000000")
            .header("signature","offline-signature")
            .header("Content-Type","application/json")
            .header("Accept","application/json")
            .body("{\"benchmark\":true}")
            .build().expect("request build"));
    });
    report("entry_prepare_sign_build",||{
        let serialized=entry_prepared.body.to_string();
        let signature=execution::sign(b"offline-benchmark-key","POST","1770000000","/v2/orders","",&serialized);
        let request=client.post(URL)
            .header("User-Agent","crypto-hft-live-btc")
            .header("api-key","offline")
            .header("timestamp","1770000000")
            .header("signature",signature)
            .header("Content-Type","application/json")
            .header("Accept","application/json")
            .body(serialized)
            .build().expect("request build");
        black_box(request);
    });
    black_box(exit_prepared);
    task_schedule_distribution().await;
    println!("EXCLUDES owner account/risk gates, cross-process IPC, durable journal fsync, TLS/network send, Delta response and matching");
}
#[tokio::main(flavor="current_thread")]
async fn main(){
    LocalSet::new().run_until(run()).await;
}
