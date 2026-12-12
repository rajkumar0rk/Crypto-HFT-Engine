use crypto_hft_engine::{feed, journal, paper::{Paper, PaperConfig}, Config, Engine, Event, Quote, Venue};
use std::{env, error::Error, fs::{File, OpenOptions}, io::{self, BufReader, BufWriter, Write},
    sync::{Arc, mpsc as sync_mpsc}, thread, time::Instant};
use tokio::{sync::mpsc, task::JoinSet};
type Result<T> = std::result::Result<T, Box<dyn Error>>;
const QUEUE: usize = 4096;
const MAX_RECORDS: u64 = 10_000_000;
enum JournalItem { Event(Event), Status(String) }

fn paper_config()->Result<(PaperConfig,crypto_hft_engine::strategy::Strategy)>{
    let s=env::var("HFT_STRATEGY").unwrap_or_else(|_|"convergence".to_owned());
    let strategy=crypto_hft_engine::strategy::Strategy::parse(&s).ok_or("unknown HFT_STRATEGY")?;
    let mut p=PaperConfig::default();
    if let Ok(x)=env::var("HFT_CAPITAL_USD"){p.capital_micro=crypto_hft_engine::fixed(&x,6).ok_or("bad capital")?;}
    if let Ok(x)=env::var("HFT_LOTS"){p.lots=x.parse()?;}
    if let Ok(x)=env::var("HFT_LATENCY_MS"){p.latency_ns=x.parse::<u64>()?.checked_mul(1_000_000).ok_or("latency overflow")?;}
    if let Ok(x)=env::var("HFT_HOLD_MS"){p.hold_ns=x.parse::<u64>()?.checked_mul(1_000_000).ok_or("hold overflow")?;}
    if let Ok(x)=env::var("HFT_SLIP_PPM"){p.slip_ppm=x.parse()?;}
    if let Ok(x)=env::var("HFT_MAKER_FEE_PPM"){p.maker_fee_ppm=Some(x.parse()?);}
    Ok((p,strategy))
}
fn paper_engine(cfg:Config)->Result<Paper>{let(p,s)=paper_config()?;if p.maker_fee_ppm.is_some()||matches!(s,crypto_hft_engine::strategy::Strategy::TradeLeadLag|crypto_hft_engine::strategy::Strategy::SpotBasis|crypto_hft_engine::strategy::Strategy::MarketMaking){return Err("selected strategy or maker mode requires raw-paper or live-raw-paper data".into());}Ok(Paper::with_strategy(cfg,p,s)?)
}
fn config() -> Result<Config> {
    let mut c = Config::default();
    if let Ok(x) = env::var("HFT_USDT_USD") {
        c.usdt_usd = crypto_hft_engine::fixed(&x, 6).filter(|v| *v > 0).ok_or("bad HFT_USDT_USD")?;
    }
    if let Ok(x) = env::var("HFT_BASIS_MICRO_USD") { c.basis = x.parse()?; }
    if let Ok(x) = env::var("HFT_FEE_PPM") { c.round_trip_fee_ppm = x.parse()?; }
    if let Ok(x) = env::var("HFT_EXTRA_COST_PPM") { c.extra_cost_ppm = x.parse()?; }
    Ok(c)
}
#[derive(Default)]
struct Stats { events: u64, quotes: [u64; 3], candidates: u64, processing_ns: u128, max_ns: u128, core_hist:crypto_hft_engine::status::Hist, ingress_hist:crypto_hft_engine::status::Hist }
impl Stats {
    fn update(&mut self, engine: &mut Engine, e: Event, cfg: Config) {
        let begin = Instant::now();
        let count = engine.apply(e, cfg).iter().flatten().count() as u64;
        let elapsed = begin.elapsed().as_nanos();
        self.events += 1;
        self.quotes[e.venue as usize] += u64::from(e.quote.is_some());
        self.candidates += count;
        self.processing_ns += elapsed;
        self.core_hist.add(elapsed.min(u64::MAX as u128)as u64);
        self.max_ns = self.max_ns.max(elapsed);
    }
    fn json(&self,paper:Option<&Paper>,state:&str)->String {
        let p=paper.map(|p|{let r=p.report();serde_json::json!({"entries":r.entries,"closed":r.closed,"wins":r.wins,"expired":r.expired,"rejected":r.rejected,"net_micro":r.net_micro.to_string(),"fees_micro":r.fees_micro.to_string(),"max_dd_micro":r.max_dd_micro.to_string(),"unresolved":r.unresolved,"halted":r.halted})});
        serde_json::json!({"state":state,"updated_ms":crypto_hft_engine::status::unix_ms(),"events":self.events,"quotes":self.quotes,"candidates":self.candidates,"core_mean_ns":(self.processing_ns/self.events.max(1)as u128).to_string(),"core_p50_ns_upper":self.core_hist.quantile(50),"core_p95_ns_upper":self.core_hist.quantile(95),"core_p99_ns_upper":self.core_hist.quantile(99),"ingress_p95_ns_upper":self.ingress_hist.quantile(95),"ingress_p99_ns_upper":self.ingress_hist.quantile(99),"paper":p}).to_string()
    }
    fn print(&self) {
        eprintln!("events={} quotes(delta/binance/bybit)={:?} candidates={} core_mean_ns={} core_max_ns={}",
            self.events, self.quotes, self.candidates, self.processing_ns / self.events.max(1) as u128, self.max_ns);
    }
}
async fn capture(path: &str, limit: u64, cfg: Config, simulate: bool, seconds:Option<u64>) -> Result<()> {
    let mut paper = if simulate { Some(paper_engine(cfg)?) } else { None };
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    let mut writer = BufWriter::with_capacity(256*1024, file);
    let start = Arc::new(Instant::now());
    journal::write_header(&mut writer,journal::utc_ns()?)?;
    let status_path=env::var_os("HFT_STATUS_PATH").map(std::path::PathBuf::from);
    if status_path.as_ref().is_some_and(|p|p==std::path::Path::new(path)){return Err("status path must differ from journal".into());}
    let status_enabled=status_path.is_some();
    let (record_tx, record_rx) = sync_mpsc::sync_channel::<JournalItem>(QUEUE);
    let disk = thread::spawn(move || -> io::Result<()> {
        for item in record_rx { match item {
            JournalItem::Event(e)=>journal::write_event(&mut writer,e)?,
            JournalItem::Status(body)=>if let Some(p)=&status_path{writer.flush()?;crypto_hft_engine::status::atomic_write(p,&body)?;},
        }}
        writer.flush()?;
        writer.get_ref().sync_all()
    });
    let (tx, mut rx) = mpsc::channel(QUEUE);
    let mut tasks = JoinSet::new();
    for v in Venue::ALL { tasks.spawn(feed::run(v, start.clone(), tx.clone())); }
    drop(tx);
    let mut engine = Engine::default();
    let mut stats = Stats::default();
    let mut report = tokio::time::interval(std::time::Duration::from_secs(10));
    let stop = tokio::signal::ctrl_c();
    tokio::pin!(stop);
    let deadline=async {match seconds{Some(s)=>tokio::time::sleep(std::time::Duration::from_secs(s)).await,None=>std::future::pending::<()>().await}};
    tokio::pin!(deadline);
    let result: Result<()> = loop {
        tokio::select! {
            _ = &mut stop => break Ok(()),
            _ = &mut deadline => break Ok(()),
            _ = report.tick() => { stats.print(); if let Some(p) = &paper { eprintln!("paper: {:?}", p.report()); } if status_enabled { if let Err(e)=record_tx.try_send(JournalItem::Status(stats.json(paper.as_ref(),"running"))){break Err(format!("status queue: {e}").into());} } },
            finished = tasks.join_next() => break Err(format!("feed terminated: {finished:?}").into()),
            event = rx.recv() => {
                let Some(e) = event else { break Err("all feeds closed".into()); };
                if let Err(err) = record_tx.try_send(JournalItem::Event(e)) { break Err(format!("journal queue failure: {err}").into()); }
                stats.ingress_hist.add(feed::ns(&start).saturating_sub(e.at_ns));
                if let Some(p) = &mut paper { p.apply(e); }
                stats.update(&mut engine, e, cfg);
                if stats.events >= limit { break Ok(()); }
            }
        }
    };
    tasks.abort_all();
    if status_enabled { let _=record_tx.try_send(JournalItem::Status(stats.json(paper.as_ref(),if result.is_ok(){"stopped"}else{"error"}))); }
    drop(record_tx);
    disk.join().map_err(|_| "journal thread panicked")??;
    stats.print();
    if let Some(p) = paper { println!("paper (simulated, closed P&L only): {:?}", p.report()); }
    result
}
fn replay(path: &str, cfg: Config, simulate: bool) -> Result<()> {
    let mut file = BufReader::with_capacity(256*1024, File::open(path)?);
    let anchor=journal::read_header(&mut file)?;
    if let Some(utc)=anchor{eprintln!("journal UTC anchor ns={utc}");}
    let mut engine = Engine::default();
    let mut stats = Stats::default();
    let mut previous = 0;
    let mut paper = if simulate { Some(paper_engine(cfg)?) } else { None };
    while let Some(e) = journal::read_event(&mut file)? {
        if e.at_ns < previous { return Err("non-monotonic journal".into()); }
        previous = e.at_ns;
        if let Some(p) = &mut paper { p.apply(e); }
        stats.update(&mut engine, e, cfg);
    }
    stats.print();
    if let Some(out)=env::var_os("HFT_STATUS_PATH"){if std::path::Path::new(&out)==std::path::Path::new(path){return Err("status path must differ from journal".into());}crypto_hft_engine::status::atomic_write(std::path::Path::new(&out),&stats.json(paper.as_ref(),"replay-complete"))?;}
    if let Some(p) = paper { println!("paper (simulated, closed P&L only): {:?}", p.report()); }
    Ok(())
}
fn bench(n: u64) {
    let mut engine = Engine::default();
    let cfg = Config { usdt_usd: 1_000_000, ..Config::default() };
    let start = Instant::now();
    let mut count = 0;
    for i in 0..n {
        let venue = Venue::ALL[(i % 3) as usize];
        let bid = if venue == Venue::Delta { 50_000_000_000 } else { 50_100_000_000 };
        let event = Event { venue, at_ns: i, quote: Some(Quote { bid, ask: bid+500_000,
            bid_size: 100_000, ask_size: 100_000, exchange_ns: i, received_ns: i, sequence: i }) };
        count += std::hint::black_box(engine.apply(std::hint::black_box(event), cfg)).iter().flatten().count();
    }
    let elapsed = start.elapsed().as_nanos();
    println!("synthetic core events={n} candidates={count} elapsed_ns={elapsed} mean_ns={:.2}", elapsed as f64 / n.max(1) as f64);
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    // Explicit provider selection avoids a TLS initialization panic when transitive features overlap.
    if rustls::crypto::CryptoProvider::get_default().is_none(){rustls::crypto::ring::default_provider().install_default().map_err(|_|"TLS provider initialization failed")?;}
    let args: Vec<String> = env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("capture") | Some("live-paper") => {
            let path = args.get(2).ok_or("capture PATH [MAX_RECORDS]")?;
            let limit: u64 = args.get(3).map(|x| x.parse()).transpose()?.unwrap_or(MAX_RECORDS);
            if limit == 0 || limit > MAX_RECORDS { return Err("record count must be 1..=10000000".into()); }
            let seconds:Option<u64>=args.get(4).map(|x|x.parse()).transpose()?;
            if seconds.is_some_and(|s|s==0 || s>86400){return Err("duration must be 1..86400 seconds".into());}
            capture(path, limit, config()?, args[1] == "live-paper",seconds).await
        }
        #[cfg(feature="testnet-execution")]
        Some("replay-dislocations")=>crypto_hft_engine::crossimpact::replay_dislocations(std::path::Path::new(args.get(2).ok_or("replay-dislocations DATA_DIR REPORT_PATH [MAX_SEGMENTS]")?),std::path::Path::new(args.get(3).ok_or("missing report path")?),args.get(4).map(|v|v.parse()).transpose()?.unwrap_or(30),match args.get(5).map(String::as_str){None|Some("binance-bybit")=>false,Some("binance-only")=>true,_=>return Err("reference mode must be binance-only or binance-bybit".into())}),
        Some("verify-spread-import")=>crypto_hft_engine::crossimpact::verify_spread_import(std::path::Path::new(args.get(2).ok_or("missing data directory")?),std::path::Path::new(args.get(3).ok_or("missing evidence path")?)),
        Some("forensic-spread")=>crypto_hft_engine::crossimpact::forensic_spread(std::path::Path::new(args.get(2).ok_or("forensic-spread DATA_DIR EVIDENCE_PATH")?),std::path::Path::new(args.get(3).ok_or("missing evidence path")?)),
        #[cfg(feature="testnet-execution")]
        Some("research-grid")=>crypto_hft_engine::crossimpact::research_grid(std::path::Path::new(args.get(2).ok_or("missing data directory")?),std::path::Path::new(args.get(3).ok_or("missing output directory")?)),
        Some("research-crossimpact")=>crypto_hft_engine::crossimpact::research(std::path::Path::new(args.get(2).ok_or("research-crossimpact DATA_DIR REPORT_PATH")?),std::path::Path::new(args.get(3).ok_or("missing report path")?),crypto_hft_engine::crossimpact::Kind::parse(args.get(4).map(String::as_str).unwrap_or("cross-impact")).ok_or("invalid research family")?),
        Some("live-portfolio") => {
            let data=std::path::Path::new(args.get(2).ok_or("live-portfolio DATA_DIR STATUS_PATH [ROTATE_SECONDS] [DURATION_SECONDS]")?);
            let status=std::path::Path::new(args.get(3).ok_or("missing status path")?);
            let rotate=args.get(4).map(|x|x.parse()).transpose()?.unwrap_or(120);
            let duration=args.get(5).map(|x|x.parse()).transpose()?;
            let(p,_)=paper_config()?;
            let budget=env::var("HFT_DATA_BUDGET_KIB").unwrap_or_else(|_|"8388608".to_owned()).parse()?;
            crypto_hft_engine::continuous::run(data,status,rotate,duration,config()?,p,budget).await
        }
        Some("raw-capture") => crypto_hft_engine::raw::capture(args.get(2).ok_or("raw-capture PATH [SECONDS]")?, args.get(3).map(|x| x.parse()).transpose()?.unwrap_or(60)).await,
        Some("live-raw-paper") => {let(p,s)=paper_config()?;let cfg=config()?;let dynamic=env::var("HFT_USDT_USD").is_err();crypto_hft_engine::raw::capture_with_paper(args.get(2).ok_or("live-raw-paper PATH [SECONDS]")?,args.get(3).map(|x|x.parse()).transpose()?.unwrap_or(60),Some((cfg,p,s,dynamic))).await},
        Some("raw-paper") => {let(p,s)=paper_config()?;let cfg=config()?;let dynamic=env::var("HFT_USDT_USD").is_err();crypto_hft_engine::rawpaper::replay(args.get(2).ok_or("raw-paper PATH [SETTLEMENT_CSV]")?,cfg,p,s,args.get(3).map(String::as_str),dynamic)},
        Some("raw-to-l1") => crypto_hft_engine::raw::convert(args.get(2).ok_or("raw-to-l1 INPUT OUTPUT")?,args.get(3).ok_or("raw-to-l1 INPUT OUTPUT")?),
        Some("replay") => replay(args.get(2).ok_or("replay PATH")?, config()?, false),
        Some("paper") => replay(args.get(2).ok_or("paper PATH")?, config()?, true),
        Some("bench") => { bench(args.get(2).map(|x| x.parse()).transpose()?.unwrap_or(1_000_000)); Ok(()) }
        _ => { println!("crypto-hft-engine capture/live-paper PATH [MAX_RECORDS] [SECONDS] | live-portfolio DATA_DIR STATUS_PATH [ROTATE_SECONDS] [DURATION_SECONDS] | raw-capture PATH [SECONDS] | live-raw-paper PATH [SECONDS] | raw-paper PATH [SETTLEMENT_CSV] | raw-to-l1 INPUT OUTPUT | replay PATH | paper PATH | bench [EVENTS]"); Ok(()) }
    }
}
