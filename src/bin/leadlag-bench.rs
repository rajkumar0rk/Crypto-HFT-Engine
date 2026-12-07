fn main(){let n=std::env::args().nth(1).and_then(|s|s.parse().ok()).unwrap_or(1_000_000);crypto_hft_engine::leadlag::benchmark(n);}
