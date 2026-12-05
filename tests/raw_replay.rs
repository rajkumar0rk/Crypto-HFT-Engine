use crypto_hft_engine::{journal,raw,Venue};
use std::{fs::{self,File},io::{BufReader,Write},path::PathBuf};
struct Temp(PathBuf);
impl Drop for Temp{fn drop(&mut self){let _=fs::remove_dir_all(&self.0);}}
#[test]
fn raw_conversion_preserves_order_gap_and_utc(){
    let t=Temp(std::env::temp_dir().join(format!("hft-test-{}",std::process::id())));
    fs::create_dir(&t.0).unwrap();
    let input=t.0.join("raw");let output=t.0.join("l1");
    let mut f=File::create(&input).unwrap();f.write_all(b"HFTRAW01").unwrap();f.write_all(&123u64.to_le_bytes()).unwrap();
    let frames:[(u8,u64,&str);4]=[
        (0,1,r#"{"ap":"50001","as":"2","bp":"50000","bs":"2","sy":"BTCUSD","ts":1000,"type":"ob_l1"}"#),
        (1,2,r#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","s":"BTCUSDT","b":"50000","a":"50001","B":"2","A":"2","E":1,"u":1}}"#),
        (3,3,r#"{"topic":"orderbook.1.BTCUSDT","type":"snapshot","ts":1,"data":{"s":"BTCUSDT","b":[["50000","2"]],"a":[["50001","2"]],"u":1}}"#),
        (0,4,""),
    ];
    for(s,at,msg)in frames{f.write_all(&[s]).unwrap();f.write_all(&at.to_le_bytes()).unwrap();f.write_all(&(msg.len()as u32).to_le_bytes()).unwrap();f.write_all(msg.as_bytes()).unwrap();}
    drop(f);raw::convert(input.to_str().unwrap(),output.to_str().unwrap()).unwrap();
    let mut r=BufReader::new(File::open(&output).unwrap());assert_eq!(journal::read_header(&mut r).unwrap(),Some(123));
    for v in [Venue::Delta,Venue::Binance,Venue::Bybit]{let e=journal::read_event(&mut r).unwrap().unwrap();assert_eq!(e.venue,v);assert!(e.quote.is_some());}
    assert!(journal::read_event(&mut r).unwrap().unwrap().quote.is_none());assert!(journal::read_event(&mut r).unwrap().is_none());
}
#[test]
fn legacy_header_and_truncation(){
    assert_eq!(journal::read_header(&mut &b"HFTL1V01"[..]).unwrap(),None);
    assert!(journal::read_header(&mut &b"HFTL1V02"[..]).is_err());
}
