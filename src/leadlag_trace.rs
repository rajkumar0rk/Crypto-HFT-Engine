//! Timestamp helpers for auditable execution traces.
fn digits(bytes:&[u8],start:usize,len:usize)->Option<u32>{
    let end=start.checked_add(len)?;let s=bytes.get(start..end)?;
    if !s.iter().all(u8::is_ascii_digit){return None}
    std::str::from_utf8(s).ok()?.parse().ok()
}
fn leap(y:u32)->bool{y%4==0&&(y%100!=0||y%400==0)}
fn days_from_civil(y:u32,m:u32,d:u32)->Option<i64>{
    if !(1..=12).contains(&m){return None}
    let max=match m{1|3|5|7|8|10|12=>31,4|6|9|11=>30,2=>if leap(y){29}else{28},_=>return None};
    if d==0||d>max{return None}
    let mut year=y as i64;if m<=2{year-=1;}
    let era=year.div_euclid(400);let yoe=year-era*400;
    let mp=m as i64+if m>2{-3}else{9};
    let doy=(153*mp+2)/5+d as i64-1;let doe=yoe*365+yoe/4-yoe/100+doy;
    Some(era*146097+doe-719468)
}
/// Parse RFC3339 or numeric Unix timestamps into epoch nanoseconds.
pub fn parse_timestamp_ns(value:&str)->Option<u64>{
    if value.is_empty(){return None}
    if value.bytes().all(|b|b.is_ascii_digit()){
        let n=value.parse::<u64>().ok()?;
        return match value.len(){10=>n.checked_mul(1_000_000_000),13=>n.checked_mul(1_000_000),16=>n.checked_mul(1_000),19=>Some(n),_=>None}
    }
    let b=value.as_bytes();
    if b.len()<20||b.get(4)!=Some(&b'-')||b.get(7)!=Some(&b'-')||
       !matches!(b.get(10),Some(b'T'|b't'|b' '))||b.get(13)!=Some(&b':')||b.get(16)!=Some(&b':'){return None}
    let y=digits(b,0,4)?;let m=digits(b,5,2)?;let d=digits(b,8,2)?;
    let h=digits(b,11,2)?;let min=digits(b,14,2)?;let sec=digits(b,17,2)?;
    if h>23||min>59||sec>59{return None}
    let mut i=19usize;let mut ns=0u32;
    if b.get(i)==Some(&b'.'){
        i+=1;let start=i;while b.get(i).is_some_and(u8::is_ascii_digit){i+=1;}
        let n=i-start;if n==0{return None}
        let frac=b.get(start..i)?;
        if frac.iter().enumerate().any(|(j,c)|j>=9&&*c!=b'0'){return None}
        let mut text=std::str::from_utf8(&frac[..n.min(9)]).ok()?.to_owned();
        while text.len()<9{text.push('0');}
        ns=text.parse().ok()?;
    }
    let offset=match b.get(i){
        Some(b'Z'|b'z') if i+1==b.len()=>0i64,
        Some(sign @ (b'+'|b'-')) if i+6==b.len()&&b.get(i+3)==Some(&b':')=>{
            let oh=digits(b,i+1,2)?;let om=digits(b,i+4,2)?;if oh>23||om>59{return None}
            let v=(oh*3600+om*60) as i64;if *sign==b'+'{v}else{-v}
        },
        _=>return None,
    };
    let seconds=days_from_civil(y,m,d)?.checked_mul(86_400)?
        .checked_add((h*3600+min*60+sec) as i64)?.checked_sub(offset)?;
    if seconds<0{return None}
    (seconds as u64).checked_mul(1_000_000_000)?.checked_add(ns as u64)
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn parses_rfc3339_and_numeric_precision(){
        let expected=1_797_467_394_541_480_000;
        assert_eq!(parse_timestamp_ns("2026-12-17T00:29:54.541480Z"),Some(expected));
        assert_eq!(parse_timestamp_ns("2026-12-17T05:59:54.541480+05:30"),Some(expected));
        assert_eq!(parse_timestamp_ns("1797467394541480"),Some(expected));
        assert!(parse_timestamp_ns("2026-02-30T00:00:00Z").is_none());
        assert!(parse_timestamp_ns("2026-12-17T25:00:00Z").is_none());
    }
}
