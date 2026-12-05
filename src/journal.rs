use crate::{Event, Quote, Venue};
use std::io::{self, Read, Write};

pub const MAGIC: &[u8; 8] = b"HFTL1V01";
pub const MAGIC_V2: &[u8;8]=b"HFTL1V02";
pub fn utc_ns()->io::Result<u64>{std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(io::Error::other)?.as_nanos().try_into().map_err(io::Error::other)}
pub fn write_header(w:&mut impl Write,anchor:u64)->io::Result<()>{w.write_all(MAGIC_V2)?;w.write_all(&anchor.to_le_bytes())}
pub fn read_header(r:&mut impl Read)->io::Result<Option<u64>>{let mut magic=[0u8;8];r.read_exact(&mut magic)?;if &magic==MAGIC{return Ok(None);}if &magic!=MAGIC_V2{return Err(io::Error::new(io::ErrorKind::InvalidData,"unsupported journal"));}let mut anchor=[0u8;8];r.read_exact(&mut anchor)?;Ok(Some(u64::from_le_bytes(anchor)))}
pub const RECORD_BYTES: usize = 58;
pub fn write_event(w: &mut impl Write, e: Event) -> io::Result<()> {
    let mut bytes = [0u8; RECORD_BYTES];
    bytes[0] = e.venue as u8;
    bytes[1] = u8::from(e.quote.is_some());
    let q = e.quote;
    let fields = [e.at_ns, q.map_or(0, |q| q.exchange_ns), q.map_or(0, |q| q.sequence),
        q.map_or(0, |q| q.bid as u64), q.map_or(0, |q| q.ask as u64),
        q.map_or(0, |q| q.bid_size as u64), q.map_or(0, |q| q.ask_size as u64)];
    for (i, x) in fields.into_iter().enumerate() { bytes[2+i*8..10+i*8].copy_from_slice(&x.to_le_bytes()); }
    w.write_all(&bytes)
}
pub fn read_event(r: &mut impl Read) -> io::Result<Option<Event>> {
    let mut bytes = [0u8; RECORD_BYTES];
    if r.read(&mut bytes[..1])? == 0 { return Ok(None); }
    r.read_exact(&mut bytes[1..])?;
    let bad = || io::Error::new(io::ErrorKind::InvalidData, "invalid event record");
    let venue = Venue::from_id(bytes[0]).ok_or_else(bad)?;
    let f = |i: usize| u64::from_le_bytes(bytes[2+i*8..10+i*8].try_into().unwrap());
    let at_ns = f(0);
    let quote = match bytes[1] {
        0 => None,
        1 => {
            let q = Quote { received_ns: at_ns, exchange_ns: f(1), sequence: f(2),
                bid: f(3) as i64, ask: f(4) as i64, bid_size: f(5) as i64, ask_size: f(6) as i64 };
            if !q.valid() { return Err(bad()); }
            Some(q)
        }
        _ => return Err(bad()),
    };
    Ok(Some(Event { venue, at_ns, quote }))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn roundtrip_and_truncation() {
        let e = Event { venue: Venue::Delta, at_ns: 42, quote: None };
        let mut buf = Vec::new(); write_event(&mut buf, e).unwrap();
        assert_eq!(read_event(&mut &buf[..]).unwrap(), Some(e));
        assert!(read_event(&mut &buf[..57]).is_err());
        assert_eq!(read_event(&mut &[][..]).unwrap(), None);
    }
}
