use std::{fs,io,path::Path,time::{SystemTime,UNIX_EPOCH}};
pub fn atomic_write(path:&Path, body:&str)->io::Result<()> {
    let mut temp=path.as_os_str().to_owned();temp.push(".tmp");
    let temp=std::path::PathBuf::from(temp);
    fs::write(&temp,body)?;
    fs::rename(temp,path)
}
// Durable checkpoint replacement; parent directory is synced after rename.
pub fn durable_write(path:&Path,body:&[u8])->io::Result<()>{
    use std::io::Write;
    let mut temp=path.as_os_str().to_owned();temp.push(".tmp");
    let temp=std::path::PathBuf::from(temp);
    let mut f=fs::OpenOptions::new().write(true).create(true).truncate(true).open(&temp)?;
    f.write_all(body)?;f.sync_all()?;drop(f);fs::rename(temp,path)?;
    if let Some(parent)=path.parent(){fs::File::open(parent)?.sync_all()?;}
    Ok(())
}
pub fn unix_ms()->u64{SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis().min(u64::MAX as u128)as u64}
#[derive(Default)]
#[derive(serde::Serialize,serde::Deserialize)]
pub struct Hist { bins:[u64;32], n:u64 }
impl Hist{
    pub fn add(&mut self,ns:u64){let i=if ns==0{0}else{(64-ns.leading_zeros()).min(31)as usize};self.bins[i]+=1;self.n+=1;}
    // Power-of-two upper bounds; last bin saturates, represented as null.
    pub fn quantile(&self,percent:u64)->Option<u64>{
        if self.n==0{return None;}
        let rank=(self.n as u128*percent as u128).div_ceil(100)as u64;
        let mut seen=0;for(i,n)in self.bins.iter().enumerate(){seen+=n;if seen>=rank{return if i==31{None}else{Some((1u64<<i)-1)};}}
        None
    }
}
#[cfg(test)]mod tests{use super::*;#[test]fn histogram(){let mut h=Hist::default();assert_eq!(h.quantile(95),None);for x in [1,2,3,4,100]{h.add(x);}assert_eq!(h.quantile(50),Some(3));assert_eq!(h.quantile(95),Some(127));}}
