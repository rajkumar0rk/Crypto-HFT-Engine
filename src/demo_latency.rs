//! Bounded rolling latency samples. No credentials, order IDs or payloads.
use std::{collections::VecDeque,time::{Duration,Instant}};
use serde_json::{Value,json};
const WINDOW:usize=512;
#[derive(Default)]
pub(crate) struct Window{samples:VecDeque<u64>,count:u64}
impl Window{
    pub fn push(&mut self,ms:u64){if self.samples.len()==WINDOW{self.samples.pop_front();}self.samples.push_back(ms);self.count=self.count.saturating_add(1);}
    pub fn percentile(&self,p:usize)->Option<u64>{if self.samples.is_empty(){return None}let mut s=self.samples.iter().copied().collect::<Vec<_>>();s.sort_unstable();Some(s[((s.len()*p+99)/100).saturating_sub(1).min(s.len()-1)])}
    pub fn report(&self)->Value{json!({"samples":self.count,"window_samples":self.samples.len(),"p50_ms":self.percentile(50),"p95_ms":self.percentile(95),"p99_ms":self.percentile(99)})}
    pub fn report_ns(&self)->Value{json!({"samples":self.count,"window_samples":self.samples.len(),"p50_ns":self.percentile(50),"p95_ns":self.percentile(95),"p99_ns":self.percentile(99)})}
}
pub(crate) fn route(method:&reqwest::Method,path:&str)->&'static str{
    match (method.as_str(),path){
            ("POST","/v2/orders")=>"submit_order",
            ("GET","/v2/profile")=>"profile",
            ("GET","/v2/users/trading_preferences")=>"preferences",
            ("GET","/v2/wallet/balances")=>"wallet",
            ("GET","/v2/positions")=>"positions",
            ("GET","/v2/positions/margined")=>"margined_positions",
            ("GET","/v2/orders")=>"active_orders",
            ("GET","/v2/fills")=>"fills",
            ("GET",p) if p.ends_with("/orders/leverage")=>"leverage",
            ("GET","/v2/products")=>"product_catalog",
            ("GET",p) if p.starts_with("/v2/products/")=>"product",
            ("GET",p) if p.starts_with("/v2/orders/")=>"order_lookup",
            _=>"other",
    }
}
#[derive(Default)]
struct Route{ok:Window,failed:Window,cancelled:Window}
#[derive(Default)]
pub(crate) struct HttpMetrics{routes:std::sync::Mutex<std::collections::BTreeMap<&'static str,Route>>}
impl HttpMetrics{
    pub fn begin(&self,method:&reqwest::Method,path:&str)->Request<'_>{
        let route=route(method,path);
        Request{metrics:self,route,start:Instant::now(),finished:false}
    }
    pub fn report(&self)->Value{
        let Ok(routes)=self.routes.lock()else{return Value::Null};
        Value::Object(routes.iter().map(|(k,v)|(k.to_string(),json!({"success":v.ok.report(),"failed":v.failed.report(),"cancelled":v.cancelled.report()}))).collect())
    }
}
pub(crate) struct Request<'a>{metrics:&'a HttpMetrics,route:&'static str,start:Instant,finished:bool}
impl Request<'_>{
    pub fn finish(mut self,ok:bool){self.record(if ok{0}else{1});self.finished=true;}
    fn record(&self,kind:u8){if let Ok(mut routes)=self.metrics.routes.lock(){let r=routes.entry(self.route).or_default();let w=match kind{0=>&mut r.ok,1=>&mut r.failed,_=>&mut r.cancelled};w.push(self.start.elapsed().as_millis() as u64);}}
}
impl Drop for Request<'_>{fn drop(&mut self){if !self.finished{self.record(2)}}}
pub(crate) fn admission_budget(persist:&Window,post:&Window)->u64{
    // A freshness budget, not a forecast of opportunity duration. Use
    // measured p95 only after enough observations; keep bounded and
    // never delay an exit or widen any exchange evidence deadline.
    if post.count<10{return 100_000_000}
    let ms=persist.percentile(95).unwrap_or(20).saturating_add(post.percentile(95).unwrap_or(100)).saturating_add(20).clamp(100,750);
    Duration::from_millis(ms).as_nanos() as u64
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn ns_report_does_not_round_submillisecond_samples(){
        let mut w=Window::default();w.push(17);w.push(341);w.push(912);
        assert_eq!(w.report_ns()["p50_ns"],341);
        assert_eq!(w.report_ns()["p99_ns"],912);
        assert!(w.report_ns().get("p50_ms").is_none());
    }
    #[test]fn bounded_percentiles_and_budget(){let mut w=Window::default();for i in 0..600{w.push(i);}assert_eq!(w.samples.len(),512);assert_eq!(w.percentile(99),Some(594));assert_eq!(w.count,600);assert_eq!(admission_budget(&w,&w),750_000_000);}
    #[test]fn dropped_request_counted_without_path_ids(){let m=HttpMetrics::default();{let _r=m.begin(&reqwest::Method::GET,"/v2/orders/123456");}let r=m.report();assert_eq!(r["order_lookup"]["cancelled"]["samples"],1);assert!(r.get("123456").is_none());}
}
