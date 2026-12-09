//! One checksummed archive pass, 30 predeclared models. Chronological
//! train/selection/final holdout. Only a selection winner sees final
//! acceptance testing. The maker-cost column is sensitivity, not a fill model.
use super::*;
const SEGMENTS:usize=180;
const HORIZONS:[[u64;3];10]=[[1,5,15],[15,30,60],[60,120,300],[30,60,120],[60,120,300],[60,120,300],[30,60,120],[60,120,300],[60,120,300],[60,120,300]];
struct Family{kind:Kind,features:Features,lanes:[Samples;3]}
fn consume(f:&mut Family,at:u64,d:&Decoded)->R<()>{
    if matches!(d,Decoded::Gap(_)){f.features.clear();for s in &mut f.lanes{s.gap(at)?;}return Ok(())}
    match d{
        Decoded::DeltaTrade(t)=>{f.features.trade(at,t);return Ok(())},
        Decoded::Depth(l)=>{f.features.depth(at,*l);return Ok(())},
        Decoded::Fx(x)=>{f.features.fx=Some((at,*x));return Ok(())},
        _=>{}
    }
    let Decoded::Quote(v,q)=d else{return Ok(())};
    let q=Quote{received_ns:at,..*q};
    if !f.features.update(*v,q){return consume(f,at,&Decoded::Gap(0))}
    if *v!=Venue::Delta{return Ok(())}
    let sample=f.features.sample(at);
    for (j,s) in f.lanes.iter_mut().enumerate(){
        let mut done=Vec::new();
        for (i,t) in s.pending.iter_mut().enumerate(){if let Some(r)=t.advance(q){done.push((i,r));}}
        for (i,_) in done.iter().rev(){s.pending.remove(*i);}
        for (_,r) in done{s.emit(r)?;}
        if let Some(x)=sample{s.pending.push_back(Trial{hold_ns:HORIZONS[Kind::ALL.iter().position(|k|*k==f.kind).unwrap()][j]*SEC,..Trial::new(at,x,q)});}
    }
    Ok(())
}
fn filename(dir:&Path,k:Kind,j:usize)->PathBuf{dir.join(format!("{}-{j}.rows",k.slug()))}
fn lane(path:&Path,kind:Kind)->R<Samples>{Ok(Samples{features:Features{kind,..Features::default()},pending:VecDeque::new(),out:BufWriter::new(File::create(path)?),first:0,last:0,rows:0})}
fn fee_sensitivity(r:&Row,side:i8)->Option<f64>{
    let (net,fee,_)=r.pnl(side,false,SLIP)?;
    // Hypothetical maker rate 0.02% + 18% GST on both sides; unchanged
    // marketable prices deliberately do NOT assert a passive order fill.
    Some(net+fee*(1.0-0.000236/FEE))
}
pub fn research_grid(data:&Path,out:&Path)->R<()>{
    fs::create_dir_all(out)?;
    let tmp=out.join(format!("rows-{}",std::process::id()));fs::create_dir(&tmp)?;
    let result=run(data,out,&tmp);
    let _=fs::remove_dir_all(&tmp);result
}
fn run(data:&Path,out:&Path,tmp:&Path)->R<()>{
    let mut paths=segments(data)?;
    if paths.len()>SEGMENTS{paths.drain(..paths.len()-SEGMENTS);}
    if paths.is_empty(){return Err("no completed checksum archives".into())}
    let mut families=Vec::new();
    for kind in Kind::ALL{families.push(Family{kind,features:Features{kind,..Features::default()},lanes:[lane(&filename(tmp,kind,0),kind)?,lane(&filename(tmp,kind,1),kind)?,lane(&filename(tmp,kind,2),kind)?]});}
    let mut prev:Option<(String,u64)>=None;let mut first=0;let mut last=0;let mut frames=0u64;let mut book=crate::depth::Book::default();
    for (run,index,p) in &paths{
        if prev.as_ref().is_some_and(|(r,i)|r!=run||i+1!=*index){for f in &mut families{consume(f,last,&Decoded::Gap(0))?;}book.reset();}
        prev=Some((run.clone(),*index));
        let mut child=Command::new("gzip").arg("-dc").stdin(Stdio::from(File::open(p.join("raw.ticks.gz"))?)).stdout(Stdio::piped()).spawn()?;
        let mut reader=BufReader::with_capacity(256*1024,child.stdout.take().ok_or("missing gzip pipe")?);
        let mut head=[0;16];reader.read_exact(&mut head)?;if &head[..8]!=b"HFTRAW01"{return Err("bad archive header".into())}
        let anchor=u64::from_le_bytes(head[8..].try_into()?);
        let mut digest=ring::digest::Context::new(&ring::digest::SHA256);digest.update(&head);
        let mut bytes=Vec::new();
        loop{
            let mut h=[0;13];if reader.read(&mut h[..1])?==0{break}reader.read_exact(&mut h[1..])?;
            let source=h[0];let at=anchor.checked_add(u64::from_le_bytes(h[1..9].try_into()?)).ok_or("archive timestamp overflow")?;
            let len=u32::from_le_bytes(h[9..].try_into()?) as usize;
            if source>3||len>512*1024||at<last{return Err("invalid archive frame".into())}
            bytes.resize(len,0);reader.read_exact(&mut bytes)?;digest.update(&h);digest.update(&bytes);
            if first==0{first=at;}last=at;frames+=1;
            if !(relevant(source,&bytes)||(source==0&&(rawpaper::is_depth(&bytes)||bytes.windows(8).any(|x|x==b"\"trades\"")||bytes.windows(10).any(|x|x==b".DEUSDTUSD")))){continue}
            let d=rawpaper::decode_depth(source,at,&bytes,&mut book)?;
            for f in &mut families{consume(f,at,&d)?;}
        }
        drop(reader);if !child.wait()?.success(){return Err("gzip failed".into())}
        let hash=digest.finish().as_ref().iter().map(|b|format!("{b:02x}")).collect::<String>();
        if fs::read_to_string(p.join("raw.sha256"))?.split_whitespace().next()!=Some(hash.as_str()){return Err("archive checksum mismatch".into())}
        if index%20==0{eprintln!("GRID_VERIFIED_SEGMENT {run} {index}");}
    }
    for f in &mut families{for s in &mut f.lanes{s.gap(last)?;s.out.flush()?;}}
    drop(families);
    if last<=first{return Err("empty archive span".into())}
    let split=first+(last-first)*5/10;let select_end=first+(last-first)*75/100;
    let mut reports=Vec::new();
    for (i,k) in Kind::ALL.into_iter().enumerate(){
        let mut variants=Vec::new();let mut winner:Option<(usize,Model,f64)>=None;
        for j in 0..3{
            let path=filename(tmp,k,j);let(mut a,mut b,mut train)=([[0.0;N];N],[0.0;N],0u64);
            rows(&path,|r|{if r.end<split{if let Some(y)=r.label(){train+=1;for m in 0..N{b[m]+=r.trial.x[m]*y;for n in 0..N{a[m][n]+=r.trial.x[m]*r.trial.x[n];}}}}Ok(())})?;
            let Some(coeff)=solve(a,b).filter(|_|train>=200)else{variants.push(json!({"hold_seconds":HORIZONS[i][j],"train_labels":train,"result":"insufficient_training"}));continue};
            let mut selection=Metrics::default();let mut promo=Metrics::default();let mut maker_net=0.0;let mut maker_trades=0u64;let mut labels=0u64;
            rows(&path,|r|{if r.trial.start>=split&&r.end<select_end{labels+=u64::from(r.label().is_some());selection.observe(&r);let side=side_kind(&coeff,&r.trial,false,k);let before=selection.trades;selection.record(&r,side,false);if selection.trades>before{if let Some(p)=fee_sensitivity(&r,side){maker_net+=p;maker_trades+=1;}}promo.observe(&r);promo.record(&r,side_kind(&coeff,&r.trial,true,k),true);}Ok(())})?;
            let qualified=paper_evidence(train,labels,&selection);
            variants.push(json!({"hold_seconds":HORIZONS[i][j],"train_labels":train,"selection_labels":labels,"selection":selection,"selection_passed":qualified,"maker_fee_sensitivity":{"trades":maker_trades,"net":maker_net,"actual_maker_fill_simulation":false},"conditional_zero_exit_fee_sensitivity":promo}));
            if qualified&&winner.as_ref().is_none_or(|x|selection.stress>x.2){
                winner=Some((j,Model{version:VERSION,coefficients:coeff,first,split,last,train_samples:train,train_days:0,normal:Metrics::default(),approved:false,kind:k,test_labels:0,paper_eligible:false,selected_hold_ns:Some(HORIZONS[i][j]*SEC)},selection.stress));
            }
        }
        let mut final_report=Value::Null;
        if let Some((j,mut model,_))=winner{
            let mut maker_net=0.0;let mut maker_trades=0u64;let mut promo=Metrics::default();
            rows(&filename(tmp,k,j),|r|{if r.trial.start<select_end{return Ok(())}model.test_labels+=u64::from(r.label().is_some());
                let side=side_kind(&model.coefficients,&r.trial,false,k);let before=model.normal.trades;
                model.normal.observe(&r);model.normal.record(&r,side,false);
                if model.normal.trades>before{if let Some(p)=fee_sensitivity(&r,side){maker_net+=p;maker_trades+=1;}}
                promo.observe(&r);promo.record(&r,side_kind(&model.coefficients,&r.trial,true,k),true);Ok(())})?;
            model.paper_eligible=paper_evidence(model.train_samples,model.test_labels,&model.normal);
            final_report=json!({"model":model,"holdout_passed":model.paper_eligible,"maker_fee_sensitivity":{"trades":maker_trades,"net":maker_net,"actual_maker_fill_simulation":false},"conditional_zero_exit_fee_sensitivity":promo});
            if model.qualified(){status::durable_write(&out.join(format!("{}-validated-model.json",k.slug())),&serde_json::to_vec(&model)?)?;}
        }
        let report=json!({"strategy":k.name(),"variants":variants,"untouched_final_holdout":final_report,"result":if final_report["holdout_passed"]==true{"qualified"}else{"rejected"}});
        println!("GRID_FAMILY_RESULT {}",serde_json::to_string(&report)?);reports.push(report);
    }
    status::durable_write(&out.join("grid-report.json"),&serde_json::to_vec_pretty(&json!({"segments":paths.len(),"raw_frames":frames,"first_ns":first,"last_ns":last,"train_end_ns":split,"selection_end_ns":select_end,"coverage_seconds":(last-first)/SEC,"min_trades_each_validation":MIN_PAPER_TRADES,"families":reports}))?)?;
    Ok(())
}
#[cfg(test)]mod tests{use super::*;#[test]fn grid_horizons_are_predeclared_and_bounded(){assert_eq!(HORIZONS.len(),Kind::ALL.len());assert!(HORIZONS.iter().flatten().all(|h|*h>0&&*h<=300));}}
