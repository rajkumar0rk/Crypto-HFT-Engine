"""Prepare a separate, testnet-only release from a pinned upstream checkout.
No network, credential reads, deployment, or service startup in this builder.
"""
import argparse,ast,subprocess,sys
from pathlib import Path
PIN="41be42719dc5c7177eed27a5f48382285bf6bb4c"
PREFIX="vps-btc-ema-st/"
def git(repo,*args):
    return subprocess.check_output(["git","-C",str(repo),*args],text=True)
def replace_once(s,a,b):
    if s.count(a)!=1:raise RuntimeError("upstream patch mismatch: "+a[:80])
    return s.replace(a,b,1)
def patch_service(s):
    changes=[
    ('ap.add_argument("--enable-demo-orders",action="store_true");args=ap.parse_args()', 'ap.add_argument("--enable-demo-orders",action="store_true");ap.add_argument("--check",action="store_true");args=ap.parse_args()'),
    ('if not args.enable_demo_orders:raise SafetyError("explicit_demo_enable_required")','if args.check==args.enable_demo_orders:raise SafetyError("choose_check_or_demo_enable")'),
    ('state=root/"shared/lead-lag-subaccount1"','state=root/"demo-subaccount2"'),
    ('creds=root/"shared/lane-env"','creds=Path.home()/".config/crypto-hft-engine/demo.env"'),
    ('api,uid=private_credentials(creds/"multi_btc_a.env")','api,uid=private_credentials(creds)'),
    ('''    other,uid2=private_credentials(creds/"multi_btc_b.env")
    if str(other.account_identity()["user_id"])!=uid2:raise SafetyError("other_account_mismatch")
    other.session.close()
    manifest=json.loads((state/"ownership.json").read_text())
    verify_account(api,uid,str(manifest["main_uid"]),uid2)''','''    env=dotenv_values(creds,interpolate=False)
    if env.get("DELTA_BASE_URL")!=DEMO:raise SafetyError("demo_endpoint_required")
    main_uid=env.get("EXPECTED_DELTA_MAIN_ACCOUNT_ID","");uid2=env.get("EXPECTED_DELTA_OTHER_ACCOUNT_ID","")
    verify_account(api,uid,main_uid,uid2)
    if args.check:
        result=preflight(api,uid,main_uid,uid2)
        for asset in SPECS:
            if float(api.get_leverage(result[asset]["contract_id"])["leverage"])!=LEVERAGE:raise SafetyError("set_demo_leverage_to_10x_first")
        available=wallet_available(api)
        if available<=0:raise SafetyError("demo_balance_unavailable")
        print("DEMO_PREFLIGHT_OK",json.dumps(dict(account_verified=True,isolated=True,available_usd=available,products=result,orders_submitted=0)))
        api.session.close();return'''),
    ('common=root/"shared/state/demo"/("account_"+uid+"_"+asset.lower()+"usd_runner.lock")','common=state/("account_"+uid+"_"+asset.lower()+"usd_runner.lock")'),
    ('if float(lev["leverage"])!=LEVERAGE:api.set_leverage(lane.pid,LEVERAGE)','if float(lev["leverage"])!=LEVERAGE:raise SafetyError("set_demo_leverage_to_10x_first")'),
    ('c,identity=private_credentials(creds/"multi_btc_a.env")','c,identity=private_credentials(creds)'),
    ('verify_account(c,uid,str(manifest["main_uid"]),uid2)','verify_account(c,uid,main_uid,uid2)'),
    ('signals=SharedSignals(stop,trace);signals.open()','signals=LocalSignals(stop,trace)'),
    ('"account":"Subaccount 1"','"account":"Demo Subaccount 2"'),
    ('"shared_signal_stream":True','"shared_signal_stream":False'),
    ('from lead_lag_shared_signal import SharedSignals','from hft_local_signals import LocalSignals'),
    ]
    for a,b in changes:s=replace_once(s,a,b)
    return s
def main():
    ap=argparse.ArgumentParser();ap.add_argument("--upstream",type=Path,required=True);ap.add_argument("--output",type=Path,required=True);args=ap.parse_args()
    if args.output.exists():raise RuntimeError("choose a new release directory")
    # git show reads only tracked source at the exact reviewed commit, never local env.
    names={Path(p).stem:p for p in git(args.upstream,"ls-tree","-r","--name-only",PIN,PREFIX).splitlines() if p.endswith(".py") and p.count("/")==1}
    todo=["lead_lag_demo_service"];done={}
    while todo:
        name=todo.pop()
        if name in done:continue
        s=git(args.upstream,"show",PIN+":"+names[name])
        if name=="lead_lag_demo_service":s=patch_service(s)
        if name=="lead_lag_demo_orders":
            s=replace_once(s,"lead_lag,8774","lead_lag,18774")
            s=replace_once(s,"eth_lead_lag,8775","eth_lead_lag,18775")
        tree=ast.parse(s);done[name]=s
        for n in ast.walk(tree):
            if isinstance(n,ast.Import):deps=[a.name.split(".")[0] for a in n.names]
            elif isinstance(n,ast.ImportFrom):deps=[(n.module or "").split(".")[0]]
            else:continue
            todo.extend(d for d in deps if d in names and d not in done)
    args.output.mkdir(mode=0o700,parents=True)
    for n,s in done.items():(args.output/(n+".py")).write_text(s)
    here=Path(__file__).parent
    for n in ("hft_local_signals.py","test_hft_demo.py","requirements.txt"):
        (args.output/n).write_bytes((here/n).read_bytes())
    (args.output/"UPSTREAM_COMMIT").write_text(PIN+"\n")
    print("DEMO_RELEASE_PREPARED",len(done),"source modules; not activated")
if __name__=="__main__":main()
