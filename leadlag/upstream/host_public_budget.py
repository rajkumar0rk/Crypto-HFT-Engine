"""Host-wide public REST admission, shared by opted-in hubs and direct fallback.
No private API routing. Limit is a local safety ceiling, not a claim about
venue weight or account/IP limits. A corrupt/unavailable budget fails closed.
"""
import fcntl,json,math,os,stat,time,tempfile
from pathlib import Path

class HostPublicBudget:
    def __init__(self,root,limit=20,period=1.0,clock=time.monotonic):
        if not isinstance(limit,int) or not 1<=limit<=1000 or not math.isfinite(period) or period<=0:raise ValueError("invalid public budget")
        self.root=Path(root);self.limit=limit;self.period=period;self.clock=clock
        self.boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        if not self.boot:raise ValueError("missing boot identity")
    def admit(self):
        try:
            self.root.mkdir(mode=0o700,parents=True,exist_ok=True)
            st=self.root.lstat()
            if not stat.S_ISDIR(st.st_mode) or st.st_uid!=os.getuid() or st.st_mode&0o077:return False
            with open(self.root/"budget.lock","a") as lock:
                try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
                except BlockingIOError:return False
                now=self.clock()
                if not math.isfinite(now) or now<0:return False
                path=self.root/"budget.json"
                try:obj=json.loads(path.read_text())
                except FileNotFoundError:obj=dict(boot=self.boot,limit=self.limit,period=self.period,sent=[])
                if obj.get("boot")!=self.boot:
                    obj=dict(boot=self.boot,limit=self.limit,period=self.period,sent=[])
                if obj.get("limit")!=self.limit or obj.get("period")!=self.period:return False
                raw=obj["sent"]
                if not isinstance(raw,list) or len(raw)>self.limit or any(not isinstance(x,(int,float)) or not math.isfinite(x) or not 0<=x<=now for x in raw):return False
                sent=[x for x in raw if now-x<self.period]
                if len(sent)>=self.limit:return False
                sent.append(now);obj["sent"]=sent
                with tempfile.NamedTemporaryFile(mode="w",dir=self.root,delete=False) as f:
                    tmp=Path(f.name);json.dump(obj,f,allow_nan=False);f.flush()
                try:os.replace(tmp,path)
                finally:tmp.unlink(missing_ok=True)
                return True
        except (OSError,ValueError,KeyError,TypeError,OverflowError):return False

def configured_budget():
    root=os.environ.get("DELTA_HOST_PUBLIC_BUDGET")
    return HostPublicBudget(root) if root else None
