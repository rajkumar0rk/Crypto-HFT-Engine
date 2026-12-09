#!/usr/bin/env python3
"""Rotate only HFT diagnostic logs. Never touch system journal or trade ledgers."""
import argparse,fcntl,os,re,shutil,stat,time
from pathlib import Path
RETENTION=7*24*3600
CAP=64*1024*1024
NAME=re.compile(r"crypto-hft-engine-[a-z0-9-]+\.log")
ARCHIVE=re.compile(r"(crypto-hft-engine-[a-z0-9-]+\.log)\.(\d{10,})")
def rotate(root,now=None):
    now=int(time.time()) if now is None else now
    root=Path(root)
    if root.is_symlink() or not root.is_dir():raise ValueError("invalid log directory")
    with (root/".rotate.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        count=0;removed=0
        for p in sorted(root.iterdir()):
            if not NAME.fullmatch(p.name) or p.is_symlink() or not p.is_file():continue
            # systemd retains the O_APPEND descriptor; copytruncate only
            # diagnostic output, never durable orders or paper ledgers.
            fd=os.open(p,os.O_RDWR|os.O_NOFOLLOW)
            with os.fdopen(fd,"r+b") as src:
                size=os.fstat(src.fileno()).st_size
                if not size:continue
                dest=root/(p.name+"."+str(now))
                if dest.exists():continue
                tmp=dest.with_suffix(dest.suffix+".tmp")
                with tmp.open("xb") as out:
                    os.fchmod(out.fileno(),0o600)
                    if size>CAP:src.seek(size-CAP)
                    remaining=min(size,CAP)
                    while remaining:
                        buf=src.read(min(remaining,1024*1024))
                        if not buf:break
                        out.write(buf);remaining-=len(buf)
                    out.flush();os.fsync(out.fileno())
                os.replace(tmp,dest)
                # If bytes arrived during copying, leave active file intact
                # rather than dropping appended diagnostics. Next run retries.
                if os.fstat(src.fileno()).st_size==size:
                    os.ftruncate(src.fileno(),0);os.fsync(src.fileno())
                    count+=1
                else:
                    dest.unlink()
        by={}
        for p in root.iterdir():
            m=ARCHIVE.fullmatch(p.name)
            if not m or p.is_symlink() or not p.is_file():continue
            if int(m[2])<=now-RETENTION:p.unlink();removed+=1
            else:by.setdefault(m[1],[]).append((int(m[2]),p))
        for name,rows in by.items():
            rows.sort();active=root/name
            total=sum(p.stat().st_size for _,p in rows)+(active.stat().st_size if active.is_file() and not active.is_symlink() else 0)
            while total>CAP and rows:
                _,p=rows.pop(0);total-=p.stat().st_size;p.unlink();removed+=1
        return dict(rotated=count,expired_or_capped=removed)
if __name__=="__main__":
    parser=argparse.ArgumentParser();parser.add_argument("directory",type=Path)
    print("HFT_LOG_RETENTION",rotate(parser.parse_args().directory))
