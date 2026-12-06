"""Produce a read-only latest-session dashboard; no orders or credentials."""
import json, re, sys, os, time
from pathlib import Path
d, out = Path(sys.argv[1]), Path(sys.argv[2])
rows = []
mode = None
for line in (d / "results.txt").read_text().splitlines():
    if line.startswith("MODE "):
        mode = line.split()[1:]
    elif mode and "report=" in line:
        fields = dict(re.findall(r"(\w+): (-?\d+|true|false)", line.split("report=",1)[1]))
        row = {"strategy":mode[0],"mode":mode[1]}
        row.update({k:(v=="true" if v in ("true","false") else int(v)) for k,v in fields.items()})
        rows.append(row)
        mode=None
if len(rows)!=21:
    raise SystemExit("incomplete research report")
coverage = (d/"coverage.txt").read_text()
counts = re.findall(r"quotes\(delta/binance/bybit\)=\[(\d+), (\d+), (\d+)\]", coverage)
quotes = list(map(int,counts[-1])) if counts else [0,0,0]
capture=(d/"capture.log").read_text()
raw=re.findall(r"raw frames=\[([^]]+)\] disconnects=\[([^]]+)\] bytes=(\d+)",capture)
data={"mode":"paper_replay_only","session":d.name.removesuffix(".ready"),"updated_ms":int(time.time()*1000),
      "quotes":quotes,"all_venues_received":all(v>0 for v in quotes),"capture_seconds_target":120,
      "raw_frames":list(map(int,raw[-1][0].split(", "))) if raw else [],
      "disconnects":list(map(int,raw[-1][1].split(", "))) if raw else [],
      "raw_bytes":int(raw[-1][2]) if raw else None,"archive_bytes":(d/"raw.ticks.gz").stat().st_size,
      "funding_settlement_coverage":False,"strategies":rows}
tmp=out.with_suffix(".tmp")
tmp.write_text(json.dumps(data,separators=(",",":"))+"\n")
os.replace(tmp,out)
