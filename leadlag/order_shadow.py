"""Durable shadow order intents; never sends orders, never claims exchange fills.
Consume original ledger decision evidence, not a second signal implementation.
"""
import sqlite3,json,time
def audit(root,asset,s):
    db=sqlite3.connect(root/(asset+"-execution-shadow.sqlite3"),timeout=2)
    try:
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS intents(event_id INTEGER PRIMARY KEY, at REAL NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS cursor(id INTEGER PRIMARY KEY CHECK(id=1), event_id INTEGER NOT NULL)")
            db.execute("INSERT OR IGNORE INTO cursor VALUES(1,0)")
            cursor=db.execute("SELECT event_id FROM cursor").fetchone()[0]
            rows=s.ledger.db.execute("SELECT id,at,kind,payload FROM events WHERE id>? ORDER BY id LIMIT 1000",(cursor,)).fetchall()
            for row in rows:
                if row["kind"] in ("modeled_entry","entry_unfilled","modeled_exit_requested","pre_liquidation_requested"):
                    p=json.loads(row["payload"])
                    p.update(asset=asset.upper(),execution_mode="shadow",submitted=False,actual_fill=False,source_event_id=row["id"])
                    db.execute("INSERT OR IGNORE INTO intents VALUES(?,?,?,?,?)",(row["id"],row["at"],row["kind"],json.dumps(p,allow_nan=False),"not-submitted"))
                cursor=row["id"]
            db.execute("UPDATE cursor SET event_id=? WHERE id=1",(cursor,))
    finally:db.close()
