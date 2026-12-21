"""Loopback read-only dashboard. Existing Caddy authentication/allowlist retained."""
import json,sys,sqlite3,time
from http.server import HTTPServer,BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import urlsplit,parse_qs
from paper_history import page

def build_handler(root):
    class Handler(BaseHTTPRequestHandler):
        timeout=5
        def send_body(self,code,body,kind,head):
            self.send_response(code);self.send_header("Content-Type",kind)
            self.send_header("Content-Length",str(len(body)));self.send_header("Cache-Control","no-store")
            self.send_header("X-Content-Type-Options","nosniff");self.end_headers()
            if not head:self.wfile.write(body)
        def handle_read(self,head=False):
            try:
                u=urlsplit(self.path)
                if u.path not in ("/","/index.html","/status.json","/leadlag.json","/live-btc.html","/live-btc.json"):
                    self.send_error(404);return
                if u.path=="/leadlag.json" and u.query:
                    q=parse_qs(u.query,keep_blank_values=True,max_num_fields=5,strict_parsing=True)
                    if set(q)-{"history","asset","page","size","snapshot"} or any(len(v)!=1 for v in q.values()) or q.get("history")!=["1"]:raise ValueError("invalid query")
                    v=lambda k,default:q.get(k,[default])[0]
                    snap=v("snapshot",None)
                    result=page(root,v("asset","ALL"),int(v("page","1")),int(v("size","10")),None if snap is None else int(snap))
                    result["server_now_ms"]=int(time.time()*1000)
                    body=json.dumps(result,allow_nan=False).encode();kind="application/json"
                elif u.path in ("/status.json","/leadlag.json","/live-btc.json"):
                    # Older collectors embed recent history in the status file.
                    # Strip it before sending any status response over HTTP.
                    result=json.loads((root/"public"/u.path[1:]).read_text())
                    for a in result.get("native_leadlag",{}).get("paper_shadow",{}).get("assets",[]):a.pop("native_history",None)
                    if u.path=="/leadlag.json":
                        for a in result.get("strategies",[]):a.pop("history",None)
                        # Keep the live panel on the already authenticated status route.
                        # Never expose account identity, credentials, or private journal.
                        try:
                            live=json.loads((root/"public/live-btc.json").read_text())
                            fields=("mode","asset","state","updated_ms","capital_micro","lots","leverage","account_preflight_verified","available_micro","signal_fresh","orders_enabled","actual_entries","actual_closed","actual_net_micro","owned_lots","pending","deferred_accounting","stop_verified","daily_loss_halted","integrity_halted")
                            result["live_btc"]={k:live.get(k) for k in fields} if live.get("asset")=="BTC" and live.get("mode") in ("live_btc_preflight","live_btc_execution") else None
                        except (OSError,ValueError,TypeError,AttributeError):
                            result["live_btc"]=None
                    result["server_now_ms"]=int(time.time()*1000)
                    body=json.dumps(result,allow_nan=False).encode();kind="application/json"
                else:
                    body=(root/"public"/("live-btc.html" if u.path=="/live-btc.html" else "index.html")).read_bytes();kind="text/html; charset=utf-8"
                self.send_body(200,body,kind,head)
            except ValueError:self.send_body(400,b'{"error":"invalid request or data"}',"application/json",head)
            except (OSError,sqlite3.Error,KeyError,TypeError):self.send_body(503,b'{"error":"dashboard data unavailable"}',"application/json",head)
        def do_GET(self):self.handle_read()
        def do_HEAD(self):self.handle_read(True)
        def log_message(self,*args):pass
    return Handler
if __name__=="__main__":
    HTTPServer(("127.0.0.1",18765),build_handler(Path(sys.argv[1]))).serve_forever()
