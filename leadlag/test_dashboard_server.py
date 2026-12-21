import json
import tempfile
import threading
import unittest
from http.server import HTTPServer
from pathlib import Path
from urllib.request import urlopen

from dashboard_server import build_handler


class ServerClockTests(unittest.TestCase):
    def test_status_routes_include_server_clock(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);public=root/"public";public.mkdir()
            (public/"status.json").write_text(json.dumps({
                "updated_ms":1,"state":"running",
                "native_leadlag":{"paper_shadow":{"assets":[]}}}))
            (public/"leadlag.json").write_text(json.dumps({
                "updated_ms":1,"strategies":[],"demo":{"updated_ms":1}}))
            (public/"live-btc.json").write_text(json.dumps({
                "updated_ms":1,"mode":"live_btc_execution","asset":"BTC"}))
            server=HTTPServer(("127.0.0.1",0),build_handler(root))
            thread=threading.Thread(target=server.serve_forever,daemon=True)
            thread.start()
            try:
                for route in ("status.json","leadlag.json","live-btc.json"):
                    with urlopen(f"http://127.0.0.1:{server.server_port}/{route}",timeout=2) as response:
                        data=json.load(response)
                    self.assertIsInstance(data.get("server_now_ms"),int)
                    self.assertGreaterEqual(data["server_now_ms"],1)
            finally:
                server.shutdown();server.server_close();thread.join(timeout=2)


if __name__=="__main__":
    unittest.main()
