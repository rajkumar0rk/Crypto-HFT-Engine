import importlib.util,tempfile,unittest
from pathlib import Path
spec=importlib.util.spec_from_file_location("rotate_logs",Path(__file__).with_name("rotate-application-logs.py"))
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
class Retention(unittest.TestCase):
    def test_only_diagnostic_logs_and_age(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);now=1800000000;name="crypto-hft-engine-demo-execution.log"
            (p/name).write_text("cycle\n");(p/(name+"."+str(now-m.RETENTION))).write_text("expired")
            (p/"order-journal.json").write_text("permanent")
            (p/(name+"."+str(now-60))).write_text("recent")
            result=m.rotate(p,now)
            self.assertEqual(result["rotated"],1)
            self.assertEqual((p/name).read_text(),"")
            self.assertEqual((p/(name+"."+str(now))).read_text(),"cycle\n")
            self.assertFalse((p/(name+"."+str(now-m.RETENTION))).exists())
            self.assertEqual((p/"order-journal.json").read_text(),"permanent")
            self.assertTrue((p/(name+"."+str(now-60))).exists())
