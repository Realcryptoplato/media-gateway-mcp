import concurrent.futures
import json
from pathlib import Path
from unittest.mock import patch
import tempfile
import unittest
import xml.etree.ElementTree as ET

from pydantic import ValidationError
from media_gateway_demo.core import JobStore, Request, SyntheticStoryboard
from media_gateway_demo.motion import SyntheticMotion

BASE = {"request_id": "first", "title": "A morning", "caption": "A geometric scene"}


class CoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.store = JobStore(self.root)
        self.req = Request(**BASE)

    def submit(self):
        return self.store.submit("alpha", self.req)["job_id"]

    def complete(self):
        jid = self.submit()
        self.assertTrue(self.store.run_once())
        return jid

    def test_async_complete_and_result(self):
        jid = self.submit()
        self.assertEqual(self.store.status("alpha", jid)["state"], "queued")
        self.assertTrue(self.store.run_once())
        receipt = self.store.result("alpha", jid)
        self.assertEqual(receipt["state"], "complete")
        self.assertEqual({x["name"] for x in receipt["artifacts"]}, {"storyboard.svg", "description.json"})
        base = self.root / receipt["artifact_directory"]
        self.assertEqual(ET.parse(base / "storyboard.svg").getroot().attrib["viewBox"], "0 0 640 360")
        self.assertEqual(json.loads((base / "description.json").read_text())["provider_calls"], 0)

    def test_idempotent_across_reconnect(self):
        first = self.submit()
        second = JobStore(self.root).submit("alpha", self.req)
        self.assertEqual(first,second["job_id"])
        self.assertTrue(second["duplicate"])
        self.assertTrue(self.store.run_once())
        self.assertFalse(self.store.run_once())

    def test_concurrent_duplicate(self):
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            receipts = list(pool.map(lambda _: self.store.submit("alpha", self.req), range(4)))
        self.assertEqual(len({r["job_id"] for r in receipts}),1)
        self.assertEqual(sum(not r["duplicate"] for r in receipts),1)

    def test_conflicting_id(self):
        self.submit()
        with self.assertRaisesRegex(ValueError,"different input"):
            self.store.submit("alpha", Request(**{**BASE,"title":"Different"}))

    def test_tenant_isolation(self):
        jid = self.complete()
        for method in (self.store.status, self.store.result, self.store.cancel):
            with self.assertRaisesRegex(ValueError,"job not found"):
                method("beta", jid)
        self.assertNotEqual(jid,self.store.submit("beta",self.req)["job_id"])

    def test_cancel_only_queued(self):
        jid = self.submit()
        self.assertEqual(self.store.cancel("alpha",jid)["state"],"cancelled")
        self.assertFalse(self.store.run_once())

    def test_tampered_output(self):
        jid = self.complete()
        (self.store.artifact_folder("alpha",jid)/"storyboard.svg").write_text("changed")
        with self.assertRaisesRegex(ValueError,"integrity mismatch"):
            self.store.result("alpha",jid)

    def test_symlink_artifact(self):
        jid = self.complete()
        p = self.store.artifact_folder("alpha",jid)/"storyboard.svg"
        other = self.root/"copy.svg"
        other.write_bytes(p.read_bytes())
        p.unlink()
        p.symlink_to(other)
        with self.assertRaisesRegex(ValueError,"canonical"):
            self.store.result("alpha",jid)

    def test_untrusted_path_and_command(self):
        for k,v in (("source_path","../../etc/passwd"),("command","shell")):
            with self.assertRaises(ValidationError):
                Request(**{**BASE,k:v})
        with self.assertRaises(ValidationError):
            Request(**{**BASE,"adapter":"external_api"})
        with self.assertRaises(ValueError):
            self.store.submit("../outside",self.req)

    def test_svg_text_escaped(self):
        r = Request(**{**BASE,"title":"<script>alert(1)</script>"})
        svg = SyntheticStoryboard().render(r)["storyboard.svg"]
        xml = ET.fromstring(svg)
        self.assertEqual(xml.find("{http://www.w3.org/2000/svg}title").text,r.title)
        self.assertNotIn(b"<script>",svg)
        with self.assertRaises(ValidationError):
            Request(**{**BASE,"caption":"bad\x01text"})

    def test_queue_limit(self):
        for i in range(5):
            self.store.submit("alpha", Request(**{**BASE,"request_id":f"r{i}"}))
        with self.assertRaisesRegex(ValueError,"five active"):
            self.store.submit("alpha",Request(**{**BASE,"request_id":"overflow"}))

    def test_running_job_not_reclaimed(self):
        jid = self.submit()
        self.assertEqual(self.store.claim()["id"],jid)
        restarted = JobStore(self.root)
        self.assertFalse(restarted.run_once())
        self.assertEqual(restarted.status("alpha",jid)["state"],"running")

    def test_adapter_failure_no_fallback(self):
        class Broken:
            def render(self,request):
                raise RuntimeError("private runtime details")
        store = JobStore(self.root,{"synthetic_storyboard":Broken()})
        jid = store.submit("alpha",self.req)["job_id"]
        self.assertTrue(store.run_once())
        self.assertEqual(store.status("alpha",jid),{"job_id":jid,"state":"failed","error":"local adapter failed; no automatic retry"})
        self.assertFalse(store.run_once())

    def test_optional_motion_disabled_and_worker_filter(self):
        request = Request(**{**BASE,"adapter":"synthetic_motion"})
        with self.assertRaisesRegex(ValueError,"not enabled"):
            self.store.submit("alpha",request)
        enabled = JobStore(self.root,{"synthetic_motion":SyntheticStoryboard()})
        jid = enabled.submit("alpha",request)["job_id"]
        self.assertFalse(self.store.run_once())
        self.assertEqual(self.store.status("alpha",jid)["state"],"queued")

    def test_motion_missing_executable_fails_closed(self):
        with patch("media_gateway_demo.motion.shutil.which",return_value=None):
            with self.assertRaisesRegex(ValueError,"requires local"):
                SyntheticMotion()
