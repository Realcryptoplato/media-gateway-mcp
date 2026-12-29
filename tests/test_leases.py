"""Lease fencing, crash recovery, audit and reconciliation tests."""
import concurrent.futures
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from media_gateway_demo.core import JobStore, Request, SyntheticStoryboard, canonical, sha256

REQ=Request(request_id="first",title="Synthetic internal test phrase",caption="Generic test")
class LeaseTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.store=JobStore(self.root,lease_seconds=1)
        self.jid=self.store.submit("alpha",REQ)["job_id"]

    def test_two_workers_claim_once(self):
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            results=list(pool.map(lambda _:self.store.claim(),range(4)))
        leases=[r for r in results if r is not None]
        self.assertEqual(len(leases),1)
        self.assertEqual(leases[0]["id"],self.jid)
        self.assertEqual(leases[0]["attempt"],1)
        self.assertEqual(len(leases[0]["lease_token"]),64)

    def test_wrong_token_cannot_finish(self):
        row=self.store.claim(now=100)
        with self.store.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            self.assertFalse(self.store.finish_owned(c,self.jid,"0"*64,100.5,"failed"))
            state=c.execute("SELECT state FROM jobs WHERE id=?",(self.jid,)).fetchone()[0]
        self.assertEqual(state,"running")
        self.assertNotEqual(row["lease_token"],"0"*64)

    def test_expired_completion_fenced(self):
        row=self.store.claim(now=100)
        tmp,final,receipt=self.store.stage_artifacts(row,SyntheticStoryboard().render(REQ))
        self.assertFalse(self.store.commit_artifacts(row,tmp,final,receipt,now=102))
        self.assertFalse(final.exists())
        self.assertEqual(self.store.status("alpha",self.jid)["state"],"uncertain")
        self.assertIsNone(self.store.claim(now=103))

    def test_process_interruption_then_reconnect(self):
        # A separate process commits a claim, then exits without cleanup.
        env=dict(os.environ,PYTHONPATH=str(Path(__file__).resolve().parents[1]/"src"))
        code=("import os,sys; from pathlib import Path; "
              "from media_gateway_demo.core import JobStore; "
              "assert JobStore(Path(sys.argv[1]),lease_seconds=1).claim(now=100); os._exit(9)")
        proc=subprocess.run([sys.executable,"-c",code,str(self.root)],env=env,capture_output=True,timeout=10)
        self.assertEqual(proc.returncode,9,proc.stderr)
        restarted=JobStore(self.root)
        self.assertEqual(restarted.status("alpha",self.jid)["state"],"uncertain")
        self.assertFalse(restarted.run_once())
        duplicate=restarted.submit("alpha",REQ)
        self.assertTrue(duplicate["duplicate"])
        self.assertEqual(duplicate["state"],"uncertain")
        self.assertEqual([x["kind"] for x in restarted.events("alpha",self.jid)["events"]],
                         ["submitted","claimed","lease_expired"])

    def simulated_commit_interruption(self):
        row=self.store.claim(now=100)
        tmp,final,receipt=self.store.stage_artifacts(row,SyntheticStoryboard().render(REQ))
        # Model filesystem rename before DB commit and process termination.
        tmp.rename(final)
        self.assertEqual(self.store.status("alpha",self.jid)["state"],"uncertain")
        return final,receipt

    def test_reconcile_verified_artifacts(self):
        final,receipt=self.simulated_commit_interruption()
        self.assertTrue(self.store.reconcile("alpha",self.jid,"inspect")["verified_final_artifacts"])
        with self.assertRaisesRegex(ValueError,"confirm"):
            self.store.reconcile("alpha",self.jid,"adopt")
        with self.assertRaisesRegex(ValueError,"job not found"):
            self.store.reconcile("beta",self.jid,"adopt",True)
        with self.assertRaisesRegex(ValueError,"inspect/adopt"):
            self.store.reconcile("alpha",self.jid,"close-failed",True)
        self.assertEqual(self.store.reconcile("alpha",self.jid,"adopt",True)["state"],"complete")
        self.assertEqual(self.store.result("alpha",self.jid),receipt)
        self.assertEqual([e["kind"] for e in self.store.events("alpha",self.jid)["events"]][-1],"operator_adopted")
        self.assertFalse(self.store.run_once())

    def test_tampered_final_not_adopted(self):
        final,receipt=self.simulated_commit_interruption()
        (final/"storyboard.svg").write_bytes(b"tampered")
        self.assertFalse(self.store.reconcile("alpha",self.jid,"inspect")["verified_final_artifacts"])
        with self.assertRaisesRegex(ValueError,"cannot adopt"):
            self.store.reconcile("alpha",self.jid,"adopt",True)
        self.assertEqual(self.store.reconcile("alpha",self.jid,"close-failed",True)["state"],"failed")
        self.assertTrue((final/"storyboard.svg").exists())
        self.assertEqual(self.store.submit("alpha",REQ)["state"],"failed")

    def test_missing_final_closed_without_retry(self):
        self.store.claim(now=100)
        self.store.status("alpha",self.jid)
        self.assertFalse(self.store.reconcile("alpha",self.jid,"inspect")["verified_final_artifacts"])
        self.assertEqual(self.store.reconcile("alpha",self.jid,"close-failed",True)["state"],"failed")
        self.assertFalse(self.store.run_once())

    def test_content_free_audit_and_metrics(self):
        other=self.store.submit("beta",REQ)["job_id"]
        self.store.run_once()
        self.store.run_once()
        a=self.store.metrics("alpha")
        self.assertEqual(a["total_jobs"],1)
        self.assertEqual(a["jobs"]["complete"],1)
        self.assertEqual(a["audit_events"],3)
        events=self.store.events("alpha",self.jid)
        self.assertEqual([e["index"] for e in events["events"]],[1,2,3])
        self.assertNotIn(REQ.title,json.dumps(events))
        self.assertNotIn("lease_token",json.dumps(events))
        self.assertNotIn(other,json.dumps(events))
        with self.assertRaisesRegex(ValueError,"job not found"):
            self.store.events("alpha",other)
        for _ in range(20):
            self.store.submit("alpha",REQ)
            self.store.status("alpha",self.jid)
        self.assertEqual(self.store.metrics("alpha")["audit_events"],3)
        with self.store.connect() as c:
            with self.assertRaisesRegex(sqlite3.IntegrityError,"append-only"):
                c.execute("DELETE FROM events")

    def test_v01_migration_legacy_running(self):
        with tempfile.TemporaryDirectory() as tmp:
            db=Path(tmp)/"jobs.sqlite3"
            c=sqlite3.connect(db)
            c.execute("""CREATE TABLE jobs(id TEXT PRIMARY KEY,tenant TEXT NOT NULL,request_id TEXT NOT NULL,
                      spec BLOB NOT NULL,spec_sha TEXT NOT NULL,state TEXT NOT NULL,created REAL NOT NULL,
                      updated REAL NOT NULL,error TEXT,receipt BLOB,UNIQUE(tenant,request_id))""")
            spec=canonical(REQ.model_dump());jid="a"*32
            c.execute("INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?)",
                      (jid,"alpha",REQ.request_id,spec,sha256(spec),"running",100,100,None,None))
            c.commit();c.close()
            upgraded=JobStore(Path(tmp))
            self.assertEqual(upgraded.status("alpha",jid)["state"],"uncertain")
            self.assertEqual([e["kind"] for e in upgraded.events("alpha",jid)["events"]],
                             ["migration_baseline","lease_expired"])
            self.assertFalse(upgraded.run_once())
            self.assertEqual(JobStore(Path(tmp)).metrics("alpha")["audit_events"],2)

    def test_v01_completed_receipt_still_readable(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);jid="b"*32
            folder=root/"artifacts"/"alpha"/jid;folder.mkdir(parents=True)
            artifacts=SyntheticStoryboard().render(REQ)
            records=[]
            for name,data in sorted(artifacts.items()):
                (folder/name).write_bytes(data)
                records.append({"name":name,"sha256":sha256(data),"bytes":len(data)})
            spec=canonical(REQ.model_dump())
            receipt={"job_id":jid,"state":"complete","request_sha256":sha256(spec),
                     "adapter":"synthetic_storyboard","classification":"offline synthetic demonstration",
                     "artifact_directory":str(folder.relative_to(root)),"artifacts":records}
            c=sqlite3.connect(root/"jobs.sqlite3")
            c.execute("""CREATE TABLE jobs(id TEXT PRIMARY KEY,tenant TEXT NOT NULL,request_id TEXT NOT NULL,
                      spec BLOB NOT NULL,spec_sha TEXT NOT NULL,state TEXT NOT NULL,created REAL NOT NULL,
                      updated REAL NOT NULL,error TEXT,receipt BLOB,UNIQUE(tenant,request_id))""")
            c.execute("INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?)",
                      (jid,"alpha",REQ.request_id,spec,sha256(spec),"complete",100,100,None,canonical(receipt)))
            c.commit();c.close()
            upgraded=JobStore(root)
            self.assertEqual(upgraded.result("alpha",jid),receipt)
            self.assertTrue(upgraded.submit("alpha",REQ)["duplicate"])
            self.assertEqual(upgraded.metrics("alpha")["audit_events"],1)
