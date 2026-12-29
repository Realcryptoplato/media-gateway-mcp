"""Real stdio MCP integration over a disposable state directory."""
import asyncio
import json
import os
from pathlib import Path
import sys
import shutil
import subprocess
import tempfile
import unittest

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


class MCPTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_stdio(self):
        with tempfile.TemporaryDirectory() as tmp:
            request = {"request_id": "mcp-01", "title": "Quiet hills", "caption": "A synthetic example"}
            def params(tenant):
                return StdioServerParameters(command=sys.executable, args=[
                    "-m","media_gateway_demo","--state",tmp,"--tenant",tenant],
                    env={"PYTHONPATH":str(Path(__file__).resolve().parents[1]/"src")})
            async def call(session,name,args):
                result = await session.call_tool(name,args)
                self.assertFalse(result.isError,result.content)
                return result.structuredContent or json.loads(result.content[0].text)
            async with stdio_client(params("alpha")) as (r,w):
                async with ClientSession(r,w) as s:
                    await s.initialize()
                    self.assertEqual({t.name for t in (await s.list_tools()).tools},
                                     {"submit_media","media_status","media_result","cancel_media","media_metrics","media_events","media_capabilities","voice_catalog","voice_sample"})
                    one = await call(s,"submit_media",{"request":request})
                    jid = one["job_id"]
                    for _ in range(50):
                        status = await call(s,"media_status",{"job_id":jid})
                        if status["state"] == "complete":
                            break
                        await asyncio.sleep(.05)
                    self.assertEqual(status["state"],"complete")
                    result = await call(s,"media_result",{"job_id":jid})
                    metrics = await call(s,"media_metrics",{})
                    self.assertEqual(metrics["jobs"]["complete"],1)
                    events = await call(s,"media_events",{"job_id":jid})
                    self.assertEqual([e["kind"] for e in events["events"]],["submitted","claimed","completed"])
                    self.assertNotIn(request["title"],json.dumps(events))
                    self.assertNotIn("lease_token",json.dumps(events))
                    self.assertTrue((Path(tmp)/result["artifact_directory"]/"storyboard.svg").is_file())
            async with stdio_client(params("alpha")) as (r,w):
                async with ClientSession(r,w) as s:
                    await s.initialize()
                    duplicate = await call(s,"submit_media",{"request":request})
                    self.assertEqual(duplicate["job_id"],jid)
                    self.assertTrue(duplicate["duplicate"])
            async with stdio_client(params("beta")) as (r,w):
                async with ClientSession(r,w) as s:
                    await s.initialize()
                    denied = await s.call_tool("media_result",{"job_id":jid})
                    self.assertTrue(denied.isError)
                    self.assertIn("job not found",str(denied.content))

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"),"optional FFmpeg not installed")
    async def test_real_stdio_motion(self):
        encoders = subprocess.run(["ffmpeg","-hide_banner","-encoders"],capture_output=True,text=True,timeout=10)
        if "libx264" not in encoders.stdout:
            self.skipTest("FFmpeg libx264 encoder not available")
        with tempfile.TemporaryDirectory() as tmp:
            request={"request_id":"motion-01","title":"Moving square","caption":"Original geometry","adapter":"synthetic_motion"}
            def params(tenant,enable):
                args=["-m","media_gateway_demo","--state",tmp,"--tenant",tenant]
                if enable:
                    args.append("--enable-motion")
                return StdioServerParameters(command=sys.executable,args=args,
                    env={"PYTHONPATH":str(Path(__file__).resolve().parents[1]/"src")})
            async def call(session,name,args):
                result=await session.call_tool(name,args)
                self.assertFalse(result.isError,result.content)
                return result.structuredContent or json.loads(result.content[0].text)
            async with stdio_client(params("alpha",False)) as (r,w):
                async with ClientSession(r,w) as session:
                    await session.initialize()
                    denied=await session.call_tool("submit_media",{"request":request})
                    self.assertTrue(denied.isError)
                    self.assertIn("not enabled",str(denied.content))
            async with stdio_client(params("alpha",True)) as (r,w):
                async with ClientSession(r,w) as session:
                    await session.initialize()
                    first=await call(session,"submit_media",{"request":request})
                    jid=first["job_id"]
                    duplicate=await call(session,"submit_media",{"request":request})
                    self.assertTrue(duplicate["duplicate"])
                    self.assertEqual(duplicate["job_id"],jid)
                    for _ in range(100):
                        status=await call(session,"media_status",{"job_id":jid})
                        if status["state"]=="complete":
                            break
                        self.assertIn(status["state"],("queued","running"))
                        await asyncio.sleep(.05)
                    self.assertEqual(status["state"],"complete")
                    receipt=await call(session,"media_result",{"job_id":jid})
                    path=Path(tmp)/receipt["artifact_directory"]/"motion.mp4"
                    info=json.loads(subprocess.check_output(["ffprobe","-v","error","-count_frames",
                        "-show_entries","stream=codec_type,codec_name,width,height,nb_read_frames:format=duration",
                        "-of","json",str(path)]))
                    self.assertEqual(len(info["streams"]),1)
                    v=info["streams"][0]
                    self.assertEqual((v["codec_type"],v["codec_name"],v["width"],v["height"],v["nb_read_frames"]),
                                     ("video","h264",320,180,"60"))
                    self.assertAlmostEqual(float(info["format"]["duration"]),2.5,places=2)
                    # Independently confirm motion instead of a repeated still.
                    hashes=[]
                    for timestamp in ("0.2","2.2"):
                        hashes.append(subprocess.check_output(["ffmpeg","-nostdin","-v","error","-ss",timestamp,
                                       "-i",str(path),"-frames:v","1","-f","hash","-hash","sha256","-"]))
                    self.assertNotEqual(*hashes)
            async with stdio_client(params("beta",True)) as (r,w):
                async with ClientSession(r,w) as session:
                    await session.initialize()
                    denied=await session.call_tool("media_result",{"job_id":jid})
                    self.assertTrue(denied.isError)
                    self.assertIn("job not found",str(denied.content))

    async def test_interrupted_worker_reconnect_and_operator_cli(self):
        from media_gateway_demo.core import JobStore, Request
        with tempfile.TemporaryDirectory() as tmp:
            request={"request_id":"interrupt-01","title":"Synthetic crash sample","caption":"No external data"}
            jid=JobStore(Path(tmp)).submit("alpha",Request(**request))["job_id"]
            source=str(Path(__file__).resolve().parents[1]/"src")
            env=dict(os.environ,PYTHONPATH=source)
            code=("import os,sys; from pathlib import Path; from media_gateway_demo.core import JobStore; "
                  "assert JobStore(Path(sys.argv[1]),lease_seconds=1).claim(now=100); os._exit(9)")
            worker=subprocess.run([sys.executable,"-c",code,tmp],env=env,capture_output=True,timeout=10)
            self.assertEqual(worker.returncode,9)
            args=["-m","media_gateway_demo","--state",tmp,"--tenant","alpha"]
            params=StdioServerParameters(command=sys.executable,args=args,env={"PYTHONPATH":source})
            async with stdio_client(params) as (r,w):
                async with ClientSession(r,w) as session:
                    await session.initialize()
                    async def call(name,args):
                        result=await session.call_tool(name,args)
                        self.assertFalse(result.isError,result.content)
                        return result.structuredContent or json.loads(result.content[0].text)
                    status=await call("media_status",{"job_id":jid})
                    self.assertEqual(status["state"],"uncertain")
                    duplicate=await call("submit_media",{"request":request})
                    self.assertEqual(duplicate["job_id"],jid)
                    self.assertTrue(duplicate["duplicate"])
                    self.assertEqual((await call("media_metrics",{}))["jobs"]["uncertain"],1)
                    events=await call("media_events",{"job_id":jid})
                    self.assertEqual([e["kind"] for e in events["events"]],["submitted","claimed","lease_expired"])
                    self.assertNotIn(request["title"],json.dumps(events))
                    self.assertNotIn("reconcile",{t.name for t in (await session.list_tools()).tools})
            cli=[sys.executable,*args,"--reconcile",jid]
            inspect=json.loads(subprocess.check_output(cli,env=env,timeout=10))
            self.assertFalse(inspect["verified_final_artifacts"])
            denied=subprocess.run(cli+["--action","close-failed"],env=env,capture_output=True,timeout=10)
            self.assertNotEqual(denied.returncode,0)
            closed=json.loads(subprocess.check_output(cli+["--action","close-failed","--confirm-stopped"],env=env,timeout=10))
            self.assertEqual(closed["state"],"failed")
            self.assertEqual(JobStore(Path(tmp)).submit("alpha",Request(**request))["state"],"failed")
