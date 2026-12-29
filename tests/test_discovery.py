"""Public-only generic fixture and actual SDK audio transport tests."""
import asyncio
import base64
import hashlib
import io
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest
import wave
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from media_gateway_demo.core import Request
from media_gateway_demo.discovery import capabilities, fixture_catalog, fetch_fixture

ROOT = pathlib.Path(__file__).resolve().parents[1]

class DiscoveryTests(unittest.TestCase):
    def test_launcher_status(self):
        off = capabilities({"synthetic_storyboard"})
        on = capabilities({"synthetic_storyboard", "synthetic_motion"})
        self.assertEqual(off["adapters"][1]["status"], "disabled_by_launcher")
        self.assertEqual(on["adapters"][1]["status"], "enabled")
        self.assertFalse(on["production"])
        self.assertEqual(on["features"]["voice_synthesis"], "unavailable")
        self.assertEqual(on["provider_calls"], 0)

    def test_schema_defaults(self):
        props = Request.model_json_schema()["properties"]
        self.assertTrue(all(p.get("description") for p in props.values()))
        self.assertEqual(props["adapter"]["default"], "synthetic_storyboard")
        self.assertEqual(props["aspect"]["default"], "landscape")

    def test_deterministic_non_voice_fixture(self):
        catalog = fixture_catalog()
        self.assertEqual(catalog["actual_voice_count"], 0)
        meta, raw = fetch_fixture(catalog["samples"][0]["sample_id"])
        self.assertEqual(meta, catalog["samples"][0])
        self.assertFalse(meta["audition_ready"])
        self.assertEqual(meta["sha256"], hashlib.sha256(raw).hexdigest())
        with wave.open(io.BytesIO(raw), "rb") as f:
            self.assertEqual((f.getnchannels(), f.getframerate(), f.getnframes()), (1, 16000, 8000))
            self.assertEqual(f.readframes(8000), b"\x00\x00" * 8000)
        self.assertEqual(fetch_fixture(meta["sample_id"])[1], raw)

    def test_unknown_fixture(self):
        for name in ("unknown", "../path.wav", "/tmp/other.wav"):
            with self.assertRaises(ValueError):
                fetch_fixture(name)

class MCPDiscoveryTests(unittest.TestCase):
    def test_stdio_discovery_and_fixture(self):
        async def scenario():
            with tempfile.TemporaryDirectory() as state:
                async def client(tenant, enable_motion=False):
                    args = ["-m", "media_gateway_demo", "--state", state, "--tenant", tenant]
                    if enable_motion:
                        args.append("--enable-motion")
                    params = StdioServerParameters(command=sys.executable, args=args,
                        env={"PYTHONPATH": str(ROOT / "src")})
                    async with stdio_client(params) as (r,w):
                        async with ClientSession(r,w) as session:
                            await session.initialize()
                            tools = {t.name for t in (await session.list_tools()).tools}
                            self.assertEqual(tools, {"submit_media","media_status","media_result","cancel_media","media_metrics","media_events","media_capabilities","voice_catalog","voice_sample"})
                            async def call(name, args):
                                res = await session.call_tool(name,args)
                                self.assertFalse(res.isError)
                                return res, res.structuredContent or json.loads(res.content[0].text)
                            _, cap = await call("media_capabilities", {})
                            self.assertEqual(cap["adapters"][1]["status"], "enabled" if enable_motion else "disabled_by_launcher")
                            _, cat = await call("voice_catalog", {})
                            self.assertEqual(cat["actual_voice_count"], 0)
                            result, metadata = await call("voice_sample", {"sample_id": cat["samples"][0]["sample_id"]})
                            self.assertEqual(metadata, cat["samples"][0])
                            audio = [c for c in result.content if c.type == "audio"]
                            self.assertEqual(len(audio),1)
                            self.assertEqual(audio[0].mimeType,"audio/wav")
                            data = base64.b64decode(audio[0].data, validate=True)
                            self.assertEqual(hashlib.sha256(data).hexdigest(), metadata["sha256"])
                            denied = await session.call_tool("voice_sample", {"sample_id":"../private.wav"})
                            self.assertTrue(denied.isError)
                            return data
                one = await client("fixture-demo-a")
                two = await client("fixture-demo-b")
                self.assertEqual(one,two)  # generic public fixture, no tenant data.
                ffmpeg=shutil.which("ffmpeg")
                if ffmpeg and shutil.which("ffprobe"):
                    encoders=subprocess.run([ffmpeg,"-hide_banner","-encoders"],capture_output=True,text=True,timeout=10)
                    if "libx264" in encoders.stdout:
                        self.assertEqual(one,await client("fixture-demo-c",True))
        asyncio.run(scenario())

if __name__ == "__main__":
    unittest.main()
