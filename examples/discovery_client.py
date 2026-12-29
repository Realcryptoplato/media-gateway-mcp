"""Discover offline capabilities and verify the generic silence transport fixture."""
import asyncio
import base64
import hashlib
import json
from pathlib import Path
import sys
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

async def main():
    # Separate local demo state; no sample file written or external provider.
    root = Path(".demo-state").resolve() / "discovery"
    params = StdioServerParameters(command=sys.executable, args=[
        "-m", "media_gateway_demo", "--state", str(root), "--tenant", "discovery-demo"
    ], env={"PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")})
    async with stdio_client(params) as (reader, writer):
        async with ClientSession(reader, writer) as session:
            await session.initialize()
            tools = (await session.list_tools()).tools
            print("Tools:", ", ".join(t.name for t in tools))
            async def call(name, args):
                result = await session.call_tool(name, args)
                if result.isError:
                    raise RuntimeError(str(result.content))
                return result
            info = await call("media_capabilities", {})
            print("Capabilities:", json.dumps(info.structuredContent or json.loads(info.content[0].text), indent=2))
            catalog = await call("voice_catalog", {})
            catalog_data = catalog.structuredContent or json.loads(catalog.content[0].text)
            assert catalog_data["actual_voice_count"] == 0
            sample = await call("voice_sample", {"sample_id": catalog_data["samples"][0]["sample_id"]})
            metadata = sample.structuredContent or json.loads(sample.content[0].text)
            audio = next(x for x in sample.content if x.type == "audio")
            data = base64.b64decode(audio.data, validate=True)
            assert audio.mimeType == metadata["mime_type"] == "audio/wav"
            assert hashlib.sha256(data).hexdigest() == metadata["sha256"]
            assert len(data) == metadata["bytes"] and not metadata["audition_ready"]
            print("Verified synthetic non-voice audio transport:", json.dumps(metadata, indent=2))

if __name__ == "__main__":
    asyncio.run(main())
