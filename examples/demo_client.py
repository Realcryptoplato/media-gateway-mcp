"""Run from the project root after installing the package."""
import asyncio
import argparse
import json
from pathlib import Path
import sys
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--motion", action="store_true", help="Run the optional FFmpeg demo")
    args = parser.parse_args()
    spec = json.loads(Path("examples/motion-request.json" if args.motion else "examples/request.json").read_text())
    root = Path(".demo-state").resolve()
    server_args = ["-m","media_gateway_demo","--state",str(root),"--tenant","demo"]
    if args.motion:
        server_args.append("--enable-motion")
    params = StdioServerParameters(command=sys.executable,args=server_args,
        env={"PYTHONPATH":str(Path(__file__).resolve().parents[1]/"src")})
    async with stdio_client(params) as (r,w):
        async with ClientSession(r,w) as session:
            await session.initialize()
            print("Tools:", ", ".join(t.name for t in (await session.list_tools()).tools))
            async def call(name,args):
                result = await session.call_tool(name,args)
                if result.isError:
                    raise RuntimeError(str(result.content))
                return result.structuredContent or json.loads(result.content[0].text)
            job = await call("submit_media",{"request":spec})
            jid = job["job_id"]
            print("Submitted:",job)
            for _ in range(100):
                status = await call("media_status",{"job_id":jid})
                if status["state"] == "complete":
                    result = await call("media_result",{"job_id":jid})
                    print(json.dumps(result,indent=2))
                    print("Metrics:",json.dumps(await call("media_metrics",{})))
                    print("Lifecycle:",json.dumps(await call("media_events",{"job_id":jid})))
                    print("Artifact directory:", root/result["artifact_directory"])
                    return
                if status["state"] not in ("queued","running"):
                    raise RuntimeError(str(status))
                await asyncio.sleep(.1)
            raise RuntimeError("Job did not complete before timeout; inspect state before retrying.")

if __name__ == "__main__":
    asyncio.run(main())
