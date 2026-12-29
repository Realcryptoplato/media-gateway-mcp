"""Fixed-tenant stdio MCP server; local background worker."""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path
import threading

from mcp.server.fastmcp import FastMCP
from .core import JobStore, Request, SyntheticStoryboard
from .motion import SyntheticMotion


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, default=Path(".demo-state"))
    parser.add_argument("--tenant", default="demo")
    parser.add_argument("--enable-motion", action="store_true", help="Enable optional local FFmpeg adapter")
    parser.add_argument("--reconcile", metavar="JOB_ID", help="Operator-only reconciliation; do not start MCP")
    parser.add_argument("--action", choices=["inspect","adopt","close-failed"], default="inspect")
    parser.add_argument("--confirm-stopped", action="store_true",
                        help="Operator attests the previous worker has stopped and its outcome was reviewed")
    args = parser.parse_args()
    os.umask(0o077)
    adapters = {"synthetic_storyboard": SyntheticStoryboard()}
    if args.enable_motion:
        try:
            adapters["synthetic_motion"] = SyntheticMotion()
        except ValueError as exc:
            parser.error(str(exc))
    store = JobStore(args.state, adapters)
    tenant = args.tenant
    store.validate_tenant(tenant)
    if args.reconcile:
        try:
            print(json.dumps(store.reconcile(tenant,args.reconcile,args.action,args.confirm_stopped),indent=2))
        except ValueError as exc:
            parser.error(str(exc))
        return
    app = FastMCP("Offline Media Gateway Demo")

    @app.tool()
    def submit_media(request: Request) -> dict:
        """Queue an enabled bounded synthetic media adapter; stable request_id is idempotent."""
        return store.submit(tenant, request)

    @app.tool()
    def media_status(job_id: str) -> dict:
        """Read the state of a job belonging to this fixed tenant."""
        return store.status(tenant, job_id)

    @app.tool()
    def media_result(job_id: str) -> dict:
        """Return integrity-checked artifact receipts (relative paths, no external URLs)."""
        return store.result(tenant, job_id)

    @app.tool()
    def cancel_media(job_id: str) -> dict:
        """Cancel a queued job. Never deletes artifacts or interrupts active execution."""
        return store.cancel(tenant, job_id)

    @app.tool()
    def media_metrics() -> dict:
        """Return bounded aggregate queue counts for this tenant, with no job content."""
        return store.metrics(tenant)

    @app.tool()
    def media_events(job_id: str) -> dict:
        """Return content-free lifecycle transitions for this tenant's job."""
        return store.events(tenant, job_id)

    stop = threading.Event()
    def loop():
        while not stop.is_set():
            if not store.run_once():
                stop.wait(0.1)

    worker = threading.Thread(target=loop, name="local-media-worker", daemon=True)
    worker.start()
    try:
        app.run(transport="stdio")
    finally:
        stop.set()
        worker.join(timeout=3)

if __name__ == "__main__":
    main()
