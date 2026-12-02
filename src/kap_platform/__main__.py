"""Entry point: python -m kap_platform <migrate|api|gateway|worker|s3-upload|s3-copy|s3-ls|cleanup>."""
from __future__ import annotations

import argparse
import asyncio
import logging
import signal

import uvicorn

from .config import get_settings


def _gateway_app():
    from .db import create_pool
    from .gateway.app import create_gateway
    from .store import insert_model_call

    settings = get_settings()
    state: dict = {}
    lock = asyncio.Lock()

    async def record(rec):
        if "pool" not in state:
            async with lock:
                if "pool" not in state:
                    state["pool"] = await create_pool(settings.database_url, max_size=5)
        await insert_model_call(state["pool"], rec)

    return create_gateway(settings.upstream_for, record, settings.gateway_timeout_s)


async def _run_worker(concurrency: int) -> None:
    from .db import create_pool
    from .kap.client import KapClient
    from .worker import Worker

    settings = get_settings()
    pool = await create_pool(settings.database_url, max_size=concurrency + 3)
    kap = KapClient(settings.kap_base_url, settings.tenants(), settings.kap_timeout_s)
    worker = Worker(pool, kap, settings, concurrency=concurrency)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, worker.stop)
        except NotImplementedError:  # Windows
            pass
    try:
        await worker.run()
    finally:
        await kap.aclose()
        await pool.close()


def main() -> None:
    parser = argparse.ArgumentParser(prog="kap_platform")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("migrate", help="apply database migrations")
    p_api = sub.add_parser("api", help="run the REST API")
    p_api.add_argument("--host", default="0.0.0.0")
    p_api.add_argument("--port", type=int, default=8080)
    p_gw = sub.add_parser("gateway", help="run the model gateway")
    p_gw.add_argument("--host", default="0.0.0.0")
    p_gw.add_argument("--port", type=int, default=8090)
    p_wk = sub.add_parser("worker", help="run the job worker")
    p_wk.add_argument("--concurrency", type=int, default=4)
    p_up = sub.add_parser("s3-upload", help="upload a local folder to S3 (keys keep relative paths)")
    p_up.add_argument("local")
    p_up.add_argument("bucket")
    p_up.add_argument("--prefix", default="")
    p_cp = sub.add_parser("s3-copy", help="copy every object under a prefix to another bucket/prefix")
    p_cp.add_argument("bucket")
    p_cp.add_argument("prefix")
    p_cp.add_argument("to_bucket")
    p_cp.add_argument("to_prefix")
    p_ls = sub.add_parser("s3-ls", help="list objects of a bucket")
    p_ls.add_argument("bucket")
    p_ls.add_argument("--prefix", default="")
    p_cl = sub.add_parser("cleanup", help="list a tenant's KAP and platform items, keep sandbox_* (and --keep), delete the rest with --delete N")
    p_cl.add_argument("--tenant", required=True, help="tenant id")
    p_cl.add_argument("--keep-prefix", action="append", default=None, help="keep names starting with this (default sandbox_); repeatable")
    p_cl.add_argument("--keep", action="append", default=[], help="keep this exact name; repeatable")
    p_cl.add_argument("--delete", type=int, default=None, metavar="N", help="delete; N must equal the number of items the list says it will delete")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # httpx logs every request at INFO; the worker polls KAP every few seconds.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    settings = get_settings()

    if args.cmd == "migrate":
        from .db import migrate

        applied = asyncio.run(migrate(settings.database_url))
        print("applied:", ", ".join(applied) or "nothing (up to date)")
    elif args.cmd == "api":
        from .api.app import create_api

        uvicorn.run(create_api(settings), host=args.host, port=args.port, proxy_headers=False)
    elif args.cmd == "gateway":
        uvicorn.run(_gateway_app(), host=args.host, port=args.port, proxy_headers=False)
    elif args.cmd == "worker":
        asyncio.run(_run_worker(args.concurrency))
    elif args.cmd == "s3-upload":
        from .s3tool import upload

        upload(settings, args.local, args.bucket, args.prefix)
    elif args.cmd == "s3-copy":
        from .s3tool import copy

        copy(settings, args.bucket, args.prefix, args.to_bucket, args.to_prefix)
    elif args.cmd == "s3-ls":
        from .s3tool import ls

        ls(settings, args.bucket, args.prefix)
    elif args.cmd == "cleanup":
        from .cleanup import run

        logging.getLogger().setLevel(logging.WARNING)
        raise SystemExit(asyncio.run(run(settings, args.tenant, args.keep_prefix or ["sandbox_"], args.keep, args.delete)))


if __name__ == "__main__":
    main()
