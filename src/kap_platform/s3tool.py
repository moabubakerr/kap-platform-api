"""S3 helpers for the stand, run inside a platform container (it has the S3 keys and reaches s3:9000):

  python -m kap_platform s3-upload <local dir> <bucket> [--prefix P]     upload a folder (keys keep the relative paths)
  python -m kap_platform s3-copy <bucket> <prefix> <to bucket> <to prefix>  copy objects between buckets/prefixes
  python -m kap_platform s3-ls <bucket> [--prefix P]                      list objects

Content types: .docx, .pdf, .csv, .doc set explicitly; others application/octet-stream.
"""
from __future__ import annotations

import mimetypes
from pathlib import Path

from .config import Settings
from .pgsource.s3 import S3Store

TYPES = {
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".doc": "application/msword",
    ".pdf": "application/pdf",
    ".csv": "text/csv; charset=utf-8",
}


def _store(settings: Settings, bucket: str) -> S3Store:
    s = S3Store.from_settings(settings)
    s.bucket = bucket
    return s


def upload(settings: Settings, local: str, bucket: str, prefix: str = "") -> int:
    root = Path(local)
    if not root.is_dir():
        raise SystemExit(f"not a folder: {local}")
    s = _store(settings, bucket)
    s._ensure_bucket()
    n = 0
    for p in sorted(root.rglob("*")):
        if not p.is_file():
            continue
        key = prefix.strip("/") + "/" + p.relative_to(root).as_posix() if prefix.strip("/") else p.relative_to(root).as_posix()
        ctype = TYPES.get(p.suffix.lower()) or mimetypes.guess_type(p.name)[0] or "application/octet-stream"
        with open(p, "rb") as f:
            s._c().upload_fileobj(f, bucket, key, ExtraArgs={"ContentType": ctype})
        n += 1
        print(f"uploaded {key}")
    print(f"{n} files uploaded to {bucket}/{prefix}")
    return n


def copy(settings: Settings, bucket: str, prefix: str, to_bucket: str, to_prefix: str) -> int:
    src = _store(settings, bucket)
    dst = _store(settings, to_bucket)
    dst._ensure_bucket()
    keys = src._list(prefix)
    for k in sorted(keys):
        rel = k[len(prefix):].lstrip("/")
        new = f"{to_prefix.strip('/')}/{rel}" if to_prefix.strip("/") else rel
        src._c().copy_object(Bucket=to_bucket, Key=new, CopySource={"Bucket": bucket, "Key": k})
        print(f"copied {bucket}/{k} -> {to_bucket}/{new}")
    print(f"{len(keys)} objects copied")
    return len(keys)


def ls(settings: Settings, bucket: str, prefix: str = "") -> int:
    s = _store(settings, bucket)
    c = s._c()
    n = 0
    for page in c.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for o in page.get("Contents", []) or []:
            print(f"{o['Size']:>12,}  {o['Key']}")
            n += 1
    print(f"{n} objects")
    return n
