"""Full source/destination check without listing the source (docs/tools/fullcheck.md).

Replaces reconcile C1 where ListObjectsV2 of the source is unusable (a flat 12M-key bucket): the source keys come
from the MinIO disks (scripts/keys_from_disk.sh), only the destination is listed. Reads both stores, changes neither.

    python -m s3gw.fullcheck list-dst --db check.db                    # list the destination
    python -m s3gw.fullcheck compare  --db check.db --src-keys keys.txt --out-dir DIR
    python -m s3gw.verifykeys --keys-file DIR/candidates.txt           # the verdict: HEAD of both sides
    python -m s3gw.verifykeys --keys-file DIR/sample-head.txt          # sizes and ETags, random keys
    python -m s3gw.fullcheck content --keys-file DIR/sample-content.txt  # bodies and metadata, both sides

compare's differences are candidates, not errors: ELMA365 keeps writing while the two key sets are taken.
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import hashlib
import json
import os
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

from .copykey import metadata_kwargs
from .handler import clients_from_env

ATTEMPTS = 6
READ_CHUNK = 1024 * 1024


def log(msg: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {msg}", file=sys.stderr, flush=True)


def _page(cl: Any, pause: float, **kwargs: Any) -> Dict[str, Any]:
    for attempt in range(1, ATTEMPTS + 1):
        try:
            return cl.list_objects_v2(**kwargs)
        except Exception as exc:
            if attempt == ATTEMPTS:
                raise
            log(f"page failed, attempt {attempt}: {exc}")
            time.sleep(pause * 2 ** attempt)
    raise AssertionError("unreachable")


def list_dst(conn: sqlite3.Connection, dst: Any, bucket: str, pause: float = 1.0) -> Dict[str, int]:
    """Whole destination listing into table dst; an interrupted run is started again from zero."""
    conn.executescript("""DROP TABLE IF EXISTS dst; DROP TABLE IF EXISTS dst_complete;
        CREATE TABLE dst (key TEXT PRIMARY KEY, size INTEGER NOT NULL, etag TEXT NOT NULL) WITHOUT ROWID;""")
    token: Optional[str] = None
    pages = 0
    while True:
        extra = {"ContinuationToken": token} if token else {}
        resp = _page(dst, pause, Bucket=bucket, MaxKeys=1000, **extra)
        conn.executemany("INSERT OR REPLACE INTO dst VALUES (?, ?, ?)",
                         [(o["Key"], int(o["Size"]), str(o.get("ETag", "")).strip('"')) for o in resp.get("Contents", [])])
        conn.commit()
        pages += 1
        if pages % 500 == 0:
            log(f"pages {pages}, up to {pages * 1000} keys")
        if not resp.get("IsTruncated"):
            break
        new = resp.get("NextContinuationToken")
        if not new or new == token:
            raise SystemExit("the destination listing does not advance: it is incomplete")
        token = new
    conn.execute("CREATE TABLE dst_complete (x)")
    conn.commit()
    n, size = conn.execute("SELECT count(*), coalesce(sum(size), 0) FROM dst").fetchone()
    return {"keys": n, "bytes": size, "pages": pages}


def _lines(path: str) -> Iterator[Tuple[str]]:
    with open(path, encoding="utf-8", errors="surrogateescape", newline="\n") as fh:
        for line in fh:
            key = line.rstrip("\n")
            if key:
                try:
                    key.encode("utf-8")
                except UnicodeEncodeError:
                    raise SystemExit(f"key is not UTF-8: {key!r}")
                yield (key,)


def _attach(conn: sqlite3.Connection, name: str, path: str) -> None:
    conn.execute(f"ATTACH DATABASE ? AS {name}", (f"{Path(path).resolve().as_uri()}?mode=ro",))


# Size and ETag the source had when the key was last copied: the handler's record is newer than the bulk one.
_RECORDS = """
CREATE TEMP TABLE rec AS
  SELECT d.key AS key, d.size AS size, d.etag AS etag,
         CASE WHEN k.src_size IS NOT NULL THEN k.src_size WHEN j.state = 'done' THEN j.size END AS src_size,
         CASE WHEN k.src_size IS NOT NULL THEN k.src_etag END AS src_etag
  FROM dst d JOIN src s ON s.key = d.key
  LEFT JOIN bulk.jobs j ON j.key = d.key
  LEFT JOIN journal.key_state k ON k.key = d.key
"""

_CATEGORIES = {
    "missing_in_dst": "SELECT key FROM src WHERE NOT EXISTS (SELECT 1 FROM dst WHERE dst.key = src.key)",
    "extra_in_dst": "SELECT key FROM dst WHERE NOT EXISTS (SELECT 1 FROM src WHERE src.key = dst.key)",
    "size_differs": "SELECT key FROM rec WHERE src_size IS NOT NULL AND src_size <> size",
    "etag_differs": "SELECT key FROM rec WHERE src_size = size AND src_etag <> etag "
                    "AND length(src_etag) = 32 AND length(etag) = 32",
    "no_source_record": "SELECT key FROM rec WHERE src_size IS NULL",
}


def _write(path: Path, rows: Any) -> int:
    n = 0
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        for (key,) in rows:
            fh.write(key + "\n")
            n += 1
    return n


def compare(conn: sqlite3.Connection, src_keys: str, bulk_db: str, journal_db: str, out: Path,
            sample_head: int, sample_content: int, content_max: int) -> Dict[str, Any]:
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'dst_complete'").fetchone():
        raise SystemExit("the destination listing is not finished: run list-dst first")
    out.mkdir(parents=True, exist_ok=True)
    conn.executescript("DROP TABLE IF EXISTS src; CREATE TABLE src (key TEXT PRIMARY KEY) WITHOUT ROWID;")
    conn.executemany("INSERT OR IGNORE INTO src VALUES (?)", _lines(src_keys))
    conn.commit()
    if not conn.execute("SELECT 1 FROM src LIMIT 1").fetchone():
        raise SystemExit(f"{src_keys} has no keys")
    _attach(conn, "bulk", bulk_db)
    _attach(conn, "journal", journal_db)
    log("joining with the copy records")
    conn.execute(_RECORDS)
    conn.commit()
    rep: Dict[str, Any] = {
        "src_keys": conn.execute("SELECT count(*) FROM src").fetchone()[0],
        "dst_keys": conn.execute("SELECT count(*) FROM dst").fetchone()[0],
        "dst_bytes": conn.execute("SELECT coalesce(sum(size), 0) FROM dst").fetchone()[0],
        "in_both": conn.execute("SELECT count(*) FROM rec").fetchone()[0],
        "bulk_jobs": dict(conn.execute("SELECT state, count(*) FROM bulk.jobs GROUP BY state")),
        "journal_keys": dict(conn.execute("SELECT state, count(*) FROM journal.key_state GROUP BY state")),
        "candidates": {},
    }
    conn.execute("CREATE TEMP TABLE cand (key TEXT PRIMARY KEY) WITHOUT ROWID")
    for name, sql in _CATEGORIES.items():
        rep["candidates"][name] = _write(out / f"{name}.txt", conn.execute(sql + " ORDER BY key"))
        conn.execute(f"INSERT OR IGNORE INTO cand {sql}")
    rep["candidates_total"] = _write(out / "candidates.txt", conn.execute("SELECT key FROM cand ORDER BY key"))
    rep["sample_head"] = _write(out / "sample-head.txt",
                                conn.execute("SELECT key FROM rec ORDER BY random() LIMIT ?", (sample_head,)))
    # Half of the bodies from objects whose ETag is not an MD5 (multipart): sizes are all we know about those.
    half = sample_content // 2
    rep["sample_content"] = _write(out / "sample-content.txt", conn.execute(
        """SELECT key FROM (SELECT key FROM rec WHERE length(etag) <> 32 AND size <= ? ORDER BY random() LIMIT ?)
           UNION SELECT key FROM (SELECT key FROM rec WHERE length(etag) = 32 AND size <= ? ORDER BY random() LIMIT ?)""",
        (content_max, half, content_max, sample_content - half)))
    conn.commit()
    return rep


def _fetch(cl: Any, bucket: str, key: str) -> Dict[str, Any]:
    resp = cl.get_object(Bucket=bucket, Key=key)
    body = resp["Body"]
    digest, size = hashlib.sha256(), 0
    try:
        while True:
            data = body.read(READ_CHUNK)
            if not data:
                break
            digest.update(data)
            size += len(data)
    finally:
        body.close()
    return {"size": size, "sha256": digest.hexdigest(), "meta": metadata_kwargs(resp)}


def check_content(src: Any, dst: Any, src_bucket: str, dst_bucket: str, key: str) -> Optional[Dict[str, Any]]:
    """None when body and metadata are the same on both sides."""
    try:
        a, b = _fetch(src, src_bucket, key), _fetch(dst, dst_bucket, key)
    except Exception as exc:  # unreadable is a mismatch, not a pass
        return {"key": key, "problem": "error", "detail": str(exc)}
    if (a["size"], a["sha256"]) != (b["size"], b["sha256"]):
        return {"key": key, "problem": "content", "src": [a["size"], a["sha256"]], "dst": [b["size"], b["sha256"]]}
    if a["meta"] != b["meta"]:
        return {"key": key, "problem": "metadata", "src": a["meta"], "dst": b["meta"]}
    return None


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(description="Check source and destination without listing the source")
    sub = p.add_subparsers(dest="cmd", required=True)
    ls = sub.add_parser("list-dst")
    cmp_ = sub.add_parser("compare")
    con = sub.add_parser("content")
    for q in (ls, cmp_):
        q.add_argument("--db", required=True)
    cmp_.add_argument("--src-keys", required=True, help="output of keys_from_disk.sh")
    cmp_.add_argument("--bulk-db", default=os.environ.get("BULK_DB", "bulk.db"))
    cmp_.add_argument("--journal", default=os.environ.get("JOURNAL_DB", "journal.db"))
    cmp_.add_argument("--out-dir", required=True)
    cmp_.add_argument("--sample-head", type=int, default=20000)
    cmp_.add_argument("--sample-content", type=int, default=2000)
    cmp_.add_argument("--content-max-mb", type=int, default=200)
    con.add_argument("--keys-file", required=True)
    con.add_argument("--workers", type=int, default=4)
    a = p.parse_args(argv)
    src_bucket, dst_bucket = os.environ.get("SRC_BUCKET", "s3elma365"), os.environ.get("DST_BUCKET", "s3elma365")

    if a.cmd == "content":
        from .verifykeys import read_keys

        keys = read_keys(a.keys_file)
        src, dst = clients_from_env()()
        if dst is None:
            raise SystemExit("DST_ENDPOINT is not set")
        with cf.ThreadPoolExecutor(a.workers) as ex:
            bad = [r for r in ex.map(lambda k: check_content(src, dst, src_bucket, dst_bucket, k), keys) if r]
        print(json.dumps({"checked": len(keys), "mismatched": len(bad), "mismatches": bad[:50]},
                         ensure_ascii=False, indent=2, default=str))
        return 1 if bad else 0

    conn = sqlite3.connect(Path(a.db).resolve().as_uri(), uri=True, timeout=30)
    conn.execute("PRAGMA synchronous = OFF")  # a scratch file: a crash means a rerun
    try:
        if a.cmd == "list-dst":
            _, dst = clients_from_env()()
            if dst is None:
                raise SystemExit("DST_ENDPOINT is not set")
            rep: Dict[str, Any] = list_dst(conn, dst, dst_bucket)
        else:
            rep = compare(conn, a.src_keys, a.bulk_db, a.journal, Path(a.out_dir), a.sample_head, a.sample_content,
                          a.content_max_mb * 1024 * 1024)
            (Path(a.out_dir) / "report.json").write_text(json.dumps(rep, indent=2) + "\n", encoding="utf-8")
    finally:
        conn.close()
    print(json.dumps(rep, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
