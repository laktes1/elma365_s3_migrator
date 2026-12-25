from __future__ import annotations

import hashlib
import io
import json
import sqlite3
from pathlib import Path

import pytest

from s3gw import bulk, fullcheck, journal

A, B = "a" * 32, "b" * 32


class _Dst:
    """Listing in pages of two, one transient failure."""

    def __init__(self, objects: dict) -> None:
        self.items = sorted(objects.items())
        self.failures = 1

    def list_objects_v2(self, Bucket: str, MaxKeys: int, ContinuationToken: str = "0") -> dict:
        if ContinuationToken == "2" and self.failures:
            self.failures -= 1
            raise OSError("timeout")
        i = int(ContinuationToken)
        page = [{"Key": k, "Size": s, "ETag": f'"{e}"'} for k, (s, e) in self.items[i:i + 2]]
        more = i + 2 < len(self.items)
        return {"Contents": page, "IsTruncated": more, **({"NextContinuationToken": str(i + 2)} if more else {})}


def _state(tmp_path: Path) -> tuple:
    b, j = tmp_path / "bulk.db", tmp_path / "journal.db"
    bc = bulk.connect(b)
    for key, size, state in (("ok", 1, "done"), ("lost", 2, "done"), ("short", 9, "done"), ("changed", 1, "skipped_journal"),
                             ("rewritten", 1, "done")):
        bc.execute("INSERT INTO jobs (key, range_id, size, state, updated_at) VALUES (?, 1, ?, ?, '')", (key, size, state))
    bc.commit()
    bc.close()
    jc = journal.connect(j)
    for key, size, etag in (("changed", 4, A), ("rewritten", 5, A)):
        jc.execute("INSERT INTO key_state (key, state, src_size, src_etag, updated_at) VALUES (?, 'synced', ?, ?, '')",
                   (key, size, etag))
    jc.commit()
    jc.close()
    return b, j


def test_list_and_compare(tmp_path: Path) -> None:
    b, j = _state(tmp_path)
    conn = sqlite3.connect((tmp_path / "check.db").resolve().as_uri(), uri=True)
    dst = _Dst({"ok": (1, A), "short": (3, A), "changed": (4, B), "rewritten": (5, A), "extra": (7, A), "norec": (8, A + "-2")})
    assert fullcheck.list_dst(conn, dst, "bkt", pause=0) == {"keys": 6, "bytes": 28, "pages": 3}
    keys = tmp_path / "keys.txt"
    keys.write_bytes(b"changed\nlost\nnorec\nok\nrewritten\nshort\n")
    out = tmp_path / "out"
    rep = fullcheck.compare(conn, str(keys), str(b), str(j), out, 100, 10, 1000)
    assert rep["src_keys"] == 6 and rep["dst_keys"] == 6 and rep["in_both"] == 5
    got = {n: (out / f"{n}.txt").read_text().split() for n in rep["candidates"]}
    assert got == {"missing_in_dst": ["lost"], "extra_in_dst": ["extra"], "size_differs": ["short"],
                   "etag_differs": ["changed"], "no_source_record": ["norec"]}
    assert (out / "candidates.txt").read_text().split() == ["changed", "extra", "lost", "norec", "short"]
    assert rep["sample_head"] == 5 and "norec" in (out / "sample-content.txt").read_text()


def test_compare_refuses_an_unfinished_listing(tmp_path: Path) -> None:
    class Broken(_Dst):
        def list_objects_v2(self, **kw: str) -> dict:
            return {"Contents": [], "IsTruncated": True, "NextContinuationToken": "x"}

    conn = sqlite3.connect((tmp_path / "check.db").resolve().as_uri(), uri=True)
    with pytest.raises(SystemExit, match="does not advance"):
        fullcheck.list_dst(conn, Broken({}), "bkt", pause=0)
    with pytest.raises(SystemExit, match="not finished"):
        fullcheck.compare(conn, "none", "none", "none", tmp_path, 1, 1, 1)


class _Get:
    def __init__(self, body: bytes, ctype: str = "x/y") -> None:
        self.body, self.ctype = body, ctype

    def get_object(self, Bucket: str, Key: str) -> dict:
        return {"Body": io.BytesIO(self.body), "ContentType": self.ctype}


def test_content() -> None:
    def check(a: _Get, b: _Get):
        return fullcheck.check_content(a, b, "s", "d", "k")

    assert check(_Get(b"1"), _Get(b"1")) is None
    bad = check(_Get(b"1"), _Get(b"2"))
    assert bad["problem"] == "content" and bad["src"] == [1, hashlib.sha256(b"1").hexdigest()]
    assert check(_Get(b"1"), _Get(b"1", "other"))["problem"] == "metadata"
    assert check(_Get(b"1"), object())["problem"] == "error"  # unreadable is not a pass
    json.dumps(bad)
