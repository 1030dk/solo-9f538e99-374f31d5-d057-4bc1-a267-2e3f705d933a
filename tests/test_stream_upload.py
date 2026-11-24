"""Tests for the streamed shard upload entry point.

Covers:

* functional equivalence with the JSON entry point (whitespace tokenizer,
  identical word-count file bytes, same original bytes);
* cross-chunk tokenization, including multi-byte UTF-8 characters split
  between read chunks;
* the 64 KiB-per-word limit (byte length, not code points) and invalid
  UTF-8 handling, with full cleanup and same-number re-upload;
* decommission while an upload is in flight: merges of already registered
  shards keep working, the handoff never waits for the upload, and the
  finishing upload is refused with 409 and leaves nothing behind;
* recompute from a streamed original produces byte-identical output and
  scans the original once;
* constant auxiliary memory (pending text stays bounded) and temp-file
  hygiene.
"""
from __future__ import annotations

import io
import json
import os
import threading

import pytest

from app.store import (
    MAX_WORD_BYTES,
    STREAM_CHUNK_SIZE,
    InvalidTextError,
    StreamingTokenizer,
    count_words,
    count_words_stream,
)


# --------------------------------------------------------------------- helpers

def _upload(client, job_id, executor_id, data, shard_id=None):
    form = {"job_id": job_id, "executor_id": executor_id}
    if shard_id is not None:
        form["shard_id"] = str(shard_id)
    return client.post(
        "/jobs/shards/stream",
        data=form,
        files={"text": ("shard.txt", data, "text/plain; charset=utf-8")},
    )


def _submit_json(client, job_id, executor_id, text, shard_id=None):
    body = {"job_id": job_id, "executor_id": executor_id, "text": text}
    if shard_id is not None:
        body["shard_id"] = shard_id
    return client.post("/jobs/shards", json=body)


def _all_files(root: str) -> list[str]:
    out = []
    for base, _, files in os.walk(root):
        out.extend(os.path.join(base, f) for f in files)
    return out


class GatedStream(io.BytesIO):
    """Byte stream that blocks inside read() until an event is set."""

    def __init__(self, data: bytes, gate: threading.Event):
        super().__init__(data)
        self._gate = gate
        self._blocked_once = False

    def read(self, size=-1):
        if not self._blocked_once and self.tell() == 0:
            self._blocked_once = True
            if not self._gate.wait(timeout=10):
                raise RuntimeError("gate never opened")
        return super().read(size)


# ----------------------------------------------------------------- tokenizer

def test_tokenizer_matches_str_split_for_every_chunk_cut():
    text = (
        "  alpha beta\tgamma\n\n  delta  "
        + "中文词 日本語 αβγ  " * 37
        + "trailing"
    )
    data = text.encode("utf-8")
    expected = text.split()
    for size in list(range(1, 17)) + [33, 64, 127, 1024, 4096]:
        tk = StreamingTokenizer(max_word_bytes=None)
        got: list[str] = []
        for i in range(0, len(data), size):
            got.extend(tk.feed(data[i : i + size]))
        got.extend(tk.finish())
        assert got == expected, size
        assert (
            count_words_stream(io.BytesIO(data), max_word_bytes=None, chunk_size=size)
            == count_words(text)
        )


def test_tokenizer_glues_words_split_inside_multibyte_character():
    data = "héllo wörld 末尾".encode("utf-8")
    for cut in range(1, len(data)):
        tk = StreamingTokenizer(max_word_bytes=None)
        got = tk.feed(data[:cut]) + tk.feed(data[cut:]) + tk.finish()
        assert got == ["héllo", "wörld", "末尾"]


def test_pending_text_is_bounded_by_one_word_plus_one_chunk():
    # A pathological 10 MiB single word must not make the tokenizer retain
    # anything close to the full input: it trips the 64 KiB limit while the
    # pending tail is still small.
    data = b"q" * (10 * 1024 * 1024)
    tk = StreamingTokenizer()
    max_pending = 0
    with pytest.raises(InvalidTextError):
        for i in range(0, len(data), STREAM_CHUNK_SIZE):
            tk.feed(data[i : i + STREAM_CHUNK_SIZE])
            max_pending = max(max_pending, len(tk._pending.encode("utf-8")))
    assert max_pending <= MAX_WORD_BYTES + STREAM_CHUNK_SIZE


# --------------------------------------------------------------- happy paths

def test_stream_upload_creates_files_and_registers_shard(env):
    r = _upload(env["client"], "job-1", "exec-a", b"a b a c  ")
    assert r.status_code == 201, r.text
    info = r.json()
    assert info["shard_id"] == 0
    assert info["executor_id"] == "exec-a"
    assert info["path"].startswith(env["dirs"]["exec-a"])
    assert info["original_path"].startswith(env["originals"])
    with open(info["path"], encoding="utf-8") as fh:
        assert json.load(fh) == {"a": 2, "b": 1, "c": 1}
    with open(info["original_path"], "rb") as fh:
        assert fh.read() == b"a b a c  "
    # No temp files are left behind.
    leftovers = [f for f in _all_files(str(env["base"])) if ".tmp." in f]
    assert leftovers == []


def test_stream_and_json_entries_produce_byte_identical_word_count_files(env):
    text = "alpha beta\talpha\ngamma  beta beta " + "中文 词 " * 10
    r_json = _submit_json(env["client"], "j", "exec-a", text, shard_id=0)
    r_stream = _upload(env["client"], "j", "exec-b", text.encode("utf-8"), shard_id=1)
    assert r_json.status_code == 201 and r_stream.status_code == 201
    with open(r_json.json()["path"], "rb") as fh:
        json_bytes = fh.read()
    with open(r_stream.json()["path"], "rb") as fh:
        stream_bytes = fh.read()
    assert stream_bytes == json_bytes
    # The original text files carry the same decoded content.
    assert (
        open(r_json.json()["original_path"], "rb").read()
        == open(r_stream.json()["original_path"], "rb").read()
        == text.encode("utf-8")
    )


def test_streamed_shard_merges_with_json_submitted_shards(env):
    _submit_json(env["client"], "job", "exec-a", "hello world hello")
    r = _upload(env["client"], "job", "exec-b", "world there".encode())
    assert r.status_code == 201
    body = env["client"].get("/jobs/job/word-count").json()
    assert body["word_counts"] == {"hello": 2, "world": 2, "there": 1}
    assert body["shards_merged"] == 2


def test_explicit_and_auto_shard_ids_on_stream_entry(env):
    ids = [
        _upload(env["client"], "j", "exec-a", b"x").json()["shard_id"]
        for _ in range(3)
    ]
    assert ids == [0, 1, 2]
    assert _upload(env["client"], "j", "exec-a", b"x", shard_id=1).status_code == 409
    # Explicit number advances the auto counter past it.
    r = _upload(env["client"], "j2", "exec-a", b"x", shard_id=5)
    assert r.status_code == 201
    assert _upload(env["client"], "j2", "exec-a", b"x").json()["shard_id"] == 6


def test_empty_upload_matches_empty_json_shard(env):
    r = _upload(env["client"], "empty", "exec-a", b"")
    assert r.status_code == 201
    with open(r.json()["path"], encoding="utf-8") as fh:
        assert json.load(fh) == {}
    body = env["client"].get("/jobs/empty/word-count").json()
    assert body["shards_merged"] == 1 and body["word_counts"] == {}


def test_stream_entry_rejects_unknown_executor_and_bad_ids(env):
    assert _upload(env["client"], "j", "exec-zzz", b"x").status_code == 404
    assert _upload(env["client"], "../escape", "exec-a", b"x").status_code == 400
    r = env["client"].post(
        "/jobs/shards/stream",
        data={"job_id": "j", "executor_id": "exec-a", "shard_id": "nope"},
        files={"text": ("s.txt", b"x")},
    )
    assert r.status_code == 400
    r = env["client"].post(
        "/jobs/shards/stream",
        data={"job_id": "j", "executor_id": "exec-a", "shard_id": "-3"},
        files={"text": ("s.txt", b"x")},
    )
    assert r.status_code == 400


# ----------------------------------------------------------- word size limit

def test_word_of_exactly_64kib_is_accepted_and_one_byte_more_is_rejected(env):
    boundary = b"a" * MAX_WORD_BYTES
    r = _upload(env["client"], "lim", "exec-a", boundary, shard_id=0)
    assert r.status_code == 201, r.text
    with open(r.json()["path"], encoding="utf-8") as fh:
        assert json.load(fh) == {"a" * MAX_WORD_BYTES: 1}

    too_long = b"a" * (MAX_WORD_BYTES + 1)
    r2 = _upload(env["client"], "lim", "exec-a", too_long, shard_id=1)
    assert r2.status_code == 400
    assert "65536" in r2.json()["detail"]
    # Nothing registered, nothing left on disk.
    assert env["client"].get("/jobs/lim/word-count").json()["shards_merged"] == 1
    assert [f for f in _all_files(str(env["base"])) if ".tmp." in f] == []


def test_limit_counts_utf8_bytes_not_code_points(env):
    # Each é is 2 UTF-8 bytes: 32768 code points == exactly 64 KiB.
    ok = ("é" * (MAX_WORD_BYTES // 2)).encode("utf-8")
    assert _upload(env["client"], "u", "exec-a", ok, shard_id=0).status_code == 201
    bad = ("é" * (MAX_WORD_BYTES // 2 + 1)).encode("utf-8")
    r = _upload(env["client"], "u", "exec-a", bad, shard_id=1)
    assert r.status_code == 400


def test_json_entry_still_accepts_words_over_64kib(env):
    # The length cap is exclusive to the streaming entry point.
    text = "w" * (MAX_WORD_BYTES + 10)
    r = _submit_json(env["client"], "big", "exec-a", text)
    assert r.status_code == 201


# ----------------------------------------------------- invalid input / cleanup

def test_invalid_utf8_is_rejected_cleaned_and_same_number_can_retry(env):
    r = _upload(env["client"], "j", "exec-a", b"ok \xff\xfe broken", shard_id=3)
    assert r.status_code == 400
    # No shard registered under number 3 and no files remain for it.
    statuses = env["client"].get("/executors").json()
    a = next(e for e in statuses if e["executor_id"] == "exec-a")
    assert all(s["shard_id"] != 3 for s in a["shards"])
    leftovers = [
        f for f in _all_files(str(env["base"]))
        if "shard-3" in os.path.basename(f) or ".tmp." in f
    ]
    assert leftovers == []
    # Same shard number is immediately reusable.
    r2 = _upload(env["client"], "j", "exec-a", "retry works".encode(), shard_id=3)
    assert r2.status_code == 201
    body = env["client"].get("/jobs/j/word-count").json()
    assert body["shards_merged"] == 1
    assert body["word_counts"] == {"retry": 1, "works": 1}


def test_broken_stream_cleans_up_and_allows_retry(env):
    class BrokenStream(io.BytesIO):
        def read(self, size=-1):
            chunk = super().read(size)
            if self.tell() >= 3:
                raise OSError("connection reset by peer")
            return chunk

    with pytest.raises(InvalidTextError):
        env["store"].submit_shard_stream(
            "j", 7, "exec-a", BrokenStream(b"a b c d e f")
        )
    leftovers = [
        f for f in _all_files(str(env["base"]))
        if "shard-7" in os.path.basename(f) or ".tmp." in f
    ]
    assert leftovers == []
    # Retry with the same shard number succeeds.
    shard = env["store"].submit_shard_stream(
        "j", 7, "exec-a", io.BytesIO(b"a b c d e f")
    )
    assert shard.shard_id == 7


def test_disk_write_failure_cleans_up_without_registering(env, monkeypatch):
    import app.store as store_mod

    real_open = store_mod._builtin_open

    def flaky_open(path, *args, **kwargs):
        if isinstance(path, str) and ".wc.json.tmp." in path:
            raise OSError("simulated disk full")
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(store_mod, "_builtin_open", flaky_open)
    with pytest.raises(store_mod.UploadError):
        env["store"].submit_shard_stream("j", 2, "exec-a", io.BytesIO(b"x y x"))
    monkeypatch.undo()

    # No registration, both attempted files gone, retry works.
    assert env["client"].get("/jobs/j/word-count").status_code == 404
    assert [f for f in _all_files(str(env["base"])) if ".tmp." in f] == []
    r = _upload(env["client"], "j", "exec-a", b"x y x", shard_id=2)
    assert r.status_code == 201


# ----------------------------------------------- decommission while uploading

def test_merge_of_existing_shards_is_unaffected_by_inflight_upload(env):
    for sid, text in [(0, "one two"), (1, "two three")]:
        _submit_json(env["client"], "job", "exec-a", text, shard_id=sid)
    gate = threading.Event()
    upload_result = {}

    def worker():
        try:
            shard = env["store"].submit_shard_stream(
                "job", 2, "exec-a", GatedStream(b"four five five", gate)
            )
            upload_result["shard"] = shard
        except Exception as exc:  # pragma: no cover - asserted below
            upload_result["error"] = exc

    t = threading.Thread(target=worker)
    t.start()
    threading.Event().wait(0.15)  # let the upload block inside its first read

    # The unregistered upload must not appear in merges or executor listings.
    body = env["client"].get("/jobs/job/word-count").json()
    assert body["shards_merged"] == 2
    gate.set()
    t.join(timeout=10)
    assert "error" not in upload_result
    body = env["client"].get("/jobs/job/word-count").json()
    assert body["shards_merged"] == 3
    assert body["word_counts"] == {
        "one": 1, "two": 2, "three": 1, "four": 1, "five": 2,
    }


def test_decommission_during_upload_does_not_wait_and_upload_gets_409(env):
    _submit_json(env["client"], "job", "exec-a", "anchor shard", shard_id=0)
    gate = threading.Event()
    upload_error = []

    def worker():
        try:
            env["store"].submit_shard_stream(
                "job", 1, "exec-a", GatedStream(b"late upload words", gate)
            )
        except Exception as exc:
            upload_error.append(exc)

    t = threading.Thread(target=worker)
    t.start()
    threading.Event().wait(0.15)  # upload is parked; handoff must not wait on it

    import time

    t0 = time.monotonic()
    dec = env["client"].post(
        "/executors/decommission",
        json={"executor_id": "exec-a", "copy_byte_budget": 10**9},
    )
    handoff_elapsed = time.monotonic() - t0
    gate.set()
    t.join(timeout=10)

    assert dec.status_code == 200 and dec.json()["success"] is True
    # The handoff completed while the upload was still blocked.
    assert handoff_elapsed < 2.0
    assert len(upload_error) == 1
    assert upload_error[0].status_code == 409

    # The rejected upload left no files behind and no shard-1 entry.
    body = env["client"].get("/jobs/job/word-count").json()
    assert body["shards_merged"] == 1
    assert all(d["shard_id"] != 1 for d in body["shard_detail"])
    leftovers = [
        f for f in _all_files(str(env["base"]))
        if "shard-1" in os.path.basename(f) or ".tmp." in f
    ]
    assert leftovers == []


def test_upload_to_decommissioned_executor_is_rejected(env):
    env["client"].post(
        "/executors/decommission",
        json={"executor_id": "exec-a", "copy_byte_budget": 0},
    )
    r = _upload(env["client"], "j", "exec-a", b"x")
    assert r.status_code == 409


def test_concurrent_uploads_of_same_shard_number_conflict(env):
    from app.store import ConflictError

    gate = threading.Event()
    results: list = []
    errors: list[Exception] = []

    def worker():
        try:
            results.append(
                env["store"].submit_shard_stream(
                    "j", 4, "exec-b", GatedStream(b"dup number", gate)
                )
            )
        except ConflictError as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for t in threads:
        t.start()
    threading.Event().wait(0.15)
    gate.set()
    for t in threads:
        t.join(timeout=10)
    # One winner, one 409 conflict.
    assert len(results) == 1 and len(errors) == 1
    assert errors[0].status_code == 409
    body = env["client"].get("/jobs/j/word-count").json()
    assert body["shards_merged"] == 1
    assert body["shard_detail"][0]["shard_id"] == 4


# ------------------------------------------------------------- recompute path

def test_recompute_of_streamed_shard_is_byte_identical_and_single_pass(env, monkeypatch):
    text = ("stream words " * 100 + "\n中文 词 " * 50).encode("utf-8")
    r = _upload(env["client"], "job", "exec-a", text, shard_id=0)
    assert r.status_code == 201
    wc_before = open(r.json()["path"], "rb").read()

    import app.store as store_mod

    reads = {"n": 0}
    real_open = store_mod._builtin_open

    class CountingOpen:
        def __call__(self, path, *args, **kwargs):
            fh = real_open(path, *args, **kwargs)
            mode = args[0] if args else kwargs.get("mode", "r")
            if path == r.json()["original_path"] and "b" in mode:
                reads["n"] += 1
            return fh

    monkeypatch.setattr(store_mod, "_builtin_open", CountingOpen())
    dec = env["client"].post(
        "/executors/decommission",
        json={"executor_id": "exec-a", "copy_byte_budget": 0},
    )
    assert dec.status_code == 200 and dec.json()["success"] is True
    # Single shard => recomputed (budget 0), and the original was opened once.
    assert dec.json()["recomputed_shard_id"] == 0
    assert reads["n"] == 1

    moved = dec.json()["moved_shards"][0]
    assert open(moved["path"], "rb").read() == wc_before
    body = env["client"].get("/jobs/job/word-count").json()
    assert body["word_counts"] == count_words(text.decode("utf-8"))


def test_large_streamed_input_keeps_memory_bounded_but_counts_correctly(env):
    # >5 MiB of many short words: the count dict grows only with the small
    # vocabulary, while no full-text buffer exists; assert end-to-end
    # correctness and byte-exact persistence.
    n_words = 1_500_000
    words = [f"w{i % 50}" for i in range(n_words)]
    payload = (" ".join(words)).encode("utf-8")
    assert len(payload) > 5 * 1024 * 1024
    r = _upload(env["client"], "big", "exec-b", payload)
    assert r.status_code == 201, r.text
    counts = json.load(open(r.json()["path"], encoding="utf-8"))
    assert counts == {f"w{i}": n_words // 50 for i in range(50)}
    # Original on disk is byte-exact.
    assert open(r.json()["original_path"], "rb").read() == payload


# ------------------------------------------------------------ HTTP-layer edge

def test_stream_endpoint_requires_multipart_content_type(env):
    r = env["client"].post(
        "/jobs/shards/stream",
        content=b"raw text",
        headers={"Content-Type": "text/plain"},
    )
    assert r.status_code == 400


def test_malformed_multipart_body_is_rejected_and_cleaned(env):
    r = env["client"].post(
        "/jobs/shards/stream",
        content=b"this is not a multipart body at all",
        headers={"Content-Type": "multipart/form-data; boundary=zzz"},
    )
    assert r.status_code == 400
    assert [f for f in _all_files(str(env["base"])) if ".tmp." in f] == []


def test_missing_text_part_and_missing_fields_are_400(env):
    boundary = "----b"
    body = (
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"job_id\"\r\n\r\nj\r\n"
        f"--{boundary}--\r\n"
    ).encode()
    r = env["client"].post(
        "/jobs/shards/stream",
        content=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    assert r.status_code == 400 and "text" in r.json()["detail"]

    body2 = (
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"text\"; "
        f"filename=\"a.txt\"\r\nContent-Type: text/plain\r\n\r\nhi\r\n"
        f"--{boundary}--\r\n"
    ).encode()
    r2 = env["client"].post(
        "/jobs/shards/stream",
        content=body2,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    assert r2.status_code == 400 and "job_id" in r2.json()["detail"]


def test_field_bytes_split_across_parser_chunks_still_decode(env, monkeypatch):
    # Force the multipart parser to receive 3-byte writes, so every form
    # field is reassembled from many on_part_data fragments before the
    # single decode at part end (late decoding keeps split UTF-8 valid).
    from python_multipart.multipart import MultipartParser as RealParser

    class TinyWriteParser(RealParser):
        def write(self, data):
            for i in range(0, len(data), 3):
                super().write(data[i : i + 3])

    import app.main as main_mod

    monkeypatch.setattr(main_mod, "MultipartParser", TinyWriteParser)
    boundary = "----split"
    body = (
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"job_id\"\r\n\r\n"
        "job-frag\r\n"
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"executor_id\"\r\n\r\n"
        "exec-a\r\n"
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"text\"; "
        "filename=\"a.txt\"\r\nContent-Type: text/plain\r\n\r\n"
        "ok 中文 ok\r\n"
        f"--{boundary}--\r\n"
    ).encode("utf-8")
    r = env["client"].post(
        "/jobs/shards/stream",
        content=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    assert r.status_code == 201, r.text
    assert r.json()["job_id"] == "job-frag"
    assert json.load(open(r.json()["path"], encoding="utf-8")) == {
        "ok": 2, "中文": 1,
    }


def test_openapi_schema_documents_the_upload_form(env):
    schema = env["client"].get("/openapi.json").json()
    spec = schema["paths"]["/jobs/shards/stream"]["post"]["requestBody"]
    props = spec["content"]["multipart/form-data"]["schema"]["properties"]
    assert set(props) == {"job_id", "shard_id", "executor_id", "text"}
    assert props["text"]["format"] == "binary"


def test_file_part_before_metadata_fields_is_rejected_and_cleaned(env):
    boundary = "----order"
    body = (
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"text\"; "
        "filename=\"a.txt\"\r\nContent-Type: text/plain\r\n\r\nhi\r\n"
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"job_id\"\r\n\r\nj\r\n"
        f"--{boundary}--\r\n"
    ).encode()
    r = env["client"].post(
        "/jobs/shards/stream",
        content=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    assert r.status_code == 400
    assert [f for f in _all_files(str(env["base"])) if ".tmp." in f] == []
    # No shard got registered.
    assert env["client"].get("/jobs/j/word-count").status_code == 404
