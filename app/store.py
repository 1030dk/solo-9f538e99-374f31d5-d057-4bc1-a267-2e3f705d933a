"""Core state machine, merge reader and executor decommission/handoff logic.

Design summary
--------------
A single JSON *manifest* is the authoritative registry of where each shard's
word-count file currently lives. Every mutation rewrites it atomically
(tmp file + ``os.replace``), so any reader either sees the old or the new
generation, never a torn file.

Handoff (decommission) moves each shard of the leaving executor to its peer:

* the largest shard may be *recomputed* from the original text (at most one
  recompute, as required by the drill); its bytes never count against the
  copy budget;
* every other shard is copied byte-for-byte; its size counts against the
  copy budget;
* the manifest entry is switched to the new path only after the destination
  file is durably in place;
* the old file is deleted after the manifest switch has been persisted.

A merge that races a handoff reads a snapshot first. If its source file has
already been removed, the merge looks up that shard's *current* manifest
entry and reads it there instead. Each shard therefore contributes exactly
once: the snapshot fixes *which* shards are merged, the fallback only
changes *where* a given shard is read from.
"""
from __future__ import annotations

import builtins
import codecs
import json
import os
import re
import threading
import time
from dataclasses import asdict, dataclass, field
from typing import BinaryIO, Optional

from .config import Settings, settings as default_settings

# Module-level alias so tests can monkeypatch file opening deterministically.
_builtin_open = builtins.open

_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")

STATE_ACTIVE = "ACTIVE"
STATE_DECOMMISSIONING = "DECOMMISSIONING"
STATE_DECOMMISSIONED = "DECOMMISSIONED"

# Streaming uploads cap a single whitespace-delimited word at 64 KiB of
# UTF-8 bytes. The JSON entry point keeps its original, unbounded behaviour.
MAX_WORD_BYTES = 64 * 1024
# Read chunk for streamed uploads / recompute. Working memory stays bounded
# by this size plus one pending (unfinished) word; it never grows with the
# total length of the text.
STREAM_CHUNK_SIZE = 64 * 1024


class StoreError(Exception):
    """Base error carrying an HTTP status code."""

    status_code = 400


class NotFoundError(StoreError):
    status_code = 404


class ConflictError(StoreError):
    status_code = 409


class InvalidTextError(StoreError):
    """Malformed request payload (bad UTF-8, word too long, ...)."""

    status_code = 400


class UploadError(StoreError):
    """Server-side failure while persisting an uploaded shard."""

    status_code = 500


class HandoffError(StoreError):
    status_code = 500


@dataclass
class Shard:
    job_id: str
    shard_id: int
    executor_id: str
    path: str
    original_path: str
    size_bytes: int

    def to_info(self) -> dict:
        return asdict(self)


@dataclass
class Executor:
    executor_id: str
    dir: str
    state: str = STATE_ACTIVE


@dataclass
class Manifest:
    shards: dict[str, dict[int, Shard]] = field(default_factory=dict)
    executors: dict[str, Executor] = field(default_factory=dict)
    next_shard: dict[str, int] = field(default_factory=dict)


def tokenize(text: str) -> list[str]:
    """Whitespace tokenizer, matching the drill's '按空白分词' rule."""
    return text.split()


def count_words(text: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for token in tokenize(text):
        counts[token] = counts.get(token, 0) + 1
    return counts


class StreamingTokenizer:
    """Whitespace tokenizer over a stream of UTF-8 byte chunks.

    The token stream is *identical* to ``b"".join(chunks).decode().split()``:

    * ``codecs.getincrementaldecoder("utf-8")("strict")`` reconstructs code
      points across chunks, so a multi-byte character split between two
      chunks is handled correctly and any malformed or truncated UTF-8
      raises :class:`UnicodeDecodeError`;
    * only the trailing, not-yet-delimited token (``_pending``) is carried
      between chunks, so retained text memory is bounded by one word plus
      one chunk instead of growing with the length of the input;
    * each decoded stretch is split with ``str.split`` (the same whitespace
      rule as :func:`tokenize`); the partial word at the end is re-attached
      to the front of the next stretch before splitting.

    When ``max_word_bytes`` is set, the UTF-8 size of every word is checked
    as it is completed and against the pending tail after each chunk, so a
    word longer than the limit is rejected even before it is finished.
    """

    def __init__(self, max_word_bytes: Optional[int] = MAX_WORD_BYTES) -> None:
        self._decoder = codecs.getincrementaldecoder("utf-8")("strict")
        self._pending = ""
        self._max_word_bytes = max_word_bytes

    def _check_word(self, word: str) -> None:
        if self._max_word_bytes is not None and len(word.encode("utf-8")) > self._max_word_bytes:
            raise InvalidTextError(
                f"word longer than {self._max_word_bytes} UTF-8 bytes; "
                "the streaming entry point caps words at "
                f"{self._max_word_bytes} bytes"
            )

    def feed(self, chunk: bytes) -> list[str]:
        text = self._decoder.decode(chunk)
        if not text:
            # Only a partial multi-byte sequence sits in the decoder.
            return []
        if self._pending:
            # Re-attach the partial word carried from the previous chunk;
            # whitespace inside text decides whether it stays glued.
            text = self._pending + text
            self._pending = ""
        if text[-1].isspace():
            tokens = text.split()
        else:
            pieces = text.split()
            # The stretch ends mid-word: keep its last piece for next time.
            self._pending = pieces[-1]
            tokens = pieces[:-1]
            self._check_word(self._pending)
        for token in tokens:
            self._check_word(token)
        return tokens

    def finish(self) -> list[str]:
        tail = self._decoder.decode(b"", final=True)
        text = (self._pending + tail) if self._pending else tail
        self._pending = ""
        tokens = text.split() if text else []
        for token in tokens:
            self._check_word(token)
        return tokens


def count_words_stream(
    stream: BinaryIO,
    max_word_bytes: Optional[int] = MAX_WORD_BYTES,
    chunk_size: int = STREAM_CHUNK_SIZE,
) -> dict[str, int]:
    """Count whitespace-delimited words scanning ``stream`` exactly once.

    The input is read in fixed-size chunks; no copy of the full text is
    ever materialized, so auxiliary working memory is bounded by one chunk
    plus the longest single word, independently of the input length. The
    only structure that grows with the vocabulary is the returned count
    dictionary itself.
    """
    tokenizer = StreamingTokenizer(max_word_bytes=max_word_bytes)
    counts: dict[str, int] = {}
    try:
        while True:
            chunk = stream.read(chunk_size)
            if not chunk:
                break
            for token in tokenizer.feed(chunk):
                counts[token] = counts.get(token, 0) + 1
        for token in tokenizer.finish():
            counts[token] = counts.get(token, 0) + 1
    except UnicodeDecodeError as exc:
        raise InvalidTextError(f"invalid UTF-8 input: {exc}") from exc
    return counts


def _validate_id(kind: str, value: str) -> None:
    if not _ID_RE.match(value):
        raise StoreError(f"invalid {kind}: {value!r} (allowed: letters, digits, _ . -)")


def _atomic_write_text(path: str, data: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    try:
        with _builtin_open(tmp, "w", encoding="utf-8") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        # Never leave a half-written temp file behind on failure/cancellation.
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


def _atomic_write_json(path: str, payload: dict) -> None:
    _atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))


def _copy_bytes(src: str, dst: str) -> int:
    """Copy a file across potentially different file systems, return size."""
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    tmp = f"{dst}.tmp.{os.getpid()}.{threading.get_ident()}"
    total = 0
    try:
        with _builtin_open(src, "rb") as inp, _builtin_open(tmp, "wb") as out:
            while True:
                chunk = inp.read(1024 * 1024)
                if not chunk:
                    break
                out.write(chunk)
                total += len(chunk)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, dst)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)
    return total


def _read_word_count(path: str) -> dict[str, int]:
    with _builtin_open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise HandoffError(f"corrupt word-count file: {path}")
    return {str(k): int(v) for k, v in data.items()}


def _fs_info(path: str) -> dict:
    st = os.stat(path)
    return {"path": path, "device": st.st_dev, "inode": st.st_ino}


class ShardUploadSession:
    """Chunk-driven lifecycle of one streamed shard upload.

    The owning :class:`Store` creates a session *before* any body byte is
    consumed; the HTTP layer then pushes every received chunk through
    :meth:`ingest` and finishes with :meth:`finish` (or :meth:`abort` on any
    failure / client disconnect).

    Single-pass invariant: each chunk is handed to both the original-text
    temp file and the :class:`StreamingTokenizer` exactly once; the full
    payload is never buffered. Auxiliary memory is therefore bounded by one
    chunk plus the longest single word, independently of input length, and
    apart from the original file and the generated word-count file the only
    transient disk footprint is one original-text temp file of the same size
    as the original itself - linear in stored data, never a second spooled
    copy of the request body.
    """

    def __init__(
        self,
        store: "Store",
        job_id: str,
        shard_id: int,
        executor_id: str,
        wc_path: str,
        original_path: str,
    ) -> None:
        self.store = store
        self.job_id = job_id
        self.shard_id = shard_id
        self.executor_id = executor_id
        self.wc_path = wc_path
        self.original_path = original_path
        self.original_tmp = (
            f"{original_path}.tmp.{os.getpid()}.{threading.get_ident()}.stream"
        )
        self._tokenizer = StreamingTokenizer(max_word_bytes=MAX_WORD_BYTES)
        self._counts: dict[str, int] = {}
        self._out = None
        self._finished = False
        self._aborted = False
        os.makedirs(os.path.dirname(original_path), exist_ok=True)
        self._out = _builtin_open(self.original_tmp, "wb")

    # ------------------------------------------------------------- lifecycle
    def ingest(self, chunk: bytes) -> None:
        """Process one body chunk: persist it and count its words once."""
        if self._aborted or self._finished:
            raise UploadError("upload session is no longer accepting data")
        try:
            assert self._out is not None
            self._out.write(chunk)
            try:
                tokens = self._tokenizer.feed(chunk)
            except UnicodeDecodeError as exc:
                raise InvalidTextError(f"invalid UTF-8 input: {exc}") from exc
            for token in tokens:
                self._counts[token] = self._counts.get(token, 0) + 1
        except OSError as exc:
            self.abort()
            raise UploadError(f"failed persisting upload: {exc}") from exc

    def finish(self) -> Shard:
        """Close inputs, write both files durably and register the shard."""
        if self._aborted:
            raise UploadError("upload session was aborted")
        if self._finished:
            raise UploadError("upload session already finished")
        try:
            assert self._out is not None
            try:
                tail_tokens = self._tokenizer.finish()
            except UnicodeDecodeError as exc:
                raise InvalidTextError(f"invalid UTF-8 input: {exc}") from exc
            for token in tail_tokens:
                self._counts[token] = self._counts.get(token, 0) + 1
            self._out.flush()
            os.fsync(self._out.fileno())
            self._out.close()
            self._out = None

            # Original text first (outside both executor trees), then the
            # per-shard word-count (shuffle) file.
            os.replace(self.original_tmp, self.original_path)
            try:
                _atomic_write_json(self.wc_path, self._counts)
            except OSError as exc:
                raise UploadError(
                    f"failed writing word-count file for shard {self.shard_id} "
                    f"of job {self.job_id!r}: {exc}"
                ) from exc

            # Both files are durable; only now register the shard. The
            # executor may have been decommissioned while the bytes were
            # flowing - that must surface as 409 and the attempt is rolled back.
            with self.store._lock:
                current = self.store._executor(self.executor_id)
                if current.state != STATE_ACTIVE:
                    raise ConflictError(
                        f"executor {self.executor_id!r} is {current.state}; "
                        "the upload finished during decommission and is not registered"
                    )
                bucket = self.store.manifest.shards.setdefault(self.job_id, {})
                if self.shard_id in bucket:
                    raise ConflictError(
                        f"shard {self.shard_id} of job {self.job_id!r} already exists"
                    )
                shard = Shard(
                    job_id=self.job_id,
                    shard_id=self.shard_id,
                    executor_id=self.executor_id,
                    path=self.wc_path,
                    original_path=self.original_path,
                    size_bytes=os.path.getsize(self.wc_path),
                )
                bucket[self.shard_id] = shard
                self.store._persist_locked()
            self._finished = True
            return shard
        except BaseException:
            self.abort()
            raise
        finally:
            with self.store._lock:
                self.store._inflight.discard((self.job_id, self.shard_id))

    def abort(self) -> None:
        """Discard every file of this attempt; never registers anything."""
        if self._aborted or self._finished:
            return
        self._aborted = True
        try:
            if self._out is not None:
                try:
                    self._out.close()
                except OSError:
                    pass
                self._out = None
        finally:
            # No manifest entry exists, so no reader can reach these paths.
            for path in (self.original_tmp, self.original_path, self.wc_path):
                self.store._safe_unlink(path)
            with self.store._lock:
                self.store._inflight.discard((self.job_id, self.shard_id))


class Store:
    def __init__(self, config: Optional[Settings] = None):
        self.cfg = config or default_settings
        self._lock = threading.RLock()
        self.manifest = Manifest()
        # (job_id, shard_id) of streaming uploads still in progress. It makes
        # two concurrent uploads of the same shard number fail fast (409)
        # instead of racing on the same destination paths.
        self._inflight: set[tuple[str, int]] = set()
        for exec_id, directory in self.cfg.executor_dirs.items():
            self.manifest.executors[exec_id] = Executor(exec_id, directory)
        self._ensure_dirs()
        self._load_manifest()

    # ------------------------------------------------------------------ setup
    def _ensure_dirs(self) -> None:
        for directory in [*self.cfg.executor_dirs.values(), self.cfg.originals_dir]:
            os.makedirs(directory, exist_ok=True)
        os.makedirs(os.path.dirname(self.cfg.manifest_path), exist_ok=True)

    def _load_manifest(self) -> None:
        if not os.path.exists(self.cfg.manifest_path):
            self._persist_locked()
            return
        with _builtin_open(self.cfg.manifest_path, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
        for exec_id, ex in raw.get("executors", {}).items():
            if exec_id in self.manifest.executors:
                self.manifest.executors[exec_id].state = ex.get(
                    "state", STATE_ACTIVE
                )
        for job_id, shards in raw.get("shards", {}).items():
            bucket: dict[int, Shard] = {}
            for key, val in shards.items():
                bucket[int(key)] = Shard(**val)
            self.manifest.shards[job_id] = bucket
        self.manifest.next_shard = {
            k: int(v) for k, v in raw.get("next_shard", {}).items()
        }
        # Crash recovery: a half-finished handoff leaves the source intact,
        # so every executor is usable again after a process restart.
        for executor in self.manifest.executors.values():
            if executor.state == STATE_DECOMMISSIONING:
                executor.state = STATE_ACTIVE

    def _persist_locked(self) -> None:
        payload = {
            "executors": {
                eid: {"executor_id": e.executor_id, "dir": e.dir, "state": e.state}
                for eid, e in self.manifest.executors.items()
            },
            "shards": {
                job: {str(sid): asdict(sh) for sid, sh in bucket.items()}
                for job, bucket in self.manifest.shards.items()
            },
            "next_shard": dict(self.manifest.next_shard),
        }
        _atomic_write_json(self.cfg.manifest_path, payload)

    # ---------------------------------------------------------------- helpers
    def _executor(self, exec_id: str) -> Executor:
        executor = self.manifest.executors.get(exec_id)
        if executor is None:
            raise NotFoundError(
                f"unknown executor {exec_id!r}; known: {sorted(self.manifest.executors)}"
            )
        return executor

    def _shard_paths(self, job_id: str, shard_id: int, executor: Executor) -> tuple[str, str]:
        job_dir = os.path.join(executor.dir, job_id)
        wc_path = os.path.join(job_dir, f"shard-{shard_id}.wc.json")
        original_path = os.path.join(
            self.cfg.originals_dir, job_id, f"shard-{shard_id}.txt"
        )
        return wc_path, original_path

    def _snapshot_job_locked(self, job_id: str) -> list[Shard]:
        bucket = self.manifest.shards.get(job_id)
        if not bucket:
            raise NotFoundError(f"job {job_id!r} has no shards")
        return [bucket[sid] for sid in sorted(bucket)]

    # ---------------------------------------------------------------- submit
    def submit_shard(
        self,
        job_id: str,
        shard_id: Optional[int],
        executor_id: str,
        text: str,
    ) -> Shard:
        _validate_id("job_id", job_id)
        _validate_id("executor_id", executor_id)
        with self._lock:
            executor = self._executor(executor_id)
            if executor.state != STATE_ACTIVE:
                raise ConflictError(
                    f"executor {executor_id!r} is {executor.state}; "
                    "submissions are only accepted by ACTIVE executors"
                )
            bucket = self.manifest.shards.setdefault(job_id, {})
            if shard_id is None:
                shard_id = self.manifest.next_shard.get(job_id, 0)
                self.manifest.next_shard[job_id] = shard_id + 1
            else:
                if shard_id in bucket:
                    raise ConflictError(
                        f"shard {shard_id} of job {job_id!r} already exists"
                    )
                self.manifest.next_shard[job_id] = max(
                    self.manifest.next_shard.get(job_id, 0), shard_id + 1
                )
            wc_path, original_path = self._shard_paths(job_id, shard_id, executor)
            counts = count_words(text)
            # Original text first, outside any executor directory.
            _atomic_write_text(original_path, text)
            # Then the per-shard word-count (shuffle) file in the executor dir.
            _atomic_write_json(wc_path, counts)
            size = os.path.getsize(wc_path)
            shard = Shard(
                job_id=job_id,
                shard_id=shard_id,
                executor_id=executor_id,
                path=wc_path,
                original_path=original_path,
                size_bytes=size,
            )
            bucket[shard_id] = shard
            self._persist_locked()
            return shard

    # ----------------------------------------------------- streaming submit
    def begin_stream_upload(
        self,
        job_id: str,
        shard_id: Optional[int],
        executor_id: str,
    ) -> "ShardUploadSession":
        """Reserve shard number + destination paths for a streamed upload.

        Validation and reservation happen before any request body byte is
        read, so an invalid job/executor or a duplicate shard number is
        rejected without touching the body. The session is the sole owner
        of its destination paths until :meth:`ShardUploadSession.finish`
        registers the shard (or :meth:`ShardUploadSession.abort` cleans up).
        """
        _validate_id("job_id", job_id)
        _validate_id("executor_id", executor_id)
        with self._lock:
            executor = self._executor(executor_id)
            if executor.state != STATE_ACTIVE:
                raise ConflictError(
                    f"executor {executor_id!r} is {executor.state}; "
                    "submissions are only accepted by ACTIVE executors"
                )
            bucket = self.manifest.shards.setdefault(job_id, {})
            if shard_id is None:
                shard_id = self.manifest.next_shard.get(job_id, 0)
                self.manifest.next_shard[job_id] = shard_id + 1
            else:
                if shard_id in bucket:
                    raise ConflictError(
                        f"shard {shard_id} of job {job_id!r} already exists"
                    )
                self.manifest.next_shard[job_id] = max(
                    self.manifest.next_shard.get(job_id, 0), shard_id + 1
                )
            key = (job_id, shard_id)
            if key in self._inflight:
                raise ConflictError(
                    f"shard {shard_id} of job {job_id!r} is already being uploaded"
                )
            self._inflight.add(key)
            wc_path, original_path = self._shard_paths(job_id, shard_id, executor)

        # Sweep leftovers of an earlier failed attempt so the retry is clean;
        # an unregistered shard has no reader referencing these paths.
        self._safe_unlink(wc_path)
        self._safe_unlink(original_path)
        try:
            return ShardUploadSession(
                store=self,
                job_id=job_id,
                shard_id=shard_id,
                executor_id=executor_id,
                wc_path=wc_path,
                original_path=original_path,
            )
        except OSError as exc:
            with self._lock:
                self._inflight.discard((job_id, shard_id))
            raise UploadError(f"failed to open upload destination: {exc}") from exc

    def submit_shard_stream(
        self,
        job_id: str,
        shard_id: Optional[int],
        executor_id: str,
        stream: BinaryIO,
    ) -> Shard:
        """Convenience wrapper: ingest a whole binary stream as one shard.

        Same single-pass, bounded-memory and rollback guarantees as driving a
        :class:`ShardUploadSession` chunk by chunk; used by the store-level
        tests and any file-like caller.
        """
        session = self.begin_stream_upload(job_id, shard_id, executor_id)
        try:
            while True:
                try:
                    chunk = stream.read(STREAM_CHUNK_SIZE)
                except OSError as exc:  # broken/aborted upload stream
                    session.abort()
                    raise InvalidTextError(f"broken upload stream: {exc}") from exc
                if not chunk:
                    break
                session.ingest(chunk)
            return session.finish()
        except BaseException:
            session.abort()
            raise

    # ----------------------------------------------------------------- merge
    def merge_word_counts(self, job_id: str) -> tuple[dict[str, int], list[Shard]]:
        """Read and merge every shard's word-count file, exactly once each.

        Snapshots the shard list under the lock, then performs file IO
        without holding it so a concurrent handoff is not blocked. If a
        shard's file was deleted between snapshot and open, the current
        manifest location of *that same shard* is used instead.
        """
        with self._lock:
            snapshot = self._snapshot_job_locked(job_id)
        merged: dict[str, int] = {}
        detail: list[Shard] = []
        for shard in snapshot:
            counts, located = self._read_one_with_fallback(shard)
            for word, n in counts.items():
                merged[word] = merged.get(word, 0) + n
            detail.append(located)
        return merged, detail

    def _read_one_with_fallback(self, shard: Shard) -> tuple[dict[str, int], Shard]:
        last_error: Optional[Exception] = None
        current = shard
        for _ in range(3):
            path = current.path
            if self.cfg.merge_read_delay:
                time.sleep(self.cfg.merge_read_delay)
            try:
                return _read_word_count(path), current
            except FileNotFoundError as exc:
                last_error = exc
                # The handoff may have moved this shard; look it up again.
                with self._lock:
                    bucket = self.manifest.shards.get(shard.job_id, {})
                    refreshed = bucket.get(shard.shard_id)
                    if refreshed is None or refreshed.path == path:
                        # Nothing better to try (or shard genuinely gone).
                        break
                    current = refreshed
            except json.JSONDecodeError as exc:
                raise HandoffError(f"unreadable word-count file {path}: {exc}") from exc
        raise HandoffError(
            f"word-count file for shard {shard.shard_id} of job "
            f"{shard.job_id!r} disappeared: {last_error}"
        )

    # ---------------------------------------------------------- decommission
    def _plan_handoff_locked(
        self, source: Executor
    ) -> tuple[list[Shard], Optional[Shard], int, int]:
        """Return (to_copy, recompute_target, copy_cost, total_intermediate_bytes)."""
        owned: list[Shard] = []
        for bucket in self.manifest.shards.values():
            owned.extend(s for s in bucket.values() if s.executor_id == source.executor_id)
        owned.sort(key=lambda s: s.shard_id)
        total = sum(s.size_bytes for s in owned)
        # Recompute at most one shard: pick the largest so the copy cost is
        # minimized, giving the handoff the best chance to fit the budget.
        recompute = max(owned, key=lambda s: s.size_bytes) if owned else None
        to_copy = [s for s in owned if s is not recompute]
        copy_cost = sum(s.size_bytes for s in to_copy)
        return to_copy, recompute, copy_cost, total

    def decommission(
        self, executor_id: str, budget: int
    ) -> dict:
        _validate_id("executor_id", executor_id)
        with self._lock:
            source = self._executor(executor_id)
            if source.state == STATE_DECOMMISSIONED:
                raise ConflictError(f"executor {executor_id!r} is already decommissioned")
            if source.state == STATE_DECOMMISSIONING:
                raise ConflictError(f"executor {executor_id!r} is already being decommissioned")
            peer_ids = [eid for eid in self.manifest.executors if eid != executor_id]
            if not peer_ids:
                raise ConflictError("no peer executor available for handoff")
            peer = self.manifest.executors[peer_ids[0]]
            if peer.state != STATE_ACTIVE:
                raise ConflictError(
                    f"peer executor {peer.executor_id!r} is {peer.state}; cannot receive shards"
                )
            to_copy, recompute, copy_cost, total = self._plan_handoff_locked(source)
            # Budget is a hard ceiling: over-budget requests fail before any
            # byte is copied, leaving every shard at its original location.
            if copy_cost > budget:
                return {
                    "success": False,
                    "reason": (
                        f"copy need {copy_cost}B exceeds budget {budget}B "
                        f"(recomputing shard {recompute.shard_id if recompute else '-'} "
                        "from original text is already factored in)"
                    ),
                    "copied_bytes": 0,
                    "copied_shard_ids": [],
                    "recomputed_shard_id": None,
                    "planned_total_bytes": total,
                    "moved": [],
                    "peer_executor_id": peer.executor_id,
                }
            source.state = STATE_DECOMMISSIONING
            self._persist_locked()

        staged: list[tuple[Shard, str, str]] = []  # (shard, old_path, new_path)
        moved: list[Shard] = []
        copied_bytes = 0
        copied_ids: list[int] = []
        recomputed_id: Optional[int] = None
        try:
            # Phase 1 - stage ALL destination files while the manifest still
            # points at the originals. No source file is touched here, so a
            # failure at any point leaves the live configuration unchanged.
            for shard in to_copy:
                dst, _ = self._shard_paths(shard.job_id, shard.shard_id, peer)
                if os.path.abspath(dst) == os.path.abspath(shard.path):
                    raise HandoffError("source and destination path collide")
                try:
                    n = _copy_bytes(shard.path, dst)
                except OSError as exc:
                    raise HandoffError(
                        f"failed copying shard {shard.shard_id} of job "
                        f"{shard.job_id!r}: {exc}"
                    ) from exc
                if self.cfg.handoff_step_delay:
                    time.sleep(self.cfg.handoff_step_delay)
                staged.append((shard, shard.path, dst))
                copied_bytes += n
                copied_ids.append(shard.shard_id)

            # At most one shard is recomputed from the original text.
            if recompute is not None:
                if not os.path.exists(recompute.original_path):
                    raise HandoffError(
                        f"original text missing for recompute: {recompute.original_path}"
                    )
                try:
                    # Single streaming pass over the original: counts are
                    # built in fixed-size chunks, so recompute working memory
                    # does not grow with the shard size. No word-length limit
                    # is enforced here: the JSON entry point's words are
                    # unbounded and the output must stay identical.
                    with _builtin_open(recompute.original_path, "rb") as src:
                        counts = count_words_stream(src, max_word_bytes=None)
                    dst, _ = self._shard_paths(
                        recompute.job_id, recompute.shard_id, peer
                    )
                    _atomic_write_json(dst, counts)
                except OSError as exc:
                    raise HandoffError(
                        f"failed recomputing shard {recompute.shard_id} of job "
                        f"{recompute.job_id!r}: {exc}"
                    ) from exc
                if self.cfg.handoff_step_delay:
                    time.sleep(self.cfg.handoff_step_delay)
                staged.append((recompute, recompute.path, dst))
                recomputed_id = recompute.shard_id

            # Phase 2 - every destination file is in place; switch all
            # manifest entries atomically (one persisted manifest revision).
            with self._lock:
                for shard, old_path, dst in staged:
                    shard.executor_id = peer.executor_id
                    shard.path = dst
                    shard.size_bytes = os.path.getsize(dst)
                    self.manifest.shards[shard.job_id][shard.shard_id] = shard
                    moved.append(shard)
                source.state = STATE_DECOMMISSIONED
                self._persist_locked()

            # Phase 3 - only now are the old files removed. A racing merge
            # that snapshotted earlier either still finds the old file (it
            # cannot be deleted before phase 2) or follows the new manifest
            # entry to the staged destination; both contain identical counts.
            for _, old_path, _ in staged:
                self._safe_unlink(old_path)
            self._clear_source_dir(source.dir)
        except HandoffError:
            self._rollback(source, [dst for _, _, dst in staged])
            raise
        except Exception as exc:
            self._rollback(source, [dst for _, _, dst in staged])
            raise HandoffError(f"handoff failed: {exc}") from exc

        return {
            "success": True,
            "reason": None,
            "copied_bytes": copied_bytes,
            "copied_shard_ids": sorted(copied_ids),
            "recomputed_shard_id": recomputed_id,
            "planned_total_bytes": total,
            "moved": moved,
            "peer_executor_id": peer.executor_id,
        }

    @staticmethod
    def _safe_unlink(path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass

    def _clear_source_dir(self, directory: str) -> None:
        """Remove leftover files/job sub-directories of a decommissioned executor."""
        for root, dirs, files in os.walk(directory, topdown=False):
            for name in files:
                self._safe_unlink(os.path.join(root, name))
            for name in dirs:
                full = os.path.join(root, name)
                try:
                    os.rmdir(full)
                except OSError:
                    pass

    def _rollback(self, source: Executor, staged_dsts: list[str]) -> None:
        """Remove staged destination files; manifest entries were never changed."""
        for dst in staged_dsts:
            self._safe_unlink(dst)
        with self._lock:
            source.state = STATE_ACTIVE
            self._persist_locked()

    # ------------------------------------------------------------------ views
    def executor_status(self) -> list[Executor]:
        return list(self.manifest.executors.values())

    def shards_of(self, executor_id: str) -> list[Shard]:
        executor = self._executor(executor_id)
        out: list[Shard] = []
        for bucket in self.manifest.shards.values():
            out.extend(s for s in bucket.values() if s.executor_id == executor.executor_id)
        return sorted(out, key=lambda s: (s.job_id, s.shard_id))

    def filesystem_info(self) -> dict:
        return {
            "originals_dir": _fs_info(self.cfg.originals_dir),
            "executors": {
                eid: _fs_info(ex.dir) for eid, ex in self.manifest.executors.items()
            },
            "note": "different 'device' values mean different mounted file systems",
        }

    def reset(self) -> None:
        """Test-only: wipe data and return to the empty initial state."""
        with self._lock:
            for directory in list(self.cfg.executor_dirs.values()) + [
                self.cfg.originals_dir
            ]:
                self._clear_source_dir(directory)
            self.manifest.shards.clear()
            self.manifest.next_shard.clear()
            self._inflight.clear()
            for executor in self.manifest.executors.values():
                executor.state = STATE_ACTIVE
            self._persist_locked()
