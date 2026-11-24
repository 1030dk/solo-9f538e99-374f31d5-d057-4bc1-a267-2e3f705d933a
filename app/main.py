"""FastAPI application for the local shuffle-handoff drill.

Endpoints
---------
POST /jobs/shards                 submit one text shard for one executor (JSON)
POST /jobs/shards/stream          submit one shard as a streamed UTF-8 upload
GET  /jobs/{job_id}/word-count    merge per-shard word-count files
POST /executors/decommission      hand a leaving executor's shards to its peer
GET  /executors                   executor states and owned shards
GET  /filesystems                 prove the executor dirs are on different FS
POST /admin/reset                 test-only reset
"""
from __future__ import annotations

import os

from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from python_multipart.multipart import MultipartParser, MultipartParseError

from .schemas import (
    DecommissionRequest,
    DecommissionResponse,
    ExecutorStatus,
    FilesystemInfo,
    ShardInfo,
    ShardSubmit,
    WordCountResponse,
)
from .store import (
    InvalidTextError,
    Store,
    StoreError,
)


def _multipart_boundary(content_type: str) -> bytes:
    """Extract the multipart boundary token from a Content-Type header."""
    for part in content_type.split(";")[1:]:
        key, _, value = part.strip().partition("=")
        if key.lower() == "boundary" and value:
            boundary = value.strip().strip('"')
            if boundary:
                return boundary.encode("latin-1")
    raise StoreError("Content-Type is missing a multipart boundary parameter")


def _parse_content_disposition(header: str) -> tuple[str, dict[str, str]]:
    """Parse a form-data Content-Disposition header into (name, params)."""
    pieces = [p.strip() for p in header.split(";") if p.strip()]
    params: dict[str, str] = {}
    for piece in pieces[1:]:
        key, _, value = piece.partition("=")
        if value:
            params[key.lower()] = value.strip().strip('"')
    return params.get("name", ""), params


def create_app(store: Store | None = None) -> FastAPI:
    # The default store is built on startup (not import time) so importing
    # the module does not require the container's /data directories to exist.
    @asynccontextmanager
    async def lifespan(_: FastAPI):
        if app.state.store is None:
            app.state.store = Store()
        yield

    app = FastAPI(
        title="Shuffle Handoff Drill",
        version="1.0.0",
        description=(
            "Local MapReduce-style executor decommission drill: submit text "
            "shards, merge per-shard word counts, and hand shuffle files "
            "between executors mounted on different file systems."
        ),
        lifespan=lifespan,
    )
    app.state.store = store

    @app.exception_handler(StoreError)
    async def _store_error_handler(_: Request, exc: StoreError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": type(exc).__name__, "detail": str(exc)},
        )

    @app.post("/jobs/shards", response_model=ShardInfo, status_code=201)
    def submit_shard(payload: ShardSubmit) -> ShardInfo:
        shard = app.state.store.submit_shard(
            job_id=payload.job_id,
            shard_id=payload.shard_id,
            executor_id=payload.executor_id,
            text=payload.text,
        )
        return ShardInfo(**shard.to_info())

    @app.post(
        "/jobs/shards/stream",
        response_model=ShardInfo,
        status_code=201,
        summary="Stream-upload one UTF-8 text shard (whitespace tokenizer)",
        openapi_extra={
            # Explicit schema so /docs renders a fillable form even though
            # the handler parses the multipart body itself (streaming).
            "requestBody": {
                "required": True,
                "content": {
                    "multipart/form-data": {
                        "schema": {
                            "type": "object",
                            "required": ["job_id", "executor_id", "text"],
                            "properties": {
                                "job_id": {
                                    "type": "string",
                                    "description": "Job id; letters, digits, _ . -",
                                },
                                "shard_id": {
                                    "type": "integer",
                                    "minimum": 0,
                                    "description": (
                                        "Shard number; omit or leave empty to "
                                        "auto-assign."
                                    ),
                                },
                                "executor_id": {
                                    "type": "string",
                                    "description": "Owning executor, e.g. exec-a",
                                },
                                "text": {
                                    "type": "string",
                                    "format": "binary",
                                    "description": (
                                        "Raw UTF-8 text shard; whitespace is the "
                                        "tokenizer; words are capped at 64 KiB."
                                    ),
                                },
                            },
                        }
                    }
                },
            }
        },
    )
    async def submit_shard_stream(request: Request) -> ShardInfo:
        """Multipart/form-data upload consumed straight from the socket.

        The body is parsed with the low-level streaming multipart parser and
        each file-part chunk is pushed into a store upload session as it
        arrives, so the full body is never spooled to disk or assembled in
        memory: the only transient disk footprint is the store's own
        original-text temp file. Form fields: ``job_id``, ``shard_id``
        (optional), ``executor_id`` and the ``text`` file part.
        """
        content_type = request.headers.get("content-type", "")
        if not content_type.lower().startswith("multipart/form-data"):
            raise StoreError(
                "streaming upload requires multipart/form-data with a 'text' file part"
            )
        boundary = _multipart_boundary(content_type)

        fields: dict[str, str] = {}
        # Form parts are small; their bytes are accumulated and decoded once
        # at part end, so a multi-byte character split between parser chunks
        # cannot trigger a spurious UnicodeDecodeError.
        field_buf: dict[str, list[bytes]] = {}
        state = {"part": None, "header_name": b"", "header_value": b"",
                 "file_seen": False}
        session = None

        def on_part_begin() -> None:
            state["part"] = {"headers": [], "name": None, "filename": None}
            state["header_name"] = b""
            state["header_value"] = b""

        def on_header_field(data, start, end) -> None:
            state["header_name"] += data[start:end]

        def on_header_value(data, start, end) -> None:
            state["header_value"] += data[start:end]

        def on_header_end() -> None:
            state["part"]["headers"].append(
                (state["header_name"].lower(), state["header_value"].strip())
            )
            state["header_name"] = b""
            state["header_value"] = b""

        def on_headers_finished() -> None:
            disposition = b""
            for name, value in state["part"]["headers"]:
                if name == b"content-disposition":
                    disposition = value
                    break
            name, params = _parse_content_disposition(disposition.decode("latin-1"))
            state["part"]["name"] = name
            state["part"]["filename"] = params.get("filename")
            if name == "text":
                state["file_seen"] = True

        def on_part_data(data, start, end) -> None:
            nonlocal session
            chunk = data[start:end]
            name = state["part"]["name"]
            if name == "text":
                # Streaming requires the metadata fields up front: the
                # session reserves shard number/paths before any file byte
                # is processed (curl and /docs send fields in this order).
                if not fields.get("job_id") or not fields.get("executor_id"):
                    raise StoreError(
                        "form fields 'job_id', 'executor_id' (and optional "
                        "'shard_id') must be sent before the 'text' file part"
                    )
                if session is None:
                    session = _open_session(fields)
                session.ingest(chunk)
            elif name in ("job_id", "shard_id", "executor_id"):
                field_buf.setdefault(name, []).append(chunk)
            # Unknown parts are ignored (their bytes still flow through once).

        def on_part_end() -> None:
            name = state["part"]["name"] if state["part"] else None
            if name in field_buf:
                try:
                    fields[name] = b"".join(field_buf.pop(name)).decode("utf-8")
                except UnicodeDecodeError as exc:
                    raise InvalidTextError(
                        f"form field {name!r} is not valid UTF-8: {exc}"
                    ) from exc
            state["part"] = None

        callbacks = {
            "on_part_begin": on_part_begin,
            "on_header_field": on_header_field,
            "on_header_value": on_header_value,
            "on_header_end": on_header_end,
            "on_headers_finished": on_headers_finished,
            "on_part_data": on_part_data,
            "on_part_end": on_part_end,
        }
        parser = MultipartParser(boundary, callbacks=callbacks)

        try:
            async for chunk in request.stream():
                if not chunk:
                    continue
                try:
                    parser.write(chunk)
                except MultipartParseError as exc:
                    raise InvalidTextError(f"malformed multipart body: {exc}") from exc
            try:
                parser.finalize()
            except MultipartParseError as exc:
                raise InvalidTextError(f"malformed multipart body: {exc}") from exc

            if not state["file_seen"]:
                raise StoreError("multipart body is missing the 'text' file part")
            for required in ("job_id", "executor_id"):
                if not fields.get(required):
                    raise StoreError(f"missing required form field {required!r}")
            if session is None:
                # An empty file part still creates a session so an empty
                # shard is a valid upload.
                session = _open_session(fields)
            shard = session.finish()
            return ShardInfo(**shard.to_info())
        except BaseException:
            if session is not None:
                session.abort()
            raise

    def _open_session(fields: dict[str, str]):
        raw_shard = fields.get("shard_id")
        if raw_shard is None or raw_shard == "":
            parsed_shard: Optional[int] = None
        else:
            try:
                parsed_shard = int(raw_shard)
            except ValueError as exc:
                raise StoreError(
                    f"invalid shard_id {raw_shard!r}: expected an integer"
                ) from exc
            if parsed_shard < 0:
                raise StoreError(f"invalid shard_id {raw_shard!r}: must be >= 0")
        return app.state.store.begin_stream_upload(
            job_id=fields["job_id"],
            shard_id=parsed_shard,
            executor_id=fields["executor_id"],
        )

    @app.get("/jobs/{job_id}/word-count", response_model=WordCountResponse)
    def merge_word_counts(job_id: str) -> WordCountResponse:
        counts, detail = app.state.store.merge_word_counts(job_id)
        return WordCountResponse(
            job_id=job_id,
            word_counts=dict(sorted(counts.items())),
            shards_merged=len(detail),
            shard_detail=[ShardInfo(**s.to_info()) for s in detail],
        )

    @app.post("/executors/decommission", response_model=DecommissionResponse)
    def decommission(payload: DecommissionRequest) -> DecommissionResponse:
        result = app.state.store.decommission(
            executor_id=payload.executor_id,
            budget=payload.copy_byte_budget,
        )
        return DecommissionResponse(
            executor_id=payload.executor_id,
            peer_executor_id=result["peer_executor_id"],
            success=result["success"],
            reason=result["reason"],
            copied_bytes=result["copied_bytes"],
            copied_shard_ids=result["copied_shard_ids"],
            recomputed_shard_id=result["recomputed_shard_id"],
            planned_total_bytes=result["planned_total_bytes"],
            moved_shards=[ShardInfo(**s.to_info()) for s in result["moved"]],
        )

    @app.get("/executors", response_model=list[ExecutorStatus])
    def list_executors() -> list[ExecutorStatus]:
        out: list[ExecutorStatus] = []
        for executor in app.state.store.executor_status():
            out.append(
                ExecutorStatus(
                    executor_id=executor.executor_id,
                    state=executor.state,
                    dir=executor.dir,
                    device=os.stat(executor.dir).st_dev,
                    shards=[
                        ShardInfo(**s.to_info())
                        for s in app.state.store.shards_of(executor.executor_id)
                    ],
                )
            )
        return out

    @app.get("/filesystems", response_model=FilesystemInfo)
    def filesystems() -> FilesystemInfo:
        return FilesystemInfo(**app.state.store.filesystem_info())

    @app.post("/admin/reset", status_code=204)
    def reset() -> None:
        app.state.store.reset()

    return app


app = create_app()
