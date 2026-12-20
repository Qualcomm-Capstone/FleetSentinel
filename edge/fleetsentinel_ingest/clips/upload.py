from __future__ import annotations

import http.client
import json
import logging
import random
import socket
import ssl
import threading
import time
from pathlib import Path
from urllib.parse import quote, urlsplit

from fleetsentinel_ingest.agent.worker import BackgroundWorker

from .upload_store import Upload, UploadStore

LOG = logging.getLogger(__name__)
PART_BYTES = 16 * 1024 * 1024
RATE_BYTES = 4 * 1024 * 1024


class UploadYielded(Exception):
    """라이브 송출 때문에 중단된 조각은 나중에 다시 보낼 수 있다."""


class HttpFailure(Exception):
    def __init__(self, status):
        self.status = status
        # 예외에 서명된 URL이나 서버 응답 본문을 남기지 않는다.
        super().__init__(f"HTTP {status}")


class ObjectTransport:
    """서명된 URL에는 차량 인증서를 보내지 않는다."""

    def __init__(self, *, object_ca=None, monotonic=time.monotonic, sleep=None, rate_bytes=RATE_BYTES):
        if type(rate_bytes) is not int or rate_bytes <= 0:
            raise ValueError("object upload rate must be positive integer bytes/second")
        self.rate_bytes = rate_bytes
        self.object_tls = ssl.create_default_context()
        if object_ca is not None:
            self.object_tls.load_verify_locations(cafile=str(object_ca))
        self._interrupted = threading.Event()
        self.monotonic, self.sleep = monotonic, sleep or self._interrupted.wait
        self._active, self._lock = None, threading.Lock()
        self.live_priority = threading.Event()
        self._shutdown = False

    def set_live_priority(self, active):
        """라이브 송출이 시작되면 전송 중인 파일 조각부터 중단해 차량 업링크를 확보한다."""
        was_active = self.live_priority.is_set()
        self.live_priority.set() if active else self.live_priority.clear()
        if active and not was_active:
            self._interrupt()
        elif not active and not self._shutdown:
            self._interrupted.clear()

    @staticmethod
    def validate_url(url):
        parsed = urlsplit(url)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.fragment
        ):
            raise ValueError("upload requires an HTTPS URL without credentials or fragments")
        return parsed

    def _connection(self, url, context, timeout):
        parsed = self.validate_url(url)
        connection = http.client.HTTPSConnection(
            parsed.hostname, parsed.port or 443, timeout=timeout, context=context
        )
        with self._lock:
            self._check_interrupted()
            self._active = connection
        target = parsed.path or "/"
        if parsed.query:
            target += "?" + parsed.query
        return connection, target

    def _release(self, connection):
        with self._lock:
            if self._active is connection:
                self._active = None
        connection.close()

    def put(self, url, data):
        self._check_interrupted()
        connection, target = self._connection(url, self.object_tls, 120)
        try:
            connection.putrequest("PUT", target)
            connection.putheader("Content-Length", str(len(data)))
            connection.putheader("Content-Type", "application/octet-stream")
            connection.endheaders()
            started = self.monotonic()
            for offset in range(0, len(data), 64 * 1024):
                self._check_interrupted()
                chunk = data[offset : offset + 64 * 1024]

                delay = started + (offset + len(chunk)) / self.rate_bytes - self.monotonic()
                if delay > 0:
                    self.sleep(delay)
                self._check_interrupted()
                connection.send(chunk)
            response = connection.getresponse()
            if not 200 <= response.status < 300:
                raise HttpFailure(response.status)
            etag = response.getheader("ETag")
            if not etag:
                raise ValueError("object storage did not return ETag")
            return etag
        finally:
            self._release(connection)

    def _check_interrupted(self):
        if self._shutdown or self.live_priority.is_set():
            raise UploadYielded()

    def close(self):
        self._shutdown = True
        self._interrupt()

    def _interrupt(self):
        self._interrupted.set()
        with self._lock:
            connection = self._active
            if connection is not None:
                if connection.sock is not None:
                    try:
                        connection.sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                connection.close()


def build_manifest(file):
    keys = (
        "t_start_us",
        "t_end_us",
        "size_bytes",
        "sha256",
        "scene_id",
        "sensor_channels",
        "sample_count",
        "calibration",
    )
    manifest = {key: file[key] for key in keys}
    # 이미 직렬화된 보정값은 이중 인코딩하지 않는다.
    manifest["calibration"] = {
        key: (
            value
            if isinstance(value, str)
            else json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
        )
        for key, value in manifest["calibration"].items()
    }
    manifest.update(request_id=file["id"], part_size_bytes=PART_BYTES)
    return manifest


class ClipUploader(BackgroundWorker):
    """한 번에 파일 하나의 업로드를 진행한다. 조각 전송이 끝난 뒤에도 서버의 완료 응답까지 원본을 보호한다."""

    def __init__(self, store, raw_store, transport, *, clock_us=None, jitter=random.random):
        self.store, self.raw_store, self.transport = store, raw_store, transport
        self.clock_us = clock_us or (lambda: time.time_ns() // 1000)
        self.jitter = jitter
        super().__init__("clip-upload", timeout=20)
        self._step_lock = threading.Lock()
        self.uploads = UploadStore(store)

    def status_for_file(self, file_id):
        return self.uploads.status(file_id)

    def diagnostics(self):
        return self.uploads.counts()

    def retry_failed(self):
        with self._step_lock:
            return self.uploads.retry_failed()

    @staticmethod
    def _validate_view(local: Upload, view: dict) -> None:
        if view.get("state") not in (
            "CREATING",
            "UPLOADING",
            "VERIFYING",
            "STORED",
            "COMPLETED",
            "ABORTING",
            "ABORTED",
            "FAILED",
        ):
            raise ValueError("unknown server upload state")
        if (
            view.get("size_bytes") != local.manifest["size_bytes"]
            or view.get("sha256") != local.manifest["sha256"]
            or view.get("part_size_bytes") != PART_BYTES
            or not view.get("id")
        ):
            raise ValueError("server receipt does not match durable manifest")
        if local.job and view["id"] != local.job["id"]:
            raise ValueError("server upload identity changed")
        if view["state"] == "UPLOADING" and (
            not isinstance(view.get("upload_id"), str) or not view["upload_id"]
        ):
            raise ValueError("uploading job requires a multipart generation")

    def _accept_view(self, file_id, local: Upload, view: dict, *, reset_attempts=True):
        self._validate_view(local, view)

        if local.job and view.get("upload_id") != local.job.get("upload_id"):
            # 같은 작업이라도 멀티파트 업로드 ID가 바뀌면 이전 ETag는 무효다.
            local.parts.clear()

        local.job = view
        local.transition(
            view["state"],
            attempts=0 if reset_attempts else local.attempts,
            error=view.get("error"),
            next_retry_us=0,
        )

        # 수신증 저장과 파일 보호 해제는 반드시 함께 커밋한다.
        with self.store.atomic():
            self.raw_store.bind_upload(file_id, view["id"])
            if view["state"] == "COMPLETED":
                self.raw_store.complete_file(file_id, view)
            elif view["state"] in ("CREATING", "VERIFYING", "STORED", "ABORTING"):
                local.next_retry_us = self.clock_us() + 1000000
            self.uploads.save(file_id, local)

    def _live_active(self):
        priority = getattr(self.transport, "live_priority", None)
        return priority is not None and priority.is_set()

    def step(self):
        if self._live_active():
            return False
        with self._step_lock:
            for file in self.raw_store.pending_files():
                local = self.uploads.load_or_create(file, build_manifest)
                if local.state in ("COMPLETED", "FAILED", "ABORTED") or local.next_retry_us > self.clock_us():
                    continue
                self._advance(file, local)
                return True
        return False

    def _part_url(self, path, job, missing):
        urls = self.transport.control("POST", path + "/part-urls", {"part_numbers": [missing]})
        if urls.get("upload_id") != job["upload_id"]:
            raise HttpFailure(409)
        if urls["expires_at_us"] <= self.clock_us():
            raise OSError("part URL expired before upload")
        entries = urls["part_urls"]
        if len(entries) != 1 or entries[0]["part_number"] != missing:
            raise ValueError("part URL response does not match requested part")
        return entries[0]["url"]

    @staticmethod
    def _read_part(file, size, missing):
        try:
            with Path(file["path"]).open("rb") as stream:
                stream.seek((missing - 1) * PART_BYTES)
                data = stream.read(PART_BYTES)
        except OSError as exc:
            raise ValueError("selected local file unavailable") from exc
        expected = min(PART_BYTES, size - (missing - 1) * PART_BYTES)
        if len(data) != expected:
            raise ValueError("selected local file size changed")
        return data

    def _advance(self, file, local):
        uploading_part = False
        try:
            job = local.job
            if job is None:
                self._accept_view(file["id"], local, self.transport.control("POST", "", local.manifest))
                return

            path = "/" + quote(job["id"], safe="")
            # 중단된 동안 서버의 업로드 ID가 바뀌었을 수 있어 다음 조각을 보내기 전에 확인한다.
            self._accept_view(file["id"], local, self.transport.control("GET", path), reset_attempts=False)
            job = local.job
            if job["state"] != "UPLOADING":
                return

            total_parts = (local.manifest["size_bytes"] + PART_BYTES - 1) // PART_BYTES
            missing = next((n for n in range(1, total_parts + 1) if str(n) not in local.parts), None)
            if missing is None:
                body = {
                    "upload_id": job["upload_id"],
                    "parts": [
                        {"part_number": n, "etag": local.parts[str(n)]} for n in range(1, total_parts + 1)
                    ],
                }
                self._accept_view(file["id"], local, self.transport.control("POST", path + "/complete", body))
                return

            url = self._part_url(path, job, missing)
            data = self._read_part(file, local.manifest["size_bytes"], missing)
            uploading_part = True
            local.parts[str(missing)] = self.transport.put(url, data)
            local.transition("UPLOADING")
            self.uploads.save(file["id"], local)
        except UploadYielded:
            # 라이브로 중단된 조각은 실패 횟수를 늘리지 않고 송출이 끝나면 다시 보낸다.
            local.transition("QUEUED", attempts=local.attempts)
            self.uploads.save(file["id"], local)
        except (OSError, http.client.HTTPException, HttpFailure, ValueError, KeyError, TypeError) as exc:
            if self._live_active():
                local.transition("QUEUED", attempts=local.attempts)
                self.uploads.save(file["id"], local)
                return

            self._record_failure(local, exc, uploading_part)
            self.uploads.save(file["id"], local)
            LOG.warning("Raw clip %s: %s", file["id"], local.error)

    def _record_failure(self, local: Upload, exc, uploading_part: bool):
        retry = self._retryable(exc, local.job, uploading_part)
        attempts = local.attempts + 1
        retry_at = 0
        if retry:
            delay = min(60, 2 ** min(attempts - 1, 6)) * (1 + self.jitter())
            retry_at = self.clock_us() + int(delay * 1_000_000)

        local.transition(
            "RETRYING" if retry else "FAILED",
            attempts=attempts,
            next_retry_us=retry_at,
            error=f"{type(exc).__name__}: {exc}",
        )

    @staticmethod
    def _retryable(exc, job, uploading_part: bool) -> bool:
        if isinstance(exc, (OSError, http.client.HTTPException)):
            return True
        if not isinstance(exc, HttpFailure):
            return False
        if exc.status == 409:
            return job is not None
        if exc.status in (401, 403, 404):
            # 조각 전송 URL이 만료됐다면 새 URL로 다시 시도한다.
            return uploading_part
        return exc.status == 429 or exc.status >= 500

    def _work(self):
        while not self.stop_event.is_set():
            try:
                progressed = self.step()
            except Exception:
                LOG.exception("Raw upload worker failed; selected files remain pinned")
                progressed = False
            self.stop_event.wait(0.05 if progressed else 0.5)

    def close(self):
        self.stop_event.set()
        if hasattr(self.transport, "close"):
            self.transport.close()
        super().close()
