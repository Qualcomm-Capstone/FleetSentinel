import json
from dataclasses import dataclass, field

from ..telemetry_store import TelemetryStore


@dataclass
class Upload:
    manifest: dict
    job: dict | None = None
    parts: dict[str, str] = field(default_factory=dict)
    state: str = "QUEUED"
    attempts: int = 0
    next_retry_us: int = 0
    error: str | None = None

    def transition(self, state: str, *, attempts=0, next_retry_us=0, error=None):
        self.state = state
        self.attempts = attempts
        self.next_retry_us = next_retry_us
        self.error = error


class UploadStore:
    """파일별 업로드 작업과 전송을 마친 조각의 ETag를 저장해 재시작 후 이어 보낼 수 있게 한다."""

    def __init__(self, store: TelemetryStore):
        self.store = store
        with store.atomic():
            store.db.execute(
                """
                CREATE TABLE IF NOT EXISTS clip_uploads (
                    file_id TEXT PRIMARY KEY, manifest TEXT NOT NULL, job TEXT,
                    parts TEXT NOT NULL, state TEXT NOT NULL, attempts INTEGER NOT NULL,
                    next_retry_us INTEGER NOT NULL, error TEXT);
            """
            )

    def load_or_create(self, file, build_manifest) -> Upload:
        """첫 요청 전에 파일 정보와 요청 ID를 저장한다. 응답을 잃어도 같은 내용으로 재요청할 수 있다."""
        with self.store.atomic():
            row = self.store.db.execute(
                """
                SELECT manifest, job, parts, state, attempts, next_retry_us, error
                FROM clip_uploads WHERE file_id = ?
            """,
                (file["id"],),
            ).fetchone()

            if row is None:
                manifest = build_manifest(file)
                wire = json.dumps(manifest, sort_keys=True, separators=(",", ":"))
                self.store.db.execute(
                    """
                    INSERT INTO clip_uploads (file_id, manifest, parts, state, attempts, next_retry_us)
                    VALUES (?, ?, '{}', 'QUEUED', 0, 0)
                """,
                    (file["id"], wire),
                )
                return Upload(json.loads(wire))

        manifest, job, parts, state, attempts, retry_at, error = row
        return Upload(
            manifest=json.loads(manifest),
            job=json.loads(job) if job else None,
            parts=json.loads(parts),
            state=state,
            attempts=attempts,
            next_retry_us=retry_at,
            error=error,
        )

    def save(self, file_id: str, upload: Upload) -> None:
        with self.store.atomic():
            self.store.db.execute(
                """
                UPDATE clip_uploads
                SET job = ?, parts = ?, state = ?, attempts = ?, next_retry_us = ?, error = ?
                WHERE file_id = ?
            """,
                (
                    json.dumps(upload.job) if upload.job else None,
                    json.dumps(upload.parts),
                    upload.state,
                    upload.attempts,
                    upload.next_retry_us,
                    upload.error,
                    file_id,
                ),
            )

    def status(self, file_id: str) -> dict:
        with self.store.lock:
            row = self.store.db.execute(
                """
                SELECT state, attempts, next_retry_us, error, json_extract(job, '$.id')
                FROM clip_uploads WHERE file_id = ?
            """,
                (file_id,),
            ).fetchone()
        if row is None:
            return {"state": "QUEUED"}

        state, attempts, retry_at, error, job_id = row
        return dict(state=state, attempts=attempts, next_retry_us=retry_at, error=error, job_id=job_id)

    def counts(self) -> dict[str, int]:
        with self.store.lock:
            return dict(self.store.db.execute("SELECT state, COUNT(*) FROM clip_uploads GROUP BY state"))

    def retry_failed(self) -> int:
        """실패한 작업을 다시 시도할 때 기존 작업 ID와 전송을 마친 조각의 기록은 유지한다."""
        with self.store.atomic():
            return self.store.db.execute(
                """
                UPDATE clip_uploads SET state = 'RETRYING', attempts = 0, next_retry_us = 0, error = NULL
                WHERE state = 'FAILED'
            """
            ).rowcount
