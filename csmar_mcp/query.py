import hashlib
import zipfile
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from .core.errors import CsmarError
from .core.types import (
    MaterializationResult,
    MaterializeAuditRecord,
    ProbeResult,
    ProbeSpec,
    ValidationRecord,
)
from .metadata import Metadata


def cache_key(query: ProbeSpec | ValidationRecord) -> str:
    # Keep existing query keys independent of column order and preview size.
    return "|".join(
        (
            query.table_code,
            ",".join(sorted(set(query.columns))),
            query.condition or "1=1",
            query.start_date or "",
            query.end_date or "",
        )
    )


def payload(query: ProbeSpec | ValidationRecord):
    return {
        "table": query.table_code,
        "columns": list(query.columns),
        "condition": query.condition or "1=1",
        "startTime": query.start_date,
        "endTime": query.end_date,
    }


class Queries:
    def __init__(self, metadata: Metadata, account: str):
        self.metadata = metadata
        self.cache = metadata.cache
        self.api = metadata.api
        self.daily = "daily:" + hashlib.sha256(account.encode()).hexdigest()

    @contextmanager
    def quota(self, key):
        if wait := self.cache.remaining(self.daily):
            raise CsmarError(
                "daily_limit_exceeded",
                "今日额度已用完。北京时间次日再试。",
                retry_after_seconds=wait,
            )
        if wait := self.cache.remaining(key):
            raise CsmarError("rate_limited", "请等待查询冷却结束。", retry_after_seconds=wait)
        try:
            yield
        except CsmarError as error:
            if error.code == "daily_limit_exceeded":
                key = self.daily
                now = datetime.now(timezone(timedelta(hours=8)))
                tomorrow = (now + timedelta(days=1)).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
                seconds = int((tomorrow - now).total_seconds()) + 1
            elif error.code == "rate_limited":
                seconds = 1800
            else:
                raise
            self.cache.cooldown(key, seconds)
            error.payload["retry_after_seconds"] = seconds
            raise

    def probe(self, query: ProbeSpec):
        key = cache_key(query)
        result = self.cache.get("probes", key)
        if result is None:
            with self.quota(key):
                fields = {field.field_name for field in self.metadata.fields(query.table_code)}
                invalid = tuple(col for col in query.columns if col not in fields)
                if invalid:
                    return {
                        "row_count": 0,
                        "can_materialize": False,
                        "invalid_columns": list(invalid),
                    }
                count = self.api.count(payload(query))
            validation_id = "validation_" + uuid4().hex[:10]
            fingerprint = hashlib.sha1(key.encode()).hexdigest()[:16]
            result = ProbeResult(validation_id, fingerprint, count, None, None, count > 0)
            if count:
                record = ValidationRecord(
                    validation_id,
                    fingerprint,
                    query.table_code,
                    query.columns,
                    query.condition,
                    query.start_date,
                    query.end_date,
                    count,
                    True,
                )
                self.cache.put("validations", validation_id, record)
            self.cache.put("probes", key, result)

        output = {"row_count": result.row_count, "can_materialize": result.can_materialize}
        if result.invalid_columns:
            output["invalid_columns"] = list(result.invalid_columns)
        if result.can_materialize:
            output["validation_id"] = result.validation_id
            if query.sample_rows and (rows := self.preview(query, result)):
                output["sample_rows"] = rows
        return output

    def preview(self, query, result):
        key = result.validation_id
        size = min(query.sample_rows, result.row_count)
        rows = result.sample_rows or ()
        requested, rows = self.cache.get("previews", key) or (len(rows), rows)
        if requested < size:
            try:
                with self.quota(key):
                    rows = self.api.sample(payload(query), size)
                self.cache.put("previews", key, (size, rows))
            except CsmarError as error:
                if error.code not in {"rate_limited", "upstream_error"}:
                    raise
        return list(rows[:size])

    def download(self, validation_id: str, output_dir: str):
        record = self.cache.get("validations", validation_id)
        if not record or not record.can_materialize:
            raise CsmarError("invalid_arguments", "请重新预检并使用可下载的 validation_id。")

        folder = Path(output_dir).expanduser().resolve()
        key = f"{record.query_fingerprint}|{folder}"
        cached = self.cache.get("downloads", key)
        if cached and cached.files and all(Path(f).is_file() for f in cached.files):
            return {"files": list(cached.files), "row_count": cached.row_count}

        folder.mkdir(parents=True, exist_ok=True)
        with self.quota(cache_key(record)):
            url = self.api.package(payload(record))
            packaged_at = datetime.now(UTC)
            data = self.api.download(url)

        name = "download_" + uuid4().hex[:10]
        archive = folder / f"{name}.zip"
        archive.write_bytes(data)
        target = folder / name
        try:
            with zipfile.ZipFile(archive) as package:
                package.extractall(target)
        except (zipfile.BadZipFile, OSError) as error:
            raise CsmarError(
                "unzip_failed", "无法解压下载文件。请检查压缩包和可用空间。"
            ) from error
        files = sorted(str(p) for p in target.rglob("*") if p.is_file())
        if not files:
            raise CsmarError("download_failed", "CSMAR 返回了空压缩包。")
        result = MaterializationResult(
            name,
            record.query_fingerprint,
            str(folder),
            tuple(files),
            record.row_count,
            str(archive),
            MaterializeAuditRecord(0, packaged_at, datetime.now(UTC)),
        )
        self.cache.put("downloads", key, result)
        return {"files": files, "row_count": record.row_count}
