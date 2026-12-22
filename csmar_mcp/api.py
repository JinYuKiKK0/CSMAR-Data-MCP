"""CSMAR Python API. Only data.csmar.com receives credentials and the session token."""

import re
import threading
import time
from urllib.parse import quote, urlencode

import urllib3

from .core.errors import CsmarError
from .core.types import CatalogRecord, FieldSchemaRecord

BASE = "https://data.csmar.com/api/"
CATALOG = "csmar-main/python/"
QUERY = "csmar-single/pythonQuery/"


def api_error(response, *, login=False):
    code = response.get("code")
    message = str(response.get("msg", "")).lower()
    if code == -2501:
        return CsmarError("access_denied", "检查账号接口权限和机构网络。恢复后用 live=true 列库。")
    if code in (-2404, -3110) or re.search(
        "daily limit|limit today|reached the limit|已达上限|次数已达", message
    ):
        return CsmarError("daily_limit_exceeded", "今日额度已用完。北京时间次日再试。")
    if login or code == -3004 or "offline" in message or "login" in message:
        return CsmarError("auth_failed", "检查 CSMAR 账号和密码。")
    if match := re.search(r"date range .*?within (\d+) years?", message):
        return CsmarError("invalid_arguments", f"请按每段不超过 {match[1]} 年分段预检。")
    if re.search("repeat|too often|minute|frequen|重复提交", message):
        return CsmarError("rate_limited", "相同查询请等待冷却结束。")
    if re.search("permission|purchase|authorized", message):
        return CsmarError("not_purchased", "请从已购库中选择表。")
    if re.search("condition|syntax|sql", message):
        return CsmarError("invalid_condition", "请检查条件，例如 Stkcd='000001'。")
    if re.search("not exist|missing|not found|不存在", message):
        if "field" in message:
            return CsmarError("field_not_found", "请核对字段代码。")
        if "table" in message:
            return CsmarError("table_not_found", "请核对表代码。")
        return CsmarError("database_not_found", "请核对库名。")
    return CsmarError("upstream_error", "CSMAR 请求失败。", upstream_code=code)


class Csmar:
    def __init__(self, account: str, password: str):
        self.credentials = {
            "account": account,
            "pwd": password,
            "force": "1",
            "clientType": "5",
            "version": "1.0.2",
        }
        self.http = urllib3.PoolManager(timeout=urllib3.Timeout(connect=10, read=90))
        self.lock = threading.Lock()
        self.token = None

    def _send(self, path, headers, payload=None):
        try:
            response = self.http.request(
                "GET" if payload is None else "POST",
                BASE + path,
                headers=headers,
                json=payload,
                retries=False,
                redirect=False,
            )
            if response.status != 200:
                raise CsmarError("upstream_error", f"CSMAR HTTP {response.status}")
            return response.json()
        except (urllib3.exceptions.HTTPError, ValueError) as exc:
            raise CsmarError("upstream_error", "检查 CSMAR 网络连接。") from exc

    def _request(self, path, payload=None):
        for attempt in range(2):
            with self.lock:
                if not self.token:
                    auth = self._send(
                        "csmar-main/login", {"lang": "0", "belong": "0"}, self.credentials
                    )
                    if auth.get("code") != 0 or not (auth.get("data") or {}).get("token"):
                        raise api_error(auth, login=True)
                    self.token = auth["data"]["token"]
                token = self.token

            headers = {"Token": token, "Lang": "0"}
            if payload is None:
                headers["belong"] = "0"
            result = self._send(path, headers, payload)
            if result.get("code") == 0:
                return result.get("data")
            error = api_error(result)
            if attempt or error.code != "auth_failed":
                raise error
            with self.lock:
                if self.token == token:
                    self.token = None

    def databases(self):
        rows = self._request(CATALOG + "listDbs")
        return list(dict.fromkeys(row["databaseName"] for row in rows if row.get("databaseName")))

    def tables(self, database):
        rows = self._request(
            CATALOG + "listTables?" + urlencode({"dbName": database}, quote_via=quote)
        )
        return [
            CatalogRecord(
                database,
                row["table"],
                row.get("tableName") or row["table"],
                row.get("startTime"),
                row.get("endTime"),
            )
            for row in rows
            if row.get("table")
        ]

    def fields(self, table):
        rows = self._request(CATALOG + "listFields?" + urlencode({"table": table}))
        return [
            FieldSchemaRecord(
                row["field"],
                row.get("fieldName"),
                row.get("fieldType"),
                row.get("fieldKey"),
                {"YES": True, "NO": False}.get(str(row.get("ableNull")).upper()),
            )
            for row in rows
            if row.get("field")
        ]

    def count(self, payload):
        data = self._request(QUERY + "getDataCount", payload)
        if isinstance(data, dict):
            data = next(iter(data.values()), None)
        if isinstance(data, list) and data:
            data = data[0]
        if not str(data).isdigit():
            raise CsmarError("upstream_error", "CSMAR 返回了无效的行数。")
        return int(data)

    def sample(self, payload, size):
        condition = payload["condition"]
        if " limit " not in condition.lower():
            payload = dict(payload, condition=f"{condition} limit 0,{size}")
        data = self._request(QUERY + "query", payload)
        while isinstance(data, dict):
            data = next(
                (data[k] for k in ("previewDatas", "rows", "items", "list", "data") if k in data),
                [],
            )
        return data[:size] if isinstance(data, list) else []

    def package(self, payload):
        sign = self._request(CATALOG + "pack", payload)
        if not sign:
            raise CsmarError("download_failed", "未收到打包编号。")
        deadline = time.monotonic() + 900
        while time.monotonic() < deadline:
            info = self._request(CATALOG + "getPackResult/" + quote(str(sign), safe=""))
            status = str(info.get("status"))
            if status == "1" and info.get("filePath"):
                return info["filePath"]
            if status in {"0", "1"}:
                raise CsmarError("download_failed", "CSMAR 打包失败。请检查查询范围。")
            time.sleep(3)
        raise CsmarError("download_failed", "等待打包超时。请缩小查询范围。")

    def download(self, url):
        try:
            response = self.http.request("GET", url)
        except urllib3.exceptions.HTTPError as exc:
            raise CsmarError("download_failed", "下载失败。请检查网络。") from exc
        if response.status != 200:
            raise CsmarError("download_failed", f"下载返回 HTTP {response.status}")
        return response.data
