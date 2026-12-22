import argparse
import os
from dataclasses import asdict
from datetime import date
from importlib.metadata import version
from pathlib import Path
from typing import Annotated, Any, Literal

from dotenv import dotenv_values
from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations
from pydantic import Field, StringConstraints

from .api import Csmar
from .core.errors import CsmarError
from .core.types import ProbeSpec
from .metadata import Metadata
from .query import Queries
from .state import METADATA, Cache, state_dir

Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Result = dict[str, Any]
READ = ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True)
WRITE = ToolAnnotations(read_only_hint=False, destructive_hint=False)
CLEAR = ToolAnnotations(read_only_hint=False, destructive_hint=True, open_world_hint=False)


def build_server(metadata: Metadata, queries: Queries):
    server = MCPServer(
        "csmar",
        version=version("csmar-mcp"),
        log_level="WARNING",
        instructions="先用 csmar_search_metadata 定位表和字段。预检通过后用 validation_id 下载。权限或每日额度不足时停止。",
    )

    @server.tool(annotations=READ)
    def csmar_list_databases(live: bool = False) -> Result:
        """列出已购库。仅排查访问权限时传 live=true。"""
        return metadata.databases(live)

    @server.tool(annotations=READ)
    def csmar_search_metadata(
        keyword: Name,
        database_name: Name | None = None,
        table_code: Name | None = None,
        limit: Annotated[int, Field(ge=1, le=50)] = 5,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> Result:
        """按名称或代码检索。默认只搜本地缓存。指定 database_name 查表或 table_code 查字段。空格分词取交集。翻页传 offset=next_offset。"""
        if database_name and table_code:
            raise CsmarError("invalid_arguments", "database_name 和 table_code 只能指定一个。")
        return metadata.search_metadata(
            keyword, table_code, limit, offset, database_name=database_name
        )

    @server.tool(annotations=READ)
    def csmar_list_tables(database_name: Name) -> Result:
        """按已购库原名列出表代码、名称和日期范围。"""
        return {
            "items": [
                {k: v for k, v in asdict(t).items() if k != "database_name" and v is not None}
                for t in metadata.tables(database_name)
            ]
        }

    @server.tool(annotations=READ)
    def csmar_get_table_schema(table_code: Name, details: bool = False) -> Result:
        """查看字段代码、名称和键。需要类型或可空性时传 details=true。"""
        return metadata.schema(table_code, details)

    @server.tool(annotations=READ)
    def csmar_bulk_schema(
        table_codes: Annotated[list[Name], Field(min_length=1, max_length=20)],
    ) -> Result:
        """批量取字段代码、名称和键。每张未缓存的表消耗一次请求。"""
        return metadata.bulk(table_codes)

    @server.tool(annotations=READ)
    def csmar_probe_query(
        table_code: Name,
        columns: Annotated[list[Name], Field(min_length=1)],
        start_date: date,
        end_date: date,
        condition: str | None = None,
        sample_rows: Annotated[int, Field(ge=0, le=5)] = 0,
    ) -> Result:
        """用字段代码和 YYYY-MM-DD 日期预检。条件示例 Stkcd='000001'。默认只计数。"""
        if start_date > end_date:
            raise CsmarError("invalid_arguments", "开始日期不能晚于结束日期。")
        condition = (condition or "").strip()
        corrected = (
            condition.translate(str.maketrans("“”‘’", "\"\"''"))
            .replace("==", "=")
            .replace("；", "")
        )
        if corrected != condition:
            raise CsmarError(
                "invalid_condition",
                "请使用英文引号和单等号。",
                suggested_args_patch={"condition": corrected},
            )
        return queries.probe(
            ProbeSpec(
                table_code,
                tuple(dict.fromkeys(columns)),
                condition or None,
                start_date.isoformat(),
                end_date.isoformat(),
                sample_rows,
            )
        )

    @server.tool(annotations=WRITE)
    def csmar_materialize_query(validation_id: Name, output_dir: Name) -> Result:
        """can_materialize=true 后用 validation_id 下载至 output_dir。返回文件路径和行数。"""
        return queries.download(validation_id, output_dir)

    @server.tool(annotations=CLEAR)
    def csmar_refresh_cache(
        namespace: Literal["databases", "tables", "schema", "all"], key: Name | None = None
    ) -> Result:
        """仅用户明确要求时清除元数据缓存。key 可指定库名或表代码。"""
        if key and namespace in ("databases", "all"):
            raise CsmarError("invalid_arguments", "仅 tables 和 schema 支持 key。")
        targets = METADATA if namespace == "all" else (namespace,)
        return {"cleared": {ns: metadata.cache.clear(ns, key) for ns in targets}}

    return server


def main():
    parser = argparse.ArgumentParser(prog="csmar-mcp")
    parser.add_argument("--account")
    parser.add_argument("--password")
    args = parser.parse_args()
    env = dotenv_values(Path.cwd() / ".env") | os.environ.copy()
    account = args.account or env.get("CSMAR_MCP_ACCOUNT")
    password = args.password or env.get("CSMAR_MCP_PASSWORD")
    if not account or not password:
        parser.error("请设置 CSMAR_MCP_ACCOUNT 和 CSMAR_MCP_PASSWORD。")
    days = env.get("CSMAR_MCP_METADATA_TTL_DAYS", "30")
    if not days or not days.isdecimal() or int(days) < 1:
        parser.error("CSMAR_MCP_METADATA_TTL_DAYS 必须为正整数。")
    cache = Cache(state_dir(), int(days))
    metadata = Metadata(Csmar(account, password), cache)
    try:
        build_server(metadata, Queries(metadata, account)).run()
    finally:
        cache.db.close()
