"""Offline checks for startup, metadata search and quota-sensitive calls."""

import io
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import Mock

from mcp import Client, StdioServerParameters

from csmar_mcp.api import Csmar, api_error
from csmar_mcp.core.types import CatalogRecord, FieldSchemaRecord
from csmar_mcp.metadata import Metadata
from csmar_mcp.query import Queries
from csmar_mcp.server import build_server
from csmar_mcp.state import Cache

PROBE = {
    "table_code": "FS",
    "columns": ["Code"],
    "start_date": "2023-01-01",
    "end_date": "2023-12-31",
}


class TestMCP(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.folder = self.enterContext(tempfile.TemporaryDirectory())
        self.cache = Cache(Path(self.folder))
        self.addCleanup(self.cache.db.close)
        self.api = Mock(spec=Csmar)
        self.api.tables.return_value = [CatalogRecord("财务报表", "FS", "资产负债表")]
        self.api.fields.return_value = [
            FieldSchemaRecord("Code", "证券代码"),
            FieldSchemaRecord("Assets", "资产总计"),
        ]
        self.api.count.return_value = 2
        meta = Metadata(self.api, self.cache)
        self.server = build_server(meta, Queries(meta, "user"))

    async def request(self, name, args):
        async with Client(self.server) as client:
            return await client.call_tool("csmar_" + name, args)

    async def call(self, name, **args):
        response = await self.request(name, args)
        self.assertFalse(response.is_error, response.content)
        return response.structured_content

    async def test_stdio(self):
        params = StdioServerParameters(
            command=sys.executable,
            args=["-I", "-m", "csmar_mcp"],
            cwd=self.folder,
            env={
                "CSMAR_MCP_ACCOUNT": "test",
                "CSMAR_MCP_PASSWORD": "test",
                "CSMAR_MCP_STATE_DIR": self.folder,
            },
        )
        async with Client(params) as client:
            self.assertEqual(len((await client.list_tools()).tools), 8)
            result = await client.call_tool("csmar_search_metadata", {"keyword": "资产"})
            self.assertEqual(result.structured_content, {"scope": "cache_only", "items": []})

    async def test_search(self):
        await self.call("search_metadata", keyword="资产", database_name="财务报表")
        await self.call("bulk_schema", table_codes=["FS", "FS"])
        match = await self.call("search_metadata", keyword="资产负债表 资产总计")
        self.assertEqual(
            match["items"],
            [{"table_code": "FS", "field_code": "Assets", "field_label": "资产总计"}],
        )
        await self.call("get_table_schema", table_code="FS", details=True)
        self.api.fields.assert_called_once()
        self.api.tables.assert_called_once()

    async def test_invalid_input_never_counts(self):
        for change in ({"sample_rows": 6}, {"end_date": "2023-02-30"}, {"condition": "Code==1"}):
            response = await self.request("probe_query", PROBE | change)
            self.assertTrue(response.is_error)
        result = await self.call("probe_query", **(PROBE | {"columns": ["Bad"]}))
        self.assertEqual(result["invalid_columns"], ["Bad"])
        self.api.count.assert_not_called()

    async def test_daily_limit(self):
        self.api.count.side_effect = api_error({"code": -2404})
        for code in ("1", "2"):
            result = await self.request("probe_query", PROBE | {"condition": f"Code={code}"})
            self.assertIn("daily_limit_exceeded", result.content[0].text)
        self.api.count.assert_called_once()

    async def test_count_preview_download(self):
        result = await self.call("probe_query", **PROBE)
        self.api.sample.assert_not_called()
        self.api.sample.return_value = [{"Code": "000001"}]
        for _ in range(2):
            await self.call("probe_query", **PROBE, sample_rows=1)
        self.api.count.assert_called_once()
        self.api.sample.assert_called_once()
        data = io.BytesIO()
        with zipfile.ZipFile(data, "w") as archive:
            archive.writestr("data.csv", "Code\n000001\n")
        self.api.download.return_value = data.getvalue()
        for _ in range(2):
            saved = await self.call(
                "materialize_query", validation_id=result["validation_id"], output_dir=self.folder
            )
            self.assertEqual(Path(saved["files"][0]).read_text(), "Code\n000001\n")
        self.api.package.assert_called_once()
