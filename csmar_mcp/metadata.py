from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from typing import Any

from .api import Csmar
from .core.errors import CsmarError
from .state import Cache


class Metadata:
    def __init__(self, api: Csmar, cache: Cache):
        self.api = api
        self.cache = cache

    def databases(self, live=False):
        names = None if live else self.cache.get("databases", "all")
        if names is not None:
            return {"databases": names, "source": "cache"}
        names = self.api.databases()
        self.cache.put("databases", "all", names)
        return {"databases": names, "source": "live"}

    def tables(self, database):
        tables = self.cache.get("tables", database)
        if tables is None:
            tables = self.api.tables(database)
            self.cache.put("tables", database, tables)
        return tables

    def fields(self, table):
        fields = self.cache.get("schema", table)
        if fields is None:
            fields = self.api.fields(table)
            self.cache.put("schema", table, fields)
        return fields

    def schema(self, table, details=False):
        fields = self.fields(table)
        if details:
            items = []
            for field in fields:
                item = {k: v for k, v in asdict(field).items() if v is not None}
                item["field_code"] = item.pop("field_name")
                items.append(item)
            return {"table_code": table, "fields": items}
        result = {
            "table_code": table,
            "fields": {f.field_name: f.field_label or "" for f in fields},
        }
        keys = {f.field_name: f.field_key for f in fields if f.field_key}
        if keys:
            result["keys"] = keys
        return result

    def bulk(self, tables):
        names = {
            t.table_code: t.table_name for _, records in self.cache.items("tables") for t in records
        }
        blocked = None

        def fetch(table):
            nonlocal blocked
            try:
                if blocked and self.cache.get("schema", table) is None:
                    return {"table_code": table, "error": blocked}
                item = self.schema(table)
                if table in names:
                    item["table_name"] = names[table]
                return item
            except CsmarError as error:
                if error.code in {"access_denied", "auth_failed", "daily_limit_exceeded"}:
                    blocked = error.payload
                return {"table_code": table, "error": error.payload}

        with ThreadPoolExecutor(max_workers=4) as pool:
            return {"items": list(pool.map(fetch, dict.fromkeys(tables)))}

    def search_metadata(
        self,
        keyword: str,
        table_code: str | None,
        limit: int,
        offset: int,
        *,
        database_name: str | None = None,
    ) -> dict[str, Any]:
        """Search local metadata, optionally resolving one requested catalog or schema."""
        needle = keyword.casefold()
        terms = needle.split()
        matches: list[tuple[int, dict[str, str]]] = []
        table_names: dict[str, str] = {}

        def add(item: dict[str, str], *names: str, context: str = "") -> None:
            values = [name.casefold() for name in names]
            text = " ".join(values)
            if not any(term in text for term in terms):
                return
            searchable = text + " " + context.casefold()
            if all(term in searchable for term in terms):
                rank = (
                    0 if needle in values else 1 if any(v.startswith(needle) for v in values) else 2
                )
                matches.append((rank, item))

        if database_name:
            for table in self.tables(database_name):
                add(
                    {"table_code": table.table_code, "table_name": table.table_name},
                    table.table_code,
                    table.table_name,
                    context=database_name,
                )
            schemas = []
        elif table_code:
            schemas = [(table_code, self.fields(table_code))]
        else:
            databases: list[str] = self.cache.get("databases", "all") or []
            catalogs = self.cache.items("tables")
            schemas = self.cache.items("schema")
            for name in databases:
                add({"database_name": name}, name)
            for database, tables in catalogs:
                for table in tables:
                    table_names[table.table_code] = table.table_name
                    add(
                        {
                            "database_name": database,
                            "table_code": table.table_code,
                            "table_name": table.table_name,
                        },
                        table.table_code,
                        table.table_name,
                        context=database,
                    )
        for code, fields in schemas:
            for field in fields:
                item = {"field_code": field.field_name}
                if not table_code:
                    item["table_code"] = code
                if field.field_label:
                    item["field_label"] = field.field_label
                add(
                    item,
                    field.field_name,
                    field.field_label or "",
                    context=f"{code} {table_names.get(code, '')}",
                )

        matches.sort(key=lambda pair: pair[0])
        end = offset + limit
        result: dict[str, Any] = {
            "items": [item for _, item in matches[offset:end]],
        }
        if not table_code and not database_name:
            result["scope"] = "cache_only"
        if end < len(matches):
            result["next_offset"] = end
        return result
