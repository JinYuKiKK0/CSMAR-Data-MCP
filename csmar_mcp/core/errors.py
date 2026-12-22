import json

from mcp.server.mcpserver.exceptions import ToolError


class CsmarError(ToolError):
    def __init__(self, code: str, hint: str, **details):
        self.code = code
        self.payload = {"code": code, "hint": hint, **details}
        super().__init__(hint)

    def __str__(self):
        return json.dumps(self.payload, ensure_ascii=False, separators=(",", ":"))
