# CSMAR MCP

让 Codex 等 MCP 客户端按中文名称或代码检索 CSMAR 的库、表和字段，预检查询并下载数据到本地。检索优先使用缓存，减少接口调用。

## 安装

安装 [uv](https://docs.astral.sh/uv/getting-started/installation/) 和 Python 3.12 或更高版本，准备有 CSMAR 数据接口权限的账号。

在 Codex 的 `~/.codex/config.toml` 中加入以下配置，填入账号和密码后重启 Codex。

```toml
[mcp_servers.csmar]
command = "uvx"
args = ["csmar-mcp==0.2.0"]
tool_timeout_sec = 960

[mcp_servers.csmar.env]
CSMAR_MCP_ACCOUNT = "你的账号"
CSMAR_MCP_PASSWORD = "你的密码"
```
