# FarExec

FarExec 让 MCP 客户端通过一个本地 Gateway 访问多个远端。当前实现覆盖[设计文档](DESIGN.md)第 7.2 节的通信与发现阶段，提供 `farexec gateway`、`farexec rpc` 和 MCP 工具 `remote_list`。实例管理、命令执行、文件操作、传输和 Slurm 作业管理尚未实现。

## 构建与测试

需要 Go 1.25 或更新版本。在仓库根目录执行以下命令。

```sh
go test ./...
go build -o ./farexec ./cmd/farexec
```

## 在本机验证发现流程

在 `~/.config/farexec/executor.toml` 中指定说明文件。相对路径从这个配置文件所在目录解析。

```toml
[server]
instructions = "./instructions.md"
```

在同一目录创建 UTF-8 文本文件 `instructions.md`，写入一段供客户端读取的说明，最多 64 KiB。可直接验证 Executor 的 JSON-RPC 接口。

```sh
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"describe","params":{}}' | ./farexec rpc
```

在 `~/.config/farexec/config.toml` 注册本机和可选的 SSH 远端。将程序路径和 SSH 主机别名替换为实际值。SSH 远端也需要安装 `farexec` 并配置自己的 `executor.toml` 和说明文件。

```toml
[remotes.dev]
transport = "command"
command = ["/absolute/path/to/farexec"]
escape = "none"
description = "本机测试"

[remotes.alpha]
transport = "command"
command = ["ssh", "-T", "alpha", "farexec"]
escape = "posix"
description = "远端测试"
```

每个远端必须指定 `escape`。直接传递 argv 时选 `none`，动态参数恰好经过一次 POSIX shell 解析时选 `posix`。Gateway 原样使用配置里的命令前缀。请只使用可信配置，并确保远端非交互式登录不会向 stdout 输出额外文本。

在 MCP 客户端中注册 stdio 服务，启动命令为 `/absolute/path/to/farexec gateway`。两个子命令均支持在子命令后加 `--config PATH` 指定各自的配置。

| MCP 调用 | 预期结果 |
|---|---|
| `remote_list()` | 离线列出所有远端 URI 和简短描述 |
| `remote_list(target="remote://dev")` | 启动本地 Executor，读取完整说明 |
| `remote_list(target="remote://alpha")` | 通过 SSH 查询说明，失败时保留本地描述并报告错误 |
