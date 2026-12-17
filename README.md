# FarExec

FarExec 让 MCP 客户端通过一个本地 Gateway 访问多个远端。当前提供 12 个工具，可发现远端、管理持久实例、运行 local 作业并读写实例内的文本文件。[设计文档](DESIGN.md)中的 Slurm 后端和跨环境传输尚未实现。

## 构建与测试

需要 Go 1.25 或更新版本。本地执行后端使用 Linux、支持 `--bind-fd` 的 Bubblewrap（`bwrap`）和 Bash。主机须允许创建所需的命名空间。在仓库根目录执行以下命令。

```sh
go test ./...
go build -o ./farexec ./cmd/farexec
```

在支持 bwrap 的 Linux 主机上，可启用真实隔离测试。测试使用临时配置和工作区，无需登录 SSH 或连接集群。

```sh
FAREXEC_TEST_BWRAP=1 go test -count=1 ./...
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

在 MCP 客户端中注册 stdio 服务，启动命令为 `/absolute/path/to/farexec gateway`。各子命令均支持在子命令后加 `--config PATH` 指定各自的配置。

| MCP 调用 | 预期结果 |
|---|---|
| `remote_list()` | 离线列出所有远端 URI 和简短描述 |
| `remote_list(target="remote://dev")` | 启动本地 Executor，读取完整说明 |
| `remote_list(target="remote://alpha")` | 通过 SSH 查询说明，失败时保留本地描述并报告错误 |

## 在本机运行隔离作业

使用上面的 `dev` 配置。Gateway 直接启动本机的 `farexec rpc`，local 后端再通过 bwrap 执行作业。把以下内容追加到本机的 `executor.toml`，将 `root` 替换为当前用户独占的可写绝对目录。修改配置后重启 Gateway 以重新建立 RPC 连接。

```toml
[instances]
root = "/absolute/path/to/instances"
workdir = "/workspace"

[isolation]
type = "bwrap"

[execution]
default = "local"

[executors.local]
type = "local"
```

实例根目录及各级父目录不能是符号链接。每个实例单独挂载持久工作区。沙箱只读挂载宿主的 `/usr`、`/bin` 及系统库目录，使用独立的网络命名空间，不继承宿主环境变量。默认 `HOME=/tmp`。请将需要保留的文件显式写入工作区。local 后端没有 CPU、内存或磁盘配额，测试时应使用受信任的命令。

下面是同一 MCP 会话中的调用示例。将 `<job>` 和 `<cursor>` 替换成上次返回的 `job` 和 `next_cursor`。

| 工具 | 参数 |
|---|---|
| `remote_instance_create` | `{"target":"remote://dev","name":"demo"}` |
| `remote_instance_update` | `{"target":"remote://demo@dev","description":"本机测试"}` |
| `remote_instance_list` | `{"target":"remote://dev"}` |
| `remote_exec` | `{"target":"remote://demo@dev","command":"echo ready && sleep 2 && pwd > result.txt && cat result.txt","yield_time_ms":0}` |
| `remote_jobs` | `{"target":"remote://dev"}` |
| `remote_poll` | `{"job":"<job>","cursor":"<cursor>","wait_for":"completion","yield_time_ms":5000}` |
| `remote_cancel` | `{"job":"<job>"}`（仅在希望中止任务时调用） |

`yield_time_ms` 限制本次调用的等待时间，`timeout_ms` 限制作业运行时间。轮询至作业进入终态且 `output_eof` 为真。local 作业和日志只在原 RPC 连接上可查。工作区文件跨调用保留，独立沙箱内的 `/tmp` 不共享。

当前 `remote_jobs` 要求指定远端或实例 URI。local 作业将标准输出和错误输出合并，每个作业只保留最近 256 KiB，单次轮询最多读取 64 KiB。若游标指向的内容已被覆盖，结果中会包含 `truncated=true`。需要完整日志时请在工作区中保存副本。

作业结束后可以在 Executor 所在主机上直接查看持久文件。此命令继承标准流并返回程序退出码，不创建作业记录。

```sh
./farexec exec demo -- cat /workspace/result.txt
```

## 在实例中读写和编辑文件

沿用上面的 `demo` 实例。命令报告的 `/workspace/result.txt` 对应 `remote://demo@dev/workspace/result.txt`。文件名含空格、`#` 或 `%` 时，优先使用目录列表返回的 `uri`。

| 工具 | 参数 |
|---|---|
| `remote_read` | `{"path":"remote://demo@dev/workspace/"}` |
| `remote_write` | `{"path":"remote://demo@dev/workspace/src/settings.txt","content":"workers=2\nmode=local\n"}` |
| `remote_read` | `{"path":"remote://demo@dev/workspace/src/settings.txt","offset":1,"limit":1}` |
| `remote_edit` | `{"path":"remote://demo@dev/workspace/src/settings.txt","expected_version":"<version>","edits":[{"oldText":"workers=2","newText":"workers=4"}],"dry_run":true}` |

将 `<version>` 替换成读取结果中的 `version`。预览后使用**原文件版本**并将 `dry_run` 改为 `false` 提交。版本冲突时先重新读取。批量替换对同一份原文精确匹配，任意一项缺失、重复或重叠都会拒绝整批修改。删除文本时显式填写 `"newText":""`。差异摘要最多 8 KiB，`diff_truncated=true` 表示只展示了部分变化。

文件工具面向不超过 512 KiB 且无 NUL 的 UTF-8 文本。分页从 1 开始，文本按行、目录按条目计数。每页默认 200 项，文本每页最多 128 KiB，单行超过此限制时会报错。用 `next_offset` 继续读取，文本的 `version` 始终代表整个文件。编辑请求经过 JSON 编码后仍受 4 MiB 的 RPC 消息上限约束。

写入和编辑仅支持持久工作区。相同实例上的 FarExec 文件写操作串行执行，直接运行的命令及其他外部写入者不参与这把锁。如果写入结果未知，先用 `remote_read` 核对内容与版本，避免重复执行。

最后可调用 `remote_instance_archive(target="remote://demo@dev")`。运行中拒绝归档。归档后仍可用 `remote_read` 读取，但不能再提交命令、写入或编辑。使用 `remote_instance_list(target="remote://dev", archived=true)` 查看归档实例。
