# FarExec

FarExec 让 MCP 客户端通过一个本地 Gateway 访问多个远端。Gateway 支持本地命令、SSH stdio，以及通过 TCP 或 Unix socket 访问共享 Executor。当前提供 13 个工具，可发现远端、管理持久实例、运行 local 和 Slurm 作业、读写文本文件，并在实例之间或实例与本机之间传输文件。

## MCP 工具与升级

| 对象 | 工具 |
|---|---|
| 远端 | `remote_list` |
| 实例 | `instance_list`、`instance_create`、`instance_update`、`instance_archive` |
| 作业 | `job_start`、`job_list`、`job_poll`、`job_cancel` |
| 文件 | `file_read`、`file_write`、`file_edit`、`file_transfer` |

升级时请同步更新 Gateway、Executor、站点说明和 MCP 客户端的工具权限列表。旧工具名没有别名。重启 Gateway，让客户端重新发现工具。使用共享 Server 时，请先等 local 作业和传输结束再重启 Server。

Executor 的 `[instances]` 配置按下表改名。只改键名并保留原值时，无需移动数据。加载器拒绝旧键。

| 原键 | 新键 | 含义 |
|---|---|---|
| `root` | `metadata_storage` | 宿主机上的实例元数据和 Slurm 记录根目录，必填 |
| `workspace_root` | `workspace_storage` | 宿主机上的独立工作区根目录，省略时使用实例目录下的 `workspace/` |
| `workdir` | `workspace_mount` | 实例内的工作区挂载点，默认 `/workspace`。单次命令仍用 `workdir` 指定工作目录 |

## 构建与测试

需要 Go 1.25 或更新版本。本地执行后端使用 Linux、支持 `--bind-fd` 的 Bubblewrap（`bwrap`）和 Bash。文件传输还需要 GNU tar。主机须允许创建所需的命名空间。在仓库根目录执行以下命令。

```sh
go test ./...
go build -o ./farexec ./cmd/farexec
./farexec version
```

`farexec version` 输出模块版本、Git 提交和构建时是否有未提交改动。没有发布版本时通常显示 `(devel)`，没有 Git 构建信息时相应字段显示 `unknown`。可在 Gateway 所在机器执行 `farexec version`，并用 `ssh -T alpha farexec version` 手动查询远端。Gateway 建立连接时不会查询版本。

每次推送到 GitHub 时，**Test and build** 工作流会运行启用竞态检测的 Go 测试，并构建静态链接的 Linux x86-64 可执行文件。工作流成功后，从该次运行的 **Artifacts** 直接下载 `farexec-linux-amd64`，无需解压。在下载目录中设置执行权限并检查版本。

```sh
chmod +x farexec-linux-amd64
./farexec-linux-amd64 version
```

在支持 bwrap 的 Linux 主机上，可启用真实隔离测试。测试使用临时配置和工作区，无需登录 SSH 或连接集群。

```sh
FAREXEC_TEST_BWRAP=1 go test -count=1 ./...
```

在具备 Slurm、记账和 bwrap 的测试集群上，可以额外运行 MCP 到调度器的集成测试。测试使用默认分区，也可用 `FAREXEC_TEST_SLURM_PARTITION` 指定分区。登录节点和计算节点均需访问测试二进制与临时目录，可用 `TMPDIR` 指向共享目录。

```sh
FAREXEC_TEST_SLURM=1 go test -count=1 -run '^TestMCPSlurmExecution$' ./cmd/farexec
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

每个远端都必须显式设置 `transport = "command"` 或 `transport = "socket"`。使用 command transport 的远端必须指定 `escape`。直接传递 argv 时选 `none`，动态参数恰好经过一次 POSIX shell 解析时选 `posix`。Gateway 原样使用配置里的命令前缀。请只使用可信配置，并确保远端非交互式登录不会向 stdout 输出额外文本。

普通 RPC 和作业提交默认继承调用方期限。未设期限时，Gateway 等待响应、取消或连接断开。可在 Gateway 配置的 `[rpc]` 中分别设置 `request_timeout_ms` 和 `submit_timeout_ms`，两者独立生效，显式值须为正整数。使用 SSH 时可通过 SSH 配置设定连接超时和保活。收到提交结果未知的错误后，先用 `job_list` 核实，再决定是否重新提交。

排查失败时可查看 Gateway 和 Executor 的 stderr。Gateway 将 RPC 连接的 stderr 实时转发到自身的 stderr，并单独记录 RPC 失败。多个远端的诊断输出可能交错。传输失败时，Gateway 记录失败的阶段及两端最近 4 KiB 的 stderr。MCP、JSON-RPC 和归档数据继续通过各自的 stdout 通道传递。

在 MCP 客户端中注册 stdio 服务，启动命令为 `/absolute/path/to/farexec gateway`。需要配置的子命令支持在子命令后加 `--config PATH` 指定各自的配置。

| MCP 调用 | 预期结果 |
|---|---|
| `remote_list()` | 离线列出所有远端 URI 和简短描述 |
| `remote_list(target="remote://dev")` | 启动本地 Executor，读取完整说明 |
| `remote_list(target="remote://alpha")` | 通过 SSH 查询说明，失败时保留本地描述并报告错误 |

### 使用受限的 SSH 密钥

可在 Executor 的 `authorized_keys` 中为专用公钥指定 `farexec wrapper` 作为强制命令。将下面的路径和公钥替换为实际值。

```text
restrict,command="/absolute/path/to/farexec wrapper --config /absolute/path/to/executor.toml" ssh-ed25519 <public-key>
```

Gateway 使用上例的 `ssh -T alpha farexec` 和 `escape = "posix"`。`wrapper` 从 `SSH_ORIGINAL_COMMAND` 读取参数，直接运行 `rpc`、`pull` 或 `push`，保留文件路径中的空格和引号。也可以用 `farexec version` 查询版本。`--config` 由服务端的强制命令指定。部署时应确保受限作业无法改写二进制和配置文件。

## 使用共享 Executor Server

同一份 `executor.toml` 可以用于 `farexec rpc` 或 `farexec server`。Server 在前台运行，每次显式指定一个监听地址。

```sh
farexec server --config ./executor.toml --listen unix:///absolute/private/farexec.sock
farexec server --config ./executor.toml --listen http://127.0.0.1:8180 --token-file ./server.token
```

Unix socket 的父目录须已存在。Server 创建权限为 `0600` 的 socket，退出时移除自己创建的路径。若进程崩溃后路径仍在，确认旧 Server 已退出再清理。TCP 也允许显式监听非回环地址。

在 Gateway 的 `config.toml` 中将对应远端设为 `socket`。command 和 socket 远端可在同一个 Gateway 中使用，也可以互相传输文件。

```toml
[remotes.alpha]
transport = "socket"
url = "unix:///absolute/private/farexec.sock"

[remotes.beta]
transport = "socket"
url = "http://127.0.0.1:8180"
token_file = "./server.token"
```

TCP 和 Unix socket 均可选 Bearer 认证。Server 使用 `--token-file` 或 `--token`，两者互斥。Gateway 使用 `token_file` 或 `token`。Server 命令行的相对文件路径从当前目录解析，Gateway 的相对令牌路径从 TOML 所在目录解析。令牌文件可避免将令牌放进进程参数。

未配置令牌时，Server 会告警，任何能连到该地址的客户端均可执行命令、访问工作区以及查询和取消作业。TCP 使用明文 HTTP，令牌和数据均以明文传输。跨主机部署可通过 SSH 转发或可信的私有网络访问。

Server 上的多个 Gateway 共享实例、local 作业和 Slurm 查询缓存。退出某个 Gateway 不会终止 Server 上的 local 作业。Server 退出会清理 local 作业和在途文件传输，Slurm 作业仍由调度器管理。

## 在本机运行隔离作业

使用上面的 `dev` 配置。Gateway 直接启动本机的 `farexec rpc`，local 后端再通过 bwrap 执行作业。把以下内容追加到本机的 `executor.toml`，将 `metadata_storage` 替换为当前用户独占的可写绝对目录。修改配置后重启 Gateway 以重新建立 RPC 连接。

```toml
[instances]
metadata_storage = "/absolute/path/to/instances"
workspace_mount = "/workspace"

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
| `instance_create` | `{"target":"remote://dev","name":"demo"}` |
| `instance_update` | `{"target":"remote://demo@dev","description":"本机测试"}` |
| `instance_list` | `{"target":"remote://dev"}` |
| `job_start` | `{"target":"remote://demo@dev","command":"echo ready && sleep 2 && pwd > result.txt && cat result.txt","yield_time_ms":0}` |
| `job_list` | `{"target":"remote://dev"}` |
| `job_poll` | `{"job":"<job>","cursor":"<cursor>","wait_for":"completion","yield_time_ms":5000}` |
| `job_cancel` | `{"job":"<job>"}`（仅在希望中止任务时调用） |

`yield_time_ms` 限制本次调用的等待时间，`timeout_ms` 限制作业运行时间。 `job_start` 和 `job_poll` 默认等待输出。设置 `wait_for="completion"` 可在预算内继续等待终态。local 作业首次只有少量输出时，会在剩余预算内多等最多 40 ms，短任务通常能同时返回退出码和输出。Slurm 的零等待轮询返回已确认的状态和可用日志，同时在后台刷新。轮询至作业进入终态且 `output_eof` 为真。command 模式下，local 作业和日志只在原 RPC 连接上可查。socket 模式下，能访问同一 Server 的客户端均可查询和取消 local 作业，断线后作业继续运行。工作区文件跨调用保留，独立沙箱内的 `/tmp` 不共享。

新作业使用 8 位小写 Base32 随机串。local ID 形如 `j-k4m7q2vz`，Slurm ID 形如 `20261221-k4m7q2vz`，日期为 UTC。传输引用形如 `transfer://b5t3ny2x/k4m7q2vz`。请保存完整的 `job` URI 用于查询和取消。

查询命令作业时给 `job_list` 指定远端或实例 URI。省略 `target` 只列出当前 Gateway 的传输任务。local 作业将标准输出和错误输出合并，每个作业只保留最近 256 KiB，单次轮询最多读取 64 KiB。若游标指向的内容已被覆盖，结果中会包含 `truncated=true`。作业结束后，从返回最后一页起约 1 分钟回收剩余日志，未读完的日志最多保留 30 分钟。每个 local 执行器在所属 RPC 连接或共享 Server 上最多为已完成作业保留 16 MiB 日志，超过时先回收已读完的日志，同类按完成顺序回收。每个 local 执行器在所属 RPC 连接或共享 Server 上最多保留最近完成的 4096 条摘要，淘汰摘要也会释放对应日志。摘要保留期间，轮询仍会返回作业状态和退出码，`output_expired=true` 表示日志已回收。需要完整或长期保存的日志请写入工作区。

作业结束后可以在 Executor 所在主机上直接查看持久文件。此命令继承标准流并返回程序退出码，不创建作业记录。

```sh
./farexec exec demo -- cat /workspace/result.txt
```

### 分开存储工作区和作业记录

默认把工作区存为 `<instances.metadata_storage>/<实例名>/workspace/`。要把工作区和实例元数据放在不同的目录或文件系统，可在 Executor 的配置中设定独立根目录。

```toml
[instances]
metadata_storage = "/absolute/path/to/instances"
workspace_storage = "/absolute/path/to/workspaces"
workspace_mount = "/workspace"
share_workspaces = true
```

设定 `workspace_storage` 后，工作区位于 `<workspace_storage>/<实例名>/`，实例元数据和 Slurm 记录仍在 `metadata_storage` 下。两个根目录须互不包含，且各级父目录不能有符号链接。已有实例需要在停止相关作业和 Executor 后，将旧 `workspace/` 的内容迁到对应的新目录，然后再切换配置。

`share_workspaces` 默认关闭。开启后，同一 Executor 下的 local 和 Slurm 作业可以从 `/workspaces/<实例名>/` 读取所有工作区，包括归档实例。自己的工作区仍可通过 `/workspace` 写入。共享挂载会看到源文件的后续更改，适用于彼此信任的实例。文件读写工具及传输端点继续按指定实例访问。运行 Slurm 时，计算节点需要通过相同路径访问两个根目录。

## 提交 Slurm 作业

在远端 `executor.toml` 的 local 配置后添加一个具名的 Slurm 执行器。下例使用集群默认分区，并允许调用者申请 1 至 8 个 CPU。可在 `sbatch_command` 中设置分区、账户、walltime 和其他站点参数。

```toml
[executors.batch]
type = "slurm"
sbatch_command = ["sbatch", "--no-requeue", "--cpus-per-task={cpus}"]

[executors.batch.resources]
cpus = { default = 1, min = 1, max = 8 }
```

提交时设置 `executor="batch"`，可选 `options={"cpus":4}`。Slurm 的运行期限由站点的 walltime 决定。`timeout_ms` 仅适用于 local。返回的作业引用形如 `job://demo@dev/batch/<id>`，可在新连接上通过 `job_poll` 续读日志。`job_list` 在启用 Slurm 的远端合并持久作业和当前连接的 local 作业。

Slurm 作业目录使用 `<instances.metadata_storage>/<实例名>/jobs/<执行器>/{active,done}/<job_id>/`。终态持久化后目录移入 `done`，作业引用保持有效。`job_list(target=..., status="active")` 只查排队、运行和提交结果未确认的作业。历史分页根据目录名中的 UTC 日期跳过较早记录。升级前请等旧目录布局中的活跃 Slurm 作业结束，并留存需要的历史记录。新布局从 `active/` 和 `done/` 读取记录。

提交准备中断可能留下与 `active/` 同级的 `.prepare-<job_id>/`，这些目录不参与作业列表和归档检查。若旧版在 `active/` 中留下缺少 `job.json` 的目录，列表和归档会报告存储错误。请先按作业 ID 在调度器和记账记录中核对 Comment，确认提交情况后再处理遗留目录。

Slurm 站点需要 `sbatch`、`squeue`、`sacct`、`scancel` 和允许用户读取自己作业的记账服务，`AccountingStoreFlags` 须包含 `job_comment`。站点须确保 FarExec 作业不会被自动或手动重排队。示例通过 `--no-requeue` 请求禁用自动重排队，管理员还需核对站点策略。提交端和计算节点需共享实例目录，并能访问相同路径下的 FarExec 二进制和远端配置。登录节点和计算节点之间的共享文件系统需要支持跨节点的 `flock` 互斥和原子重命名。升级时请先退出仍在使用旧版提交流程的 Executor。

默认隔离适用于 local 和 Slurm。站点可通过 `[isolation].command` 提供 bwrap 命令及基础参数，控制 rootfs、环境变量、网络等行为。完整示例及 Slurm 参数边界见 [设计文档](DESIGN.md)。

## 在实例中读写和编辑文件

沿用上面的 `demo` 实例。命令报告的 `/workspace/result.txt` 对应 `remote://demo@dev/workspace/result.txt`。文件名含空格、`#` 或 `%` 时，优先使用目录列表返回的 `uri`。

| 工具 | 参数 |
|---|---|
| `file_read` | `{"path":"remote://demo@dev/workspace/"}` |
| `file_write` | `{"path":"remote://demo@dev/workspace/src/settings.txt","content":"workers=2\nmode=local\n"}` |
| `file_read` | `{"path":"remote://demo@dev/workspace/src/settings.txt","offset":1,"limit":1}` |
| `file_edit` | `{"path":"remote://demo@dev/workspace/src/settings.txt","expected_version":"<version>","edits":[{"oldText":"workers=2","newText":"workers=4"}],"dry_run":true}` |

将 `<version>` 替换成读取结果中的 `version`。预览后使用**原文件版本**并将 `dry_run` 改为 `false` 提交。版本冲突时先重新读取。批量替换对同一份原文精确匹配，任意一项缺失、重复或重叠都会拒绝整批修改。删除文本时显式填写 `"newText":""`。差异摘要最多 8 KiB，`diff_truncated=true` 表示只展示了部分变化。

文件工具面向不超过 512 KiB 且无 NUL 的 UTF-8 文本。分页从 1 开始，文本按行、目录按条目计数。每页默认 200 项，文本每页最多 128 KiB，单行超过此限制时会报错。用 `next_offset` 继续读取，文本的 `version` 始终代表整个文件。编辑请求经过 JSON 编码后仍受 4 MiB 的 RPC 消息上限约束。

写入和编辑仅支持持久工作区。相同实例上的 FarExec 文件写操作串行执行，文件传入、直接运行的命令及其他外部写入者不参与这把锁，请由调用方协调目标路径，避免并发覆盖。如果写入结果未知，先用 `file_read` 核对内容与版本，避免重复执行。

## 传输目录与二进制文件

在同一远端创建第二个实例 `copy`，然后调用 `file_transfer`。以下示例从 `demo` 中复制之前创建的目录和文件。跨远端时只需把目标换成另一台已配置远端的实例 URI。

```json
{
  "source_base": "remote://demo@dev/workspace",
  "target_base": "remote://copy@dev/workspace/import",
  "files": ["src", "result.txt"],
  "yield_time_ms": 0
}
```

成功后目标实例内应有 `/workspace/import/src/settings.txt` 和 `/workspace/import/result.txt`。要只复制源目录的内容，使用 `["."]`。`files` 是字面相对路径列表，不展开通配符，也不做 URI 解码。默认遇到同名文件会失败；设置 `overwrite: true` 可替换冲突文件，保留无关文件。

| MCP 调用 | 行为 |
|---|---|
| `job_list()` | 列出当前 Gateway 的传输任务 |
| `job_poll(job="<transfer URI>", wait_for="completion", yield_time_ms=5000)` | 最多等待 5 秒，返回状态和累计 tar 字节数 |
| `job_cancel(job="<transfer URI>")` | 请求终止中转，随后轮询确认终态 |

使用返回的 `transfer://` 引用在同一 Gateway 内查询。每个 Gateway 保留最近完成的 1024 条传输摘要。列表按提交时间倒序排列，游标对应的记录已淘汰时需重新查询第一页。只有 `succeeded` 表示传输成功。`bytes_transferred` 是 Gateway 中转的 tar 字节数，包括归档头和填充。目标写满时，目标端仍可能读完归档，因此应以最终状态判断是否写入成功。失败、取消或 Gateway 退出后，目标可能已有部分文件，重试前请先核对。当前没有目录回滚、断点续传或跨 Gateway 恢复。

### 启用本地上传和下载

`file://` 默认关闭。在 Gateway 的 `config.toml` 中显式列出允许读写的本地绝对目录，然后重启 Gateway。建议使用专用的交换目录。

```toml
[transfer]
local_roots = ["/absolute/path/to/exchange"]
```

上传时把 `source_base` 设为 `file:///absolute/path/to/exchange`，下载时把 `target_base` 设为该目录或其子目录。至少一端须为实例。使用本地端点时，Gateway 所在主机需要 Linux、GNU tar，以及同时支持 `--bind-fd` 和 `--disable-userns` 的 bwrap。可用 `bwrap --help` 核对这两个参数。`local_roots` 及其父目录不能包含符号链接；本地端点仅支持传输普通文件和目录，拒绝符号链接、源端硬链接和特殊文件。

### 归档

最后可调用 `instance_archive(target="remote://demo@dev")`。归档为不可逆的只读封存，重复调用成功。运行中的命令、文件写入、传入和 Slurm 提交会阻止归档。归档后仍可读取和导出，不能再提交命令、写入、编辑或导入。使用 `instance_list(target="remote://dev", archived=true)` 查看归档实例。

归档会检查实例下各执行器的持久活动记录，包括已从配置中移除的执行器。排队、运行或正在取消的作业会阻止归档。调度器查询失败、作业身份不明确或检查期间新增活动时，请稍后重试。归档不会自动取消作业或等待作业结束。

如果 `squeue` 和 `sacct` 均成功查询且未找到对应作业，距离提交和最近一次状态确认都已满 5 分钟后，允许归档。此时保留历史记录，不推断提交是否成功。该规则依赖站点能够完整返回当前用户的作业及 Comment。归档前请确认站点查询范围和记账延迟适合这一规则。
