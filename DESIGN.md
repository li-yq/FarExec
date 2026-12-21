# farexec 多远端执行系统设计草案

**版本** v0.6 · **日期** 2026-12-18 · **状态** 分阶段实现中

`farexec` 让 AI 编程助手通过一组 MCP 工具在多台远端主机上执行命令、编辑文件和传输数据。本文面向本地 Gateway、远端 Executor 和执行后端的实现者。各远端可以独立实现相同接口。

文中用 **已确定** 标识已接受的设计，用 **建议** 标识可供首版实现采用的细节，用 **待定** 标识尚需单独设计的问题。示例使用虚构的远端别名 `alpha` 和 `beta`，路径、资源参数和时间值仅用于说明接口。

**实现进度** 参考实现已提供通用作业管理、两段式作业路径、自定义隔离命令和 Slurm 后端。启用方法及集成测试见 [README](README.md)。

## 1. 要解决的问题

同一个 Agent 需要在一次对话中操作多台服务器或计算集群。用户在本地配置中注册远端后，所有支持 MCP 的客户端都可通过 `farexec` 使用同一组 `remote_*` 工具。其他客户端可通过 MCP 适配器接入。

典型流程如下。

1. Agent 调用 `remote_list()` 离线查看远端，再分别查询 `remote://alpha` 和 `remote://beta` 的详细说明，选择或创建实例。
2. 从 `remote://prep@alpha` 向 `remote://run@beta` 传输代码和配置。若传输仍在进行，在同一 Gateway 中轮询至成功。
3. 在目标实例向 Slurm 提交长作业，保存作业 URI 和日志游标。等待期间仍可读取任一远端上的其他文件。
4. 关闭对话，稍后从使用相同远端配置的另一个客户端查询该 Slurm 作业，继续读取日志。

**第一版不做** 动态能力协商、每个实例常驻的文件服务、交互式终端、任务完成推送、跨集群工作流编排、增量同步或断点续传。共享 Executor 支持 HTTP over TCP 或 Unix socket。

## 2. 架构与责任边界

**已确定** 仅在 Agent 与 Gateway 之间使用 MCP。Gateway 与 Executor 使用固定的 JSON-RPC 2.0 方法集，文件批量传输走独立的 tar 字节流。

```text
MCP 客户端或适配器
  │ MCP stdio
  ▼
farexec gateway（管理传输任务与进度）
  ├── file:///…                          本地文件
  ├── alpha ── ssh -T ── farexec rpc ── prep, ...
  └── beta  ── ssh -T ── farexec rpc ── run, ...

每台远端按需打开的通道
  rpc    stdin  → JSON Lines 请求      stdout → JSON Lines 响应
  pull   argv   → base 与文件列表      stdout → tar
  push   stdin  → tar                  退出状态 → 解包结果
```

| 组件 | 职责 |
|---|---|
| Agent / Harness | 选择目标、调用工具、根据结果继续工作或稍后恢复 |
| Gateway | 加载远端配置、解析 URI、管理连接、转换工具参数和结果、限制模型输出、拆分长等待、管理异步传输和流式中转 |
| Executor | 管理实例、解释实例路径、执行文件操作、校验资源参数、隔离任务、提交和查询作业、读写归档流 |
| 执行后端 | 按远端策略直接运行进程或通过调度器（如 Slurm）提交作业，决定资源限制与任务的存活条件 |

**建议的参考实现** 使用 Go 单二进制，按子命令选择 Gateway、Executor 或内部 helper。Gateway 与参考 Executor 可以共享请求和结果类型，其他实现只需符合公开约定。编程语言、存储布局、调度器和沙箱实现不进入协议。

SSH 模式下一条活跃 RPC 连接可对应一个 Executor 进程，多个实例共享它。空闲实例只保留文件和元数据。文件操作可按次启动 `bwrap + helper`，传输可按次启动 `bwrap + tar`。Slurm 作业由调度器承载，local 作业由提交它的 RPC 进程管理。多个 Gateway 可能同时连接同一远端。

### 2.1 参考 Executor 的内部边界

| 模块 | 职责 |
|---|---|
| 实例管理 | 管理实例元数据、工作区和归档状态，解析实例的持久挂载及默认目录 |
| 隔离 | 根据实例配置启动指定程序，连接标准流并传递退出状态。接口可替换，首版只实现 bwrap |
| 作业管理（Job Manager） | 解析默认执行器，按名称路由提交、查询和取消，统一结果并合并各后端的作业列表和分页 |
| 执行后端（Backend） | 校验资源选项，分配本后端的作业 ID，负责执行、状态、日志、取消和所需的持久化 |

**已确定** 远端 Executor 进程可同时提供多个具名执行器。`exec.*` 统一经过 Job Manager。local 后端在当前 RPC 进程内管理子进程和日志，Slurm 后端管理共享存储中的作业记录及调度器交互。连接关闭时清理所属 local 进程，已提交的 Slurm 作业继续由调度器管理。实例管理不解析后端记录，也不调用调度器。

```text
exec.start → 作业管理 → local                    → 实例内执行 → bwrap → shell
exec.start → 作业管理 → Slurm → sbatch → 计算节点 → 实例内执行 → bwrap → shell
fs.*                                            → 实例内执行 → bwrap → 文件 helper
pull/push                                       → 实例内执行 → bwrap → tar
```

Executor 可用 `[instances].workspace_storage` 将工作区存为 `<workspace_storage>/<instance>/`，实例元数据和 Slurm 记录仍位于 `instances.metadata_storage`。省略该配置时保留实例内嵌的 `workspace/`。在独立工作区根目录下，`share_workspaces = true` 为 local 和 Slurm 作业额外提供只读的 `/workspaces/<instance>/`。此开关适用于同一信任范围的实例。共享的是文件的实时视图，归档实例仍在其中可读。两套后端继续将当前实例的工作区以原路径挂载，文件工具和传输端点维持按实例访问。

**已确定** 参考实现提供底层入口 `farexec exec INSTANCE [--workdir ABSOLUTE_DIR] -- PROGRAM [ARGS...]`。它加载实例配置，按原始参数启动程序，继承标准流并返回退出状态。该入口不创建作业记录，也不处理排队、日志或等待。它与 MCP 的 `remote_exec` 分属不同层次。

```bash
farexec exec prep -- ls -la /workspace
farexec exec prep --workdir /workspace -- bash -c 'python main.py'
```

local、文件 helper 和 tar 可以直接调用相同的内部执行函数。Slurm 后端在实例外提交作业，由计算节点运行 `farexec exec`，因此计算节点也须能访问可执行文件、配置和实例工作区。用户命令由实例内的 shell 解释，文件 helper 和 tar 直接接收参数数组。底层标准流供内部调用使用，不增加 MCP 交互式输入。

## 3. 配置、命名和路径

### 3.1 远端注册

项目名和参考实现的可执行文件名均为 `farexec`。MCP 客户端只需注册一次本地 Gateway。以下示例使用常见的 `mcpServers` 配置格式。

```json
{
  "mcpServers": {
    "farexec": {
      "command": "farexec",
      "args": ["gateway"]
    }
  }
}
```

**建议** 使用 `~/.config/farexec/config.toml` 保存远端配置。每个 `command` 数组定义启动前缀，Gateway 按需追加 `rpc`、`pull` 或 `push` 及其参数。本地 `description` 提供简短的离线说明。

```toml
[remotes.alpha]
transport = "command"
command = ["ssh", "-T", "alpha", "farexec"]
escape = "posix"
description = "用于数据准备的远端。"

[remotes.beta]
transport = "command"
command = ["ssh", "-T", "beta", "farexec"]
escape = "posix"
description = "支持批处理作业的远端。"

[rpc]
poll_wait_ms = 5000
request_timeout_ms = 15000
submit_timeout_ms = 45000

[tools]
default_yield_time_ms = 10000
max_yield_time_ms = 300000

[transfer]
local_roots = []
```

Gateway 可以直接启动本地命令，也可以经 SSH 启动远端命令。主机、身份、跳板和连接复用交给 OpenSSH 配置。SSH 目标只来自配置，工具参数不能指定任意启动命令。登录脚本应保持非交互 stdout 干净。

**已确定** 每个远端必须显式设置 `transport`。选择 `socket` 时使用 `url`，禁止设置 `command` 和 `escape`。选择 `command` 时必须显式设置 `escape`。缺失或未知值在加载配置时拒绝。Gateway 始终按原样使用受信任的 `command` 前缀，仅对追加的子命令及每个参数应用以下规则，不根据程序名猜测传输方式。

| `escape` | 追加参数的处理 | 适用条件 |
|---|---|---|
| `"none"` | 直接追加原始 argv | 本地程序或保持参数边界的包装器 |
| `"posix"` | 将每个参数独立引用为一个 POSIX shell 单词 | OpenSSH 或将参数拼接后恰好交给一次兼容 shell 解析的包装器 |

例如直接启动本地 Executor 时可用以下配置。

```toml
[remotes.dev]
transport = "command"
command = ["/usr/local/bin/farexec"]
escape = "none"
description = "本机测试环境。"
```

### 3.2 远端配置与发现

**已确定** 远端配置按名称启用执行后端。`executor` 选择配置名，`type` 指定实现类型。下例是 `beta` 的参考配置，与本机示例使用相同的配置字段。

```toml
[server]
instructions = "./instructions.md"

[instances]
metadata_storage = "/data/instances"
workspace_mount = "/workspace"

[isolation]
type = "bwrap"
command = [
    "bwrap", "--unshare-all", "--die-with-parent", "--new-session",
    "--ro-bind", "/data/rootfs", "/",
    "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp",
    "--clearenv", "--setenv", "HOME", "/workspace",
    "--setenv", "PATH", "/usr/bin:/bin",
]

[execution]
default = "local"

[executors.local]
type = "local"

[executors.batch]
type = "slurm"
sbatch_command = [
    "sbatch", "--no-requeue", "--partition=cpu",
    "--cpus-per-task={cpus}", "--mem={memory_mb}M", "--time={minutes}",
]

[executors.batch.resources]
cpus = { default = 1, min = 1, max = 32 }
memory_mb = { default = 4096, min = 512, max = 65536 }
minutes = { default = 60, min = 1, max = 1440 }
```

删除整个 `executors.batch` 配置及其子表即可仅启用 local，此时启动不依赖 Slurm。可用不同名称注册多个同类型的后端。默认名称必须已配置。省略 `executor` 时使用该默认值，显式指定未知名称时拒绝请求。Gateway 原样转交 `options`，由远端校验并映射到后端参数。

- `remote_list()` 只读取本地配置，返回各远端的 URI 和简短描述，不建立连接。
- `remote_list(target="remote://beta")` 连接指定远端，调用无参数的 `describe` RPC。Executor 读取 `instructions` 指向的完整说明，相对路径以远端配置文件所在目录为基准。Gateway 合并本地描述与远端说明，连接或读取失败时返回 URI、本地描述和明确错误。
- 说明应覆盖默认工作目录、默认及可用后端、shell、资源选项及单位、限制和断线行为。首版不缓存说明，也不根据说明动态生成工具或协商能力。

#### 3.2.1 管理员命令与 FarExec 参数

**已确定** 管理员提供受信任的命令前缀，FarExec 只追加实现接口所需的参数。两者均按 argv 执行。工具调用方只能提供已声明的资源值，不能追加任意 bwrap 或 Slurm 参数。

- **隔离** 省略 `isolation.command` 时沿用内置默认值。自定义时，远端命令、文件 helper 和传输共用该前缀。FarExec 追加工作区的读写或只读 FD 挂载、必要的 helper 挂载和 `--as-pid-1`、`--chdir`、`--` 及程序参数。`fs.read` 和 `pull` 只读挂载工作区，命令、`fs.write/edit` 和 `push` 使用可写挂载。Gateway 的 `file://` 隔离另见第 6.2 节。
- **站点策略** 管理员决定 rootfs、网络、设备、用户、环境和进程隔离。自定义模式不再由 FarExec 无条件清空环境或自动注入设备变量。管理员应避免传入凭据，并提供 helper 运行所需的 PID namespace、`/proc` 和挂载位置。需要动态处理环境时可使用站点包装程序。
- **提交** 管理员通过 `sbatch_command` 配置分区、账户、资源、walltime 和环境导出。FarExec 管理回执格式、关联标识、输出文件及打开模式和批处理脚本。站点命令须按这些约定提交一个普通批处理作业。作业数组和异构作业留待后续。首版通过 `PATH` 查找 `squeue`、`sacct` 和 `scancel`。
- **资源** 首版使用整数占位符。加载配置时核对占位符、范围及默认值。提交时，缺省项取 `default`，没有默认值的项必须提供。拒绝未声明的选项、非整数和越界值。远端将校验后的十进制数替换到对应参数中，保持参数边界。上例仅传入 `cpus = 4` 时得到 `--cpus-per-task=4`、`--mem=4096M` 和 `--time=60`。不需要显式 walltime 的站点可同时删去 `--time` 和 `minutes` 声明。

### 3.3 URI

**已确定** MCP 工具使用 URI 寻址，远端为 `remote://<remote>`，实例及文件为 `remote://<instance>@<remote>[/absolute/path]`。路径从实例文件系统的根 `/` 开始。`instances.workspace_mount` 决定工作区在沙箱内的挂载点，默认值为 `/workspace`。命令省略 `workdir` 时在该挂载点启动。

| 输入 | 含义 |
|---|---|
| `remote://alpha` | 远端，用于发现、实例管理和跨实例作业查询 |
| `remote://prep@alpha` | 实例本身，用作 `target` |
| `remote://prep@alpha/` | 实例根目录 |
| `remote://prep@alpha/workspace/src/main.py` | 实例内绝对路径 `/workspace/src/main.py` |
| `file:///path/to/project` | Gateway 所在环境可访问的本地目录，仅用于传输 |

**路径一致性** 是 Executor 的接口承诺。若实例中的命令报告 `/workspace/src/main.py`，Agent 应能按路径段编码后拼到实例 URI 后读写。执行、文件操作和传输应看到同一组持久挂载和权限。每次沙箱独有的 `/tmp` 等临时内容不保证跨调用可见。

**已确定** 远端别名匹配 `[a-z0-9][a-z0-9._-]*`，实例名匹配 `[A-Za-z0-9][A-Za-z0-9._-]*`，均要求整串匹配。路径段按 UTF-8 百分号编码，例如文件名 `a #1%.txt` 写成 `a%20%231%25.txt`。URI 不含密码、端口、查询串或 fragment。按路径段解码一次，拒绝 NUL、编码后的路径分隔符与越界路径。文件列表中的成员是字面文件名，不进行 URI 解码。Gateway 将远端 URI 拆成目标连接、实例名和绝对路径，Executor 无需知道用户给它起的别名。

### 3.4 信任边界

沿用普通 MCP Server 的部署模型。用户通过账户、文件权限、容器或沙箱隔离 Agent 与凭据，首版不要求独立 Gateway daemon。若两者拥有相同宿主权限，Gateway 无法单独保证密钥不可读。

Gateway 不向模型返回私有连接配置、环境凭据或完整 SSH 命令。启用 `file://` 时应确认 Gateway 的本地可访问范围，尤其当它比 Agent 拥有更多权限时。本地端点可禁用。启用时仅允许在配置的本地根目录范围内读写，包括解析链接和解包时的实际访问。远端实例隔离和资源限制始终由 Executor 执行。

## 4. Agent 工具与远端操作

**已确定** 首版共 13 个工具，`remote_instance_update` 仅修改描述。表中 `?` 表示可选字段。RPC 方法名为草案，具体请求和错误字段在实现前随示例固定。

| MCP 工具 | 核心参数 | Gateway 下游操作 |
|---|---|---|
| `remote_list` | `target?` | 无参数读本地配置，指定远端时调用 `describe` |
| `remote_instance_list` | `target, archived?` | `instance.list` |
| `remote_instance_create` | `target, name, description?` | `instance.create` |
| `remote_instance_update` | `target, description` | `instance.update` |
| `remote_instance_archive` | `target` | `instance.archive` |
| `remote_read` | `path, offset?, limit?` | `fs.read` |
| `remote_write` | `path, content, expected_version?` | `fs.write` |
| `remote_edit` | `path, edits, expected_version?, dry_run?` | `fs.edit` |
| `remote_exec` | `target, command, workdir?, executor?, options?, yield_time_ms?, wait_for?, timeout_ms?` | `exec.start`，按预算继续 `exec.poll` |
| `remote_poll` | `job, cursor?, yield_time_ms?, wait_for?` | 按 URI 调用 `exec.poll` 或查询 Gateway 传输 |
| `remote_jobs` | `target?, status?, limit?, cursor?` | `exec.list` 或 Gateway 传输列表 |
| `remote_cancel` | `job` | 按 URI 调用 `exec.cancel` 或停止 Gateway 传输 |
| `remote_transfer` | `source_base, target_base, files, overwrite?, yield_time_ms?` | Gateway 启动异步传输，使用独立 `pull` / `push` 或本地端点 |

### 4.1 实例和文件

实例列表和创建使用远端 URI 作为 `target`，更新、归档和命令执行使用实例 URI。实例属于远端，生命周期独立于 Agent 会话。创建或列出实例时返回实例 URI、描述、默认工作目录和归档状态。**建议** 同名创建返回冲突。

归档不可逆，重复调用成功。归档保留工作区和作业记录，允许查询、读取和导出。local 执行、文件写入、`push` 和 Slurm 提交持有共享活动锁，归档尝试非阻塞获取独占锁。提交从持久化意图前到保存回执后都持锁。计算节点实际执行期间也持共享锁。

归档先检查活动锁，再释放锁查询所有持久执行器的 `active/` 记录。查询绕过本连接的缓存和分页，核对作业身份及提交集群。活动、歧义或查询失败时拒绝归档，由调用方重试。若完整队列及记账查询均无匹配，距离提交和最近确认均满 5 分钟后，允许保留未确认记录并归档。重新获得独占锁后，复核剩余活动记录与检查前一致，再原子更新元数据。调度器查询期间不持有独占锁。

文件工具使用完整 URI 指定 `path`，支持分页读取、整文件写入和批量文本替换。

- `remote_read` 读取文本或列出目录。建议文本行号从 1 开始，`limit` 表示最多读取的行数。返回版本标识、实际范围和截断提示。版本标识对应整份文件快照。目录按条目分页，返回类型、原始名称和编码后的 URI。对超长单行明确报告超限，大文件与二进制数据使用传输工具。
- `remote_write` 创建或整体覆盖文件。建议自动创建缺失的父目录，并返回新版本。
- `remote_edit` 在一份文件快照上匹配所有 `oldText`。要求编辑列表和匹配串非空，匹配唯一、精确且互不重叠，不隐式转换换行符，任一项失败则整批不写入。成功返回 diff 和新版本。预览模式只返回拟议变化。

以下示例在 `alpha` 的 `prep` 实例中预览对示例脚本的两处修改。

```json
{
  "path": "remote://prep@alpha/workspace/src/main.py",
  "edits": [
    {"oldText": "workers = 2", "newText": "workers = 4"},
    {"oldText": "retries = 1", "newText": "retries = 3"}
  ],
  "dry_run": true
}
```

**参考实现** Gateway 将文件 URI 拆为 `instance` 和实例内绝对路径 `path`，其余参数沿用工具字段。Executor 按请求启动 bwrap 并在其中运行文件 helper。文件内容和替换文本通过标准流中的 JSON 传递。读取时只读挂载工作区，归档后也允许读取。写入和编辑仅面向持久工作区，不支持 `file://`。

- `fs.read` 返回 `kind`、`offset`、`count` 和分页信息。行号与目录条目序号从 1 开始，默认每页 200 项。还有内容时用 `next_offset` 续读。文件返回 `content` 和整文件 SHA-256 版本，目录返回 `entries`，Gateway 为每个条目补充 URI。
- `fs.write` 返回新版本。`fs.edit` 返回差异、版本和预览标志。预览时版本对应拟议内容，再次提交应沿用读取时的版本。空字符串是合法的新内容，精确匹配不转换换行符。文本文件上限为 512 KiB。
- 目录和符号链接不能作为写入目标。提供 `expected_version` 时，文件缺失或版本不符均拒绝提交。使用同目录临时文件和原子替换，保留已有文件的权限位。每个实例上的文件工具写操作通过跨进程锁串行执行，锁覆盖版本检查和替换。文件传入、运行中的命令和直接修改宿主文件的程序不参与这把锁，不能据此保证与它们并发时不会覆盖修改。

### 4.2 作业 URI 与可见范围

**已确定** 命令作业使用 `job://<instance>@<remote>/<executor>/<id>`。调用方原样保存并传回 `job`。Gateway 根据远端别名选择连接，将 `instance`、`executor` 和 `job_id` 分别传给 `exec.poll` 和 `exec.cancel`。即使提交时省略 `executor`，作业结果也要带上实际选中的配置名。

| 任务 | URI 示例 | 管理者与恢复范围 |
|---|---|---|
| local | `job://prep@alpha/local/j-k4m7q2vz` | Executor 内存管理，stdio 仅当前连接可见，socket 由同一 Server 的客户端共享 |
| Slurm | `job://run@beta/batch/20261218-k4m7q2vz` | Slurm 后端，使用同一远端映射和执行器名称跨连接、跨客户端恢复 |
| 传输 | `transfer://b5t3ny2x/k4m7q2vz` | 启动它的 Gateway 进程，`b5t3ny2x` 标识该次进程生命周期 |

新 ID 的随机段使用 8 位小写 Base32（40 位随机数）。local 和传输在各自管理器中对保留的记录查重。传输 URI 的第一段在 Gateway 启动时生成，第二段按任务生成。Slurm 按 UTC 日生成带日期的 ID。在准备目录占用该 ID 后，依次检查 `active` 和 `done`，重名时在调用 `sbatch` 前重新生成。调度器 Comment 直接使用 `farexec-<job_id>`。目录查重仅覆盖同一实例和执行器，跨实例恢复时仍须核对调度器的匹配结果。

执行器名和 ID 各占一个非空路径段，遵循第 3.3 节的路径编码规则。后端自行生成 ID，在同一实例和执行器下不得复用。Gateway 不解析 ID 中的日期或连字符。Slurm 原生 JobID 由后端另存。首版假定执行器名称稳定，删除或改名后按未知执行器处理，不迁移旧引用，也不回退到默认执行器。

local 支持异步运行、轮询和取消，Gateway 不因空闲回收仍有活跃 local 作业的连接。stdio 连接结束时 Executor 清理所属进程。socket 客户端断线后可重连同一 Server 并继续查询 local 作业。Server 退出时清理这些作业。无法查询时明确报告不可用，不推断退出状态。

`remote_jobs` 根据 `target` 选择查询范围。

| 调用 | 范围 |
|---|---|
| `remote_jobs(target="remote://beta")` | 该远端所有实例，调用 `exec.list` 时省略实例名 |
| `remote_jobs(target="remote://run@beta")` | 仅该实例，向 `exec.list` 传入实例名 |
| `remote_jobs()` | 仅当前 Gateway 管理的传输，无远端 RPC |

无参数时明确标注 `scope=gateway_transfers`。每页返回任务 URI、状态、实际可见范围和下一页游标，末页无后续游标。远端列表覆盖可恢复的远端作业和所属 Executor 中的 local 作业。stdio 使用当前连接的 Executor，socket 使用共享 Server 的 Executor。Socket 游标绑定 Server 生命周期。可用 `status` 筛选、`limit` 限制每页条数。续页时保持查询范围和筛选条件不变，传入上页的 `next_cursor` 作为 `cursor`。列表游标与日志游标不可混用。

**建议** 列表返回摘要，包含作业标识、状态、提交时间和已知的起止时间、退出码。按提交时间倒序排列，同一时间按实例名、执行器名和作业 ID 稳定排序。轮询结果另含输出、日志游标和 EOF。列表查询不消费日志。`status="active"` 覆盖排队、运行和提交结果未确认的作业。该过滤与单独查询 `queued` 或 `running` 一样，只读取 `active/`。查询历史时先按 `done/` 下目录名的日期倒序筛选，再读取入选日期的作业记录。续页以提交时间及实例、执行器和作业 ID 为边界。

### 4.3 作业和等待

**已确定** 命令执行支持限时等待。第一版不提供运行中的 `remote_stdin` 和交互式 PTY。初版参数表也暂不包含一次性 stdin，脚本可通过文件提供输入。后者如有需要可独立增加。

| 时间参数 | 控制范围 | 到期行为 |
|---|---|---|
| `yield_time_ms` | Agent 愿意为这次工具调用等待的时间 | 返回已知状态、作业引用和可用输出，保留任务 |
| `poll_wait_ms` | 单个远端 `exec.poll` 最长等待时间 | 返回最新状态，Gateway 决定是否继续 |
| `request_timeout_ms` | 普通 RPC 的通信预算，默认继承调用方期限 | 报告通信超时，作业状态可能仍需查询 |
| `submit_timeout_ms` | `exec.start` 的 RPC 通信预算，默认继承调用方期限 | Slurm 提交默认最多等待 30 秒，回执保存另有最多 5 秒。RPC 超时后可查询作业列表 |
| `timeout_ms` | 任务本身的运行期限 | local 从进程启动起计时。首版 Slurm 收到此参数时拒绝提交 |
| 调度器 walltime | 集群分配计算资源的使用期限 | 由站点固定、通过 `options` 暴露或采用集群默认值，不从 `timeout_ms` 换算 |

**建议** `yield_time_ms=0` 表示取得提交或传输启动回执后立即返回。负值报错，超过上限则按上限等待。提交本身仍需时间。Gateway 以剩余等待预算决定每一轮 `poll` 的长度，单次 RPC 超时应留出网络和处理余量。Gateway 的工具等待上限应与各 harness 的 MCP 超时相适配，拆分内层等待无法延长外层调用期限。

- `wait_for="output"` 在有新输出、传输字节数增加或进入终态时返回。`wait_for="completion"` 可忽略中间日志，等到终态或预算耗尽。两者均应返回可继续查询的结果。`remote_exec` 与 `remote_poll` 均支持此参数，默认等待输出。local 作业首批输出未满一页时，在剩余预算内最多多等 40 ms，以便同时返回短任务的终态。
- 取消工具等待仅停止后续轮询，允许在途请求自行到期。主动终止任务使用 `remote_cancel`。收到取消请求和已确认任务终止应可区分。
- Gateway 不在没有调用时主动唤醒 Agent。需要恢复监控时，由客户端再次调用 `remote_poll` 或 `remote_jobs`。
- 命令日志由远端管理，首版将 stdout、stderr 汇入同一输出流。对工具调用方，`cursor` 是不透明的续读位置。只推进到已交付内容的末尾，截断时返回继续读取的标记。作业已结束和日志已读完是两个独立条件。日志来源已关闭，且该游标之后没有其他可读内容时返回 `output_eof=true`。等待完成期间跳过的内容不得推进调用方的游标。local 终态日志最多保留 30 分钟，首次返回输出末页后缩短为最多约 1 分钟。每个 RPC 连接或共享 Server 内的每个 local 执行器为终态日志保留 16 MiB，超过时优先回收已读完的日志，同类按完成顺序回收。摘要仍保留时可查询作业元数据，返回 `output_expired=true`，并在请求的游标落后于末尾时设置 `truncated=true`。

`remote_transfer` 和传输的 `remote_poll` 由 Gateway 本地执行限时等待，不调用 `exec.poll`。传输进度是累计值，无需传入日志游标。

### 4.4 命令作业状态

**已确定** 命令作业统一使用以下六种状态，local 直接启动进程，跳过 `queued`。传输沿用第 6.3 节的独立状态。首版不增加 `reason` 字段。

| 状态 | 含义 | 终态 |
|---|---|---|
| `queued` | 已提交，等待执行 | 否 |
| `running` | 正在执行、暂停或仍在收尾 | 否 |
| `exited` | 命令退出，包括普通非零退出，保留已知的 `exit_code` | 是 |
| `cancelled` | 已确认取消 | 是 |
| `timed_out` | 已确认超过运行期限或调度器时间限制 | 是 |
| `failed` | 已确认执行环境或调度器导致失败，如节点故障或内存耗尽 | 是 |

Gateway 和后端按同一张表判断终态。`wait_for="completion"` 在 `queued` 和 `running` 时均可继续等待。`cancel_requested` 只表示已请求取消，最终状态以实际结果为准。查询失败不会把作业变为 `failed`。未取得退出码时返回 `exit_code=null`。

## 5. Gateway 与 Executor 通信

### 5.1 命令入口

command transport 支持本地命令和 SSH stdio。参考实现用 `farexec gateway` 启动本地 MCP 服务。Gateway 调用以下三个远端通道入口（第 2.1 节的 `exec` 供执行层使用），实际实现应通过参数数组启动进程。

```text
farexec rpc
farexec pull --instance ID --base ABSOLUTE_DIR -- FILES...
farexec push --instance ID --base ABSOLUTE_DIR [--overwrite]
```

常规请求在同一条 RPC 连接上并发执行，通过 JSON-RPC 的 `id` 关联请求和响应，允许乱序返回。读循环不能等待单个长轮询结束后才处理下一条请求。写入同一 stdout 时保持每条消息完整，持续消费 stderr，避免管道写满。

**已有标准与本项目约定** 消息遵循 [JSON-RPC 2.0](https://www.jsonrpc.org/specification)。stdio 使用 UTF-8 JSON Lines，每行一个完整请求或响应。首版只需单请求和响应，不依赖通知、双向调用或 MCP 初始化。RPC stdout 仅承载 JSON，诊断信息写 stderr。每条编码后的 JSON 消息上限为 4 MiB（不含行分隔符）。双方在发送前检查长度，输出分页须为 JSON 转义和外层字段预留空间。单次请求超时只停止等待该请求，丢弃迟到响应，不重置整条连接或重放请求。底层连接断开或协议损坏时才使该通道失效。通信断开时，Gateway 在同一预算内最多重试一次发现、实例列表、读文件和文件编辑预览。对可能已送达的修改和提交请求保留结果未知的提示。作业查询与取消在当次调用中保持原连接范围。

SSH 使用非 PTY 通道。OpenSSH 会把远端命令交给远端 shell 解析。实现需区分本地 argv 和 SSH 远端参数转义，逐参数保留空格、引号和特殊字符。按第 3.1 节配置处理，`ssh -T` 只禁用 PTY。POSIX 模式下空串编码为 `''`，字面值 `it's here` 可表示为 `'it'\''s here'`。拒绝含 NUL 的参数。受信任前缀中的远端程序路径及固定参数由管理员负责引用。用户提交的 `command` 作为 JSON 数据交由 Executor 在实例内执行。

### 5.2 在目标实例提交作业

假设第 6 节的传输已完成，且 `beta` 的使用说明定义了 `batch` 执行后端及 `cpus` 选项。Agent 可用以下参数调用 `remote_exec`。

```json
{
  "target": "remote://run@beta",
  "command": "python src/main.py --config configs/default.yaml",
  "workdir": "/workspace",
  "executor": "batch",
  "options": {"cpus": 4},
  "yield_time_ms": 1000
}
```

Gateway 选择 `beta` 的连接，将实例名与命令发送给远端。`exec.start` 只负责提交，Gateway 控制工具等待，按剩余预算发起短轮询。以下各行依次展示一次提交和后续一次查询的请求与响应，字段名和日志形式为建议。

```jsonl
{"jsonrpc":"2.0","id":41,"method":"exec.start","params":{"instance":"run","command":"python src/main.py --config configs/default.yaml","workdir":"/workspace","executor":"batch","options":{"cpus":4}}}
{"jsonrpc":"2.0","id":41,"result":{"instance":"run","executor":"batch","job_id":"20261218-k4m7q2vz","status":"queued","exit_code":null,"output":"","next_cursor":"0","output_eof":false,"cancel_requested":false}}
{"jsonrpc":"2.0","id":42,"method":"exec.poll","params":{"instance":"run","executor":"batch","job_id":"20261218-k4m7q2vz","cursor":"0","wait_ms":900,"wait_for":"output"}}
{"jsonrpc":"2.0","id":42,"result":{"instance":"run","executor":"batch","job_id":"20261218-k4m7q2vz","status":"running","exit_code":null,"output":"Ready\n","next_cursor":"6","output_eof":false,"cancel_requested":false}}
```

Gateway 将作业标识与远端别名组装为 URI 交给客户端。下一次会话可将上次保存的 Slurm 作业引用和日志位置交给 `remote_poll`。

```json
{
  "job": "job://run@beta/batch/20261218-k4m7q2vz",
  "cursor": "6",
  "yield_time_ms": 30000,
  "wait_for": "completion"
}
```

### 5.3 故障与重试边界

| 情况 | 建议行为 |
|---|---|
| 命令正常启动但退出码非零 | 返回任务结果、退出码和日志，保留查询能力 |
| 参数错误、目标不存在、权限不足 | 返回明确错误，在修正之前不自动重试 |
| 查询期间 SSH 断开 | Slurm 可重连后以原引用和最后确认的 cursor 恢复。local 按第 4.2 节处理 |
| 创建、写入、编辑或提交后未收到响应 | 明示结果未知，先查询状态或核对版本，避免盲目重放 |
| 调度器暂时查不到作业 | 保留作业引用，报告状态未确认，不据此判定失败或重新提交 |
| 并发修改命中文件版本冲突 | 保留现有文件，要求重新读取后再决定修改 |

JSON-RPC 的 `id` 仅用于关联本次请求和响应。首版 Gateway 不自动重放 `exec.start`，MCP 客户端无需生成去重键。Slurm 后端可按第 5.4 节找回已提交的作业。若 Gateway 未收到作业引用，可通过 `remote_jobs` 核对远端记录。恢复已有记录无法保证再次调用 `remote_exec` 时不会重复提交。

### 5.4 Slurm 后端

#### 5.4.1 部署条件与作业记录

**已确定** 提交端可运行 `sbatch`、`squeue`、`sacct`、`scancel`。站点须启用 accounting，在 `AccountingStoreFlags` 中包含 `job_comment`，并允许当前用户查询自己的作业记录和 Comment。站点须确保 FarExec 作业不会被自动或手动重排队。每次提交只对应一次作业分配。登录节点和计算节点共享实例工作区及作业目录。计算节点能访问 `farexec`、远端配置及配置引用的挂载源。

Slurm 后端在工作区外持久化作业记录和日志，换用登录节点后可从共享存储恢复。作业引用用于近期跟踪。需长期保留的日志、结果和检查点由用户命令写入实例工作区，后续通过文件工具访问。首版不自动清理作业记录。

Executor 在 `<instances.metadata_storage>/<instance>/jobs/<executor>/.prepare-<job_id>/` 写入并同步 `run.sh`、`output.log` 和 `job.json`，再将整个目录原子移入 `active/<job_id>/`。同步两个父目录后才调用 `sbatch`。准备中断遗留的临时目录不参与列表和归档检查。已发布的作业缺少记录时，列表和归档均报告存储错误。日期使用 UTC 的 `YYYYMMDD`。提交结果未确认的记录留在 `active`。终态或拒绝记录写入磁盘后，作业目录原子移动到同级 `done/` 中，原作业 URI 和日志游标仍然有效。批处理脚本用明确的程序和配置路径调用 `farexec exec`，保留参数边界和退出状态。用户命令只交给实例内的 shell 解释。计算节点启动时读取当时的站点配置和工作区，首版不保存配置或工作区快照。

#### 5.4.2 提交与回执恢复

**已确定** 先记录提交意图，再调用 `sbatch`。后端用 Comment 关联远端记录与调度器作业。提交意图属于后端内部记录，尚未确认调度器接收时不能报告 `queued`。

1. 校验实例和资源，分配 FarExec 作业 ID，保存标识、提交时间和关联值，准备脚本和日志路径。
2. 在站点命令后追加 `--parsable`、`--comment=<token>`、`--output=<absolute-log-path>`、指向同一文件的 `--error`、`--open-mode=append` 和脚本路径。
3. 解析回执中的 Slurm JobID 和可选的集群名，持久化回执后再返回作业引用。明确拒绝提交时返回错误。
4. 若调度器可能已接收作业但回执缺失，后续查询按用户、提交时间范围和 Comment 在队列及记账中查找。只有唯一匹配时才补记回执。暂时无记录、查询失败或匹配不唯一时保留提交意图，明确报告结果未确认，禁止据此重提。

Slurm JobID 可能复用。恢复状态和取消前应核对目标身份，不能仅凭历史数字 ID 取消作业。身份不明时拒绝取消。

#### 5.4.3 状态刷新和失败处理

**已确定** 状态刷新与日志读取独立。只在有请求时刷新，复用已确认的终态。每个 Executor 进程按配置的执行器和集群合并并发刷新，批量查询需要更新的作业。查询缓存随连接进程保留。若其他进程已持久化更新的观察结果，丢弃本连接旧的查询错误。

| 查询结果 | 处理 |
|---|---|
| `squeue` 返回可识别的当前状态 | 更新缓存。`COMPLETING` 仍在收尾。记账确认 `PREEMPTED` 后返回 `failed` |
| 作业离开控制器记录，或仍需核实退出码 | 用 `sacct` 查询作业分配记录，结合状态、退出码和信号判断结果。Slurm 仅报告无信号的批处理非零退出时，FarExec 返回 `exited` 及退出码，启动脚本和沙箱的错误也可能走这一路径 |
| 记账尚未同步或状态无法识别 | 保留作业引用和上次确认的结果，报告状态未确认，稍后再查 |
| 控制器或记账服务超时、不可达 | 限制单次查询时间，失败后延长刷新间隔，成功后恢复正常频率。退避期间仍可读取日志 |

**参考实现** 每批刷新先用 `squeue -h -t all -o "%i|%T|%k|%V|%S"` 查询当前用户的队列。对仍需记账确认的作业，用 `sacct -X -n -P` 批量查 JobID、状态、退出码、Comment 和时间。未知 ID 的恢复使用覆盖提交时刻的记账时间范围，再匹配 Comment。解析时区分无匹配记录与命令失败。

**参考实现** 零等待轮询在后台发起刷新，并立即返回当前快照或状态未确认错误。已有可信状态时，`remote_poll` 随日志返回上次确认的状态及 `poll_error`。没有可信状态时，轮询返回查询错误。`remote_jobs` 仍会列出未确认收到回执的作业引用，此时摘要包含 `poll_error`，待确认后再提供 `status`。

**建议初值** 活跃作业每 5 秒最多刷新一次，单次调度器查询上限 5 秒，连续失败时从 5 秒开始指数退避至 60 秒。等待新输出时可每 500 毫秒检查一次文件。实际等待还受本次 RPC 剩余预算约束。这些数值待集群验证。

#### 5.4.4 输出与续读

**已确定** Slurm 在计算节点打开输出文件，`farexec exec` 和实例内程序继承标准流。登录节点从共享目录按游标读取合并日志，无需将作业目录挂载进实例，也无需为每次读日志查询调度器。首版不额外运行日志转发进程或依赖 `exit.json`。

**建议** 提交前创建空日志，按文件字节偏移续读。排队或运行期间暂时读到文件末尾时，保持 `output_eof=false`。确认终态后重新打开文件并继续分页，按第 4.3 节的条件判断 EOF。读失败、文件意外缩短或尾部可见性未确认时，不静默重置游标或报告已读完。重新打开文件能否看到所有尾部写入取决于共享文件系统，须在目标环境验证。

## 6. 跨环境传输

**已确定** 使用 `source_base`、`target_base` 和 `files` 指定传输范围。文件列表直接通过命令行参数传递。远端在隔离环境内调用系统 tar，Gateway 在两远端之间流式中转归档并统计字节数。第一版不解析 tar 格式，不实现 glob、成员重命名、压缩协商或增量同步。

### 6.1 工具行为

下例从 `alpha` 的 `prep` 实例选取 `src`、`configs` 和 `README.md`，传到 `beta` 的 `run` 实例。两端均以 `/workspace` 为基准目录，保留相对目录结构。

```json
{
  "source_base": "remote://prep@alpha/workspace",
  "target_base": "remote://run@beta/workspace",
  "files": ["src", "configs", "README.md"],
  "overwrite": false,
  "yield_time_ms": 5000
}
```

| 参数或选择 | 语义 |
|---|---|
| `yield_time_ms` | 本次等待预算，耗尽后传输继续 |
| 两端 base | 均为绝对目录 URI。至少一端是实例。支持远端到远端、本地上传及下载 |
| `files` | 非空相对路径数组。目录递归处理，保留成员相对路径 |
| `["dataset"]` | 复制目录本身，在目标 base 下得到 `dataset/` |
| `["."]` | 复制源 base 的内容到目标 base，可借此改变外层目录名 |
| `["*.csv"]` | 寻找字面名为 `*.csv` 的成员，不展开通配符 |
| `overwrite` | 默认 `false`，已有文件冲突应报告失败。`true` 允许覆盖，不删除目标端其他成员 |

源目录须已存在，目标目录可按需创建。拒绝空成员名、绝对成员名、NUL 和 `..` 路径段。列表超过系统参数长度时应拆分列表或改用目录。文件改名可在成功传输后单独执行 `mv`，调用方需自行处理名称冲突。

Gateway 对同一实例比较两端基准目录下的所选路径，拒绝重叠，避免把输出递归复制到输入中。别名、符号链接和挂载关系可能让不同路径指向同一存储，调用方也应避免选择重叠的目录。

### 6.2 数据通道

与 RPC 连接分离，避免大文件阻塞常规请求。以下省略 SSH 连接选项，显示 Gateway 为上例打开的两条通道，图中为转义前的逻辑参数。

```text
ssh -T alpha farexec pull --instance prep --base /workspace -- src configs README.md
                                      │ stdout
                                      ▼
                           Gateway 有界缓冲中转
                                      │ stdin
                                      ▼
ssh -T beta farexec push --instance run --base /workspace
```

在各自隔离环境中调用 GNU tar 的示意命令如下。

```bash
# pull 端，stdout 只承载 tar 归档
tar -C /workspace -cf - -- src configs README.md

# push 端，从 stdin 解包，默认不覆盖已有文件
tar -C /workspace -xf - --no-same-owner --keep-old-files
```

示例中的两个远端均通过第 2.1 节的实例执行入口运行 tar，沿用实例挂载及权限，不再额外创建目录级 namespace。`base` 是路径基准，实例隔离决定实际访问边界。保留成员路径校验、tar 默认路径保护和覆盖检查，源端不主动解引用符号链接。对 `file://` 端点，Gateway 必须保证读取和解包都受本地允许目录约束，包括链接和特殊文件带来的越界风险。单独使用 `tar -C` 不提供隔离，无法保证边界时禁用相应本地端点。

参考实现的 `transfer.local_roots` 默认为空，此时禁用 `file://`。启用时配置 Gateway 主机上的绝对目录。Gateway 在本机使用 bwrap 运行 GNU tar，源目录只读挂载，接收端使用可写挂载。没有可用的隔离环境时拒绝操作。远端之间的传输不依赖 Gateway 主机安装 bwrap。

Gateway 保持两端 stderr 畅通，复制完毕后关闭接收端 stdin 并等待两端退出。只有复制过程和两端命令均成功才报告成功。任一端失败时停止另一端并回收进程，报告失败阶段、已传字节数和目标可能存在的部分写入。首版不承诺目录级回滚。

### 6.3 异步传输与取消

**已确定** Gateway 在后台管理两端进程和中转。若第 6.1 节的调用等待五秒后仍未完成，可返回以下结果。

```json
{
  "job": "transfer://b5t3ny2x/k4m7q2vz",
  "status": "running",
  "bytes_transferred": 536870912
}
```

状态为 `running`、`succeeded`、`failed` 或 `cancelled`。`bytes_transferred` 是累计中转的 tar 字节数，不代表已落盘大小。无需预扫描总量。同一 Gateway 内可继续调用 `remote_poll`。省略 `target` 调用 `remote_jobs` 可分页查询传输记录。

```json
{
  "job": "transfer://b5t3ny2x/k4m7q2vz",
  "yield_time_ms": 30000,
  "wait_for": "completion"
}
```

取消工具等待不影响传输。`remote_cancel(job="transfer://b5t3ny2x/k4m7q2vz")` 请求停止中转并清理两端进程，确认终止后才报告已取消，并提示目标端可能存在部分写入。Gateway 退出后无法恢复该任务，重新传输前需核对目标目录。

## 7. 待定问题和实现顺序

### 7.1 待定问题

第 5.4 节给出首版 Slurm 设计。以下事项仍待验证或留待后续版本。

| 主题 | 需要解决的问题 |
|---|---|
| 提交恢复 | 验证 Comment 的查询范围及记账延迟。跨连接去重和 Gateway 自动重试留待后续 |
| 状态与日志 | 在目标版本核实状态和退出码映射、日志尾部可见性和合理的退避参数 |
| 多 Executor 并发 | 验证共享存储上的记录更新及锁语义。在目标集群验证归档与提交、排队及计算节点启动之间的互斥 |
| 保留策略 | 持久记录和日志的清理。每条连接的每个 local 后端保留最近完成的 4096 条摘要，每个 Gateway 保留最近完成的 1024 条传输摘要 |
| 协议细节 | 查询错误与部分结果的表达、混合列表游标、输出上限及版本兼容规则 |
| CLI 与扩展 | 统一规划面向用户的 CLI 命令体系，再考虑实例和作业管理命令。远端说明缓存、受限 Host Exec 和其他隔离实现留待后续 |

### 7.2 推荐实施阶段与验收场景

下表列出分阶段验收场景。可在本机用 local 和 bwrap 验证文件工具及传输，并在具备记账服务的 Slurm 环境验证调度和恢复。

| 阶段 | 交付范围 | 验收场景 |
|---|---|---|
| 1. 通信与发现 | 本地注册、URI、`describe`、RPC 分发 | 离线列出全部描述，指定远端不可达时保留描述并报告错误。同名实例按远端正确路由。验证两种转义模式对空串、空格、单引号、换行和 shell 特殊字符的往返，缺少模式时拒绝加载。单次 RPC 超时后同一连接仍可处理新请求。长轮询期间短请求可先返回，stdout 污染有明确诊断 |
| 2. 实例与 local | bwrap、`farexec exec`、可配置后端 | 无 Slurm 时仅配置 local 即可运行，未知后端被拒绝。等待到期后可继续轮询，断线后旧引用不会误命中新作业 |
| 3. 调度与查询 | 通用作业管理、具名执行器、Slurm 提交与恢复 | 验证默认执行器、含连字符的名称、混合列表分页和单实例筛选。排队中继续等待，重启 Gateway 后恢复 Slurm 日志，其他连接的 local 作业不可见 |
| 4. 文件工具 | 实例内读写、分页、批量编辑 | local 和 Slurm 报告的持久文件路径均可直接读取，权限与传输一致。重复匹配、重叠编辑和旧版本请求均不改动原文件 |
| 5. 文件传输 | 本地与远端、跨远端异步中转 | 覆盖 `.`、目录、空格、引号、前导短横线、冲突和本地链接越界。等待到期可列出并轮询进度，显式取消提示部分写入。断流、写满或旧 Gateway 引用不会误报成功 |
| 6. 客户端接入 | 通过不同 harness 完成第 1 节流程 | 用一个客户端提交 Slurm 作业，另一个客户端恢复查询。新增已部署的远端只修改 Gateway 配置，工具名称和数量保持不变 |

**建议的 Slurm 验收** 离线模拟回执丢失、记账延迟、查询超时、批量刷新和退避，确认查询异常不会触发重提或错误取消。再用真实 Slurm 验证资源模板、非零退出、排队中取消、运行超时、跨连接续读和末页 EOF。在目标共享文件系统上核对已交付日志与最终文件，覆盖空日志及大于一页的末次输出。

### 7.3 Socket Server

共享 Server 沿用 Executor 配置。监听地址和可选 Bearer 令牌由 `farexec server --listen ADDRESS [--token TOKEN | --token-file PATH]` 指定。单个监听地址可以是 `http://host:port` 或 `unix:///absolute/path`。无令牌时启动告警，连接该地址的客户端可访问所有能力。TCP 使用明文 HTTP，跨主机访问可由外部工具转发。

| 方法与路径 | 请求 | 成功响应 |
|---|---|---|
| `POST /rpc` | 单个 JSON-RPC 2.0 消息，最多 4 MiB | JSON-RPC 响应，通知返回 204 |
| `POST /pull` | JSON 对象 `instance`、`base`、`files`，最多 4 MiB | tar 流及 `FarExec-Status: succeeded` Trailer |
| `PUT /push` | 查询参数 `instance`、`base`、`overwrite`，请求体为 tar 流 | 完整读取并成功解包后返回 204 |

Gateway 复用 HTTP 连接池，持续以流方式中转 tar 并记录进度。源端成功 Trailer、完整流和目标端成功响应缺一不可。目标端可能在失败前已写入部分文件。传输取消关闭两端数据流，HTTP Server 释放对应沙箱和活动锁。相同 Server 的控制请求及传输共享 Executor，仍按工作区并发和归档规则协调。Server 生命周期内可恢复 local 作业，Slurm 作业继续使用持久状态。
