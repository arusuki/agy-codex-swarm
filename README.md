# agy-codex-swarm

[![macOS](https://github.com/arusuki/agy-codex-swarm/actions/workflows/ci.yml/badge.svg)](https://github.com/arusuki/agy-codex-swarm/actions/workflows/ci.yml)
[![Linux](https://github.com/arusuki/agy-codex-swarm/actions/workflows/linux.yml/badge.svg)](https://github.com/arusuki/agy-codex-swarm/actions/workflows/linux.yml)

在**正常的原生 `agy /swarm`** 中无缝加入 Codex CLI 成员——**直接开 `agy`，敲 `/swarm xxx` 就行**。

- **原生会话**。安装一次后直接启动 agy。首次添加成员（包括 Gemini）、查询模型或恢复已有团队时启动守护进程。父 agy 退出后自动清理进程和套接字。
- **成员协作**。用 Alt+S 查看原生 Roster 和模型标签，按 Enter 打开成员轨迹。支持点名唤醒和执行中的 `turn/steer`。
- **模型选择**。`swarm(action="models")` 在本局首次请求时查询 Codex 模型。添加成员时可指定模型和推理强度，例如 `gpt-6.3-astra:high`。新模型从同一线程的下一次 `turn/start` 生效。切换时省略推理强度会恢复线程启动时的配置，未配置时使用模型默认值。

## 快速开始（推荐：正常 `agy` 直接用 `/swarm`）

支持 macOS 和 Linux 的 x86-64（`amd64`）及 ARM64（`arm64`）。先安装并登录 `agy` 和 `codex` CLI。从 [GitHub Releases](https://github.com/arusuki/agy-codex-swarm/releases/latest) 下载对应的 `agy-codex-swarm-<系统>-<架构>.tar.gz` 和 `SHA256SUMS`。Linux 包使用 `linux`，macOS 包使用 `darwin`。将两个文件放在同一目录，校验后解压并安装。Hook 会记录程序的绝对路径，请保留安装位置。

```sh
(
  set -e
  case "$(uname -s)" in
    Linux) os=linux ;;
    Darwin) os=darwin ;;
    *) exit 1 ;;
  esac
  case "$(uname -m)" in
    arm64|aarch64) arch=arm64 ;;
    x86_64) arch=amd64 ;;
    *) exit 1 ;;
  esac
  archive="agy-codex-swarm-$os-$arch.tar.gz"
  if command -v sha256sum >/dev/null; then
    grep -F "  $archive" SHA256SUMS | sha256sum -c -
  else
    grep -F "  $archive" SHA256SUMS | shasum -a 256 -c -
  fi
  mkdir -p "$HOME/.local/bin"
  tar -xzf "$archive" -C "$HOME/.local/bin" agy-codex-swarm
  "$HOME/.local/bin/agy-codex-swarm" install
)
```

也可以用 Go 1.25+ 从源码构建。

```sh
go build -o bin/agy-codex-swarm .
# 安装时查询 `agy models`，按内置优先级选择轻量中继模型（例如 gemini-helium-low）
./bin/agy-codex-swarm install
# 如需手动指定或明确继承协调者模型
# ./bin/agy-codex-swarm install --relay-model gemini-4-hydrogen-low
# ./bin/agy-codex-swarm install --relay-model inherit
```

安装完成后，像平时一样直接启动 `agy`。

```sh
agy
```

可以在对话里试用下面的指令。
- `/swarm 让 codex 和 gemini 一起评审这个项目的架构`
- `/swarm 让 codex-arch 用 gpt-6.3-astra:high 做设计，codex-test 用 gpt-6.2-sol 写测试`
- 中途想换模型或移除成员，直接让 Coordinator 用原生 `swarm(action="model", name="codex", model="...")` 或 `swarm(action="kill", name="codex")`。

以下命令分别查看状态和卸载。若使用预编译包，请将 `./bin/` 换成 `~/.local/bin/`。

```sh
./bin/agy-codex-swarm status
./bin/agy-codex-swarm uninstall
```

## 工作区、审批和故障处理

- `workspace="branch"` 或 `"share"` 使用 agy 为该成员创建的目录。目录缺失、指向主项目或与成员 Hook 的 cwd 冲突时停止该成员。默认的 `inherit` 沿 `added_by` 继承创建者的工作目录。例如，在分支中工作的 Gemini 添加 Codex 助手时，两者共享该分支。请避免并发编辑同一个文件。
- 安装模式下，`agy --conversation <ID>` 恢复团队后，点名 Codex 成员会通过 `thread/resume` 接回原线程。桥接层在 `~/.gemini/agy-codex-swarm/<成员会话 ID>.json` 保存会话和线程 ID、工作目录、模型、推理强度和已读位置。文件权限为 `0600`，卸载时保留。旧会话缺少记录，或成员身份、工作目录不匹配时，桥接层会停用该成员并提示协调者另取名字添加。
- 按组名执行 `kill` 会根据原生 Roster 的终止状态和成员会话 ID 回收进程。同名前缀的其他活跃成员可以继续工作。
- 默认沙箱、模型、推理强度和审批策略由 Codex 配置决定。桥接层没有交互式审批界面，需要用户审批的请求会被拒绝。Codex 的原始 stderr 只在本机内存中缓存，模型提示和共享消息使用简短错误信息。
- 安装模式要求明确的中继配置。旧版通过省略 `relay_model` 表示继承的安装需要重新运行 `install --relay-model inherit`。配置缺失、损坏或桥接不可用时，新的 Codex 添加和切换请求会被拒绝。只有明确的模型错误才触发候选切换。候选按模型 ID 筛选，未查询实时价格。
- 等待回复时，建议发帖后直接结束回合。Codex 的 `swarm_wait` 在直接调用和 Code Mode 中都立即返回。有未读点名时按 `next=read_board` 读板，否则按 `next=finish_turn` 结束回合。中继完成发帖后由原生 agy 调用 `swarm_wait` 停泊。下一次唤醒在同一线程开启新回合，每次 `turn/start` 都计入 `--max-turns`。
- Codex 的 `post_message` 先返回 `queued`。桥接层按收到工具请求的顺序暂存帖子，只有 Codex 通过 `item/completed` 确认成功的帖子才会转交原生中继。正常回合结束后，读板和发帖的迟到回执共用 1 秒等待时间。即使在 `turn/start` 返回前取消，桥接层也会保留已确认的帖子，放弃未决项。
- 如果发帖回执超时，中继会在已确认的帖子之后发送一条 `@coordinator` 提示，说明扣留的帖子数量，不包含原文。即使本轮没有其他帖子，这条提示也会触发原生点名。若原调用已失效，桥接层只在协调者下次调用时提示。请核对看板后再决定是否需要补发。
- 原生 agy 发帖后才有真实序号并唤醒成员。重试前，桥接层会从该帖首次发送前的看板序号开始，按发送者和正文核对是否已经落板。中继连续三次未获原生发帖确认时，帖子留在本局内存，Roster 标为 `[unsent]`。请在退出前重新点名该成员以重试。进程退出后无法恢复未发送队列。
- 执行期间，桥接层会按成员异步发送 `turn/steer`，只提示新消息的序号、发送者和读板起点。提醒本身不推进已读位置。请调用 `read_board` 获取正文，并按 `next_since` 和 `has_more` 翻页。即使没有新的未读点名，桥接层仍接受原生唤醒，包括首次任务、模型切换和重启恢复。
- `read_board` 的 `head` 是最新已提交序号。只有收到匹配线程、回合和调用 ID 的成功 `item/completed` 回执，桥接层才确认该页已读。失败、取消或超时的读板请求不会推进游标。按序号读过的消息也会参与提醒去重，已读位置只推进到连续读完的最后一条。
- 取消正在执行的回合后，桥接层会等待 Codex 确认该回合结束，再复用同一进程。若 10 秒内无法确认，会停止该成员，避免旧回合影响后续任务。
- 等待写入 Codex 的 RPC 可以取消。`turn/steer` 和工具回复一旦开始写入，即使当轮结束或单次请求被取消，桥接层也会写完当前 JSON 帧，以便下一轮复用同一进程。单条 JSON 写入管道超过 10 秒，或读取的单行达到 32 MiB 上限时，桥接层会停用并回收该成员进程。管道写入超时不限制模型的推理时长。
- 只有 agy 写入 `board.jsonl`。桥接层仅更新 `members.json` 的 `model` 和 `last_read_seq`。桥接进程争用目录锁时，按成员名和会话 ID 合并最新标签与最高已读序号，在后台重试。本进程的未读判断立即生效。守护进程退出时若仍未取得锁，重启后会从通过校验的线程绑定中恢复模型和已读进度。
- 写入前会重新检查成员身份和原始文件内容。外部写入者未必使用同一把目录锁，检查和替换之间仍有很短的竞争窗口。

## 直接命令行启动模式

直接启动支持 `--monitor-file`、`--trace` 和临时限额。未传 `--relay-model` 时沿用前台模型，显式传 `auto` 可使用轻量候选。会话超时、回合、工具和 token 限额默认关闭。两种启动方式默认给 agy 的 PreInvocation Hook 配置 86400 秒超时。直接启动设置会话超时后，Hook 超时取 300 秒和会话超时加 60 秒中的较大值。

```sh
./bin/agy-codex-swarm --project "$PWD" '检查项目入口并向 @gemini 发送评审意见'
```

## 架构概览

| 文件 | 职责 |
|---|---|
| `board.go` | 轻量 Go Board 状态机，严格对齐 `agy` 原生 `board.jsonl` / `members.json` 结构与 `@mention` 规则 |
| `codex.go` | 异步 `codex app-server --stdio` JSON-RPC 2.0 客户端：支持 `model/list` 动态模型发现、按成员/按 turn 切模型、并发动态工具和回合取消 |
| `delivery.go` | 按回合收集动态工具回执，按成员串行发送异步点名提醒 |
| `orchestrator.go` | 统一团队状态机与 Hook 编排器：处理 `codex` / `codex-*` 成员的原生 `PreInvocation` 推理、`PreToolUse` 原样中继与 `PostInvocation` 停泊 |
| `daemon.go` | `install` / `uninstall` / `status` 与按需懒启动的 per-swarm `_daemon`（监听父 `agy` PID，退出即自动清理） |
| `recovery.go` | 保存和校验每个 Codex 成员的线程绑定，恢复会话时重建已读位置和模型选择 |
| `hook.go` | `0600` Unix Socket + `0600` 密钥文件鉴权与零字节透传 `_hook` 客户端 |
| `env.go` & `main.go` | CLI 入口及直接启动模式下的 `--gemini_dir` 零污染覆盖层 |

## 测试与验收

端到端用例还需要 Python 3 和 tmux。脚本使用临时 HOME、真实 CLI 和本机回环模型桩。工作区用例会在临时 Git 仓库运行 Codex 沙箱命令，需要系统允许启动该沙箱。

GitHub Actions 在 Intel macOS、Linux amd64 和 Linux arm64 原生运行器上分别运行格式检查、`go vet`、带竞态检测的 Go 测试（含两项原生契约测试）和全部 24 个端到端场景。CI 使用 agy 1.5.18 与 Codex CLI 0.179.0。macOS arm64 版本由 Intel macOS 运行器交叉编译，只做构建和架构检查，不在 Apple Silicon 上运行测试。Linux 版本使用 `CGO_ENABLED=0` 静态链接。要为已有版本补构建 Linux 包，可在 Linux 工作流中手动指定 `source_tag`，例如 `v0.3.0`。

```sh
go vet ./...
AGY_OFFLINE_BIN="$(command -v agy)" go test -race -count=1 ./...
go build -trimpath -ldflags="-s -w" -o bin/agy-codex-swarm .
bash tests/e2e.sh bin/agy-codex-swarm
```

单独复现一个场景时可使用 `python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode restart`。`repeat` 验证连续三轮共用一个线程，`steer` 验证提醒不含正文且读板后不会额外开启回合，`resume` 检查回合限额，`restart` 退出并重新启动 agy，`nested` 由 Gemini 首次添加 Codex 助手。其余参数组合见 [tests/e2e.sh](tests/e2e.sh)。

`code-cancel` 和 `code-finish` 分别模拟显式取消后台 cell 和结束回合时自动取消。两项测试都在下一次点名前检查原生看板中的消息内容与顺序，再验证新回合读到了点名并重新停泊。
