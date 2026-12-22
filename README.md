# agy-codex-swarm

在**正常的原生 `agy /swarm`** 中无缝加入 Codex CLI 成员——**直接开 `agy`，敲 `/swarm xxx` 就行**。

- **零启动器依赖**：执行一次 `agy-codex-swarm install` 后，平时直接运行正常 `agy`，在任意项目、任意对话里输入 `/swarm ...` 即可添加 `codex` 或 `codex-*` 成员；非 swarm 对话零侵入，退出 `agy` 时后台按需守护进程自动清理。
- **100% 原生 Roster 与双向唤醒**：`codex` / `codex-*` 在 `Alt+S` 中实时显示原生 `● working` ↔ `○ waiting`、真实 Codex 模型名、计入顶部 `M waiting`、支持按 `Enter` 查看轨迹，支持原生 `@mention` 双向唤醒与执行中 `turn/steer` 实时插话。
- **动态 Codex 模型选择 & 无多余限制**：
  - 所有沙箱权限、默认模型、reasoning effort 默认直接沿用你的 `~/.codex/config.toml`；
  - 没有任何人为的 `max-turns`、`max-tools`、`max-front`、`timeout` 硬上限；
  - 支持 `swarm(action="models")` 实时发现本机 Codex 模型、支持同一局里给不同 `codex-*` 成员动态指定不同模型与推理强度（如 `gpt-6.3-astra:high`），并支持原生 `swarm(action="model")` 中途热切换（保留 Codex 线程上下文）。

## 快速开始（推荐：正常 `agy` 直接用 `/swarm`）

需要 macOS、Go 1.25+、已登录的 `agy` CLI 与 `codex` CLI。

```sh
go build -o bin/agy-codex-swarm .
# 安装时会自动查询 `agy models` 并选中最便宜的轻量中继模型（例如 gemini-helium-low）
./bin/agy-codex-swarm install
# 如需手动指定或关闭中继模型覆盖：
# ./bin/agy-codex-swarm install --relay-model gemini-4-hydrogen-low
# ./bin/agy-codex-swarm install --relay-model inherit
```

安装完成后，像平时一样直接启动 `agy`：

```sh
agy
```

在对话里直接用原生 `/swarm` 即可，例如：
- `/swarm 让 codex 和 gemini 一起评审这个项目的架构`
- `/swarm 让 codex-arch 用 gpt-6.3-astra:high 做设计，codex-test 用 gpt-6.2-sol 写测试`
- 中途想换模型或移除成员，直接让 Coordinator 用原生 `swarm(action="model", name="codex", model="...")` 或 `swarm(action="kill", name="codex")`。

查看状态或卸载：

```sh
./bin/agy-codex-swarm status
./bin/agy-codex-swarm uninstall
```

## 可选：直接命令行启动模式

如果需要一次性隔离运行、输出 `--monitor-file` / `--trace` 或临时指定可选限制（默认全部为 `0` = 不限制）：

```sh
./bin/agy-codex-swarm --project "$PWD" '检查项目入口并向 @gemini 发送评审意见'
```

## 架构概览

| 文件 | 职责 |
|---|---|
| `board.go` | 轻量 Go Board 状态机，严格对齐 `agy` 原生 `board.jsonl` / `members.json` 结构与 `@mention` 规则 |
| `codex.go` | 异步 `codex app-server --stdio` JSON-RPC 2.0 客户端：支持 `model/list` 动态模型发现、按成员/按 turn 切模型、并发动态工具、`serverRequest/resolved` 取消与 `turn/steer` |
| `orchestrator.go` | 统一团队状态机与 Hook 编排器：处理 `codex` / `codex-*` 成员的原生 `PreInvocation` 推理、`PreToolUse` 原样中继与 `PostInvocation` 停泊 |
| `daemon.go` | `install` / `uninstall` / `status` 与按需懒启动的 per-swarm `_daemon`（监听父 `agy` PID，退出即自动清理） |
| `hook.go` | `0600` Unix Socket + `0600` 密钥文件鉴权与零字节透传 `_hook` 客户端 |
| `env.go` & `main.go` | CLI 入口及直接启动模式下的 `--gemini_dir` 零污染覆盖层 |

## 测试与验收

```sh
go vet ./...
go test -race ./...
go build -o bin/agy-codex-swarm .
AGY_OFFLINE_BIN="$(command -v agy)" go test -race -count=1 -run TestContractNativeSwarm .
# 裸 agy + install + /swarm + 动态选模型/中途切模型端到端验收
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode bare
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode normal --conflict
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode repeat
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode steer
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode builtin
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode kill
```
