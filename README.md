# agy-codex-swarm

在**单个原生 `agy /swarm` 交互会话**中无缝混编 Gemini 与 Codex CLI 成员。

- **原汁原味的原生 `/swarm`**：Coordinator 与 Gemini 成员直接使用 `agy` 原生的 `swarm`、`read_board`、`post_message`、`swarm_wait` 工具、原生 `Alt+S` Board/Roster 与 `/agents` 树，无需第二套后台 `agy`、无需假 Gemini 服务器、无需轮询脚本或 MCP 替代工具。
- **100% 原生 Roster 状态**：任何命名为 `codex` 或 `codex-*` 的 swarm 成员会自动由 `codex app-server` 驱动，在 `Alt+S` 中实时显示原生 `● working` ↔ `○ waiting`、真实 Codex 模型名、原生计入顶部 `M waiting`，支持按 `Enter` 查看工作摘要，并支持原生双向 `@mention` 唤醒与执行中 `turn/steer` 实时插话。
- **零项目目录污染**：优先通过 `--gemini_dir` 临时覆盖层加载会话级 Hook 与 Skill，保留已有 Google 登录、用户全局配置与项目 `.agents`，不修改工作区文件。

## 构建与运行

需要 macOS、Go 1.25+、已登录的 `agy` CLI 与 `codex` CLI。

```sh
go build -o bin/agy-codex-swarm .
bin/agy-codex-swarm --help
```

在目标项目目录中运行：

```sh
~/dev/agy-codex-swarm/bin/agy-codex-swarm \
  --project "$PWD" \
  --model gemini-4-hydrogen-low \
  --codex-model gpt-5.4 \
  --relay-model flash_lite \
  --max-turns 4 --max-tools 24 --timeout 20m \
  '检查项目入口并向 @gemini 发送简短评审意见，不要修改文件。'
```

也可以省略任务参数，进入交互式原生 `/swarm` 会话后按需添加 `codex`、`codex-2` 或 Gemini 成员：

```sh
~/dev/agy-codex-swarm/bin/agy-codex-swarm --project "$PWD"
```

## 常用参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--project` | `.` | `agy` 与 Codex 共享的可信项目目录 |
| `--agy` / `--codex` | `agy` / `codex` | 指定 CLI 可执行文件路径 |
| `--model` | 本机默认 | 前台 `agy` 模型 |
| `--codex-model` | 本机默认 | Codex 线程模型（同时展示在 Roster 模型列） |
| `--relay-model` | 继承 | 可选，为 `codex` 子会话单次原生发帖中继指定最轻量模型（如 `flash_lite`） |
| `--workspace-write` | `false` | 允许 Codex 在项目沙箱内写入（默认 `read-only`） |
| `--no-gemini` | `false` | 仅启动 Coordinator + Codex，不自动要求添加默认 Gemini worker |
| `--max-turns` | `12` | 单个 Codex 成员的 `turn/start` 次数上限（触发后仅停止该 Codex 成员，保留前台会话） |
| `--max-tools` | `120` | 单个 Codex 成员的板工具调用上限（触发后优雅停止该成员） |
| `--max-codex-tokens` | `0` | 单个 Codex 成员累计 token 上限（0 表示关闭；触发后优雅停止该成员） |
| `--max-front` | `120` | 前台所有会话 `PostInvocation` 总次数上限（0 表示关闭） |
| `--monitor-file` | 空 | 输出 0600 权限的本地 JSON 状态快照文件 |
| `--trace` | 空 | 输出 0600 权限的元数据 JSONL 轨迹日志（不覆盖已有文件） |

## 架构概览

1. **`board.go`**：轻量 Go Board 状态机，严格对齐 `agy` 原生 `board.jsonl` / `members.json` 结构与 `board/mentions.go` `@mention` 规则，安全合并写入并保留 `agy` 未知字段。
2. **`codex.go`**：异步 `codex app-server --stdio` JSON-RPC 2.0 客户端，独立 goroutine 执行 `read_board` / `post_message` / `swarm_wait` 动态工具，支持 `serverRequest/resolved` 取消、`turn/steer` 中途注入、`thread/tokenUsage/updated` 预算熔断与 8 KiB stderr 诊断缓存。
3. **`orchestrator.go`**：统一团队状态机与 Hook 编排器。`PreInvocation` 拦截 `codex` / `codex-*` 成员运行真实 Codex 推理（Roster 显示原生 `● working`），结束后由 `PreToolUse` 原样覆写原生 `post_message` 唤醒队友，再由 `PostInvocation` 返回 `terminationBehavior: "terminate"` 干净停泊为原生 `○ waiting`。
4. **`hook.go` & `env.go`**：私有 `0600` Unix Socket + `0600` 密钥文件鉴权（不将密钥泄露到前台进程环境变量），并通过 `--gemini_dir` 覆盖层实现零工作区修改（若未来版本移除该参数则自动回退到隔离目录）。

## 测试与验收

```sh
go vet ./...
go test -race ./...
go build -o bin/agy-codex-swarm .
AGY_OFFLINE_BIN="$(command -v agy)" go test -race -count=1 -run TestContractNativeSwarm .
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode normal
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode repeat
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode steer
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode resume
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode builtin
python3 -B tests/offline.py bin/agy-codex-swarm "$(command -v agy)" --mode kill
```
