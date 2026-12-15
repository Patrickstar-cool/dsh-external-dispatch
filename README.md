# dsh-external-dispatch

> 让**本机其他 Agent**（Antigravity / Claude Code / 脚本）通过**文件队列**向正在运行的 DSH 桌面端派发任务：
> DSH 自己在对应项目里新开一个独立会话、跑完，把末条答复写回文件。
> **不占端口、不注册工具、不进模型上下文。**

- 队列目录：`%USERPROFILE%\.dsh\dispatch\`
- 核准版本：**DSH 0.2.2-rc.5**（服务签名见文末「源码出处」）
- 形态：**纯 Host 侧**插件（没有客户端半边，不往界面注入任何东西）

---

## 1. 目录与状态机

```
%USERPROFILE%\.dsh\dispatch\
├── inbox\          ← 外部 Agent 投这里（原子投递）
├── processing\     ← 已接单、正在跑
├── done\           ← 跑完（成功/失败/被拒）的任务文件，只增不删
├── outbox\         ← 结果：<taskId>.json
└── sessions.json   ← 插件自己的账本（记录它创建过哪些会话，供 resume 校验）
```

一个任务的生命周期：

| 阶段 | 磁盘上的样子 |
|---|---|
| 投递 | `inbox/<id>.json` |
| 接单 | 文件移到 `processing/`，`outbox/<id>.json` 立刻出现，`status: "running"`, `phase: "starting"` |
| 建会话 / 提交 | `outbox` 里补上 `sessionId`，`phase` 依次变 `creating-session` → `prompting` → `waiting` |
| 结束 | `outbox/<id>.json` 变成 `status: "done"` 或 `"error"`，`phase: "finished"`，任务文件移进 `done/` |

> **一接单就写 outbox** 是故意的：外部 Agent 因此能区分「没人接单」和「接了正在跑」，不会无限空等。

---

## 2. 投递协议（inbox → outbox）

### 2.1 inbox 任务字段

| 字段 | 必填 | 说明 |
|---|---|---|
| `id` | ✅ | 任务 id，**必须等于文件名**（`<id>.json`）；只允许 `字母 数字 . _ -`，首位是字母或数字 |
| `cwd` | ✅ | 绝对路径，**必须是 DSH 项目列表里已登记的目录**（`%USERPROFILE%\.dsh\storages\workspace.json`） |
| `prompt` | ✅ | 任务正文，非空白字符串。会作为该会话的**首条用户消息**提交 |
| `mode` | | `"new"`（默认，一律新开独立会话） / `"resume"`（续聊，见 2.3） |
| `sessionId` | | `mode: "resume"` 时必填；`"new"` 时忽略 |
| `source` | | 派单方标识（如 `"antigravity"`），只回显，不参与逻辑 |

```json
{
  "id": "task-20261205-001",
  "cwd": "D:\\work\\shared",
  "prompt": "任务内容",
  "mode": "new",
  "sessionId": null,
  "source": "antigravity"
}
```

### 2.2 outbox 结果字段

| 字段 | 说明 |
|---|---|
| `id` | 任务 id |
| `status` | `"running"` / `"done"` / `"error"` |
| `phase` | 进度：`starting` `creating-session` `prompting` `waiting` `finished`（或 `interrupted`） |
| `sessionId` | DSH 会话 id（`status: "running"` 之后一定有值）；在界面里点开的就是它 |
| `reply` | `done` 时：**末条 assistant 答复文本** |
| `error` | `error` 时：人话原因 |
| `failedPhase` | `error` 时：在哪一步失败的（`validate` / `workspace` / `resume` / `session` / `start` / `wait` / `run` / `duplicate` / `parse`） |
| `startedAt` / `finishedAt` | ISO 时间戳（`running` 时 `finishedAt` 为 `null`） |
| `cwd` / `workspaceId` / `workspaceTitle` / `workspacePath` | 回显定位信息 |
| `mode` / `source` | 回显 |
| `plugin` / `pluginVersion` / `updatedAt` | 写结果的插件与时间 |

成功示例：

```json
{
  "id": "task-20261205-001",
  "status": "done",
  "phase": "finished",
  "sessionId": "session-0f5e48a5-bc63-4bc4-b681-1721a356f9cd",
  "reply": "收到",
  "error": null,
  "startedAt": "2026-12-05T01:10:00.000Z",
  "finishedAt": "2026-12-05T01:10:12.430Z",
  "mode": "new",
  "source": "antigravity",
  "cwd": "D:\\work\\shared",
  "workspaceId": "b35e165d-2d4b-4a4d-b994-8977ed014e1b",
  "workspaceTitle": "shared",
  "workspacePath": "D:\\work\\shared",
  "plugin": "dsh-external-dispatch",
  "pluginVersion": "1.0.0",
  "updatedAt": "2026-12-05T01:10:12.430Z"
}
```

失败示例（白名单拒单；`allowedWorkspaces` 会把可选目录列出来）：

```json
{
  "status": "error",
  "phase": "finished",
  "failedPhase": "workspace",
  "error": "cwd \"C:\\Windows\" is not a registered workspace; add it as a project in DSH first",
  "allowedWorkspaces": [{ "workspaceId": "b35e…", "title": "shared", "path": "D:\\work\\shared" }]
}
```

### 2.3 `mode: "resume"` 的规则

**只允许续聊本插件创建的会话** —— 也就是 `dispatch/sessions.json` 账本里登记过的 id。

| 情形 | 结果 |
|---|---|
| `sessionId` 在本插件账本里，且此刻没在跑 | 续聊，结果回写到同一个 `sessionId` |
| `sessionId` 不在账本里（比如**你手动开的会话**） | 直接拒单：`not owned by this plugin`，**绝不投递** |
| 账本里有，但属于另一个项目 | 拒单：拒绝跨项目 |
| 账本里有，但此刻正在跑 | 拒单：`refusing to interleave a second turn`（只要 `state.running` 就拒，避免插话） |

要续聊，从**上一次任务的 outbox** 或明细里拿 `sessionId`。

---

## 3. 给外部 Agent 的投递示例

### 3.1 PowerShell（原子投递：写 `.tmp` → 改名）

```powershell
$root = "%USERPROFILE%\.dsh\dispatch"
$id   = "task-$(Get-Date -Format yyyyMMdd)-001"

$task = [ordered]@{
  id        = $id
  cwd       = "D:\work\shared"
  prompt    = "不调工具，只回复：收到"
  mode      = "new"
  sessionId = $null
  source    = "powershell"
}

New-Item -ItemType Directory -Force -Path "$root\inbox" | Out-Null
$tmp   = "$root\inbox\.$id.tmp"
$final = "$root\inbox\$id.json"

# -Compress 让 ConvertTo-Json 保持单行；非 ASCII 会转义成 \uXXXX，仍是合法 JSON
[System.IO.File]::WriteAllText($tmp, ($task | ConvertTo-Json -Depth 5 -Compress), [System.Text.UTF8Encoding]::new($false))
Move-Item -LiteralPath $tmp -Destination $final   # 目标已存在会失败 = 天然防重
```

### 3.2 等结果

```powershell
$out = "$root\outbox\$id.json"
$deadline = (Get-Date).AddMinutes(31)
while (-not (Test-Path $out) -and (Get-Date) -lt $deadline) { Start-Sleep -Milliseconds 500 }

$result = Get-Content $out -Raw -Encoding UTF8 | ConvertFrom-Json
$result.status   # running / done / error
$result.reply    # done 时的末条答复
$result.error    # error 时的原因
$result.sessionId   # 想在 DSH 界面里接管，就点开这个会话
```

### 3.3 Node（外部 Agent 常驻脚本里用）

```js
import { promises as fs } from 'node:fs'
import path from 'node:path'
import { randomUUID } from 'node:crypto'

const ROOT = 'C:\\work\\dispatch'
const id = `task-${Date.now()}-${randomUUID().slice(0, 6)}`
const task = { id, cwd: 'D:\\work\\shared', prompt: '不调工具，只回复：收到', mode: 'new', sessionId: null, source: 'node' }

const tmp = path.join(ROOT, 'inbox', `.${id}.tmp`)
const final = path.join(ROOT, 'inbox', `${id}.json`)
await fs.mkdir(path.dirname(final), { recursive: true })
await fs.writeFile(tmp, JSON.stringify(task), 'utf8')
await fs.rename(tmp, final)          // 原子落地

// 等结果
for (;;) {
  try {
    const result = JSON.parse(await fs.readFile(path.join(ROOT, 'outbox', `${id}.json`), 'utf8'))
    if (result.status !== 'running') { console.log(result); break }
  } catch { /* 还没写出来 */ }
  await new Promise(r => setTimeout(r, 500))
}
```

---

## 4. 安全边界（为什么可以放心让它常驻）

| 约束 | 实现 |
|---|---|
| **工作区白名单** | `ctx.workspaceRegistry.resolveByPath(cwd)` —— 只认 `workspace.json` 里登记过的目录；不在里面直接拒单，原因写进 outbox |
| **会话隔离** | `new` 一律新开；`resume` 只认账本里**自己建的**会话，且要求此刻 `running === false` |
| **不碰你的会话** | 手开会话的 id 即使写进任务也会被拒（`not owned by this plugin`） |
| **不改全局配置** | 不写 profile、不写 `cordis.patch.yml`、不注册工具、不改设置项 |
| **原子读写** | 所有 JSON 先写 `.tmp` 再 `rename`；重名任务不覆盖历史（另写 `<id>.duplicate-<时间戳>.json`） |
| **不丢单** | DSH 退出期间投的任务下次启动接单；退出时正在跑的任务标记 `interrupted` |
| **失败可见** | 任何异常都落到 `outbox.error` + `failedPhase`，不静默吞 |

---

## 5. 安装 / 卸载 / 升级复核

```powershell
# 1) 取回代码（放哪都行，下面用插件目录做例子）
git clone https://github.com/Patrickstar-cool/dsh-external-dispatch.git "$env:USERPROFILE\.dsh\plugins\dsh-external-dispatch"

# 2) 装进 desktop profile（本地路径 = link:，改源码即改运行中的插件）
dsh plugin --profile desktop add "$env:USERPROFILE\.dsh\plugins\dsh-external-dispatch"

# 3) 协议逻辑自测（不启动 DSH，用假服务跑完整队列；56 项应全绿）
node "$env:USERPROFILE\.dsh\plugins\dsh-external-dispatch\test\self-test.mjs"

# 4) 卸（一行回退；dispatch 目录里的文件不受影响）
dsh plugin --profile desktop remove dsh-external-dispatch
```

**生效条件**（DSH 的经典静默点）：

| 改了什么 | 怎么生效 |
|---|---|
| `lib/index.js` / `lib/engine.js`（host 半边） | **完全退出 DSH 再打开**（刷新窗口没用） |
| `package.json` 的 `dsh.*` 声明 / `cordis.patch.yml` | 完全退出 DSH 再打开 |
| `locale/` / `icon.svg` / `docs/` | 刷新窗口 / 重开插件页 |

**升级后复核**（DSH 升到 0.2.3+ 时做，约 2 分钟）：

1. `plugin_manager list_plugins` 看 `external-dispatch` 是否 `fiberPhase: active`；
2. 投一条只读测试任务（`prompt: "不调工具，只回复：收到"`），确认 30 秒内 `outbox` 变 `done`；
3. 若失败，先看 `outbox.error` 的 `failedPhase`：
   - `session` / `wait` → 多半是 `sessionController` 签名变了；
   - `workspace` → 多半是 `workspaceRegistry.resolveByPath` 改了；
   然后按文末「源码出处」重新核一遍方法名与参数。

---

## 6. 源码出处（写这个插件时核过的）

| 事实 | 出处（`app.asar` 内路径） |
|---|---|
| `ctx.workspaceRegistry.resolveByPath(path) → Workspace \| undefined` | `/dsh/node_modules/@deepseek-ai/dsh-workspace/src/index.ts`（`resolveByPath` 注释：missing path 会 realpath 抛错，未登记目录返回 undefined） |
| `ctx.workspaceRegistry.list() / get(id) / create(path)` | 同上 |
| `ctx.sessionController.create({ workspaceId \| cwd, sessionId?, agentPreset? }) → { sessionId }` | `@deepseek-ai/dsh-api-session-controller/src/index.ts` + `src/commands.ts`（`create` 里 `workspace.attachSession(sessionId)` —— 这一步就是"挂到侧边栏项目"） |
| `ctx.sessionController.prompt({ requestId, sessionId, mode, content, clientTimeZone? }, signal)` | 同上 `src/index.ts` 的 `prompt`；`commands.ts` 里走 `agent.followup(message)` 唤醒 driver |
| `ctx.sessionController.state({ sessionId }, signal) → { cursor, running, queue, pendingInput, active }` | `src/state/controller.ts` |
| `ctx.sessionController.wait({ sessionId, afterSeq, timeoutMs, maxMessages }, signal) → { reason, state, output.records }` | `src/state/controller.ts`（`reason: 'idle' \| 'input-required' \| 'timeout'`） |
| `assistant/message` 事件形状：`data.message.content[{type:'text',text}]` | `@deepseek-ai/dsh-agent-loop/src/agent.ts` |
| 新会话出现在侧边栏的链路：`session/created` → `api-session/added` → 客户端 `handleSessionAdded` upsert | `dsh-api-session-controller/src/index.ts` 的 `[Service.init]`、`src/client/index.ts`、`src/client/sessions/manager.ts` |

> 这些是 **DSH 内部 Host API**，不是对外稳定契约。改动集中在 `lib/engine.js` 顶部的注释块与调用点，升级时一处一处核。

---

## 7. 配合 Agent Bus 使用（可选）

如果你的机器上在用 [agent-bus](https://github.com/Patrickstar-cool/agent-bus)，这个插件就是它的 DSH 适配器：
总线把任务写进 `%USERPROFILE%\.dsh\dispatch\inbox`，插件让 DSH 在对应项目里开新会话执行，再把答复写回 `outbox`。
只想要「给 DSH 派活」也可以单独用，不需要装总线，任何能写文件的脚本都能当派单方。

## 许可

MIT，见 [LICENSE](LICENSE)。