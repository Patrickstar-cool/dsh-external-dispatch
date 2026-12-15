# 外部派单队列 · 详情

纯 Host 侧插件，不注入任何界面元素。它做一件事：**让本机别的 Agent 把任务交给正在运行的 DSH 桌面端**，
由 DSH 自己用原生会话服务在指定项目里新开一个独立会话，跑完把末条答复写回去。

## 怎么用

1. 外部 Agent 往 `%USERPROFILE%\.dsh\dispatch\inbox\<taskId>.json` 原子投递一个任务（先写 `.tmp` 再改名）。
2. 插件把任务移到 `processing/`，立刻写下 `outbox/<taskId>.json`（`status: "running"`，带 `sessionId`）。
3. DSH 在 `cwd` 对应的项目里新开一个会话 —— **它会像你手动新建的会话一样出现在侧边栏**，可以在界面里实时看它干活。
4. 这一轮结束，`outbox/<taskId>.json` 更新为 `status: "done"`（含 `reply`）或 `"error"`（含 `error`），任务文件移进 `done/`。

字段与示例见包内 `README.md`。

## 边界（刻意设计，不是没做完）

- **只认已登记的工作区**：`cwd` 必须是 DSH 项目列表里已有的目录，否则直接拒单并把原因写进 `outbox`。
- **只碰自己建的会话**：`mode: "new"` 一律新开；`mode: "resume"` 只允许续聊本插件创建的会话（记录在 `dispatch/sessions.json` 的账本里）。
  **你手动打开的会话永远不会被插话**，哪怕把它的 id 直接写进任务。
- **不改任何全局配置**、不注册工具、不进模型上下文（零 token 成本）。
- 同时只处理一个任务（`maxConcurrent: 1`），其余排队 —— 避免一次灌进来把模型配额打满。

## 已知限制

- 一轮最长等 30 分钟（`turnTimeoutMs` 可调）；超时写 `error`，但**会话本身仍然留在侧边栏**，可以继续手动接管。
- 如果这一轮需要人工审批或回答，插件会一直等到超时；期间在 DSH 界面里点掉那个审批，任务就会正常收尾。
- 插件依赖 DSH 内部的 `sessionController` / `workspaceRegistry` 服务签名（按 0.2.2-rc.5 核准）。
  DSH 升级后若签名变动，插件会表现为「任务卡在 `inbox`」或 `outbox` 立刻 `error`；复核方法见 `README.md` 的「升级后复核」。
- DSH 完全退出期间投递的任务不会丢：下次启动时插件会接单；退出时正在跑的任务会被标记为 `interrupted`。
