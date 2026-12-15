# v1.0.0 — first public release

## 中文

**dsh-external-dispatch 是 DSH 桌面端的 Host 侧插件**：让本机其他 Agent 或脚本通过一个文件队列，给正在运行的 DSH 派任务。DSH 会在指定项目里新开一个独立会话执行，并把答复写回文件。

**不占端口、不注册工具、不进模型上下文。**

### 装

```powershell
git clone https://github.com/Patrickstar-cool/dsh-external-dispatch.git "$env:USERPROFILE\.dsh\plugins\dsh-external-dispatch"
dsh plugin --profile desktop add "$env:USERPROFILE\.dsh\plugins\dsh-external-dispatch"
# 然后完全退出 DSH 再打开
```

### 协议

外部进程往 `%USERPROFILE%\.dsh\dispatch\inbox\<id>.json` 原子投放一个任务（先写 `.tmp` 再改名），插件接单、建会话、执行，结果写到 `outbox\<id>.json`。字段与状态机见 README。

### 可靠性与边界

- 一接单就写 outbox：派单方能区分「没人接单」和「接了正在跑」，不会无限空等
- DSH 退出期间投的任务下次启动接单；退出时正在跑的任务标 `interrupted`
- 目标目录必须是**已登记的 DSH 工作区**，否则拒单
- 100% 本地文件，没有网络面

### 自测

```powershell
node "$env:USERPROFILE\.dsh\plugins\dsh-external-dispatch\test\self-test.mjs"
```

56 项协议用例，不启动 DSH（用假服务跑完整队列）。

---

## English

**A host-side plugin for DSH desktop** that lets other local agents or scripts dispatch tasks into the running DSH app through a file queue. DSH opens a session in a registered workspace, runs the task, and writes the reply back. No ports, no tools registered, nothing injected into model context.

Install with `git clone` + `dsh plugin --profile desktop add <path>`, then fully restart DSH.
