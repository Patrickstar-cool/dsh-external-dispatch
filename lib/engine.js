/**
 * 文件队列引擎：接单 → 校验 → 在 DSH 里开会话 → 提交首条消息 → 等这一轮结束 → 回写 outbox。
 *
 * 只依赖两个 Host 服务（签名取自 DSH 0.2.2-rc.5 的 `@deepseek-ai/dsh-api-session-controller`
 * 与 `@deepseek-ai/dsh-workspace` 源码）：
 *
 *   ctx.workspaceRegistry.resolveByPath(path)                 → Workspace | undefined（白名单）
 *   ctx.sessionController.create({ workspaceId })             → { sessionId }（建会话并挂到项目）
 *   ctx.sessionController.prompt({ requestId, sessionId, mode, content }, signal)
 *   ctx.sessionController.state({ sessionId }, signal)        → { cursor, running, queue, ... }
 *   ctx.sessionController.wait({ sessionId, afterSeq, timeoutMs, maxMessages }, signal)
 *                                                             → { reason: 'idle'|'input-required'|'timeout', output.records }
 *
 * 事件（可选，只用来把失败原因写清楚）：
 *   ctx.on('agent/error', ({ agent, error }) => ...)
 */

import path from 'node:path'
import { randomUUID } from 'node:crypto'

import {
  ensureDirs, fileExists, listJsonFiles, moveFile, nowIso, readJsonFile, sleep, uniqueTarget, writeJsonAtomic,
} from './fsx.js'

export const PLUGIN_ID = 'dsh-external-dispatch'
export const PLUGIN_VERSION = '1.0.0'

export const SUBDIRS = Object.freeze(['inbox', 'processing', 'done', 'outbox'])

/** 任务 id / 文件名允许的字符（防止 `id` 被用来拼出目录穿越路径）。 */
const SAFE_ID = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/
/** `mode` 的合法值。 */
const MODES = new Set(['new', 'resume'])
/** 等待切片：单次 `wait` 的上限，超过就再排一次，避免把整轮超时压在一个 promise 上。 */
const WAIT_SLICE_MS = 30_000
/** 轮询会话状态的间隔（只用于判断"这一轮到底起来没有"）。 */
const STATE_POLL_MS = 400
/** `wait` 里 assistant 输出的条数上限（只要最后一条，多取几条防空洞）。 */
const MAX_MESSAGES = 40
/** sessions.json 里保留的会话条数。 */
const LEDGER_LIMIT = 500

export class DispatchEngine {
  /**
   * @param {object} options
   * @param {object} options.config 已解析的插件配置
   * @param {{ info: Function, warn: Function, error: Function, debug?: Function }} options.logger
   * @param {any} options.sessionController Host 的 `ctx.sessionController`
   * @param {any} options.workspaceRegistry Host 的 `ctx.workspaceRegistry`
   */
  constructor({ config, logger, sessionController, workspaceRegistry }) {
    this.config = config
    this.logger = logger
    this.sessionController = sessionController
    this.workspaceRegistry = workspaceRegistry

    this.root = config.root
    this.inbox = path.join(this.root, 'inbox')
    this.processing = path.join(this.root, 'processing')
    this.done = path.join(this.root, 'done')
    this.outbox = path.join(this.root, 'outbox')
    this.ledgerPath = path.join(this.root, 'sessions.json')

    /** 本插件创建过的会话：只有这里的 sessionId 才允许 `mode: "resume"`。 */
    this.ledger = { version: 1, sessions: {} }
    /** 本次接单中的文件名。 */
    this.claimed = new Set()
    /** 在跑的 promise（用于并发上限 + 停止时观察）。 */
    this.running = new Set()
    /** 在跑的 AbortController（停止时统一 abort）。 */
    this.controllers = new Set()
    /** 最近一次捕获到的 agent 错误：sessionId → message（只用于写清失败原因）。 */
    this.agentErrors = new Map()
    this.timer = null
    this.started = false
    this.stopping = false
    this.startedAt = null
    this.processed = 0
  }

  // ────────────────────────────────────────── 生命周期 ──────────────────────────────────────────

  /** 起队列：建目录 → 读账本 → 收拾上次残留 → 轮询。返回前已经扫过一遍。 */
  async start() {
    await ensureDirs([this.root, this.inbox, this.processing, this.done, this.outbox])
    await this.loadLedger()
    await this.recoverProcessing()
    this.startedAt = nowIso()
    this.started = true
    this.timer = setInterval(() => {
      this.scan('timer').catch((error) => {
        this.logger.error(`[${PLUGIN_ID}] scan failed: ${describe(error)}`)
      })
    }, this.config.pollMs)
    this.logger.info(
      `[${PLUGIN_ID}] queue active at ${this.root} (poll ${this.config.pollMs}ms, `
      + `maxConcurrent ${this.config.maxConcurrent}, resumed sessions ${Object.keys(this.ledger.sessions).length})`,
    )
    await this.scan('startup')
  }

  /** 停队列：先停轮询，再中止所有在等的任务。dispose 是同步的，所以不在这里等。 */
  stop() {
    this.stopping = true
    if (this.timer !== null) {
      clearInterval(this.timer)
      this.timer = null
    }
    for (const controller of this.controllers) controller.abort(new Error('dispatch plugin disposed'))
    this.controllers.clear()
    if (this.started) this.logger.info(`[${PLUGIN_ID}] queue stopped (processed ${this.processed} task(s))`)
    this.started = false
  }

  /** 记最近一次会话错误（`agent/error` 的监听器会调它）；只留着给失败原因用。 */
  noteAgentError(sessionId, error) {
    if (typeof sessionId !== 'string' || sessionId === '') return
    this.agentErrors.set(sessionId, describe(error))
    while (this.agentErrors.size > 200) {
      const oldest = this.agentErrors.keys().next()
      if (oldest.done === true) break
      this.agentErrors.delete(oldest.value)
    }
  }

  // ────────────────────────────────────────── 扫单 ──────────────────────────────────────────

  /**
   * 扫一遍 inbox。单次只起一轮，没空位的留到下一次轮询 —— 1s 后就会再来。
   * @param {string} trigger
   */
  async scan(trigger) {
    if (this.stopping) return
    let names
    try {
      names = await listJsonFiles(this.inbox)
    } catch (error) {
      this.logger.warn(`[${PLUGIN_ID}] cannot read inbox (${this.inbox}): ${describe(error)}`)
      return
    }
    for (const name of names) {
      if (this.stopping) return
      if (this.running.size >= this.config.maxConcurrent) return
      if (this.claimed.has(name)) continue
      this.claimed.add(name)
      const task = this.processTask(name)
        .catch((error) => {
          this.logger.error(`[${PLUGIN_ID}] task "${name}" crashed: ${describe(error)}`)
        })
        .finally(() => {
          this.claimed.delete(name)
          this.running.delete(task)
        })
      this.running.add(task)
      this.logger.debug?.(`[${PLUGIN_ID}] claimed "${name}" (${trigger})`)
    }
  }

  // ────────────────────────────────────────── 单个任务 ──────────────────────────────────────────

  /**
   * 接单：原子认领 → 解析校验 → 白名单 → 开会话 → 提交 → 等 → 回写 → 归档。
   * @param {string} fileName inbox 里的文件名
   */
  async processTask(fileName) {
    const taskId = fileName.slice(0, -'.json'.length)
    const inboxPath = path.join(this.inbox, fileName)
    const processingPath = path.join(this.processing, fileName)

    // 原子认领：rename 成功的那一方才处理，别人 ENOENT 就安静退出。
    try {
      await moveFile(inboxPath, processingPath)
    } catch (error) {
      if (error && error.code === 'ENOENT') return
      this.logger.warn(`[${PLUGIN_ID}] cannot claim "${fileName}": ${describe(error)}`)
      return
    }

    const startedAt = nowIso()
    const base = {
      id: taskId,
      status: 'running',
      phase: 'starting',
      sessionId: null,
      reply: null,
      error: null,
      startedAt,
      finishedAt: null,
      mode: null,
      source: null,
      cwd: null,
      workspaceId: null,
      workspaceTitle: null,
      workspacePath: null,
      plugin: PLUGIN_ID,
      pluginVersion: PLUGIN_VERSION,
    }

    // 重名：一个 id 只处理一次。**在写任何 outbox 之前**判，避免把上一次的结果冲掉。
    const previous = await this.findProcessed(taskId)
    if (previous !== null) {
      await this.rejectDuplicate(taskId, previous, startedAt)
      return
    }

    let task
    try {
      task = await readJsonFile(processingPath)
    } catch (error) {
      await this.finishFailure(base, { phase: 'parse', error: `task file is not valid JSON: ${describe(error)}` })
      return
    }

    const checked = validateTask(task, taskId)
    if (checked.error !== undefined) {
      await this.finishFailure(
        { ...base, mode: safeMode(task), source: safeText(task?.source), cwd: safeText(task?.cwd) },
        { phase: 'validate', error: checked.error },
      )
      return
    }

    const { task: job } = checked
    base.mode = job.mode
    base.source = job.source
    base.cwd = job.cwd
    await this.writeOutbox({ ...base, phase: 'creating-session' })

    // ① 工作区白名单：只认 workspace.json 里登记过的目录。
    let workspace
    try {
      workspace = await this.workspaceRegistry.resolveByPath(job.cwd)
    } catch (error) {
      await this.finishFailure(base, {
        phase: 'workspace',
        error: `cwd "${job.cwd}" is not a resolvable directory: ${describe(error)}`,
        extra: { allowedWorkspaces: this.allowedWorkspaces() },
      })
      return
    }
    if (workspace === undefined || workspace === null) {
      await this.finishFailure(base, {
        phase: 'workspace',
        error: `cwd "${job.cwd}" is not a registered workspace; add it as a project in DSH first`,
        extra: { allowedWorkspaces: this.allowedWorkspaces() },
      })
      return
    }
    base.workspaceId = String(workspace.id)
    base.workspaceTitle = workspace.title ?? null
    base.workspacePath = workspace.path ?? null

    // ② 会话：new 一律新开；resume 只认本插件建的会话。
    let sessionId
    try {
      sessionId = await this.openSession(job, workspace, base)
    } catch (error) {
      await this.finishFailure(base, {
        phase: job.mode === 'resume' ? 'resume' : 'session',
        error: describe(error),
      })
      return
    }
    if (sessionId === null) return // openSession 已经写过 outbox

    base.sessionId = sessionId
    await this.writeOutbox({ ...base, phase: 'prompting' })

    // ③ 提交首条消息并等这一轮结束。
    const controller = new AbortController()
    this.controllers.add(controller)
    let outcome
    try {
      const afterSeq = await this.cursorOf(sessionId, controller.signal)
      await this.sessionController.prompt({
        requestId: `dispatch-${taskId}-${randomUUID()}`,
        sessionId,
        mode: 'queue',
        content: [{ type: 'text', text: job.prompt }],
        ...(this.config.clientTimeZone === null ? {} : { clientTimeZone: this.config.clientTimeZone }),
      }, controller.signal)

      await this.writeOutbox({ ...base, phase: 'waiting' })
      outcome = await this.awaitTurn({ sessionId, afterSeq, signal: controller.signal })
    } catch (error) {
      if (controller.signal.aborted && this.stopping) {
        this.logger.warn(`[${PLUGIN_ID}] task "${taskId}" was interrupted by plugin disposal`)
      }
      outcome = { kind: 'error', error: describe(error) }
    } finally {
      this.controllers.delete(controller)
    }

    // 收尾放在 try 外面：写 outbox 失败时不会把已经 done 的记录改写成 error。
    try {
      if (outcome.kind === 'done') {
        await this.finishSuccess(base, outcome)
      } else if (outcome.kind === 'agent-error') {
        await this.finishFailure(base, {
          phase: 'agent',
          error: `agent error with no assistant reply: ${outcome.error}`,
          extra: { sessionId, noReply: true, agentError: outcome.error },
        })
      } else if (outcome.kind === 'no-start') {
        await this.finishFailure(base, {
          phase: 'start',
          error: `the session never started a turn within ${this.config.startTimeoutMs}ms after the prompt was accepted`,
          extra: { sessionId },
        })
      } else if (outcome.kind === 'timeout') {
        await this.finishFailure(base, {
          phase: 'wait',
          error: `timed out after ${this.config.turnTimeoutMs}ms waiting for the turn to finish`
            + (outcome.pendingInput ? ' (the session is waiting for human input: approval or question)' : ''),
          extra: { sessionId, lastReason: outcome.reason ?? null },
        })
      } else {
        await this.finishFailure(base, { phase: 'run', error: outcome.error })
      }
    } catch (error) {
      this.logger.error(`[${PLUGIN_ID}] task "${taskId}" could not be finalized: ${describe(error)}`)
    }
  }

  /**
   * 建/取会话。
   * @returns {Promise<string|null>} 会话 id；被拒时已写 outbox 且返回 null
   */
  async openSession(job, workspace, base) {
    if (job.mode === 'new') {
      const created = await this.sessionController.create({ workspaceId: workspace.id })
      const sessionId = String(created.sessionId)
      const now = nowIso()
      await this.recordLedgerSession(sessionId, {
        taskId: job.id,
        lastTaskId: job.id,
        source: job.source,
        cwd: job.cwd,
        workspaceId: String(workspace.id),
        createdAt: now,
        lastUsedAt: now,
        mode: 'new',
      })
      return sessionId
    }

    // mode: 'resume' —— 只允许续聊本插件创建的会话。
    const owned = this.ledger.sessions[job.sessionId]
    if (owned === undefined) {
      await this.finishFailure(base, {
        phase: 'resume',
        error: `session "${job.sessionId}" is not owned by this plugin; only sessions created by `
          + `${PLUGIN_ID} may be resumed. Hand-opened sessions are never touched.`,
        extra: { requestedSessionId: job.sessionId },
      })
      return null
    }
    if (owned.workspaceId !== undefined && owned.workspaceId !== String(workspace.id)) {
      await this.finishFailure(base, {
        phase: 'resume',
        error: `session "${job.sessionId}" belongs to workspace "${owned.workspaceId}", `
          + `not to "${workspace.id}"; refuse to cross projects`,
        extra: { requestedSessionId: job.sessionId, ownedWorkspaceId: owned.workspaceId },
      })
      return null
    }

    // 会话必须还在，而且此刻没有在干活，否则就是插话。
    let state
    try {
      state = await this.sessionController.state({ sessionId: job.sessionId }, AbortSignal.timeout(15_000))
    } catch (error) {
      await this.finishFailure(base, {
        phase: 'resume',
        error: `session "${job.sessionId}" cannot be read (it may be gone): ${describe(error)}`,
        extra: { requestedSessionId: job.sessionId },
      })
      return null
    }
    if (state.running === true) {
      await this.finishFailure(base, {
        phase: 'resume',
        error: `session "${job.sessionId}" is running right now; refusing to interleave a second turn`,
        extra: { requestedSessionId: job.sessionId },
      })
      return null
    }
    this.ledger.sessions[job.sessionId].lastTaskId = job.id
    this.ledger.sessions[job.sessionId].lastUsedAt = nowIso()
    await this.saveLedger()
    return job.sessionId
  }

  /**
   * 等到这一轮真的结束，并取回 assistant 输出。
   *
   * `wait()` 是"会话静默"的官方探测口（不是看 `running` 翻转），能正确处理多步的一轮。
   * 唯一要防的是**竞态**：prompt 刚被接受、driver 还没醒时 `wait` 会立刻返回 idle，
   * 这时用 `state().cursor` 判断"到底起没起来"，没起来就再等。
   */
  async awaitTurn({ sessionId, afterSeq, signal }) {
    const deadline = Date.now() + this.config.turnTimeoutMs
    const startDeadline = Date.now() + this.config.startTimeoutMs
    let pendingInput = false
    let lastReason = null

    for (;;) {
      if (signal.aborted) throw signal.reason ?? new Error('aborted')
      const remaining = deadline - Date.now()
      if (remaining <= 0) return { kind: 'timeout', reason: lastReason, pendingInput }
      if (this.stopping) throw new Error('dispatch plugin disposed while waiting for the turn')

      const slice = Math.min(WAIT_SLICE_MS, remaining)
      let result
      try {
        result = await this.sessionController.wait({
          sessionId,
          afterSeq,
          timeoutMs: Math.max(1_000, slice),
          maxMessages: MAX_MESSAGES,
        }, signal)
      } catch (error) {
        if (signal.aborted) throw error
        const code = error && error.code
        // 切片超时是正常情况：这个 wait 没见到状态就先到期了，再排一次。
        if (code === 'session/wait-timeout') {
          lastReason = 'timeout'
          continue
        }
        // 观察流被换掉：重读一次即可。
        if (code === 'session/observation-ended') {
          await sleep(STATE_POLL_MS)
          continue
        }
        throw error
      }

      lastReason = result?.reason ?? null
      if (lastReason === 'idle') {
        const records = Array.isArray(result.output?.records) ? result.output.records : []
        const reply = pickLastAssistantText(records)
        if (reply.text !== '' || records.length > 0) {
          return { kind: 'done', reply: reply.text, records: records.length, interrupted: reply.interrupted }
        }
        // 没有任何 assistant 输出：可能还没开始。
        const state = await this.sessionController.state({ sessionId }, signal)
        if (typeof state.cursor === 'number' && state.cursor > afterSeq) {
          // 有事件但整轮没有 assistant 文本：若捕获到 agentError 则明确判错，不再静默标 done。
          const agentError = this.agentErrors.get(sessionId)
          if (agentError !== undefined && agentError !== '') {
            this.agentErrors.delete(sessionId)
            return { kind: 'agent-error', error: agentError }
          }
          return { kind: 'done', reply: '', records: 0, interrupted: false, noReply: true }
        }
        if (Date.now() > startDeadline) return { kind: 'no-start' }
        await sleep(STATE_POLL_MS)
        continue
      }

      if (lastReason === 'input-required') {
        if (!pendingInput) {
          pendingInput = true
          this.logger.warn(
            `[${PLUGIN_ID}] session ${sessionId} is waiting for human input (approval/question); `
            + 'answer it in the DSH window and the task will finish',
          )
        }
        await sleep(STATE_POLL_MS)
        continue
      }

      // 'timeout'：切片到期，继续等。
      await sleep(0)
    }
  }

  /** 读一个会话的当前事件游标（prompt 前存档，用来划出"这一轮的输出"）。 */
  async cursorOf(sessionId, signal) {
    try {
      const state = await this.sessionController.state({ sessionId }, signal)
      return typeof state.cursor === 'number' ? state.cursor : -1
    } catch (error) {
      this.logger.debug?.(`[${PLUGIN_ID}] cannot read cursor of ${sessionId}: ${describe(error)}`)
      return -1
    }
  }

  // ────────────────────────────────────────── outbox / 归档 ──────────────────────────────────────────

  /** @param {object} record */
  async writeOutbox(record) {
    const target = path.join(this.outbox, `${record.id}.json`)
    await writeJsonAtomic(target, { ...record, updatedAt: nowIso() })
  }

  /** 成功收尾：写 done + 把任务文件移进 done/。 */
  async finishSuccess(base, turn) {
    const finishedAt = nowIso()
    const record = {
      ...base,
      status: 'done',
      phase: 'finished',
      reply: turn.reply ?? '',
      error: null,
      finishedAt,
      ...(turn.interrupted === true ? { interrupted: true } : {}),
      ...(turn.noReply === true ? { noReply: true } : {}),
      ...(turn.agentError === undefined ? {} : { agentError: turn.agentError }),
    }
    await this.writeOutbox(record)
    await this.archive(base.id)
    this.processed += 1
    this.logger.info(
      `[${PLUGIN_ID}] task "${base.id}" done in ${elapsed(base.startedAt, finishedAt)} `
      + `(session ${record.sessionId}, ${turn.reply ? `${turn.reply.length} chars` : 'no text reply'})`,
    )
  }

  /** 失败收尾：写 error + 把任务文件移进 done/（永不重试、永不覆盖历史）。 */
  async finishFailure(base, { phase, error, extra = {} }) {
    const finishedAt = nowIso()
    const record = {
      ...base,
      status: 'error',
      phase: 'finished',
      reply: null,
      error: String(error),
      failedPhase: phase,
      finishedAt,
      ...extra,
    }
    try {
      await this.writeOutbox(record)
    } catch (writeError) {
      this.logger.error(`[${PLUGIN_ID}] cannot write outbox for "${base.id}": ${describe(writeError)}`)
    }
    await this.archive(base.id)
    this.processed += 1
    this.logger.warn(`[${PLUGIN_ID}] task "${base.id}" rejected at ${phase}: ${error}`)
  }

  /** processing/<id>.json → done/<id>.json（重名就加时间戳，绝不覆盖）。 */
  async archive(taskId) {
    const source = path.join(this.processing, `${taskId}.json`)
    if (!(await fileExists(source))) return
    const target = await uniqueTarget(this.done, `${taskId}.json`)
    try {
      await moveFile(source, target)
    } catch (error) {
      this.logger.error(`[${PLUGIN_ID}] cannot archive "${taskId}": ${describe(error)}`)
    }
  }

  /**
   * 这个 id 之前是否已经处理完（只看 done/，它是唯一的"已处理"证据）。
   * @returns {Promise<string|null>} 已归档的文件名，或 null
   */
  async findProcessed(taskId) {
    let names
    try {
      names = await listJsonFiles(this.done)
    } catch (error) {
      this.logger.warn(`[${PLUGIN_ID}] cannot read done/: ${describe(error)}`)
      return null
    }
    if (names.includes(`${taskId}.json`)) return `${taskId}.json`
    const prefixed = names.filter(name => name.startsWith(`${taskId}.`) && name.endsWith('.json'))
    return prefixed.length > 0 ? prefixed[0] : null
  }

  /**
   * 重名单：**不动** outbox/<id>.json（那可能是上一次的 done 结果），
   * 另写一份 `<id>.duplicate-<时间戳>.json`，任务文件走后缀归档。
   */
  async rejectDuplicate(taskId, previousFile, startedAt) {
    const finishedAt = nowIso()
    const stamp = finishedAt.replace(/[:.]/g, '-').replace('T', '_').slice(0, 19)
    const sideName = `${taskId}.duplicate-${stamp}.json`
    const record = {
      id: taskId,
      status: 'error',
      phase: 'finished',
      sessionId: null,
      reply: null,
      error: `duplicate task id: "${previousFile}" is already archived in done/; `
        + `this submission was ignored and outbox/${taskId}.json was left untouched`,
      failedPhase: 'duplicate',
      duplicateOf: previousFile,
      startedAt,
      finishedAt,
      plugin: PLUGIN_ID,
      pluginVersion: PLUGIN_VERSION,
      updatedAt: finishedAt,
    }
    try {
      await writeJsonAtomic(path.join(this.outbox, sideName), record)
    } catch (error) {
      this.logger.error(`[${PLUGIN_ID}] cannot write duplicate record for "${taskId}": ${describe(error)}`)
    }
    await this.archive(taskId)
    this.processed += 1
    this.logger.warn(`[${PLUGIN_ID}] task "${taskId}" is a duplicate of ${previousFile}; see outbox/${sideName}`)
  }

  /** 白名单的可读清单（写进拒单原因里，方便外部 Agent 自己修）。 */
  allowedWorkspaces() {
    try {
      const items = this.workspaceRegistry.list()
      return items.slice(0, 30).map(item => ({
        workspaceId: String(item.id),
        title: item.title ?? null,
        path: item.path ?? null,
      }))
    } catch (error) {
      this.logger.debug?.(`[${PLUGIN_ID}] cannot list workspaces: ${describe(error)}`)
      return []
    }
  }

  // ────────────────────────────────────────── 账本 ──────────────────────────────────────────

  async loadLedger() {
    if (!(await fileExists(this.ledgerPath))) return
    try {
      const raw = await readJsonFile(this.ledgerPath)
      const sessions = raw && typeof raw.sessions === 'object' && raw.sessions !== null ? raw.sessions : {}
      this.ledger = { version: 1, sessions }
    } catch (error) {
      // 账本坏了不能静默：改名留证据，然后从空账本开始（旧的会话就不能 resume 了，但不会误插话）。
      const broken = `${this.ledgerPath}.broken-${Date.now()}.json`
      this.logger.error(`[${PLUGIN_ID}] sessions.json is unreadable (${describe(error)}); moved to ${broken}`)
      try {
        await moveFile(this.ledgerPath, broken)
      } catch { /* 留不下证据也继续，账本为空更安全 */ }
      this.ledger = { version: 1, sessions: {} }
    }
  }

  async recordLedgerSession(sessionId, entry) {
    this.ledger.sessions[sessionId] = entry
    const ids = Object.keys(this.ledger.sessions)
    if (ids.length > LEDGER_LIMIT) {
      // 按最近使用时间（LRU）淘汰，避免高频复用的长期会话因创建时间早而被误删。
      const touchOf = id => String(this.ledger.sessions[id].lastUsedAt || this.ledger.sessions[id].createdAt || '')
      const sorted = ids.sort((a, b) => touchOf(a).localeCompare(touchOf(b)))
      for (const old of sorted.slice(0, ids.length - LEDGER_LIMIT)) delete this.ledger.sessions[old]
    }
    try {
      await this.saveLedger()
    } catch (error) {
      // 落盘失败不影响这一单（会话已经建好了），但要响一声。
      this.logger.error(`[${PLUGIN_ID}] cannot persist sessions.json: ${describe(error)}`)
    }
  }

  /** 按 taskId / lastTaskId 反查会话 id（ledger 主键是 sessionId，不是 taskId）。 */
  findSessionIdByTask(taskId) {
    for (const [sid, entry] of Object.entries(this.ledger.sessions)) {
      if (entry && (entry.lastTaskId === taskId || entry.taskId === taskId)) return sid
    }
    return null
  }

  async saveLedger() {
    await writeJsonAtomic(this.ledgerPath, { version: 1, updatedAt: nowIso(), sessions: this.ledger.sessions })
  }

  /** 上次 DSH 退出时还在 processing/ 的任务：写清"被中断"，然后归档。 */
  async recoverProcessing() {
    let names
    try {
      names = await listJsonFiles(this.processing)
    } catch (error) {
      this.logger.warn(`[${PLUGIN_ID}] cannot read processing/: ${describe(error)}`)
      return
    }
    for (const name of names) {
      const taskId = name.slice(0, -'.json'.length)
      const finishedAt = nowIso()
      const recoveredSid = this.findSessionIdByTask(taskId)
      const record = {
        id: taskId,
        status: 'error',
        phase: 'interrupted',
        sessionId: recoveredSid,
        reply: null,
        error: 'interrupted: the DSH host stopped or reloaded while this task was running; '
          + 'check the session in DSH if it may have finished',
        startedAt: null,
        finishedAt,
        plugin: PLUGIN_ID,
        pluginVersion: PLUGIN_VERSION,
      }
      try {
        await this.writeOutbox(record)
      } catch (error) {
        this.logger.error(`[${PLUGIN_ID}] cannot write interrupted outbox for "${taskId}": ${describe(error)}`)
      }
      await this.archive(taskId)
      this.logger.warn(`[${PLUGIN_ID}] recovered interrupted task "${taskId}"`)
    }
  }
}

// ────────────────────────────────────────── 纯函数 ──────────────────────────────────────────

/**
 * 校验一条任务。只做形状校验；工作区白名单在流程里查（要查注册表）。
 * @returns {{ task?: object, error?: string }}
 */
export function validateTask(task, taskId) {
  if (!SAFE_ID.test(taskId)) {
    return { error: `task file name "${taskId}.json" is not a safe task id (allowed: letters, digits, . _ -)` }
  }
  if (task === null || typeof task !== 'object' || Array.isArray(task)) {
    return { error: 'task must be a JSON object' }
  }
  const id = typeof task.id === 'string' ? task.id.trim() : ''
  if (id === '') return { error: 'missing required field "id"' }
  if (id !== taskId) return { error: `field "id" ("${id}") does not match the file name ("${taskId}.json")` }
  if (!SAFE_ID.test(id)) return { error: `field "id" ("${id}") contains unsafe characters` }

  const cwd = typeof task.cwd === 'string' ? task.cwd.trim() : ''
  if (cwd === '') return { error: 'missing required field "cwd" (an absolute project directory)' }

  const prompt = typeof task.prompt === 'string' ? task.prompt : ''
  if (prompt.trim() === '') return { error: 'missing required field "prompt" (non-empty text)' }

  const mode = typeof task.mode === 'string' && task.mode !== '' ? task.mode.trim() : 'new'
  if (!MODES.has(mode)) return { error: `field "mode" must be "new" or "resume", got "${mode}"` }

  let sessionId = null
  if (mode === 'resume') {
    if (typeof task.sessionId !== 'string' || task.sessionId.trim() === '') {
      return { error: 'mode "resume" requires a non-empty "sessionId" previously returned by this plugin' }
    }
    sessionId = task.sessionId.trim()
  }

  return {
    task: {
      id,
      cwd,
      prompt,
      mode,
      sessionId,
      source: truncate(cleanText(task.source), 120) || null,
    },
  }
}

/** 从 assistant 记录里取最后一条文本（records 是 newest-first）。 */
export function pickLastAssistantText(records) {
  for (const record of records) {
    const event = record && record.event
    if (event === undefined || event === null || event.type !== 'assistant/message') continue
    const content = event.data && event.data.message && event.data.message.content
    if (!Array.isArray(content)) continue
    const parts = []
    for (const part of content) {
      if (part && part.type === 'text' && typeof part.text === 'string' && part.text.trim() !== '') parts.push(part.text)
    }
    if (parts.length > 0) {
      return { text: parts.join('\n').trim(), interrupted: event.data.interrupted === true }
    }
  }
  return { text: '', interrupted: false }
}

function cleanText(value) {
  if (typeof value !== 'string') return ''
  // 去控制字符：这些字段会进 JSON 和日志。
  return value.replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, '').trim()
}

function safeText(value) {
  return truncate(cleanText(value), 300) || null
}

function safeMode(task) {
  const mode = task && typeof task.mode === 'string' ? task.mode.trim() : ''
  return MODES.has(mode) ? mode : null
}

function truncate(text, max) {
  return text.length > max ? `${text.slice(0, max)}…` : text
}

function describe(error) {
  if (error === undefined || error === null) return 'unknown error'
  if (typeof error === 'string') return error
  if (error instanceof Error) {
    const code = error.code !== undefined ? ` [${error.code}]` : ''
    return `${error.message}${code}`
  }
  try {
    return JSON.stringify(error)
  } catch {
    return String(error)
  }
}

function elapsed(fromIso, toIso) {
  const from = Date.parse(fromIso)
  const to = Date.parse(toIso)
  if (!Number.isFinite(from) || !Number.isFinite(to)) return '?'
  const ms = Math.max(0, to - from)
  return ms < 1000 ? `${ms}ms` : `${(ms / 1000).toFixed(1)}s`
}
