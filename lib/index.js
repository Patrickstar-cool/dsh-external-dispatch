/**
 * dsh-external-dispatch —— 纯 Host 侧 DSH 插件。
 *
 * 作用：让本机别的 Agent（Antigravity / Claude Code / 脚本…）通过**文件队列**把任务
 * 交给正在运行的 DSH 桌面端，由 DSH 自己用原生会话与工作区服务在对应项目里开一个
 * 独立会话、提交首条消息，然后把末条答复回写到 outbox/。全程不占端口。
 *
 * 依赖的两个 Host 服务（名字与签名按 DSH 0.2.2-rc.5 源码核准）：
 *   - `workspaceRegistry`  —— @deepseek-ai/dsh-workspace
 *   - `sessionController`  —— @deepseek-ai/dsh-api-session-controller
 *
 * 边界（刻意的）：
 *   - 只建新会话 / 只续聊**本插件建的**会话；手开的会话一律不碰。
 *   - 只接受 workspace.json 里登记过的目录。
 *   - 不改 DSH 的任何全局配置，不注册工具，不进模型上下文（零 token 成本）。
 */

import os from 'node:os'
import path from 'node:path'

import { DispatchEngine, PLUGIN_ID } from './engine.js'

/** Cordis 插件名（与 profile 补丁行的 id 一致）。 */
export const name = 'external-dispatch'

/**
 * 两个服务都就绪后才 `apply`。
 * ⚠️ 名字写错不会报错，只会**永远不加载**；见 README 的"生效条件"。
 */
export const inject = ['sessionController', 'workspaceRegistry']

/** 默认值；profile 补丁里的 `config` 覆盖它们。 */
export const DEFAULTS = Object.freeze({
  /** 队列根目录；默认 `$DSH_HOME/dispatch`。 */
  root: null,
  /** 轮询间隔（毫秒）。 */
  pollMs: 1000,
  /** 同时处理几个任务（1 = 严格排队）。 */
  maxConcurrent: 1,
  /** 一轮最长等多久（毫秒），超时写 error。 */
  turnTimeoutMs: 1_800_000,
  /** prompt 被接受后，多久还没开始这一轮就判失败（毫秒）。 */
  startTimeoutMs: 60_000,
  /** 写进 prompt 来源的时区；`null` = 不传。 */
  clientTimeZone: null,
})

/**
 * 挂载插件。
 * @param {import('@deepseek-ai/cordis').Context} ctx Host 上下文
 * @param {Partial<typeof DEFAULTS>} config profile 补丁行里的 `config`
 */
export function apply(ctx, config) {
  const logger = ctx.logger
  const resolved = resolveConfig(config, logger)

  const engine = new DispatchEngine({
    config: resolved,
    logger,
    sessionController: ctx.sessionController,
    workspaceRegistry: ctx.workspaceRegistry,
  })

  // 只用来把失败原因写清楚（模型报错时 outbox 里能看到原文）。
  ctx.on('agent/error', ({ agent, error }) => {
    engine.noteAgentError(agent && agent.id, error)
  })

  ctx.effect(async () => {
    await engine.start()
    return () => engine.stop()
  }, `${PLUGIN_ID}: file queue`)
}

/**
 * 合并默认值并做最小校验。坏值不抛错（抛错会让整行 fiber failed），
 * 而是回落到默认值并写一条 warn —— 这样插件永远能起来，问题看得见。
 */
export function resolveConfig(config, logger) {
  const input = config !== null && typeof config === 'object' ? config : {}
  const result = { ...DEFAULTS }

  result.root = resolveRoot(input.root, logger)
  result.pollMs = integer(input.pollMs, DEFAULTS.pollMs, 200, 60_000, 'pollMs', logger)
  result.maxConcurrent = integer(input.maxConcurrent, DEFAULTS.maxConcurrent, 1, 4, 'maxConcurrent', logger)
  result.turnTimeoutMs = integer(input.turnTimeoutMs, DEFAULTS.turnTimeoutMs, 10_000, 86_400_000, 'turnTimeoutMs', logger)
  result.startTimeoutMs = integer(input.startTimeoutMs, DEFAULTS.startTimeoutMs, 5_000, 600_000, 'startTimeoutMs', logger)

  if (Object.hasOwn(input, 'clientTimeZone')) {
    if (input.clientTimeZone === null || input.clientTimeZone === '') {
      result.clientTimeZone = null
    } else if (typeof input.clientTimeZone === 'string' && isTimeZone(input.clientTimeZone)) {
      result.clientTimeZone = input.clientTimeZone
    } else {
      logger?.warn(`[${PLUGIN_ID}] config "clientTimeZone" is not a valid IANA name; ignoring it`)
      result.clientTimeZone = null
    }
  } else {
    result.clientTimeZone = systemTimeZone()
  }

  if (result.startTimeoutMs >= result.turnTimeoutMs) {
    logger?.warn(
      `[${PLUGIN_ID}] config "startTimeoutMs" (${result.startTimeoutMs}) >= "turnTimeoutMs" `
      + `(${result.turnTimeoutMs}); clamping to turnTimeoutMs`,
    )
    result.startTimeoutMs = Math.max(5_000, Math.floor(result.turnTimeoutMs / 2))
  }

  return result
}

function resolveRoot(value, logger) {
  if (value === undefined || value === null || value === '') {
    return path.join(dshHome(), 'dispatch')
  }
  if (typeof value !== 'string') {
    logger?.warn(`[${PLUGIN_ID}] config "root" must be a string; using ${path.join(dshHome(), 'dispatch')}`)
    return path.join(dshHome(), 'dispatch')
  }
  if (!path.isAbsolute(value)) {
    logger?.warn(`[${PLUGIN_ID}] config "root" must be an absolute path; using ${path.join(dshHome(), 'dispatch')}`)
    return path.join(dshHome(), 'dispatch')
  }
  return path.normalize(value)
}

/** DSH_HOME：与 Host 自己认的一致（环境变量优先）。 */
export function dshHome() {
  const fromEnv = process.env.DSH_HOME
  if (typeof fromEnv === 'string' && fromEnv !== '') return fromEnv
  return path.join(os.homedir(), '.dsh')
}

function integer(value, fallback, min, max, label, logger) {
  if (value === undefined || value === null) return fallback
  const number = typeof value === 'string' && value.trim() !== '' ? Number(value) : value
  if (typeof number !== 'number' || !Number.isFinite(number) || !Number.isInteger(number)) {
    logger?.warn(`[${PLUGIN_ID}] config "${label}" must be an integer; using ${fallback}`)
    return fallback
  }
  if (number < min || number > max) {
    const clamped = Math.min(max, Math.max(min, number))
    logger?.warn(`[${PLUGIN_ID}] config "${label}" is out of range [${min}, ${max}]; using ${clamped}`)
    return clamped
  }
  return number
}

function isTimeZone(value) {
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: value })
    return true
  } catch {
    return false
  }
}

function systemTimeZone() {
  try {
    const zone = Intl.DateTimeFormat().resolvedOptions().timeZone
    return typeof zone === 'string' && isTimeZone(zone) ? zone : null
  } catch {
    return null
  }
}
