/**
 * 假 cordis 自测：不启动 DSH，直接把 `apply()` 装进一个最小 Host 上下文，
 * 用假服务跑完整个文件队列协议。
 *
 * 跑法：node test/self-test.mjs
 *
 * 它证明的是**协议逻辑**（认领、白名单、会话隔离、outbox 状态机、归档、重名、断点残留），
 * 不证明 DSH 真服务的签名 —— 那一条靠装进 desktop profile 后投真任务验收。
 */

import { promises as fs } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { randomUUID } from 'node:crypto'

import { apply, resolveConfig, dshHome } from '../lib/index.js'

let passed = 0
const failures = []

function check(label, condition, detail) {
  if (condition) {
    passed += 1
    console.log(`  PASS  ${label}`)
  } else {
    failures.push({ label, detail })
    console.log(`  FAIL  ${label}${detail === undefined ? '' : `  — ${detail}`}`)
  }
}

function equal(label, actual, expected) {
  check(label, Object.is(actual, expected), `expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`)
}

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))

async function waitFor(predicate, timeoutMs = 8000, label = 'condition') {
  const deadline = Date.now() + timeoutMs
  for (;;) {
    if (await predicate()) return true
    if (Date.now() > deadline) throw new Error(`timeout waiting for ${label}`)
    await sleep(30)
  }
}

async function readJson(file) {
  return JSON.parse(await fs.readFile(file, 'utf8'))
}

/** 谓词里用：文件还没写出来时返回 null，不要抛 ENOENT。 */
async function readJsonOrNull(file) {
  try {
    return JSON.parse(await fs.readFile(file, 'utf8'))
  } catch (error) {
    if (error && error.code === 'ENOENT') return null
    return null
  }
}

async function exists(file) {
  try {
    await fs.access(file)
    return true
  } catch {
    return false
  }
}

async function writeTask(dir, task) {
  await fs.mkdir(dir, { recursive: true })
  const file = path.join(dir, `${task.id}.json`)
  await fs.writeFile(file, `${JSON.stringify(task, null, 2)}\n`, 'utf8')
  return file
}

/** outbox 先落、任务文件随后归档 —— 断言归档前要等一下，别踩着这个时间差。 */
async function waitForFile(file, label = 'file', timeoutMs = 4000) {
  try {
    await waitFor(() => exists(file), timeoutMs, label)
    return true
  } catch {
    return false
  }
}

/** 一个"会说话"的假会话：prompt 之后先在 inbox 里排一会儿，再跑一轮，最后留一条 assistant 消息。 */
function createFakeSessionController({ startDelayMs = 120, turnDelayMs = 260, replyText = '收到' } = {}) {
  const sessions = new Map()
  let counter = 0

  const api = {
    calls: { create: 0, prompt: 0, wait: 0, state: 0 },
    sessions,

    async create(request) {
      api.calls.create += 1
      const sessionId = `session-fake-${++counter}`
      sessions.set(sessionId, {
        sessionId,
        workspaceId: request.workspaceId,
        cursor: 0,
        running: false,
        pendingInput: false,
        queue: [],
        records: [],
        prompts: [],
      })
      return { sessionId, agentPreset: 'default' }
    },

    async prompt(request, signal) {
      api.calls.prompt += 1
      const box = sessions.get(request.sessionId)
      if (box === undefined) throw Object.assign(new Error(`session "${request.sessionId}" not found`), { code: 'session/not-found' })
      box.prompts.push(request)
      const text = (request.content ?? []).filter(part => part.type === 'text').map(part => part.text).join('\n')
      // 模拟真实 Host 的异步唤醒：prompt 被接受 ≠ 这一轮已经开始。
      const t1 = setTimeout(() => {
        box.running = true
        box.cursor += 2 // user/message + turn/start
        const t2 = setTimeout(() => {
          box.records.push({
            type: 'event',
            event: {
              type: 'assistant/message',
              seq: box.cursor + 1,
              time: Date.now(),
              data: { turn: 1, step: 1, message: { content: [{ type: 'text', text: `${replyText}:${text.slice(0, 20)}` }] } },
            },
          })
          box.cursor += 1
          box.running = false
        }, turnDelayMs)
        t2.unref?.()
      }, startDelayMs)
      t1.unref?.()
      return { accepted: true }
    },

    async state(request) {
      api.calls.state += 1
      const box = sessions.get(request.sessionId)
      if (box === undefined) throw Object.assign(new Error(`session "${request.sessionId}" not found`), { code: 'session/not-found' })
      return { cursor: box.cursor, active: true, running: box.running, queue: [], pendingInput: [] }
    },

    async wait(request, signal) {
      api.calls.wait += 1
      const box = sessions.get(request.sessionId)
      if (box === undefined) throw Object.assign(new Error(`session "${request.sessionId}" not found`), { code: 'session/not-found' })
      const deadline = Date.now() + request.timeoutMs
      while (Date.now() < deadline) {
        if (signal.aborted) throw signal.reason ?? new Error('aborted')
        if (!box.running) {
          const records = box.records
            .filter(record => record.event.seq > (request.afterSeq ?? -1))
            .sort((a, b) => b.event.seq - a.event.seq)
            .slice(0, request.maxMessages ?? 40)
          return { reason: 'idle', state: await api.state(request), output: { records, truncated: false } }
        }
        await sleep(20)
      }
      return { reason: 'timeout', state: await api.state(request), output: { records: [], truncated: false } }
    },

    setRunning(sessionId, running) {
      const box = sessions.get(sessionId)
      box.running = running
    },

    /** 让上一次场景建的会话在新进程里"还在"（跨场景续聊用）。 */
    seed(sessionId, workspaceId, cursor = 3) {
      sessions.set(sessionId, {
        sessionId,
        workspaceId,
        cursor,
        running: false,
        pendingInput: false,
        queue: [],
        records: [],
        prompts: [],
      })
    },
  }
  return api
}

function createFakeWorkspaceRegistry(workspaces) {
  return {
    list() {
      return workspaces.map(workspace => ({
        id: workspace.id,
        path: workspace.path,
        title: workspace.title,
        sessionIds: [],
      }))
    },
    async resolveByPath(candidate) {
      const found = workspaces.find(workspace => workspace.path.toLowerCase() === String(candidate).toLowerCase())
      if (found !== undefined) return { id: found.id, path: found.path, title: found.title }
      // 真实现：路径不存在时 realpath 抛错；存在但没登记返回 undefined。
      if (String(candidate).includes('missing-dir')) {
        throw Object.assign(new Error(`ENOENT: no such file or directory, realpath '${candidate}'`), { code: 'ENOENT' })
      }
      return undefined
    },
  }
}

/** 最小 cordis 上下文：effect 立即执行并把 disposer 收起来；两个服务挂成 ctx 属性。 */
function createFakeContext({ sessionController, workspaceRegistry } = {}) {
  const logs = []
  const disposers = []
  const listeners = new Map()
  const record = level => (message) => logs.push({ level, message: String(message) })
  return {
    logs,
    sessionController,
    workspaceRegistry,
    logger: { info: record('info'), warn: record('warn'), error: record('error'), debug: record('debug') },
    effect(body, label) {
      Promise.resolve()
        .then(() => body())
        .then((dispose) => { if (typeof dispose === 'function') disposers.push({ dispose, label }) })
        .catch(error => logs.push({ level: 'error', message: `effect failed: ${error?.message ?? error}` }))
      return () => {}
    },
    on(event, fn) {
      const arr = listeners.get(event) ?? []
      arr.push(fn)
      listeners.set(event, arr)
      return () => {}
    },
    emit(event, payload) {
      for (const fn of listeners.get(event) ?? []) fn(payload)
    },
    async disposeAll() {
      while (disposers.length > 0) {
        const next = disposers.pop()
        await next.dispose()
      }
      // 让还在飞的 promise 落一次地，避免下个场景串台。
      await sleep(30)
    },
    disposers,
  }
}

// ═════════════════════════════ 开跑 ═════════════════════════════

const tempRoots = []
async function makeRoot(name) {
  const root = path.join(os.tmpdir(), `dsh-dispatch-test-${name}-${randomUUID().slice(0, 8)}`)
  tempRoots.push(root)
  await fs.mkdir(root, { recursive: true })
  return root
}

/** 场景收尾：无论如何都把本场景起的定时器/等待停掉，否则进程不退出。 */
const activeContexts = new Set()

function makeContext(options = {}) {
  const ctx = createFakeContext({
    sessionController: options.sessionController ?? createFakeSessionController(),
    workspaceRegistry: options.workspaceRegistry ?? createFakeWorkspaceRegistry([WORKSPACE]),
  })
  activeContexts.add(ctx)
  return ctx
}

async function scenario(name, fn) {
  console.log(`\n── ${name} ──`)
  try {
    await fn()
  } catch (error) {
    failures.push({ label: name, detail: error?.stack ?? String(error) })
    console.log(`  FAIL  ${name} threw: ${error?.message ?? error}`)
  } finally {
    for (const ctx of activeContexts) await ctx.disposeAll()
    activeContexts.clear()
  }
}

const WORKSPACE = { id: 'b35e165d-2d4a-4d9e-1111-000000000001', path: 'D:\\work\\shared', title: 'shared' }

// ── 1. 配置解析 ────────────────────────────────────────────────
await scenario('config resolution', async () => {
  const quiet = { warn() {}, info() {}, error() {}, debug() {} }
  const defaults = resolveConfig(undefined, quiet)
  equal('default root is <DSH_HOME>/dispatch', defaults.root, path.join(dshHome(), 'dispatch'))
  equal('default pollMs', defaults.pollMs, 1000)
  equal('default maxConcurrent', defaults.maxConcurrent, 1)

  const given = resolveConfig({ root: 'C:\\work\\dispatch', pollMs: 500, maxConcurrent: 2 }, quiet)
  equal('explicit root kept', given.root, 'C:\\work\\dispatch')
  equal('explicit pollMs kept', given.pollMs, 500)

  const bad = resolveConfig({ root: 'relative\\path', pollMs: 'soon', maxConcurrent: 9, clientTimeZone: 'Mars/Base' }, quiet)
  equal('relative root falls back', bad.root, path.join(dshHome(), 'dispatch'))
  equal('bad pollMs falls back', bad.pollMs, 1000)
  equal('maxConcurrent clamped to 4', bad.maxConcurrent, 4)
  equal('bad time zone dropped', bad.clientTimeZone, null)
})

// ── 2. 正常单：new → running → done + 归档 ──────────────────────
let firstSessionId = null
const happyRoot = await makeRoot('happy')
await scenario('happy path (mode: new)', async () => {
  const sessions = createFakeSessionController({ replyText: '收到' })
  const registry = createFakeWorkspaceRegistry([WORKSPACE])
  const ctx = makeContext({ sessionController: sessions, workspaceRegistry: registry })
  apply(ctx, { root: happyRoot, pollMs: 80, clientTimeZone: 'Asia/Shanghai' })
  await waitFor(() => ctx.logs.some(log => log.message.includes('queue active')), 3000, 'plugin start')

  const task = {
    id: 'task-20261205-001',
    cwd: WORKSPACE.path,
    prompt: '不调工具只回复收到',
    mode: 'new',
    sessionId: null,
    source: 'antigravity',
  }
  await writeTask(path.join(happyRoot, 'inbox'), task)

  const outbox = path.join(happyRoot, 'outbox', `${task.id}.json`)
  await waitFor(() => exists(outbox), 5000, 'outbox file')
  const first = await readJson(outbox)
  equal('first sight is status running', first.status, 'running')

  await waitFor(async () => (await readJsonOrNull(outbox))?.status === 'done', 8000, 'status done')
  const done = await readJson(outbox)
  equal('status done', done.status, 'done')
  check('sessionId was assigned', typeof done.sessionId === 'string' && done.sessionId.startsWith('session-'), done.sessionId)
  check('reply carries the assistant text', String(done.reply).includes('收到'), done.reply)
  check('startedAt / finishedAt present', typeof done.startedAt === 'string' && typeof done.finishedAt === 'string')
  equal('source echoed', done.source, 'antigravity')
  equal('workspaceId echoed', done.workspaceId, WORKSPACE.id)
  equal('phase finished', done.phase, 'finished')
  equal('inbox emptied', (await fs.readdir(path.join(happyRoot, 'inbox'))).length, 0)
  equal('processing emptied', (await fs.readdir(path.join(happyRoot, 'processing'))).length, 0)
  equal('task archived into done/', await exists(path.join(happyRoot, 'done', `${task.id}.json`)), true)
  equal('prompt carried the task text', sessions.sessions.get(done.sessionId).prompts[0].content[0].text, task.prompt)
  equal('prompt carried the time zone', sessions.sessions.get(done.sessionId).prompts[0].clientTimeZone, 'Asia/Shanghai')

  const ledger = await readJson(path.join(happyRoot, 'sessions.json'))
  check('ledger records the created session', ledger.sessions[done.sessionId] !== undefined)
  firstSessionId = done.sessionId
  await ctx.disposeAll()
})

// ── 3. resume：只认本插件建的会话 ───────────────────────────────
await scenario('mode: resume owns only plugin sessions', async () => {
  const sessions = createFakeSessionController({ replyText: '继续' })
  sessions.seed(firstSessionId, WORKSPACE.id)
  const registry = createFakeWorkspaceRegistry([WORKSPACE])
  const ctx = makeContext({ sessionController: sessions, workspaceRegistry: registry })
  apply(ctx, { root: happyRoot, pollMs: 80 })
  await waitFor(() => ctx.logs.some(log => log.message.includes('queue active')), 3000, 'plugin start')

  // 3a 外部会话 id：必须拒
  const foreign = {
    id: 'task-20261205-002', cwd: WORKSPACE.path, prompt: '插话', mode: 'resume', sessionId: 'session-hand-opened', source: 'claude-code',
  }
  await writeTask(path.join(happyRoot, 'inbox'), foreign)
  const foreignOutbox = path.join(happyRoot, 'outbox', `${foreign.id}.json`)
  await waitFor(async () => (await readJsonOrNull(foreignOutbox))?.status === 'error', 6000, 'foreign resume rejected')
  const rejected = await readJson(foreignOutbox)
  check('foreign session refused', String(rejected.error).includes('not owned by this plugin'), rejected.error)
  equal('refusal phase is resume', rejected.failedPhase, 'resume')
  check('foreign task archived', await waitForFile(path.join(happyRoot, 'done', `${foreign.id}.json`), 'foreign archive'))
  equal('sessionController.prompt never called for foreign session', sessions.calls.prompt, 0)

  // 3b 本插件建的会话：允许
  const owned = {
    id: 'task-20261205-003', cwd: WORKSPACE.path, prompt: '接着干', mode: 'resume', sessionId: firstSessionId, source: 'antigravity',
  }
  await writeTask(path.join(happyRoot, 'inbox'), owned)
  const ownedOutbox = path.join(happyRoot, 'outbox', `${owned.id}.json`)
  await waitFor(async () => (await readJsonOrNull(ownedOutbox))?.status === 'done', 8000, 'owned resume done')
  const resumed = await readJson(ownedOutbox)
  equal('resume reuses the same session', resumed.sessionId, firstSessionId)
  check('resume keeps the reply', String(resumed.reply).includes('继续'), resumed.reply)
  await ctx.disposeAll()
})

// ── 4. 白名单：未登记目录 / 不存在的目录 ────────────────────────
await scenario('workspace whitelist', async () => {
  const root = await makeRoot('whitelist')
  const sessions = createFakeSessionController()
  const ctx = makeContext({ sessionController: sessions, workspaceRegistry: createFakeWorkspaceRegistry([WORKSPACE]) })
  apply(ctx, { root, pollMs: 80 })
  await waitFor(() => ctx.logs.some(log => log.message.includes('queue active')), 3000, 'plugin start')

  const outside = { id: 'task-wl-1', cwd: 'C:\\Windows', prompt: 'x', mode: 'new', sessionId: null, source: 'test' }
  await writeTask(path.join(root, 'inbox'), outside)
  const out1 = path.join(root, 'outbox', `${outside.id}.json`)
  await waitFor(async () => (await readJsonOrNull(out1))?.status === 'error', 6000, 'unregistered rejected')
  const record1 = await readJson(out1)
  check('unregistered cwd rejected', String(record1.error).includes('not a registered workspace'), record1.error)
  equal('reject phase workspace', record1.failedPhase, 'workspace')
  check('allowed list included', Array.isArray(record1.allowedWorkspaces) && record1.allowedWorkspaces.length > 0)

  const missing = { id: 'task-wl-2', cwd: 'D:\\missing-dir\\x', prompt: 'x', mode: 'new', sessionId: null, source: 'test' }
  await writeTask(path.join(root, 'inbox'), missing)
  const out2 = path.join(root, 'outbox', `${missing.id}.json`)
  await waitFor(async () => (await readJsonOrNull(out2))?.status === 'error', 6000, 'missing dir rejected')
  check('missing dir rejected', String((await readJson(out2)).error).includes('not a resolvable directory'))

  equal('no session was created', sessions.calls.create, 0)
  await ctx.disposeAll()
})

// ── 5. 坏输入 ──────────────────────────────────────────────────
await scenario('bad input is rejected and archived', async () => {
  const root = await makeRoot('badinput')
  const ctx = makeContext()
  apply(ctx, { root, pollMs: 80 })
  await waitFor(() => ctx.logs.some(log => log.message.includes('queue active')), 3000, 'plugin start')

  // 5a 不是 JSON
  await fs.writeFile(path.join(root, 'inbox', 'task-broken.json'), '{ this is not json', 'utf8')
  const brokenOut = path.join(root, 'outbox', 'task-broken.json')
  await waitFor(async () => (await readJsonOrNull(brokenOut))?.status === 'error', 6000, 'broken json rejected')
  check('broken JSON reported', String((await readJsonOrNull(brokenOut))?.error).includes('not valid JSON'))
  check('broken file archived', await waitForFile(path.join(root, 'done', 'task-broken.json'), 'broken archive'))

  // 5b id 与文件名不一致
  await writeTask(path.join(root, 'inbox'), { id: 'other-id', cwd: WORKSPACE.path, prompt: 'x', mode: 'new' })
  // 文件名是 other-id.json → 一致；这里造不一致的：
  await fs.writeFile(path.join(root, 'inbox', 'task-mismatch.json'),
    JSON.stringify({ id: 'different', cwd: WORKSPACE.path, prompt: 'x', mode: 'new' }), 'utf8')
  const mismatchOut = path.join(root, 'outbox', 'task-mismatch.json')
  await waitFor(async () => (await readJsonOrNull(mismatchOut))?.status === 'error', 6000, 'id mismatch rejected')
  check('id mismatch reported', String((await readJsonOrNull(mismatchOut))?.error).includes('does not match the file name'))

  // 5c prompt 全是空白
  await writeTask(path.join(root, 'inbox'), { id: 'task-blank', cwd: WORKSPACE.path, prompt: '   \n ', mode: 'new' })
  const blankOut = path.join(root, 'outbox', 'task-blank.json')
  await waitFor(async () => (await readJsonOrNull(blankOut))?.status === 'error', 6000, 'blank prompt rejected')
  check('blank prompt reported', String((await readJsonOrNull(blankOut))?.error).includes('"prompt"'))
  await ctx.disposeAll()
})

// ── 6. 重名任务不覆盖历史 ────────────────────────────────────────
await scenario('duplicate task id does not overwrite history', async () => {
  const root = await makeRoot('duplicate')
  const ctx = makeContext()
  apply(ctx, { root, pollMs: 80 })
  await waitFor(() => ctx.logs.some(log => log.message.includes('queue active')), 3000, 'plugin start')

  const task = { id: 'task-dup', cwd: WORKSPACE.path, prompt: '第一次', mode: 'new', sessionId: null, source: 'test' }
  await writeTask(path.join(root, 'inbox'), task)
  const outbox = path.join(root, 'outbox', `${task.id}.json`)
  await waitFor(async () => (await readJsonOrNull(outbox))?.status === 'done', 8000, 'first run done')
  const firstReply = (await readJson(outbox)).reply

  await writeTask(path.join(root, 'inbox'), { ...task, prompt: '第二次' })
  await sleep(1500)
  const afterSecond = await readJson(outbox)
  equal('original outbox untouched', afterSecond.reply, firstReply)
  const doneFiles = (await fs.readdir(path.join(root, 'done'))).filter(name => name.startsWith('task-dup'))
  equal('both task files kept in done/', doneFiles.length, 2)
  const duplicates = (await fs.readdir(path.join(root, 'outbox'))).filter(name => name.startsWith('task-dup.duplicate'))
  equal('duplicate side record written', duplicates.length, 1)
  const side = await readJson(path.join(root, 'outbox', duplicates[0]))
  equal('side record is an error', side.status, 'error')
  equal('side record names the phase', side.failedPhase, 'duplicate')
  await ctx.disposeAll()
})

// ── 7. 并发上限 ────────────────────────────────────────────────
await scenario('maxConcurrent serializes the queue', async () => {
  const root = await makeRoot('concurrency')
  const sessions = createFakeSessionController({ startDelayMs: 30, turnDelayMs: 120 })
  const ctx = makeContext({ sessionController: sessions, workspaceRegistry: createFakeWorkspaceRegistry([WORKSPACE]) })
  apply(ctx, { root, pollMs: 50, maxConcurrent: 1 })
  await waitFor(() => ctx.logs.some(log => log.message.includes('queue active')), 3000, 'plugin start')

  for (const n of [1, 2, 3]) {
    await writeTask(path.join(root, 'inbox'), { id: `task-c-${n}`, cwd: WORKSPACE.path, prompt: `第 ${n} 个`, mode: 'new', sessionId: null, source: 'test' })
  }
  await waitFor(async () => {
    const names = await fs.readdir(path.join(root, 'done'))
    return names.filter(name => name.startsWith('task-c-')).length === 3
  }, 15000, 'three tasks archived')
  const statuses = await Promise.all([1, 2, 3].map(async (n) => (await readJson(path.join(root, 'outbox', `task-c-${n}.json`))).status))
  check('all three finished', statuses.every(status => status === 'done'), statuses.join(','))
  equal('three sessions created', sessions.calls.create, 3)
  await ctx.disposeAll()
})

// ── 8. 断点残留：上次没做完的任务 ───────────────────────────────
await scenario('leftover processing file is reported as interrupted', async () => {
  const root = await makeRoot('recovery')
  await fs.mkdir(path.join(root, 'processing'), { recursive: true })
  await fs.writeFile(path.join(root, 'processing', 'task-leftover.json'),
    JSON.stringify({ id: 'task-leftover', cwd: WORKSPACE.path, prompt: 'x', mode: 'new' }), 'utf8')

  const ctx = makeContext()
  apply(ctx, { root, pollMs: 80 })
  await waitFor(async () => exists(path.join(root, 'outbox', 'task-leftover.json')), 4000, 'recovery outbox')
  const record = await readJson(path.join(root, 'outbox', 'task-leftover.json'))
  equal('leftover marked error', record.status, 'error')
  equal('leftover phase interrupted', record.phase, 'interrupted')
  check('leftover explains itself', String(record.error).includes('interrupted'))
  check('leftover archived', await waitForFile(path.join(root, 'done', 'task-leftover.json'), 'leftover archive'))
  await ctx.disposeAll()
})

// ── 9. dispose 会停掉等待中的任务 ───────────────────────────────
await scenario('dispose aborts an in-flight turn', async () => {
  const root = await makeRoot('dispose')
  const sessions = createFakeSessionController({ startDelayMs: 10, turnDelayMs: 60_000 })
  const ctx = makeContext({ sessionController: sessions, workspaceRegistry: createFakeWorkspaceRegistry([WORKSPACE]) })
  apply(ctx, { root, pollMs: 50, turnTimeoutMs: 60_000 })
  await waitFor(() => ctx.logs.some(log => log.message.includes('queue active')), 3000, 'plugin start')

  const task = { id: 'task-dispose', cwd: WORKSPACE.path, prompt: '会一直跑', mode: 'new', sessionId: null, source: 'test' }
  await writeTask(path.join(root, 'inbox'), task)
  await waitFor(() => sessions.calls.prompt === 1, 6000, 'prompt accepted')
  await sleep(400)
  await ctx.disposeAll()
  await waitFor(async () => {
    if (!(await exists(path.join(root, 'outbox', 'task-dispose.json')))) return false
    const record = await readJson(path.join(root, 'outbox', 'task-dispose.json'))
    return record.status === 'error'
  }, 6000, 'dispose finalized the task')
  const record = await readJson(path.join(root, 'outbox', 'task-dispose.json'))
  equal('aborted task ends as error', record.status, 'error')
  check('aborted task archived', await waitForFile(path.join(root, 'done', 'task-dispose.json'), 'dispose archive'))
})

// ── 10. 回归验证：断点恢复应按 taskId 反查真实 sessionId ───────────
await scenario('recovery resolves sessionId by taskId from ledger', async () => {
  const root = await makeRoot('recovery-sid')
  await fs.mkdir(path.join(root, 'processing'), { recursive: true })
  await fs.writeFile(path.join(root, 'sessions.json'), JSON.stringify({
    version: 1,
    updatedAt: new Date().toISOString(),
    sessions: {
      'session-abc-999': {
        taskId: 'task-interrupted-sid',
        lastTaskId: 'task-interrupted-sid',
        cwd: WORKSPACE.path,
        workspaceId: WORKSPACE.id,
        createdAt: new Date().toISOString(),
        lastUsedAt: new Date().toISOString(),
      },
    },
  }), 'utf8')
  await fs.writeFile(path.join(root, 'processing', 'task-interrupted-sid.json'),
    JSON.stringify({ id: 'task-interrupted-sid', cwd: WORKSPACE.path, prompt: 'x', mode: 'new' }), 'utf8')

  const ctx = makeContext()
  apply(ctx, { root, pollMs: 80 })
  await waitFor(async () => exists(path.join(root, 'outbox', 'task-interrupted-sid.json')), 4000, 'recovery sid outbox')
  const record = await readJson(path.join(root, 'outbox', 'task-interrupted-sid.json'))
  equal('recovered sessionId matches ledger', record.sessionId, 'session-abc-999')
  equal('recovered phase interrupted', record.phase, 'interrupted')
  await ctx.disposeAll()
})

// ── 11. 回归验证：agent/error 且无答复时判 error 而非静默 done ────
await scenario('noReply with agentError fails instead of silent done', async () => {
  const root = await makeRoot('agent-err')
  const sessions = createFakeSessionController({ startDelayMs: 20, turnDelayMs: 50 })
  const origPrompt = sessions.prompt.bind(sessions)
  let boundCtx = null
  sessions.prompt = async (req) => {
    const box = sessions.sessions.get(req.sessionId)
    box.prompts.push(req)
    const t = setTimeout(() => {
      box.cursor += 2
      boundCtx.emit('agent/error', { agent: { id: req.sessionId }, error: new Error('upstream 502') })
      box.running = false
    }, 40)
    t.unref?.()
    return { accepted: true }
  }
  const ctx = makeContext({ sessionController: sessions })
  boundCtx = ctx
  apply(ctx, { root, pollMs: 60 })
  await waitFor(() => ctx.logs.some(log => log.message.includes('queue active')), 3000, 'plugin start')

  await writeTask(path.join(root, 'inbox'), { id: 'task-agent-err', cwd: WORKSPACE.path, prompt: 'test', mode: 'new', source: 'codex' })
  const out = path.join(root, 'outbox', 'task-agent-err.json')
  await waitFor(async () => {
    const r = await readJsonOrNull(out)
    return r && r.status !== 'running'
  }, 6000, 'agent error finalized')
  const rec = await readJson(out)
  equal('agent error ends as error', rec.status, 'error')
  equal('failedPhase is agent', rec.failedPhase, 'agent')
  check('error mentions upstream 502', String(rec.error).includes('upstream 502'), rec.error)
  await ctx.disposeAll()
  void origPrompt
})

// ═════════════════════════════ 收尾 ═════════════════════════════

for (const root of tempRoots) {
  await fs.rm(root, { recursive: true, force: true }).catch(() => {})
}

console.log(`\n${'─'.repeat(60)}`)
console.log(`PASS ${passed} / FAIL ${failures.length}`)
if (failures.length > 0) {
  for (const failure of failures) console.log(`  ✗ ${failure.label}: ${failure.detail ?? ''}`)
  process.exitCode = 1
} else {
  console.log('全部通过')
}
