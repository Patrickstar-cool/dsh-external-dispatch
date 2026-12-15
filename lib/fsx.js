/**
 * 极小的文件工具：原子写 JSON、原子移动、目录准备。
 *
 * 为什么不用 `fs.watch`：Windows 上 `fs.watch` 在 Some(网络盘 / 目录重建 / 编辑器的
 * 保存方式) 下会漏事件，而且漏了不报错。队列靠 `readdir` 轮询，慢一点但**不掉单**。
 */

import { promises as fs } from 'node:fs'
import path from 'node:path'

/** @param {readonly string[]} dirs */
export async function ensureDirs(dirs) {
  for (const dir of dirs) await fs.mkdir(dir, { recursive: true })
}

/** 同一目录下的临时名（保证 rename 不跨卷）。 */
function tmpNameFor(file) {
  const dir = path.dirname(file)
  const base = path.basename(file)
  const unique = `${process.pid.toString(36)}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`
  return path.join(dir, `.${base}.${unique}.tmp`)
}

/**
 * 原子写 JSON：先写 `.tmp` 再改名，读到一半的读者不会看到半截文件。
 * @param {string} file 目标路径
 * @param {unknown} value 可 JSON 序列化的值
 */
export async function writeJsonAtomic(file, value) {
  const tmp = tmpNameFor(file)
  await fs.writeFile(tmp, `${JSON.stringify(value, null, 2)}\n`, 'utf8')
  try {
    await fs.rename(tmp, file)
  } catch (error) {
    await fs.rm(tmp, { force: true })
    throw error
  }
}

/** @param {string} file */
export async function readJsonFile(file) {
  return JSON.parse(await fs.readFile(file, 'utf8'))
}

/** @param {string} from @param {string} to */
export async function moveFile(from, to) {
  await fs.rename(from, to)
}

/** @param {string} file @returns {Promise<boolean>} */
export async function fileExists(file) {
  try {
    await fs.access(file)
    return true
  } catch {
    return false
  }
}

/** @param {string} dir @returns {Promise<string[]>} 目录里以 .json 结尾的文件名 */
export async function listJsonFiles(dir) {
  let names
  try {
    names = await fs.readdir(dir)
  } catch (error) {
    if (error && error.code === 'ENOENT') return []
    throw error
  }
  return names.filter(name => name.toLowerCase().endsWith('.json')).sort()
}

/** @param {number} ms */
export function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, Math.max(0, ms)))
}

/** ISO 时间戳（带毫秒，本地时区不影响，统一 UTC）。 */
export function nowIso() {
  return new Date().toISOString()
}

/**
 * 文件名唯一化：目标已存在时追加时间戳，绝不覆盖已有文件。
 * @param {string} dir @param {string} fileName
 */
export async function uniqueTarget(dir, fileName) {
  const candidate = path.join(dir, fileName)
  if (!(await fileExists(candidate))) return candidate
  const stamp = new Date().toISOString().replace(/[:.]/g, '-').replace('T', '_').slice(0, 19)
  const ext = path.extname(fileName)
  const stem = fileName.slice(0, fileName.length - ext.length)
  const renamed = path.join(dir, `${stem}.${stamp}.${Math.random().toString(36).slice(2, 6)}${ext}`)
  return renamed
}
