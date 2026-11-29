// Copyright 2022 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import { Buffer } from 'node:buffer'
import process from 'node:process'
import { createInterface } from 'node:readline'
import { Readable } from 'node:stream'
import { type Mode } from 'node:fs'
import {
  $,
  within,
  ProcessOutput,
  ProcessPromise,
  path,
  os,
  Fail,
} from './core.ts'
import {
  type Duration,
  getLast,
  identity,
  isStringLiteral,
  noop,
  parseBool,
  parseDuration,
  proxyOverride,
  randomId,
  toCamelCase,
} from './util.ts'
import {
  type RequestInfo,
  type RequestInit,
  nodeFetch,
  minimist,
  fs,
} from './vendor.ts'

export { versions } from './versions.ts'

export function tempdir(
  prefix: string = `zx-${randomId()}`,
  mode?: Mode
): string {
  const dirpath = path.join(os.tmpdir(), prefix)
  fs.mkdirSync(dirpath, { recursive: true, mode })

  return dirpath
}

export function tempfile(
  name?: string,
  data?: string | Buffer,
  mode?: Mode
): string {
  const filepath = name
    ? path.join(tempdir(), name)
    : path.join(os.tmpdir(), `zx-${randomId()}`)

  if (data === undefined) fs.closeSync(fs.openSync(filepath, 'w', mode))
  else fs.writeFileSync(filepath, data, { mode })

  return filepath
}

export { tempdir as tmpdir, tempfile as tmpfile }

type ArgvOpts = minimist.Opts & { camelCase?: boolean; parseBoolean?: boolean }

export const parseArgv = (
  args: string[] = process.argv.slice(2),
  opts: ArgvOpts = {},
  defs: Record<string, any> = {}
): minimist.ParsedArgs =>
  Object.entries<string>(minimist(args, opts)).reduce<minimist.ParsedArgs>(
    (m, [k, v]) => {
      const kTrans = opts.camelCase ? toCamelCase : identity
      const vTrans = opts.parseBoolean ? parseBool : identity
      const [_k, _v] = k === '--' || k === '_' ? [k, v] : [kTrans(k), vTrans(v)]
      m[_k] = _v
      return m
    },
    defs as minimist.ParsedArgs
  )

export function updateArgv(args?: string[], opts?: ArgvOpts) {
  for (const k in argv) delete argv[k]
  parseArgv(args, opts, argv)
}

export const argv: minimist.ParsedArgs = parseArgv()

export function sleep(duration: Duration): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, parseDuration(duration))
  })
}

const responseToReadable = (response: Response, rs: Readable) => {
  const reader = response.body?.getReader()
  if (!reader) {
    rs._read = noop
    rs.push(null)
    return rs
  }
  rs._read = async () => {
    try {
      const result = await reader.read()
      rs.push(result.done ? null : Buffer.from(result.value))
    } catch (err) {
      rs.destroy(err as Error)
    }
  }
  rs._destroy = (err, cb) => {
    reader.cancel(err).then(
      () => cb(err),
      () => cb(err)
    )
  }
  return rs
}

const createFetchAbortController = (signal?: AbortSignal) => {
  const ac = new AbortController()
  let cleanup = noop
  if (signal) {
    if (signal.aborted) ac.abort(signal.reason)
    else {
      const onAbort = () => ac.abort(signal.reason)
      signal.addEventListener('abort', onAbort, { once: true })
      cleanup = () => signal.removeEventListener('abort', onAbort)
    }
  }
  return { ac, cleanup }
}

const rawStreams = new WeakMap<object, any>()

const abortProcess = (proc: ProcessPromise, err: unknown) => {
  if (proc.stage === 'fulfilled' || proc.stage === 'rejected') return
  if (proc.signal === proc.ac.signal) {
    proc.ac.abort(err)
    proc.run()
    if (!proc.child && proc.stage === 'running') {
      const abortErr = Object.assign(new Error('The operation was aborted'), {
        name: 'AbortError',
        code: 'ABORT_ERR',
        cause: err,
      })
      ;(proc as any).break?.(null, null, abortErr)
    }
  } else {
    ;(proc as any).break?.(null, null, err)
  }
}

const propagateStreamError = (dest: any, err: unknown) => {
  if (dest instanceof ProcessPromise) {
    abortProcess(dest, err)
    return
  }
  const raw = rawStreams.get(dest) ?? dest
  if (!raw || raw === process.stdout || raw === process.stderr || raw.destroyed)
    return
  if (typeof raw.destroy === 'function' && raw.listenerCount?.('error') > 0) {
    raw.destroy(err as Error)
  } else {
    raw.destroy?.()
  }
}

const unpipeTarget = (s: any, raw: any) => {
  if (raw instanceof ProcessPromise) {
    ;(raw as any)._stdin?.emit?.('unpipe', s, { hasUnpiped: false })
  }
}

const wrapFetchStream = <S>(stream: S, rs: Readable): S => {
  if (
    !stream ||
    typeof (stream as any).pipe !== 'function' ||
    stream === (process.stdout as any) ||
    stream === (process.stderr as any)
  ) {
    return stream
  }

  const s = stream as any
  const targets = new Map<any, any>()
  const isReadable = typeof s.read === 'function'
  let writableDone = Boolean(s.writableFinished)
  let readableDone = !isReadable || Boolean(s.readableEnded)
  let lastErr: unknown
  let errored = false
  let cleaned = false
  let restoreHooks: (() => void) | undefined

  const cleanup = (normal = false) => {
    if (cleaned) return
    cleaned = true
    s.off?.('error', forwardError)
    s.off?.('close', onClose)
    s.off?.('finish', onFinish)
    s.off?.('end', onEnd)
    s.off?.('unpipe', onUnpipe)
    rs.off?.('close', onRsClose)
    restoreHooks?.()
    restoreHooks = undefined
    if (!normal) rs.unpipe?.(s)
    if (!rs.destroyed) rs.destroy()
    if (
      !normal &&
      !errored &&
      isReadable &&
      !readableDone &&
      !s.readableEnded &&
      targets.size > 0
    ) {
      const err = s.errored || new Error('Stream destroyed prematurely')
      for (const target of targets.values()) propagateStreamError(target, err)
    }
    if (!normal) {
      for (const raw of targets.keys()) {
        origUnpipe?.call(s, raw)
        unpipeTarget(s, raw)
      }
    }
    targets.clear()
  }

  const forwardError = (err: unknown) => {
    if (errored) return
    errored = true
    lastErr = err
    for (const target of targets.values()) propagateStreamError(target, err)
    cleanup(false)
  }

  const onClose = () => cleanup(false)

  const onFinish = () => {
    writableDone = true
    if (readableDone || (isReadable && s.readableEnded)) cleanup(true)
  }

  const onEnd = () => {
    readableDone = true
    if (writableDone) cleanup(true)
  }

  const onUnpipe = () => {
    if (s.destroyed && !targets.size) cleanup(false)
  }

  const onRsClose = () => {
    if (s.destroyed && !targets.size) cleanup(false)
  }

  s.once('close', onClose)
  s.once('finish', onFinish)
  if (isReadable) s.once('end', onEnd)
  s.on('unpipe', onUnpipe)
  rs.once('close', onRsClose)

  const origPipe = s.pipe
  const origUnpipe = s.unpipe
  const origDestroy = s.destroy

  const pipeOverride = function (this: any, dest: any, ...args: any[]) {
    const raw = rawStreams.get(dest) ?? dest
    const next = origPipe.apply(s, [raw, ...args])
    const wrapped =
      next instanceof ProcessPromise ? next : wrapFetchStream(next, rs)
    if (!targets.size) s.on('error', forwardError)
    targets.set(raw, wrapped)
    if (errored) propagateStreamError(wrapped, lastErr)
    return wrapped
  }

  const unpipeOverride = function (this: any, dest?: any) {
    if (dest === undefined) {
      const prev = [...targets.keys()]
      targets.clear()
      s.off?.('error', forwardError)
      const res = origUnpipe.apply(s, [])
      for (const raw of prev) unpipeTarget(s, raw)
      return res
    }
    const raw = rawStreams.get(dest) ?? dest
    targets.delete(raw)
    if (!targets.size) s.off?.('error', forwardError)
    const res = origUnpipe.apply(s, [raw])
    unpipeTarget(s, raw)
    return res
  }

  const destroyOverride = function (this: any, ...args: any[]) {
    const wasDestroyed = s.destroyed
    const res = origDestroy.apply(s, args)
    if (wasDestroyed || !args[0] || !targets.size) cleanup(false)
    return res
  }

  const canWrapDestroy = typeof origDestroy === 'function'

  if (Object.isExtensible(s)) {
    const pipeDesc = Object.getOwnPropertyDescriptor(s, 'pipe')
    const unpipeDesc = Object.getOwnPropertyDescriptor(s, 'unpipe')
    const destroyDesc = canWrapDestroy
      ? Object.getOwnPropertyDescriptor(s, 'destroy')
      : undefined
    if (
      (!pipeDesc || pipeDesc.configurable) &&
      (!unpipeDesc || unpipeDesc.configurable) &&
      (!canWrapDestroy || !destroyDesc || destroyDesc.configurable)
    ) {
      const descriptors: PropertyDescriptorMap = {
        pipe: { value: pipeOverride, configurable: true, writable: true },
        unpipe: { value: unpipeOverride, configurable: true, writable: true },
      }
      if (canWrapDestroy) {
        descriptors.destroy = {
          value: destroyOverride,
          configurable: true,
          writable: true,
        }
      }
      Object.defineProperties(s, descriptors)
      restoreHooks = () => {
        if (s.pipe === pipeOverride) {
          if (pipeDesc) Object.defineProperty(s, 'pipe', pipeDesc)
          else delete s.pipe
        }
        if (s.unpipe === unpipeOverride) {
          if (unpipeDesc) Object.defineProperty(s, 'unpipe', unpipeDesc)
          else delete s.unpipe
        }
        if (canWrapDestroy && s.destroy === destroyOverride) {
          if (destroyDesc) Object.defineProperty(s, 'destroy', destroyDesc)
          else delete s.destroy
        }
      }
      return stream
    }
  }

  const overrides: Record<string, any> = {
    pipe: pipeOverride,
    unpipe: unpipeOverride,
  }
  if (canWrapDestroy) overrides.destroy = destroyOverride
  const proxy = proxyOverride(s, overrides)
  rawStreams.set(proxy, s)
  return proxy as S
}

export function fetch(
  url: RequestInfo,
  init?: RequestInit
): Promise<Response> & {
  pipe: {
    (dest: TemplateStringsArray, ...args: any[]): ProcessPromise
    <D>(dest: D): D
  }
} {
  $.log({ kind: 'fetch', url, init, verbose: !$.quiet && $.verbose })
  const p = nodeFetch(url, init)

  return Object.assign(p, {
    pipe(dest: any, ...args: any[]) {
      const rs = new Readable()
      let cleanupSignal = noop
      let _dest: any
      if (isStringLiteral(dest, ...args)) {
        const ctrl = createFetchAbortController(init?.signal as AbortSignal)
        cleanupSignal = ctrl.cleanup
        _dest = $({
          halt: true,
          ac: ctrl.ac,
        })(dest as TemplateStringsArray, ...args)
      } else {
        _dest = dest
      }
      const isP = _dest instanceof ProcessPromise
      const rawDest = isP ? _dest : (rawStreams.get(_dest) ?? _dest)
      const outDest = isP ? _dest : wrapFetchStream(rawDest, rs)
      const abort = (err: unknown) => {
        if (!rs.destroyed) rs.destroy()
        propagateStreamError(outDest, err)
      }
      if (isP) {
        _dest
          .finally(() => {
            cleanupSignal()
            cleanupSignal = noop
            if (!rs.destroyed) rs.destroy()
          })
          .catch(noop)
      }
      rs.on('error', abort)
      p.then((r) => {
        if (rs.destroyed) {
          r.body?.cancel?.().catch(noop)
          return
        }
        if (isP) {
          if (_dest.stage === 'fulfilled' || _dest.stage === 'rejected') {
            r.body?.cancel?.().catch(noop)
            return
          }
          responseToReadable(r, rs).pipe(_dest.run() as any)
          return
        }
        if (rawDest?.writableEnded || rawDest?.destroyed) {
          r.body?.cancel?.().catch(noop)
          return
        }
        responseToReadable(r, rs).pipe(rawDest)
      }, abort)
      return outDest
    },
  })
}

export function echo(...args: any[]): void
export function echo(pieces: TemplateStringsArray, ...args: any[]) {
  const msg = isStringLiteral(pieces, ...args)
    ? args.map((a, i) => pieces[i] + stringify(a)).join('') + getLast(pieces)
    : [pieces, ...args].map(stringify).join(' ')

  console.log(msg)
}

function stringify(arg: any) {
  return arg instanceof ProcessOutput ? arg.toString().trimEnd() : `${arg}`
}

export async function question(
  query?: string,
  {
    choices,
    input = process.stdin,
    output = process.stdout,
  }: {
    choices?: string[]
    input?: NodeJS.ReadStream
    output?: NodeJS.WriteStream
  } = {}
): Promise<string> {
  /* c8 ignore next 5 */
  const completer = Array.isArray(choices)
    ? (line: string) => {
        const hits = choices.filter((c) => c.startsWith(line))
        return [hits.length ? hits : choices, line]
      }
    : undefined
  const rl = createInterface({
    input,
    output,
    terminal: true,
    completer,
  })

  return new Promise((resolve) =>
    rl.question(query ?? '', (answer) => {
      rl.close()
      resolve(answer)
    })
  )
}

export async function stdin(stream: Readable = process.stdin): Promise<string> {
  let buf = ''
  for await (const chunk of stream.setEncoding('utf8')) {
    buf += chunk
  }
  return buf
}

export async function retry<T>(count: number, callback: () => T): Promise<T>
export async function retry<T>(
  count: number,
  duration: Duration | Generator<number>,
  callback: () => T
): Promise<T>
export async function retry<T>(
  count: number,
  d: Duration | Generator<number> | (() => T),
  cb?: () => T
): Promise<T> {
  if (typeof d === 'function') return retry(count, 0, d)
  if (!cb) throw new Fail('Callback is required for retry')

  const total = count
  const gen =
    typeof d === 'object'
      ? d
      : (function* (d) {
          while (true) yield d
        })(parseDuration(d))

  let attempt = 0
  let lastErr: unknown
  while (count-- > 0) {
    attempt++
    try {
      return await cb()
    } catch (err) {
      lastErr = err
      const delay = gen.next().value

      $.log({
        kind: 'retry',
        total,
        attempt,
        delay,
        exception: err,
        verbose: !$.quiet && $.verbose,
        error: `FAIL Attempt: ${attempt}/${total}, next: ${delay}`, // legacy
      })
      if (delay > 0) await sleep(delay)
    }
  }
  throw lastErr
}

export function* expBackoff(
  max: Duration = '60s',
  delay: Duration = '100ms'
): Generator<number, void, unknown> {
  const maxMs = parseDuration(max)
  const randMs = parseDuration(delay)
  let n = 0
  while (true) {
    yield Math.min(randMs * 2 ** n++, maxMs)
  }
}

export async function spinner<T>(callback: () => T): Promise<T>
export async function spinner<T>(title: string, callback: () => T): Promise<T>
export async function spinner<T>(
  title: string | (() => T),
  callback?: () => T
): Promise<T> {
  if (typeof title === 'function') return spinner('', title)
  if ($.quiet || process.env.CI) return callback!()

  let i = 0
  const stream = $.log.output || process.stderr
  const spin = () => stream.write(`  ${'⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏'[i++ % 10]} ${title}\r`)
  return within(async () => {
    $.verbose = false
    const id = setInterval(spin, 100)

    try {
      return await callback!()
    } finally {
      clearInterval(id as ReturnType<typeof setTimeout>)
      stream.write(' '.repeat((process.stdout.columns || 1) - 1) + '\r')
    }
  })
}
