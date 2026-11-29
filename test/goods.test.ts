// Copyright 2021 Google LLC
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

import assert from 'node:assert'
import http from 'node:http'
import { test, describe, after } from 'node:test'
import { Duplex, PassThrough, Transform, Writable } from 'node:stream'
import { finished } from 'node:stream/promises'
import { $, chalk, fs, path, dotenv } from '../src/index.ts'
import {
  echo,
  sleep,
  argv,
  parseArgv,
  updateArgv,
  stdin,
  spinner,
  fetch,
  retry,
  question,
  expBackoff,
  tempfile,
  tempdir,
  tmpdir,
  tmpfile,
  versions,
} from '../src/goods.ts'
import process from 'node:process'

const __dirname = new URL('.', import.meta.url).pathname
const root = path.resolve(__dirname, '..')

describe('goods', () => {
  function zx(script) {
    return $`node build/cli.js --eval ${script}`.nothrow().timeout('5s')
  }

  describe('question()', async () => {
    test('works', async () => {
      let contents = ''
      class Input extends Duplex {
        constructor() {
          super()
        }
        _read() {}
        _write(chunk, encoding, callback) {
          this.push(chunk)
          callback()
        }
        _final() {
          this.push(null)
        }
      }
      const input = new Input() as any
      const output = new Writable({
        write: function (chunk, encoding, next) {
          contents += chunk.toString()
          next()
        },
      }) as NodeJS.WriteStream

      setTimeout(() => {
        input.write('foo\n')
        input.end()
      }, 10)
      const result = await question('foo or bar? ', {
        choices: ['foo', 'bar'],
        input,
        output,
      })

      assert.equal(result, 'foo')
      assert(contents.includes('foo or bar? '))
    })

    test('integration', async () => {
      const p = $`node build/cli.js --eval "
  let answer = await question('foo or bar? ', { choices: ['foo', 'bar'] })
  echo('Answer is', answer)
"`
      p.stdin.write('foo\n')
      p.stdin.end()
      assert.match((await p).stdout, /Answer is foo/)
    })
  })

  test('echo() works', async () => {
    const log = console.log
    let stdout = ''
    console.log = (...args) => {
      stdout += args.join(' ')
    }
    echo(chalk.cyan('foo'), chalk.green('bar'), chalk.bold('baz'))
    echo`${chalk.cyan('foo')} ${chalk.green('bar')} ${chalk.bold('baz')}`
    echo(
      await $`echo ${chalk.cyan('foo')}`,
      await $`echo ${chalk.green('bar')}`,
      await $`echo ${chalk.bold('baz')}`
    )
    console.log = log
    assert.match(stdout, /foo/)
  })

  test('sleep() works', async () => {
    const now = Date.now()
    await sleep(100)
    assert.ok(Date.now() >= now + 99)
  })

  describe('retry()', () => {
    test('works', async () => {
      let count = 0
      const result = await retry(5, () => {
        count++
        if (count < 5) throw new Error('fail')
        return 'success'
      })
      assert.equal(result, 'success')
      assert.equal(count, 5)
    })

    test('works with custom delay and limit', async () => {
      const now = Date.now()
      let count = 0
      try {
        await retry(3, '2ms', () => {
          count++
          throw new Error('fail')
        })
      } catch (e) {
        assert.match(e.message, /fail/)
        assert.ok(Date.now() >= now + 4)
        assert.equal(count, 3)
      }
    })

    test('throws undefined on count misconfiguration', async () => {
      try {
        await retry(0, () => 'ok')
      } catch (e) {
        assert.equal(e, undefined)
      }
    })

    test('throws err on empty callback', async () => {
      try {
        // @ts-ignore
        await retry(5)
      } catch (e) {
        assert.match(e.message, /Callback is required for retry/)
      }
    })

    test('supports expBackoff', async () => {
      const result = await retry(5, expBackoff('10ms'), () => {
        if (Math.random() < 0.1) throw new Error('fail')
        return 'success'
      })

      assert.equal(result, 'success')
    })

    test('integration', async () => {
      const now = Date.now()
      const p = await zx(`
    try {
      await retry(5, '50ms', () => $\`exit 123\`)
    } catch (e) {
      echo('exitCode:', e.exitCode)
    }
    await retry(5, () => $\`exit 0\`)
    echo('success')
`)
      assert.ok(p.toString().includes('exitCode: 123'))
      assert.ok(p.toString().includes('success'))
      assert.ok(Date.now() >= now + 50 * (5 - 1))
    })

    test('integration with expBackoff', async () => {
      const now = Date.now()
      const p = await zx(`
    try {
      await retry(5, expBackoff('60s', 0), () => $\`exit 123\`)
    } catch (e) {
      echo('exitCode:', e.exitCode)
    }
    echo('success')
`)
      assert.ok(p.toString().includes('exitCode: 123'))
      assert.ok(p.toString().includes('success'))
      assert.ok(Date.now() >= now + 2 + 4 + 8 + 16 + 32)
    })
  })

  test('expBackoff()', async () => {
    const g = expBackoff('10s', '100ms')

    const [a, b, c] = [
      g.next().value,
      g.next().value,
      g.next().value,
    ] as number[]

    assert.equal(a, 100)
    assert.equal(b, 200)
    assert.equal(c, 400)
  })

  describe('spinner()', () => {
    test('works', async () => {
      let contents = ''
      const { CI } = process.env
      const output = new Writable({
        write: function (chunk, encoding, next) {
          contents += chunk.toString()
          next()
        },
      })

      delete process.env.CI
      $.log.output = output as NodeJS.WriteStream

      const p = spinner(() => sleep(100))

      delete $.log.output
      process.env.CI = CI

      await p
      assert(contents.includes('⠋'))
    })

    describe('integration', () => {
      test('works', async () => {
        const out = await zx(
          `
    process.env.CI = ''
    echo(await spinner(async () => {
      await sleep(100)
      await $\`echo hidden\`
      return $\`echo result\`
    }))
  `
        )
        assert(out.stdout.includes('result'))
        assert(out.stderr.includes('⠋'))
        assert(!out.stderr.includes('result'))
        assert(!out.stderr.includes('hidden'))
      })

      test('with title', async () => {
        const out = await zx(
          `
    process.env.CI = ''
    await spinner('processing', () => sleep(100))
  `
        )
        assert.match(out.stderr, /processing/)
      })

      test('disabled in CI', async () => {
        const out = await zx(
          `
    process.env.CI = 'true'
    await spinner('processing', () => sleep(100))
  `
        )
        assert.doesNotMatch(out.stderr, /processing/)
      })

      test('stops on throw', async () => {
        const out = await zx(`
    await spinner('processing', () => $\`wtf-cmd\`)
  `)
        assert.match(out.stderr, /Error:/)
        assert(out.exitCode !== 0)
      })
    })
  })

  describe('args', () => {
    test('parseArgv() works', () => {
      assert.deepEqual(
        parseArgv(
          // prettier-ignore
          [
            '--foo-bar', 'baz',
            '-a', '5',
            '-a', '42',
            '--aaa', 'AAA',
            '--force',
            './some.file',
            '--b1', 'true',
            '--b2', 'false',
            '--b3',
            '--b4', 'false',
            '--b5', 'true',
            '--b6', 'str'
          ],
          {
            boolean: ['force', 'b3', 'b4', 'b5', 'b6'],
            camelCase: true,
            parseBoolean: true,
            alias: { a: 'aaa' },
          },
          {
            def: 'def',
          }
        ),
        {
          a: [5, 42, 'AAA'],
          aaa: [5, 42, 'AAA'],
          fooBar: 'baz',
          force: true,
          _: ['./some.file', 'str'],
          b1: true,
          b2: false,
          b3: true,
          b4: false,
          b5: true,
          b6: true,
          def: 'def',
        }
      )
    })

    test('updateArgv() works', () => {
      updateArgv(['--foo', 'bar'])
      assert.deepEqual(argv, {
        _: [],
        foo: 'bar',
      })
    })
  })

  test('stdin()', async () => {
    const stream = fs.createReadStream(path.resolve(root, 'package.json'))
    const input = await stdin(stream)
    assert.match(input, /"name": "zx"/)
  })

  test('fetch()', async () => {
    const req1 = fetch('https://github.com/')
    const req2 = fetch('https://github.com/')
    const req3 = fetch('https://github.com/', { method: 'OPTIONS' })

    const p1 = (await req1.pipe`cat`).stdout
    const p2 = (await req2.pipe($`cat`)).stdout
    const p3 = (await req3.pipe`cat`).stdout

    assert.equal((await req1).status, 200)
    assert.equal((await req2).status, 200)
    assert.equal((await req3).status, 404)
    assert(p1.includes('GitHub'))
    assert(p2.includes('GitHub'))
    assert(p3.includes('GitHub'))
  })

  describe('fetch().pipe() offline', () => {
    let server: http.Server
    let baseUrl: string

    const startServer = () =>
      new Promise<void>((resolve) => {
        server = http.createServer((req, res) => {
          if (req.url === '/ok') {
            res.writeHead(200, { 'content-type': 'text/plain' })
            res.write('hello ')
            setTimeout(() => res.end('world'), 10)
          } else if (req.url === '/empty') {
            res.writeHead(204)
            res.end()
          } else if (req.url === '/drop') {
            res.writeHead(200, {
              'content-type': 'text/plain',
              'content-length': '1000',
            })
            res.write('partial')
            setTimeout(() => res.socket?.destroy(), 10)
          } else if (req.url === '/slow') {
            res.writeHead(200, { 'content-type': 'text/plain' })
            res.write('start\n')
            req.on('close', () => res.destroy())
          } else if (req.url === '/delayed') {
            const timer = setTimeout(() => {
              if (!res.destroyed) {
                res.writeHead(200, { 'content-type': 'text/plain' })
                res.end('delayed')
              }
            }, 60)
            req.on('close', () => clearTimeout(timer))
          } else {
            res.writeHead(404)
            res.end('not found')
          }
        })
        server.listen(0, '127.0.0.1', () => {
          const addr = server.address() as { port: number }
          baseUrl = `http://127.0.0.1:${addr.port}`
          resolve()
        })
      })

    after(() => {
      server?.closeAllConnections?.()
      server?.close()
    })

    test('pipes to Writable, PassThrough, WriteStream, Transform, and ProcessPromise', async () => {
      await startServer()

      const wChunks: string[] = []
      const writable = new Writable({
        write(chunk, _, cb) {
          wChunks.push(chunk.toString())
          cb()
        },
      })
      await finished(fetch(`${baseUrl}/ok`).pipe(writable))
      assert.equal(wChunks.join(''), 'hello world')

      const pt = new PassThrough()
      const ptChunks: string[] = []
      pt.on('data', (c) => ptChunks.push(c.toString()))
      await finished(fetch(`${baseUrl}/ok`).pipe(pt))
      assert.equal(ptChunks.join(''), 'hello world')

      const outFile = tempfile()
      await finished(fetch(`${baseUrl}/ok`).pipe(fs.createWriteStream(outFile)))
      assert.equal(await fs.readFile(outFile, 'utf8'), 'hello world')
      await fs.rm(outFile)

      const upper = new Transform({
        transform(chunk, _, cb) {
          cb(null, chunk.toString().toUpperCase())
        },
      })
      const transformed = await fetch(`${baseUrl}/ok`)
        .pipe(upper)
        .pipe($`cat`)
      assert.equal(transformed.stdout, 'HELLO WORLD')

      const procOut = await fetch(`${baseUrl}/ok`).pipe($`cat`)
      assert.equal(procOut.stdout, 'hello world')

      const litOut = await fetch(`${baseUrl}/ok`).pipe`cat`
      assert.equal(litOut.stdout, 'hello world')

      const emptyPt = new PassThrough()
      emptyPt.resume()
      await finished(fetch(`${baseUrl}/empty`).pipe(emptyPt))

      // Preserves identity (===), instanceof, enumerable keys, and restores descriptors on close
      const origTr = new Transform({
        transform(chunk, _, cb) {
          cb(null, chunk)
        },
      })
      const keysBefore = Object.keys(origTr)
      const trWrapped = fetch(`${baseUrl}/ok`).pipe(origTr)
      assert.equal(trWrapped, origTr)
      assert.ok(trWrapped instanceof Transform)
      assert.deepEqual(Object.keys(origTr), keysBefore)
      // Calling origTr.pipe() directly works identically
      const directOut = await origTr.pipe($`cat`)
      assert.equal(directOut.stdout, 'hello world')
      await sleep(10)
      assert.equal(Object.getOwnPropertyDescriptor(origTr, 'pipe'), undefined)
      assert.equal(Object.getOwnPropertyDescriptor(origTr, 'unpipe'), undefined)

      assert.equal(
        fetch(`${baseUrl}/empty`).pipe(process.stdout),
        process.stdout
      )

      // Cleans up external AbortSignal listeners on normal completion
      const sharedAc = new AbortController()
      const sigReq = fetch(`${baseUrl}/ok`, {
        signal: sharedAc.signal,
      })
      const addedListeners = new Set<any>()
      let removes = 0
      const origAdd = sharedAc.signal.addEventListener.bind(sharedAc.signal)
      const origRemove = sharedAc.signal.removeEventListener.bind(
        sharedAc.signal
      )
      sharedAc.signal.addEventListener = (
        type: any,
        fn: any,
        ...rest: any[]
      ) => {
        if (type === 'abort') addedListeners.add(fn)
        return (origAdd as any)(type, fn, ...rest)
      }
      sharedAc.signal.removeEventListener = (
        type: any,
        fn: any,
        ...rest: any[]
      ) => {
        if (type === 'abort' && addedListeners.has(fn)) removes++
        return (origRemove as any)(type, fn, ...rest)
      }
      const sigOk = await sigReq.pipe`cat`
      assert.equal(sigOk.stdout, 'hello world')
      await sleep(10)
      assert.equal(addedListeners.size, 1)
      assert.equal(removes, 1)

      // Multiple consumers on a shared Transform/PassThrough
      const shared = fetch(`${baseUrl}/ok`).pipe(new PassThrough())
      const [m1, m2] = await Promise.all([
        shared.pipe($`cat`),
        shared.pipe($`wc -c`),
      ])
      assert.equal(m1.stdout, 'hello world')
      assert.equal(m2.stdout.trim(), '11')

      // Early consumer exit cancels underlying response stream
      const headRes = await fetch(`${baseUrl}/slow`).pipe`head -n 1`
      assert.equal(headRes.stdout, 'start\n')
    })

    test('propagates fetch, abort, and reader errors without unhandled rejections or unhandled error events', async () => {
      if (!server) await startServer()

      const unhandled: unknown[] = []
      const onUnhandled = (err: unknown) => unhandled.push(err)
      process.on('unhandledRejection', onUnhandled)

      try {
        await assert.rejects(
          () => fetch('http://127.0.0.1:1').pipe`cat`,
          (e: any) => e.cause?.name === 'AbortError' && e.cause?.cause != null
        )

        const ac1 = new AbortController()
        await assert.rejects(
          () => fetch('http://127.0.0.1:1', { signal: ac1.signal }).pipe`cat`
        )

        const ac2 = new AbortController()
        const slowProc = fetch(`${baseUrl}/slow`, { signal: ac2.signal })
          .pipe`cat`
        setTimeout(() => ac2.abort(), 30)
        await assert.rejects(() => slowProc)

        const errPt = new PassThrough()
        await assert.rejects(() =>
          finished(fetch('http://127.0.0.1:1').pipe(errPt))
        )

        // Standalone Writable without error listener is destroyed (not cleanly ended)
        const silentPt = new PassThrough()
        const silentReq = fetch('http://127.0.0.1:1')
        silentReq.pipe(silentPt)
        await assert.rejects(() => silentReq)
        await sleep(20)
        assert.equal(silentPt.destroyed, true)

        // Transform -> ProcessPromise must reject (never mask failure as EOF)
        const tr = new Transform({
          transform(chunk, _, cb) {
            cb(null, chunk)
          },
        })
        await assert.rejects(
          () =>
            fetch('http://127.0.0.1:1')
              .pipe(tr)
              .pipe($`cat`),
          (e: any) => e.cause?.name === 'AbortError' && e.cause?.cause != null
        )

        // Multi-stage Transform -> Transform -> ProcessPromise & Transform -> WriteStream
        const trA = new Transform({
          transform(chunk, _, cb) {
            cb(null, chunk)
          },
        })
        const trB = new Transform({
          transform(chunk, _, cb) {
            cb(null, chunk)
          },
        })
        await assert.rejects(() =>
          fetch('http://127.0.0.1:1')
            .pipe(trA)
            .pipe(trB)
            .pipe($`cat`)
        )

        const wsFile = tempfile()
        const ws = fs.createWriteStream(wsFile)
        const trWs = new Transform({
          transform(chunk, _, cb) {
            cb(null, chunk)
          },
        })
        await assert.rejects(() =>
          finished(fetch('http://127.0.0.1:1').pipe(trWs).pipe(ws))
        )
        await fs.rm(wsFile, { force: true })

        // Mid-stream reader drop through Transform -> ProcessPromise
        const dropTr = new Transform({
          transform(chunk, _, cb) {
            cb(null, chunk)
          },
        })
        await assert.rejects(
          () =>
            fetch(`${baseUrl}/drop`)
              .pipe(dropTr)
              .pipe($`cat`),
          (e: any) => e.cause?.cause?.message === 'terminated'
        )

        // Transform throwing inside _transform() propagates to ProcessPromise
        const boom = new Error('transform-boom')
        const failTr = new Transform({
          transform(_chunk, _, cb) {
            cb(boom)
          },
        })
        await assert.rejects(
          () =>
            fetch(`${baseUrl}/slow`)
              .pipe(failTr)
              .pipe($`cat`),
          (e: any) => e.cause?.cause === boom
        )

        const dropPt = new PassThrough()
        await assert.rejects(() =>
          finished(fetch(`${baseUrl}/drop`).pipe(dropPt))
        )

        await assert.rejects(() => fetch(`${baseUrl}/drop`).pipe`cat`)

        // Multiple consumers both receive failure
        const multiFail = fetch(`${baseUrl}/drop`).pipe(new PassThrough())
        const [mf1, mf2] = await Promise.allSettled([
          multiFail.pipe($`cat`),
          multiFail.pipe($`wc -c`),
        ])
        assert.equal(mf1.status, 'rejected')
        assert.equal(mf2.status, 'rejected')

        // unpipe() disconnects consumer from error propagation and removes error listener
        const unpipeSrc = fetch('http://127.0.0.1:1').pipe(new PassThrough())
        const unpipedPt = new PassThrough()
        unpipedPt.resume()
        const unpipedFin = finished(unpipedPt)
        unpipeSrc.pipe(unpipedPt)
        const activeProc = unpipeSrc.pipe($`cat`)
        const activeRejection = assert.rejects(() => activeProc)
        unpipeSrc.unpipe(unpipedPt)
        unpipedPt.end()
        await unpipedFin
        await activeRejection

        const cleanSrc = fetch(`${baseUrl}/ok`).pipe(new PassThrough())
        const tempSink = new PassThrough()
        cleanSrc.pipe(tempSink)
        assert.equal(cleanSrc.listenerCount('error'), 1)
        cleanSrc.unpipe()
        assert.equal(cleanSrc.listenerCount('error'), 0)
        tempSink.end()
        await finished(cleanSrc.pipe(new PassThrough()).resume())

        // Manual stream destruction: destroy() and destroy(err)
        const manualTr = fetch(`${baseUrl}/slow`).pipe(
          new Transform({
            transform(chunk, _, cb) {
              cb(null, chunk)
            },
          })
        )
        const manualProc = manualTr.pipe($`cat`)
        setTimeout(() => manualTr.destroy(), 20)
        await assert.rejects(() => manualProc)

        const manualErr = new Error('manual-destroy')
        const manualErrTr = fetch(`${baseUrl}/slow`).pipe(
          new Transform({
            transform(chunk, _, cb) {
              cb(null, chunk)
            },
          })
        )
        const manualErrProc = manualErrTr.pipe($`cat`)
        setTimeout(() => manualErrTr.destroy(manualErr), 20)
        await assert.rejects(
          () => manualErrProc,
          (e: any) => e.cause?.cause === manualErr
        )

        // Manual destroy() before fetch resolves cancels body cleanly
        const preDestroyPt = new PassThrough()
        const preDestroyWrapped = fetch(`${baseUrl}/delayed`).pipe(preDestroyPt)
        preDestroyWrapped.destroy()

        // Premature ProcessPromise settlement before fetch resolves cancels body safely
        const earlyExit = await fetch(`${baseUrl}/delayed`).pipe($`true`)
        assert.equal(earlyExit.exitCode, 0)

        // Original stream reference bypass: fetch(url).pipe(tr); tr.pipe($`cat`)
        const bypassTr = new PassThrough()
        const bypassRet = fetch(`${baseUrl}/drop`).pipe(bypassTr)
        assert.equal(bypassRet, bypassTr)
        await assert.rejects(
          () => bypassTr.pipe($`cat`),
          (e: any) => e.cause?.cause?.message === 'terminated'
        )
        await sleep(10)
        assert.equal(
          Object.getOwnPropertyDescriptor(bypassTr, 'pipe'),
          undefined
        )
        assert.equal(
          Object.getOwnPropertyDescriptor(bypassTr, 'unpipe'),
          undefined
        )

        // Non-extensible / sealed stream fallback preserves instanceof and error propagation
        const sealedPt = Object.seal(new PassThrough())
        const sealedRet = fetch('http://127.0.0.1:1').pipe(sealedPt)
        assert.ok(sealedRet instanceof PassThrough)
        await assert.rejects(() => sealedRet.pipe($`cat`))

        // External signal + async command interpolation settles without hanging
        const extAc1 = new AbortController()
        const extAsyncHalted = $({
          halt: true,
          signal: extAc1.signal,
        })`cat ${new Promise((r) => setTimeout(() => r('-'), 80))}`
        await assert.rejects(
          () => fetch('http://127.0.0.1:1').pipe(extAsyncHalted),
          (e: any) => e.cause != null
        )

        const extAc2 = new AbortController()
        const extAsyncRunning = $({
          signal: extAc2.signal,
        })`cat ${new Promise((r) => setTimeout(() => r('-'), 80))}`
        await assert.rejects(
          () => fetch('http://127.0.0.1:1').pipe(extAsyncRunning),
          (e: any) => e.cause != null
        )

        // Internal AbortController + slow async command interpolation settles immediately
        await assert.rejects(
          () =>
            fetch('http://127.0.0.1:1')
              .pipe`cat ${new Promise((r) => setTimeout(() => r('-'), 80))}`,
          (e: any) => e.cause?.name === 'AbortError' && e.cause?.cause != null
        )

        // Should never destroy process.stdout on fetch failure
        fetch('http://127.0.0.1:1').pipe(process.stdout)

        await sleep(50)
        assert.equal(process.stdout.destroyed, false)
        assert.deepEqual(unhandled, [])
      } finally {
        process.off('unhandledRejection', onUnhandled)
      }
    })

    test('cleans up PassThrough and Transform streams when emitClose is false', async () => {
      if (!server) await startServer()

      const assertCleanedUp = (s: any) => {
        for (const prop of ['pipe', 'unpipe', 'destroy']) {
          assert.equal(
            Object.getOwnPropertyDescriptor(s, prop),
            undefined,
            `expected own ${prop} descriptor to be restored`
          )
        }
        for (const ev of ['close', 'finish', 'end', 'error', 'unpipe']) {
          assert.equal(
            s.listenerCount(ev),
            0,
            `expected 0 '${ev}' listeners after cleanup`
          )
        }
      }

      // 1. Normal completion: PassThrough & Transform with emitClose: false
      const ptOk = new PassThrough({ emitClose: false })
      assert.equal(fetch(`${baseUrl}/ok`).pipe(ptOk), ptOk)
      const ptOkOut = await ptOk.pipe($`cat`)
      assert.equal(ptOkOut.stdout, 'hello world')
      assertCleanedUp(ptOk)

      const ptStandalone = new PassThrough({ emitClose: false })
      ptStandalone.resume()
      await finished(fetch(`${baseUrl}/ok`).pipe(ptStandalone), {
        cleanup: true,
      })
      assertCleanedUp(ptStandalone)

      const trOk = new Transform({
        emitClose: false,
        transform(chunk, _, cb) {
          cb(null, chunk.toString().toUpperCase())
        },
      })
      const trOkOut = await fetch(`${baseUrl}/ok`)
        .pipe(trOk)
        .pipe($`cat`)
      assert.equal(trOkOut.stdout, 'HELLO WORLD')
      assertCleanedUp(trOk)

      // 2. Fetch / reader / _transform failures with emitClose: false
      const ptFail = new PassThrough({ emitClose: false })
      await assert.rejects(() =>
        fetch('http://127.0.0.1:1')
          .pipe(ptFail)
          .pipe($`cat`)
      )
      assertCleanedUp(ptFail)

      const ptSilentFail = new PassThrough({ emitClose: false })
      const silentReq = fetch('http://127.0.0.1:1')
      silentReq.pipe(ptSilentFail)
      await assert.rejects(() => silentReq)
      await sleep(20)
      assert.equal(ptSilentFail.destroyed, true)
      assertCleanedUp(ptSilentFail)

      const trDrop = new Transform({
        emitClose: false,
        transform(chunk, _, cb) {
          cb(null, chunk)
        },
      })
      await assert.rejects(
        () =>
          fetch(`${baseUrl}/drop`)
            .pipe(trDrop)
            .pipe($`cat`),
        (e: any) => e.cause?.cause?.message === 'terminated'
      )
      assertCleanedUp(trDrop)

      const boom = new Error('emitClose-false-boom')
      const trBoom = new Transform({
        emitClose: false,
        transform(_chunk, _, cb) {
          cb(boom)
        },
      })
      await assert.rejects(
        () =>
          fetch(`${baseUrl}/slow`)
            .pipe(trBoom)
            .pipe($`cat`),
        (e: any) => e.cause?.cause === boom
      )
      assertCleanedUp(trBoom)

      // Internal _transform failure without downstream pipe (user error listener only)
      const trBoomStandalone = new Transform({
        emitClose: false,
        transform(_chunk, _, cb) {
          cb(boom)
        },
      })
      const standaloneErr = new Promise<unknown>((resolve) => {
        trBoomStandalone.once('error', resolve)
      })
      fetch(`${baseUrl}/slow`).pipe(trBoomStandalone)
      assert.equal(await standaloneErr, boom)
      assertCleanedUp(trBoomStandalone)

      // 3. Manual destruction: destroy() and destroy(err) with emitClose: false
      const ptManualDestroy = new PassThrough({ emitClose: false })
      const ptManualProc = fetch(`${baseUrl}/slow`)
        .pipe(ptManualDestroy)
        .pipe($`cat`)
      setTimeout(() => ptManualDestroy.destroy(), 20)
      await assert.rejects(() => ptManualProc)
      assertCleanedUp(ptManualDestroy)

      const manualErr = new Error('manual-emitClose-false')
      const trManualErr = new Transform({
        emitClose: false,
        transform(chunk, _, cb) {
          cb(null, chunk)
        },
      })
      const trManualProc = fetch(`${baseUrl}/slow`)
        .pipe(trManualErr)
        .pipe($`cat`)
      setTimeout(() => trManualErr.destroy(manualErr), 20)
      await assert.rejects(
        () => trManualProc,
        (e: any) => e.cause?.cause === manualErr
      )
      assertCleanedUp(trManualErr)
    })
  })

  describe('dotenv', () => {
    test('parse()', () => {
      assert.deepEqual(dotenv.parse(''), {})
      assert.deepEqual(
        dotenv.parse('ENV=v1\nENV2=v2\n\n\n  ENV3  =    v3   \nexport ENV4=v4'),
        {
          ENV: 'v1',
          ENV2: 'v2',
          ENV3: 'v3',
          ENV4: 'v4',
        }
      )

      const multiline = `SIMPLE=xyz123
# comment ###
NON_INTERPOLATED='raw text without variable interpolation' 
MULTILINE = """
long text here, # not-comment
e.g. a private SSH key
"""
ENV=v1\nENV2=v2\n\n\n\t\t  ENV3  =    v3   \n   export ENV4=v4
ENV5=v5 # comment
`
      assert.deepEqual(dotenv.parse(multiline), {
        SIMPLE: 'xyz123',
        NON_INTERPOLATED: 'raw text without variable interpolation',
        MULTILINE: 'long text here, # not-comment\ne.g. a private SSH key',
        ENV: 'v1',
        ENV2: 'v2',
        ENV3: 'v3',
        ENV4: 'v4',
        ENV5: 'v5',
      })
    })

    describe('load()', () => {
      const file1 = tempfile('.env.1', 'ENV1=value1\nENV2=value2')
      const file2 = tempfile('.env.2', 'ENV2=value222\nENV3=value3')
      after(() => Promise.all([fs.remove(file1), fs.remove(file2)]))

      test('loads env from files', () => {
        const env = dotenv.load(file1, file2)
        assert.equal(env.ENV1, 'value1')
        assert.equal(env.ENV2, 'value2')
        assert.equal(env.ENV3, 'value3')
      })

      test('throws error on ENOENT', () => {
        try {
          dotenv.load('./.env')
          throw new Error('unreachable')
        } catch (e) {
          assert.equal(e.code, 'ENOENT')
          assert.equal(e.errno, -2)
        }
      })
    })

    describe('loadSafe()', () => {
      const file1 = tempfile('.env.1', 'ENV1=value1\nENV2=value2')
      const file2 = '.env.notexists'

      after(() => fs.remove(file1))

      test('loads env from files', () => {
        const env = dotenv.loadSafe(file1, file2)
        assert.equal(env.ENV1, 'value1')
        assert.equal(env.ENV2, 'value2')
      })
    })

    describe('config()', () => {
      test('updates process.env', () => {
        const file1 = tempfile('.env.1', 'ENV1=value1')

        assert.equal(process.env.ENV1, undefined)
        dotenv.config(file1)
        assert.equal(process.env.ENV1, 'value1')
        delete process.env.ENV1
      })
    })
  })

  describe('temp*', () => {
    test('tempdir() creates temporary folders', () => {
      assert.equal(tmpdir, tempdir)
      assert.match(tempdir(), /\/zx-/)
      assert.match(tempdir('foo'), /\/foo$/)
    })

    test('tempfile() creates temporary files', () => {
      assert.equal(tmpfile, tempfile)
      assert.match(tempfile(), /\/zx-.+/)
      assert.match(tempfile('foo.txt'), /\/zx-.+\/foo\.txt$/)

      const tf = tempfile('bar.txt', 'bar')
      assert.match(tf, /\/zx-.+\/bar\.txt$/)
      assert.equal(fs.readFileSync(tf, 'utf-8'), 'bar')
    })
  })

  describe('versions', () => {
    test('exports deps versions', () => {
      assert.deepEqual(
        Object.keys(versions).sort(),
        [
          'chalk',
          'depseek',
          'dotenv',
          'fetch',
          'fs',
          'glob',
          'minimist',
          'ps',
          'which',
          'yaml',
          'zx',
        ].sort()
      )
    })
  })
})
