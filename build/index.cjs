"use strict";
const {
  __pow,
  __export,
  __reExport,
  __toESM,
  __toCommonJS,
  __async,
  __forAwait
} = require('./esblib.cjs');


// src/index.ts
var index_exports = {};
__export(index_exports, {
  MAML: () => import_vendor2.MAML,
  VERSION: () => VERSION,
  YAML: () => import_vendor2.YAML,
  argv: () => argv,
  dotenv: () => import_vendor2.dotenv,
  echo: () => echo,
  expBackoff: () => expBackoff,
  fetch: () => fetch,
  fs: () => import_vendor2.fs,
  glob: () => import_vendor2.glob,
  globby: () => import_vendor2.glob,
  minimist: () => import_vendor2.minimist,
  nothrow: () => nothrow,
  parseArgv: () => parseArgv,
  question: () => question,
  quiet: () => quiet,
  retry: () => retry,
  sleep: () => sleep,
  spinner: () => spinner,
  stdin: () => stdin,
  tempdir: () => tempdir,
  tempfile: () => tempfile,
  tmpdir: () => tempdir,
  tmpfile: () => tempfile,
  updateArgv: () => updateArgv,
  version: () => version,
  versions: () => versions
});
module.exports = __toCommonJS(index_exports);
var import_core2 = require("./core.cjs");

// src/goods.ts
var import_node_buffer = require("buffer");
var import_node_process = __toESM(require("process"), 1);
var import_node_readline = require("readline");
var import_node_stream = require("stream");
var import_core = require("./core.cjs");
var import_util = require("./util.cjs");
var import_vendor = require("./vendor.cjs");

// src/versions.ts
var versions = {
  zx: "8.9.0",
  chalk: "5.6.2",
  depseek: "0.4.7",
  dotenv: "0.2.3",
  fetch: "1.6.7",
  fs: "11.4.1",
  glob: "16.2.4",
  minimist: "1.2.8",
  ps: "1.3.0",
  which: "7.0.0",
  yaml: "2.9.1"
};

// src/goods.ts
function tempdir(prefix = `zx-${(0, import_util.randomId)()}`, mode) {
  const dirpath = import_core.path.join(import_core.os.tmpdir(), prefix);
  import_vendor.fs.mkdirSync(dirpath, { recursive: true, mode });
  return dirpath;
}
function tempfile(name, data, mode) {
  const filepath = name ? import_core.path.join(tempdir(), name) : import_core.path.join(import_core.os.tmpdir(), `zx-${(0, import_util.randomId)()}`);
  if (data === void 0) import_vendor.fs.closeSync(import_vendor.fs.openSync(filepath, "w", mode));
  else import_vendor.fs.writeFileSync(filepath, data, { mode });
  return filepath;
}
var parseArgv = (args = import_node_process.default.argv.slice(2), opts = {}, defs = {}) => Object.entries((0, import_vendor.minimist)(args, opts)).reduce(
  (m, [k, v]) => {
    const kTrans = opts.camelCase ? import_util.toCamelCase : import_util.identity;
    const vTrans = opts.parseBoolean ? import_util.parseBool : import_util.identity;
    const [_k, _v] = k === "--" || k === "_" ? [k, v] : [kTrans(k), vTrans(v)];
    m[_k] = _v;
    return m;
  },
  defs
);
function updateArgv(args, opts) {
  for (const k in argv) delete argv[k];
  parseArgv(args, opts, argv);
}
var argv = parseArgv();
function sleep(duration) {
  return new Promise((resolve) => {
    setTimeout(resolve, (0, import_util.parseDuration)(duration));
  });
}
var responseToReadable = (response, rs) => {
  var _a;
  const reader = (_a = response.body) == null ? void 0 : _a.getReader();
  if (!reader) {
    rs._read = import_util.noop;
    rs.push(null);
    return rs;
  }
  rs._read = () => __async(null, null, function* () {
    try {
      const result = yield reader.read();
      rs.push(result.done ? null : import_node_buffer.Buffer.from(result.value));
    } catch (err) {
      rs.destroy(err);
    }
  });
  rs._destroy = (err, cb) => {
    reader.cancel(err).then(
      () => cb(err),
      () => cb(err)
    );
  };
  return rs;
};
var createFetchAbortController = (signal) => {
  const ac = new AbortController();
  let cleanup = import_util.noop;
  if (signal) {
    if (signal.aborted) ac.abort(signal.reason);
    else {
      const onAbort = () => ac.abort(signal.reason);
      signal.addEventListener("abort", onAbort, { once: true });
      cleanup = () => signal.removeEventListener("abort", onAbort);
    }
  }
  return { ac, cleanup };
};
var rawStreams = /* @__PURE__ */ new WeakMap();
var abortProcess = (proc, err) => {
  var _a, _b;
  if (proc.stage === "fulfilled" || proc.stage === "rejected") return;
  if (proc.signal === proc.ac.signal) {
    proc.ac.abort(err);
    proc.run();
    if (!proc.child && proc.stage === "running") {
      const abortErr = Object.assign(new Error("The operation was aborted"), {
        name: "AbortError",
        code: "ABORT_ERR",
        cause: err
      });
      (_a = proc.break) == null ? void 0 : _a.call(proc, null, null, abortErr);
    }
  } else {
    ;
    (_b = proc.break) == null ? void 0 : _b.call(proc, null, null, err);
  }
};
var propagateStreamError = (dest, err) => {
  var _a, _b, _c;
  if (dest instanceof import_core.ProcessPromise) {
    abortProcess(dest, err);
    return;
  }
  const raw = (_a = rawStreams.get(dest)) != null ? _a : dest;
  if (!raw || raw === import_node_process.default.stdout || raw === import_node_process.default.stderr || raw.destroyed)
    return;
  if (typeof raw.destroy === "function" && ((_b = raw.listenerCount) == null ? void 0 : _b.call(raw, "error")) > 0) {
    raw.destroy(err);
  } else {
    (_c = raw.destroy) == null ? void 0 : _c.call(raw);
  }
};
var unpipeTarget = (s, raw) => {
  var _a, _b;
  if (raw instanceof import_core.ProcessPromise) {
    ;
    (_b = (_a = raw._stdin) == null ? void 0 : _a.emit) == null ? void 0 : _b.call(_a, "unpipe", s, { hasUnpiped: false });
  }
};
var wrapFetchStream = (stream, rs) => {
  if (!stream || typeof stream.pipe !== "function" || stream === import_node_process.default.stdout || stream === import_node_process.default.stderr) {
    return stream;
  }
  const s = stream;
  const targets = /* @__PURE__ */ new Map();
  const isReadable = typeof s.read === "function";
  let writableDone = Boolean(s.writableFinished);
  let readableDone = !isReadable || Boolean(s.readableEnded);
  let lastErr;
  let errored = false;
  let cleaned = false;
  let restoreHooks;
  const cleanup = (normal = false) => {
    var _a, _b, _c, _d, _e, _f, _g;
    if (cleaned) return;
    cleaned = true;
    (_a = s.off) == null ? void 0 : _a.call(s, "error", forwardError);
    (_b = s.off) == null ? void 0 : _b.call(s, "close", onClose);
    (_c = s.off) == null ? void 0 : _c.call(s, "finish", onFinish);
    (_d = s.off) == null ? void 0 : _d.call(s, "end", onEnd);
    (_e = s.off) == null ? void 0 : _e.call(s, "unpipe", onUnpipe);
    (_f = rs.off) == null ? void 0 : _f.call(rs, "close", onRsClose);
    restoreHooks == null ? void 0 : restoreHooks();
    restoreHooks = void 0;
    if (!normal) (_g = rs.unpipe) == null ? void 0 : _g.call(rs, s);
    if (!rs.destroyed) rs.destroy();
    if (!normal && !errored && isReadable && !readableDone && !s.readableEnded && targets.size > 0) {
      const err = s.errored || new Error("Stream destroyed prematurely");
      for (const target of targets.values()) propagateStreamError(target, err);
    }
    if (!normal) {
      for (const raw of targets.keys()) {
        origUnpipe == null ? void 0 : origUnpipe.call(s, raw);
        unpipeTarget(s, raw);
      }
    }
    targets.clear();
  };
  const forwardError = (err) => {
    if (errored) return;
    errored = true;
    lastErr = err;
    for (const target of targets.values()) propagateStreamError(target, err);
    cleanup(false);
  };
  const onClose = () => cleanup(false);
  const onFinish = () => {
    writableDone = true;
    if (readableDone || isReadable && s.readableEnded) cleanup(true);
  };
  const onEnd = () => {
    readableDone = true;
    if (writableDone) cleanup(true);
  };
  const onUnpipe = () => {
    if (s.destroyed && !targets.size) cleanup(false);
  };
  const onRsClose = () => {
    if (s.destroyed && !targets.size) cleanup(false);
  };
  s.once("close", onClose);
  s.once("finish", onFinish);
  if (isReadable) s.once("end", onEnd);
  s.on("unpipe", onUnpipe);
  rs.once("close", onRsClose);
  const origPipe = s.pipe;
  const origUnpipe = s.unpipe;
  const origDestroy = s.destroy;
  const pipeOverride = function(dest, ...args) {
    var _a;
    const raw = (_a = rawStreams.get(dest)) != null ? _a : dest;
    const next = origPipe.apply(s, [raw, ...args]);
    const wrapped = next instanceof import_core.ProcessPromise ? next : wrapFetchStream(next, rs);
    if (!targets.size) s.on("error", forwardError);
    targets.set(raw, wrapped);
    if (errored) propagateStreamError(wrapped, lastErr);
    return wrapped;
  };
  const unpipeOverride = function(dest) {
    var _a, _b, _c;
    if (dest === void 0) {
      const prev = [...targets.keys()];
      targets.clear();
      (_a = s.off) == null ? void 0 : _a.call(s, "error", forwardError);
      const res2 = origUnpipe.apply(s, []);
      for (const raw2 of prev) unpipeTarget(s, raw2);
      return res2;
    }
    const raw = (_b = rawStreams.get(dest)) != null ? _b : dest;
    targets.delete(raw);
    if (!targets.size) (_c = s.off) == null ? void 0 : _c.call(s, "error", forwardError);
    const res = origUnpipe.apply(s, [raw]);
    unpipeTarget(s, raw);
    return res;
  };
  const destroyOverride = function(...args) {
    const wasDestroyed = s.destroyed;
    const res = origDestroy.apply(s, args);
    if (wasDestroyed || !args[0] || !targets.size) cleanup(false);
    return res;
  };
  const canWrapDestroy = typeof origDestroy === "function";
  if (Object.isExtensible(s)) {
    const pipeDesc = Object.getOwnPropertyDescriptor(s, "pipe");
    const unpipeDesc = Object.getOwnPropertyDescriptor(s, "unpipe");
    const destroyDesc = canWrapDestroy ? Object.getOwnPropertyDescriptor(s, "destroy") : void 0;
    if ((!pipeDesc || pipeDesc.configurable) && (!unpipeDesc || unpipeDesc.configurable) && (!canWrapDestroy || !destroyDesc || destroyDesc.configurable)) {
      const descriptors = {
        pipe: { value: pipeOverride, configurable: true, writable: true },
        unpipe: { value: unpipeOverride, configurable: true, writable: true }
      };
      if (canWrapDestroy) {
        descriptors.destroy = {
          value: destroyOverride,
          configurable: true,
          writable: true
        };
      }
      Object.defineProperties(s, descriptors);
      restoreHooks = () => {
        if (s.pipe === pipeOverride) {
          if (pipeDesc) Object.defineProperty(s, "pipe", pipeDesc);
          else delete s.pipe;
        }
        if (s.unpipe === unpipeOverride) {
          if (unpipeDesc) Object.defineProperty(s, "unpipe", unpipeDesc);
          else delete s.unpipe;
        }
        if (canWrapDestroy && s.destroy === destroyOverride) {
          if (destroyDesc) Object.defineProperty(s, "destroy", destroyDesc);
          else delete s.destroy;
        }
      };
      return stream;
    }
  }
  const overrides = {
    pipe: pipeOverride,
    unpipe: unpipeOverride
  };
  if (canWrapDestroy) overrides.destroy = destroyOverride;
  const proxy = (0, import_util.proxyOverride)(s, overrides);
  rawStreams.set(proxy, s);
  return proxy;
};
function fetch(url, init) {
  import_core.$.log({ kind: "fetch", url, init, verbose: !import_core.$.quiet && import_core.$.verbose });
  const p = (0, import_vendor.nodeFetch)(url, init);
  return Object.assign(p, {
    pipe(dest, ...args) {
      var _a;
      const rs = new import_node_stream.Readable();
      let cleanupSignal = import_util.noop;
      let _dest;
      if ((0, import_util.isStringLiteral)(dest, ...args)) {
        const ctrl = createFetchAbortController(init == null ? void 0 : init.signal);
        cleanupSignal = ctrl.cleanup;
        _dest = (0, import_core.$)({
          halt: true,
          ac: ctrl.ac
        })(dest, ...args);
      } else {
        _dest = dest;
      }
      const isP = _dest instanceof import_core.ProcessPromise;
      const rawDest = isP ? _dest : (_a = rawStreams.get(_dest)) != null ? _a : _dest;
      const outDest = isP ? _dest : wrapFetchStream(rawDest, rs);
      const abort = (err) => {
        if (!rs.destroyed) rs.destroy();
        propagateStreamError(outDest, err);
      };
      if (isP) {
        _dest.finally(() => {
          cleanupSignal();
          cleanupSignal = import_util.noop;
          if (!rs.destroyed) rs.destroy();
        }).catch(import_util.noop);
      }
      rs.on("error", abort);
      p.then((r) => {
        var _a2, _b, _c, _d, _e, _f;
        if (rs.destroyed) {
          (_b = (_a2 = r.body) == null ? void 0 : _a2.cancel) == null ? void 0 : _b.call(_a2).catch(import_util.noop);
          return;
        }
        if (isP) {
          if (_dest.stage === "fulfilled" || _dest.stage === "rejected") {
            (_d = (_c = r.body) == null ? void 0 : _c.cancel) == null ? void 0 : _d.call(_c).catch(import_util.noop);
            return;
          }
          responseToReadable(r, rs).pipe(_dest.run());
          return;
        }
        if ((rawDest == null ? void 0 : rawDest.writableEnded) || (rawDest == null ? void 0 : rawDest.destroyed)) {
          (_f = (_e = r.body) == null ? void 0 : _e.cancel) == null ? void 0 : _f.call(_e).catch(import_util.noop);
          return;
        }
        responseToReadable(r, rs).pipe(rawDest);
      }, abort);
      return outDest;
    }
  });
}
function echo(pieces, ...args) {
  const msg = (0, import_util.isStringLiteral)(pieces, ...args) ? args.map((a, i) => pieces[i] + stringify(a)).join("") + (0, import_util.getLast)(pieces) : [pieces, ...args].map(stringify).join(" ");
  console.log(msg);
}
function stringify(arg) {
  return arg instanceof import_core.ProcessOutput ? arg.toString().trimEnd() : `${arg}`;
}
function question(_0) {
  return __async(this, arguments, function* (query, {
    choices,
    input = import_node_process.default.stdin,
    output = import_node_process.default.stdout
  } = {}) {
    const completer = Array.isArray(choices) ? (line) => {
      const hits = choices.filter((c) => c.startsWith(line));
      return [hits.length ? hits : choices, line];
    } : void 0;
    const rl = (0, import_node_readline.createInterface)({
      input,
      output,
      terminal: true,
      completer
    });
    return new Promise(
      (resolve) => rl.question(query != null ? query : "", (answer) => {
        rl.close();
        resolve(answer);
      })
    );
  });
}
function stdin() {
  return __async(this, arguments, function* (stream = import_node_process.default.stdin) {
    let buf = "";
    try {
      for (var iter = __forAwait(stream.setEncoding("utf8")), more, temp, error; more = !(temp = yield iter.next()).done; more = false) {
        const chunk = temp.value;
        buf += chunk;
      }
    } catch (temp) {
      error = [temp];
    } finally {
      try {
        more && (temp = iter.return) && (yield temp.call(iter));
      } finally {
        if (error)
          throw error[0];
      }
    }
    return buf;
  });
}
function retry(count, d, cb) {
  return __async(this, null, function* () {
    if (typeof d === "function") return retry(count, 0, d);
    if (!cb) throw new import_core.Fail("Callback is required for retry");
    const total = count;
    const gen = typeof d === "object" ? d : (function* (d2) {
      while (true) yield d2;
    })((0, import_util.parseDuration)(d));
    let attempt = 0;
    let lastErr;
    while (count-- > 0) {
      attempt++;
      try {
        return yield cb();
      } catch (err) {
        lastErr = err;
        const delay = gen.next().value;
        import_core.$.log({
          kind: "retry",
          total,
          attempt,
          delay,
          exception: err,
          verbose: !import_core.$.quiet && import_core.$.verbose,
          error: `FAIL Attempt: ${attempt}/${total}, next: ${delay}`
          // legacy
        });
        if (delay > 0) yield sleep(delay);
      }
    }
    throw lastErr;
  });
}
function* expBackoff(max = "60s", delay = "100ms") {
  const maxMs = (0, import_util.parseDuration)(max);
  const randMs = (0, import_util.parseDuration)(delay);
  let n = 0;
  while (true) {
    yield Math.min(randMs * __pow(2, n++), maxMs);
  }
}
function spinner(title, callback) {
  return __async(this, null, function* () {
    if (typeof title === "function") return spinner("", title);
    if (import_core.$.quiet || import_node_process.default.env.CI) return callback();
    let i = 0;
    const stream = import_core.$.log.output || import_node_process.default.stderr;
    const spin = () => stream.write(`  ${"\u280B\u2819\u2839\u2838\u283C\u2834\u2826\u2827\u2807\u280F"[i++ % 10]} ${title}\r`);
    return (0, import_core.within)(() => __async(null, null, function* () {
      import_core.$.verbose = false;
      const id = setInterval(spin, 100);
      try {
        return yield callback();
      } finally {
        clearInterval(id);
        stream.write(" ".repeat((import_node_process.default.stdout.columns || 1) - 1) + "\r");
      }
    }));
  });
}

// src/index.ts
__reExport(index_exports, require("./core.cjs"), module.exports);
var import_vendor2 = require("./vendor.cjs");
import_core2.bus.lock();
var VERSION = versions.zx || "0.0.0";
var version = VERSION;
function nothrow(promise) {
  return promise.nothrow();
}
function quiet(promise) {
  return promise.quiet();
}
/* c8 ignore next 100 */
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  MAML,
  VERSION,
  YAML,
  argv,
  dotenv,
  echo,
  expBackoff,
  fetch,
  fs,
  glob,
  globby,
  minimist,
  nothrow,
  parseArgv,
  question,
  quiet,
  retry,
  sleep,
  spinner,
  stdin,
  tempdir,
  tempfile,
  tmpdir,
  tmpfile,
  updateArgv,
  version,
  versions,
  ...require("./core.cjs")
});