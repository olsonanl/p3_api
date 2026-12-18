#!/usr/bin/env node
/**
 * api-monitor: watch running Data API instances and write a human-readable status log.
 *
 *   node scripts/api-monitor.js --config monitor.json            # run forever
 *   node scripts/api-monitor.js --config monitor.json --once     # one poll, print, exit
 *   node scripts/api-monitor.js --config monitor.json --no-llm   # template text only
 *
 * DESIGN. The code decides, the model only writes.
 *   - Every poll (default 60 s) reads each instance's /stats (sampled across pm2 workers),
 *     /health and /version. Detection of overload, outages, restarts and socket-queue
 *     violations is deterministic, with hysteresis, in this file.
 *   - An LLM, reached over an Anthropic- or OpenAI-style HTTP API, turns the numbers into
 *     prose: a status summary every `summaryMinutes`, and a short account when an
 *     overload starts and when it ends. If the LLM is unavailable a template line is
 *     written instead, so an event is never lost because the model was down.
 *   - Optionally, an instance's access log is read (tail only, bounded) during an
 *     overload to name the busiest client networks and request types.
 *
 * OUTPUT. A human-readable log (`output.logFile`, and stdout) and a JSONL stream
 * (`output.jsonlFile`): one `poll` record per instance per poll, one record per event,
 * one per summary. Events carry `severity`; email alerting will read these later.
 *
 * PRIVACY. Nothing sent to the LLM identifies a person: client addresses are reduced to
 * /16 (IPv4) or /32 (IPv6) networks, user names are never read, and URLs are reduced to
 * path plus the first RQL operator. Tokens never leave this process except as the LLM's
 * own credential.
 *
 * See Docs/API_MONITOR.md for the config reference.
 */
'use strict'

const fs = require('fs')
const http = require('http')
const https = require('https')
const path = require('path')
const { execFile } = require('child_process')
const net = require('net')
const { computeMetrics, sampleWorkers, POOLS } = require('./admission-ganglia')

const USER_AGENT = 'bvbrc-api-monitor/1'

// ---------------------------------------------------------------- config

const DEFAULTS = {
  pollSeconds: 60,
  summaryMinutes: 15,
  samples: 15,
  historyMinutes: 60,
  instances: [],
  thresholds: {
    // An overload starts when, in one poll, any of these hold for a pool:
    rejectionsPerMin: 1, //     429s (queue full + wait timeout) at or above this rate
    depthFraction: 0.8, //      queue depth at or above this fraction of total queue
    saturatedPolls: 3, //       active == all slots AND depth > 0, this many polls running
    // and ends after this many consecutive clean polls:
    clearPolls: 3
  },
  llm: {
    enabled: true,
    style: 'anthropic', //      'anthropic' (POST {baseUrl}/v1/messages) or 'openai' (POST {baseUrl}/v1/chat/completions)
    baseUrl: null,
    model: null,
    apiKeyCommand: null, //     argv array or string, prints the token on stdout
    apiKeyEnv: null, //         or: name of an env var holding the token
    tokenTtlSeconds: 600,
    maxTokens: 4000,
    thinking: 'disabled', //    anthropic style: sent as {thinking: {type}}; null to omit. Reasoning models otherwise
    //                          can spend the whole max_tokens budget thinking and return no text.
    extraBody: null, //         object merged into every request body (endpoint-specific options)
    timeoutMs: 90000,
    minEventGapMinutes: 10 //   at most one event narrative per instance+pool in this window
  },
  logs: {
    maxBytesPerFile: 64 * 1024 * 1024,
    windowMinutes: 10, //       overload start: the event window is the last N minutes
    baselineMinutes: 60, //     compared against the N minutes before the event window
    maxEventMinutes: 60 //      overload end: event window is since..until, capped
  },
  whois: {
    enabled: true, //           look up who holds and who routes the notable networks in an overload
    rdapUrl: 'https://rdap.org/ip/', // RDAP bootstrap; redirects to the right registry
    cymru: true, //             AS number and name from whois.cymru.com:43
    cacheFile: null, //         JSON cache on disk (survives restarts); in memory only if null
    ttlDays: 30,
    timeoutMs: 20000,
    maxLookupsPerEvent: 8
  },
  output: {
    logFile: null,
    jsonlFile: null,
    stdout: true
  }
}

function merge (base, over) {
  if (!over || typeof over !== 'object' || Array.isArray(over)) return over === undefined ? base : over
  const out = { ...base }
  for (const [k, v] of Object.entries(over)) {
    out[k] = (base && typeof base[k] === 'object' && !Array.isArray(base[k]) && base[k] !== null) ? merge(base[k], v) : v
  }
  return out
}

function loadConfig (file) {
  const cfg = merge(DEFAULTS, JSON.parse(fs.readFileSync(file, 'utf8')))
  if (!Array.isArray(cfg.instances) || cfg.instances.length === 0) throw new Error('config: instances[] is empty')
  for (const i of cfg.instances) {
    if (!i.name || !i.url) throw new Error('config: every instance needs name and url')
  }
  if (cfg.llm.enabled && (!cfg.llm.baseUrl || !cfg.llm.model)) throw new Error('config: llm.baseUrl and llm.model are required when llm.enabled')
  return cfg
}

function parseArgs (argv) {
  const a = { config: null, once: false, noLlm: false, verbose: false }
  for (let i = 0; i < argv.length; i++) {
    const x = argv[i]
    if (x === '--config') a.config = argv[++i]
    else if (x === '--once') a.once = true
    else if (x === '--no-llm') a.noLlm = true
    else if (x === '--verbose') a.verbose = true
    else if (x === '-h' || x === '--help') a.help = true
    else throw new Error(`unknown argument ${x}`)
  }
  return a
}

// ---------------------------------------------------------------- collection

function getText (base, p, timeoutMs = 8000) {
  const url = new URL(base.replace(/\/+$/, '') + p)
  const lib = url.protocol === 'https:' ? https : http
  return new Promise((resolve, reject) => {
    const t0 = Date.now()
    const req = lib.get(url, { agent: false, headers: { 'User-Agent': USER_AGENT }, timeout: timeoutMs }, (res) => {
      const chunks = []
      res.on('data', (c) => chunks.push(c))
      res.on('end', () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString('utf8'), ms: Date.now() - t0 }))
    })
    req.on('timeout', () => req.destroy(new Error(`${p} timed out after ${timeoutMs} ms`)))
    req.on('error', reject)
  })
}

/**
 * One instance's state this poll. `previous` is what this function returned last time
 * (it carries the per-pid readings computeMetrics needs for rates).
 */
async function pollInstance (inst, previous, samples, now = Date.now()) {
  const out = { instance: inst.name, at: new Date(now).toISOString(), ok: false }
  try {
    const h = await getText(inst.url, '/health')
    out.health = { status: h.status, ms: h.ms }
  } catch (err) {
    out.health = { error: err.message }
  }
  try {
    const v = await getText(inst.url, '/version')
    if (v.status === 200) {
      const j = JSON.parse(v.body)
      out.version = { version: j.version, tag: j.tag, commit: (j.commit || '').slice(0, 8), started_at: j.started_at }
    }
  } catch (err) { /* /version is optional (older deployments) */ }
  try {
    const workers = await sampleWorkers(inst.url, samples)
    for (const w of Object.values(workers)) w._seenAt = now
    // Keep last poll's reading for a pid this poll's sampling missed, so its rate baseline survives.
    const prevWorkers = (previous && previous._workers) || {}
    out._workers = { ...Object.fromEntries(Object.entries(prevWorkers).filter(([pid]) => !workers[pid] && previous._workers[pid]._seenAt > now - 10 * 60000)), ...workers }
    const metrics = computeMetrics(workers, previous && previous._workers ? { at: Date.parse(previous.at), workers: prevWorkers } : null, now)
    out.metrics = Object.fromEntries(metrics.map((m) => [m.name, m.value]))
    out.pools = summarisePools(workers, out.metrics)
    out.workers = Object.keys(workers).length
    out.pids = Object.keys(workers).sort()
    out.uptimes = Object.fromEntries(Object.entries(workers).map(([pid, w]) => [pid, w.uptime_s]))
    out.ok = out.health && out.health.status === 200
  } catch (err) {
    out.statsError = err.message
  }
  return out
}

/** Per pool: gauges, capacity (summed over workers) and rates. */
function summarisePools (workers, m) {
  const pools = {}
  for (const pool of POOLS) {
    const ws = Object.values(workers).map((w) => w.admission && w.admission[pool]).filter(Boolean)
    if (ws.length === 0) continue
    pools[pool] = {
      active: m[`${pool}_active`],
      depth: m[`${pool}_depth`],
      slots: ws.reduce((a, p) => a + (p.max_concurrent || 0), 0),
      queue: ws.reduce((a, p) => a + (p.max_queue || 0), 0),
      oldestWaitMs: m[`${pool}_oldest_wait_ms`],
      admittedPerMin: m[`${pool}_admitted_per_min`],
      queuedPerMin: m[`${pool}_queued_per_min`],
      rejectedPerMin: m[`${pool}_rejected_full_per_min`] === undefined ? undefined
        : round(m[`${pool}_rejected_full_per_min`] + m[`${pool}_rejected_timeout_per_min`]),
      meanWaitMs: m[`${pool}_mean_wait_ms`]
    }
  }
  return pools
}

function round (x) { return Math.round(x * 10) / 10 }

// ---------------------------------------------------------------- detection

/**
 * Advance one pool's overload state machine. Pure.
 * state: { active, since, until, clean, saturated, reasons, peak: {...}, rejected }
 * `rejected` accumulates rate x pollMinutes, so it is an estimate of requests turned away.
 * Returns { state, event } where event is 'start' | 'end' | null.
 */
function updateOverload (state, p, t, at, pollMinutes = 1) {
  const s = state ? { ...state, peak: { ...(state.peak || {}) } } : { active: false, clean: 0, saturated: 0 }
  if (!p) return { state: s, event: null }
  const saturatedNow = p.slots > 0 && p.active >= p.slots && p.depth > 0
  s.saturated = saturatedNow ? (s.saturated || 0) + 1 : 0
  const reasons = []
  if ((p.rejectedPerMin || 0) >= t.rejectionsPerMin) reasons.push(`${p.rejectedPerMin} rejections/min`)
  if (p.queue > 0 && p.depth >= t.depthFraction * p.queue) reasons.push(`queue ${p.depth}/${p.queue}`)
  if (s.saturated >= t.saturatedPolls) reasons.push(`all ${p.slots} slots busy with a queue for ${s.saturated} polls`)
  const hot = reasons.length > 0

  let event = null
  if (hot) {
    s.clean = 0
    if (!s.active) {
      s.active = true
      s.since = at
      s.peak = {}
      s.rejected = 0
      s.reasons = reasons
      event = 'start'
    }
  } else if (s.active) {
    s.clean = (s.clean || 0) + 1
    if (s.clean >= t.clearPolls) {
      s.active = false
      s.until = at
      event = 'end'
    }
  }
  if (s.active || event === 'end') {
    s.peak.depth = Math.max(s.peak.depth || 0, p.depth || 0)
    s.peak.active = Math.max(s.peak.active || 0, p.active || 0)
    s.peak.rejectedPerMin = Math.max(s.peak.rejectedPerMin || 0, p.rejectedPerMin || 0)
    s.peak.meanWaitMs = Math.max(s.peak.meanWaitMs || 0, p.meanWaitMs || 0)
    s.rejected = (s.rejected || 0) + (p.rejectedPerMin || 0) * pollMinutes
  }
  return { state: s, event }
}

/** Instance-level changes between two polls: down/up, restart, deploy, socket queue. */
function instanceEvents (prev, cur, pollSeconds = 60) {
  const ev = []
  const wasUp = prev ? prev.ok : true
  if (wasUp && !cur.ok) ev.push({ type: 'instance_down', severity: 'critical', detail: cur.statsError || (cur.health && (cur.health.error || `health HTTP ${cur.health.status}`)) })
  if (prev && !prev.ok && cur.ok) ev.push({ type: 'instance_up', severity: 'info', detail: `${cur.workers} workers` })
  if (prev && prev.version && cur.version) {
    if (prev.version.commit !== cur.version.commit || prev.version.version !== cur.version.version) {
      ev.push({ type: 'deploy', severity: 'info', detail: `${prev.version.tag || prev.version.version}@${prev.version.commit} -> ${cur.version.tag || cur.version.version}@${cur.version.commit}` })
    }
    // started_at is per worker and differs between them; restarts are detected by pid below.
  }
  if (prev && prev.pids && cur.pids && cur.ok) {
    // A pid unseen last poll is not proof of a restart: sampling can miss a worker one poll
    // and reach it the next. Only a worker that has itself been up for less than two poll
    // intervals is new.
    const fresh = cur.pids.filter((p) => !prev.pids.includes(p) &&
      cur.uptimes && typeof cur.uptimes[p] === 'number' && cur.uptimes[p] < 2 * pollSeconds)
    if (fresh.length > 0) {
      ev.push({ type: 'workers_restarted', severity: 'warning', detail: `${fresh.length} worker(s) started in the last ${2 * pollSeconds}s` })
    }
  }
  if (cur.metrics && cur.metrics.sockets_queued > 0 && !(prev && prev.metrics && prev.metrics.sockets_queued > 0)) {
    ev.push({ type: 'sockets_queued', severity: 'warning', detail: `${cur.metrics.sockets_queued} requests waiting for a Solr socket (admission pool larger than socket pool)` })
  }
  return ev
}

// ---------------------------------------------------------------- access logs

const ACCESS_RE = /\[(\d{4}-\d\d-\d\dT[\d:.]+Z)\] (\S+) (GET|POST|HEAD|PUT|DELETE|OPTIONS) (\S+) (\d{3}) ([\d.]+) (?:\[QUERY (\S+)\] )?/
const REJECT_RE = /\[(\d{4}-\d\d-\d\dT[\d:.]+Z)\] \[Admission\] rejected category=(\w+) reason=(\w+)(?:.*? active=(\d+)\/(\d+) depth=(\d+)\/(\d+))?/

/** Reduce an address to its network: IPv4 /16, IPv6 /32. Never returns a full address. */
function networkOf (addr) {
  let a = String(addr || '').split(',')[0].trim().replace(/^::ffff:/, '')
  if (a === '127.0.0.1' || a === '::1') return 'loopback'
  if (a.includes(':')) return a.split(':').slice(0, 2).join(':') + '::/32'
  const o = a.split('.')
  return o.length === 4 ? `${o[0]}.${o[1]}.0.0/16` : 'unknown'
}

/** /24 (IPv4) or /48 (IPv6) containing an address; null for loopback/unparseable. */
function subnetOf (addr) {
  const a = String(addr || '').split(',')[0].trim().replace(/^::ffff:/, '')
  if (a === '127.0.0.1' || a === '::1') return null
  if (a.includes(':')) {
    const g = a.split('::')[0].split(':').filter(Boolean)
    return g.length >= 3 ? g.slice(0, 3).join(':') + '::/48' : null
  }
  const o = a.split('.')
  return o.length === 4 ? `${o[0]}.${o[1]}.${o[2]}.0/24` : null
}

/** Path plus the first RQL operator: '/genome_feature/ eq('. No values, no tokens. */
function requestShape (url) {
  const [p, q] = String(url).split('?')
  const op = q && q.match(/^[a-zA-Z_]+\(?/)
  return (p.replace(/\/[^/]*\d[^/]*$/, '/<id>').slice(0, 60) + ' ' + (op ? op[0] : '')).trim()
}

function readTail (file, maxBytes) {
  const fd = fs.openSync(file, 'r')
  try {
    const size = fs.fstatSync(fd).size
    const len = Math.min(size, maxBytes)
    const buf = Buffer.alloc(len)
    fs.readSync(fd, buf, 0, len, size - len)
    const text = buf.toString('utf8')
    return len < size ? text.slice(text.indexOf('\n') + 1) : text
  } finally {
    fs.closeSync(fd)
  }
}

function expandGlob (pattern) {
  const dir = path.dirname(pattern)
  const re = new RegExp('^' + path.basename(pattern).replace(/[.+^${}()|[\]\\]/g, '\\$&').replace(/\*/g, '.*').replace(/\?/g, '.') + '$')
  try {
    return fs.readdirSync(dir).filter((f) => re.test(f)).map((f) => path.join(dir, f))
  } catch (err) {
    return []
  }
}

// ---------------------------------------------------------------- evidence (event vs baseline, all instances)

/**
 * Parse access-log text into compact records within [fromMs, toMs). Addresses are kept only
 * to count distinct clients per network; they never leave summariseWindow.
 */
function parseLogRecords (texts, fromMs, toMs) {
  const recs = []
  texts.forEach((text, worker) => { //   one text per log file, i.e. per pm2 worker
    for (const line of text.split('\n')) {
      if (line.indexOf('[20') < 0) continue
      const rj = REJECT_RE.exec(line)
      if (rj) {
        const t = Date.parse(rj[1])
        if (t >= fromMs && t < toMs) {
          recs.push({
            t,
            worker,
            rejected: `${rj[2]}:${rj[3]}`,
            // Worker state at the moment of rejection: full means every slot and queue place taken.
            full: rj[4] !== undefined && rj[4] === rj[5] && rj[6] === rj[7],
            state: rj[4] !== undefined ? `active=${rj[4]}/${rj[5]} depth=${rj[6]}/${rj[7]}` : null
          })
        }
        continue
      }
      const m = ACCESS_RE.exec(line)
      if (!m || MONITORING_PATH.test(m[4])) continue
      const t = Date.parse(m[1])
      if (!(t >= fromMs && t < toMs)) continue
      const q = m[7] && /^\d/.test(m[7]) ? Number(m[7]) : null
      recs.push({ t, worker, addr: m[2], net: networkOf(m[2]), status: m[5], ms: Number(m[6]), q, shape: requestShape(m[4]) })
    }
  })
  return recs
}

// Monitoring traffic (this script, admission-ganglia, health checks): not client load.
const MONITORING_PATH = /^\/(stats|health|version)\/?(\?|$)/

const topKey = (o) => Object.entries(o).sort((a, b) => b[1] - a[1]).map(([k]) => k)[0] || null
const isoSecond = (ms) => new Date(Math.floor(ms / 1000) * 1000).toISOString().replace('.000Z', 'Z')

/**
 * Sub-minute structure of a window. Gauges are sampled once a minute, so a burst that fills
 * a worker and drains in seconds is invisible in them; the logs show it. Pure.
 */
function burstEvidence (req, rej) {
  const bySec = {}
  for (const r of req) {
    const k = Math.floor(r.t / 1000)
    const b = bySec[k] || (bySec[k] = { n: 0, nets: {}, shapes: {}, status: {} })
    b.n++
    b.nets[r.net] = (b.nets[r.net] || 0) + 1
    b.shapes[r.shape] = (b.shapes[r.shape] || 0) + 1
    b.status[r.status] = (b.status[r.status] || 0) + 1
  }
  const peak = Object.entries(bySec).sort((a, b) => b[1].n - a[1].n)[0]
  const rejBySec = {}
  for (const r of rej) {
    const k = Math.floor(r.t / 1000)
    const b = rejBySec[k] || (rejBySec[k] = { n: 0, reasons: {}, workers: new Set(), fullWorkers: new Set(), state: null })
    b.n++
    b.reasons[r.rejected] = (b.reasons[r.rejected] || 0) + 1
    b.workers.add(r.worker)
    if (r.full) b.fullWorkers.add(r.worker)
    if (r.state) b.state = r.state
  }
  const rejSecs = Object.entries(rejBySec).sort((a, b) => b[1].n - a[1].n)
  const top3 = rejSecs.slice(0, 3).reduce((a, [, b]) => a + b.n, 0)
  return {
    peakSecond: peak ? {
      at: isoSecond(Number(peak[0]) * 1000),
      requests: peak[1].n,
      topNetwork: topKey(peak[1].nets),
      topNetworkRequests: peak[1].nets[topKey(peak[1].nets)],
      topRequestType: topKey(peak[1].shapes),
      status: peak[1].status
    } : null,
    rejectionBursts: rejSecs.slice(0, 3).map(([k, b]) => ({
      at: isoSecond(Number(k) * 1000),
      rejected: b.n,
      reasons: b.reasons,
      workersRejecting: b.workers.size,
      workersFull: b.fullWorkers.size,
      exampleWorkerState: b.state
    })),
    // Share of the window's rejections that fell in its three busiest seconds: near 100 means
    // bursts, low means sustained shedding.
    rejectionsInTop3SecondsPct: rej.length ? Math.round(100 * top3 / rej.length) : null
  }
}

function pct (xs, p) {
  if (!xs.length) return null
  const s = xs.slice().sort((a, b) => a - b)
  return Math.round(s[Math.min(s.length - 1, Math.floor(s.length * p))])
}

/** Aggregate records in [fromMs, toMs) into per-minute rates. Pure. */
function summariseWindow (recs, fromMs, toMs) {
  const minutes = Math.max(1 / 60, (toMs - fromMs) / 60000)
  const w = recs.filter((r) => r.t >= fromMs && r.t < toMs)
  const req = w.filter((r) => r.status)
  const ok = req.filter((r) => r.status === '200' && r.q !== null)
  const nets = {}
  for (const r of req) {
    const n = nets[r.net] || (nets[r.net] = { count: 0, addrs: new Set(), shapes: {}, subnets: {}, secs: {} })
    n.count++
    const sec = Math.floor(r.t / 1000)
    n.secs[sec] = (n.secs[sec] || 0) + 1
    n.addrs.add(r.addr)
    const sub = subnetOf(r.addr)
    if (sub) n.subnets[sub] = (n.subnets[sub] || 0) + 1
    n.shapes[r.shape] = (n.shapes[r.shape] || 0) + 1
  }
  const shapes = {}
  for (const r of req) shapes[r.shape] = (shapes[r.shape] || 0) + 1
  const rej = w.filter((r) => r.rejected)
  const rejected = rej.length
  return {
    minutes: round(minutes),
    reqPerMin: round(req.length / minutes),
    status429PerMin: round(req.filter((r) => r.status === '429').length / minutes),
    status5xxPerMin: round(req.filter((r) => r.status[0] === '5').length / minutes),
    admissionRejectedPerMin: round(rejected / minutes),
    queryMsP50: pct(ok.map((r) => r.q), 0.5),
    queryMsP90: pct(ok.map((r) => r.q), 0.9),
    // Sum of query time per minute / 60 s = average number of queries in flight at Solr.
    solrConcurrency: round(ok.reduce((a, r) => a + r.q, 0) / 60000 / minutes),
    distinctNetworks: Object.keys(nets).length,
    burst: burstEvidence(req, rej),
    _nets: nets,
    _shapes: shapes,
    _total: req.length
  }
}

const stripPrivate = ({ _nets, _shapes, _total, ...rest }) => rest

/**
 * Compare an event window with a baseline window for one instance's records. Pure.
 * Networks: the busiest in the event window plus any that grew sharply, each with its
 * share in both windows, how many distinct client addresses it used (a count, never the
 * addresses) and its top request types.
 */
function compareWindows (recs, ev, base) {
  const e = summariseWindow(recs, ev.from, ev.to)
  const b = summariseWindow(recs, base.from, base.to)
  const rate = (s, n) => s._nets[n] ? round(s._nets[n].count / s.minutes) : 0
  const share = (s, n) => s._total && s._nets[n] ? Math.round(100 * s._nets[n].count / s._total) : 0
  const names = Object.keys(e._nets).sort((x, y) => e._nets[y].count - e._nets[x].count)
  const pick = new Set(names.slice(0, 6))
  for (const n of names) {
    if (pick.size >= 10) break
    const br = rate(b, n)
    if (rate(e, n) >= 20 && (br === 0 || rate(e, n) / br >= 3)) pick.add(n)
  }
  const networks = [...pick].map((n) => {
    const x = e._nets[n]
    return {
      network: n,
      eventReqPerMin: rate(e, n),
      baselineReqPerMin: rate(b, n),
      eventSharePct: share(e, n),
      baselineSharePct: share(b, n),
      distinctAddresses: x.addrs.size,
      reqPerAddress: round(x.count / x.addrs.size),
      peakRequestsInOneSecond: Math.max(0, ...Object.values(x.secs)),
      // The network's busiest /24 (IPv4) or /48 (IPv6): what the registry lookup uses. A /16
      // can span several holders, and a subnet is never an individual client address.
      busiestSubnet: Object.entries(x.subnets).sort((p, q) => q[1] - p[1]).map(([k]) => k)[0] || null,
      topRequestTypes: Object.entries(x.shapes).sort((p, q) => q[1] - p[1]).slice(0, 3).map(([k]) => k)
    }
  })
  const requestTypes = Object.entries(e._shapes).sort((p, q) => q[1] - p[1]).slice(0, 6).map(([k, c]) => ({
    type: k,
    eventReqPerMin: round(c / e.minutes),
    baselineReqPerMin: round((b._shapes[k] || 0) / b.minutes)
  }))
  return { event: stripPrivate(e), baseline: stripPrivate(b), networks, requestTypes }
}

/**
 * Evidence for one overload event across every instance that has an access log: the event
 * window against a baseline, per instance, plus which instance carries the Solr load.
 */
function buildEvidence (instances, ev, base, maxBytes, readTexts = readInstanceTexts) {
  const out = {
    eventWindow: { from: new Date(ev.from).toISOString(), to: new Date(ev.to).toISOString() },
    baselineWindow: { from: new Date(base.from).toISOString(), to: new Date(base.to).toISOString() },
    instances: {}
  }
  for (const inst of instances) {
    if (!inst.accessLog) continue
    const texts = readTexts(inst, maxBytes)
    if (!texts.length) continue
    const recs = parseLogRecords(texts, Math.min(base.from, ev.from), Math.max(base.to, ev.to))
    out.instances[inst.name] = compareWindows(recs, ev, base)
  }
  out.solrLoadByInstance = Object.entries(out.instances)
    .map(([name, c]) => ({ instance: name, eventSolrConcurrency: c.event.solrConcurrency, baselineSolrConcurrency: c.baseline.solrConcurrency }))
    .sort((x, y) => y.eventSolrConcurrency - x.eventSolrConcurrency)
  return out
}

function readInstanceTexts (inst, maxBytes) {
  const texts = []
  for (const f of [].concat(inst.accessLog).flatMap(expandGlob)) {
    try { texts.push(readTail(f, maxBytes)) } catch (err) { /* unreadable: skip */ }
  }
  return texts
}

// ---------------------------------------------------------------- network ownership (RDAP + Cymru)

const PRIVATE_V4 = [/^10\./, /^127\./, /^192\.168\./, /^172\.(1[6-9]|2\d|3[01])\./, /^169\.254\./]

function httpsJson (url, timeoutMs, hops = 0) {
  return new Promise((resolve, reject) => {
    const req = https.get(url, { headers: { accept: 'application/rdap+json, application/json', 'user-agent': USER_AGENT }, timeout: timeoutMs }, (res) => {
      if ([301, 302, 303, 307, 308].includes(res.statusCode) && res.headers.location && hops < 4) {
        res.resume()
        return resolve(httpsJson(new URL(res.headers.location, url).href, timeoutMs, hops + 1))
      }
      const chunks = []
      let size = 0
      res.on('data', (c) => { size += c.length; if (size > 1 << 20) req.destroy(new Error('RDAP response too large')); else chunks.push(c) })
      res.on('end', () => {
        if (res.statusCode !== 200) return reject(new Error(`RDAP HTTP ${res.statusCode}`))
        try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8'))) } catch (err) { reject(new Error('RDAP returned non-JSON')) }
      })
    })
    req.on('timeout', () => req.destroy(new Error('RDAP timed out')))
    req.on('error', reject)
  })
}

function cymruWhois (ip, timeoutMs) {
  return new Promise((resolve, reject) => {
    const sock = net.connect(43, 'whois.cymru.com')
    let buf = ''
    sock.setTimeout(timeoutMs, () => sock.destroy(new Error('cymru timed out')))
    sock.on('connect', () => sock.write(` -v ${ip}\r\n`))
    sock.on('data', (c) => { buf += c; if (buf.length > 65536) sock.destroy(new Error('cymru response too large')) })
    sock.on('end', () => resolve(buf))
    sock.on('error', reject)
  })
}

/** Registrant and network name from an RDAP ip-network object. Pure. */
function parseRdap (j) {
  const fn = (e) => { const v = e.vcardArray && e.vcardArray[1] && e.vcardArray[1].find((x) => x[0] === 'fn'); return v ? v[3] : null }
  const ents = j.entities || []
  const holder = ents.find((e) => (e.roles || []).includes('registrant')) || ents.find((e) => (e.roles || []).includes('administrative')) || ents[0]
  return {
    registrant: holder ? fn(holder) : null,
    netName: j.name || null,
    range: j.startAddress && j.endAddress ? `${j.startAddress} - ${j.endAddress}` : null,
    country: j.country || null
  }
}

/** AS number, AS name and routed prefix from Cymru's verbose output. Pure. */
function parseCymru (text) {
  const line = String(text).split('\n').map((l) => l.trim()).filter((l) => /^\d+\s*\|/.test(l)).pop()
  if (!line) return {}
  const f = line.split('|').map((x) => x.trim())
  return { asn: Number(f[0]) || null, routedPrefix: f[2] || null, asCountry: f[3] || null, asName: f[6] || null }
}

/**
 * Network-ownership lookups with a cache. Looks up a SUBNET's base address (x.y.z.0), never a
 * client address. Injected rdap/cymru functions keep it testable offline.
 */
function makeWhois (cfg, { rdap = (ip) => httpsJson(cfg.rdapUrl + ip, cfg.timeoutMs), cymru = (ip) => cymruWhois(ip, cfg.timeoutMs), now = () => Date.now() } = {}) {
  let cache = {}
  if (cfg.cacheFile) { try { cache = JSON.parse(fs.readFileSync(cfg.cacheFile, 'utf8')) } catch (err) { cache = {} } }
  const save = () => {
    if (!cfg.cacheFile) return
    try { fs.writeFileSync(cfg.cacheFile, JSON.stringify(cache)) } catch (err) { /* cache is best effort */ }
  }
  async function lookup (subnet) {
    const hit = cache[subnet]
    if (hit && hit.expires > now()) return hit.owner
    const ip = subnet.split('/')[0] //   the subnet's base address: x.y.z.0, or a:b:c::
    const owner = {}
    const errors = []
    await Promise.all([
      rdap(ip).then((j) => Object.assign(owner, parseRdap(j)), (err) => errors.push(err.message)),
      cfg.cymru ? cymru(ip).then((t) => Object.assign(owner, parseCymru(t)), (err) => errors.push(err.message)) : null
    ])
    const ok = Object.values(owner).some((v) => v)
    if (!ok) owner.error = errors.join('; ') || 'no data'
    // Failures are retried after an hour; answers are kept for ttlDays.
    cache[subnet] = { owner, expires: now() + (ok ? cfg.ttlDays * 86400000 : 3600000) }
    save()
    return owner
  }
  return { lookup }
}

/** Networks worth identifying: notable share, or sharp growth. Skips private/loopback. */
function notableNetworks (evidence) {
  const out = []
  for (const c of Object.values(evidence.instances || {})) {
    for (const n of c.networks || []) {
      if (!n.busiestSubnet || n.network === 'loopback' || PRIVATE_V4.some((re) => re.test(n.busiestSubnet))) continue
      const grew = n.eventReqPerMin >= 20 && (n.baselineReqPerMin === 0 || n.eventReqPerMin / n.baselineReqPerMin >= 3)
      if (n.eventSharePct >= 5 || grew) out.push(n)
    }
  }
  return out.sort((a, b) => b.eventReqPerMin - a.eventReqPerMin)
}

/** Attach `owner` to the notable networks in place. Never throws. */
async function enrichOwners (evidence, whois, maxLookups) {
  const seen = new Map()
  for (const n of notableNetworks(evidence)) {
    if (!seen.has(n.busiestSubnet)) {
      if (seen.size >= maxLookups) continue
      seen.set(n.busiestSubnet, whois.lookup(n.busiestSubnet).catch((err) => ({ error: err.message })))
    }
    n.owner = await seen.get(n.busiestSubnet)
  }
  return evidence
}

function ownerShort (o) {
  if (!o || o.error) return ''
  const as = o.asn ? `AS${o.asn} ${String(o.asName || '').split(' - ').pop().split(',')[0]}` : null
  const reg = o.registrant || o.netName
  return [reg, as].filter(Boolean).join(' via ')
}

// ---------------------------------------------------------------- LLM

function runCommand (cmd) {
  const argv = Array.isArray(cmd) ? cmd : String(cmd).split(/\s+/).filter(Boolean)
  return new Promise((resolve, reject) => {
    execFile(argv[0], argv.slice(1), { timeout: 30000, maxBuffer: 1 << 20 }, (err, stdout) => {
      if (err) return reject(new Error(`apiKeyCommand failed: ${err.message.split('\n')[0]}`))
      const tok = String(stdout).trim()
      if (!tok) return reject(new Error('apiKeyCommand printed nothing'))
      resolve(tok)
    })
  })
}

function makeLlm (cfg, { fetchImpl = global.fetch, now = () => Date.now() } = {}) {
  let token = null
  let tokenAt = 0
  async function getToken (force) {
    if (cfg.apiKeyEnv) return process.env[cfg.apiKeyEnv] || ''
    if (!cfg.apiKeyCommand) return ''
    if (force || !token || now() - tokenAt > cfg.tokenTtlSeconds * 1000) {
      token = await runCommand(cfg.apiKeyCommand)
      tokenAt = now()
    }
    return token
  }

  async function call (system, user, force) {
    const tok = await getToken(force)
    const base = cfg.baseUrl.replace(/\/+$/, '')
    const headers = { 'content-type': 'application/json', 'user-agent': USER_AGENT }
    if (tok) { headers.authorization = `Bearer ${tok}`; headers['x-api-key'] = tok }
    let url, body
    if (cfg.style === 'openai') {
      url = base + '/v1/chat/completions'
      body = { model: cfg.model, max_tokens: cfg.maxTokens, messages: [{ role: 'system', content: system }, { role: 'user', content: user }] }
    } else {
      url = base + '/v1/messages'
      headers['anthropic-version'] = '2023-06-01'
      body = { model: cfg.model, max_tokens: cfg.maxTokens, system, messages: [{ role: 'user', content: user }] }
      if (cfg.thinking) body.thinking = { type: cfg.thinking }
    }
    if (cfg.extraBody) Object.assign(body, cfg.extraBody)
    const ac = new AbortController()
    const timer = setTimeout(() => ac.abort(), cfg.timeoutMs)
    try {
      const res = await fetchImpl(url, { method: 'POST', headers, body: JSON.stringify(body), signal: ac.signal })
      const text = await res.text()
      if (res.status === 401 && !force && cfg.apiKeyCommand) return call(system, user, true)
      if (res.status !== 200) throw new Error(`LLM HTTP ${res.status}: ${text.slice(0, 200)}`)
      const j = JSON.parse(text)
      const out = cfg.style === 'openai'
        ? ((j.choices && j.choices[0] && j.choices[0].message && j.choices[0].message.content) || '')
        : (j.content || []).filter((b) => b.type === 'text').map((b) => b.text).join('\n')
      if (!out.trim()) throw new Error(`LLM returned no text (stop_reason ${j.stop_reason || (j.choices && j.choices[0] && j.choices[0].finish_reason)})`)
      return cleanModelText(out)
    } finally {
      clearTimeout(timer)
    }
  }
  return { complete: (system, user) => call(system, user, false) }
}

/** Model output is untrusted: strip control characters and cap the length. */
function cleanModelText (s) {
  // eslint-disable-next-line no-control-regex
  return String(s).replace(/<think>[\s\S]*?<\/think>/g, '').replace(/[\u0000-\u0008\u000b-\u001f\u007f\u001b]/g, '').trim().slice(0, 4000)
}

const SYSTEM_PROMPT = `You write operational status notes about the BV-BRC Data API for the engineers who run it.
Facts about the system:
- Each instance runs several pm2 workers. Each worker has two admission pools in front of Solr:
  "heavy" (downloads and queries of 10,000+ rows) and "interactive" (everything else).
  The numbers you are given are already summed across workers. totalSlots and queueCapacity are
  fixed limits; slotsInUse and queued are the current load. A pool is only full when slotsInUse
  equals totalSlots, and the queue is only full when queued equals queueCapacity. Series values
  are given as {max, last} over the window.
- A request that finds every slot busy waits in the queue; if the queue is full, or it waits past
  the pool's deadline, it is rejected with HTTP 429. Rejections protect Solr; they are the system
  working, but they mean users are being turned away.
- Common causes of overload: crawlers (traffic concentrated in a few networks), bulk downloads,
  and Solr itself slowing down (rising Solr time, "solrMsP50"). Raising pool limits does not help
  when Solr is the bottleneck.
- Instances: p3-api (public API), p3-api-web (the website's API), p3-api-internal (backend services),
  alpha (test). Names in the data are what to call them.
Gauges versus rates: slotsInUse and queued are single readings taken once a minute. Rejections
and other per-minute figures count everything in the minute. Rejections alongside a pool that
looks idle mean a burst that filled and drained between readings; never describe such a pool as
idle or empty without saying so. Pools are per worker: one worker can be full while the summed
totals look low.

Evidence, when present, compares an event window with a baseline window (the hour before) for
every instance that has an access log:
- event / baseline: reqPerMin, status429PerMin, queryMsP50/P90 (time from admission until the
  response is formatted: mostly Solr, excludes queue wait), solrConcurrency (average queries in
  flight at Solr from that instance), distinctNetworks.
- networks: client networks (/16) with request rate and share in both windows, distinctAddresses
  (how many different client addresses the network used) and reqPerAddress. Many addresses with
  few requests each, from one or a few networks, is the signature of a crawler rotating through
  an address pool.
- networks[].owner, when present, is public registry data for the network's busiest /24:
  registrant and netName (who holds the addresses, from RDAP) and asn/asName (whose network
  announces them, from BGP). They can differ: addresses leased from a broker, or a company's
  block hosted in a cloud. A residential ISP's network producing thousands of addresses with a
  few requests each suggests a residential proxy service, but that is an inference: say
  "possibly". Registry facts themselves may be stated plainly ("registered to X, announced by Y").
- requestTypes: path plus first query operator, with rates in both windows.
- event.burst: peakSecond (the busiest single second: requests, top network, top request type,
  statuses), rejectionBursts (the seconds with most rejections, how many workers were rejecting
  and how many were completely full) and rejectionsInTop3SecondsPct (near 100 = rejections came
  in bursts; low = sustained). networks[].peakRequestsInOneSecond shows bursty clients. Per-minute
  averages hide bursts: a client averaging 28/min may have sent 278 in one second. When rejections
  are bursty, describe the burst, not the averages.
- HTTP 304 answers a conditional request: the client is revalidating cached copies, typically a
  browser loading a page. Many 304s from one address in one second suggests a page firing many
  parallel requests; that is an inference, say "likely".
- solrLoadByInstance: which instance is putting the most concurrent load on Solr, now and before.
How to reason with it:
- Compare event with baseline before concluding anything. A network is a cause only if its rate
  or share rose; a large steady share is background.
- If queryMs rose sharply on the overloaded instance but its own request rate did not rise much,
  Solr slowed down: look at solrLoadByInstance for another instance whose load rose.
- Shared Solr means one instance's load can overload another instance's pools.
Rules: plain text, no markdown headings, no bullet lists longer than five items. Lead with the
conclusion. Use only the numbers you are given; never invent numbers, networks or causes. State
what the data shows as fact. Anything that needs knowledge outside the data (who owns a network,
what a client is) must be labelled "possibly" or "to check". If the data does not show a cause,
say so. Be brief.`

function summaryPrompt (snapshot) {
  return `Write a status summary for the last ${snapshot.windowMinutes} minutes in at most 6 short lines.
Start with one line overall verdict (normal / busy / degraded / down). Then one line per instance that
had anything notable; skip instances that were quiet. Mention any overload events and whether they are
still active.

Data (JSON):
${JSON.stringify(snapshot)}`
}

function eventPrompt (ev) {
  return `An admission overload ${ev.phase === 'start' ? 'has started' : 'has ended'}. Write 3 to 5 sentences:
1. What is saturated and how badly (rejections, queue, wait).${ev.phase === 'end' ? ' Include the duration and approximate total rejected.' : ''}
2. The most likely driver, from comparing the event window with the baseline: which networks or
   request types rose, whether Solr query time rose, and whether another instance's Solr load rose.
3. If the evidence is missing or inconclusive, say what is not visible instead of guessing.

Data (JSON):
${JSON.stringify(ev)}`
}

// ---------------------------------------------------------------- output

function makeWriter (cfg) {
  const ensure = (f) => { if (f) fs.mkdirSync(path.dirname(path.resolve(f)), { recursive: true }) }
  ensure(cfg.logFile)
  ensure(cfg.jsonlFile)
  return {
    human (tag, text, at = new Date()) {
      const lines = String(text).split('\n')
      const out = lines.map((l, i) => (i === 0 ? `${at.toISOString()} [${tag}] ${l}` : `    ${l}`)).join('\n') + '\n'
      if (cfg.stdout) process.stdout.write(out)
      if (cfg.logFile) fs.appendFileSync(cfg.logFile, out)
    },
    record (obj) {
      if (cfg.jsonlFile) fs.appendFileSync(cfg.jsonlFile, JSON.stringify(obj) + '\n')
    }
  }
}

function poolLine (name, p) {
  if (!p) return `${name}: -`
  const rate = p.rejectedPerMin === undefined ? '' : ` rej ${p.rejectedPerMin}/min`
  return `${name} ${p.active}/${p.slots} q ${p.depth}/${p.queue}${rate}`
}

function instanceLine (s) {
  if (!s.ok) return `${s.instance}: DOWN (${s.statsError || (s.health && (s.health.error || 'health ' + s.health.status))})`
  const v = s.version ? ` ${s.version.tag || s.version.version}` : ''
  return `${s.instance}${v} ${s.workers}w | ${poolLine('heavy', s.pools.heavy)} | ${poolLine('interactive', s.pools.interactive)}`
}

// ---------------------------------------------------------------- monitor loop

class Monitor {
  constructor (cfg, { llm = null, whois = null, writer, now = () => Date.now() } = {}) {
    this.cfg = cfg
    this.llm = llm
    this.whois = whois
    this.w = writer
    this.now = now
    this.last = {} //        instance -> last poll
    this.history = {} //     instance -> [compact poll]
    this.overload = {} //    `${instance}:${pool}` -> state
    this.events = [] //      events since last summary
    this.lastNarrative = {}
    this.lastSummaryAt = now()
    this.pending = new Set()
  }

  async pollAll () {
    const at = this.now()
    const results = await Promise.all(this.cfg.instances.map((inst) =>
      pollInstance(inst, this.last[inst.name], this.cfg.samples, at).catch((err) => ({ instance: inst.name, ok: false, statsError: err.message, at: new Date(at).toISOString() }))))
    for (let i = 0; i < results.length; i++) this.handle(this.cfg.instances[i], results[i], at)
    if (at - this.lastSummaryAt >= this.cfg.summaryMinutes * 60000) {
      this.lastSummaryAt = at
      this.track(this.summarise(at))
    }
    return results
  }

  handle (inst, cur, at) {
    const prev = this.last[inst.name]
    const { _workers, ...rec } = cur
    this.w.record({ type: 'poll', ...rec })
    const h = this.history[inst.name] || (this.history[inst.name] = [])
    h.push({ at: cur.at, ok: cur.ok, workers: cur.workers, pools: cur.pools })
    const keep = Math.ceil(this.cfg.historyMinutes * 60 / this.cfg.pollSeconds)
    if (h.length > keep) h.splice(0, h.length - keep)

    for (const e of instanceEvents(prev, cur, this.cfg.pollSeconds)) this.emit({ ...e, instance: inst.name, at: cur.at })

    if (cur.ok && cur.pools) {
      for (const pool of POOLS) {
        const key = `${inst.name}:${pool}`
        const { state, event } = updateOverload(this.overload[key], cur.pools[pool], this.cfg.thresholds, cur.at, this.cfg.pollSeconds / 60)
        this.overload[key] = state
        if (event) this.track(this.overloadEvent(inst, pool, event, state, cur, at))
      }
    }
    this.last[inst.name] = cur
  }

  emit (e) {
    this.events.push(e)
    this.w.record({ ...e, type: 'event', event: e.type })
    this.w.human(e.severity === 'critical' ? 'CRITICAL' : e.severity === 'warning' ? 'WARNING' : 'INFO', `${e.instance} ${e.type}: ${e.detail}`, new Date(e.at))
  }

  async overloadEvent (inst, pool, phase, state, cur, at) {
    const p = cur.pools[pool]
    const ev = {
      type: phase === 'start' ? 'overload_start' : 'overload_end',
      severity: phase === 'start' ? 'warning' : 'info',
      instance: inst.name,
      pool,
      phase,
      at: cur.at,
      since: state.since,
      durationMinutes: phase === 'end' ? round((Date.parse(state.until) - Date.parse(state.since)) / 60000) : undefined,
      reasons: state.reasons,
      now: describePool(p),
      peak: { queued: state.peak.depth, slotsInUse: state.peak.active, rejectedPerMin: state.peak.rejectedPerMin, meanQueueWaitMs: state.peak.meanWaitMs },
      approxRejected: Math.round(state.rejected || 0)
    }
    if (this.cfg.instances.some((i) => i.accessLog)) {
      const L = this.cfg.logs
      const evFrom = phase === 'end' ? Math.max(Date.parse(state.since), at - L.maxEventMinutes * 60000) : at - L.windowMinutes * 60000
      const win = { from: evFrom, to: at }
      const base = { from: evFrom - L.baselineMinutes * 60000, to: evFrom }
      try {
        ev.evidence = buildEvidence(this.cfg.instances, win, base, L.maxBytesPerFile)
        if (this.whois) await enrichOwners(ev.evidence, this.whois, this.cfg.whois.maxLookupsPerEvent)
      } catch (err) {
        ev.evidenceError = err.message
      }
    }
    this.events.push(ev)
    this.w.record({ ...ev, type: 'event', event: ev.type })
    const head = phase === 'start'
      ? `${inst.name} ${pool} pool overloaded: ${(state.reasons || []).join('; ')}`
      : `${inst.name} ${pool} pool recovered after ${ev.durationMinutes} min; peak queue ${state.peak.depth}, peak ${state.peak.rejectedPerMin} rejections/min, ~${ev.approxRejected} rejected`
    const focus = ev.evidence && ev.evidence.instances[inst.name]
    const brief = focus ? '\n' + evidenceBrief(inst.name, focus, ev.evidence) : ''
    let text = head + brief
    const key = `${inst.name}:${pool}`
    const gapOk = !this.lastNarrative[key] || at - this.lastNarrative[key] >= this.cfg.llm.minEventGapMinutes * 60000
    if (this.llm && gapOk) {
      try {
        text = head + '\n' + await this.llm.complete(SYSTEM_PROMPT, eventPrompt(ev)) + brief
        this.lastNarrative[key] = at
      } catch (err) {
        text += `\n(LLM unavailable: ${err.message.slice(0, 120)})`
      }
    }
    this.w.human(phase === 'start' ? 'OVERLOAD START' : 'OVERLOAD END', text, new Date(cur.at))
  }

  snapshot (at) {
    const inst = {}
    for (const i of this.cfg.instances) {
      const h = this.history[i.name] || []
      const last = this.last[i.name]
      const series = (pool, f) => h.filter((x) => x.pools && x.pools[pool]).map((x) => x.pools[pool][f])
      const stat = (xs) => xs.length ? { max: Math.max(...xs.filter((x) => x !== undefined)), last: xs[xs.length - 1] } : null
      inst[i.name] = {
        up: last ? last.ok : null,
        version: last && last.version ? (last.version.tag || last.version.version) : null,
        workers: last ? last.workers : null,
        pollsDown: h.filter((x) => !x.ok).length,
        pools: Object.fromEntries(POOLS.map((pool) => [pool, last && last.pools && last.pools[pool] ? {
          totalSlots: last.pools[pool].slots,
          queueCapacity: last.pools[pool].queue,
          slotsInUse: stat(series(pool, 'active')),
          queued: stat(series(pool, 'depth')),
          rejectedPerMin: stat(series(pool, 'rejectedPerMin').filter((x) => x !== undefined)),
          meanQueueWaitMs: stat(series(pool, 'meanWaitMs').filter((x) => x !== undefined)),
          overloadActive: !!(this.overload[`${i.name}:${pool}`] && this.overload[`${i.name}:${pool}`].active)
        } : null]))
      }
    }
    return {
      at: new Date(at).toISOString(),
      windowMinutes: this.cfg.summaryMinutes,
      instances: inst,
      events: this.events.map(({ evidence, ...e }) => e)
    }
  }

  async summarise (at) {
    const snap = this.snapshot(at)
    this.events = []
    this.w.record({ type: 'summary_input', ...snap })
    const lines = this.cfg.instances.map((i) => this.last[i.name] ? instanceLine(this.last[i.name]) : `${i.name}: no data`)
    let text = lines.join('\n')
    if (this.llm) {
      try {
        text = await this.llm.complete(SYSTEM_PROMPT, summaryPrompt(snap)) + '\n' + lines.join('\n')
      } catch (err) {
        text += `\n(LLM unavailable: ${err.message.slice(0, 120)})`
      }
    }
    this.w.record({ type: 'summary', at: snap.at, text })
    this.w.human('STATUS', text, new Date(at))
  }

  // LLM calls run off the poll loop; keep a handle so --once and shutdown can wait for them.
  track (p) {
    const q = Promise.resolve(p).catch((err) => this.w.human('ERROR', err.stack || String(err)))
    this.pending.add(q)
    q.finally(() => this.pending.delete(q))
    return q
  }

  drain () { return Promise.all([...this.pending]) }
}

/** Pool numbers with names the model cannot misread (capacity vs current). */
function describePool (p) {
  if (!p) return null
  return {
    slotsInUse: p.active,
    totalSlots: p.slots,
    queued: p.depth,
    queueCapacity: p.queue,
    rejectedPerMin: p.rejectedPerMin,
    admittedPerMin: p.admittedPerMin,
    meanQueueWaitMs: p.meanWaitMs
  }
}

/** Deterministic evidence digest, printed under every overload entry so the prose can be checked. */
function evidenceBrief (name, c, all) {
  const e = c.event
  const b = c.baseline
  const ms = (x) => x === null ? '-' : x + ' ms'
  const nets = c.networks.slice(0, 3).map((n) => {
    const who = ownerShort(n.owner)
    return `${n.network} ${n.eventSharePct}% (was ${n.baselineSharePct}%, ${n.distinctAddresses} addrs${who ? '; ' + who : ''})`
  }).join(', ')
  const lines = [
    `evidence ${name}: ${e.reqPerMin} req/min (baseline ${b.reqPerMin}); query p50 ${ms(e.queryMsP50)} (baseline ${ms(b.queryMsP50)}); 429s ${e.status429PerMin}/min`,
    `  top networks: ${nets || '-'}`
  ]
  const bu = e.burst
  if (bu && bu.rejectionBursts.length && bu.rejectionsInTop3SecondsPct >= 50) {
    const r0 = bu.rejectionBursts[0]
    const p = bu.peakSecond
    lines.push(`  burst: ${bu.rejectionsInTop3SecondsPct}% of rejections in 3 seconds; ${r0.rejected} at ${r0.at.slice(11, 19)}Z with ${r0.workersFull} worker(s) full` +
      (p ? `; peak ${p.requests} req in 1 s at ${p.at.slice(11, 19)}Z (${p.topNetworkRequests} from ${p.topNetwork}, ${p.topRequestType})` : ''))
  }
  const solr = (all.solrLoadByInstance || []).map((x) => `${x.instance} ${x.eventSolrConcurrency} (was ${x.baselineSolrConcurrency})`).join(', ')
  if (solr) lines.push(`  Solr queries in flight by instance: ${solr}`)
  return lines.join('\n')
}

// ---------------------------------------------------------------- main

async function main () {
  const args = parseArgs(process.argv.slice(2))
  if (args.help || !args.config) {
    process.stdout.write('usage: api-monitor.js --config <file> [--once] [--no-llm] [--verbose]\n')
    process.exit(args.help ? 0 : 2)
  }
  const cfg = loadConfig(args.config)
  const writer = makeWriter(cfg.output)
  const llm = (cfg.llm.enabled && !args.noLlm) ? makeLlm(cfg.llm) : null
  const whois = cfg.whois.enabled ? makeWhois(cfg.whois) : null
  const mon = new Monitor(cfg, { llm, whois, writer })
  writer.human('START', `monitoring ${cfg.instances.map((i) => i.name).join(', ')} every ${cfg.pollSeconds}s; summaries every ${cfg.summaryMinutes} min; LLM ${llm ? cfg.llm.model : 'off'}`)

  if (args.once) {
    const r = await mon.pollAll()
    mon.lastSummaryAt = 0
    await mon.track(mon.summarise(Date.now()))
    await mon.drain()
    if (args.verbose) for (const s of r) writer.human('POLL', instanceLine(s))
    return
  }

  let stopping = false
  const stop = async (sig) => {
    if (stopping) return
    stopping = true
    writer.human('STOP', `${sig}; waiting for pending LLM calls`)
    await mon.drain()
    process.exit(0)
  }
  process.on('SIGINT', () => stop('SIGINT'))
  process.on('SIGTERM', () => stop('SIGTERM'))

  for (;;) {
    if (stopping) break
    const t0 = Date.now()
    try {
      const r = await mon.pollAll()
      if (args.verbose) for (const s of r) writer.human('POLL', instanceLine(s))
    } catch (err) {
      writer.human('ERROR', err.stack || String(err))
    }
    await new Promise((resolve) => setTimeout(resolve, Math.max(1000, cfg.pollSeconds * 1000 - (Date.now() - t0))))
  }
}

if (require.main === module) {
  main().catch((err) => {
    process.stderr.write(`${new Date().toISOString()} api-monitor: ${err.stack || err}\n`)
    process.exit(1)
  })
}

module.exports = {
  DEFAULTS,
  merge,
  loadConfig,
  parseArgs,
  updateOverload,
  instanceEvents,
  networkOf,
  requestShape,
  parseLogRecords,
  summariseWindow,
  compareWindows,
  buildEvidence,
  burstEvidence,
  evidenceBrief,
  subnetOf,
  parseRdap,
  parseCymru,
  makeWhois,
  enrichOwners,
  ownerShort,
  makeLlm,
  cleanModelText,
  SYSTEM_PROMPT,
  summaryPrompt,
  eventPrompt,
  Monitor,
  instanceLine
}
