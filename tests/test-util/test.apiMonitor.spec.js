const assert = require('chai').assert
const http = require('http')
const fs = require('fs')
const os = require('os')
const path = require('path')
const M = require('../../scripts/api-monitor')

const T = M.DEFAULTS.thresholds
const pool = (o) => ({ active: 0, depth: 0, slots: 60, queue: 60, rejectedPerMin: 0, meanWaitMs: 0, ...o })

describe('api-monitor: overload state machine', function () {
  it('starts on rejections and ends only after clearPolls clean polls', function () {
    let r = M.updateOverload(null, pool({ rejectedPerMin: 5 }), T, 't0')
    assert.equal(r.event, 'start')
    assert.include(r.state.reasons[0], '5 rejections/min')
    for (let i = 1; i < T.clearPolls; i++) {
      r = M.updateOverload(r.state, pool(), T, 't' + i)
      assert.isNull(r.event, `still active after ${i} clean polls`)
    }
    r = M.updateOverload(r.state, pool(), T, 'tend')
    assert.equal(r.event, 'end')
    assert.equal(r.state.since, 't0')
    assert.equal(r.state.until, 'tend')
  })

  it('a hot poll during recovery resets the clean count', function () {
    let r = M.updateOverload(null, pool({ rejectedPerMin: 2 }), T, 'a')
    r = M.updateOverload(r.state, pool(), T, 'b')
    r = M.updateOverload(r.state, pool({ rejectedPerMin: 2 }), T, 'c')
    assert.isNull(r.event)
    assert.equal(r.state.clean, 0)
    assert.equal(r.state.since, 'a')
  })

  it('starts on queue depth at the configured fraction', function () {
    assert.equal(M.updateOverload(null, pool({ depth: 48 }), T, 'x').event, 'start')
    assert.isNull(M.updateOverload(null, pool({ depth: 47 }), T, 'x').event)
  })

  it('needs saturatedPolls consecutive saturated polls', function () {
    let r = { state: null }
    for (let i = 1; i < T.saturatedPolls; i++) {
      r = M.updateOverload(r.state, pool({ active: 60, depth: 1 }), T, 's' + i)
      assert.isNull(r.event)
    }
    r = M.updateOverload(r.state, pool({ active: 60, depth: 1 }), T, 'sN')
    assert.equal(r.event, 'start')
  })

  it('tracks peaks and estimates total rejected from rate x poll length', function () {
    let r = M.updateOverload(null, pool({ rejectedPerMin: 100, depth: 50, active: 60 }), T, 'a', 1)
    r = M.updateOverload(r.state, pool({ rejectedPerMin: 300, depth: 60, active: 60 }), T, 'b', 1)
    assert.deepInclude(r.state.peak, { depth: 60, active: 60, rejectedPerMin: 300 })
    assert.equal(r.state.rejected, 400)
  })

  it('ignores a missing pool', function () {
    assert.isNull(M.updateOverload(null, undefined, T, 'x').event)
  })
})

describe('api-monitor: instance events', function () {
  const up = (o) => ({ ok: true, workers: 3, pids: ['1', '2', '3'], version: { version: '2.0.0', tag: 'v2.0.0', commit: 'aaaa', started_at: 's' }, metrics: { sockets_queued: 0 }, ...o })

  it('reports down then up', function () {
    const down = { ok: false, statsError: 'connect ECONNREFUSED' }
    assert.deepInclude(M.instanceEvents(up(), down)[0], { type: 'instance_down', severity: 'critical', detail: 'connect ECONNREFUSED' })
    assert.equal(M.instanceEvents(down, up())[0].type, 'instance_up')
  })

  it('reports a deploy by commit or version change', function () {
    const e = M.instanceEvents(up(), up({ version: { version: '2.0.1', tag: 'v2.0.1', commit: 'bbbb' } }))
    assert.equal(e[0].type, 'deploy')
    assert.include(e[0].detail, 'v2.0.0@aaaa -> v2.0.1@bbbb')
  })

  it('reports a restart only for a worker that is itself newly started', function () {
    const e = M.instanceEvents(up(), up({ pids: ['1', '2', '4'], uptimes: { 1: 5000, 2: 5000, 4: 30 } }), 60)
    assert.equal(e[0].type, 'workers_restarted')
    assert.include(e[0].detail, '1 worker(s)')
  })

  it('a worker missed by last poll\'s sampling is not a restart', function () {
    // Seen 2 of 3 workers last poll, all 3 now: the third has been up for hours.
    const prev = up({ pids: ['1', '2'] })
    assert.lengthOf(M.instanceEvents(prev, up({ uptimes: { 1: 9000, 2: 9000, 3: 9000 } }), 60), 0)
  })

  it('reports a socket queue once, not every poll', function () {
    const q = up({ metrics: { sockets_queued: 3 } })
    assert.equal(M.instanceEvents(up(), q)[0].type, 'sockets_queued')
    assert.lengthOf(M.instanceEvents(q, q), 0)
  })

  it('is quiet when nothing changed', function () {
    assert.lengthOf(M.instanceEvents(up(), up()), 0)
  })
})

describe('api-monitor: access-log reduction never exposes a person', function () {
  it('reduces addresses to networks', function () {
    assert.equal(M.networkOf('66.166.215.49'), '66.166.0.0/16')
    assert.equal(M.networkOf('::ffff:67.102.45.13'), '67.102.0.0/16')
    assert.equal(M.networkOf('2404:9dc0:cd01::3'), '2404:9dc0::/32')
    assert.equal(M.networkOf('::ffff:127.0.0.1'), 'loopback')
    assert.equal(M.networkOf('1.2.3.4, 5.6.7.8'), '1.2.0.0/16')
  })

  it('reduces URLs to path and first operator', function () {
    assert.equal(M.requestShape('/genome_feature/?eq(feature_id,PATRIC.1.2)&http_authorization=SECRET'), '/genome_feature/ eq(')
    assert.equal(M.requestShape('/genome_feature/undefined4259168'), '/genome_feature/<id>')
    assert.equal(M.requestShape('/genome/'), '/genome/')
  })

  const lines = [
    '2026-12-18 09:40:00.000 -06:00: [2026-12-18T15:40:00.000Z] 66.166.1.2 GET /genome_feature/?eq(aa_sequence_md5,abc) 200 1500.0 [QUERY 1400] ms - 100 <unauth> rid=grape-1',
    '[2026-12-18T15:40:01.000Z] 66.166.9.9 GET /genome_feature/?and(eq(a,b)) 429 1003.0 [-] ms - 50 <unauth> rid=grape-2',
    '[2026-12-18T15:40:02.000Z] 140.221.3.4 POST /genome/ 200 300.0 [QUERY 200] ms - 10 someone@patricbrc.org rid=grape-3',
    '[2026-12-18T15:40:03.000Z] [Admission] rejected category=interactive reason=wait_timeout pool=interactive waited=1000ms active=20/20 depth=5/20 rid=grape-2',
    '[2026-12-18T15:30:00.000Z] 9.9.9.9 GET /genome/ 200 5.0 [QUERY 4] ms - 1 <unauth> rid=old'
  ].join('\n')

  it('aggregates the window: networks, shapes, statuses, rejections, Solr time', function () {
    const a = M.analyzeLogText([lines], Date.parse('2026-12-18T15:35:00Z'), Date.parse('2026-12-18T15:45:00Z'))
    assert.equal(a.requests, 3, 'the 15:30 line is outside the window')
    assert.deepEqual(a.status, { 200: 2, 429: 1 })
    assert.deepEqual(a.rejected, { 'interactive:wait_timeout': 1 })
    assert.deepEqual(a.topNetworks[0], { key: '66.166.0.0/16', count: 2, pct: 67 })
    assert.equal(a.distinctNetworks, 2)
    assert.equal(a.solrMsP50, 1400)
    const s = JSON.stringify(a)
    assert.notInclude(s, 'someone@patricbrc.org')
    assert.notInclude(s, '66.166.1.2')
    assert.notInclude(s, 'aa_sequence_md5,abc')
  })
})

describe('api-monitor: LLM client', function () {
  const cfg = (o) => ({ ...M.DEFAULTS.llm, baseUrl: 'https://llm.example/api/', model: 'm1', ...o })
  function stubFetch (responses) {
    const calls = []
    const fn = async (url, init) => {
      calls.push({ url, headers: init.headers, body: JSON.parse(init.body) })
      const r = responses.shift()
      return { status: r.status, text: async () => JSON.stringify(r.body) }
    }
    fn.calls = calls
    return fn
  }

  it('anthropic style: bearer + x-api-key, system field, text blocks only', async function () {
    process.env.MON_TEST_TOKEN = 'tok1'
    const f = stubFetch([{ status: 200, body: { content: [{ type: 'thinking', thinking: 'hmm' }, { type: 'text', text: 'All normal.' }] } }])
    const llm = M.makeLlm(cfg({ apiKeyEnv: 'MON_TEST_TOKEN' }), { fetchImpl: f })
    assert.equal(await llm.complete('SYS', 'USER'), 'All normal.')
    const c = f.calls[0]
    assert.equal(c.url, 'https://llm.example/api/v1/messages')
    assert.equal(c.headers.authorization, 'Bearer tok1')
    assert.equal(c.headers['x-api-key'], 'tok1')
    assert.equal(c.body.system, 'SYS')
    assert.equal(c.body.model, 'm1')
    assert.deepEqual(c.body.thinking, { type: 'disabled' }, 'reasoning models otherwise spend the budget thinking')
  })

  it('merges extraBody and can omit thinking', async function () {
    const f = stubFetch([{ status: 200, body: { content: [{ type: 'text', text: 'x' }] } }])
    await M.makeLlm(cfg({ thinking: null, extraBody: { temperature: 0.2 } }), { fetchImpl: f }).complete('s', 'u')
    assert.notProperty(f.calls[0].body, 'thinking')
    assert.equal(f.calls[0].body.temperature, 0.2)
  })

  it('openai style: chat completions with a system message', async function () {
    const f = stubFetch([{ status: 200, body: { choices: [{ message: { content: 'Busy.' } }] } }])
    const llm = M.makeLlm(cfg({ style: 'openai' }), { fetchImpl: f })
    assert.equal(await llm.complete('SYS', 'USER'), 'Busy.')
    assert.equal(f.calls[0].url, 'https://llm.example/api/v1/chat/completions')
    assert.deepEqual(f.calls[0].body.messages[0], { role: 'system', content: 'SYS' })
  })

  it('fetches the token by command, caches it, and refetches once on 401', async function () {
    const counter = path.join(os.tmpdir(), `mon-tok-${process.pid}`)
    fs.writeFileSync(counter, '0')
    const cmd = [process.execPath, '-e', `const f=${JSON.stringify(counter)};const n=+require('fs').readFileSync(f,'utf8')+1;require('fs').writeFileSync(f,String(n));console.log('tok'+n)`]
    const f = stubFetch([
      { status: 200, body: { content: [{ type: 'text', text: 'one' }] } },
      { status: 401, body: { error: 'expired' } },
      { status: 200, body: { content: [{ type: 'text', text: 'two' }] } }
    ])
    const llm = M.makeLlm(cfg({ apiKeyCommand: cmd }), { fetchImpl: f })
    assert.equal(await llm.complete('s', 'u'), 'one')
    assert.equal(await llm.complete('s', 'u'), 'two')
    assert.deepEqual(f.calls.map((c) => c.headers.authorization), ['Bearer tok1', 'Bearer tok1', 'Bearer tok2'])
    fs.unlinkSync(counter)
  })

  it('throws on HTTP errors and on a reply with no text', async function () {
    let llm = M.makeLlm(cfg(), { fetchImpl: stubFetch([{ status: 500, body: { e: 1 } }]) })
    try { await llm.complete('s', 'u'); assert.fail('should throw') } catch (e) { assert.include(e.message, 'LLM HTTP 500') }
    llm = M.makeLlm(cfg(), { fetchImpl: stubFetch([{ status: 200, body: { content: [{ type: 'thinking', thinking: 'x' }], stop_reason: 'max_tokens' } }]) })
    try { await llm.complete('s', 'u'); assert.fail('should throw') } catch (e) { assert.include(e.message, 'max_tokens') }
  })

  it('strips terminal escapes and think tags from model text', function () {
    assert.equal(M.cleanModelText('<think>x</think>\u001b[31mRed\u0007 ok'), '[31mRed ok')
  })
})

describe('api-monitor: end to end against a stub API', function () {
  let server, base, state
  const stats = (pid, interactive) => ({
    pid,
    uptime_s: 1000,
    sockets_queued_total: 0,
    admission: {
      enabled: true,
      heavy: { active: 0, max_concurrent: 3, depth: 0, max_queue: 6, admitted_total: 0, queued_total: 0, rejected_queue_full_total: 0, rejected_timeout_total: 0, waited_admitted_total: 0, wait_ms_total: 0 },
      interactive: { max_concurrent: 20, max_queue: 20, queued_total: 0, waited_admitted_total: 0, wait_ms_total: 0, ...interactive }
    }
  })

  before(function (done) {
    state = { rejected: 0, depth: 0, active: 0 }
    server = http.createServer((req, res) => {
      if (req.url === '/health') return res.end('OK')
      if (req.url === '/version') return res.end(JSON.stringify({ version: '2.0.0', tag: 'v2.0.0', commit: 'b079d3ee', started_at: 'x' }))
      if (req.url === '/stats') {
        res.setHeader('content-type', 'application/json')
        return res.end(JSON.stringify(stats(4242, { active: state.active, depth: state.depth, admitted_total: 100, rejected_queue_full_total: state.rejected, rejected_timeout_total: 0 })))
      }
      res.statusCode = 404
      res.end()
    }).listen(0, '127.0.0.1', () => { base = `http://127.0.0.1:${server.address().port}`; done() })
  })
  after(function (done) { server.close(done) })

  function makeMon (llm) {
    const human = []
    const records = []
    const writer = { human: (tag, text) => human.push({ tag, text }), record: (r) => records.push(r) }
    const cfg = M.merge(M.DEFAULTS, { samples: 2, pollSeconds: 60, summaryMinutes: 15, instances: [{ name: 'web', url: base }], llm: { minEventGapMinutes: 0 } })
    let t = Date.parse('2026-12-18T15:00:00Z')
    const mon = new M.Monitor(cfg, { llm, writer, now: () => t })
    return { mon, human, records, tick: () => { t += 60000 } }
  }

  it('logs overload start and end, with the LLM text, and JSONL records', async function () {
    const prompts = []
    const llm = { complete: async (sys, user) => { prompts.push(user); return 'Narrative from the model.' } }
    const { mon, human, records, tick } = makeMon(llm)
    state.rejected = 0
    await mon.pollAll(); tick() //                         baseline
    state.rejected = 50; state.active = 60; state.depth = 20
    await mon.pollAll(); tick() //                         50 rejections in a minute
    state.active = 5; state.depth = 0
    for (let i = 0; i < T.clearPolls; i++) { await mon.pollAll(); tick() }
    await mon.drain()
    const tags = human.map((h) => h.tag)
    assert.include(tags, 'OVERLOAD START')
    assert.include(tags, 'OVERLOAD END')
    const start = human.find((h) => h.tag === 'OVERLOAD START')
    assert.include(start.text, 'web interactive pool overloaded: 50 rejections/min')
    assert.include(start.text, 'Narrative from the model.')
    assert.include(prompts[0], '"phase":"start"')
    assert.deepEqual(records.filter((r) => r.type === 'event').map((r) => r.event), ['overload_start', 'overload_end'])
    assert.isAtLeast(records.filter((r) => r.type === 'poll').length, 5)
    assert.notProperty(records.find((r) => r.type === 'poll'), '_workers', 'internal per-pid state stays out of the log')
  })

  it('falls back to template text when the LLM fails, and still logs the event', async function () {
    const llm = { complete: async () => { throw new Error('endpoint down') } }
    const { mon, human, tick } = makeMon(llm)
    state.rejected = 0; state.active = 0; state.depth = 0
    await mon.pollAll(); tick()
    state.rejected = 30
    await mon.pollAll(); tick()
    await mon.drain()
    const start = human.find((h) => h.tag === 'OVERLOAD START')
    assert.include(start.text, '30 rejections/min')
    assert.include(start.text, '(LLM unavailable: endpoint down)')
  })

  it('writes a status summary every summaryMinutes', async function () {
    const llm = { complete: async (sys, user) => 'Overall: normal.' }
    const { mon, human, records, tick } = makeMon(llm)
    state.rejected = 0; state.active = 1; state.depth = 0
    for (let i = 0; i < 16; i++) { await mon.pollAll(); tick() }
    await mon.drain()
    const s = human.filter((h) => h.tag === 'STATUS')
    assert.lengthOf(s, 1)
    assert.include(s[0].text, 'Overall: normal.')
    assert.include(s[0].text, 'web v2.0.0 1w | heavy 0/3 q 0/6')
    assert.isOk(records.find((r) => r.type === 'summary_input'))
  })

  it('reports an unreachable instance as critical', async function () {
    const { mon, human } = makeMon(null)
    mon.cfg.instances = [{ name: 'gone', url: 'http://127.0.0.1:1' }]
    await mon.pollAll()
    assert.include(human.map((h) => h.tag), 'CRITICAL')
  })
})
