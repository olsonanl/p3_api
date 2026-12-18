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
})

// Synthetic logs shaped like 2026-12-18: a crawler rotating through addresses in a few /16s
// hits the website API, while one client on the public API loads Solr.
const T0 = Date.parse('2026-12-18T15:00:00Z')
const iso = (ms) => new Date(ms).toISOString()
function line (ms, ip, url, status, total, q, user = '<unauth>') {
  return `2026-12-18 09:00:00.000 -06:00: [${iso(ms)}] ${ip} GET ${url} ${status} ${total} [${q === null ? '-' : 'QUERY ' + q}] ms - 100 ${user} rid=grape-x`
}
function webLog () {
  const out = []
  for (let m = 0; m < 60; m++) { //  baseline hour: 20 req/min from ordinary networks, fast
    for (let k = 0; k < 20; k++) out.push(line(T0 + m * 60000 + k * 1000, `10.${k}.1.1`, '/genome/?eq(genome_id,1.2)', 200, 300, 350, k === 0 ? 'someone@patricbrc.org' : '<unauth>'))
  }
  let n = 0
  for (let m = 60; m < 70; m++) { //  event: 200 req/min from 66.166/16, each address used twice, slow
    for (let k = 0; k < 20; k++) out.push(line(T0 + m * 60000 + k * 1000, `10.${k}.1.1`, '/genome/?eq(genome_id,1.2)', 200, 3000, 3000))
    for (let k = 0; k < 200; k++) out.push(line(T0 + m * 60000 + k * 250, `66.166.${(n >> 8) & 255}.${n++ & 255}`, '/genome_feature/?eq(aa_sequence_md5,abc)', k % 2 ? 429 : 200, 3500, 3200))
  }
  out.push(`[${iso(T0 + 65 * 60000)}] [Admission] rejected category=interactive reason=wait_timeout pool=interactive waited=1000ms active=20/20 depth=20/20 rid=x`)
  return out.join('\n')
}
function apiLog () {
  const out = []
  for (let m = 0; m < 70; m++) {
    const heavy = m >= 60 //               the public-API client starts with the event
    for (let k = 0; k < (heavy ? 300 : 30); k++) out.push(line(T0 + m * 60000 + k * 100, heavy ? '160.79.106.7' : '20.1.1.1', '/genome_feature/', 200, 900, 800))
  }
  return out.join('\n')
}
const EV = { from: T0 + 60 * 60000, to: T0 + 70 * 60000 }
const BASE = { from: T0, to: T0 + 60 * 60000 }
const instances = [{ name: 'p3-api-web', accessLog: 'web' }, { name: 'p3-api', accessLog: 'api' }, { name: 'alpha' }]
const reader = (inst) => [inst.accessLog === 'web' ? webLog() : apiLog()]

describe('api-monitor: event-vs-baseline evidence', function () {
  const ev = M.buildEvidence(instances, EV, BASE, 1e9, reader)

  it('compares the event window with the baseline on the overloaded instance', function () {
    const w = ev.instances['p3-api-web']
    assert.equal(w.baseline.reqPerMin, 20)
    assert.equal(w.event.reqPerMin, 220)
    assert.equal(w.baseline.queryMsP50, 350)
    assert.isAtLeast(w.event.queryMsP50, 3000)
    assert.equal(w.event.status429PerMin, 100)
    assert.equal(w.event.admissionRejectedPerMin, 0.1)
  })

  it('names the new network with its share before and after, and counts its addresses', function () {
    const crawler = ev.instances['p3-api-web'].networks[0]
    assert.deepInclude(crawler, { network: '66.166.0.0/16', eventReqPerMin: 200, baselineReqPerMin: 0, eventSharePct: 91, baselineSharePct: 0, distinctAddresses: 2000, reqPerAddress: 1 })
    assert.deepEqual(crawler.topRequestTypes, ['/genome_feature/ eq('])
  })

  it('shows which instance carries the Solr load, now and before', function () {
    // The crawler's slow queries outweigh the public-API client here; both rose ~10x.
    assert.deepEqual(ev.solrLoadByInstance.map((x) => x.instance), ['p3-api-web', 'p3-api'])
    const api = ev.solrLoadByInstance[1]
    assert.equal(api.baselineSolrConcurrency, 0.4)
    assert.equal(api.eventSolrConcurrency, 4)
    assert.notProperty(ev.instances, 'alpha', 'an instance without a log is skipped')
  })

  it('carries no address, user name or query value', function () {
    const j = JSON.stringify(ev)
    assert.notMatch(j, /\b\d+\.\d+\.\d+\.\d+\b(?!\/)/, 'no full IPv4 address (networks carry a /prefix)')
    assert.notInclude(j, 'someone@patricbrc.org')
    assert.notInclude(j, 'abc')
    assert.notInclude(j, '_nets')
  })

  it('prints a deterministic digest', function () {
    const b = M.evidenceBrief('p3-api-web', ev.instances['p3-api-web'], ev)
    assert.include(b, 'evidence p3-api-web: 220 req/min (baseline 20)')
    assert.include(b, 'query p50 3')
    assert.include(b, '66.166.0.0/16 91% (was 0%, 2000 addrs)')
    assert.include(b, 'query p50 3200 ms (baseline 350 ms); 429s 100/min')
    assert.include(b, 'Solr queries in flight by instance: p3-api-web 6.3 (was 0.1), p3-api 4 (was 0.4)')
  })
})

describe('api-monitor: sub-minute bursts', function () {
  // Shaped like 2026-12-18 19:45:27: one browser fires ~280 taxonomy lookups in one second;
  // two workers fill (20 running + 20 queued) and the overflow is rejected. The once-a-minute
  // gauges never see it.
  const B = T0 + 65 * 60000 + 27000
  function workerText (w) {
    const out = []
    for (let m = 0; m < 70; m++) out.push(line(T0 + m * 60000 + 5000 + w, `10.9.${w}.1`, '/genome/?eq(genome_id,1)', 200, 50, 40))
    if (w < 2) {
      for (let k = 0; k < 139; k++) out.push(line(B + k * 3, '192.207.40.1', '/taxonomy/?eq(taxon_name,%22X%22)', k < 119 ? 304 : (k < 124 ? 200 : 429), 68, 66))
      for (let k = 0; k < 15 + w * 7; k++) out.push(`[${iso(B + 500 + k)}] [Admission] rejected category=interactive reason=queue_full pool=interactive waited=0ms active=20/20 depth=20/20 rid=x`)
    }
    return out.join('\n')
  }
  const ev = M.buildEvidence([{ name: 'p3-api-web', accessLog: 'x' }], EV, BASE, 1e9, () => [0, 1, 2].map(workerText))
  const w = ev.instances['p3-api-web']

  it('finds the peak second, who sent it and what it was', function () {
    assert.deepInclude(w.event.burst.peakSecond, { at: '2026-12-18T16:05:27Z', requests: 278, topNetwork: '192.207.0.0/16', topNetworkRequests: 278, topRequestType: '/taxonomy/ eq(' })
    assert.equal(w.event.burst.peakSecond.status['304'], 238)
  })

  it('groups rejections by second with each worker\'s state', function () {
    assert.deepEqual(w.event.burst.rejectionBursts[0], {
      at: '2026-12-18T16:05:27Z',
      rejected: 37,
      reasons: { 'interactive:queue_full': 37 },
      workersRejecting: 2,
      workersFull: 2,
      exampleWorkerState: 'active=20/20 depth=20/20'
    })
    assert.equal(w.event.burst.rejectionsInTop3SecondsPct, 100)
  })

  it('shows the per-network burst that a per-minute average hides', function () {
    const n = w.networks.find((x) => x.network === '192.207.0.0/16')
    assert.equal(n.peakRequestsInOneSecond, 278)
    assert.equal(n.eventReqPerMin, 27.8, 'the 10-minute average a reader would otherwise see')
  })

  it('prints the burst in the digest', function () {
    const b = M.evidenceBrief('p3-api-web', w, ev)
    assert.include(b, 'burst: 100% of rejections in 3 seconds; 37 at 16:05:27Z with 2 worker(s) full; peak 278 req in 1 s at 16:05:27Z (278 from 192.207.0.0/16, /taxonomy/ eq()')
  })

  it('tells the model that gauges are snapshots and averages hide bursts', function () {
    assert.include(M.SYSTEM_PROMPT, 'single readings taken once a minute')
    assert.include(M.SYSTEM_PROMPT, 'never describe such a pool as\nidle or empty')
    assert.include(M.SYSTEM_PROMPT, 'describe the burst, not the averages')
  })

  it('leaves monitoring requests out of the evidence', function () {
    const t = T0 + 65 * 60000
    const txt = [line(t, '127.0.0.1', '/stats', 200, 1, null), line(t, '::1', '/health', 200, 1, null), line(t, '127.0.0.1', '/version', 200, 1, null), line(t, '127.0.0.1', '/statsx', 200, 1, null)].join('\n')
    const recs = M.parseLogRecords([txt], T0, T0 + 70 * 60000)
    assert.deepEqual(recs.map((r) => r.shape), ['/statsx'])
  })

  it('reports sustained shedding as not bursty', function () {
    const rej = []
    for (let k = 0; k < 60; k++) rej.push({ t: T0 + k * 10000, worker: 0, rejected: 'interactive:wait_timeout', full: false })
    assert.isBelow(M.burstEvidence([], rej).rejectionsInTop3SecondsPct, 10)
  })
})

describe('api-monitor: network ownership', function () {
  // Shapes of real answers, 2026-12-18.
  const RDAP_ANTHROPIC = { name: 'AP-2440', startAddress: '160.79.104.0', endAddress: '160.79.111.255', entities: [{ roles: ['registrant'], vcardArray: ['vcard', [['version', {}, 'text', '4.0'], ['fn', {}, 'text', 'Anthropic, PBC']]] }] }
  const CYMRU_GCP = 'AS      | IP               | BGP Prefix          | CC | Registry | Allocated  | AS Name\n396982  | 160.79.106.0     | 160.79.106.0/24     | US | arin     | 2023-09-14 | GOOGLE-CLOUD-PLATFORM - Google LLC, US\n'

  it('reduces an address to its /24 or /48, never the address', function () {
    assert.equal(M.subnetOf('66.166.215.49'), '66.166.215.0/24')
    assert.equal(M.subnetOf('::ffff:67.102.45.13'), '67.102.45.0/24')
    assert.equal(M.subnetOf('2404:9dc0:cd01:12::3'), '2404:9dc0:cd01::/48')
    assert.isNull(M.subnetOf('127.0.0.1'))
  })

  it('parses RDAP (who holds the block) and Cymru (who announces it)', function () {
    assert.deepEqual(M.parseRdap(RDAP_ANTHROPIC), { registrant: 'Anthropic, PBC', netName: 'AP-2440', range: '160.79.104.0 - 160.79.111.255', country: null })
    assert.deepEqual(M.parseCymru(CYMRU_GCP), { asn: 396982, routedPrefix: '160.79.106.0/24', asCountry: 'US', asName: 'GOOGLE-CLOUD-PLATFORM - Google LLC, US' })
    assert.deepEqual(M.parseCymru('garbage'), {})
  })

  it('looks up the subnet base address, caches answers, and retries failures after an hour', async function () {
    let t = 0
    const calls = []
    let fail = true
    const wh = M.makeWhois({ ...M.DEFAULTS.whois }, {
      rdap: async (ip) => { calls.push('rdap ' + ip); if (fail) throw new Error('down'); return RDAP_ANTHROPIC },
      cymru: async (ip) => { calls.push('cymru ' + ip); if (fail) throw new Error('down'); return CYMRU_GCP },
      now: () => t
    })
    const bad = await wh.lookup('160.79.106.0/24')
    assert.include(bad.error, 'down')
    assert.deepEqual(calls, ['rdap 160.79.106.0', 'cymru 160.79.106.0'])
    await wh.lookup('160.79.106.0/24')
    assert.lengthOf(calls, 2, 'a failure is cached for an hour')
    fail = false
    t += 3600001
    const good = await wh.lookup('160.79.106.0/24')
    assert.equal(good.registrant, 'Anthropic, PBC')
    assert.equal(good.asn, 396982)
    t += 20 * 86400000
    await wh.lookup('160.79.106.0/24')
    assert.lengthOf(calls, 4, 'an answer is cached for ttlDays')
  })

  it('persists the cache to disk', async function () {
    const file = path.join(os.tmpdir(), `mon-whois-${process.pid}.json`)
    const stub = { rdap: async () => RDAP_ANTHROPIC, cymru: async () => CYMRU_GCP }
    await M.makeWhois({ ...M.DEFAULTS.whois, cacheFile: file }, stub).lookup('160.79.106.0/24')
    let n = 0
    const again = await M.makeWhois({ ...M.DEFAULTS.whois, cacheFile: file }, { rdap: async () => { n++ }, cymru: async () => { n++ } }).lookup('160.79.106.0/24')
    fs.unlinkSync(file)
    assert.equal(n, 0)
    assert.equal(again.registrant, 'Anthropic, PBC')
  })

  it('identifies only notable public networks, within the lookup budget', async function () {
    const ev = M.buildEvidence(instances, EV, BASE, 1e9, reader)
    const looked = []
    const wh = { lookup: async (sub) => { looked.push(sub); return { registrant: 'IPNetZone', netName: 'GTT-CUSTOMER', asn: 22773, asName: 'ASN-CXA-ALL-CCI-22773-RDC - Cox Communications, LLC, US' } } }
    await M.enrichOwners(ev, wh, 8)
    const crawler = ev.instances['p3-api-web'].networks[0]
    assert.match(crawler.busiestSubnet, /^66\.166\.\d+\.0\/24$/)
    assert.equal(crawler.owner.asn, 22773)
    assert.notInclude(looked.join(' '), '10.', 'private networks are never sent out')
    assert.sameMembers(looked.map((x) => x.split('.').slice(0, 2).join('.')), ['66.166', '160.79'])
    const b = M.evidenceBrief('p3-api-web', ev.instances['p3-api-web'], ev)
    assert.include(b, '66.166.0.0/16 91% (was 0%, 2000 addrs; IPNetZone via AS22773 Cox Communications)')
    ev.instances['p3-api-web'].networks[0].owner = undefined
    const lim = []
    await M.enrichOwners(ev, { lookup: async (s) => { lim.push(s); return {} } }, 1)
    assert.lengthOf(lim, 1, 'maxLookupsPerEvent is honoured')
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

  it('reads the access log at overload start and gives the model the evidence', async function () {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mon-ev-'))
    const file = path.join(dir, 'web.out-1.log')
    fs.writeFileSync(file, webLog())
    const prompts = []
    const llm = { complete: async (sys, user) => { prompts.push(user); return 'Model account.' } }
    const { mon, human } = makeMon(llm)
    mon.cfg.instances[0].accessLog = path.join(dir, 'web.out-*.log')
    let t = EV.to - 60000
    mon.now = () => t
    state.rejected = 0; state.active = 0; state.depth = 0
    await mon.pollAll(); t += 60000
    state.rejected = 40
    await mon.pollAll()
    await mon.drain()
    fs.rmSync(dir, { recursive: true })
    const start = human.find((h) => h.tag === 'OVERLOAD START')
    assert.include(start.text, 'Model account.')
    assert.include(start.text, 'evidence web: 220 req/min (baseline 20)', 'the digest follows the prose so it can be checked')
    const evPrompt = prompts.find((p) => p.includes('"phase":"start"'))
    assert.include(evPrompt, '"solrLoadByInstance"')
    assert.include(evPrompt, '"network":"66.166.0.0/16"')
    assert.notInclude(evPrompt, 'someone@patricbrc.org')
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
