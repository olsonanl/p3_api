# api-monitor: an LLM-written status log for the Data API

`scripts/api-monitor.js` watches running Data API instances and writes a log for people
to read: a status summary every 15 minutes, and a short account whenever an admission
pool overloads and when it recovers. It's standalone: Node 18+ and no npm dependencies.

```bash
node scripts/api-monitor.js --config monitor.json            # run forever
node scripts/api-monitor.js --config monitor.json --once     # one poll + summary, then exit
node scripts/api-monitor.js --config monitor.json --no-llm   # template text only
```

Start from `scripts/api-monitor.sample.json`.

## The code decides, the model only writes

Every poll (default 60 s) reads each instance's `/stats` (sampled across pm2 workers,
with the same code as `scripts/admission-ganglia.js`), `/health` and `/version`.
**Detection is deterministic and lives in the script**, never in the model:

| event | when | severity |
|---|---|---|
| `overload_start` | a pool has ≥ `rejectionsPerMin` 429s/min, **or** queue ≥ `depthFraction` of capacity, **or** every slot busy with a queue for `saturatedPolls` polls | warning |
| `overload_end` | `clearPolls` consecutive polls with none of the above | info |
| `instance_down` / `instance_up` | `/health` not 200, or `/stats` unreachable | critical / info |
| `deploy` | `/version` commit or version changed | info |
| `workers_restarted` | a complete new set of worker pids | warning |
| `sockets_queued` | requests waiting for a Solr socket (admission pool larger than socket pool) | warning |

The model is used for two things only: the periodic **status summary**, and a 2–4
sentence **account of each overload** at start and end. **If the endpoint fails, a
template line is written instead**, so an event is never lost because the model was down.
Event narratives are rate-limited per instance and pool (`minEventGapMinutes`).

## Output

- **Human log**: `output.logFile` and stdout. Lines are tagged `[STATUS]`,
  `[OVERLOAD START]`, `[OVERLOAD END]`, `[CRITICAL]`, `[WARNING]` or `[INFO]`.
  Multi-line entries are indented. `tail -f` it.
- **JSONL**: `output.jsonlFile`. One `type: "poll"` record per instance per poll, one
  `type: "event"` record per event (`event` names the kind), plus `summary_input` (exactly
  what the model was shown) and `summary`. **Email alerting will read this stream**:
  filter `type == "event"` by `severity`.

Sample:

```
2026-12-18T17:55:58Z [STATUS] Normal across all instances.
    p3-api shows moderate heavy-pool usage at 7 of 9 slots, with no queueing, rejections, or active overload; all other instances quiet.
    p3-api v2.0.0 3w | heavy 7/9 q 0/18 | interactive 6/60 q 0/60
    ...
```

The last lines of every summary are the raw per-instance numbers, written by the script,
so the model's prose can always be checked against them.

## Evidence: event against baseline, across instances (optional, recommended)

Give instances an `accessLog` glob and, at each overload start and end, the monitor reads
the tail of **every** instance's logs (at most `logs.maxBytesPerFile` per file). It compares
an **event window** with a **baseline window**, the `baselineMinutes` (60) before it:

- **Event window at start:** the last `windowMinutes` (10).
- **Event window at end:** the whole overload, capped at `maxEventMinutes` (60).

Per instance, for both windows:

| field | meaning |
|---|---|
| `reqPerMin`, `status429PerMin`, `admissionRejectedPerMin` | traffic and shedding |
| `queryMsP50`/`P90` | time from admission until the response starts formatting, i.e. mostly Solr; excludes queue wait |
| `solrConcurrency` | sum of query time per minute / 60 s: average queries in flight at Solr from this instance |
| `networks[]` | busiest client networks plus any that grew 3x or more: rate and share in both windows, `distinctAddresses` (a count), `reqPerAddress`, top request types |
| `requestTypes[]` | path plus first operator, rate in both windows |

plus `solrLoadByInstance`, ranking instances by the Solr load they carry now and before.
That's the comparison that diagnosed 2026-12-18 by hand:
- **The crawler:** many addresses with few requests each, from three networks.
- **Solr slowing:** query time up with traffic.
- **Whose load:** which instance's traffic was loading Solr.

The model is told to reason from the comparison. A network matters only if its rate or share
rose. Rising query time without rising traffic points at another instance's Solr load.
Anything needing outside knowledge (who owns a network) must be labelled "possibly" or "to
check". A deterministic digest of the same evidence is printed under the model's text, so the
prose can always be checked.

**Measured against this morning's logs** (09:37–09:55 CST against the hour before; built on
elm in 3.8 s, 6 KB, no addresses or user names), the model wrote, in 8.7 s:

> The interactive pool on p3-api-web is saturated at 60/60 slots with 50/60 queued,
> rejecting 2,955 requests per minute ... request volume rose from 744.6 to 3,101.6 req/min,
> driven by three networks (66.166.0.0/16, 67.102.0.0/16, 66.167.0.0/16) whose rates roughly
> quadrupled and which display crawler signatures of thousands of distinct addresses at about
> 5 requests each, concentrated on /genome_feature/ queries; query time on the instance rose
> from 438 ms to 3,088 ms p50. Solr concurrency from p3-api-web itself jumped from 11.4 to
> 67.5, far exceeding p3-api's modest rise to 16 ...

Note the crawler's **share** barely moved (37% to 41%; it was already there in the baseline).
Its **rate** quadrupled. Both are in the evidence for that reason.

Reading the logs is synchronous and took about 4 s on elm for three instances. It happens only at
overload start and end, and narratives are rate-limited.

## Bursts shorter than a minute

**The pool gauges are single readings taken once a minute, summed across workers, while
rejections count the whole minute.** A burst that fills a worker and drains within seconds
therefore shows up as rejections next to an apparently idle pool. On 2026-12-18 at 19:45
the poll read `interactive 0/60 q 0/60 rej 39/min`, and the first version of the monitor told
the model nothing about this, so its account said the pool was idle and averaged the
culprit to "28 requests per minute".

The evidence now carries the sub-minute structure from the logs (`event.burst`):

| field | meaning |
|---|---|
| `peakSecond` | busiest single second: requests, top network and request type, statuses |
| `rejectionBursts[]` | seconds with the most admission rejections: reasons, how many workers were rejecting, how many were **completely full** (from the `active=x/x depth=y/y` in each rejection line) |
| `rejectionsInTop3SecondsPct` | near 100 = bursts, low = sustained shedding |
| `networks[].peakRequestsInOneSecond` | bursty clients, which a per-minute average hides |

The prompt says gauges are snapshots, that pools are per worker, and to describe a burst as
a burst. Requests for `/stats`, `/health` and `/version` (monitoring itself) are left out of
the evidence; before that they were 28% of p3-api-web's logged traffic.

Rebuilt from the real logs for that 19:45 event, the model wrote:

> ... a peak second at 19:45:27Z where 278 requests from a single network filled all slots and
> queues on two workers (active 20/20, depth 20/20); the current idle reading (0 slots, 0
> queued) reflects a burst that drained between samples. The driver is a sudden burst from
> 192.207.0.0/16 (registered to J. Craig Venter Institute) and 130.132.0.0/16 (Yale
> University) ... concentrated on /taxonomy/ eq( requests ... this is client-driven, not a Solr
> bottleneck.

Yale's own burst (261 in one second, same pattern, a minute earlier) is in the evidence too.
Two institutions producing the same burst within a minute points to a website page that
fires one taxonomy lookup per taxon name in parallel. The fix belongs on the website (batch
the lookups); a deeper `interactiveMaxQueue` would also absorb bursts of cheap requests like
these.

## Who owns the networks (`whois`)

For the notable networks in an overload (at least 5% of traffic, or 3x growth), the monitor
looks up the network's **busiest /24** (IPv6: /48), never a client address:

- **RDAP** (`whois.rdapUrl`, default the `rdap.org` bootstrap, which redirects to the right
  registry): the registrant, network name and allocated range. That's who *holds* the block.
- **Team Cymru** (`whois.cymru`, `whois.cymru.com:43`): the AS number and name. That's whose
  network *announces* the block, and what a Cloudflare ASN rule matches.

Both matter because they differ. On 2026-12-18:

| network | holder (RDAP) | announced by (BGP) |
|---|---|---|
| 66.166/16, 67.102/16, 66.167/16 (the website crawler) | IPNetZone (`GTT-CUSTOMER`, `BRIGHT-GTT`) | AS22773 Cox Communications |
| 160.79.104.0/21 (`research-script` on p3-api) | Anthropic, PBC | AS396982 Google Cloud |
| 140.221/16 | Argonne National Laboratory | AS683 Argonne |

Answers are cached for `ttlDays` (30) in `whois.cacheFile`, and failures for an hour. At most
`maxLookupsPerEvent` (8) new lookups happen per event. Private and loopback networks are never
sent out. Lookups ran in 3.7 s for six networks, from elm and from off-site. Set
`whois.enabled: false` to keep subnets off outside services entirely.

The model may state registry facts plainly. Inferences such as "residential proxy" must be
labelled "possibly". **Blocking an ASN like Cox's would also hit that ISP's real
customers**: the registry data tells you where to look, not what to block.

## What the model is sent

Nothing that identifies a person. Client addresses are reduced to /16 (IPv4) or /32
(IPv6) networks, plus each notable network's busiest /24 or /48 (the subnet looked up in the
registries). User names are never read. URLs are reduced to the path plus the
first RQL operator (`/genome_feature/ eq(`), and numeric path segments become `<id>`.
Tokens are never read from logs. `summary_input` in the JSONL is the exact payload.

## LLM endpoint

| key | meaning |
|---|---|
| `llm.style` | `anthropic` (POST `{baseUrl}/v1/messages`) or `openai` (POST `{baseUrl}/v1/chat/completions`) |
| `llm.baseUrl`, `llm.model` | endpoint and model, e.g. the ALCF inference service |
| `llm.apiKeyCommand` | argv array; prints a token on stdout. Run again every `tokenTtlSeconds` (600) and on a 401 |
| `llm.apiKeyEnv` | alternatively, an env var holding the token |
| `llm.thinking` | Anthropic style only, default `disabled` |
| `llm.extraBody` | object merged into every request body |
| `llm.maxTokens`, `llm.timeoutMs` | 4000, 90 s |

The token is sent as both `Authorization: Bearer` and `x-api-key`.

**Reasoning models need `thinking: "disabled"`.** `mistral-large-4-nvfp4` on ALCF otherwise
spent a 2000-token budget entirely on thinking and returned no text
(`stop_reason: max_tokens`). With thinking disabled it answers in about 1 s. Measured
2026-12-18.

**The model reads field names literally.** An early version sent `queue: 18` meaning
capacity, and the model reported "full queues" on an idle pool. The payload now says
`queueCapacity`/`queued` and `totalSlots`/`slotsInUse`, and the system prompt spells out
which are limits and which are load. Keep that distinction in any field you add.

## Running it on elm

Run it on the API host, against the local ports. Through the public URLs, nginx pools
connections, so `/stats` sampling may not reach every worker, and the access logs aren't
readable. Under pm2:

```bash
pm2 start scripts/api-monitor.js --name api-monitor -- --config /disks/p3/api-monitor.json
```

It is read-only: GETs to `/health`, `/version` and `/stats` (outside admission control,
so it cannot perturb what it measures), plus reads of the log tails.
`alcf-tokens` (or whatever `apiKeyCommand` names) must be installed and authenticated on
that host.

## Not yet

- Email alerts on `critical` events (the JSONL already carries `severity`).
- Solr-side health (node load, query latency from Solr's own metrics).
- A canary query per instance, to catch "up but slow" without any admission pressure.
- An investigation loop: read-only tools the model can call for follow-up questions (Option B
  in the design discussion). Worth trying once the evidence above shows what matters.

Tests: `tests/test-util/test.apiMonitor.spec.js` (offline; stub API server and stub LLM).
