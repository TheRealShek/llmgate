import { useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { ReactFlow, ViewportPortal, type Viewport } from '@xyflow/react'
import { gsap } from 'gsap'
import { Icon } from './Art'
import { describe, duration, type Step } from './events'

const width = 1800,
  height = 820
const replyLane = 'V744H160V632'
const paths = {
  request: 'M160 354V300H411V434H450',
  lookup: 'M535 365V155',
  rate: 'M620 434H680',
  credit: 'M757 365V155',
  attempt: 'M842 434H910',
  health: 'M995 155V365',
  budget: 'M871 568V180H811V155',
  log: 'M599 568V532H650V180H590V155',
  reply: 'M1768 744H160V632',
}
function branch(i: number) {
  const y = i ? 550 : 318
  return {
    select: 'M1080 434H1115V' + y + 'H1150',
    generate: 'M1366 ' + y + 'H1490',
    count: i ? 'M1570 622V676H894V648' : 'M1526 390V436H1452V676H894V648',
    reply: 'M1730 ' + y + 'H1768' + replyLane,
  }
}

type Inspection = { title: string; input: string; decision: string; output: string }

function Packet({
  path,
  color,
  running,
  reverse,
  speed,
}: {
  path: string
  color: string
  running: boolean
  reverse: boolean
  speed: number
}) {
  const pulses = useRef<SVGGElement>(null)
  useLayoutEffect(() => {
    const target = pulses.current!
    if (!running || matchMedia('(prefers-reduced-motion: reduce)').matches) return
    const tween = gsap.to(target.children, {
      strokeDashoffset: reverse ? '+=100' : '-=100',
      duration: 1.25 / speed,
      ease: 'none',
      repeat: -1,
    })
    return () => {
      tween.revert()
    }
  }, [running, reverse, speed, path])

  return (
    <g stroke={color} strokeLinecap="butt">
      <path d={path} stroke="#10151b" strokeWidth="10" />
      <path d={path} strokeWidth="4" opacity=".38" />
      <g ref={pulses} strokeDasharray="9 91">
        {[0, 1, 2, 3, 4, 5].map((i) => (
          <path
            key={i}
            pathLength="300"
            d={path}
            strokeWidth={2 + i * 0.85}
            opacity={(i + 1) / 6}
            strokeDashoffset={reverse ? i * 8 - 50 : -8 - i * 8}
          />
        ))}
      </g>
    </g>
  )
}

export function Map({
  steps,
  running,
  speed,
  live,
  client,
  stream,
  inspected,
  onInspect,
}: {
  steps: Step[]
  running: boolean
  speed: number
  live: boolean
  client: ReactNode
  stream: boolean
  inspected: string
  onInspect: (id: string) => void
}) {
  const inspections: Record<string, Inspection> = {}
  const frame = useRef<HTMLDivElement>(null)
  const [viewport, setViewport] = useState<Viewport>({ x: 0, y: 0, zoom: 1 })
  function fit() {
    const { clientWidth: w, clientHeight: h } = frame.current!
    const zoom = Math.min(w / width, Math.max(140, h - (w < 900 ? 194 : 166)) / height)
    setViewport({ zoom, x: (w - width * zoom) / 2, y: (h - height * zoom) / 2 - 10 })
  }
  useLayoutEffect(() => {
    const observer = new ResizeObserver(fit)
    observer.observe(frame.current!)
    return () => observer.disconnect()
  }, [])
  function zoomBy(factor: number) {
    const { clientWidth: w, clientHeight: h } = frame.current!
    const zoom = Math.min(2.5, Math.max(0.15, viewport.zoom * factor))
    setViewport({
      zoom,
      x: w / 2 + ((viewport.x - w / 2) * zoom) / viewport.zoom,
      y: h / 2 + ((viewport.y - h / 2) * zoom) / viewport.zoom,
    })
  }

  const last = (stage: string) => steps.findLast((s) => s.stage === stage)
  const current = steps.at(-1)
  const stage = current?.stage ?? ''
  const attempt = steps.slice(
    Math.max(
      0,
      steps.findLastIndex((s) => s.stage === 'attempt'),
    ),
  )
  const here = (stage: string) => attempt.findLast((s) => s.stage === stage)
  const selection = here('select')
  const selected = selection?.backend
  const prefix = last('prefix')
  const estimate = here('estimate')
  const prefill = here('prefill')
  const actual = here('prefill_actual')
  const shadow = here('shadow')
  const grant = here('slot')
  const report = here('reuse')
  const candidates = attempt.filter((e) => e.stage === 'candidate')
  const names = live
    ? [...new Set(steps.filter((e) => e.stage === 'candidate').map((e) => e.backend!))]
    : ['llama.cpp · A', 'llama.cpp · B']
  // Keep the first server in its lane during failover, even when it was the third candidate.
  const visible = names.slice(0, 2)
  const excluded = here('attempt')?.backend
  if (excluded && !visible.includes(excluded)) visible[1] = excluded
  if (selected && !visible.includes(selected)) visible[excluded === visible[1] ? 0 : 1] = selected
  const active = visible.indexOf(selected ?? '')
  const bad = ['error', 'denied', 'count_error', 'log_error', 'settle_error'].includes(stage)
  const retry = stage === 'attempt' && current?.value === 2
  const color = bad
    ? 'var(--red)'
    : retry
      ? 'var(--amber)'
      : ['text', 'first', 'candidate', 'result'].includes(stage)
        ? 'var(--green)'
        : ['credit', 'budget', 'reserve', 'settle'].includes(stage)
          ? 'var(--amber)'
          : ['lookup', 'auth', 'log'].includes(stage)
            ? 'var(--lilac)'
            : 'var(--cyan)'
  const part = branch(active)
  const wire: Record<string, string> = {
    ...paths,
    auth: last('cache') ? '' : paths.lookup,
    prefix: paths.attempt,
    estimate: part.select,
    candidate: paths.health,
    select: part.select,
    wait: part.select,
    slot: part.select,
    template: part.generate,
    tokenize: part.generate,
    generate: part.generate,
    count_error: part.generate,
    budget: part.count,
    reserve: paths.budget,
    denied: paths.budget,
    log_error: paths.log,
    settle_error: paths.budget,
    settle: paths.budget,
    first: part.reply,
    text: part.reply,
  }
  if (retry && excluded) wire.attempt = branch(visible.indexOf(excluded)).select
  // Fixed positions share the wire viewport, so rapid trace updates never wait for node measurement.
  const nodes: ReactNode[] = []
  function add(id: string, x: number, y: number, width: number, content: ReactNode) {
    nodes.push(
      <div key={id} className="part nopan" style={{ left: x, top: y, width }}>
        {content}
      </div>,
    )
  }
  function box(
    id: string,
    x: number,
    y: number,
    w: number,
    stages: string[],
    content: ReactNode,
    info: Inspection,
  ) {
    inspections[id] = info
    const on = stages.includes(stage)
    add(
      id,
      x,
      y,
      w,
      <button
        className={'unit ' + id + (on ? ' active' : '')}
        style={on ? { borderColor: color, color } : {}}
        aria-expanded={inspected === id}
        onClick={() => onInspect(inspected === id ? '' : id)}
      >
        {content}
      </button>,
    )
  }

  const reserve = here('reserve'),
    settled = here('settle'),
    budget = here('budget')
  const total = reserve ? Number(reserve.value) + Number(reserve.extra) : 0
  const charge = settled?.value ?? total
  const cache = last('cache'),
    lookup = last('lookup')
  const interrupted = stage === 'error' || stage === 'trace_error'
  const observing = !interrupted && !!here('generate') && !here('result')
  const logged = here('log_error')
    ? 'Write failed'
    : here('log')
      ? 'Usage saved'
      : observing
        ? 'No write yet'
        : lookup
          ? 'Key lookup'
          : cache
            ? 'Lookup skipped'
            : 'Keys & usage'
  const settlementLabel = settled?.detail === 'retained' ? ' retained' : ' charged'
  const cost = settled
    ? charge + settlementLabel
    : here('settle_error')
      ? 'Settlement failed'
      : here('denied')
        ? 'Quota denied'
        : reserve
          ? interrupted
            ? 'Unconfirmed'
            : total + ' held'
          : last('credit')
            ? '−1 request'
            : 'Credits & tokens'
  const route = here('attempt')
  const compare = candidates
    .map((c) => c.backend?.split(' · ').at(-1) + ': ' + (c.detail || c.value + ' assigned'))
    .join(' / ') || 'Waiting for candidates'
  const hashed = prefix?.detail === 'hashed'
  const policy = hashed ? 'Prefix affinity' : prefix ? 'Least loaded' : 'Compare load'
  const blocked = candidates
    .filter((c) => c.detail)
    .map((c) => c.backend + ' · ' + c.detail)
    .join(', ')
  const gate = last('auth')
    ? cache
      ? 'Cache hit'
      : 'Verified'
    : lookup
      ? 'Checking key'
      : 'Authenticate'
  const count = budget ? budget.value + ' in + ' + budget.extra + ' max' : 'Input + output'
  const accounting = here('result')?.detail
  const skipped = !!here('denied')
  const publicID = last('request')?.detail
  const response =
    stage === 'error'
      ? current?.detail === 'Stopped'
        ? 'Stopped'
        : 'Request failed'
      : stream
        ? 'SSE stream'
        : 'JSON response'
  add('client', 24, 354, 272, client)
  add('gateway', 1190, 798, 185, <div className="gateway">Go gateway</div>)
  if (route) add('attempt', 1148, 214, 180, <small className="attempt">Attempt {route.value}</small>)
  add(
    'endpoint',
    172,
    255,
    277,
    <div className="endpoint">
      <b>POST</b> /v1/chat/completions →
    </div>,
  )
  add(
    'return',
    403,
    696,
    250,
    <div className={'return' + (stage === 'error' ? ' danger' : '')}>← {response}</div>,
  )
  add(
    'cache-label',
    463,
    278,
    144,
    <div className="wire-label">
      {cache ? 'Cache hit' : last('auth') ? 'Limits cached' : 'Key cache'}
    </div>,
  )
  add('limit-label', 686, 278, 142, <div className="wire-label amber">Pass limits ↑</div>)
  box(
    'observer account',
    680,
    704,
    250,
    ['first', 'text', 'result'],
    <>
      <strong>{stream ? 'SSE' : 'JSON'} observer</strong>
      <small>{skipped ? 'Skipped' : accounting || (observing ? 'Observing' : 'In memory')}</small>
    </>,
    {
      title: stream ? 'SSE observer' : 'JSON observer',
      input: skipped
        ? 'No generation'
        : stream
          ? 'SSE data forwarded to the client'
          : 'JSON response forwarded to the client',
      decision: stream ? 'Track first data and usage in memory' : 'Read usage from the completed body',
      output: skipped ? 'Skipped before generation' : 'No database writes while forwarding',
    },
  )
  box(
    'infra',
    428,
    43,
    214,
    ['lookup', 'log', 'log_error'],
    <>
      <Icon name="db" size={29} />
      <div>
        <strong>
          <span>01</span>Postgres
        </strong>
        <small>{logged}</small>
      </div>
    </>,
    {
      title: 'Postgres',
      input: cache ? 'Cache hit · skip key lookup' : 'Key ID and limits → gateway cache',
      decision: 'Write usage once after slot release',
      output: observing ? 'No write during generation' : logged,
    },
  )
  box(
    'redis infra',
    664,
    43,
    214,
    ['credit', 'reserve', 'settle', 'settle_error', 'denied'],
    <>
      <Icon name="layers" size={29} />
      <div>
        <strong>
          <span>02</span>Redis
        </strong>
        <small>{cost}</small>
      </div>
    </>,
    {
      title: 'Redis',
      input: 'The gateway supplies the cached key ID, requests/min and daily token limit',
      decision: reserve
        ? total + ' tokens reserved'
        : 'Apply the limits in Redis, without reading Postgres',
      output: settled ? describe(settled) : cost,
    },
  )
  box(
    'health infra',
    900,
    43,
    230,
    ['candidate'],
    <>
      <Icon name="pulse" size={32} />
      <div>
        <strong>
          <span>03</span>Health
        </strong>
        <small>{blocked ? 'Filtered targets' : 'Probes & circuits'}</small>
      </div>
    </>,
    {
      title: 'Eligibility',
      input: 'Health probes + circuit state',
      decision: 'Skip unhealthy, excluded, open or full servers',
      output: blocked || (candidates.length ? candidates.length + ' eligible' : 'Checked at selection'),
    },
  )

  box(
    'auth',
    450,
    365,
    170,
    ['request', 'cache', 'auth'],
    <>
      <Icon name="key" size={29} />
      <strong>API key</strong>
      <small>{gate}</small>
    </>,
    {
      title: 'Authentication',
      input: 'Bearer key → hash',
      decision: cache
        ? 'Cache hit · skip Postgres'
        : lookup
          ? 'Cache miss · query Postgres'
          : 'Check cache, then Postgres on a miss',
      output: last('auth') ? 'Cache key ID and both limits' : 'Only active keys pass',
    },
  )
  box(
    'limits',
    680,
    365,
    162,
    ['rate', 'credit'],
    <>
      <Icon name="shield" size={30} />
      <strong>Admission</strong>
      <small>{route ? 'Chat valid' : last('credit') ? 'Credit spent' : 'Rate & format'}</small>
    </>,
    {
      title: 'Admission',
      input: last('credit') ? 'One Redis credit spent' : 'Spend one Redis credit first',
      decision: 'Then validate JSON, stream and output cap. Invalid chats still spend the credit.',
      output: route ? 'Valid chat · ' + (stream ? 'stream' : 'JSON') : 'Pass valid requests to routing',
    },
  )
  const routing: Inspection = {
    title: 'Backend selection',
    input: hashed
      ? 'Optional system message + first ' + prefix.value + ' user bytes. ' + compare
      : prefix ? 'No usable prefix. ' + compare : compare,
    decision: hashed
      ? 'Rank by hash. Prefer the winner if free or first in line. Predictions do not affect placement.'
      : 'Free slot → shortest queue → fewest assigned → rotate ties',
    output: selection
      ? describe(selection)
      : route?.backend
        ? 'Retry without ' + route.backend
        : 'Choose one eligible server',
  }
  if (shadow && selection) {
    const time = (us?: number) => us ? duration(us) : '?'
    routing.input = time(estimate?.value) + ' wait + ' + time(prefill?.value) + ' prefill = ' +
      time(shadow.value) + ' vs ' + time(shadow.extra) + ' on idle ' + shadow.backend
    routing.decision = shadow.detail === 'unknown'
      ? 'Insufficient history. Prefer the idle server.'
      : shadow.detail === 'budget'
        ? 'The forecast reaches the queue deadline.'
        : 'Wait only if the total is at least 20% below the idle estimate.'
    routing.output = describe(shadow) + '. Actual · ' + describe(selection)
  }
  box(
    'router',
    910,
    365,
    170,
    ['prefix', 'attempt', 'candidate', 'select', 'prefill', 'shadow'],
    <>
      <Icon name="router" size={30} />
      <strong>Router</strong>
      <small>{selected || policy}</small>
    </>,
    routing,
  )
  box(
    'account',
    450,
    568,
    170,
    ['log', 'log_error'],
    <>
      <strong>Usage</strong>
      <small>
        {here('log_error')
          ? 'Write failed'
          : here('log')
            ? 'Recorded'
            : observing
              ? 'In memory'
              : skipped
                ? 'Skipped'
                : accounting || 'Per attempt'}
      </small>
    </>,
    {
      title: 'Usage record',
      input: skipped
        ? 'No generation'
        : route?.value === 2
          ? 'Public ID unchanged · usage ID ' + (publicID ?? 'request_id') + ':attempt-2'
          : publicID
            ? 'Request ID · ' + publicID
            : 'Awaiting request ID',
      decision: skipped
        ? 'Quota denied before observation'
        : 'Finish attempt → free slot → one best-effort Postgres write',
      output: skipped
        ? 'No usage row'
        : here('log_error')
          ? 'Write failed · still settle Redis'
          : here('log')
            ? 'Row saved → settle Redis'
            : 'Settle Redis even if the write fails',
    },
  )
  box(
    'budget account',
    680,
    568,
    250,
    ['budget', 'reserve', 'denied', 'settle', 'settle_error'],
    <>
      <strong>Token budget</strong>
      <small>
        {here('settle_error') || (interrupted && reserve && !settled)
          ? cost
          : reserve
            ? charge + ' / ' + total + (settled ? settlementLabel : ' held')
            : count}
      </small>
      {reserve && (!interrupted || settled) && !here('settle_error') && (
        <div className="meter">
          <i style={{ width: Math.min(100, (charge / total) * 100) + '%' }} />
        </div>
      )}
    </>,
    {
      title: 'Token budget',
      input: count,
      decision: reserve
        ? reserve.extra + ' output tokens allowed'
        : 'Fit output to the remaining daily allowance',
      output: budget
        ? here('denied')
          ? 'No output available · stop'
          : reserve
            ? cost
            : 'Checking Redis'
        : 'Reserve before generation',
    },
  )

  function lastSource(name: string) {
    return steps.findLast((s) => s.backend === name)?.source ?? name
  }
  for (const [i, name] of visible.entries()) {
    const y = i ? 550 : 318,
      chosen = active === i,
      letter = name.split(' · ').at(-1)
    const metadata = 'GPU / CPU'
    const c = candidates.find((s) => s.backend === name)
    const prediction = c?.prediction
    const reuse = chosen ? report : undefined
    const cached = reuse?.detail === 'reported'
      ? reuse.value + '/' + (Number(reuse.value) + (reuse.extra ?? 0)) + ' cached'
      : reuse ? 'KV n/a' : undefined
    const failed =
      c?.detail || (name === excluded ? 'excluded' : chosen && here('count_error') ? 'unavailable' : '')
    const unknown = interrupted && chosen && !here('release')
    const slot = !unknown && chosen && here('slot') && !here('release')
    const wait = !unknown && chosen && here('wait') && !here('slot') && !here('release')
    const freed = chosen && here('release')
    const assigned = c?.value
    const waiting = wait
      ? Number(here('wait')?.value)
      : !live && !freed && !slot ? Math.max(0, (assigned ?? 0) - 1) : 0
    const status =
      failed ||
      (unknown && 'Unknown') ||
      (slot
        ? 'Yours'
        : wait
          ? '#' + waiting
          : freed
            ? 'Released'
            : assigned === undefined
              ? '—'
              : assigned + ' assigned')
    const working = slot && here('generate') && !here('result')
    const state =
      failed ||
      (unknown && 'Unknown') ||
      (working ? 'Generating' : slot ? 'Active' : live ? (c ? 'Eligible' : '') : 'Online')
    const op =
      slot && !here('generate') && !failed
        ? here('tokenize')
          ? '/tokenize'
          : here('template')
            ? '/apply-template'
            : 'Ready'
        : state
    box(
      'queue' + letter + ' queue',
      1150,
      y - 72,
      216,
      chosen ? ['select', 'estimate', 'wait', 'slot', 'release'] : [],
      <>
        <div className="line">
          <strong>Queue {letter}</strong>
          <small>{status}</small>
        </div>
        <div className="slots">
          <div>
            <small>Wait</small>
            <div className="cells">
              {live && !wait ? (
                <small>—</small>
              ) : (
                Array.from({ length: Math.min(6, (chosen && here('wait')?.extra) || 4) }, (_, j) => (
                  <i
                    key={j}
                    className={
                      wait && j === Math.min(5, waiting - 1) ? 'mine' : j < waiting ? 'occupied' : ''
                    }
                  />
                ))
              )}
            </div>
          </div>
          <Icon name="arrow" size={17} />
          <div>
            <small>Slot</small>
            <b className={slot ? 'mine' : (wait || (!live && assigned)) && !failed && !freed ? 'occupied' : ''} />
          </div>
        </div>
      </>,
      {
        title: 'Queue ' + letter,
        input: assigned === undefined ? 'Assigned requests' : assigned + ' assigned at selection',
        decision: chosen && estimate ? describe(estimate) : 'First in, first out → recheck eligibility',
        output: chosen && grant?.value != null ? status + ' · actual wait ' + duration(grant.value) : status,
      },
    )
    box(
      'host' + letter + ' host',
      1490,
      y - 72,
      240,
      chosen ? ['template', 'tokenize', 'count_error', 'generate', 'first', 'text', 'result', 'reuse', 'prefill_actual'] : [],
      <>
        <div className="line">
          <Icon name="cpu" size={26} />
          <strong>{name}</strong>
        </div>
        <div className="line">
          <small title={live ? lastSource(name) : metadata}>
            {cached ?? (prediction === 'unknown' ? 'KV ?' : prediction ? 'KV ' + prediction + '?' : metadata)}
          </small>
          <small className={failed ? 'danger' : unknown ? '' : 'ok'}>{op}</small>
        </div>
      </>,
      {
        title: name,
        input: chosen && prefill ? describe(prefill) : metadata + ' · chat messages',
        decision: prediction === 'unknown'
          ? 'KV reuse unknown. The slot is busy or has no recent usable prefix.'
          : prediction
            ? 'Predicted KV ' + prediction + ' against the last successful prefix on this slot.'
            : 'Apply template → tokenize → await quota',
        output:
          failed ||
          (reuse
            ? describe(reuse) + (actual ? '. ' + describe(actual) : '')
            : chosen && accounting ? accounting : working ? response : 'No engine report yet'),
      },
    )
  }

  const detail = inspections[inspected]
  // A retry can evict a server from the two visible lanes. Never retarget its inspector.
  const evicted = inspected !== '' && inspected !== 'trace' && !detail
  useLayoutEffect(() => {
    if (evicted) onInspect('')
  }, [evicted, onInspect])
  return (
    <>
      <div ref={frame} className="map">
        <ReactFlow
          viewport={viewport}
          onViewportChange={setViewport}
          minZoom={0.15}
          maxZoom={2.5}
          nodesDraggable={false}
          nodesConnectable={false}
          elementsSelectable={false}
          zoomOnDoubleClick={false}
          deleteKeyCode={null}
        >
          <ViewportPortal>
            <svg className="wires" width={width} height={height} fill="none">
              <rect
                x="365"
                y="200"
                width="1040"
                height="608"
                rx="3"
                fill="#10151b"
                stroke="#46515d"
                strokeWidth="1"
              />
              <path
                d="M351 200h28m-14-14v28M1391 200h28m-14-14v28M351 808h28m-14-14v28M1391 808h28m-14-14v28"
                stroke="#8290a0"
              />
              <g stroke="#657280" strokeWidth="1.2" strokeDasharray="4 5">
                <path d="M535 648V680H733V704" />
                <path d="M805 648V704" />
                <path d="M620 608H680" />
              </g>
              <g strokeWidth="1.6">
                {Object.entries(paths)
                  .filter(([id]) => id !== 'log' && id !== 'budget')
                  .map(([key, d]) => (
                    <path
                      key={key}
                      d={d}
                      stroke={
                        key === 'reply'
                          ? '#459b80'
                          : ['request', 'rate', 'attempt'].includes(key)
                            ? '#548cca'
                            : '#726795'
                      }
                      strokeDasharray={['health', 'lookup', 'credit'].includes(key) ? '6 6' : undefined}
                    />
                  ))}
                {visible.map((_, i) => (
                  <g key={i}>
                    <path d={branch(i).select} stroke="#548cca" />
                    <path d={branch(i).generate} stroke="#548cca" />
                    <path d={branch(i).reply} stroke="#459b80" />
                  </g>
                ))}
              </g>
              {wire[stage] && (
                <Packet
                  path={wire[stage]}
                  color={color}
                  running={running}
                  speed={speed}
                  reverse={retry || ['auth', 'denied', 'count_error'].includes(stage)}
                />
              )}
              <g fill="var(--cyan)">
                {[431, 661, 891].map((x) => (
                  <path key={x} d={'M' + x + ' 427l12 7-12 7z'} />
                ))}
                {visible.map((_, i) => (
                  <path key={i} d={i ? 'M1467 543l12 7-12 7z' : 'M1467 311l12 7-12 7z'} />
                ))}
              </g>
              <path
                d="M152 657l8-14 8 14z M384 736l-14 8 14 8z M972 736l-14 8 14 8z M1320 736l-14 8 14 8z"
                fill="var(--green)"
              />
            </svg>
            {nodes}
          </ViewportPortal>
        </ReactFlow>
        <div className="zoom">
          <button aria-label="Zoom out" onClick={() => zoomBy(0.8)}>
            <Icon name="minus" />
          </button>
          <button aria-label="Fit map" onClick={fit}>
            <Icon name="fit" />
          </button>
          <button aria-label="Zoom in" onClick={() => zoomBy(1.25)}>
            <Icon name="plus" />
          </button>
        </div>
      </div>
      {detail && (
        <aside className="inspector" aria-label="Component inspector">
          <div className="line">
            <strong>{detail.title}</strong>
            <button aria-label="Close inspector" onClick={() => onInspect('')}>
              <Icon name="close" />
            </button>
          </div>
          <dl>
            {[detail.input, detail.decision, detail.output].map((value, i) => (
              <div key={i}>
                <dt>{['Input', 'Check', 'Output'][i]}</dt>
                <dd>{value}</dd>
              </div>
            ))}
          </dl>
        </aside>
      )}
    </>
  )
}
