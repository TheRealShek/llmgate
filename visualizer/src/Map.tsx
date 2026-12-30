import { useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { ReactFlow, ViewportPortal, type Node, type Viewport } from '@xyflow/react'
import { gsap } from 'gsap'
import { Icon, Storage, Server } from './Art'
import type { Step } from './events'

const width = 1800,
  height = 770
const budgetPath = 'V198Q1382 184 1368 184H829Q817 184 817 172V154'
const paths = {
  request: 'M280 410H397',
  lookup: 'M480 335V294Q480 282 468 282H359Q347 282 347 270V181Q347 169 359 169H480V154',
  rate: 'M563 410H623',
  credit: 'M708 335V154',
  attempt: 'M793 410H853',
  health: 'M942 335V188Q942 176 954 176H1110V154',
  log: 'M1000 700H338Q313 700 313 675V113Q313 91 335 91H360',
  budget: 'M1382 306' + budgetPath,
  settle: 'M1000 700H1073Q1086 700 1086 687V213Q1086 199 1072 199H849Q837 199 837 187V154',
}
const branch = (i: number) => {
  const y = i ? 514 : 306
  return {
    select:
      'M1031 410H1048Q1066 410 1066 ' +
      (i ? 428 : 392) +
      'V' +
      (i ? 496 : 324) +
      'Q1066 ' +
      y +
      ' 1084 ' +
      y +
      'H1120',
    generate: 'M1348 ' + y + 'H1494',
    reply:
      'M1494 ' +
      (y + 43) +
      'H1465Q1445 ' +
      (y + 43) +
      ' 1445 ' +
      (y + 63) +
      'V680Q1445 700 1425 700H167Q147 700 147 680V561',
    count: 'M1494 ' + y + 'H1382',
  }
}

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
  const wire = useRef<SVGPathElement>(null)
  const dot = useRef<SVGGElement>(null)
  useLayoutEffect(() => {
    const line = wire.current!,
      packet = dot.current!
    const length = line.getTotalLength()
    const pos = { t: running ? 0 : 0.54 }
    function move() {
      const point = line.getPointAtLength((reverse ? 1 - pos.t : pos.t) * length)
      packet.setAttribute('transform', 'translate(' + point.x + ' ' + point.y + ')')
    }
    move()
    if (!running || matchMedia('(prefers-reduced-motion: reduce)').matches) return
    const tween = gsap.to(pos, {
      t: 1,
      duration: 0.78 / speed,
      ease: 'power1.inOut',
      repeat: -1,
      onUpdate: move,
    })
    return () => {
      tween.kill()
    }
  }, [path, running, reverse, speed])

  return (
    <g stroke={color}>
      <path d={path} ref={wire} strokeWidth="3.5" />
      <g ref={dot}>
        <circle r="15" fill={color} opacity=".18" />
        <circle r="8" fill={color} stroke="white" strokeWidth="3" />
      </g>
    </g>
  )
}

type View = { content: ReactNode }
const nodeTypes = { part: ({ data }: { data: View }) => <>{data.content}</> }

export function Map({
  steps,
  running,
  speed,
  live,
  client,
  inspect,
}: {
  steps: Step[]
  running: boolean
  speed: number
  live: boolean
  client: ReactNode
  inspect: (stage: string) => void
}) {
  const frame = useRef<HTMLDivElement>(null)
  const [viewport, setViewport] = useState<Viewport>({ x: 0, y: 0, zoom: 1 })
  function fit() {
    const { clientWidth: w, clientHeight: h } = frame.current!
    const zoom = Math.min(w / width, h / height)
    setViewport({ zoom, x: (w - width * zoom) / 2, y: (h - height * zoom) / 2 })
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
  const selected = here('select')?.backend
  const candidates = attempt.filter((e) => e.stage === 'candidate')
  const names = live
    ? [...new Set(steps.filter((e) => e.stage === 'candidate').map((e) => e.backend!))]
    : ['GPU', 'CPU']
  const visible = names.slice(0, 2)
  if (selected && !visible.includes(selected)) visible[1] = selected
  const active = visible.indexOf(selected ?? '')
  const reply = ['first', 'text', 'result', 'end', 'error'].includes(stage)
  const storage = [
    'lookup',
    'auth',
    'credit',
    'rate',
    'budget',
    'reserve',
    'denied',
    'log',
    'settle',
  ].includes(stage)
  const bad = ['error', 'denied', 'count_error', 'log_error', 'settle_error'].includes(stage)
  const color = bad ? '#cd3945' : reply ? '#008876' : storage ? '#5268cd' : '#e75721'
  const part = branch(active)
  const wire: Record<string, string> = {
    ...paths,
    auth: last('cache') ? '' : paths.lookup,
    select: part.select,
    wait: part.select,
    template: part.generate,
    tokenize: part.generate,
    generate: part.generate,
    slot: part.select,
    count_error: part.generate,
    budget: part.count + budgetPath,
    reserve: 'M1382 ' + (active === 1 ? 514 : 306) + budgetPath,
    denied: 'M1382 ' + (active === 1 ? 514 : 306) + budgetPath,
    first: part.reply,
    text: part.reply,
    result: part.reply,
  }
  const nodes: Node<View>[] = []
  function add(id: string, x: number, y: number, w: number, content: ReactNode) {
    nodes.push({
      id,
      position: { x, y },
      type: 'part',
      style: { width: w, pointerEvents: 'all' },
      data: { content },
    })
  }
  function box(id: string, x: number, y: number, w: number, stages: string[], content: ReactNode) {
    const on =
      stages.includes(stage) &&
      (stage !== 'candidate' ||
        id === 'router' ||
        id === 'queue' + visible.indexOf(current?.backend ?? ''))
    add(
      id,
      x,
      y,
      w,
      <button
        className={'unit ' + id + (on ? ' on' : '')}
        style={on ? { borderColor: color, boxShadow: '0 0 0 5px ' + color + '1b' } : {}}
        onClick={() =>
          inspect(on ? stage : (steps.findLast((s) => stages.includes(s.stage))?.stage ?? stages[0]))
        }
      >
        {content}
      </button>,
    )
  }

  add(
    'gateway',
    381,
    239,
    460,
    <div className="gateway">
      <span>G</span> Go gateway{' '}
      <small>{last('attempt') ? 'Attempt ' + last('attempt')?.value : ''}</small>
    </div>,
  )
  add(
    'route',
    393,
    550,
    620,
    <div className="endpoint">
      <b>POST</b> /v1/chat/completions
    </div>,
  )
  add(
    'return',
    578,
    679,
    330,
    <div className="return">
      ← &nbsp;{' '}
      {here('result')?.detail === 'completed'
        ? 'Reply delivered'
        : here('first')
          ? 'Streaming'
          : 'Response'}{' '}
      {here('budget') && ' · ' + here('budget')?.value + ' in'}
    </div>,
  )
  add('client', 12, 259, 268, client)
  box(
    'storage',
    360,
    28,
    240,
    ['lookup', 'log', 'log_error'],
    <>
      <Storage />
      <div>
        <strong>Postgres</strong>
        <small>{last('log') ? 'Usage saved' : last('lookup') ? 'Key lookup' : 'Keys & usage'}</small>
      </div>
    </>,
  )
  const reserve = here('reserve'),
    settled = here('settle')
  if (reserve) {
    const total = Number(reserve.value) + Number(reserve.extra)
    const charge = settled?.value ?? total
    add(
      'meter',
      735,
      536,
      304,
      <div className="meter">
        <small>
          {charge} / {total} tokens · {settled ? 'charged' : 'held'}
        </small>
        <div>
          <i style={{ width: Math.min(100, (charge / total) * 100) + '%' }} />
        </div>
      </div>,
    )
  }
  box(
    'redis',
    637,
    28,
    296,
    ['rate', 'credit', 'budget', 'reserve', 'denied', 'settle', 'settle_error'],
    <>
      <Storage redis />
      <div>
        <strong>Redis</strong>
        <small>
          {settled
            ? settled.value + ' charged'
            : here('denied')
              ? 'Quota exceeded'
              : reserve
                ? Number(reserve.value) + Number(reserve.extra) + ' reserved'
                : last('credit')
                  ? '−1 request'
                  : 'Credits & tokens'}
        </small>
      </div>
    </>,
  )
  add(
    'health',
    996,
    28,
    253,
    <div className="unit health">
      <svg width="81" height="50" viewBox="0 0 81 50">
        <path
          d="M1 27h17l8-14 10 30L47 4l9 23h24"
          fill="none"
          stroke="#169381"
          strokeWidth="3"
          strokeLinejoin="round"
        />
      </svg>
      <div>
        <strong>Health</strong>
        <small>Probes & circuits</small>
      </div>
    </div>,
  )
  box(
    'auth',
    397,
    335,
    166,
    ['request', 'cache', 'auth'],
    <>
      <Icon name="key" size={32} />
      <strong>API key</strong>
      <small>{last('cache') ? 'Cache hit' : last('auth') ? 'Verified' : 'Authenticate'}</small>
    </>,
  )
  box(
    'limits',
    623,
    335,
    170,
    ['rate', 'credit', 'attempt'],
    <>
      <Icon name="shield" size={34} />
      <strong>Admission</strong>
      <small>{last('attempt') ? 'Chat valid' : last('credit') ? 'Credit spent' : 'Rate & format'}</small>
    </>,
  )
  box(
    'router',
    853,
    335,
    178,
    ['candidate', 'select'],
    <>
      <Icon name="router" size={32} />
      <strong>Router</strong>
      <small>{selected || 'Least loaded'}</small>
    </>,
  )
  for (let i = 0; i < visible.length; i++) {
    const y = i ? 514 : 306,
      name = visible[i],
      chosen = active === i
    const c = candidates.find((s) => s.backend === name)
    const failed = c?.detail || (chosen && here('count_error') ? 'unavailable' : '')
    const slot = chosen && here('slot') && !here('release')
    const wait = chosen && here('wait') && !here('slot') && !here('release')
    const assigned = c?.value ?? (live ? undefined : i + 1)
    const waiting = wait ? Number(here('wait')?.value) : !live && i && !(chosen && here('slot')) ? 1 : 0
    const status =
      failed ||
      (slot
        ? 'Your slot'
        : wait
          ? '#' + waiting
          : chosen && here('release')
            ? 'Released'
            : assigned === undefined
              ? '—'
              : assigned + ' assigned')
    const working = slot && here('generate') && !here('result')
    box(
      'queue' + i,
      1120,
      y - 64,
      228,
      chosen ? ['select', 'wait', 'slot', 'release'] : ['candidate'],
      <>
        <div className="line">
          <strong>Queue {i ? 'B' : 'A'}</strong>
          <small>{status}</small>
        </div>
        <div className="slots">
          {live && !wait && <small>{assigned === undefined ? '—' : assigned + ' at pick'}</small>}
          {Array.from(
            { length: live && !wait ? 0 : Math.min(8, (chosen && here('wait')?.extra) || 4) },
            (_, j) => (
              <i
                key={j}
                className={wait && j === waiting - 1 ? 'mine' : j < waiting ? 'occupied' : ''}
              />
            ),
          )}
          <Icon name="arrow" size={16} />
          <b
            className={
              slot
                ? 'mine'
                : (wait || !live) && !failed && !(chosen && here('release'))
                  ? 'occupied'
                  : ''
            }
          />
        </div>
      </>,
    )
    box(
      'host' + i,
      1494,
      y - 92,
      290,
      chosen ? ['template', 'tokenize', 'count_error', 'generate', 'first', 'text', 'result'] : [],
      <>
        <div className="line">
          <strong>{name || (names.length ? '—' : 'Server ' + (i ? 'B' : 'A'))}</strong>
          <small className={failed ? 'danger' : ''}>
            {failed ||
              (working ? 'Generating' : slot ? 'Active' : live ? (c ? 'Eligible' : '') : 'Online')}
          </small>
        </div>
        <Server busy={!!working} failed={!!failed} />
        <small>
          {slot && !here('generate') && here('tokenize')
            ? '/tokenize'
            : slot && !here('generate') && here('template')
              ? '/apply-template'
              : 'llama.cpp'}
        </small>
      </>,
    )
  }

  return (
    <div ref={frame} className="map">
      <ReactFlow
        nodes={nodes}
        nodeTypes={nodeTypes}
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
              x="348"
              y="212"
              width="1060"
              height="408"
              rx="30"
              fill="#ecf0f5"
              fillOpacity=".91"
              stroke="#b8c4d0"
              strokeWidth="1.5"
              strokeDasharray="7 5"
            />
            <g stroke="#a6b3c2" strokeWidth="2.2">
              {Object.entries(paths).map(([key, d]) => (
                <path
                  key={key}
                  d={d}
                  strokeDasharray={['health', 'log', 'settle'].includes(key) ? '6 6' : undefined}
                />
              ))}
              {visible.map((_, i) => (
                <g key={i}>
                  <path d={branch(i).select} />
                  <path d={branch(i).generate} />
                  <path stroke="#69a99f" d={branch(i).reply} />
                </g>
              ))}
            </g>
            {wire[stage] && (
              <Packet
                path={wire[stage]}
                color={color}
                running={running}
                speed={speed}
                reverse={['auth', 'reserve', 'denied', 'count_error'].includes(stage)}
              />
            )}
            <g fill="#8795a9">
              {[374, 604, 832].map((x) => (
                <path key={x} d={'M' + x + ' 403l10 7-10 7z'} />
              ))}
              {visible.map((_, i) => (
                <path key={i} d={i ? 'M1468 507l10 7-10 7z' : 'M1468 299l10 7-10 7z'} />
              ))}
            </g>
            <path d="M142 592l5-10 5 10z M430 693l-12 7 12 7z M1310 693l-12 7 12 7z" fill="#008876" />
          </svg>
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
  )
}
