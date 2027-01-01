import { useEffect, useRef, useState } from 'react'
import { createRoot } from 'react-dom/client'
import '@xyflow/react/dist/style.css'
import './style.css'
import { Icon } from './Art'
import { Map } from './Map'
import { scenarios, simulate, describe, labelInstances, type Step } from './events'
import { runLive } from './live'

function App() {
  const [scenario, setScenario] = useState(scenarios[0])
  const [stream, setStream] = useState(true)
  const [live, setLive] = useState(false)
  const [recording, setRecording] = useState(false)
  const [connection, setConnection] = useState({ key: '', token: '', model: 'glm-edge-4b-chat' })
  const [prompt, setPrompt] = useState('Hi, how are you?')
  const [trace, setTrace] = useState<Step[]>([])
  const [playing, setPlaying] = useState(false)
  const [index, setIndex] = useState(0)
  const [speed, setSpeed] = useState(1)
  const [drawer, setDrawer] = useState('')
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    if (!drawer) return
    function dismiss(event: KeyboardEvent) {
      if (event.key === 'Escape' && !event.defaultPrevented && !dialog.current?.open) setDrawer('')
    }
    window.addEventListener('keydown', dismiss)
    return () => window.removeEventListener('keydown', dismiss)
  }, [drawer])
  const request = useRef<AbortController | null>(null)
  const steps = live ? labelInstances(trace) : simulate(scenario, stream)
  const pos = recording ? steps.length - 1 : Math.min(index, steps.length - 1)
  const shown = steps.slice(0, pos + 1)
  const event = shown.at(-1)
  const traceRows = useRef<HTMLDivElement>(null)
  useEffect(() => {
    if (drawer === 'trace')
      traceRows.current?.querySelector('.focused')?.scrollIntoView({ block: 'nearest' })
  }, [drawer, pos])
  const example = steps.some((s) => s.stage === 'prefix')
    ? 'Warehouse manual… How many boxes in bin 35?'
    : 'Hi, how are you?'
  const fragments = steps.filter((s) => s.stage === 'text').length
  const reply = shown.map((s) => s.text).join('')
  const last = pos === steps.length - 1
  useEffect(() => {
    if (!playing) return
    if (last) {
      setPlaying(false)
      return
    }
    const id = setTimeout(
      () => setIndex(pos + 1),
      (event?.stage === 'text' ? 350 : 1050) / (speed * 0.8),
    )
    return () => clearTimeout(id)
  }, [playing, pos, last, speed, event?.stage])

  function seek(i: number) {
    if (recording) return
    setPlaying(false)
    setIndex(Math.max(0, Math.min(i, steps.length - 1)))
  }
  function reset() {
    seek(0)
    setTrace([])
    setDrawer('')
  }
  function play() {
    if (last) setIndex(0)
    setPlaying(!playing)
  }
  async function send() {
    if (!live) {
      setIndex(0)
      setPlaying(true)
      return
    }
    if (!connection.key || !connection.token || !connection.model) {
      dialog.current?.showModal()
      return
    }
    const controller = new AbortController()
    request.current = controller
    reset()
    setRecording(true)
    let count = 0
    function append(step: Step) {
      count++
      setTrace((prev) => [...prev, step])
    }
    try {
      await runLive(connection, prompt, stream, controller.signal, append)
    } catch (error) {
      const message = controller.signal.aborted
        ? 'Stopped'
        : error instanceof Error && !(error instanceof SyntaxError || error instanceof TypeError)
          ? error.message
          : 'Connection failed · check gateway'
      append({ stage: 'error', detail: message })
    } finally {
      controller.abort()
      request.current = null
      setRecording(false)
      setIndex(Math.max(0, count - 1))
    }
  }

  const client = (
    <section className="client nodrag nopan nowheel">
      <div className="line">
        <strong>
          <Icon name="terminal" /> Client
        </strong>
        <button
          disabled={recording}
          className="switch"
          onClick={() => {
            reset()
            setStream(!stream)
          }}
        >
          {stream ? 'SSE' : 'JSON'} <i className={stream ? 'on' : ''} />
        </button>
      </div>
      <div className="compose">
        <textarea
          aria-label="Prompt"
          readOnly={!live || recording}
          value={live ? prompt : example}
          onChange={(e) => {
            setPrompt(e.target.value)
            reset()
          }}
        />
        <button
          aria-label={recording ? 'Cancel request' : live ? 'Send request' : 'Run simulation'}
          disabled={live && !prompt.trim()}
          onClick={recording ? () => request.current?.abort() : send}
        >
          <Icon name={recording ? 'close' : 'send'} />
        </button>
      </div>
      <div className={event?.stage === 'error' ? 'answer danger' : 'answer'}>
        {reply ||
          (event?.stage === 'error'
            ? event.detail || 'Request failed'
            : event?.stage === 'end' || event?.stage === 'trace_error'
              ? 'No text returned'
              : shown.some((s) => s.stage === 'generate')
                ? 'Generating…'
                : 'Awaiting reply')}
      </div>
    </section>
  )
  return (
    <main>
      <header>
        <div className="brand">
          llmgate <span>/</span> {live ? 'Live trace' : 'Simulation'}
        </div>
        <div className="tools">
          <div className="modes">
            {['Simulation', 'Live'].map((m, i) => (
              <button
                key={m}
                disabled={recording}
                className={live === !!i ? 'selected' : ''}
                onClick={() => {
                  if (live === !!i) return
                  reset()
                  setLive(!!i)
                  if (i && !connection.key) dialog.current?.showModal()
                }}
              >
                {m}
              </button>
            ))}
          </div>
          {live ? (
            <button className="control" disabled={recording} onClick={() => dialog.current?.showModal()}>
              <Icon name="settings" />
              Connection
            </button>
          ) : (
            <select
              aria-label="Scenario"
              value={scenario}
              onChange={(e) => {
                setScenario(e.target.value)
                reset()
              }}
            >
              {scenarios.map((s) => (
                <option key={s}>{s}</option>
              ))}
            </select>
          )}
          <button
            className="control"
            onClick={() => {
              setPlaying(false)
              setDrawer(drawer === 'trace' ? '' : 'trace')
            }}
          >
            <Icon name="list" />
            Trace
          </button>
        </div>
      </header>
      <div className="workspace">
        <Map
          steps={shown}
          live={live}
          stream={stream}
          running={playing || recording}
          speed={recording ? 1 : speed}
          client={client}
          inspected={drawer}
          onInspect={setDrawer}
        />
        {drawer === 'trace' && (
          <aside className="trace">
            <div className="line">
              <strong>Request trace</strong>
              <button aria-label="Close trace" onClick={() => setDrawer('')}>
                <Icon name="close" />
              </button>
            </div>
            <small>
              {live && steps[0]?.stage === 'request' ? steps[0].detail : live ? 'No request' : scenario}
            </small>
            <div ref={traceRows} className="traceRows">
              {steps.map((step, i) =>
                step.stage === 'text' && steps[i + 1]?.stage === 'text' ? null : (
                  <button
                    disabled={recording}
                    key={i}
                    className={
                      pos === i || (step.stage === 'text' && event?.stage === 'text') ? 'focused' : ''
                    }
                    onClick={() => seek(i)}
                  >
                    <small>
                      {step.us != null
                        ? (step.us / 1000).toFixed(1) + ' ms'
                        : live
                          ? 'Client'
                          : String(i + 1).padStart(2, '0')}
                    </small>
                    <span>
                      {step.stage === 'text'
                        ? fragments === 1
                          ? 'Reply received'
                          : fragments + ' text fragments'
                        : describe(step)}
                    </span>
                  </button>
                ),
              )}
            </div>
          </aside>
        )}
      </div>
      <footer>
        <div className="line transport">
          <button aria-label="Previous" disabled={recording || pos <= 0} onClick={() => seek(pos - 1)}>
            <Icon name="prev" />
          </button>
          <button
            className="play"
            aria-label={playing ? 'Pause' : 'Play'}
            disabled={recording || !steps.length}
            onClick={play}
          >
            <Icon size={24} name={playing ? 'pause' : last ? 'replay' : 'play'} />
          </button>
          <button aria-label="Next" disabled={recording || last} onClick={() => seek(pos + 1)}>
            <Icon name="next" />
          </button>
        </div>
        <div className="timeline">
          <div className="line">
            <strong>
              {event ? describe(event) : recording ? 'Connecting…' : 'Send a message to begin'}
            </strong>
            <small>{recording ? '● LIVE' : pos + 1 + ' / ' + steps.length}</small>
          </div>
          <div className="ticks">
            <input
              aria-label="Scrub request"
              disabled={recording || !steps.length}
              type="range"
              min={0}
              max={Math.max(0, steps.length - 1)}
              value={Math.max(0, pos)}
              aria-valuetext={event ? describe(event) : 'No request'}
              onChange={(e) => seek(Number(e.target.value))}
            />
          </div>
        </div>
        <select
          aria-label="Speed"
          disabled={recording}
          value={speed}
          onChange={(e) => setSpeed(Number(e.target.value))}
        >
          {[0.5, 1, 1.5, 2].map((x) => (
            <option value={x} key={x}>
              {x}×
            </option>
          ))}
        </select>
        <button className="control" disabled={recording || !steps.length} onClick={() => seek(0)}>
          <Icon name="replay" />
          Reset
        </button>
      </footer>
      <dialog ref={dialog}>
        <form method="dialog">
          <div className="line">
            <strong>Local gateway</strong>
            <button formNoValidate aria-label="Close" type="submit">
              <Icon name="close" />
            </button>
          </div>
          <small>127.0.0.1:8080 · In memory only</small>
          {(['key', 'token', 'model'] as const).map((k, i) => (
            <label key={k}>
              {['API key', 'Trace token', 'Model'][i]}
              <input
                required
                type={i === 2 ? 'text' : 'password'}
                autoComplete="off"
                value={connection[k]}
                onChange={(e) => setConnection({ ...connection, [k]: e.target.value })}
              />
            </label>
          ))}
          <button className="control selected">Done</button>
        </form>
      </dialog>
    </main>
  )
}

createRoot(document.getElementById('root')!).render(<App />)
