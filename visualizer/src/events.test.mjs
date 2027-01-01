import { afterEach, mock, spyOn, test } from 'bun:test'
import assert from 'node:assert/strict'
import { simulate, labelInstances, describe } from './events.ts'
import { messages, runLive } from './live.ts'

afterEach(() => mock.restore())

test('reroute recounts without spending another request credit', () => {
  const steps = simulate('Instance A count failure', true)
  const stages = steps.map((s) => s.stage)
  assert.deepEqual(
    steps.filter((s) => s.stage === 'select').map((s) => s.backend),
    ['llama.cpp · A', 'llama.cpp · B'],
  )
  assert.deepEqual(
    stages.filter((s) =>
      ['credit', 'template', 'release', 'reserve', 'generate', 'log', 'settle'].includes(s),
    ),
    ['credit', 'template', 'release', 'template', 'reserve', 'generate', 'release', 'log', 'settle'],
  )
})

test('quota denial releases without generation or a usage row', () => {
  const stages = simulate('Quota exhausted', false).map((s) => s.stage)
  assert.deepEqual(stages.slice(stages.indexOf('budget')), ['budget', 'denied', 'release', 'error'])
})

test('fragmented SSE preserves UTF-8, multiline data, comments and terminator', async () => {
  const bytes = new TextEncoder().encode(': hello\r\n\r\ndata: 👋\r\ndata: hi\r\n\r\ndata: [DONE]\n\n')
  const body = new ReadableStream({
    start(controller) {
      for (let i = 0; i < bytes.length; i++) controller.enqueue(bytes.slice(i, i + 1))
      controller.close()
    },
  })
  assert.deepEqual(await Array.fromAsync(messages(new Response(body))), ['👋\nhi', '[DONE]'])
})

test('live chat keeps credentials separate and orders late text before settlement', async () => {
  const events = ['request', 'generate', 'first', 'result', 'release', 'settle', 'end'].map((stage) => ({
    stage,
  }))
  const frames = [{ stage: 'ready', detail: 'one-use' }, ...events].map(
    (e) => 'data: ' + JSON.stringify(e) + '\n\n',
  )
  spyOn(globalThis, 'fetch').mockImplementation(async (url, options) => {
    if (url === '/v1/trace') {
      assert.equal(options.headers.Authorization, 'Bearer viewer')
      return new Response(frames.join(''), { headers: { 'Content-Type': 'text/event-stream' } })
    }
    assert.equal(url, '/v1/chat/completions')
    assert.equal(options.headers.Authorization, 'Bearer caller')
    assert.equal(options.headers['X-Trace-Ticket'], 'one-use')
    await new Promise((resolve) => setImmediate(resolve))
    return new Response('data: {"choices":[{"delta":{"content":"hi"}}]}\n\ndata: [DONE]\n\n')
  })
  const trace = []
  await runLive(
    { key: 'caller', token: 'viewer', model: 'demo' },
    'Hello',
    true,
    new AbortController().signal,
    (e) => trace.push(e.stage),
  )
  assert.deepEqual(trace, ['request', 'generate', 'first', 'text', 'result', 'release', 'settle', 'end'])
})

test('malformed handshake closes the subscription before sending a prompt', async () => {
  let canceled = false
  const fetch = spyOn(globalThis, 'fetch').mockImplementation(
    async () =>
      new Response(
        new ReadableStream({
          start(controller) {
            controller.enqueue(new TextEncoder().encode('data: {}\n\n'))
          },
          cancel() {
            canceled = true
          },
        }),
        { headers: { 'Content-Type': 'text/event-stream' } },
      ),
  )
  await assert.rejects(
    runLive({ token: 'viewer' }, 'never sent', true, new AbortController().signal, () => {}),
    /Missing trace ticket/,
  )
  assert.equal(fetch.mock.calls.length, 1)
  assert.equal(canceled, true)
})

test('both response modes finish before releasing, logging and settling', () => {
  for (const streaming of [true, false]) {
    const stages = simulate('Normal request', streaming).map((e) => e.stage)
    assert.deepEqual(stages.slice(stages.lastIndexOf('text') + 1), [
      'result',
      'release',
      'log',
      'settle',
      'end',
    ])
    assert.equal(stages.indexOf('log'), stages.lastIndexOf('log'))
  }
})

test('live instance labels survive a change in candidate order and keep the original target', () => {
  const events = labelInstances(
    ['gpu', 'cpu', 'aux', 'aux', 'cpu'].map((backend) => ({ stage: 'candidate', backend })),
  )
  assert.deepEqual(
    events.map((e) => e.backend),
    ['llama.cpp · A', 'llama.cpp · B', 'llama.cpp · C', 'llama.cpp · C', 'llama.cpp · B'],
  )
  assert.equal(events.at(-1).source, 'cpu')
})

function mockStreams(stages, reply) {
  const frames = [{ stage: 'ready', detail: 'ticket' }, ...stages.map((stage) => ({ stage }))]
  spyOn(globalThis, 'fetch').mockImplementation(async (url, options) =>
    url === '/v1/trace'
      ? new Response(frames.map((e) => 'data: ' + JSON.stringify(e) + '\n\n').join(''), {
          headers: { 'Content-Type': 'text/event-stream' },
        })
      : reply(options.signal),
  )
}

test('a lost trace does not turn a delivered reply into a chat error', async () => {
  mockStreams(['request'], () => Response.json({ choices: [{ message: { content: 'hello' } }] }))
  const trace = []
  await runLive({}, 'hi', false, new AbortController().signal, (e) => trace.push(e))
  assert.deepEqual(trace.slice(-2), [{ stage: 'text', text: 'hello' }, { stage: 'trace_error' }])
})

test('a truncated reply preserves text and confirmed cleanup', async () => {
  mockStreams(
    ['first', 'result', 'release', 'settle', 'end'],
    () => new Response('data: {"choices":[{"delta":{"content":"hi"}}]}\n\n'),
  )
  const trace = []
  await runLive({}, 'hi', true, new AbortController().signal, (e) => trace.push(e.stage))
  assert.deepEqual(trace, ['first', 'text', 'result', 'release', 'settle', 'error'])
})

test('stop while reading chat preserves partial text without reporting success', async () => {
  const controller = new AbortController()
  mockStreams(
    ['first', 'end'],
    (signal) =>
      new Response(
        new ReadableStream({
          start(stream) {
            signal.addEventListener('abort', () => stream.error(signal.reason))
            stream.enqueue(
              new TextEncoder().encode('data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'),
            )
          },
        }),
      ),
  )
  const trace = []
  await assert.rejects(
    runLive({}, 'hi', true, controller.signal, (e) => {
      trace.push(e.stage)
      if (e.stage === 'text') controller.abort()
    }),
    { name: 'AbortError' },
  )
  assert.deepEqual(trace, ['first', 'text'])
})

test('unknown usage retains the allowance without implying measured consumption', () => {
  assert.equal(
    describe({ stage: 'settle', value: 82, detail: 'retained' }),
    '82 retained · usage unknown',
  )
  assert.equal(describe({ stage: 'settle', value: 24, extra: 58 }), '24 charged · 58 returned')
})

test('a prediction precedes selection and the engine report follows release', () => {
  const steps = simulate('Repeat manual', true)
  const at = (stage) => steps.findIndex((s) => s.stage === stage)
  assert.ok(at('prefix') >= 0 && at('prefix') < at('candidate'))
  assert.equal(steps[at('candidate')].prediction, 'match')
  assert.ok(at('candidate') < at('select') && at('release') < at('reuse'))
  assert.equal(describe(steps[at('reuse')]), '675 cached · 8 evaluated')
  assert.equal(describe({ stage: 'reuse', detail: 'unavailable' }), 'Engine reuse unavailable')
})

test('one waiter gets an estimate while a backlog sends the request to B', () => {
  const busy = simulate('Busy favorite', false)
  assert.equal(busy.find((s) => s.stage === 'candidate').prediction, 'unknown')
  assert.equal(busy.find((s) => s.stage === 'select').backend, 'llama.cpp · A')
  assert.equal(describe(busy.find((s) => s.stage === 'estimate')), 'Estimated wait · 552 ms')
  assert.match(describe(busy.find((s) => s.stage === 'slot')), /693 ms/)
  assert.equal(describe({ stage: 'estimate', value: 0 }), 'Wait estimate unavailable')

  const fallback = simulate('Queue fallback', false)
  assert.equal(fallback.find((s) => s.stage === 'select').detail, 'backlog')
  assert.equal(fallback.some((s) => ['wait', 'estimate'].includes(s.stage)), false)
  assert.equal(fallback.find((s) => s.stage === 'reuse').backend, 'llama.cpp · B')
})

test('shadow choices can disagree with affinity without changing the replayed assignment', () => {
  for (const [scenario, decision] of [['Busy favorite', 'idle'], ['Worth waiting', 'wait']]) {
    const steps = simulate(scenario, true)
    const at = (stage) => steps.findIndex((s) => s.stage === stage)
    const shadow = steps[at('shadow')]
    assert.equal(shadow.detail, decision)
    assert.equal(shadow.backend, 'llama.cpp · B')
    assert.equal(shadow.value, steps[at('prefill')].value + steps[at('estimate')].value)
    assert.ok(at('shadow') < at('slot') && at('reuse') < at('prefill_actual'))
    assert.equal(steps[at('generate')].backend, 'llama.cpp · A')
  }
  assert.equal(describe({ stage: 'prefill', value: 0 }), 'Prefill estimate unavailable')
  assert.equal(describe({ stage: 'prefill_actual', value: 0 }), 'Engine prefill unavailable')
  assert.ok(simulate('Queue fallback', false).every((s) => s.stage !== 'shadow'))
})
