import test from 'node:test'
import assert from 'node:assert/strict'
import { simulate } from './events.ts'
import { messages, runLive } from './live.ts'

test('reroute recounts without spending another request credit', () => {
  const steps = simulate('GPU count failure', true)
  const stages = steps.map((s) => s.stage)
  assert.deepEqual(
    steps.filter((s) => s.stage === 'select').map((s) => s.backend),
    ['GPU', 'CPU'],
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

test('live chat keeps credentials separate and orders late text before settlement', async (t) => {
  const events = ['request', 'generate', 'first', 'result', 'release', 'settle', 'end'].map((stage) => ({
    stage,
  }))
  const frames = [{ stage: 'ready', detail: 'one-use' }, ...events].map(
    (e) => 'data: ' + JSON.stringify(e) + '\n\n',
  )
  t.mock.method(globalThis, 'fetch', async (url, options) => {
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

test('malformed handshake closes the subscription before sending a prompt', async (t) => {
  let canceled = false
  const fetch = t.mock.method(
    globalThis,
    'fetch',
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
  assert.equal(fetch.mock.callCount(), 1)
  assert.equal(canceled, true)
})
