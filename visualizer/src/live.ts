import type { Step } from './events.ts'

export type Connection = { key: string; token: string; model: string }

// A network read can split a UTF-8 character, line ending or event.
export async function* messages(response: Response) {
  if (!response.body) throw new Error('Empty stream')
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader()
  let buffer = ''
  try {
    while (true) {
      const { value, done } = await reader.read()
      if (done) return
      buffer += value
      let split
      while ((split = /\r?\n\r?\n/.exec(buffer))) {
        const data = buffer
          .slice(0, split.index)
          .split(/\r?\n/)
          .filter((line) => line.startsWith('data:'))
          .map((line) => line.slice(line[5] === ' ' ? 6 : 5))
          .join('\n')
        buffer = buffer.slice(split.index + split[0].length)
        if (data) yield data
      }
      if (buffer.length > 1048576) throw new Error('Oversized event')
    }
  } finally {
    await reader.cancel()
  }
}

export async function runLive(
  connection: Connection,
  prompt: string,
  stream: boolean,
  signal: AbortSignal,
  emit: (step: Step) => void,
) {
  const post = (ticket: string) =>
    fetch('/v1/chat/completions', {
      method: 'POST',
      signal,
      redirect: 'error',
      headers: {
        'Content-Type': 'application/json',
        Authorization: 'Bearer ' + connection.key,
        'X-Trace-Ticket': ticket,
      },
      body: JSON.stringify({
        stream,
        model: connection.model,
        max_tokens: 64,
        messages: [{ role: 'user', content: prompt }],
      }),
    })

  const subscription = await fetch('/v1/trace', {
    signal,
    redirect: 'error',
    headers: { Authorization: 'Bearer ' + connection.token },
  })
  if (!subscription.ok || !subscription.headers.get('content-type')?.startsWith('text/event-stream')) {
    await subscription.body?.cancel()
    throw new Error('Trace unavailable · check gateway and token')
  }

  const events = messages(subscription)
  let ticket: string
  try {
    const ready = JSON.parse((await events.next()).value || '{}')
    if (ready.stage !== 'ready' || !ready.detail) throw new Error('Missing trace ticket')
    ticket = ready.detail
  } catch (error) {
    await events.return(undefined)
    throw error
  }

  // The two connections can deliver packets in either order. Place reply fragments
  // after first data and before the final outcome, including on fast local runs.
  let first = false
  const pending: Step[] = []
  const tail: Step[] = []
  function text(content: unknown) {
    if (typeof content !== 'string' || !content) return
    const step = { stage: 'text', text: content }
    if (first) emit(step)
    else pending.push(step)
  }

  let finished = false
  async function trace() {
    for await (const data of events) {
      if (finished || signal.aborted) return
      const step: Step = JSON.parse(data)
      if (step.stage === 'end') return
      if (step.stage === 'attempt') {
        first = false
        tail.splice(0).forEach(emit)
      }
      if (step.stage === 'result' || tail.length) tail.push(step)
      else emit(step)
      if (step.stage === 'first') {
        first = true
        pending.splice(0).forEach(emit)
      }
    }
    throw new Error('Trace interrupted')
  }

  async function chat() {
    signal.throwIfAborted()
    const response = await post(ticket)
    if (!response.ok) {
      const error = await response.json().catch(() => null)
      return response.status + ' · ' + (error?.error?.code ?? 'Request failed')
    }
    if (!stream) {
      text((await response.json()).choices?.[0]?.message?.content)
      return
    }
    for await (const data of messages(response)) {
      if (data === '[DONE]') return
      const chunk = JSON.parse(data)
      if (chunk.error) return 'Interrupted response'
      text(chunk.choices?.[0]?.delta?.content)
    }
    return 'Missing stream terminator'
  }

  // A diagnostic disconnect cannot cancel the user's model call.
  const traced = trace().then(
    () => true,
    () => {
      if (finished) return false
      // No first-data event can arrive after a disconnect. Keep showing live text.
      first = true
      pending.splice(0).forEach(emit)
      return false
    },
  )
  let timeout: ReturnType<typeof setTimeout> | undefined
  let complete = false
  let error
  try {
    error = await chat()
    // Allow delayed accounting events, but never let a silent trace strand the UI.
    complete = await Promise.race([
      traced,
      new Promise<false>((resolve) => {
        timeout = setTimeout(() => resolve(false), 5000)
      }),
    ])
    signal.throwIfAborted()
  } finally {
    finished = true
    clearTimeout(timeout)
    pending.forEach(emit)
    tail.forEach(emit)
  }
  if (error) emit({ stage: 'error', detail: error })
  else emit({ stage: complete ? 'end' : 'trace_error' })
}
