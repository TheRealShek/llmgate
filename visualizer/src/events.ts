export type Step = {
  stage: string
  backend?: string
  prediction?: 'match' | 'miss' | 'unknown'
  source?: string
  detail?: string
  value?: number
  extra?: number
  us?: number
  text?: string
}

export const scenarios = [
  'Normal request',
  'Instance A count failure',
  'Quota exhausted',
  'Cached key',
  'Repeat manual',
  'Busy favorite',
  'Worth waiting',
  'Queue fallback',
]

// Assign stable instance labels in first-seen order, even when the two visible lanes change.
export function labelInstances(steps: Step[]): Step[] {
  const names = new Map<string, string>()
  return steps.map((step) => {
    const source = step.backend
    if (!source) return step
    if (!names.has(source)) names.set(source, 'llama.cpp · ' + String.fromCharCode(65 + names.size))
    return { ...step, source, backend: names.get(source) }
  })
}

export function simulate(scenario: string, streaming: boolean): Step[] {
  const steps: Step[] = []
  function add(stage: string, fields: Partial<Step> = {}) {
    steps.push({ stage, ...fields })
  }

  add('request', { detail: 'demo-7f3a' })
  add(scenario === 'Cached key' ? 'cache' : 'lookup')
  add('auth')
  add('rate', { value: 60 })
  add('credit')

  const repeat = scenario === 'Repeat manual'
  const waitWins = scenario === 'Worth waiting'
  const busy = scenario === 'Busy favorite' || waitWins
  const fallback = scenario === 'Queue fallback'
  const affinity = repeat || busy || fallback
  const a = 'llama.cpp · A'
  const b = 'llama.cpp · B'
  const load = repeat ? 0 : fallback ? 2 : 1
  let backend = fallback ? b : a
  const input = affinity ? 683 : 18

  if (affinity) add('prefix', { detail: 'hashed', value: 512 })
  add('attempt', { value: 1 })
  add('candidate', {
    backend: a,
    value: load,
    prediction: repeat ? 'match' : affinity ? 'unknown' : undefined,
  })
  add('candidate', { backend: b, value: affinity ? 0 : 2, prediction: affinity ? 'miss' : undefined })
  add('select', {
    backend,
    value: fallback ? 0 : load,
    detail: fallback ? 'backlog' : affinity ? 'affinity' : 'load',
  })
  if (busy) {
    const wait = waitWins ? 300000 : 552000
    add('estimate', { backend, value: wait })
    add('prefill', { backend, value: 20000 })
    add('shadow', {
      backend: b,
      detail: waitWins ? 'wait' : 'idle',
      value: wait + 20000,
      extra: 600000,
    })
  } else if (affinity) {
    add('prefill', { backend, value: repeat ? 20000 : 0 })
  }
  if (!repeat && !fallback) add('wait', { value: 1, extra: 4 })
  add('slot', { backend, value: waitWins ? 310000 : busy ? 693000 : affinity ? 120 : 30000 })
  add('template')
  if (scenario === 'Instance A count failure') {
    add('count_error')
    add('release', { backend })
    add('attempt', { value: 2, backend })
    add('candidate', { backend, detail: 'excluded', value: 0 })
    backend = 'llama.cpp · B'
    add('candidate', { backend, value: 2 })
    add('select', { backend, value: 2 })
    add('wait', { value: 2, extra: 4 })
    add('slot', { backend })
    add('template')
  }
  add('tokenize')
  add('budget', { value: input, extra: 64 })
  if (scenario === 'Quota exhausted') {
    add('denied')
    add('release', { backend })
    add('error', { detail: '429 · Token quota exceeded' })
    return steps
  }

  add('reserve', { value: input, extra: 64 })
  add('generate', { backend })
  add('first')
  const reply = affinity ? 'Bin 35 contains 12 boxes.' : 'Hi! How are you?'
  for (const text of streaming ? reply.split(/(?= )/) : [reply]) add('text', { text })
  add('result', { value: 200, detail: 'completed' })
  add('release', { backend })
  if (affinity) {
    const cached = repeat || waitWins ? 675 : 24
    add('reuse', { backend, detail: 'reported', value: cached, extra: input - cached })
    add('prefill_actual', { backend, value: cached === 675 ? 22000 : 580000 })
  }
  add('log')
  add('settle', { value: input + 6, extra: 58 })
  add('end')
  return steps
}

export function duration(us: number) {
  return us < 1000 ? '<1 ms' : Math.round(us / 1000) + ' ms'
}

export function describe(e: Step) {
  const { stage, backend, detail, value, extra = 0 } = e
  const reason = detail === 'affinity'
    ? 'prefix affinity'
    : detail === 'backlog'
      ? 'backlog → least loaded'
      : 'least loaded'
  const labels: Record<string, string> = {
    request: 'Chat request arrives',
    lookup: 'Cache miss · check Postgres',
    cache: 'Key cached · skip Postgres',
    auth: 'Key accepted',
    rate: 'Check the request limit',
    credit: 'One credit spent',
    prefix: detail === 'hashed' ? 'Hash prefix · first ' + value + ' user bytes' : 'Prefix skipped · use load',
    attempt: value === 1 ? 'Valid chat · compare servers' : 'Retry without ' + backend,
    candidate:
      backend + ' · ' + (detail || value + ' assigned') +
      (e.prediction ? ' · predicted ' + e.prediction : ''),
    select: backend + ' · ' + reason,
    estimate: value ? 'Estimated wait · ' + duration(value) : 'Wait estimate unavailable',
    prefill: value ? 'Estimated prefill · ' + duration(value) : 'Prefill estimate unavailable',
    prefill_actual: value ? 'Engine prefill · ' + duration(value) : 'Engine prefill unavailable',
    shadow: detail === 'wait' ? 'Shadow · wait for affinity' : 'Shadow · use idle ' + backend,
    wait: 'Waiting in position ' + value,
    slot: backend + ' slot granted' + (value == null ? '' : ' · ' + duration(value)),
    reuse: detail === 'reported' ? value + ' cached · ' + extra + ' evaluated' : 'Engine reuse unavailable',
    template: 'Apply the chat template',
    tokenize: 'Count the formatted prompt',
    count_error: 'Counting server unavailable',
    budget: value + ' input · up to ' + extra + ' output',
    denied: 'No allowance for a reply',
    reserve: Number(value) + extra + ' tokens reserved',
    generate: backend + ' starts generation',
    first: 'First data received',
    text: 'Reply reaches the client',
    result: 'Inference · ' + detail,
    release: backend + ' slot released',
    log: 'Usage saved to Postgres',
    log_error: 'Usage write failed',
    settle:
      detail === 'retained'
        ? value + ' retained · usage unknown'
        : value + ' charged · ' + Math.max(0, extra) + ' returned',
    settle_error: 'Settlement failed',
    end: 'Request complete',
    trace_error: 'Reply received · trace incomplete',
    error: detail || 'Request failed',
  }
  return labels[stage] ?? stage
}
