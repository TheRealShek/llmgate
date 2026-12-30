export type Step = {
  stage: string
  backend?: string
  source?: string
  detail?: string
  value?: number
  extra?: number
  us?: number
  text?: string
}

export const scenarios = ['Normal request', 'Instance A count failure', 'Quota exhausted', 'Cached key']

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
  add('attempt', { value: 1 })
  add('candidate', { backend: 'llama.cpp · A', value: 1 })
  add('candidate', { backend: 'llama.cpp · B', value: 2 })
  add('select', { backend: 'llama.cpp · A', value: 1 })
  add('wait', { value: 1, extra: 4 })
  add('slot', { backend: 'llama.cpp · A' })
  add('template')
  let backend = 'llama.cpp · A'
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
  add('budget', { value: 18, extra: 64 })
  if (scenario === 'Quota exhausted') {
    add('denied')
    add('release', { backend })
    add('error', { detail: '429 · Token quota exceeded' })
    return steps
  }

  add('reserve', { value: 18, extra: 64 })
  add('generate', { backend })
  add('first')
  const reply = 'Hi! How are you?'
  for (const text of streaming ? ['Hi!', ' How', ' are', ' you?'] : [reply]) add('text', { text })
  add('result', { value: 200, detail: 'completed' })
  add('release', { backend })
  add('log')
  add('settle', { value: 24, extra: 58 })
  add('end')
  return steps
}

export function describe(e: Step) {
  const { stage, backend, detail, value, extra = 0 } = e
  const labels: Record<string, string> = {
    request: 'Chat request arrives',
    lookup: 'Cache miss · check Postgres',
    cache: 'Key cached · skip Postgres',
    auth: 'Key accepted',
    rate: 'Check the request limit',
    credit: 'One credit spent',
    attempt: value === 1 ? 'Valid chat · compare servers' : 'Retry without ' + backend,
    candidate: backend + ' · ' + (detail || value + ' assigned'),
    select: backend + ' selected · ' + value + ' assigned',
    wait: 'Waiting in position ' + value,
    slot: backend + ' slot granted',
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
