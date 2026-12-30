export type Step = {
  stage: string
  backend?: string
  detail?: string
  value?: number
  extra?: number
  us?: number
  text?: string
}

export const scenarios = ['Normal request', 'GPU count failure', 'Quota exhausted', 'Cached key']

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
  add('candidate', { backend: 'GPU', value: 1 })
  add('candidate', { backend: 'CPU', value: 2 })
  add('select', { backend: 'GPU', value: 1 })
  add('wait', { value: 1, extra: 4 })
  add('slot', { backend: 'GPU' })
  add('template')
  let backend = 'GPU'
  if (scenario === 'GPU count failure') {
    add('count_error')
    add('release', { backend })
    add('attempt', { value: 2, backend })
    add('candidate', { backend, detail: 'excluded', value: 0 })
    backend = 'CPU'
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
    settle: value + ' charged · ' + Math.max(0, extra) + ' returned',
    settle_error: 'Settlement failed',
    end: 'Request complete',
    error: detail || 'Request failed',
  }
  return labels[stage] ?? stage
}
