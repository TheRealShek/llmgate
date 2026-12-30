const glyphs = {
  key: 'M14 13a6 6 0 1 0-4-4L2 17v5h5v-3h3v-3z M17 7h.01',
  router: 'M4 12h5q3 0 3-3V7q0-3 3-3h6m-3-3 3 3-3 3M9 12q3 0 3 3v2q0 3 3 3h6m-3-3 3 3-3 3',
  check: 'm4 12 5 5L20 6',
  play: 'M6 4v16l14-8z',
  pause: 'M7 5h2v14H7zM15 5h2v14h-2z',
  next: 'M5 5v14l10-7zM19 5v14',
  prev: 'M19 5v14L9 12zM5 5v14',
  fit: 'M3 9V3h6m6 0h6v6m0 6v6h-6m-6 0H3v-6',
  plus: 'M5 12h14M12 5v14',
  minus: 'M5 12h14',
  close: 'm6 6 12 12M6 18 18 6',
  list: 'M3 5h2m4 0h12M3 12h2m4 0h12M3 19h2m4 0h12',
  send: 'M12 20V4m-7 7 7-7 7 7',
  replay: 'M3 11a9 9 0 1 1 2 7M3 4v7h7',
  terminal: 'm4 5 7 7-7 7m9 0h7',
  settings: 'M3 7h4m4 0h10M3 17h10m4 0h4M7 5h4v4H7zM13 15h4v4h-4z',
  clock: 'M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0M12 7v5l4 2',
  arrow: 'M3 12h18m-6-6 6 6-6 6',
  shield: 'M12 2 3 6v6q0 6 9 10 9-4 9-10V6zM8 12l3 3 5-6',
}

export function Icon({ name, size = 20 }: { name: keyof typeof glyphs; size?: number }) {
  return (
    <svg
      aria-hidden="true"
      width={size}
      height={size}
      viewBox="0 0 24 24"
      fill={['play', 'pause', 'next', 'prev'].includes(name) ? 'currentColor' : 'none'}
      stroke="currentColor"
      strokeWidth="1.9"
      strokeLinecap="round"
      strokeLinejoin="round"
    >
      <path d={glyphs[name]} />
    </svg>
  )
}

export function Storage({ redis = false }) {
  return (
    <svg width="78" height="78" viewBox="0 0 80 80" aria-hidden="true">
      {redis
        ? [28, 15, 2].map((y) => (
            <g key={y} transform={'translate(0 ' + y + ')'}>
              <path d="M6 21 41 8 74 21v8L40 43 6 29Z" fill="#ae402d" />
              <path d="M6 21 40 35v8L6 29Z" fill="#d95235" />
              <path d="M6 21 40 7 74 21 40 35Z" fill="#ff7451" />
              <path d="M23 21 39 15 56 21 40 27Z" fill="#fff1d7" />
            </g>
          ))
        : [44, 28, 12].map((y) => (
            <g key={y} transform={'translate(0 ' + y + ')'}>
              <path d="M10 0v15a30 11 0 0 0 60 0V0" fill="#355994" />
              <path d="M10 0v15q0 9 25 11V4" fill="#5381c5" />
              <ellipse cx="40" rx="30" ry="11" fill="#91b9ef" stroke="#d6e8ff" strokeWidth="2" />
              <circle cx="58" cy="14" r="2.3" fill="white" />
            </g>
          ))}
    </svg>
  )
}

export function Server({ busy, failed }: { busy: boolean; failed: boolean }) {
  return (
    <svg viewBox="0 0 186 116" width="180" aria-hidden="true" className="machine">
      <path d="M5 91 64 66l119 17-62 32Z" fill="#ccd1d7" opacity=".6" />
      {[40, 5].map((y) => (
        <g key={y} transform={'translate(2 ' + y + ')'}>
          <path d="M6 23 61 0l111 15-55 25Z" fill="#aebac9" />
          <path d="M6 23 117 40v29L6 52Z" fill="#354357" />
          <path d="m117 40 55-25v29l-55 25Z" fill="#202c3c" />
          <path d="m12 29 74 11v18L12 47Z" fill="#192432" />
          {Array.from({ length: 13 }, (_, j) => (
            <path
              key={j}
              d={'M' + (16 + 5.4 * j) + ' ' + (32 + j * 0.8) + 'v12'}
              stroke="#526176"
              strokeWidth="2.5"
            />
          ))}
          {Array.from({ length: 10 }, (_, j) => (
            <path
              key={j}
              d={'M' + (124 + 4.5 * j) + ' ' + (42 - j * 2) + 'v18'}
              stroke="#455369"
              strokeWidth="2"
            />
          ))}
          {[0, 1, 2].map((j) => (
            <circle
              key={j}
              cx={94 + j * 7}
              cy={48 + j}
              r="2.3"
              fill={failed ? '#ff775c' : busy ? '#ffc25c' : '#61edbd'}
            />
          ))}
          <path d="M7 23 117 40l55-25" stroke="#e0e7ed" fill="none" />
          {Array.from({ length: 7 }, (_, j) => (
            <path
              key={j}
              d={'M' + (43 + 8 * j) + ' ' + (21 + 1.1 * j) + 'l24-10'}
              stroke="#75869c"
              strokeWidth="3"
            />
          ))}
        </g>
      ))}
    </svg>
  )
}
