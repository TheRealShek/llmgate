const glyphs = {
  db: 'M4 6C4 1 20 1 20 6S4 11 4 6M4 6v12c0 5 16 5 16 0V6M4 12c0 5 16 5 16 0',
  layers: 'm2 7 10-5 10 5-10 5zM2 12l10 5 10-5M2 17l10 5 10-5',
  pulse: 'M1 12h6l3-9 4 18 3-9h6',
  cpu: 'M5 5h14v14H5zM9 9h6v6H9zM9 2v3m6-3v3M9 19v3m6-3v3M2 9h3m-3 6h3m14-6h3m-3 6h3',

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
