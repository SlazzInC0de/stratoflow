// Builds India's internal state and union-territory boundaries for the map from Natural Earth's
// admin-1 boundary lines (public domain), simplified so the dashboard bundle stays small.
// The outer border still comes from the India point-of-view country data (build-land.mjs).
//
//   curl -LO https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/ne_10m_admin_1_states_provinces_lines.geojson
//   node scripts/build-states.mjs ne_10m_admin_1_states_provinces_lines.geojson
import { readFileSync, writeFileSync } from 'node:fs'
import { simplify } from './simplify.mjs'

const src = process.argv[2]
if (!src) {
  console.error('usage: node scripts/build-states.mjs <ne_10m_admin_1_states_provinces_lines.geojson>')
  process.exit(1)
}
const round = (line) => line.map(([x, y]) => [Math.round(x * 1000) / 1000, Math.round(y * 1000) / 1000])

const geo = JSON.parse(readFileSync(src, 'utf8'))
const lines = []
for (const f of geo.features) {
  if (f.properties.ADM0_A3 !== 'IND') continue
  const parts = f.geometry.type === 'LineString' ? [f.geometry.coordinates] : f.geometry.coordinates
  for (const part of parts) {
    const s = simplify(part, 0.012)
    if (s.length > 1) lines.push(round(s))
  }
}
writeFileSync(new URL('../src/states-india.json', import.meta.url), JSON.stringify(lines))
console.log(`${lines.length} lines, ${lines.reduce((n, l) => n + l.length, 0)} points`)
