// Builds the map data from Natural Earth's India point-of-view boundaries
// (ne_10m_admin_0_countries_ind.geojson, i.e. borders as recognised by India),
// clipped to the subcontinent and simplified so the dashboard bundle stays small.
//
//   curl -LO https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/ne_10m_admin_0_countries_ind.geojson
//   node scripts/build-land.mjs ne_10m_admin_0_countries_ind.geojson
import { readFileSync, writeFileSync } from 'node:fs'
import { BOX, clipRing } from '../src/geo.js'
import { simplify } from './simplify.mjs'

const src = process.argv[2]
if (!src) {
  console.error('usage: node scripts/build-land.mjs <ne_10m_admin_0_countries_ind.geojson>')
  process.exit(1)
}

const inBox = ([x, y]) => x >= BOX.w - 1 && x <= BOX.e + 1 && y >= BOX.s - 1 && y <= BOX.n + 1
const round = (ring) => ring.map(([x, y]) => [Math.round(x * 1000) / 1000, Math.round(y * 1000) / 1000])

const geo = JSON.parse(readFileSync(src, 'utf8'))
const countries = []
for (const f of geo.features) {
  const a3 = f.properties.ADM0_A3
  const polys = f.geometry.type === 'Polygon' ? [f.geometry.coordinates] : f.geometry.coordinates
  const fills = []
  const lines = []
  for (const poly of polys) {
    if (!poly[0].some(inBox)) continue
    const outer = simplify(clipRing(simplify(poly[0])))
    if (outer.length >= 3) fills.push([round(outer)])
    // outline as polylines, keeping only the stretches inside the box
    for (const ring of poly) {
      let run = []
      for (const p of simplify(ring)) {
        if (inBox(p)) run.push(p)
        else { if (run.length > 1) lines.push(round(run)); run = [] }
      }
      if (run.length > 1) lines.push(round(run))
    }
  }
  if (fills.length || lines.length) countries.push({ a3, name: f.properties.NAME, fills, lines })
}
writeFileSync(new URL('../src/land-subcontinent.json', import.meta.url), JSON.stringify(countries))
console.log(countries.map((c) => `${c.a3}:${c.fills.length}/${c.lines.length}`).join(' '))
