// Builds the map data from Natural Earth's India point-of-view boundaries
// (ne_10m_admin_0_countries_ind.geojson, i.e. borders as recognised by India),
// clipped to the subcontinent and simplified so the dashboard bundle stays small.
//
//   curl -LO https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/ne_10m_admin_0_countries_ind.geojson
//   node scripts/build-land.mjs ne_10m_admin_0_countries_ind.geojson
import { readFileSync, writeFileSync } from 'node:fs'
import { BOX, clipRing } from '../src/geo.js'

const src = process.argv[2]
if (!src) {
  console.error('usage: node scripts/build-land.mjs <ne_10m_admin_0_countries_ind.geojson>')
  process.exit(1)
}
const TOL = 0.025 // degrees, Douglas-Peucker tolerance

function simplify(pts, tol = TOL) {
  if (pts.length < 4) return pts
  const [fx, fy] = pts[0]
  const [lx, ly] = pts[pts.length - 1]
  if (fx === lx && fy === ly) { // closed ring: split so the chord is not zero length
    const mid = pts.length >> 1
    return [...simplifyOpen(pts.slice(0, mid + 1), tol).slice(0, -1), ...simplifyOpen(pts.slice(mid), tol)]
  }
  return simplifyOpen(pts, tol)
}

function simplifyOpen(pts, tol) {
  if (pts.length < 3) return pts
  const keep = new Uint8Array(pts.length)
  keep[0] = keep[pts.length - 1] = 1
  const stack = [[0, pts.length - 1]]
  while (stack.length) {
    const [a, b] = stack.pop()
    const [x1, y1] = pts[a]
    const [x2, y2] = pts[b]
    const dx = x2 - x1
    const dy = y2 - y1
    const len = Math.hypot(dx, dy) || 1e-12
    let max = 0
    let idx = -1
    for (let i = a + 1; i < b; i++) {
      const d = Math.abs(dy * pts[i][0] - dx * pts[i][1] + x2 * y1 - y2 * x1) / len
      if (d > max) { max = d; idx = i }
    }
    if (max > tol && idx > 0) { keep[idx] = 1; stack.push([a, idx], [idx, b]) }
  }
  return pts.filter((_, i) => keep[i])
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
