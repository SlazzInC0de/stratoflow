// Clips Natural Earth land (world-atlas, 1:50m) to the subcontinent and writes
// a small JSON the dashboard can bundle. Run: node scripts/build-land.mjs
import { readFileSync, writeFileSync } from 'node:fs'
import { feature } from 'topojson-client'
import { BOX, clipRing } from '../src/geo.js'

const land = JSON.parse(readFileSync(new URL('../node_modules/world-atlas/land-50m.json', import.meta.url)))
const polys = feature(land, land.objects.land).features.flatMap((f) =>
  f.geometry.type === 'Polygon' ? [f.geometry.coordinates] : f.geometry.coordinates)
const round = (ring) => ring.map(([x, y]) => [Math.round(x * 1000) / 1000, Math.round(y * 1000) / 1000])
const out = []
for (const poly of polys) {
  const outer = clipRing(poly[0])
  if (outer.length < 3) continue
  out.push([round(outer), ...poly.slice(1).map(clipRing).filter((h) => h.length >= 3).map(round)])
}
writeFileSync(new URL('../src/land-subcontinent.json', import.meta.url), JSON.stringify(out))
console.log(`wrote ${out.length} polygons`)
