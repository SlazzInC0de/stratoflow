// A flat, fixed map of the sensor fleet: India's borders as recognised by India (Natural Earth's India
// point-of-view data), state and union-territory boundaries (Natural Earth admin-1 lines), and one dot per
// sensor coloured on the CPCB PM2.5 bands. Nothing orbits or zooms: the map is a reference, the data is
// what moves.
import countries from './land-subcontinent.json'
import stateLines from './states-india.json'
import { CITIES, aqiBand } from './sim.js'

const SVG = 'http://www.w3.org/2000/svg'
const VIEW = { w: 67.2, e: 97.8, s: 6, n: 37.4 } // the part of the subcontinent that is drawn
const KX = Math.cos((22 * Math.PI) / 180) // equirectangular, true to scale at 22°N
const S = 30 // svg units per degree of latitude

export const project = (lon, lat) => [(lon - VIEW.w) * KX * S, (VIEW.n - lat) * S]
const WIDTH = (VIEW.e - VIEW.w) * KX * S
const HEIGHT = (VIEW.n - VIEW.s) * S

// Label anchors for states and union territories (approximate centres, nudged off the city labels).
const STATES = [
  ['Jammu and Kashmir', 33.5, 74.9], ['Ladakh', 34.6, 77.4], ['Himachal Pradesh', 31.95, 77.35],
  ['Punjab', 30.95, 75.15], ['Haryana', 29.35, 76.05], ['Uttarakhand', 30.25, 79.25],
  ['Rajasthan', 27.1, 73.2], ['Uttar Pradesh', 27.5, 79.7], ['Gujarat', 22.55, 71.3],
  ['Madhya Pradesh', 23.9, 78.6], ['Bihar', 26.1, 86.4], ['Jharkhand', 23.65, 85.4],
  ['West Bengal', 24.2, 87.95], ['Odisha', 20.75, 84.3], ['Chhattisgarh', 21.4, 82.05],
  ['Maharashtra', 19.75, 76.4], ['Telangana', 18.15, 79.2], ['Andhra Pradesh', 15.55, 79.25],
  ['Karnataka', 14.7, 75.6], ['Tamil Nadu', 11.0, 78.35], ['Kerala', 10.35, 76.45],
  ['Goa', 15.35, 73.95], ['Assam', 26.35, 92.75], ['Arunachal Pradesh', 28.05, 94.5],
  ['Meghalaya', 25.5, 91.3], ['Nagaland', 26.05, 94.55], ['Manipur', 24.75, 93.85],
  ['Mizoram', 23.3, 92.8], ['Tripura', 23.75, 91.65], ['Sikkim', 27.6, 88.45],
]
const SHORT = { 'Arunachal Pradesh': 'Arunachal', 'Himachal Pradesh': 'Himachal', 'Jammu and Kashmir': 'J&K', 'Andhra Pradesh': 'Andhra Pradesh' }
const SMALL = new Set(['Goa', 'Meghalaya', 'Nagaland', 'Manipur', 'Mizoram', 'Tripura', 'Sikkim', 'Kerala', 'Haryana', 'Punjab'])

const el = (name, attrs = {}, parent) => {
  const node = document.createElementNS(SVG, name)
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v)
  if (parent) parent.appendChild(node)
  return node
}
const pathOf = (line, close = false) =>
  line.map(([lon, lat], i) => { const [x, y] = project(lon, lat); return `${i ? 'L' : 'M'}${x.toFixed(1)} ${y.toFixed(1)}` }).join('') + (close ? 'Z' : '')

export class SensorMap {
  constructor(container, tooltip, sim, { onPick } = {}) {
    this.container = container
    this.tooltip = tooltip
    this.sim = sim
    this.onPick = onPick
    this.selected = null
    this.hover = null
    this.timer = 0

    const svg = el('svg', { viewBox: `0 0 ${WIDTH.toFixed(0)} ${HEIGHT.toFixed(0)}`, preserveAspectRatio: 'xMidYMid meet', role: 'img', 'aria-label': 'Map of India with every sensor coloured by its PM2.5 reading' })
    this.svg = svg
    container.appendChild(svg)

    // neighbours and the graticule fade out towards the edges, so the clipped data has no hard frame
    const defs = el('defs', {}, svg)
    const grad = el('radialGradient', { id: 'm-fade', cx: '0.5', cy: '0.5', r: '0.62' }, defs)
    el('stop', { offset: '0.72', 'stop-color': '#fff' }, grad)
    el('stop', { offset: '1', 'stop-color': '#000' }, grad)
    const mask = el('mask', { id: 'm-fade-mask', maskUnits: 'userSpaceOnUse', x: 0, y: 0, width: WIDTH.toFixed(0), height: HEIGHT.toFixed(0) }, defs)
    el('rect', { x: 0, y: 0, width: WIDTH.toFixed(0), height: HEIGHT.toFixed(0), fill: 'url(#m-fade)' }, mask)

    // graticule every 5 degrees, under everything: reads as a survey sheet, not decoration
    const grid = el('g', { class: 'm-grid', mask: 'url(#m-fade-mask)' }, svg)
    for (let lon = 70; lon <= 95; lon += 5) el('path', { d: pathOf([[lon, VIEW.s], [lon, VIEW.n]]) }, grid)
    for (let lat = 10; lat <= 35; lat += 5) el('path', { d: pathOf([[VIEW.w, lat], [VIEW.e, lat]]) }, grid)

    const india = countries.find((c) => c.a3 === 'IND')
    const others = countries.filter((c) => c.a3 !== 'IND')
    const fill = (polys, cls) => el('path', { class: cls, d: polys.map((p) => p.map((r) => pathOf(r, true)).join('')).join(''), 'fill-rule': 'evenodd' }, svg)
    fill(others.flatMap((c) => c.fills), 'm-land-other').setAttribute('mask', 'url(#m-fade-mask)')
    fill(india.fills, 'm-land-india')
    el('path', { class: 'm-states', d: stateLines.map((l) => pathOf(l)).join('') }, svg)
    el('path', { class: 'm-border-other', mask: 'url(#m-fade-mask)', d: others.flatMap((c) => c.lines).map((l) => pathOf(l)).join('') }, svg)
    el('path', { class: 'm-border-india', d: india.lines.map((l) => pathOf(l)).join('') }, svg)

    const stateLabels = el('g', { class: 'm-state-labels', 'aria-hidden': 'true' }, svg)
    for (const [name, lat, lon] of STATES) {
      const [x, y] = project(lon, lat)
      const t = el('text', { x: x.toFixed(1), y: y.toFixed(1), class: SMALL.has(name) ? 'small' : '' }, stateLabels)
      t.textContent = SHORT[name] || name
    }

    this.dots = el('g', { class: 'm-dots' }, svg)
    this.ring = el('circle', { class: 'm-ring', r: 7, visibility: 'hidden' }, svg)

    const cityLabels = el('g', { class: 'm-cities', 'aria-hidden': 'true' }, svg)
    for (const c of CITIES) {
      const [x, y] = project(c.lon, c.lat)
      const t = el('text', { x: (x + 9).toFixed(1), y: (y - 7).toFixed(1) }, cityLabels)
      t.textContent = c.name
    }

    this.buildPillars()
    this.bindEvents()
  }

  // name kept from the 3D map so main.js stays unchanged: rebuild the dots after a fleet resize
  buildPillars() {
    this.dots.replaceChildren()
    const n = this.sim.devices.length
    this.r = n > 900 ? 2.4 : n > 400 ? 3 : 3.8
    this.nodes = this.sim.devices.map((d) => {
      const [x, y] = project(d.lon, d.lat)
      return { x, y, node: el('circle', { cx: x.toFixed(1), cy: y.toFixed(1), r: this.r }, this.dots), key: '' }
    })
    this.paint(true)
  }

  paint(force = false) {
    const devs = this.sim.devices
    for (let i = 0; i < devs.length; i++) {
      const d = devs[i]
      const n = this.nodes[i]
      if (!n) continue
      const pm = d.current ?? d.pm
      const key = d.offline ? 'off' : aqiBand(pm)[1] + (d.flash > 0.2 ? '!' : '')
      if (!force && key === n.key) continue
      n.key = key
      if (d.offline) {
        n.node.setAttribute('class', 'offline')
        n.node.removeAttribute('fill')
      } else {
        n.node.setAttribute('class', key.endsWith('!') ? 'flash' : '')
        n.node.setAttribute('fill', aqiBand(pm)[1])
      }
    }
  }

  bindEvents() {
    const toSvg = (e) => {
      const pt = this.svg.createSVGPoint()
      pt.x = e.clientX
      pt.y = e.clientY
      return pt.matrixTransform(this.svg.getScreenCTM().inverse())
    }
    // nearest sensor within a finger's reach, in screen pixels, so tiny dots are still easy to hit
    const nearest = (e) => {
      const p = toSvg(e)
      const scale = this.svg.getScreenCTM().a || 1
      let best = -1
      let bestD = (14 / scale) ** 2
      for (let i = 0; i < this.nodes.length; i++) {
        const dx = this.nodes[i].x - p.x
        const dy = this.nodes[i].y - p.y
        const dd = dx * dx + dy * dy
        if (dd < bestD) { bestD = dd; best = i }
      }
      return best
    }
    this.svg.addEventListener('pointermove', (e) => {
      const i = nearest(e)
      this.hover = i >= 0 ? i : null
      this.svg.style.cursor = i >= 0 ? 'pointer' : ''
      if (i < 0) { this.tooltip.hidden = true; return }
      const rect = this.container.getBoundingClientRect()
      this.tooltip.style.transform = `translate(${e.clientX - rect.left + 14}px, ${e.clientY - rect.top + 14}px)`
      this.fillTooltip(i)
      this.tooltip.hidden = false
    })
    this.svg.addEventListener('pointerleave', () => { this.hover = null; this.tooltip.hidden = true })
    this.svg.addEventListener('click', (e) => {
      const i = nearest(e)
      if (i >= 0) this.select(i)
    })
  }

  fillTooltip(i) {
    const d = this.sim.devices[i]
    if (!d) return
    const pm = Math.round(d.current ?? d.pm)
    const [, color, band] = aqiBand(pm)
    this.tooltip.replaceChildren()
    const b = document.createElement('b')
    b.textContent = `${d.id} · ${d.city}`
    const line = document.createElement('span')
    if (d.offline) {
      line.textContent = `Offline, buffering ${d.backlog.length} readings`
      this.tooltip.style.setProperty('--band', '#a7b1b6')
    } else {
      line.textContent = `${pm} µg/m³ PM2.5 · ${band}`
      this.tooltip.style.setProperty('--band', color)
    }
    this.tooltip.append(b, line)
  }

  select(index) {
    this.selected = index
    this.onPick?.(index)
  }

  update(dt) {
    if (this.sim.devices.length !== this.nodes.length) this.buildPillars()
    this.timer += dt
    if (this.timer > 0.2) { // colours change at most five times a second
      this.timer = 0
      this.paint()
      if (this.hover != null && !this.tooltip.hidden) this.fillTooltip(this.hover)
    }
    const n = this.selected != null ? this.nodes[this.selected] : null
    if (n) {
      this.ring.setAttribute('cx', n.x.toFixed(1))
      this.ring.setAttribute('cy', n.y.toFixed(1))
      this.ring.setAttribute('visibility', 'visible')
    } else this.ring.setAttribute('visibility', 'hidden')
  }
}
