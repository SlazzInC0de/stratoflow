import '@fontsource-variable/archivo/standard.css'
import './style.css'
import { Simulation } from './sim.js'
import { SensorMap } from './map2d.js'
import { FlowView } from './flow.js'
import { DevicePanel } from './device.js'

const $ = (sel) => document.querySelector(sel)
const fmt = new Intl.NumberFormat('en-IN')

const sim = new Simulation()
const device = new DevicePanel($('#device'), sim)
const picker = $('#sensor-pick')
const map = new SensorMap($('#map2d'), $('#tip'), sim, {
  onPick: (i) => { device.open(i); picker.value = String(i) },
})
device.onClose = () => { map.selected = null; picker.value = '' }

// Keyboard and screen-reader route to every sensor, grouped by city.
function fillPicker() {
  const byCity = new Map()
  for (const d of sim.devices) {
    if (!byCity.has(d.city)) byCity.set(d.city, [])
    byCity.get(d.city).push(d)
  }
  picker.replaceChildren(new Option('Choose a sensor', ''))
  for (const [city, list] of byCity) {
    const group = document.createElement('optgroup')
    group.label = city
    for (const d of list) group.append(new Option(d.id, String(d.index)))
    picker.append(group)
  }
}
fillPicker()
picker.addEventListener('change', () => {
  if (picker.value === '') device.close()
  else map.select(Number(picker.value))
})
const flow = new FlowView($('#flow'), $('.stages'))

let mode = 'demo'
let connection = null
const live = { received: 0, landed: 0, duplicates: 0, dlq: 0, late: 0, batches: 0, eps: 0, window: [], lastAt: null }

async function disconnect() {
  const c = connection
  connection = null
  if (c) await c.stop().catch(() => {})
}

const feedEl = $('#feed')
function incident(text, kind = '') {
  feedEl.querySelector('.empty')?.remove()
  const li = document.createElement('li')
  li.dataset.kind = kind
  const time = document.createElement('time')
  time.textContent = sim.simTimeLabel().split(', ')[1].replace(' IST', '')
  li.append(time, document.createTextNode(text))
  feedEl.prepend(li)
  while (feedEl.children.length > 4) feedEl.lastElementChild.remove()
}

sim.on((e) => {
  if (e.type === 'packet' && mode === 'demo') flow.spawn(e.kind, sim.stats.eps)
  if (e.type === 'reset') {
    device.close()
    map.buildPillars()
    fillPicker()
    incident(`Fleet resized to ${fmt.format(sim.devices.length)} sensors.`)
  }
  if (e.type === 'offline') incident(`${sim.devices[e.device].id} in ${sim.devices[e.device].city} lost its link and is buffering.`, 'offline')
  if (e.type === 'online' && e.flushed) {
    incident(`${sim.devices[e.device].id} reconnected and sent ${e.flushed} buffered readings at once.`, 'online')
  }
})

// --- chaos controls --------------------------------------------------------
const knobs = {
  fleet: (v) => sim.setFleet(v),
  rate: (v) => { sim.rate = v },
  dup: (v) => { sim.chaos.dup = v / 100 },
  reorder: (v) => { sim.chaos.reorder = v / 100 },
  late: (v) => { sim.chaos.late = v / 100 },
  bad: (v) => { sim.chaos.bad = v / 100 },
  drop: (v) => { sim.chaos.drop = v / 100 },
}
for (const [name, apply] of Object.entries(knobs)) {
  const input = $(`#k-${name}`)
  const out = $(`#o-${name}`)
  const sync = () => {
    const v = Number(input.value)
    out.textContent = name === 'drop' ? v.toFixed(1) : fmt.format(v)
    apply(v)
  }
  input.addEventListener('input', sync)
  sync()
}

// one-click scenarios: each sets the sliders, so the numbers they produce are the same as dragging them
const PRESETS = {
  normal: { name: 'Normal', dup: 2, reorder: 5, late: 2, bad: 1, drop: 0.2 },
  dupes: { name: 'Duplicate storm', dup: 25, reorder: 5, late: 2, bad: 1, drop: 0.2 },
  late: { name: 'Late and reordered', dup: 2, reorder: 25, late: 20, bad: 1, drop: 0.2 },
  network: { name: 'Network dropouts', dup: 2, reorder: 5, late: 2, bad: 1, drop: 2.5 },
  bad: { name: 'Corrupt payloads', dup: 2, reorder: 5, late: 2, bad: 15, drop: 0.2 },
  all: { name: 'Everything at once', dup: 25, reorder: 25, late: 20, bad: 15, drop: 2.5 },
}
const presetBtns = document.querySelectorAll('[data-preset]')
let applyingPreset = false
for (const btn of presetBtns) {
  btn.addEventListener('click', () => {
    const p = PRESETS[btn.dataset.preset]
    applyingPreset = true
    for (const k of ['dup', 'reorder', 'late', 'bad', 'drop']) {
      const input = $(`#k-${k}`)
      input.value = String(p[k])
      input.dispatchEvent(new Event('input'))
    }
    applyingPreset = false
    for (const b of presetBtns) b.setAttribute('aria-pressed', String(b === btn))
    incident(`Scenario: ${p.name}. Duplicates ${p.dup}%, reordered ${p.reorder}%, late ${p.late}%, malformed ${p.bad}%, dropouts ${p.drop}%.`, btn.dataset.preset === 'normal' ? '' : 'burst')
  })
}
for (const k of ['dup', 'reorder', 'late', 'bad', 'drop']) {
  $(`#k-${k}`).addEventListener('input', () => {
    if (!applyingPreset) for (const b of presetBtns) b.setAttribute('aria-pressed', 'false')
  })
}

const burstBtn = $('#burst')
burstBtn.addEventListener('click', () => {
  sim.burst()
  const before = { ...sim.stats }
  incident('Chaos burst started: 30% duplicates, 20% late, 12% malformed for 3.5 s.', 'burst')
  setTimeout(() => incident(`Burst over. ${fmt.format(sim.stats.duplicates - before.duplicates)} duplicates dropped, `
    + `${fmt.format(sim.stats.dlq - before.dlq)} dead-lettered, 0 duplicates landed.`, 'burst'), 3600)
  burstBtn.disabled = true
  burstBtn.textContent = 'Burst running'
  setTimeout(() => { burstBtn.disabled = false; burstBtn.textContent = 'Inject a chaos burst' }, 3500)
})
const pauseBtn = $('#pause')
pauseBtn.addEventListener('click', () => {
  sim.paused = !sim.paused
  pauseBtn.textContent = sim.paused ? 'Resume' : 'Pause'
})

// --- mode switch ------------------------------------------------------------
for (const btn of document.querySelectorAll('[data-mode]')) {
  btn.addEventListener('click', () => {
    mode = btn.dataset.mode
    for (const b of document.querySelectorAll('[data-mode]')) b.setAttribute('aria-checked', String(b === btn))
    document.body.dataset.mode = mode
    $('#live-form').hidden = mode !== 'live'
    $('#recorded').hidden = mode !== 'live' || live.batches > 0
    for (const b of presetBtns) b.disabled = mode === 'live'
    $('.knobs').inert = mode === 'live'
    burstBtn.hidden = mode === 'live'
    if (mode === 'demo' && connection) {
      disconnect()
      $('#live-status').textContent = 'Disconnected. Switch back to Live Azure to connect again.'
    }
  })
}

// Prefill the Function URL: ?fn=... wins, then the value baked in at build time.
{
  const preset = new URLSearchParams(location.search).get('fn') || import.meta.env.VITE_FUNCTION_URL
  if (preset) $('#live-url').value = preset
}

$('#live-form').addEventListener('submit', async (e) => {
  e.preventDefault()
  const status = (msg, state) => {
    const el = $('#live-status')
    el.textContent = msg
    el.dataset.state = state || (msg.startsWith('Connected') ? 'ok' : msg.startsWith('Reconnecting') || msg.startsWith('Connecting') ? 'busy' : msg.startsWith('Disconnected') ? 'idle' : 'error')
  }
  await disconnect() // one connection at a time, or every batch would be counted twice
  Object.assign(live, { received: 0, landed: 0, duplicates: 0, dlq: 0, late: 0, batches: 0, eps: 0, window: [], lastAt: null })
  status('Connecting.')
  try {
    const { connectLive } = await import('./live.js')
    connection = await connectLive($('#live-url').value, (stats) => {
      if (mode !== 'live') return
      for (const k of ['received', 'landed', 'duplicates', 'late']) live[k] += stats[k] || 0
      live.dlq += stats.dead_lettered || 0
      live.batches += 1
      live.lastAt = new Date()
      $('#recorded').hidden = true
      live.window.push([performance.now(), stats.received || 0])
      const kinds = [['ok', stats.landed - (stats.late || 0)], ['late', stats.late], ['dup', stats.duplicates], ['bad', stats.dead_lettered]]
      for (const [kind, n] of kinds) for (let i = 0; i < Math.min(n || 0, 40); i++) setTimeout(() => flow.spawn(kind, 0), i * 25)
    }, status)
  } catch (err) {
    status(`Could not reach Azure (${err.message}). The Function app is probably paused to save credits; the recorded run above shows what it does when it is on.`, 'error')
  }
})

// packets per second over the last 10 s of live batches
function liveRate(now) {
  live.window = live.window.filter(([t]) => t > now - 10_000)
  return Math.round(live.window.reduce((sum, [, n]) => sum + n, 0) / 10)
}

// --- render loop -------------------------------------------------------------
const set = (id, v) => { const el = $(id); const s = fmt.format(v); if (el.textContent !== s) el.textContent = s }
let last = performance.now()
let uiTimer = 0

function frame(now) {
  const dt = Math.min(0.1, (now - last) / 1000)
  last = now
  sim.step(dt * 1000, now)
  map.update(dt)
  device.update(dt, now / 1000)
  flow.draw(dt)

  uiTimer += dt
  if (uiTimer > 0.15) {
    uiTimer = 0
    // live numbers are a dash until Azure has sent a batch: no data is not the same as zero
    const noData = mode === 'live' && live.batches === 0
    const s = mode === 'live'
      ? { sent: live.received, eps: liveRate(now), duplicates: live.duplicates, landed: live.landed, late: live.late, dlq: live.dlq }
      : { sent: sim.truth.sent, eps: sim.stats.eps, duplicates: sim.stats.duplicates, landed: sim.stats.landed, late: sim.stats.late, dlq: sim.stats.dlq }
    for (const [id, v] of [['#s-sent', s.sent], ['#s-eps', s.eps], ['#s-dups', s.duplicates], ['#s-landed', s.landed], ['#s-late', s.late], ['#s-dlq', s.dlq]]) {
      if (noData) { const el = $(id); if (el.textContent !== '—') el.textContent = '—' } else set(id, v)
    }
    const source = $('#source')
    const srcText = mode === 'demo'
      ? (sim.paused ? 'Source: in-browser simulation, paused' : 'Source: in-browser simulation of the pipeline')
      : live.lastAt
        ? `Source: Azure, last batch at ${live.lastAt.toLocaleTimeString('en-IN')}`
        : connection ? 'Source: Azure, connected, waiting for the first batch' : 'Source: Azure, not connected'
    if (source.textContent !== srcText) source.textContent = srcText
    source.dataset.kind = mode === 'demo' ? 'sim' : live.lastAt ? 'live' : 'none'

    const l = sim.ledger()
    set('#l-truth', l.truth); set('#l-landed', l.landed); set('#l-flight', l.flight); set('#l-dupes', l.dupes)
    const eq = $('#l-eq')
    const badge = $('#l-badge')
    const eqText = mode === 'live'
      ? 'Checked offline against the manifest'
      : `${fmt.format(l.landed)} landed + ${fmt.format(l.flight)} in flight ${l.landed + l.flight === l.truth ? '=' : '≠'} ${fmt.format(l.truth)} sent`
    if (eq.textContent !== eqText) eq.textContent = eqText
    const ok = mode === 'live' ? 'neutral' : l.truth === 0 ? 'neutral' : String(l.balanced)
    const badgeText = ok === 'neutral' ? (mode === 'live' ? 'Not live' : 'Waiting') : ok === 'true' ? 'Balanced' : 'Mismatch'
    if (badge.textContent !== badgeText) badge.textContent = badgeText
    badge.dataset.ok = ok
    const verdict = $('#l-verdict')
    const text = mode === 'live'
      ? 'Live mode: run pipeline.reconcile against the emulator manifest for the ground-truth check.'
      : l.balanced
        ? `Balanced. Every valid reading is landed once or still on its way. Sim time ${sim.simTimeLabel()}.`
        : 'Mismatch between sent and landed readings.'
    if (verdict.textContent !== text) verdict.textContent = text
    verdict.dataset.ok = mode === 'live' ? 'neutral' : String(l.balanced)
    document.body.classList.toggle('bursting', sim.bursting(now))
  }
  requestAnimationFrame(frame)
}
requestAnimationFrame(frame)

// handy for debugging and for screenshot scripts
window.__stratoflow = { sim, map, device }
