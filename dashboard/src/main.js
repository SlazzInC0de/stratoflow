import '@fontsource-variable/archivo/standard.css'
import './style.css'
import { Simulation } from './sim.js'
import { SensorMap } from './map3d.js'
import { FlowView } from './flow.js'
import { DevicePanel } from './device.js'

const $ = (sel) => document.querySelector(sel)
const fmt = new Intl.NumberFormat('en-IN')

const sim = new Simulation()
const device = new DevicePanel($('#device'), sim)
const map = new SensorMap($('#map3d'), $('#labels'), sim, { onPick: (i) => device.open(i) })
device.onClose = () => { map.selected = null }
const flow = new FlowView($('#flow'), $('.stages'))

let mode = 'demo'
const live = { received: 0, landed: 0, duplicates: 0, dlq: 0, late: 0, batches: 0, last: 0, eps: 0 }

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
  if (e.type === 'reset') { device.close(); map.buildPillars(); incident(`Fleet resized to ${fmt.format(sim.devices.length)} sensors.`) }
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
    $('.knobs').inert = mode === 'live'
    burstBtn.hidden = mode === 'live'
  })
}

$('#live-form').addEventListener('submit', async (e) => {
  e.preventDefault()
  const status = (msg) => { $('#live-status').textContent = msg }
  status('Connecting.')
  try {
    const { connectLive } = await import('./live.js')
    await connectLive($('#live-url').value, (stats) => {
      for (const k of ['received', 'landed', 'duplicates', 'late']) live[k] += stats[k] || 0
      live.dlq += stats.dead_lettered || 0
      live.batches += 1
      const now = performance.now()
      if (live.last) live.eps = Math.round((stats.received || 0) / ((now - live.last) / 1000))
      live.last = now
      const kinds = [['ok', stats.landed - (stats.late || 0)], ['late', stats.late], ['dup', stats.duplicates], ['bad', stats.dead_lettered]]
      for (const [kind, n] of kinds) for (let i = 0; i < Math.min(n || 0, 40); i++) setTimeout(() => flow.spawn(kind, 0), i * 25)
    }, status)
  } catch (err) {
    status(`Could not connect: ${err.message}. Check the URL and that the app's CORS allows this page.`)
  }
})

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
    const s = mode === 'live'
      ? { sent: live.received, eps: live.eps, duplicates: live.duplicates, landed: live.landed, late: live.late, dlq: live.dlq }
      : { sent: sim.truth.sent, eps: sim.stats.eps, duplicates: sim.stats.duplicates, landed: sim.stats.landed, late: sim.stats.late, dlq: sim.stats.dlq }
    set('#s-sent', s.sent); set('#s-eps', s.eps); set('#s-dups', s.duplicates)
    set('#s-landed', s.landed); set('#s-late', s.late); set('#s-dlq', s.dlq)

    const l = sim.ledger()
    set('#l-truth', l.truth); set('#l-landed', l.landed); set('#l-flight', l.flight); set('#l-dupes', l.dupes)
    const verdict = $('#l-verdict')
    const text = mode === 'live'
      ? 'Live mode: run pipeline.reconcile against the emulator manifest for the ground-truth check.'
      : l.balanced
        ? `Balanced. Every valid reading is landed once or still on its way. Sim time ${sim.simTimeLabel()}.`
        : 'Mismatch between sent and landed readings.'
    if (verdict.textContent !== text) verdict.textContent = text
    verdict.dataset.ok = String(mode === 'live' || l.balanced)
    document.body.classList.toggle('bursting', sim.bursting(now))
  }
  requestAnimationFrame(frame)
}
requestAnimationFrame(frame)

// handy for debugging and for screenshot scripts
window.__stratoflow = { sim, map, device }
