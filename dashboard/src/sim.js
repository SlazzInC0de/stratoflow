// In-browser demo of the same logic as emulator/ and pipeline/ (Python):
// a sensor fleet, fault injection, and a processor that validates, dedups on
// (device, seq), flags late data against a watermark and dead-letters bad packets.
// It is a simulation for the demo; the real pipeline runs in Azure Functions.

export const CITIES = [
  { name: 'Delhi', lat: 28.61, lon: 77.21, base: 115 },
  { name: 'Chandigarh', lat: 30.73, lon: 76.78, base: 70 },
  { name: 'Jaipur', lat: 26.91, lon: 75.79, base: 75 },
  { name: 'Lucknow', lat: 26.85, lon: 80.95, base: 100 },
  { name: 'Patna', lat: 25.59, lon: 85.14, base: 110 },
  { name: 'Kolkata', lat: 22.57, lon: 88.36, base: 72 },
  { name: 'Guwahati', lat: 26.14, lon: 91.74, base: 55 },
  { name: 'Ahmedabad', lat: 23.02, lon: 72.57, base: 62 },
  { name: 'Bhopal', lat: 23.26, lon: 77.41, base: 58 },
  { name: 'Mumbai', lat: 19.08, lon: 72.88, base: 48 },
  { name: 'Pune', lat: 18.52, lon: 73.86, base: 44 },
  { name: 'Hyderabad', lat: 17.39, lon: 78.49, base: 42 },
  { name: 'Bhubaneswar', lat: 20.3, lon: 85.82, base: 45 },
  { name: 'Bengaluru', lat: 12.97, lon: 77.59, base: 34 },
  { name: 'Chennai', lat: 13.08, lon: 80.27, base: 31 },
  { name: 'Kochi', lat: 9.93, lon: 76.27, base: 24 },
]

const AQI = [
  [30, '#2e9e48', 'Good'], [60, '#8cc63e', 'Satisfactory'], [90, '#f2cf1d', 'Moderate'],
  [120, '#f08a1c', 'Poor'], [250, '#e02b20', 'Very poor'], [Infinity, '#9b1b1f', 'Severe'],
]
export const aqiBand = (pm) => AQI.find(([max]) => pm <= max)
export const OFFLINE_COLOR = '#a7b1b6'

// Small seeded RNG so a reload shows the same fleet layout.
function mulberry32(seed) {
  return () => {
    seed |= 0; seed = (seed + 0x6d2b79f5) | 0
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

const STEP_MIN = 5          // each device reports every 5 sim minutes
const LATENESS_MIN = 10     // allowed lateness: two reporting intervals

export class Simulation {
  constructor() {
    this.rng = mulberry32(7)
    this.chaos = { dup: 0.02, reorder: 0.05, late: 0.02, bad: 0.01, drop: 0.002 }
    this.rate = 300
    this.paused = false
    this.burstUntil = 0
    this.listeners = new Set()
    this.reset(600)
  }

  on(fn) { this.listeners.add(fn); return () => this.listeners.delete(fn) }
  emit(evt) { for (const fn of this.listeners) fn(evt) }

  reset(fleetSize) {
    const rng = mulberry32(11)
    this.devices = []
    for (let i = 0; i < fleetSize; i++) {
      const city = CITIES[i % CITIES.length]
      const spread = city.base > 90 ? 0.55 : 0.4
      this.devices.push({
        id: `aq-${String(i).padStart(4, '0')}`,
        index: i,
        city: city.name,
        lat: city.lat + (rng() - 0.5) * spread,
        lon: city.lon + (rng() - 0.5) * spread,
        bias: 0.7 + rng() * 0.6,
        base: city.base,
        pm: city.base,
        seq: 0,
        offline: 0,            // real-time ms until reconnect
        backlog: [],
        history: [],
        lastArrival: 'ok',
        flash: 0,
      })
    }
    this.clock = Date.UTC(2026, 0, 8, 6, 0)   // sim event time (ms)
    this.held = []                              // [releaseAt(ms real), packet]
    this.cursor = 0
    this.carry = 0
    // Processor state
    this.seen = new Map()                       // device -> Set(seq)
    this.maxSeq = new Map()
    this.highWater = 0
    // Ground truth vs pipeline
    this.truth = { sent: 0, uniqueValid: 0, malformed: 0, duplicatesInjected: 0 }
    this.stats = { received: 0, landed: 0, duplicates: 0, dlq: 0, late: 0, outOfOrder: 0, eps: 0 }
    this.landedKeys = new Set()
    this.duplicatesLanded = 0
    this.epsWindow = []
  }

  setFleet(n) { if (n !== this.devices.length) { this.reset(n); this.emit({ type: 'reset' }) } }
  burst(ms = 3500) { this.burstUntil = performance.now() + ms }
  bursting(now) { return now < this.burstUntil }

  rates(now) {
    const c = this.chaos
    if (!this.bursting(now)) return c
    return { dup: Math.max(c.dup, 0.3), reorder: Math.max(c.reorder, 0.25), late: Math.max(c.late, 0.2),
      bad: Math.max(c.bad, 0.12), drop: Math.max(c.drop, 0.03) }
  }

  // --- fleet side -------------------------------------------------------
  nextReading(device) {
    const hour = new Date(this.clock).getUTCHours() + 5.5 // IST
    const cycle = 1 + 0.35 * Math.cos(((hour - 9) / 24) * 2 * Math.PI)
      + 0.25 * Math.cos(((hour - 21) / 12) * 2 * Math.PI)
    const target = device.base * device.bias * cycle
    device.pm += (target - device.pm) * 0.15 + (this.rng() - 0.5) * target * 0.12
    device.pm = Math.max(3, device.pm)
    device.seq += 1
    return { device: device.index, seq: device.seq, value: Math.round(device.pm * 10) / 10, t: this.clock }
  }

  send(packet, now) {
    this.truth.sent += 1
    const r = this.rates(now)
    const roll = this.rng()
    // "late" means delayed by more than the allowed lateness, i.e. 2+ reporting cycles
    const cycleMs = (this.devices.length / this.rate) * 1000
    // no fixed cap: a hold shorter than two cycles would not actually be late
    if (roll < r.late) this.held.push([now + Math.max(1500, cycleMs * (2.5 + this.rng() * 2)), packet])
    else if (roll < r.late + r.reorder) this.held.push([now + 80 + this.rng() * 400, packet])
    else this.arrive(packet, now)
  }

  produce(now, n) {
    const r = this.rates(now)
    for (let i = 0; i < n; i++) {
      const d = this.devices[this.cursor]
      this.cursor = (this.cursor + 1) % this.devices.length
      if (this.cursor === 0) this.clock += STEP_MIN * 60_000 // whole fleet reported: next interval
      const reading = this.nextReading(d)
      let packet
      if (this.rng() < r.bad) {
        packet = { ...reading, bad: true }
        this.truth.malformed += 1
      } else {
        packet = reading
        this.truth.uniqueValid += 1
      }
      const copies = !packet.bad && this.rng() < r.dup ? 2 : 1
      if (copies === 2) this.truth.duplicatesInjected += 1
      if (!d.offline && this.rng() < r.drop) {
        const cycleMs = (this.devices.length / this.rate) * 1000
        d.offline = Math.min(12000, Math.max(3000, cycleMs * (3 + this.rng() * 3)))
        this.emit({ type: 'offline', device: d.index })
      }
      for (let c = 0; c < copies; c++) {
        if (d.offline) { d.backlog.push(packet); this.truth.sent += 1 } else this.send(packet, now)
      }
    }
  }

  // --- pipeline side ----------------------------------------------------
  arrive(packet, now) {
    const s = this.stats
    s.received += 1
    this.epsWindow.push(now)
    const d = this.devices[packet.device]
    if (packet.bad) {
      s.dlq += 1
      this.emit({ type: 'packet', kind: 'bad', device: packet.device })
      return
    }
    let seen = this.seen.get(packet.device)
    if (!seen) { seen = new Set(); this.seen.set(packet.device, seen) }
    if (seen.has(packet.seq)) {
      s.duplicates += 1
      this.emit({ type: 'packet', kind: 'dup', device: packet.device })
      return
    }
    seen.add(packet.seq)
    if (seen.size > 1000) { // keep memory bounded: forget the oldest seqs
      const cut = packet.seq - 800
      for (const q of seen) if (q < cut) seen.delete(q)
    }
    const late = this.highWater && packet.t < this.highWater - LATENESS_MIN * 60_000
    if (packet.t > this.highWater) this.highWater = packet.t
    const prev = this.maxSeq.get(packet.device) || 0
    if (packet.seq < prev) s.outOfOrder += 1
    else this.maxSeq.set(packet.device, packet.seq)
    s.landed += 1
    if (late) s.late += 1
    const key = packet.device * 1e7 + packet.seq
    if (this.landedKeys.has(key)) this.duplicatesLanded += 1
    this.landedKeys.add(key)
    // newest-by-seq reading drives the device display
    if (packet.seq >= prev) {
      d.history.push(packet.value)
      if (d.history.length > 60) d.history.shift()
      d.current = packet.value
    }
    d.lastArrival = late ? 'late' : 'ok'
    if (late) d.flash = 1
    this.emit({ type: 'packet', kind: late ? 'late' : 'ok', device: packet.device })
  }

  // Distinct valid readings sent but not landed yet (held back or in an offline backlog).
  inFlight() {
    const pending = new Set()
    const add = (p) => {
      const key = p.device * 1e7 + p.seq
      if (!p.bad && !this.landedKeys.has(key)) pending.add(key)
    }
    for (const [, p] of this.held) add(p)
    for (const d of this.devices) for (const p of d.backlog) add(p)
    return pending.size
  }

  step(dtMs, now) {
    if (this.paused) return
    // release held packets
    if (this.held.length) {
      const due = []
      this.held = this.held.filter((h) => (h[0] <= now ? (due.push(h[1]), false) : true))
      for (const p of due) this.arrive(p, now)
    }
    // reconnect devices
    for (const d of this.devices) {
      if (!d.offline) continue
      d.offline = Math.max(0, d.offline - dtMs)
      if (!d.offline) {
        const burst = d.backlog
        d.backlog = []
        for (const p of burst) this.arrive(p, now)
        this.emit({ type: 'online', device: d.index, flushed: burst.length })
      }
    }
    // produce new readings
    this.carry += (this.rate * dtMs) / 1000
    const n = Math.floor(this.carry)
    this.carry -= n
    if (n) this.produce(now, n)
    // throughput over the last second
    while (this.epsWindow.length && this.epsWindow[0] < now - 1000) this.epsWindow.shift()
    this.stats.eps = this.epsWindow.length
    for (const d of this.devices) d.flash = Math.max(0, d.flash - dtMs / 900)
  }

  // Unique-key bookkeeping for the ledger: every valid reading must end up landed exactly once.
  ledger() {
    const flight = this.inFlight()
    return {
      truth: this.truth.uniqueValid,
      landed: this.landedKeys.size,
      flight,
      dupes: this.duplicatesLanded,
      balanced: this.landedKeys.size + flight === this.truth.uniqueValid && this.duplicatesLanded === 0,
    }
  }

  simTimeLabel() {
    const d = new Date(this.clock + 5.5 * 3600_000)
    const month = d.toLocaleString('en-IN', { month: 'short', timeZone: 'UTC' })
    return `${d.getUTCDate()} ${month}, ${String(d.getUTCHours()).padStart(2, '0')}:${String(d.getUTCMinutes()).padStart(2, '0')} IST`
  }
}

