// Packet particles travelling down the pipeline rail. Positions come from the
// stage elements in the DOM, so the drawing follows the responsive layout.

const COLORS = { ok: '#1f5fad', late: '#f08a1c', dup: '#6d7c83', bad: '#b8336a' }
const MAX_PER_SEC = 90

export class FlowView {
  constructor(canvas, stagesEl) {
    this.canvas = canvas
    this.ctx = canvas.getContext('2d')
    this.stagesEl = stagesEl
    this.particles = []
    this.budget = 0
    this.reduced = matchMedia('(prefers-reduced-motion: reduce)').matches
    this.ro = new ResizeObserver(() => this.layout())
    this.ro.observe(stagesEl)
    this.layout()
  }

  layout() {
    const dpr = Math.min(devicePixelRatio, 2)
    this.dpr = dpr
    const box = this.stagesEl.getBoundingClientRect()
    this.canvas.width = box.width * dpr
    this.canvas.height = box.height * dpr
    this.canvas.style.width = `${box.width}px`
    this.canvas.style.height = `${box.height}px`
    this.ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
    const pt = (name) => {
      const r = this.stagesEl.querySelector(`[data-stage="${name}"]`).getBoundingClientRect()
      return { x: r.left - box.left + 14, y: r.top - box.top + 22 }
    }
    this.nodes = Object.fromEntries(['sensors', 'hub', 'fn', 'lake', 'dlq'].map((n) => [n, pt(n)]))
  }

  pathFor(kind) {
    const { sensors, hub, fn, lake, dlq } = this.nodes
    if (kind === 'dup') return [sensors, hub, fn]
    if (kind === 'bad') return [sensors, hub, fn, { x: fn.x, y: (fn.y + dlq.y) / 2 }, { x: dlq.x, y: (fn.y + dlq.y) / 2 }, dlq]
    return [sensors, hub, fn, lake]
  }

  spawn(kind, rate) {
    if (this.reduced) return
    // sample routine packets, always show the interesting ones
    const p = kind === 'ok' ? Math.min(1, MAX_PER_SEC / Math.max(rate, 1)) : 1
    if (Math.random() > p) return
    if (this.particles.length > 400) return
    this.particles.push({ kind, path: this.pathFor(kind), t: 0, speed: 0.55 + Math.random() * 0.25, life: 1 })
  }

  draw(dt) {
    const { ctx } = this
    // clear the whole backing store in device pixels, whatever the current transform
    if (Math.min(devicePixelRatio, 2) !== this.dpr) this.layout() // zoom changed: resize the store
    const dpr = this.dpr
    ctx.setTransform(1, 0, 0, 1, 0, 0)
    ctx.clearRect(0, 0, this.canvas.width, this.canvas.height)
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
    if (!this.nodes) return
    const { sensors, fn, lake, dlq } = this.nodes

    // rail
    ctx.strokeStyle = '#9aa7ad'
    ctx.lineWidth = 2
    ctx.beginPath()
    ctx.moveTo(sensors.x, sensors.y)
    ctx.lineTo(lake.x, lake.y)
    ctx.moveTo(fn.x, fn.y)
    ctx.lineTo(fn.x, (fn.y + dlq.y) / 2)
    ctx.lineTo(dlq.x, (fn.y + dlq.y) / 2)
    ctx.lineTo(dlq.x, dlq.y)
    ctx.stroke()
    for (const n of Object.values(this.nodes)) {
      ctx.fillStyle = '#edf0f1'
      ctx.strokeStyle = '#17262e'
      ctx.lineWidth = 2
      ctx.beginPath()
      ctx.arc(n.x, n.y, 6, 0, Math.PI * 2)
      ctx.fill()
      ctx.stroke()
    }

    this.particles = this.particles.filter((p) => p.life > 0)
    for (const p of this.particles) {
      const segs = p.path.length - 1
      p.t = Math.min(segs, p.t + dt * p.speed * 2.2)
      if (p.t >= segs) p.life -= dt * (p.kind === 'dup' ? 2.5 : 4)
      const i = Math.min(segs - 1, Math.floor(p.t))
      const f = p.t - i
      const a = p.path[i]
      const b = p.path[i + 1]
      const x = a.x + (b.x - a.x) * f
      const y = a.y + (b.y - a.y) * f
      ctx.globalAlpha = Math.max(0, p.life)
      ctx.fillStyle = COLORS[p.kind]
      ctx.beginPath()
      if (p.kind === 'dup' && p.t >= segs) {
        // dropped at the Function: draw a small cross
        ctx.strokeStyle = COLORS.dup
        ctx.lineWidth = 2
        ctx.moveTo(x - 5, y - 5); ctx.lineTo(x + 5, y + 5)
        ctx.moveTo(x + 5, y - 5); ctx.lineTo(x - 5, y + 5)
        ctx.stroke()
      } else {
        ctx.arc(x, y, p.kind === 'ok' ? 3 : 4, 0, Math.PI * 2)
        ctx.fill()
      }
    }
    ctx.globalAlpha = 1
  }
}
