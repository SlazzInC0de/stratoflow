import * as THREE from 'three'
import { aqiBand, OFFLINE_COLOR } from './sim.js'

// A low-poly outdoor air-quality monitor: louvred radiation shield on a pole,
// a sensor box with a status LED and a small antenna. Built from primitives,
// so there is no model file to load.
function buildMonitor() {
  const g = new THREE.Group()
  const white = new THREE.MeshStandardMaterial({ color: 0xf3f5f5, roughness: 0.6 })
  const grey = new THREE.MeshStandardMaterial({ color: 0x6d7c83, roughness: 0.5, metalness: 0.4 })
  const dark = new THREE.MeshStandardMaterial({ color: 0x2a3940, roughness: 0.7 })

  const pole = new THREE.Mesh(new THREE.CylinderGeometry(0.06, 0.06, 2.4, 12), grey)
  pole.position.y = -0.6
  g.add(pole)

  // stacked louvres of the radiation shield
  for (let i = 0; i < 6; i++) {
    const plate = new THREE.Mesh(new THREE.CylinderGeometry(0.42 - i * 0.015, 0.46 - i * 0.015, 0.07, 28), white)
    plate.position.y = 0.75 + i * 0.13
    g.add(plate)
  }
  const cap = new THREE.Mesh(new THREE.CylinderGeometry(0.2, 0.4, 0.12, 28), white)
  cap.position.y = 1.56
  g.add(cap)

  const box = new THREE.Mesh(new THREE.BoxGeometry(0.7, 0.5, 0.32), white)
  box.position.set(0, 0.2, 0.1)
  g.add(box)
  const panel = new THREE.Mesh(new THREE.BoxGeometry(0.5, 0.28, 0.01), dark)
  panel.position.set(-0.03, 0.22, 0.265)
  g.add(panel)

  const led = new THREE.Mesh(new THREE.SphereGeometry(0.045, 16, 16),
    new THREE.MeshStandardMaterial({ color: 0x2e9e48, emissive: 0x2e9e48, emissiveIntensity: 1.4 }))
  led.position.set(0.27, 0.33, 0.27)
  g.add(led)

  const antenna = new THREE.Mesh(new THREE.CylinderGeometry(0.015, 0.015, 0.5, 8), dark)
  antenna.position.set(0.28, 0.7, 0)
  g.add(antenna)
  const tip = new THREE.Mesh(new THREE.SphereGeometry(0.03, 10, 10), dark)
  tip.position.set(0.28, 0.95, 0)
  g.add(tip)

  const bracket = new THREE.Mesh(new THREE.BoxGeometry(0.12, 0.12, 0.2), grey)
  bracket.position.set(0, 0.2, -0.08)
  g.add(bracket)

  g.position.y = -0.35
  return { group: g, led }
}

export class DevicePanel {
  constructor(root, sim) {
    this.root = root
    this.sim = sim
    this.index = null
    this.canvasHost = root.querySelector('#device3d')
    this.spark = root.querySelector('#spark')
    this.reduced = matchMedia('(prefers-reduced-motion: reduce)').matches

    this.renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true })
    this.renderer.setPixelRatio(Math.min(devicePixelRatio, 2))
    this.canvasHost.appendChild(this.renderer.domElement)
    this.scene = new THREE.Scene()
    this.camera = new THREE.PerspectiveCamera(30, 1, 0.1, 50)
    this.camera.position.set(2.2, 1.6, 4.4)
    this.camera.lookAt(0, 0.35, 0)
    this.scene.add(new THREE.HemisphereLight(0xffffff, 0x95a2a8, 1.8))
    const key = new THREE.DirectionalLight(0xffffff, 1.8)
    key.position.set(3, 4, 5)
    this.scene.add(key)
    const { group, led } = buildMonitor()
    this.model = group
    this.led = led
    this.scene.add(group)

    this.ro = new ResizeObserver(() => this.fit())
    this.ro.observe(this.canvasHost)
    root.querySelector('.device-close').addEventListener('click', () => this.close())
    addEventListener('keydown', (e) => { if (e.key === 'Escape') this.close() })
  }

  fit() {
    const { clientWidth: w, clientHeight: h } = this.canvasHost
    if (!w || !h) return
    this.renderer.setSize(w, h, false)
    this.camera.aspect = w / h
    this.camera.updateProjectionMatrix()
  }

  open(index) {
    this.index = index
    this.root.hidden = false
    this.fit()
    this.root.querySelector('.device-close').focus({ preventScroll: true })
  }

  close() {
    this.index = null
    this.root.hidden = true
    this.onClose?.()
  }

  update(dt, t) {
    if (this.index == null) return
    const d = this.sim.devices[this.index]
    if (!d) return this.close()
    const pm = d.current ?? d.pm
    const [, color, label] = aqiBand(pm)
    const ledColor = d.offline ? OFFLINE_COLOR : d.lastArrival === 'late' ? '#f08a1c' : '#2e9e48'
    this.led.material.color.set(ledColor)
    this.led.material.emissive.set(ledColor)
    this.led.material.emissiveIntensity = d.offline ? 0.1 : 1 + 0.6 * Math.sin(t * 6)
    if (!this.reduced) this.model.rotation.y += dt * 0.35
    this.renderer.render(this.scene, this.camera)

    this.root.querySelector('#device-name').textContent = d.id
    this.root.querySelector('#device-meta').textContent =
      `${d.city}, ${d.lat.toFixed(2)}° N ${d.lon.toFixed(2)}° E, reading #${d.seq}`
    const value = this.root.querySelector('#device-value')
    value.textContent = pm.toFixed(1)
    value.style.setProperty('--band', color)
    this.root.querySelector('#device-state').textContent = d.offline
      ? `Offline. Buffering ${d.backlog.length} readings to send on reconnect.`
      : d.lastArrival === 'late'
        ? `${label}. Last reading arrived late and was filed under its real time.`
        : `${label}. Reporting on time.`
    this.drawSpark(d.history)
  }

  drawSpark(values) {
    const c = this.spark
    const ctx = c.getContext('2d')
    const w = c.width
    const h = c.height
    ctx.clearRect(0, 0, w, h)
    if (values.length < 2) return
    const max = Math.max(60, ...values) * 1.1
    // AQI bands behind the line, each only between its own limits
    let floor = 0
    for (const [limit, col] of [[30, '#2e9e48'], [60, '#8cc63e'], [90, '#f2cf1d'], [120, '#f08a1c'],
      [250, '#e02b20'], [Infinity, '#9b1b1f']]) {
      if (floor >= max) break
      const top = Math.min(limit, max)
      const yTop = h - (top / max) * h
      const yBottom = h - (floor / max) * h
      ctx.fillStyle = col + '24'
      ctx.fillRect(0, yTop, w, yBottom - yTop)
      floor = limit
    }
    ctx.beginPath()
    values.forEach((v, i) => {
      const x = (i / 59) * w
      const y = h - (v / max) * h
      i ? ctx.lineTo(x, y) : ctx.moveTo(x, y)
    })
    ctx.strokeStyle = '#17262e'
    ctx.lineWidth = 3
    ctx.lineJoin = 'round'
    ctx.stroke()
  }
}
