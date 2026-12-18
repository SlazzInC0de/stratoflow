import * as THREE from 'three'
import { OrbitControls } from 'three/examples/jsm/controls/OrbitControls.js'
import { BOX } from './geo.js'
import countries from './land-subcontinent.json'
import { Line2 } from 'three/examples/jsm/lines/Line2.js'
import { LineMaterial } from 'three/examples/jsm/lines/LineMaterial.js'
import { LineGeometry } from 'three/examples/jsm/lines/LineGeometry.js'
import { CITIES, aqiBand, OFFLINE_COLOR } from './sim.js'

// Country shapes and borders as recognised by India (Natural Earth's India
// point-of-view dataset), pre-clipped and simplified by scripts/build-land.mjs.
const CENTER = { lon: 81.5, lat: 22 }
const K = 1 // world units per degree

export const project = (lon, lat) =>
  new THREE.Vector3((lon - CENTER.lon) * K, 0, -(lat - CENTER.lat) * K)

const toShapePt = ([lon, lat]) => {
  const v = project(lon, lat)
  return new THREE.Vector2(v.x, -v.z)
}

function landGeometry(polys) {
  const shapes = []
  for (const poly of polys) {
    if (poly[0].length < 3) continue
    const shape = new THREE.Shape(poly[0].map(toShapePt))
    for (const h of poly.slice(1)) if (h.length >= 3) shape.holes.push(new THREE.Path(h.map(toShapePt)))
    shapes.push(shape)
  }
  const g = new THREE.ExtrudeGeometry(shapes, { depth: 0.35, bevelEnabled: false })
  g.rotateX(-Math.PI / 2)
  g.translate(0, -0.35, 0)
  return g
}

export class SensorMap {
  constructor(container, labelLayer, sim, { onPick } = {}) {
    this.container = container
    this.labelLayer = labelLayer
    this.sim = sim
    this.onPick = onPick
    this.reduced = matchMedia('(prefers-reduced-motion: reduce)').matches

    this.renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true, preserveDrawingBuffer: true })
    this.renderer.setPixelRatio(Math.min(devicePixelRatio, 2))
    this.renderer.shadowMap.enabled = true
    this.renderer.shadowMap.type = THREE.PCFShadowMap
    container.appendChild(this.renderer.domElement)

    this.scene = new THREE.Scene()
    this.scene.fog = new THREE.Fog(0xd9dfe2, 40, 85)
    this.camera = new THREE.PerspectiveCamera(36, 1, 0.1, 200)
    this.camera.position.set(3, 32, 31)

    this.controls = new OrbitControls(this.camera, this.renderer.domElement)
    this.controls.target.set(0, 0, 2.5)
    this.controls.enableDamping = true
    this.controls.minDistance = 16
    this.controls.maxDistance = 60
    this.controls.maxPolarAngle = Math.PI * 0.42
    this.controls.enablePan = false

    this.scene.add(new THREE.HemisphereLight(0xf4f7f8, 0x8a979d, 1.6))
    const sun = new THREE.DirectionalLight(0xfff6e8, 2.2)
    sun.position.set(-14, 26, 10)
    sun.castShadow = true
    sun.shadow.mapSize.set(2048, 2048)
    Object.assign(sun.shadow.camera, { left: -24, right: 24, top: 24, bottom: -24, near: 1, far: 70 })
    sun.shadow.camera.updateProjectionMatrix()
    this.scene.add(sun)

    const sea = new THREE.Mesh(new THREE.PlaneGeometry(140, 140),
      new THREE.MeshStandardMaterial({ color: 0xc8d1d5, roughness: 1 }))
    sea.rotation.x = -Math.PI / 2
    sea.position.y = -0.36
    sea.receiveShadow = true
    this.scene.add(sea)

    // India in the lightest tone, neighbours a step darker, borders on top
    const india = countries.find((c) => c.a3 === 'IND')
    const others = countries.filter((c) => c.a3 !== 'IND')
    const landMat = (color) => new THREE.MeshStandardMaterial({ color, roughness: 0.95 })
    for (const [polys, color] of [[india.fills, 0xf6f7f6], [others.flatMap((c) => c.fills), 0xdde3e5]]) {
      const mesh = new THREE.Mesh(landGeometry(polys), landMat(color))
      mesh.receiveShadow = true
      this.scene.add(mesh)
    }
    this.borderMats = []
    const addLines = (lines, color, width, opacity) => {
      const mat = new LineMaterial({ color, linewidth: width, transparent: opacity < 1, opacity })
      this.borderMats.push(mat)
      for (const line of lines) {
        const geo = new LineGeometry()
        geo.setPositions(line.flatMap(([lon, lat]) => { const v = project(lon, lat); return [v.x, 0.01, v.z] }))
        this.scene.add(new Line2(geo, mat))
      }
    }
    addLines(others.flatMap((c) => c.lines), 0x7d8b91, 1, 0.8)
    addLines(india.lines, 0x17262e, 1.8, 1)

    // faint lat/lon grid at 5 degrees: reads as a survey sheet, not decoration
    const grid = new THREE.Group()
    const mat = new THREE.LineBasicMaterial({ color: 0x9aa7ad, transparent: true, opacity: 0.35 })
    for (let lon = 65; lon <= 95; lon += 5) {
      grid.add(new THREE.Line(new THREE.BufferGeometry().setFromPoints(
        [project(lon, BOX.s), project(lon, BOX.n)]), mat))
    }
    for (let lat = 5; lat <= 35; lat += 5) {
      grid.add(new THREE.Line(new THREE.BufferGeometry().setFromPoints(
        [project(BOX.w, lat), project(BOX.e, lat)]), mat))
    }
    grid.position.y = -0.34
    this.scene.add(grid)

    this.raycaster = new THREE.Raycaster()
    this.pointer = new THREE.Vector2()
    this.color = new THREE.Color()
    this.dummy = new THREE.Object3D()
    this.selected = null

    this.buildPillars()
    this.buildLabels()
    this.bindEvents()
    this.resize()
  }

  buildPillars() {
    if (this.pillars) {
      this.scene.remove(this.pillars)
      this.pillars.geometry.dispose()
      this.pillars.material.dispose()
      this.pillars.dispose()
    }
    const n = this.sim.devices.length
    const size = n > 900 ? 0.16 : n > 400 ? 0.2 : 0.26
    const geo = new THREE.BoxGeometry(size, 1, size)
    geo.translate(0, 0.5, 0)
    const mat = new THREE.MeshStandardMaterial({ roughness: 0.55, metalness: 0.05 })
    this.pillars = new THREE.InstancedMesh(geo, mat, n)
    this.pillars.castShadow = true
    this.pillars.instanceMatrix.setUsage(THREE.DynamicDrawUsage)
    this.heights = new Float32Array(n).fill(0.05)
    this.scene.add(this.pillars)
    if (this.selectRing) {
      this.selectRing.removeFromParent()
      this.selectRing.geometry.dispose()
      this.selectRing.material.dispose()
    }
    this.selectRing = new THREE.Mesh(new THREE.RingGeometry(0.32, 0.42, 32),
      new THREE.MeshBasicMaterial({ color: 0x17262e, side: THREE.DoubleSide }))
    this.selectRing.rotation.x = -Math.PI / 2
    this.selectRing.visible = false
    this.scene.add(this.selectRing)
  }

  buildLabels() {
    this.labelLayer.replaceChildren()
    this.labels = CITIES.map((c) => {
      const el = document.createElement('span')
      el.textContent = c.name
      this.labelLayer.appendChild(el)
      return { el, pos: project(c.lon, c.lat).setY(0.1) }
    })
  }

  bindEvents() {
    this.ro = new ResizeObserver(() => this.resize())
    this.ro.observe(this.container)
    let down = null
    const el = this.renderer.domElement
    el.addEventListener('pointerdown', (e) => { down = [e.clientX, e.clientY] })
    el.addEventListener('pointerup', (e) => {
      if (!down || Math.hypot(e.clientX - down[0], e.clientY - down[1]) > 5) return
      const rect = el.getBoundingClientRect()
      this.pointer.set(((e.clientX - rect.left) / rect.width) * 2 - 1, -((e.clientY - rect.top) / rect.height) * 2 + 1)
      this.raycaster.setFromCamera(this.pointer, this.camera)
      const hit = this.raycaster.intersectObject(this.pillars)[0]
      if (hit) this.select(hit.instanceId)
    })
  }

  select(index) {
    this.selected = index
    this.onPick?.(index)
  }

  resize() {
    const { clientWidth: w, clientHeight: h } = this.container
    if (!w || !h) return
    this.renderer.setSize(w, h, false)
    for (const m of this.borderMats || []) m.resolution.set(w, h)
    this.camera.aspect = w / h
    this.camera.fov = w / h < 1 ? 50 : 36
    this.camera.updateProjectionMatrix()
  }

  update(dt) {
    const devs = this.sim.devices
    if (devs.length !== this.heights.length) this.buildPillars()
    const ease = this.reduced ? 1 : Math.min(1, dt * 6)
    for (let i = 0; i < devs.length; i++) {
      const d = devs[i]
      const pm = d.current ?? d.pm
      const target = d.offline ? 0.06 : Math.max(0.08, Math.min(pm / 38, 9))
      this.heights[i] += (target - this.heights[i]) * ease
      const p = project(d.lon, d.lat)
      this.dummy.position.set(p.x, 0, p.z)
      this.dummy.scale.set(1, this.heights[i], 1)
      this.dummy.updateMatrix()
      this.pillars.setMatrixAt(i, this.dummy.matrix)
      this.color.set(d.offline ? OFFLINE_COLOR : aqiBand(pm)[1])
      if (d.flash > 0) this.color.lerp(new THREE.Color(0xffffff), d.flash * 0.6)
      this.pillars.setColorAt(i, this.color)
    }
    this.pillars.instanceMatrix.needsUpdate = true
    if (this.pillars.instanceColor) this.pillars.instanceColor.needsUpdate = true

    if (this.selected != null && devs[this.selected]) {
      const d = devs[this.selected]
      const p = project(d.lon, d.lat)
      this.selectRing.position.set(p.x, 0.02, p.z)
      this.selectRing.visible = true
    } else this.selectRing.visible = false

    this.controls.update()
    this.renderer.render(this.scene, this.camera)
    this.placeLabels()
  }

  placeLabels() {
    const { clientWidth: w, clientHeight: h } = this.container
    const v = new THREE.Vector3()
    for (const { el, pos } of this.labels) {
      v.copy(pos).project(this.camera)
      const visible = v.z < 1 && Math.abs(v.x) < 1.05 && Math.abs(v.y) < 1.05
      el.style.opacity = visible ? '' : '0'
      el.style.transform = `translate(${((v.x + 1) / 2) * w}px, ${((1 - v.y) / 2) * h}px)`
    }
  }
}
