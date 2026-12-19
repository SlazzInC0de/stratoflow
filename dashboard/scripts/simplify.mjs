// Douglas-Peucker simplification for [lon, lat] polylines and rings (degrees).
export const TOL = 0.025

export function simplify(pts, tol = TOL) {
  if (pts.length < 4) return pts
  const [fx, fy] = pts[0]
  const [lx, ly] = pts[pts.length - 1]
  if (fx === lx && fy === ly) { // closed ring: split so the chord is not zero length
    const mid = pts.length >> 1
    return [...simplifyOpen(pts.slice(0, mid + 1), tol).slice(0, -1), ...simplifyOpen(pts.slice(mid), tol)]
  }
  return simplifyOpen(pts, tol)
}

export function simplifyOpen(pts, tol) {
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

