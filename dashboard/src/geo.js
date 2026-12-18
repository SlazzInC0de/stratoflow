export const BOX = { w: 64, e: 99, s: 5, n: 38 }

// Sutherland-Hodgman clip of a [lon, lat] ring against BOX (a convex window).
export function clipRing(ring) {
  // Sutherland-Hodgman against the bounding box (convex clip window).
  const edges = [
    [(p) => p[0] >= BOX.w, (a, b) => [BOX.w, a[1] + ((b[1] - a[1]) * (BOX.w - a[0])) / (b[0] - a[0])]],
    [(p) => p[0] <= BOX.e, (a, b) => [BOX.e, a[1] + ((b[1] - a[1]) * (BOX.e - a[0])) / (b[0] - a[0])]],
    [(p) => p[1] >= BOX.s, (a, b) => [a[0] + ((b[0] - a[0]) * (BOX.s - a[1])) / (b[1] - a[1]), BOX.s]],
    [(p) => p[1] <= BOX.n, (a, b) => [a[0] + ((b[0] - a[0]) * (BOX.n - a[1])) / (b[1] - a[1]), BOX.n]],
  ]
  let out = ring
  for (const [inside, cross] of edges) {
    const input = out
    out = []
    if (!input.length) break
    let prev = input[input.length - 1]
    for (const cur of input) {
      if (inside(cur)) {
        if (!inside(prev)) out.push(cross(prev, cur))
        out.push(cur)
      } else if (inside(prev)) out.push(cross(prev, cur))
      prev = cur
    }
  }
  return out
}
