// HOW MUCH THE PAGE ASKS OF THE CARD A FRAME, for the log (see meter.ts):
// its calls to it, and how many of them draw. On a phone each call costs
// the card more than the pixels it draws (see scene.ts headsDraw) - so the
// count says more than the picture's size does. And the faces drawn: a
// phone's card spends as long on a face over a pixel or two as on one over
// a dozen (see men.ts LOD_TALL). Only with the meter on: each call gone
// through a count first.

export type GlCount = { calls: number; draws: number; faces: number };

// The faces a draw asks for: `mode` (TRIANGLES, TRIANGLE_STRIP, _FAN), so
// many points, so many times over.
const facesOf = (a: unknown[], k: string) => {
	const count = Number(
		k.startsWith("drawArrays") ? a[2] : k === "drawRangeElements" ? a[3] : a[1],
	);
	const times = k.endsWith("Instanced")
		? Number(a[k.startsWith("drawArrays") ? 3 : 4])
		: 1;
	const each =
		a[0] === 4
			? Math.floor(count / 3)
			: a[0] === 5 || a[0] === 6
				? count - 2
				: 0;
	return Number.isFinite(each) && Number.isFinite(times)
		? Math.max(0, each) * times
		: 0;
};

// (Each card's count, if it is counted: see scene.ts, its faces by part.)
const counts = new WeakMap<WebGL2RenderingContext, GlCount>();
export const countOf = (gl: WebGL2RenderingContext) => counts.get(gl);

export const glCounted = (gl: WebGL2RenderingContext): GlCount => {
	const n: GlCount = { calls: 0, draws: 0, faces: 0 };
	counts.set(gl, n);
	const own = gl as unknown as Record<string, unknown>;
	const seen = new Set<string>();
	for (
		let p = Object.getPrototypeOf(gl) as object | null;
		p && p !== Object.prototype;
		p = Object.getPrototypeOf(p) as object | null
	) {
		for (const k of Object.getOwnPropertyNames(p)) {
			const d = Object.getOwnPropertyDescriptor(p, k);
			if (
				seen.has(k) ||
				k === "constructor" ||
				!d ||
				typeof d.value !== "function"
			) {
				continue;
			}
			seen.add(k);
			const f = d.value as (...a: unknown[]) => unknown;
			own[k] = k.startsWith("draw")
				? function (...a: unknown[]) {
						n.calls++;
						n.draws++;
						n.faces += facesOf(a, k);
						return f.apply(gl, a);
					}
				: function (...a: unknown[]) {
						n.calls++;
						return f.apply(gl, a);
					};
		}
	}
	return n;
};
