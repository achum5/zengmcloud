// HOW MUCH THE PAGE ASKS OF THE CARD A FRAME, for the log (see meter.ts):
// its calls to it, and how many of them draw. On a phone each call costs
// the card more than the pixels it draws (see scene.ts headsDraw) - so the
// count says more than the picture's size does. Only with the meter on:
// each call gone through a count first.

export type GlCount = { calls: number; draws: number };

export const glCounted = (gl: WebGL2RenderingContext): GlCount => {
	const n: GlCount = { calls: 0, draws: 0 };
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
