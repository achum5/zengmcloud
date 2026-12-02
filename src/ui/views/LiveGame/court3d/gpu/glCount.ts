// HOW MUCH THE PAGE ASKS OF THE CARD A FRAME, for the log (see meter.ts):
// its calls to it, and how many of them draw. On a phone each call costs
// the card more than the pixels it draws (see scene.ts headsDraw) - so the
// count says more than the picture's size does. And the faces drawn: a
// phone's card spends as long on a face over a pixel or two as on one over
// a dozen (see men.ts LOD_TALL). And what is sent it once - pictures (their
// pixels), each made smaller (mipmapped), programs made - for a slow frame:
// a phone's card can stop the page's frames a while over those (see
// meter.ts). Only with the meter on: each call gone through a count first.

export type GlCount = {
	calls: number;
	draws: number;
	faces: number;
	px: number;
	mips: number;
	progs: number;
};

// A picture's own size, whatever it was sent from.
const sizeOf = (o: unknown): number => {
	if (!o || typeof o !== "object") {
		return 0;
	}
	const x = o as {
		naturalWidth?: number;
		naturalHeight?: number;
		videoWidth?: number;
		videoHeight?: number;
		width?: number;
		height?: number;
	};
	const w = x.naturalWidth || x.videoWidth || x.width || 0;
	const h = x.naturalHeight || x.videoHeight || x.height || 0;
	return w * h;
};
// The pixels a picture sent the card has (texImage2D, texSubImage2D,
// texImage3D, texSubImage3D: each with its size given, or the size of what
// it is sent from).
const pixelsOf = (a: unknown[], k: string): number => {
	const n = (i: number) => Number(a[i]) || 0;
	switch (k) {
		case "texImage2D":
			return a.length >= 9 ? n(3) * n(4) : sizeOf(a[5]);
		case "texSubImage2D":
			return a.length >= 9 ? n(4) * n(5) : sizeOf(a[6]);
		case "texImage3D":
			return n(3) * n(4) * n(5);
		case "texSubImage3D":
			return n(5) * n(6) * n(7);
		default:
			return 0;
	}
};
const SENDS = new Set([
	"texImage2D",
	"texSubImage2D",
	"texImage3D",
	"texSubImage3D",
]);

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
	const n: GlCount = {
		calls: 0,
		draws: 0,
		faces: 0,
		px: 0,
		mips: 0,
		progs: 0,
	};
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
				: SENDS.has(k)
					? function (...a: unknown[]) {
							n.calls++;
							n.px += pixelsOf(a, k);
							return f.apply(gl, a);
						}
					: k === "generateMipmap"
						? function (...a: unknown[]) {
								n.calls++;
								n.mips++;
								return f.apply(gl, a);
							}
						: k === "linkProgram"
							? function (...a: unknown[]) {
									n.calls++;
									n.progs++;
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
