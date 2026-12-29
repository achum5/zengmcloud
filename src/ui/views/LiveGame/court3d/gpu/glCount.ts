// HOW MUCH THE PAGE ASKS OF THE CARD A FRAME, for the log (see meter.ts):
// its calls to it, and how many of them draw. On a phone each call costs
// the card more than the pixels it draws (see scene.ts headsDraw) - so the
// count says more than the picture's size does. And the faces drawn: a
// phone's card spends as long on a face over a pixel or two as on one over
// a dozen (see men.ts LOD_TALL). And what is sent it once - pictures (their
// pixels), each made smaller (mipmapped), programs made - for a slow frame:
// a phone's card can stop the page's frames a while over those (see
// meter.ts). Only with the meter on: each call gone through a count first.

import { underOf } from "./toldOnce.ts";

export type GlCount = {
	calls: number;
	draws: number;
	faces: number;
	px: number;
	mips: number;
	progs: number;
	// What the card keeps for the page now, as near as can be told (bytes):
	// its pictures, its lists of points.
	held: { pics: number; points: number; by: Record<string, number> };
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
// many points, so many times over - from its first five arguments, as it
// was called with them (each draw's own: see glCounted).
const facesOf = (
	k: string,
	a0: unknown,
	a1: unknown,
	a2: unknown,
	a3: unknown,
	a4: unknown,
) => {
	const arrays = k.startsWith("drawArrays");
	const count = Number(arrays ? a2 : k === "drawRangeElements" ? a3 : a1);
	const times = k.endsWith("Instanced") ? Number(arrays ? a3 : a4) : 1;
	const each =
		a0 === 4 ? Math.floor(count / 3) : a0 === 5 || a0 === 6 ? count - 2 : 0;
	return Number.isFinite(each) && Number.isFinite(times)
		? Math.max(0, each) * times
		: 0;
};

// WHAT THE CARD KEEPS FOR THE PAGE, for the log: a phone's browser counts
// it as the page's own memory (see letGo.ts) - each picture at each of its
// sizes, so many bytes a pixel (a picture of three colors as one of four,
// as a card keeps it), and each list of points. Taken off as each is let
// go of - or collected with whatever held it.
const bytesPer = (fmt: number, type: number): number => {
	switch (fmt) {
		// ALPHA, LUMINANCE, R8
		case 0x1906:
		case 0x1909:
		case 0x8229:
			return 1;
		// LUMINANCE_ALPHA, RG8, DEPTH_COMPONENT16, R16F, RGB565
		case 0x190a:
		case 0x822b:
		case 0x81a5:
		case 0x822d:
		case 0x8d62:
			return 2;
		// RGBA16F, RGB16F, RG32F
		case 0x881a:
		case 0x881b:
		case 0x8230:
			return 8;
		// RGBA32F, RGB32F
		case 0x8814:
		case 0x8815:
			return 16;
		// RGBA, RGB: as their type has them (FLOAT, HALF_FLOAT)
		case 0x1908:
		case 0x1907:
			return type === 0x1406 ? 16 : type === 0x140b ? 8 : 4;
		default:
			return 4;
	}
};
type Kept = {
	sizes: Map<number, number>;
	mip: boolean;
	bytes: number;
	// (A picture's: the part of the frame it was sent in - see heldIn.)
	part?: string;
};
// (Sent outside any part of a frame told apart.)
const OTHER = "other";
const keptBytes = (k: Kept) => {
	let b = 0;
	for (const v of k.sizes.values()) {
		b += v;
	}
	// (Made smaller from its first size on the card: a third as much
	// again.)
	return k.mip && k.sizes.size === 1 ? Math.round((b * 4) / 3) : b;
};
// The pictures sent since the last part of a frame was told, told as its
// (see scene.ts: the bowl's, the men's...).
const laids = new WeakMap<WebGL2RenderingContext, (part: string) => void>();
export const heldIn = (gl: WebGL2RenderingContext, part: string) => {
	laids.get(gl)?.(part);
};

const heldBy = (gl: WebGL2RenderingContext, n: GlCount) => {
	const pics = new WeakMap<WebGLTexture, Kept>();
	const points = new WeakMap<WebGLBuffer, Kept>();
	const by = n.held.by;
	const add = (k: Kept, bytes: number) => {
		const part = k.part ?? OTHER;
		by[part] = (by[part] ?? 0) + bytes;
	};
	// (Pictures sent since the last part of the frame was told: its.)
	const unlaid = new Set<Kept>();
	laids.set(gl, (part) => {
		for (const k of unlaid) {
			add(k, -k.bytes);
			k.part = part;
			add(k, k.bytes);
		}
		unlaid.clear();
	});
	const gone = new FinalizationRegistry<{ k: Kept; pic: boolean }>(
		({ k, pic }) => {
			n.held[pic ? "pics" : "points"] -= k.bytes;
			if (pic) {
				add(k, -k.bytes);
			}
			unlaid.delete(k);
			k.bytes = 0;
		},
	);
	let unit = 0;
	const bound = new Map<number, WebGLTexture | null>();
	const boundAt = (target: number) =>
		// (A cube's faces: the cube.)
		unit * 0x10000 + (target >= 0x8515 && target <= 0x851a ? 0x8513 : target);
	let vao: WebGLVertexArrayObject | null = null;
	const buffers = new Map<number, WebGLBuffer | null>();
	const elements = new Map<WebGLVertexArrayObject | null, WebGLBuffer | null>();
	const bufferAt = (target: number) =>
		target === 0x8893 ? elements.get(vao) : buffers.get(target);
	const keptOf = <T extends object>(
		map: WeakMap<T, Kept>,
		o: T | null | undefined,
		pic: boolean,
	) => {
		if (!o) {
			return undefined;
		}
		let k = map.get(o);
		if (!k) {
			k = { sizes: new Map(), mip: false, bytes: 0 };
			map.set(o, k);
			gone.register(o, { k, pic }, o);
		}
		return k;
	};
	const set = (k: Kept | undefined, pic: boolean, change: () => void) => {
		if (!k) {
			return;
		}
		change();
		const b = keptBytes(k);
		n.held[pic ? "pics" : "points"] += b - k.bytes;
		if (pic) {
			add(k, b - k.bytes);
			if (k.part === undefined) {
				unlaid.add(k);
			}
		}
		k.bytes = b;
	};
	const pic = (target: number) =>
		keptOf(pics, bound.get(boundAt(target)), true);
	const num = (x: unknown) => Number(x) || 0;
	// (The binds, called hundreds of times a frame: their own arguments
	// handed on as they are, no list made of them a call - see glCounted.)
	const bind = (k: string, a0: unknown, a1: unknown, a2: unknown) => {
		switch (k) {
			case "activeTexture":
				unit = num(a0) - 0x84c0;
				return;
			case "bindTexture":
				bound.set(boundAt(num(a0)), (a1 as WebGLTexture | null) ?? null);
				return;
			case "bindVertexArray":
				vao = (a0 as WebGLVertexArrayObject | null) ?? null;
				return;
			case "bindBuffer":
			case "bindBufferBase":
			case "bindBufferRange": {
				const target = num(a0);
				const b = ((k === "bindBuffer" ? a1 : a2) ??
					null) as WebGLBuffer | null;
				if (target === 0x8893) {
					elements.set(vao, b);
				} else {
					buffers.set(target, b);
				}
				return;
			}
		}
	};
	const hold = (k: string, a: unknown[]) => {
		switch (k) {
			case "texImage2D": {
				const [target, level, fmt] = [num(a[0]), num(a[1]), num(a[2])];
				const area = a.length >= 9 ? num(a[3]) * num(a[4]) : sizeOf(a[5]);
				const type = num(a.length >= 9 ? a[7] : a[4]);
				set(pic(target), true, () =>
					pic(target)!.sizes.set(
						target * 64 + level,
						area * bytesPer(fmt, type),
					),
				);
				return;
			}
			case "copyTexImage2D": {
				const [target, level, fmt] = [num(a[0]), num(a[1]), num(a[2])];
				set(pic(target), true, () =>
					pic(target)!.sizes.set(
						target * 64 + level,
						num(a[5]) * num(a[6]) * bytesPer(fmt, 0),
					),
				);
				return;
			}
			case "texImage3D": {
				const [target, level, fmt] = [num(a[0]), num(a[1]), num(a[2])];
				const area = num(a[3]) * num(a[4]) * num(a[5]);
				set(pic(target), true, () =>
					pic(target)!.sizes.set(level, area * bytesPer(fmt, num(a[8]))),
				);
				return;
			}
			case "texStorage2D":
			case "texStorage3D": {
				const [target, levels, fmt, w, h] = a.map(num) as number[];
				const d = k === "texStorage3D" ? num(a[5]) : 1;
				set(pic(target!), true, () => {
					const p = pic(target!)!;
					p.sizes.clear();
					for (let l = 0; l < levels!; l++) {
						p.sizes.set(
							l,
							Math.max(1, w! >> l) *
								Math.max(1, h! >> l) *
								// (A picture's own depth halved each size down; a
								// stack of them, not.)
								(target === 0x806f ? Math.max(1, d >> l) : d) *
								bytesPer(fmt!, 0),
						);
					}
				});
				return;
			}
			case "generateMipmap":
				set(pic(num(a[0])), true, () => {
					pic(num(a[0]))!.mip = true;
				});
				return;
			case "deleteTexture": {
				const p = a[0] ? pics.get(a[0] as WebGLTexture) : undefined;
				set(p, true, () => p!.sizes.clear());
				return;
			}
			case "bufferData": {
				const target = num(a[0]);
				const size =
					typeof a[1] === "number"
						? a[1]
						: ((a[1] as ArrayBufferView | null)?.byteLength ?? 0);
				const p = keptOf(points, bufferAt(target), false);
				set(p, false, () => p!.sizes.set(0, size));
				return;
			}
			case "deleteBuffer": {
				const p = a[0] ? points.get(a[0] as WebGLBuffer) : undefined;
				set(p, false, () => p!.sizes.clear());
				return;
			}
		}
	};
	return { bind, hold };
};
const BINDS = new Set([
	"activeTexture",
	"bindTexture",
	"bindVertexArray",
	"bindBuffer",
	"bindBufferBase",
	"bindBufferRange",
]);
const HELD = new Set([
	"texImage2D",
	"copyTexImage2D",
	"texImage3D",
	"texStorage2D",
	"texStorage3D",
	"generateMipmap",
	"deleteTexture",
	"bufferData",
	"deleteBuffer",
]);

// (Each card's count, if it is counted: see scene.ts, its faces by part.)
const counts = new WeakMap<WebGL2RenderingContext, GlCount>();
export const countOf = (gl: WebGL2RenderingContext) => counts.get(gl);

export const glCounted = (gl: WebGL2RenderingContext): GlCount => {
	// (Counted already, for another game on it.)
	const had = counts.get(gl);
	if (had) {
		return had;
	}
	const n: GlCount = {
		calls: 0,
		draws: 0,
		faces: 0,
		px: 0,
		mips: 0,
		progs: 0,
		held: { pics: 0, points: 0, by: {} },
	};
	counts.set(gl, n);
	const { bind, hold } = heldBy(gl, n);
	// (What is really asked of it, not what it is spared: see toldOnce.ts.)
	const under = underOf(gl);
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
			const own = (under && k in under ? under : gl) as unknown as Record<
				string,
				unknown
			>;
			// (Its own, if it has one already - see cardFree.ts - else the
			// prototype's.)
			const f = own[k] as (...a: unknown[]) => unknown;
			// (The calls made thousands of times a frame - draws, binds,
			// everything not told apart - hand their own arguments on as they
			// are: a list of them made each call, as a rest parameter has it,
			// was some 100 KB a frame for the browser to clear up after, with
			// the meter on - more often through all of it, the frames it
			// told of the later. As many as they were called with: some of
			// the card's calls do different things by how many - see
			// texImage2D.)
			/* eslint-disable prefer-rest-params */
			own[k] = k.startsWith("draw")
				? function () {
						n.calls++;
						n.draws++;
						n.faces += facesOf(
							k,
							arguments[0],
							arguments[1],
							arguments[2],
							arguments[3],
							arguments[4],
						);
						return f.apply(gl, arguments as unknown as unknown[]);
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
							: function () {
									n.calls++;
									return f.apply(gl, arguments as unknown as unknown[]);
								};
			const counted = own[k] as (...a: unknown[]) => unknown;
			if (BINDS.has(k)) {
				own[k] = function () {
					bind(k, arguments[0], arguments[1], arguments[2]);
					return counted.apply(gl, arguments as unknown as unknown[]);
				};
			} else if (HELD.has(k)) {
				// (Rarely called: a list is no matter.)
				own[k] = function (...a: unknown[]) {
					hold(k, a);
					return counted.apply(gl, a);
				};
			}
			/* eslint-enable prefer-rest-params */
		}
	}
	return n;
};
