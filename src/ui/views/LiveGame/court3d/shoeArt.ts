// A REAL SHOE'S PICTURE, painted over his shoes (see sculptGl.ts, the shoe in
// PAINT_COMMON): the shoe from the side, as a flat drawing - its toe to the
// right, its sole along the bottom, the rest of the picture see-through. Any
// see-through margin round it is cut off, so the shoe fills it heel to toe and
// sole to collar, and it is kept small: on the court a shoe is a few dozen
// pixels long at most.
//
// Each is named by a link (https://...) or "pic:<id>", a picture kept in the
// league (see getJerseySkins), and loaded once a session - by the page (see
// useShoeArts.ts), never in the worker.

import type { ShoeShape } from "./meshBody.ts";

export type ShoeArt = {
	// RGBA, top row first.
	data: Uint8Array;
	w: number;
	h: number;
};

// (The most a shoe's picture is kept to, across.)
export const SHOE_ART_W = 160;

const PIC = "pic:";
const LINK = /^https?:\/\/\S+$/;

export const isShoeArtName = (name: string) =>
	LINK.test(name) || (name.startsWith(PIC) && name.length > PIC.length);

const loaded = new Map<string, ShoeArt | null>();
const loading = new Set<string>();
const listeners = new Set<() => void>();

// How high the 3D shoes stand at their highest (the top of the upper), of
// his height - and how high their top is from heel (first) to toe (last), of
// that: the collar, the lace line, the toe box. Each cut its own (see
// meshBody.ts ShoeShape; as tools/court3d-body/shoe.py prints them).
const SHOE_SHAPES: Record<ShoeShape, { top: number; profile: number[] }> = {
	low: {
		top: 0.0577,
		profile: [
			0.919, 0.953, 0.886, 0.841, 0.911, 1, 0.907, 0.79, 0.667, 0.578, 0.461,
		],
	},
	mid: {
		top: 0.07,
		profile: [
			0.924, 0.958, 0.91, 0.883, 0.928, 1, 0.835, 0.668, 0.55, 0.477, 0.381,
		],
	},
	high: {
		top: 0.088,
		profile: [
			0.977, 1, 0.966, 0.956, 0.97, 1, 0.762, 0.551, 0.437, 0.379, 0.303,
		],
	},
	canvas: {
		top: 0.0862,
		profile: [
			0.911, 0.986, 0.972, 0.965, 0.978, 1, 0.749, 0.528, 0.416, 0.365, 0.294,
		],
	},
};
export const shoeTopOf = (shape: ShoeShape) => SHOE_SHAPES[shape].top;
const profileAt = (profile: number[], u: number) => {
	const x = Math.min(1, Math.max(0, u)) * (profile.length - 1);
	const i = Math.min(profile.length - 2, Math.floor(x));
	return profile[i]! + (profile[i + 1]! - profile[i]!) * (x - i);
};

// A picture of a shoe stood up to a 3D shoe's shape: each column of it
// stretched (or squeezed) up from the sole so its top is where the 3D shoe's
// top is there - so it is painted from the floor (bottom row) to his collar
// (top row) everywhere, and the whole shoe is covered.
const standUp = (pic: ShoeArt, shape: ShoeShape): ShoeArt => {
	const { profile } = SHOE_SHAPES[shape];
	const { w, h } = pic;
	const src = pic.data;
	const alpha = (x: number, y: number) => src[(y * w + x) * 4 + 3]!;
	// Each column solid from its top to the floor: its soft edge, a gap
	// between laces drawn standing off it, the color under it; a heel or toe
	// rounding up off the floor, the color above it. (The 3D shoe is solid
	// there, and its own shape is its edge.)
	const solid = new Uint8Array(src);
	const tops: number[] = [];
	const copy = (x: number, y: number, from: number) => {
		const o = (y * w + x) * 4;
		const i = (from * w + x) * 4;
		solid[o] = src[i]!;
		solid[o + 1] = src[i + 1]!;
		solid[o + 2] = src[i + 2]!;
	};
	for (let x = 0; x < w; x++) {
		let top = 0;
		while (top < h && alpha(x, top) <= 24) {
			top += 1;
		}
		tops.push(top);
		let below = -1;
		let lowest = -1;
		for (let y = h - 1; y >= top; y--) {
			if (alpha(x, y) >= 128) {
				below = y;
				if (lowest < 0) {
					lowest = y;
				}
			} else if (below >= 0) {
				copy(x, y, below);
			}
		}
		for (let y = top; y < h; y++) {
			if (lowest >= 0 && y > lowest) {
				copy(x, y, lowest);
			}
			solid[(y * w + x) * 4 + 3] = 255;
		}
	}
	// How high it stands in each column, as the columns round it have it
	// (the middle of them, then evened out): a lace, a pull tab or a notch
	// only a few columns wide would otherwise stretch the columns under it
	// less (or more) than those beside it, and cut its lines into steps.
	const k = Math.max(1, Math.round(w * 0.05));
	const mid = tops.map((top, x) => {
		const near: number[] = [];
		for (let j = Math.max(0, x - k); j <= Math.min(w - 1, x + k); j++) {
			if (tops[j]! < h) {
				near.push(tops[j]!);
			}
		}
		near.sort((p, q) => p - q);
		return near.length > 0 ? near[near.length >> 1]! : top;
	});
	// (Where nothing near has the shoe that high, the color a little under
	// a column's top is carried on up it - not its very edge: an outline
	// drawn round the shoe would run up it in a stripe.)
	const under = Math.max(1, Math.round(h * 0.06));
	const data = new Uint8Array(w * h * 4);
	for (let x = 0; x < w; x++) {
		const top = tops[x]!;
		if (top === h) {
			continue;
		}
		let sum = 0;
		let n = 0;
		for (let j = Math.max(0, x - k); j <= Math.min(w - 1, x + k); j++) {
			if (tops[j]! < h) {
				sum += mid[j]!;
				n += 1;
			}
		}
		const has = (h - sum / n) / h;
		const wants = profileAt(profile, w > 1 ? x / (w - 1) : 0.5);
		const carry = (Math.min(h - 1, top + under) * w + x) * 4;
		for (let y = 0; y < h; y++) {
			const f = Math.min(wants, (h - y - 0.5) / h);
			// The row it comes from, between two: the two mixed.
			const at = Math.min(h - 1, h - (f * has * h) / wants - 0.5);
			const o = (y * w + x) * 4;
			if (at < top) {
				// Above its own top: that height in the nearest column in
				// toward the middle that has the shoe there (or else its own
				// color a little under its top).
				const r = Math.max(0, Math.round(at));
				let from = carry;
				const dir = x < w / 2 ? 1 : -1;
				for (let d = 1; d <= k * 3; d++) {
					const xx = x + dir * d;
					if (xx < 0 || xx >= w) {
						break;
					}
					if (solid[(r * w + xx) * 4 + 3]! >= 128) {
						from = (r * w + xx) * 4;
						break;
					}
				}
				for (let c = 0; c < 4; c++) {
					data[o + c] = solid[from + c]!;
				}
				continue;
			}
			const r0 = Math.floor(at);
			const r1 = Math.min(h - 1, r0 + 1);
			const m = at - r0;
			const i0 = (r0 * w + x) * 4;
			const i1 = (r1 * w + x) * 4;
			for (let c = 0; c < 4; c++) {
				data[o + c] = Math.round(solid[i0 + c]! * (1 - m) + solid[i1 + c]! * m);
			}
		}
	}
	return { data, w, h };
};

// (Each picture as it came, and as stood up to each cut: see shoeArtFor.)
const cuts = new WeakMap<
	ShoeArt,
	{ pic: ShoeArt } & Partial<Record<ShoeShape, ShoeArt>>
>();

// The pixels of a picture of a shoe, its see-through margin cut off, made no
// wider than SHOE_ART_W, and stood up to the mid shoe's shape (see
// shoeArtFor). Undefined: nothing of it shows.
export const shoeArtFromPixels = (
	pixels: Uint8ClampedArray | Uint8Array,
	width: number,
	height: number,
	resize?: (
		x: number,
		y: number,
		w: number,
		h: number,
		toW: number,
		toH: number,
	) => Uint8ClampedArray | Uint8Array,
): ShoeArt | undefined => {
	let x0 = width;
	let y0 = height;
	let x1 = -1;
	let y1 = -1;
	for (let y = 0; y < height; y++) {
		for (let x = 0; x < width; x++) {
			if (pixels[(y * width + x) * 4 + 3]! > 24) {
				x0 = Math.min(x0, x);
				x1 = Math.max(x1, x);
				y0 = Math.min(y0, y);
				y1 = Math.max(y1, y);
			}
		}
	}
	if (x1 < x0 || y1 < y0) {
		return undefined;
	}
	const w = x1 - x0 + 1;
	const h = y1 - y0 + 1;
	const toW = Math.min(SHOE_ART_W, w);
	const toH = Math.max(1, Math.round((h * toW) / w));
	let pic: ShoeArt;
	if (resize && (toW !== w || toH !== h)) {
		pic = {
			data: new Uint8Array(resize(x0, y0, w, h, toW, toH)),
			w: toW,
			h: toH,
		};
	} else {
		const data = new Uint8Array(w * h * 4);
		for (let y = 0; y < h; y++) {
			const from = ((y0 + y) * width + x0) * 4;
			data.set(pixels.subarray(from, from + w * 4), y * w * 4);
		}
		pic = { data, w, h };
	}
	const art = standUp(pic, "mid");
	cuts.set(art, { pic });
	return art;
};

// A shoe's picture (as shoeArtFromPixels stood it up) stood up to his shoes'
// cut instead: once a cut, kept as long as the picture is.
export const shoeArtFor = (art: ShoeArt, shape: ShoeShape): ShoeArt => {
	const made = cuts.get(art);
	if (shape === "mid" || !made) {
		return art;
	}
	return (made[shape] ??= standUp(made.pic, shape));
};

// The color of a shoe's picture (as stood up) where a point of his shoe is:
// so far from heel (0) to toe (1), so high from the floor to his collar (1) -
// rgb 0-255 and how much of it there is (0-1), into `out`. (The page's own
// sculptor's; the card's is shoeArtColor in sculptGl.ts.)
export const shoeArtAt = (
	art: ShoeArt,
	u: number,
	v: number,
	out: [number, number, number, number],
) => {
	const { w, h, data } = art;
	const px = Math.min(w - 1, Math.max(0, u * w - 0.5));
	const py = Math.min(h - 1, Math.max(0, (1 - v) * h - 0.5));
	const x0 = Math.floor(px);
	const y0 = Math.floor(py);
	const x1 = Math.min(w - 1, x0 + 1);
	const y1 = Math.min(h - 1, y0 + 1);
	const fx = px - x0;
	const fy = py - y0;
	// Mixed by how much of each there is, so the see-through round it
	// doesn't darken its edge (as the card's shoeArtColor).
	let r = 0;
	let g = 0;
	let b = 0;
	let a = 0;
	const add = (x: number, y: number, f: number) => {
		const i = (y * w + x) * 4;
		const m = f * data[i + 3]!;
		r += data[i]! * m;
		g += data[i + 1]! * m;
		b += data[i + 2]! * m;
		a += m;
	};
	add(x0, y0, (1 - fx) * (1 - fy));
	add(x1, y0, fx * (1 - fy));
	add(x0, y1, (1 - fx) * fy);
	add(x1, y1, fx * fy);
	if (a < 1) {
		out[0] = out[1] = out[2] = out[3] = 0;
		return out;
	}
	out[0] = r / a;
	out[1] = g / a;
	out[2] = b / a;
	out[3] = a / 255;
	return out;
};

// How a picture is loaded, as the page has it (see useShoeArts.ts): its
// pixels as a ShoeArt, undefined if it can't be. (Not in the worker.)
let loader: ((name: string) => Promise<ShoeArt | undefined>) | undefined;
export const setShoeArtLoader = (
	load: (name: string) => Promise<ShoeArt | undefined>,
) => {
	loader = load;
};

const load = async (name: string) => {
	loading.add(name);
	let art: ShoeArt | undefined;
	try {
		art = await loader?.(name);
	} catch {
		// Cosmetic: his shoes are painted in their colors instead.
	}
	loading.delete(name);
	loaded.set(name, art ?? null);
	for (const cb of listeners) {
		cb();
	}
};

// A shoe's picture if it is in - asked for if not (see useShoeArts).
export const shoeArtOf = (name: string | undefined): ShoeArt | undefined => {
	if (name === undefined || !isShoeArtName(name)) {
		return undefined;
	}
	const art = loaded.get(name);
	if (art === undefined && !loading.has(name) && loader) {
		void load(name);
	}
	return art ?? undefined;
};

// Told each time a shoe's picture comes in (see useShoeArts.ts); the
// return stops it.
export const onShoeArt = (cb: () => void): (() => void) => {
	listeners.add(cb);
	return () => {
		listeners.delete(cb);
	};
};
