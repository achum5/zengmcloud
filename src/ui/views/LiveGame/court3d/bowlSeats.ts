import type { Bowl } from "./bowlData.ts";
import type { Camera } from "./camera.ts";
import { coarseHere } from "./here.ts";

// AS MUCH OF EACH SEAT AS CAN BE SEEN. Twenty thousand seats, each modeled
// (see bowl.py): its back, front and rear, its pan, its side, and the thin
// edges between - from across the floor most of that is the back of it,
// faced away, edges finer than a pixel, and what is seen along its own flat:
// the pans of the rows level with the camera, the sides of the ones it looks
// at from the front. So each piece of the stands (see bowlChunks.ts) draws
// the sides of its seats that show on the picture from where the camera is,
// each by how thick it is seen from there - whichever of them those are: the
// card has every mixture of them ready, one after another.

// A part of it thinner than this on the picture (px) is left out. (On a
// phone's, whose pixels are three to a point of its screen, twice that: the
// bright edges of eighteen hundred seats, each a pixel of light here and none
// there as the camera goes by, and a fifth of the stands' faces.)
const LEAST_PX = coarseHere() ? 2 : 1;

// ONE FLAT OF IT: which way it looks (as long as there is of it, square
// feet: two faces) and its edges' ways and lengths (feet) - along the row,
// out from its back toward the floor, up, all three.
type Vec = readonly [number, number, number];
type Flat = {
	n: Vec;
	edges: Vec[];
	// Seen from the side it looks to alone: another one of the seat's is right
	// behind it, looking the other way.
	backed: boolean;
	tris: number[];
};
export type SeatParts = {
	flats: Flat[];
	// Its triangles' corners, for each mixture of its flats (bit k: the k-th
	// of them drawn) - from where in it each starts, the last's end after it.
	index: Uint16Array;
	at: Uint32Array;
};

// (No more flats than this told apart - the rest with the last of them.)
const MOST_FLATS = 8;
// (Two flats one in front of the other: no further apart than this, feet.)
const SHEET = 0.15;

const less = (a: Vec, b: Vec): Vec => [a[0] - b[0], a[1] - b[1], a[2] - b[2]];
const cross = (a: Vec, b: Vec): Vec => [
	a[1] * b[2] - a[2] * b[1],
	a[2] * b[0] - a[0] * b[2],
	a[0] * b[1] - a[1] * b[0],
];
const dot = (a: Vec, b: Vec) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
const unit = (a: Vec): Vec => {
	const l = Math.hypot(...a) || 1;
	return [a[0] / l, a[1] / l, a[2] / l];
};

export const seatParts = (model: {
	pos: Float32Array;
	index: Uint16Array;
}): SeatParts => {
	const { pos, index } = model;
	const corner = (i: number): Vec => [
		pos[i * 3]!,
		pos[i * 3 + 1]!,
		pos[i * 3 + 2]!,
	];
	const flats: (Flat & { mid: Vec; way: Vec })[] = [];
	// (Which way round its corners go: the pan, the biggest flat one, is seen
	// from over it.)
	let round = 1;
	let flattest = 0;
	for (let t = 0; t < index.length; t += 3) {
		const [a, b, c] = [0, 1, 2].map((k) => corner(index[t + k]!)) as [
			Vec,
			Vec,
			Vec,
		];
		const n = cross(less(b, a), less(c, a));
		const way = unit(n);
		if (Math.abs(n[2]) > flattest) {
			flattest = Math.abs(n[2]);
			round = Math.sign(n[2]);
		}
		const last = flats.at(-1);
		if (
			last &&
			(flats.length === MOST_FLATS ||
				(dot(last.way, way) > 0.999 &&
					Math.abs(dot(less(a, last.mid), way)) < 1e-3))
		) {
			// (The other half of the one before it.)
			last.n = [last.n[0] + n[0], last.n[1] + n[1], last.n[2] + n[2]];
			last.edges.push(less(b, a), less(c, b), less(a, c));
			last.tris.push(t);
			continue;
		}
		flats.push({
			n,
			edges: [less(b, a), less(c, b), less(a, c)],
			backed: false,
			tris: [t],
			mid: a,
			way,
		});
	}
	for (const f of flats) {
		f.backed = flats.some(
			(g) =>
				dot(f.way, g.way) < -0.9 &&
				Math.abs(dot(less(g.mid, f.mid), f.way)) < SHEET,
		);
	}
	for (const f of flats) {
		const each = round / f.tris.length;
		f.n = [f.n[0] * each, f.n[1] * each, f.n[2] * each];
	}
	const all: number[] = [];
	const at = new Uint32Array((1 << flats.length) + 1);
	for (let mix = 0; mix < 1 << flats.length; mix++) {
		for (const [k, f] of flats.entries()) {
			if (mix & (1 << k)) {
				for (const t of f.tris) {
					all.push(index[t]!, index[t + 1]!, index[t + 2]!);
				}
			}
		}
		at[mix + 1] = all.length;
	}
	return {
		flats: flats.map(({ n, edges, backed, tris }) => ({
			n,
			edges,
			backed,
			tris,
		})),
		index: Uint16Array.from(all),
		at,
	};
};
// (How many corners - three a triangle - a mixture of them is.)
export const mixOf = (parts: SeatParts, mix: number) =>
	parts.at[mix + 1]! - parts.at[mix]!;

// HOW THICK A FLAT IS SEEN FROM ALONG `d` (feet, a unit long from it to the
// eye): as much of it as is seen from there, by its longest edge from there.
const thickFrom = ({ n, edges }: Flat, x: number, y: number, z: number) => {
	let long = 0;
	for (let i = 0; i < edges.length; i++) {
		const e = edges[i]!;
		const along = e[0] * x + e[1] * y + e[2] * z;
		long = Math.max(
			long,
			e[0] * e[0] + e[1] * e[1] + e[2] * e[2] - along * along,
		);
	}
	return Math.abs(n[0] * x + n[1] * y + n[2] * z) / Math.sqrt(long || 1);
};

// WHICH OF ITS FLATS `n` SEATS OF THE BOWL DRAW, from `from` on, on a picture
// `W` across: those thick enough on it for any of a few of them, the first,
// the last and some between (a piece's are in order from its front row back:
// see bowlChunks.ts). The mixture's number.
const ASKED = 6;
export const seatDrawn = (
	{ flats }: SeatParts,
	{ seat, unit: u }: Pick<Bowl, "seat" | "unit">,
	from: number,
	n: number,
	cam: Camera,
	W: number,
): number => {
	const { x, y, z } = cam.pos;
	const pxFt = (cam.f * W) / cam.viewW;
	let mix = 0;
	// (None of them that thick: the thickest there is.)
	let most = 0;
	let thickest = 0;
	const asked = Math.min(n, ASKED);
	for (let k = 0; k < asked; k++) {
		const at =
			(from + (asked > 1 ? Math.round((k * (n - 1)) / (asked - 1)) : 0)) * 4;
		const dx = x - seat[at]! * u;
		const dy = y - seat[at + 1]! * u;
		const dz = z - seat[at + 2]! * u;
		const off = Math.max(1, Math.hypot(dx, dy, dz));
		const least = (LEAST_PX * off) / pxFt;
		// (Along the row, out toward the floor, up: see bowlGl.ts SEAT_VERT.)
		const faces = (seat[at + 3]! / 32767) * Math.PI;
		const c = Math.cos(faces) / off;
		const s = Math.sin(faces) / off;
		const along = dy * c - dx * s;
		const out = dx * c + dy * s;
		const up = dz / off;
		for (let i = 0; i < flats.length; i++) {
			const f = flats[i]!;
			if (
				mix & (1 << i) ||
				(f.backed && f.n[0] * along + f.n[1] * out + f.n[2] * up <= 0)
			) {
				continue;
			}
			const thick = thickFrom(f, along, out, up);
			if (thick >= least) {
				mix |= 1 << i;
			} else if (thick / least > most) {
				most = thick / least;
				thickest = 1 << i;
			}
		}
	}
	return mix || thickest;
};

// (A draw of its own costs a phone's card about as much as this many faces.)
const DRAW_FACES = 150;
export type SeatRun = { at: number; n: number; mix: number };
// `n` seats more from `from` on, drawn with `mix` of their flats, onto the
// runs of them to draw: with the ones before them where that is fewer faces
// more than a draw of its own is worth.
export const seatsAlong = (
	parts: SeatParts,
	runs: SeatRun[],
	from: number,
	n: number,
	mix: number,
) => {
	const last = runs.at(-1);
	if (last && last.at + last.n === from) {
		const both = last.mix | mix;
		const all = mixOf(parts, both) / 3;
		const more =
			(all - mixOf(parts, last.mix) / 3) * last.n +
			(all - mixOf(parts, mix) / 3) * n;
		if (more <= DRAW_FACES) {
			last.mix = both;
			last.n += n;
			return;
		}
	}
	runs.push({ at: from, n, mix });
};
