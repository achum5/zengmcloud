import type { BowlChunk } from "./bowlChunks.ts";
import type { Camera } from "./camera.ts";
import { coarseHere } from "./here.ts";

// AS MUCH OF EACH SEAT AS CAN BE SEEN. Twenty thousand seats, each modeled
// (see bowl.py): its back, front and rear, its pan, its side, and the thin
// edges between - from across the floor most of that is the back of it,
// faced away, and edges finer than a pixel. So its triangles are put in
// order, the most there is to see first and what faces away from the floor
// last, and each piece of the stands (see bowlChunks.ts) draws as many of
// them as show on the picture from where the camera is.

// A part of it thinner than this on the picture (px) is left out. (On a
// phone's, whose pixels are three to a point of its screen, twice that: the
// bright edges of eighteen hundred seats, each a pixel of light here and none
// there as the camera goes by, and a fifth of the stands' faces.)
const LEAST_PX = coarseHere() ? 2 : 1;

export type SeatParts = {
	// Its triangles, in that order.
	index: Uint16Array;
	// How thin each is (feet across at its narrowest), in the same order: all
	// of those seen from the front, thickest first - the ones after them face
	// away.
	thin: number[];
	// And those seen from behind and over it, for a camera up in the stands
	// behind it (see nearRows.ts): the same way, all but what faces the floor.
	behind: { index: Uint16Array; thin: number[] };
};

export const seatParts = (model: {
	pos: Float32Array;
	index: Uint16Array;
}): SeatParts => {
	const { pos, index } = model;
	const tris: { t: number; thin: number; away: number }[] = [];
	// (Which way round its corners go: the pan, the biggest flat one, is seen
	// from over it.)
	let round = 1;
	let flattest = 0;
	for (let t = 0; t < index.length; t += 3) {
		const p = [0, 1, 2].map((k) => {
			const i = index[t + k]! * 3;
			return [pos[i]!, pos[i + 1]!, pos[i + 2]!] as const;
		});
		const e = (a: number, b: number) =>
			[0, 1, 2].map((k) => p[b]![k]! - p[a]![k]!) as [number, number, number];
		const u = e(0, 1);
		const v = e(0, 2);
		const n = [
			u[1] * v[2] - u[2] * v[1],
			u[2] * v[0] - u[0] * v[2],
			u[0] * v[1] - u[1] * v[0],
		] as const;
		const twice = Math.hypot(...n);
		const longest = Math.max(
			Math.hypot(...u),
			Math.hypot(...v),
			Math.hypot(...e(1, 2)),
		);
		if (Math.abs(n[2]) > flattest) {
			flattest = Math.abs(n[2]);
			round = Math.sign(n[2]);
		}
		tris.push({
			t,
			thin: twice / (longest || 1),
			away: twice > 0 ? n[1] / twice : 0,
		});
	}
	const rear = tris.filter((a) => a.away * round < -0.5);
	// (Back and front both there, or it is a single sheet: seen from either
	// side.)
	const front = tris.filter((a) => a.away * round > 0.5);
	const gone = front.length > 0 ? rear : [];
	const seen = tris
		.filter((a) => !gone.includes(a))
		.sort((a, b) => b.thin - a.thin || a.t - b.t);
	const behind = tris
		.filter((a) => rear.length === 0 || !front.includes(a))
		.sort((a, b) => b.thin - a.thin || a.t - b.t);
	const cornersOf = (list: typeof tris) =>
		Uint16Array.from(
			list.flatMap(({ t }) => [index[t]!, index[t + 1]!, index[t + 2]!]),
		);
	return {
		index: cornersOf([...seen, ...gone]),
		thin: seen.map((a) => a.thin),
		behind: { index: cornersOf(behind), thin: behind.map((a) => a.thin) },
	};
};

// Whether a camera at `pos` is in front of every seat in a piece, whichever
// way each faces.
const inFront = (ch: BowlChunk, pos: { x: number; y: number }): boolean => {
	const { box, faces, spread } = ch;
	for (const x of [box[0]!, box[3]!]) {
		for (const y of [box[1]!, box[4]!]) {
			const d = Math.atan2(pos.y - y, pos.x - x) - faces;
			const off = Math.abs(Math.atan2(Math.sin(d), Math.cos(d)));
			if (off + spread > Math.PI / 2 - 0.05) {
				return false;
			}
		}
	}
	return true;
};

// How many of its corners (three a triangle) each seat of a piece draws, on
// a picture `W` across.
export const seatDrawn = (
	parts: SeatParts,
	ch: BowlChunk,
	cam: Camera,
	W: number,
): number => {
	return inFront(ch, cam.pos)
		? thickOf(parts.thin, ch.box, cam, W)
		: parts.index.length;
};

// The same of its parts seen from behind it, of those whose box is `box`.
export const seatBehindDrawn = (
	parts: SeatParts,
	box: Float32Array,
	cam: Camera,
	W: number,
): number => thickOf(parts.behind.thin, box, cam, W);

const thickOf = (
	thin: readonly number[],
	box: Float32Array,
	cam: Camera,
	W: number,
) => {
	const off = (v: number, a: number, b: number) => Math.max(a - v, 0, v - b);
	const near = Math.max(
		1,
		Math.hypot(
			off(cam.pos.x, box[0]!, box[3]!),
			off(cam.pos.y, box[1]!, box[4]!),
			off(cam.pos.z, box[2]!, box[5]!),
		),
	);
	const pxFt = (cam.f * W) / cam.viewW / near;
	let n = 0;
	while (n < thin.length && thin[n]! * pxFt >= LEAST_PX) {
		n += 1;
	}
	return Math.max(1, n) * 3;
};
