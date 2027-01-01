import { COURT_H, COURT_W } from "../courtSpots.ts";
import type { BowlAnchors } from "./bowlData.ts";
import { type NearRow, rowFinder } from "./nearRows.ts";

// THE BOWL IN PIECES, so a camera draws only what of it is in its sight (see
// bowlGl.ts paint): its triangles and its seats put in order, piece by piece
// - round the building in wedges from center court, and up it in bands (the
// lower bowl's rows, the suites, the upper deck, the roof) - each piece with
// the box round all of it. The near side's still last of each (see Bowl
// near), in pieces of its own. Nothing in it changed but its order.
//
// Within a piece, the front row first and back from there: nearest the floor
// is nearest any camera looking out at the stands, so what a row covers of
// the ones behind it is there already when they are drawn, and the card
// never works out the color of what nobody sees.

// Wedges round the building, bands up it (feet: the lower bowl in three - a
// camera on the play sees only its front rows - then the tops of the suites
// and the upper deck, the roof over that).
const WEDGES = 32;
const BANDS = [12, 24, 38, 63, 100];
// (And over them all, a low building's roof: see Chunkable roofFrom.)
const ROOF = BANDS.length + 1;
// What of a low building is over the floor this high up (feet), and out this
// far past its edges at most, goes with its roof: the speakers hung under it.
const HUNG_FROM = 16;
const HUNG_OFF = 4;
// How far a fan stood up in a seat reaches past it (feet), round and up.
const FAN_REACH = 2;
const FAN_UP = 8.5;
// What is in one of the near side's front rows is no higher over its seats
// than this (feet) - further up it hangs over them, a gym's folded baskets;
// and a row's floor ends within this of where the next one's begins.
const ROW_REACH = 5;
const ROW_EDGE = 0.4;

export type BowlChunk = {
	// Round all of it (feet): x0, y0, z0, x1, y1, z1.
	box: Float32Array;
	// Its opaque indices, its seats: where they start, how many.
	tri: readonly [number, number];
	seat: readonly [number, number];
	// Round its seats alone, whoever is in them with them: a roof's strip or a
	// wall that runs on across the building makes `box` as wide as that, and
	// the seats it shares a piece with were in every camera's sight.
	seatBox: Float32Array;
	// The near side's (see Bowl near).
	near: boolean;
	// Of a low building's roof (see Chunkable roofFrom).
	roof: boolean;
	// The near side's front rows first in it (see nearRows.ts): with the
	// front so many of them, so many of its indices and of its seats, and what
	// is round those (as `box`).
	rows?: { tri: number[]; seat: number[]; box: Float32Array[] };
};

const keyOf = (x: number, y: number, z: number, roof: boolean) => {
	const a = Math.atan2(y - COURT_H / 2, x - COURT_W / 2);
	const wedge = Math.floor(((a + Math.PI) / (2 * Math.PI)) * WEDGES) % WEDGES;
	let band = roof ? ROOF : 0;
	while (band < BANDS.length && z >= BANDS[band]!) {
		band += 1;
	}
	return band * WEDGES + wedge;
};
const KEYS = (ROOF + 1) * WEDGES;

type Chunkable = {
	unit: number;
	pos: Int16Array;
	index: Uint16Array | Uint32Array;
	opaque: number;
	seats: number;
	seat: Int16Array;
	seatLight: Uint8Array;
	near: { opaque: number; seats: number };
	rows: readonly NearRow[];
	anchors: BowlAnchors;
	// How high up its roof starts (feet), where that is so low that a camera
	// stands over it: what is all of it higher than this is in pieces of its
	// own, left out for that camera (see bowlGl.ts runsOf).
	roofFrom?: number;
};

// (Of `n` things in order of their rows, from `from` on: how many are in the
// front row, the front two...)
const upTo = (
	rows: Uint8Array,
	order: readonly number[],
	from: number,
	n: number,
	many: number,
) => {
	let i = from;
	return Array.from({ length: many }, (_, row) => {
		while (i < from + n && rows[order[i]!]! <= row) {
			i += 1;
		}
		return i - from;
	});
};

const noBox = () =>
	new Float32Array([
		Infinity,
		Infinity,
		Infinity,
		-Infinity,
		-Infinity,
		-Infinity,
	]);

// Puts `bowl`'s opaque triangles and its seats in order, in place, and
// gives back its pieces in that order: the far side and the ends first, then
// the near side's.
export const chunkBowl = (bowl: Chunkable): BowlChunk[] => {
	const { unit: u, pos, roofFrom = Infinity } = bowl;
	// (How far from center court the last asked of was.)
	let out = 0;
	const keyAt = (x: number, y: number, z: number, roof = false) => {
		out = Math.hypot(x - COURT_W / 2, y - COURT_H / 2);
		return keyOf(x, y, z, roof);
	};
	const triKey = (t: number) => {
		let x = 0;
		let y = 0;
		let z = 0;
		let low = Infinity;
		let off = 0;
		for (let k = 0; k < 3; k++) {
			const p = bowl.index[t * 3 + k]! * 3;
			x += pos[p]!;
			y += pos[p + 1]!;
			z += pos[p + 2]!;
			low = Math.min(low, pos[p + 2]! * u);
			// (How far out past the floor's edges it goes.)
			off = Math.max(
				off,
				Math.abs(pos[p]! * u - COURT_W / 2) - COURT_W / 2,
				Math.abs(pos[p + 1]! * u - COURT_H / 2) - COURT_H / 2,
			);
		}
		// (What is over the floor itself, up there, hangs from that roof. To
		// within the file's own step: all it is kept to.)
		const roof =
			low >= roofFrom - u ||
			(roofFrom < Infinity && off < HUNG_OFF && low >= HUNG_FROM);
		return keyAt((x * u) / 3, (y * u) / 3, (z * u) / 3, roof);
	};
	const seatKey = (s: number) =>
		keyAt(
			bowl.seat[s * 4]! * u,
			bowl.seat[s * 4 + 1]! * u,
			bowl.seat[s * 4 + 2]! * u,
		);
	const tris = bowl.opaque / 3;
	const nearTris = bowl.near.opaque / 3;
	const keysOf = (n: number, keyOfOne: (i: number) => number) => {
		const keys = new Int32Array(n);
		const outs = new Float32Array(n);
		for (let i = 0; i < n; i++) {
			keys[i] = keyOfOne(i);
			outs[i] = out;
		}
		return { keys, outs };
	};
	const triAt = keysOf(tris, triKey);
	const seatAt = keysOf(bowl.seats, seatKey);
	// Which of the near side's front rows each of its own is in: a triangle
	// that runs on back over others, the last of those it is in.
	const many = bowl.rows.length;
	const rowOf = rowFinder(bowl.rows, bowl.anchors);
	const triRows = new Uint8Array(tris);
	for (let t = tris - nearTris; t < tris; t++) {
		const at = [0, 1, 2].map((k) => bowl.index[t * 3 + k]! * 3);
		// (Its back edge is where the next one's front is.)
		const row = Math.max(
			rowOf(
				(at.reduce((a, p) => a + pos[p]!, 0) / 3) * u,
				(at.reduce((a, p) => a + pos[p + 1]!, 0) / 3) * u,
			),
			...at.map((p) => rowOf(pos[p]! * u, pos[p + 1]! * u - ROW_EDGE)),
		);
		// (Over it, some of it.)
		const over =
			row < many &&
			at.some((p) => pos[p + 2]! * u > bowl.rows[row]!.z + ROW_REACH);
		triRows[t] = over ? many : row;
	}
	const seatRows = new Uint8Array(bowl.seats);
	for (let s = bowl.seats - bowl.near.seats; s < bowl.seats; s++) {
		const row = rowOf(bowl.seat[s * 4]! * u, bowl.seat[s * 4 + 1]! * u);
		seatRows[s] =
			row < many &&
			Math.abs(bowl.seat[s * 4 + 2]! * u - bowl.rows[row]!.z) > ROW_REACH / 2
				? many
				: row;
	}
	const triKeys = triAt.keys;
	const seatKeys = seatAt.keys;
	// (Each side's in order of its pieces, front to back within each.)
	const orderOf = (
		at: typeof triAt,
		rows: Uint8Array,
		from: number,
		to: number,
	) => {
		const { keys, outs } = at;
		const order = Array.from({ length: to - from }, (_, i) => from + i);
		order.sort(
			(a, b) =>
				keys[a]! - keys[b]! ||
				rows[a]! - rows[b]! ||
				outs[a]! - outs[b]! ||
				a - b,
		);
		return order;
	};
	const sides = [
		{
			near: false,
			tris: orderOf(triAt, triRows, 0, tris - nearTris),
			seats: orderOf(seatAt, seatRows, 0, bowl.seats - bowl.near.seats),
		},
		{
			near: true,
			tris: orderOf(triAt, triRows, tris - nearTris, tris),
			seats: orderOf(
				seatAt,
				seatRows,
				bowl.seats - bowl.near.seats,
				bowl.seats,
			),
		},
	];
	const index = bowl.index.slice(0, bowl.opaque);
	const seat = bowl.seat.slice();
	const seatLight = bowl.seatLight.slice();
	const chunks: BowlChunk[] = [];
	let t0 = 0;
	let s0 = 0;
	for (const side of sides) {
		// (Each piece's first triangle and seat in the new order.)
		const tAt = new Int32Array(KEYS + 1);
		const sAt = new Int32Array(KEYS + 1);
		for (const t of side.tris) {
			tAt[triKeys[t]! + 1]! += 1;
		}
		for (const s of side.seats) {
			sAt[seatKeys[s]! + 1]! += 1;
		}
		for (let k = 0; k < KEYS; k++) {
			tAt[k + 1]! += tAt[k]!;
			sAt[k + 1]! += sAt[k]!;
		}
		side.tris.forEach((t, i) => {
			const to = (t0 + i) * 3;
			bowl.index.set(index.subarray(t * 3, t * 3 + 3), to);
		});
		side.seats.forEach((s, i) => {
			const to = s0 + i;
			bowl.seat.set(seat.subarray(s * 4, s * 4 + 4), to * 4);
			bowl.seatLight.set(seatLight.subarray(s * 4, s * 4 + 4), to * 4);
		});
		for (let k = 0; k < KEYS; k++) {
			const nt = tAt[k + 1]! - tAt[k]!;
			const ns = sAt[k + 1]! - sAt[k]!;
			if (nt === 0 && ns === 0) {
				continue;
			}
			const tFrom = t0 + tAt[k]!;
			const sFrom = s0 + sAt[k]!;
			// What is round it: added to it, those of its triangles and seats
			// from so many of them on.
			const box = noBox();
			const seatBox = noBox();
			const take = (
				box: Float32Array,
				x: number,
				y: number,
				z: number,
				r: number,
				up: number,
			) => {
				box[0] = Math.min(box[0]!, x - r);
				box[1] = Math.min(box[1]!, y - r);
				box[2] = Math.min(box[2]!, z - r);
				box[3] = Math.max(box[3]!, x + r);
				box[4] = Math.max(box[4]!, y + r);
				box[5] = Math.max(box[5]!, z + up);
			};
			let tIn = 0;
			let sIn = 0;
			const takeTo = (tris: number, seats: number) => {
				for (let i = (tFrom + tIn) * 3; i < (tFrom + tris) * 3; i++) {
					const p = bowl.index[i]! * 3;
					take(box, pos[p]! * u, pos[p + 1]! * u, pos[p + 2]! * u, 0, 0);
				}
				for (let s = sFrom + sIn; s < sFrom + seats; s++) {
					for (const b of [box, seatBox]) {
						take(
							b,
							bowl.seat[s * 4]! * u,
							bowl.seat[s * 4 + 1]! * u,
							bowl.seat[s * 4 + 2]! * u,
							FAN_REACH,
							FAN_UP,
						);
					}
				}
				tIn = tris;
				sIn = seats;
			};
			// (Of the near side's, row by row first.)
			let rows: BowlChunk["rows"];
			if (side.near && many > 0) {
				const tri = upTo(triRows, side.tris, tAt[k]!, nt, many);
				const seat = upTo(seatRows, side.seats, sAt[k]!, ns, many);
				rows = {
					tri: tri.map((n) => n * 3),
					seat,
					box: tri.map((n, r) => {
						takeTo(n, seat[r]!);
						return box.slice();
					}),
				};
			}
			takeTo(nt, ns);
			chunks.push({
				box,
				tri: [tFrom * 3, nt * 3],
				seat: [sFrom, ns],
				seatBox,
				near: side.near,
				roof: k >= ROOF * WEDGES,
				...(rows ? { rows } : {}),
			});
		}
		t0 += side.tris.length;
		s0 += side.seats.length;
	}
	return chunks;
};

// Whether any of `box` (see BowlChunk) is in the sight of the camera whose
// matrix (column by column) is `m`.
export const boxInSight = (m: Float32Array, box: Float32Array) => {
	for (let r = 0; r < 3; r++) {
		// (No list of the two: asked a thousand and more times a frame.)
		for (let sign = 1; sign > -2; sign -= 2) {
			const a = m[3]! + sign * m[r]!;
			const b = m[7]! + sign * m[4 + r]!;
			const c = m[11]! + sign * m[8 + r]!;
			const d = m[15]! + sign * m[12 + r]!;
			const x = a > 0 ? box[3]! : box[0]!;
			const y = b > 0 ? box[4]! : box[1]!;
			const z = c > 0 ? box[5]! : box[2]!;
			if (a * x + b * y + c * z + d < 0) {
				return false;
			}
		}
	}
	return true;
};
// (The same of a box so far round a point: across, down from it, up.)
const AROUND = new Float32Array(6);
export const nearInSight = (
	m: Float32Array,
	x: number,
	y: number,
	z: number,
	across: number,
	down: number,
	up: number,
) => {
	AROUND[0] = x - across;
	AROUND[1] = y - across;
	AROUND[2] = z - down;
	AROUND[3] = x + across;
	AROUND[4] = y + across;
	AROUND[5] = z + up;
	return boxInSight(m, AROUND);
};
