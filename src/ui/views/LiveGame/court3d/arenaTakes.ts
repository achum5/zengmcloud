import type { Bowl } from "./bowlData.ts";
import type { Rig, Shot } from "./camera.ts";
import { COURT_W } from "./geometry.ts";

// THE BUILDING, SHOWN OFF: the looks round it before the opening tip, over a
// break and once the game is over, each a real camera in true perspective
// going slowly the whole way through it, as a broadcast's beauty shots are.
// Where each stands is the same in every building, but for how high: over the
// heads of whoever sits there in that one (see over).

export type ArenaTake = {
	// Where its camera is as it opens, and as it is over (feet).
	from: [number, number, number];
	to: [number, number, number];
	// What it looks at, and how wide a slice across there is in the picture.
	aim: [[number, number, number], [number, number, number]];
	wide: number;
};

// From the top of the end's seats, coming down toward the floor: both decks
// all the way round it, the board over the middle of it.
const TOP: ArenaTake = {
	from: [-104, 25, 70],
	to: [-97, 25, 66],
	aim: [
		[47, 25, 21],
		[47, 25, 21],
	],
	wide: 182,
};
// Over the corner's front rows, going round it, the board overhead.
const CORNER: ArenaTake = {
	from: [-40, -25, 19],
	to: [-34, -21, 21],
	aim: [
		[59, 32, 25],
		[64, 34, 25],
	],
	wide: 178,
};
// Down on the floor behind the basket, off to one side of it, coming up: the
// stands from their first row to the roof.
const FLOOR: ArenaTake = {
	from: [-16.5, 38.5, 8],
	to: [-14, 35, 9.4],
	aim: [
		[80, 20, 23],
		[80, 20, 25],
	],
	wide: 150,
};
export const RICH = [TOP, CORNER, FLOOR];

// A phone's (and any at less than its top step of detail - see detail.ts):
// from the near side, whose stands are not drawn for a camera out over them
// (see bowlGl.ts nearShown), up across the floor at the far ones, a corner of
// the building in it and the board overhead. (All the way round it, as above,
// is twice the faces to draw.)
const ACROSS: ArenaTake = {
	from: [0, 85, 18],
	to: [5, 83, 20.5],
	aim: [
		[57, -6, 23],
		[60, -6, 23.5],
	],
	wide: 98,
};
const UNDER: ArenaTake = {
	from: [65, 84, 14.5],
	to: [59, 83, 17],
	aim: [
		[47, -20, 24],
		[45, -20, 24.5],
	],
	wide: 100,
};
export const PLAIN = [ACROSS, UNDER];
// (Held on its side, so much wider: as much of the building up and down.)
const HELD_WIDE = 1.15;

// Over the seats it is over by this much at least (feet: a man stood up in
// them, his arms up, and room to spare) - every seat no further off than
// NEAR_BY; under whatever is over it there, a deck or the roof, by UNDER_BY;
// and in front of the last row by so much, in a building not so deep - or
// further in, STEP at a time, till there is that much room without coming
// down by more than DOWN_BY (out from under a deck, in one so deep that its
// own is further back).
const OVER = 9;
const NEAR_BY = 7;
const UNDER_BY = 5;
const IN_FRONT = 8;
const DOWN_BY = 12;
const STEP = 4;
const STEPS = 12;
const seatAt = (bowl: Bowl, i: number): [number, number, number] => [
	bowl.seat[i * 4]! * bowl.unit,
	bowl.seat[i * 4 + 1]! * bowl.unit,
	bowl.seat[i * 4 + 2]! * bowl.unit,
];
const flipped = (x: number, s: 1 | -1) => (s > 0 ? x : COURT_W - x);

// The lowest thing in the building over a spot, from a height up.
const lidOver = (bowl: Bowl, x: number, y: number, z: number): number => {
	const { pos, index, unit } = bowl;
	let lid = Infinity;
	for (let i = 0; i < bowl.opaque; i += 3) {
		const a = index[i]! * 3;
		const b = index[i + 1]! * 3;
		const c = index[i + 2]! * 3;
		const ax = pos[a]! * unit - x;
		const bx = pos[b]! * unit - x;
		const cx = pos[c]! * unit - x;
		if ((ax > 0 && bx > 0 && cx > 0) || (ax < 0 && bx < 0 && cx < 0)) {
			continue;
		}
		const ay = pos[a + 1]! * unit - y;
		const by = pos[b + 1]! * unit - y;
		const cy = pos[c + 1]! * unit - y;
		// (How much of each corner the spot is.)
		const ka = bx * cy - by * cx;
		const kb = cx * ay - cy * ax;
		const kc = ax * by - ay * bx;
		const all = ka + kb + kc;
		if (all === 0 || ka * all < 0 || kb * all < 0 || kc * all < 0) {
			continue;
		}
		const at =
			((ka * pos[a + 2]! + kb * pos[b + 2]! + kc * pos[c + 2]!) / all) * unit;
		if (at > z && at < lid) {
			lid = at;
		}
	}
	return lid;
};

// How far in a take is moved in this building, and how far up or down: once
// each, and all through it the same.
const placed = new WeakMap<Bowl, Map<string, { by: number; up: number }>>();
const placeIn = (
	bowl: Bowl,
	take: ArenaTake,
	s: 1 | -1,
): { by: number; up: number } => {
	let kept = placed.get(bowl);
	if (!kept) {
		kept = new Map();
		placed.set(bowl, kept);
	}
	const key = `${take.from.join()}|${s}`;
	const had = kept.get(key);
	if (had) {
		return had;
	}
	const { from, to } = take;
	// (Back over the end's seats: no further than there are any.)
	let by = 0;
	if (from[0] < 0) {
		let last = 0;
		for (let i = 0; i < bowl.seats; i++) {
			const [x, y] = seatAt(bowl, i);
			if (Math.abs(y - from[1]) < 15) {
				last = Math.min(last, flipped(x, s));
			}
		}
		by = Math.max(0, last + IN_FRONT - from[0]);
	}
	let out: { by: number; up: number } | undefined;
	for (let k = 0; k < STEPS; k++, by += STEP) {
		// (Up over the seats, down under what is over them: from its lower
		// end up, to its higher one down.)
		let least = -Infinity;
		let most = Infinity;
		for (const at of [from, to]) {
			let seats = 0;
			for (let i = 0; i < bowl.seats; i++) {
				const [x, y, z] = seatAt(bowl, i);
				if (Math.hypot(flipped(x, s) - at[0] - by, y - at[1]) < NEAR_BY) {
					seats = Math.max(seats, z);
				}
			}
			const lid = lidOver(
				bowl,
				flipped(at[0] + by, s),
				at[1],
				seats + OVER / 2,
			);
			least = Math.max(least, seats > 0 ? seats + OVER - at[2] : -Infinity);
			most = Math.min(most, lid - UNDER_BY - at[2]);
		}
		const here = { by, up: Math.max(least, Math.min(0, most)) };
		if (least <= most && most >= -DOWN_BY) {
			out = here;
			break;
		}
		// (Nowhere better: the first there is room at all.)
		if (!out && (least <= most || k === STEPS - 1)) {
			out = here;
		}
	}
	out ??= { by: 0, up: 0 };
	kept.set(key, out);
	return out;
};

const RIG: Rig = { back: 0, high: 0, slide: 0, upright: false };

// `pick` (0 to 1): which take it is, and from which end; `u` (0 to 1): how far
// through it; `on`: what it is for - a phone's, its picture squarer (`narrow`)
// or held on its side (`plain`), or any other; `first`: the first of them, the
// one that shows the most (before the tip, the game over).
export const arenaTake = (
	bowl: Bowl | undefined,
	pick: number,
	u: number,
	on: "rich" | "plain" | "narrow",
	first: boolean,
): { shot: Shot; rig: Rig } => {
	const plain = on !== "rich";
	const takes = plain ? PLAIN : RICH;
	const n = Math.min(takes.length * 2 - 1, Math.floor(pick * takes.length * 2));
	const take = takes[first ? 0 : n >> 1]!;
	const s = n % 2 === 0 ? 1 : -1;
	// (The near side's own seats are not in the picture for a phone's.)
	const { by, up } = bowl && !plain ? placeIn(bowl, take, s) : { by: 0, up: 0 };
	const at = (i: 0 | 1 | 2) => take.from[i] + (take.to[i] - take.from[i]) * u;
	const [a, b] = take.aim;
	const aim = (i: 0 | 1 | 2) => a[i] + (b[i] - a[i]) * u;
	return {
		shot: {
			x: flipped(aim(0), s),
			y: aim(1),
			z: aim(2),
			width: take.wide * (on === "plain" ? HELD_WIDE : 1),
		},
		rig: { ...RIG, at: { x: flipped(at(0) + by, s), y: at(1), z: at(2) + up } },
	};
};
