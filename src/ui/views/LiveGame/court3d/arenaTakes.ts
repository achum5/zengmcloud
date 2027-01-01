import { type Bowl, ceilingOver, overCeiling, roofOver } from "./bowlData.ts";
import { toHand } from "./forCard.ts";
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
// Brought down lower than this under a low roof it isn't that look any more
// (nearly on the floor, behind a basket, in a gym with a flat ceiling at 27
// ft): the next of them in its place.
const LOWEST = 12;
// And none looks at anything nearer a roof than this: with one so low, down at
// the floor and the stands across it, not up at the ceiling right overhead.
const UNDER_ROOF = 18;
// How near is round it, for what hangs over it, and how far down from a roof
// that does.
const ROUND = 14;
const HANGS = 13;
// Nothing of the building stands before the camera this near - of a net of
// so many ways out across its picture and up it, all of it, in no more than so
// many of them (a beam far off to one side).
const CLEAR = 25;
const NET = 9;
const NET_HIGH = 0.56;
const NET_HIT = 3;
// (Low trusses it would be up between: so much further down, at a time.)
const LOWER = 3;
// An end with no seats: none further back behind its basket than this.
const NO_SEATS = -8;
// How far behind the front of the near side's stands a phone's is.
const PAST_FRONT = 1;
// The widest lens: how wide a slice across, by how far off it is.
const WIDEST = 1.75;
const seatAt = (bowl: Bowl, i: number): [number, number, number] => [
	bowl.seat[i * 4]! * bowl.unit,
	bowl.seat[i * 4 + 1]! * bowl.unit,
	bowl.seat[i * 4 + 2]! * bowl.unit,
];
const flipped = (x: number, s: 1 | -1) => (s > 0 ? x : COURT_W - x);

// The first of the building met going straight on from a spot along one of
// its axes (0 along the floor, 2 up), `way` 1 or -1: where on that axis.
const nextFrom = (
	bowl: Bowl,
	axis: 0 | 2,
	way: 1 | -1,
	from: [number, number, number],
): number => {
	const { pos, index, unit } = bowl;
	const [p, q] = axis === 0 ? ([1, 2] as const) : ([0, 1] as const);
	let next = Infinity;
	for (let i = 0; i < bowl.opaque; i += 3) {
		const a = index[i]! * 3;
		const b = index[i + 1]! * 3;
		const c = index[i + 2]! * 3;
		const ap = pos[a + p]! * unit - from[p];
		const bp = pos[b + p]! * unit - from[p];
		const cp = pos[c + p]! * unit - from[p];
		if ((ap > 0 && bp > 0 && cp > 0) || (ap < 0 && bp < 0 && cp < 0)) {
			continue;
		}
		const aq = pos[a + q]! * unit - from[q];
		const bq = pos[b + q]! * unit - from[q];
		const cq = pos[c + q]! * unit - from[q];
		// (How much of each corner the spot is.)
		const ka = bp * cq - bq * cp;
		const kb = cp * aq - cq * ap;
		const kc = ap * bq - aq * bp;
		const all = ka + kb + kc;
		if (all === 0 || ka * all < 0 || kb * all < 0 || kc * all < 0) {
			continue;
		}
		const at =
			((ka * pos[a + axis]! + kb * pos[b + axis]! + kc * pos[c + axis]!) /
				all) *
			unit;
		const on = (at - from[axis]) * way;
		if (on > 0 && on < next) {
			next = on;
		}
	}
	return from[axis] + next * way;
};

// The lowest of what is all over a height, so many feet each way round a spot:
// what hangs under a roof - its trusses, its lamps - and not a wall that goes
// on down.
const lowestRound = (
	bowl: Bowl,
	x: number,
	y: number,
	z: number,
	feet: number,
): number => {
	const { pos, index, unit } = bowl;
	const sides = [
		[0, 1, x - feet],
		[0, -1, -x - feet],
		[1, 1, y - feet],
		[1, -1, -y - feet],
	] as const;
	let lowest = Infinity;
	for (let i = 0; i < bowl.opaque; i += 3) {
		const a = index[i]! * 3;
		const b = index[i + 1]! * 3;
		const c = index[i + 2]! * 3;
		// (Most of the building is nowhere near.)
		if (
			Math.max(pos[a + 2]!, pos[b + 2]!, pos[c + 2]!) * unit <= z ||
			Math.max(pos[a]!, pos[b]!, pos[c]!) * unit < x - feet ||
			Math.min(pos[a]!, pos[b]!, pos[c]!) * unit > x + feet ||
			Math.max(pos[a + 1]!, pos[b + 1]!, pos[c + 1]!) * unit < y - feet ||
			Math.min(pos[a + 1]!, pos[b + 1]!, pos[c + 1]!) * unit > y + feet
		) {
			continue;
		}
		let piece = [a, b, c].map((at) => [
			pos[at]! * unit,
			pos[at + 1]! * unit,
			pos[at + 2]! * unit,
		]);
		// (Only what of it is in there.)
		for (const [k, way, least] of sides) {
			const cut: number[][] = [];
			for (const [n, v] of piece.entries()) {
				const w = piece[(n + 1) % piece.length]!;
				const dv = v[k]! * way - least;
				const dw = w[k]! * way - least;
				if (dv >= 0) {
					cut.push(v);
				}
				if (dv >= 0 !== dw >= 0) {
					const t = dv / (dv - dw);
					cut.push(v.map((a, m) => a + (w[m]! - a) * t));
				}
			}
			piece = cut;
			if (piece.length === 0) {
				break;
			}
		}
		const foot = Math.min(...piece.map((v) => v[2]!));
		if (foot > z && foot < lowest) {
			lowest = foot;
		}
	}
	return lowest;
};

// Whether something of the building stands close before a camera at `eye`
// that looks at `look`: over too much of its picture (see NET).
const inTheWay = (
	bowl: Bowl,
	eye: [number, number, number],
	look: [number, number, number],
	wide: number,
	// Only these of its pieces, if so said (see near).
	index: ArrayLike<number> = bowl.index.subarray(0, bowl.opaque),
): boolean => {
	const { pos, unit } = bowl;
	const [fx, fy, fz] = [look[0] - eye[0], look[1] - eye[1], look[2] - eye[2]];
	const flat = Math.hypot(fx, fy);
	const all = Math.hypot(flat, fz);
	// (Across and up the picture, square to the way it looks.)
	const [rx, ry] = [-fy / flat, fx / flat];
	const [ux, uy, uz] = [
		(-fx * fz) / flat / all,
		(-fy * fz) / flat / all,
		flat / all,
	];
	const rays: [number, number, number][] = [];
	const slice = Math.min(wide, all * WIDEST);
	for (let i = 0; i < NET; i++) {
		for (let j = 0; j < NET; j++) {
			const a = ((i + 0.5) / NET - 0.5) * slice;
			const b = ((j + 0.5) / NET - 0.5) * slice * NET_HIGH;
			const ray = [
				fx + rx * a + ux * b,
				fy + ry * a + uy * b,
				fz + uz * b,
			] as const;
			const k = CLEAR / Math.hypot(...ray);
			rays.push([ray[0] * k, ray[1] * k, ray[2] * k]);
		}
	}
	const met = new Set<number>();
	const v = [0, 0, 0, 0, 0, 0, 0, 0, 0];
	for (let i = 0; i < index.length; i += 3) {
		let out = false;
		for (let k = 0; k < 3 && !out; k++) {
			for (let c = 0; c < 3; c++) {
				v[c * 3 + k] = pos[index[i + c]! * 3 + k]! * unit - eye[k]!;
			}
			const [a, b, c] = [v[k]!, v[k + 3]!, v[k + 6]!];
			out =
				(a > CLEAR && b > CLEAR && c > CLEAR) ||
				(a < -CLEAR && b < -CLEAR && c < -CLEAR);
		}
		if (out) {
			continue;
		}
		const [ax, ay, az, bx, by, bz, cx, cy, cz] = v as [
			number,
			number,
			number,
			number,
			number,
			number,
			number,
			number,
			number,
		];
		// (How much of the volume from the eye to the piece, and which side of
		// each of its edges the ray goes by.)
		// (Each edge's side of the eye once, for all of them.)
		const [ux0, uy0, uz0] = [
			by * cz - bz * cy,
			bz * cx - bx * cz,
			bx * cy - by * cx,
		];
		const [ux1, uy1, uz1] = [
			cy * az - cz * ay,
			cz * ax - cx * az,
			cx * ay - cy * ax,
		];
		const [ux2, uy2, uz2] = [
			ay * bz - az * by,
			az * bx - ax * bz,
			ax * by - ay * bx,
		];
		const vol = ax * ux0 + ay * uy0 + az * uz0;
		if (vol === 0) {
			continue;
		}
		for (let k = 0; k < rays.length; k++) {
			const [x, y, z] = rays[k]!;
			const ka = x * ux0 + y * uy0 + z * uz0;
			const kb = x * ux1 + y * uy1 + z * uz1;
			const kc = x * ux2 + y * uy2 + z * uz2;
			const sum = ka + kb + kc;
			// (On ahead of the eye, no further than CLEAR.)
			if (
				sum !== 0 &&
				ka * sum >= 0 &&
				kb * sum >= 0 &&
				kc * sum >= 0 &&
				vol / sum > 0 &&
				vol / sum < 1 &&
				met.add(k).size > NET_HIT
			) {
				return true;
			}
		}
	}
	return false;
};

// WHERE A CAMERA GOING THROUGH THE BUILDING HAS A CLEAR WAY: one whose way is
// the same in every building (the lead-in's, craning down from high in a
// corner - see leadIn.ts), moved along the stands and down, as little as there
// is to it, till nothing of this one stands close before it - an arch, a
// truss, a roof that comes down over the corner. Once a way, for each building.
const ASIDE = [0, 4, -4, 8, -8, 12, -12, 16, -16, 20];
const DOWN = [0, -4, -8, -12];
// (Along it, how far apart it is looked from: a post is no wider.)
const APART = 3;
type Spot = { x: number; y: number; z: number };
const ways = new WeakMap<Bowl, Map<string, { y: number; z: number }>>();
export const clearWay = (
	bowl: Bowl,
	from: Spot,
	to: Spot,
	look: Spot,
	wide: number,
): { y: number; z: number } => {
	let kept = ways.get(bowl);
	if (!kept) {
		kept = new Map();
		ways.set(bowl, kept);
	}
	const key = [from.x, from.y, from.z, to.x, to.y, to.z].join();
	const had = kept.get(key);
	if (had) {
		return had;
	}
	let out = { y: 0, z: 0 };
	// (Over all of a low roof it isn't drawn, nor what hangs from it: nothing
	// in its way - see bowlData.ts overCeiling.)
	toHand(bowl);
	if (!overCeiling(Math.min(from.z, to.z), ceilingOver(bowl))) {
		const { pos, unit } = bowl;
		// (What of it is near enough to that way to be in it, once.)
		const reach = [
			[from.x, to.x, 0, 0],
			[from.y, to.y, Math.min(...ASIDE), Math.max(...ASIDE)],
			[from.z, to.z, Math.min(...DOWN), 0],
		].map(([a, b, less, more]) => [
			(Math.min(a!, b!) + less! - CLEAR) / unit,
			(Math.max(a!, b!) + more! + CLEAR) / unit,
		]);
		const near: number[] = [];
		for (let i = 0; i < bowl.opaque; i += 3) {
			const a = bowl.index[i]!;
			const b = bowl.index[i + 1]!;
			const c = bowl.index[i + 2]!;
			let inReach = true;
			for (let k = 0; k < 3 && inReach; k++) {
				const [p, q, r] = [pos[a * 3 + k]!, pos[b * 3 + k]!, pos[c * 3 + k]!];
				const [least, most] = reach[k] as [number, number];
				inReach =
					(p >= least || q >= least || r >= least) &&
					(p <= most || q <= most || r <= most);
			}
			if (inReach) {
				near.push(a, b, c);
			}
		}
		const n = Math.ceil(
			Math.hypot(to.x - from.x, to.y - from.y, to.z - from.z) / APART,
		);
		const over = roofOver(bowl);
		const tries = DOWN.flatMap((z) => ASIDE.map((y) => ({ y, z }))).sort(
			(a, b) => Math.abs(a.y) + Math.abs(a.z) - Math.abs(b.y) - Math.abs(b.z),
		);
		out =
			tries.find(({ y, z }) => {
				for (let i = 0; i <= n; i++) {
					const at = (a: number, b: number) => a + ((b - a) * i) / n;
					const [ex, ey, ez] = [
						at(from.x, to.x),
						at(from.y, to.y) + y,
						at(from.z, to.z) + z,
					];
					if (
						ez > over(ex, ey) ||
						inTheWay(bowl, [ex, ey, ez], [look.x, look.y, look.z], wide, near)
					) {
						return false;
					}
				}
				return true;
			}) ?? out;
	}
	kept.set(key, out);
	return out;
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
	toHand(bowl);
	const { from, to } = take;
	const lookTop = bowl.anchors.roof - UNDER_ROOF;
	// (Back over the end's seats: no further than there are any - with none
	// there, than its wall.)
	let by = 0;
	if (from[0] < 0) {
		let last = 0;
		for (let i = 0; i < bowl.seats; i++) {
			const [x, y] = seatAt(bowl, i);
			if (Math.abs(y - from[1]) < 15) {
				last = Math.min(last, flipped(x, s));
			}
		}
		if (last > NO_SEATS) {
			const wall = nextFrom(bowl, 0, s > 0 ? -1 : 1, [
				COURT_W / 2,
				from[1],
				Math.min(from[2], bowl.anchors.catwalk),
			]);
			last = Math.min(last, Math.max(from[0], flipped(wall, s)));
		}
		by = Math.max(0, last + IN_FRONT - from[0]);
	}
	const clear = (by: number, up: number) =>
		// (As it opens, and as it is over: coming down, or going in, it may meet
		// what it looked over or past.)
		[from, to].every((at, i) => {
			const a = take.aim[i]!;
			return !inTheWay(
				bowl,
				[flipped(at[0] + by, s), at[1], at[2] + up],
				[flipped(a[0], s), a[1], Math.min(a[2], lookTop)],
				take.wide,
			);
		});
	let out: { by: number; up: number } | undefined;
	let nowhere: { by: number; up: number } | undefined;
	const rooms: { by: number; up: number; least: number }[] = [];
	for (let k = 0; k < STEPS && !out; k++, by += STEP) {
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
			const [x, z] = [flipped(at[0] + by, s), seats + OVER / 2];
			let lid = nextFrom(bowl, 2, 1, [x, at[1], z]);
			if (lid - UNDER_BY < at[2]) {
				// (Down under it, clear of what hangs from it round there too.)
				lid = Math.min(
					lid,
					lowestRound(bowl, x, at[1], Math.max(z, lid - HANGS), ROUND),
				);
			}
			least = Math.max(least, seats > 0 ? seats + OVER - at[2] : -Infinity);
			most = Math.min(most, lid - UNDER_BY - at[2]);
		}
		const here = { by, up: Math.max(least, Math.min(0, most)) };
		if (least <= most) {
			if (most >= -DOWN_BY && clear(by, here.up)) {
				out = here;
			}
			rooms.push({ ...here, least });
		}
		// (Nowhere better: the first there is room at all.)
		if (least <= most || k === STEPS - 1) {
			nowhere ??= here;
		}
	}
	// (Up between trusses it doesn't see past, wherever it is: down from under
	// them, over the seats still.)
	for (const { by, up, least } of out ? [] : rooms) {
		for (
			let low = up - LOWER;
			!out &&
			low >= Math.max(least, up - DOWN_BY, LOWEST - Math.min(from[2], to[2]));
			low -= LOWER
		) {
			if (clear(by, low)) {
				out = { by, up: low };
			}
		}
	}
	out ??= nowhere;
	out ??= { by: 0, up: 0 };
	kept.set(key, out);
	return out;
};

// How much further back a phone's look is, and how much higher, in this
// building: behind the front of the near side's stands (not drawn only from
// there), and over the rows rolled out before them, which are.
const phonePlaced = new WeakMap<
	Bowl,
	Map<string, { by: number; up: number }>
>();
const phonePlaceIn = (
	bowl: Bowl,
	take: ArenaTake,
	s: 1 | -1,
): { by: number; up: number } => {
	let kept = phonePlaced.get(bowl);
	if (!kept) {
		kept = new Map();
		phonePlaced.set(bowl, kept);
	}
	const key = `${take.from.join()}|${s}`;
	let out = kept.get(key);
	if (!out) {
		const ends = [take.from, take.to];
		const by = Math.max(
			0,
			bowl.anchors.y1 + PAST_FRONT - Math.min(...ends.map((at) => at[1])),
		);
		let up = 0;
		for (let i = 0; i < bowl.seats - bowl.near.seats; i++) {
			const [x, y, z] = seatAt(bowl, i);
			for (const at of ends) {
				if (Math.hypot(flipped(x, s) - at[0], y - at[1] - by) < NEAR_BY) {
					up = Math.max(up, z + OVER - at[2]);
				}
			}
		}
		out = { by, up };
		kept.set(key, out);
	}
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
	const s = n % 2 === 0 ? 1 : -1;
	const its = first ? 0 : n >> 1;
	const take =
		(bowl && !plain
			? takes
					.map((_, i) => takes[(its + i) % takes.length]!)
					.find((t) => {
						const { up } = placeIn(bowl, t, s);
						return up >= 0 || Math.min(t.from[2], t.to[2]) + up >= LOWEST;
					})
			: undefined) ?? takes[its]!;
	// (The near side's own seats are not in the picture for a phone's.)
	const { by, up } = bowl && !plain ? placeIn(bowl, take, s) : { by: 0, up: 0 };
	const phone = bowl && plain ? phonePlaceIn(bowl, take, s) : { by: 0, up: 0 };
	const at = (i: 0 | 1 | 2) => take.from[i] + (take.to[i] - take.from[i]) * u;
	const [a, b] = take.aim;
	const aim = (i: 0 | 1 | 2) => a[i] + (b[i] - a[i]) * u;
	const eye = {
		x: flipped(at(0) + by, s),
		y: at(1) + phone.by,
		z: at(2) + up + phone.up,
	};
	const look = {
		x: flipped(aim(0), s),
		y: aim(1),
		z:
			bowl && !plain
				? Math.min(aim(2), bowl.anchors.roof - UNDER_ROOF)
				: aim(2),
	};
	// (Moved in close, no wider a lens than a real one.)
	const off = Math.hypot(look.x - eye.x, look.y - eye.y, look.z - eye.z);
	return {
		shot: {
			...look,
			width: Math.min(
				take.wide * (on === "plain" ? HELD_WIDE : 1),
				off * WIDEST,
			),
		},
		rig: { ...RIG, at: eye },
	};
};
