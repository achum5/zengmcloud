import { barnChecksum, barnRuns } from "./barnSections.ts";
import { courtsideSeats, type CourtsideSeat } from "./arena.ts";
import type { Bowl } from "./bowlData.ts";
import type { SeatPlace } from "./cameraSetting.ts";
import { SEAT } from "./courtsidePeople.ts";
import { COURT_H, COURT_W, withEnds } from "./geometry.ts";
import type { RealRow, RealRows } from "./seatRows.ts";
import type { SectionPlace } from "./seatSections.ts";

// EVERY SEAT IN THE BUILDING, BY SECTION, ROW AND SEAT - read off the seats
// themselves (see bowlData.ts: where each is, the way it faces), so any bowl
// has its own the moment it is built: a row is the seats side by side with no
// aisle between them, a section the rows one behind another between the same
// two aisles. What a real building calls each section is in seatSections.ts,
// its rows and seats in seatRows.ts; anywhere else they are numbered round it,
// deck by deck.

export type SeatRow = {
	name: string;
	// Which of the bowl's seats, from seat 1 on.
	seats: number[];
	// The numbers on the real row's: the first, and how many (it can have one
	// more or less than are here).
	from: number;
	count: number;
};
export type SeatSection = {
	name: string;
	// The middle of it (feet).
	x: number;
	y: number;
	z: number;
	rows: SeatRow[];
	// Seats that are here in a row the real one doesn't have.
	spare: number[];
};

const rowOf = (
	name: string,
	seats: number[],
	from = 1,
	to = from + seats.length - 1,
): SeatRow => ({ name, seats, from, count: to - from + 1 });
// Which seat here a row's i'th is, and the other way round.
export const seatIn = ({ seats, count }: SeatRow, i: number) =>
	seats[Math.floor(((i + 0.5) / count) * seats.length)]!;
export const placeIn = ({ seats, count }: SeatRow, seat: number) =>
	Math.floor(((seats.indexOf(seat) + 0.5) / seats.length) * count);

export type Seats = Pick<Bowl, "seats" | "seat" | "unit" | "homeLeft">;

// THE CHAIRS ON THE FLOOR, the same in every building (see arena.ts
// courtsideSeats): numbered on after the building's own seats. Not the
// staff's, nor the reporter's.
const CHAIR_ROWS = { endRows: 2, cornerRows: 2, nearRows: 2 };
const chairs = new Map<boolean, CourtsideSeat[]>();
// (The reporter's is by the home team's bench: see geometry.ts.)
const chairsHere = ({ homeLeft = false }: Seats) =>
	chairs.getOrInsertComputed(homeLeft, () =>
		withEnds(homeLeft, false, () => courtsideSeats(CHAIR_ROWS)).seats.filter(
			(s) => s.staff === undefined && !s.reporter,
		),
	);
const houses = new WeakMap<object, Seats>();
export const houseSeats = (bowl: Seats): Seats => {
	let house = houses.get(bowl);
	if (!house) {
		const more = chairsHere(bowl);
		const seat = new Int16Array((bowl.seats + more.length) * 4);
		seat.set(bowl.seat.subarray(0, bowl.seats * 4));
		for (const [i, { at, face }] of more.entries()) {
			seat.set(
				[
					at.x / bowl.unit,
					at.y / bowl.unit,
					(at.z + SEAT) / bowl.unit,
					(Math.atan2(face.y, face.x) / Math.PI) * 32767,
				].map(Math.round),
				(bowl.seats + i) * 4,
			);
		}
		house = { seats: bowl.seats + more.length, seat, unit: bowl.unit };
		houses.set(bowl, house);
	}
	return house;
};
// By where they are: round the court from left of the scorer's table.
const chairSections = (bowl: Seats): SeatSection[] => {
	const here = chairsHere(bowl);
	const sides = groupBy(here.keys(), (i) => {
		const { end, near, at } = here[i]!;
		return end === 1
			? 3
			: near
				? 4
				: end === 0
					? 5
					: at.x < COURT_W / 2
						? 1
						: 2;
	});
	return [...sides]
		.toSorted(([a], [b]) => a - b)
		.map(([side, all]) => {
			const of = all.map((i) => ({ i, ...here[i]!.at }));
			// (As in the stands: seat 1 to the left, looking out at the court.)
			const along = (p: (typeof of)[number]) =>
				side === 3 ? p.y : side === 5 ? -p.y : side === 4 ? -p.x : p.x;
			const mean = (f: (p: (typeof of)[number]) => number) =>
				of.reduce((sum, p) => sum + f(p), 0) / of.length;
			return {
				name: `Courtside ${side}`,
				x: mean((p) => p.x),
				y: mean((p) => p.y),
				z: SEAT,
				rows: [...groupBy(of, (p) => p.z)]
					.toSorted(([a], [b]) => a - b)
					.map(([, row], r) =>
						rowOf(
							String(r + 1),
							row
								.toSorted((a, b) => along(a) - along(b))
								.map((p) => bowl.seats + p.i),
						),
					),
				spare: [],
			};
		});
};

// Side by side: no further apart than this along the row (an aisle is a yard
// and more), nor this far out of line, or up.
const BESIDE = 3;
const IN_LINE = 0.95;
const LEVEL_WITH = 0.3;
// One behind another: so far back, so far up at most.
const BEHIND = [1.4, 4.8] as const;
const UP = [-0.25, 3.4] as const;
const SQUARE = 1.15;
// Two rows are the same section's if the most of the longer has the other
// behind it.
const SAME_ENDS = 0.62;
// A section is this many rows at least: fewer (a last row on past the
// aisles) are given to those they run on behind or in front of.
const LEAST_ROWS = 3;
const NEXT_TO = 6.5;

type At = { x: number; y: number; z: number; fx: number; fy: number };

const find = (up: Int32Array, i: number): number => {
	while (up[i] !== i) {
		up[i] = up[up[i]!]!;
		i = up[i]!;
	}
	return i;
};

// The seats by where they are, for those near one.
const CELL = 7;
const grid = (at: At[]) => {
	const cells = new Map<number, number[]>();
	const key = (x: number, y: number) =>
		(Math.floor(x / CELL) + 512) * 1024 + Math.floor(y / CELL) + 512;
	at.forEach((p, i) => {
		const k = key(p.x, p.y);
		const c = cells.get(k);
		if (c) {
			c.push(i);
		} else {
			cells.set(k, [i]);
		}
	});
	return (p: At, see: (j: number) => void) => {
		for (let dx = -1; dx <= 1; dx++) {
			for (let dy = -1; dy <= 1; dy++) {
				for (const j of cells.get(key(p.x + dx * CELL, p.y + dy * CELL)) ??
					[]) {
					see(j);
				}
			}
		}
	};
};

const seatsAt = ({ seats, seat, unit }: Seats): At[] =>
	Array.from({ length: seats }, (_, s) => {
		const a = (seat[s * 4 + 3]! / 32767) * Math.PI;
		return {
			x: seat[s * 4]! * unit,
			y: seat[s * 4 + 1]! * unit,
			z: seat[s * 4 + 2]! * unit,
			fx: Math.cos(a),
			fy: Math.sin(a),
		};
	});

// THE BLOCKS OF SEATS BETWEEN THE AISLES: which each seat is in, and which
// run of seats side by side in it.
export const seatBlocks = (bowl: Seats) => {
	const at = seatsAt(bowl);
	const n = at.length;
	const near = grid(at);
	const up = Int32Array.from({ length: n }, (_, i) => i);
	const behind = new Int32Array(n).fill(-1);
	for (let i = 0; i < n; i++) {
		const p = at[i]!;
		let far = Infinity;
		near(p, (j) => {
			if (j === i) {
				return;
			}
			const q = at[j]!;
			const dx = q.x - p.x;
			const dy = q.y - p.y;
			const dz = q.z - p.z;
			const out = dx * p.fx + dy * p.fy;
			const along = Math.abs(dy * p.fx - dx * p.fy);
			if (p.fx * q.fx + p.fy * q.fy < 0.9) {
				return;
			}
			if (
				along < BESIDE &&
				Math.abs(out) < IN_LINE &&
				Math.abs(dz) < LEVEL_WITH
			) {
				up[find(up, i)] = find(up, j);
			} else if (
				along < SQUARE &&
				-out > BEHIND[0] &&
				-out < BEHIND[1] &&
				dz > UP[0] &&
				dz < UP[1] &&
				-out + along < far
			) {
				far = -out + along;
				behind[i] = j;
			}
		});
	}
	const run = Int32Array.from({ length: n }, (_, i) => find(up, i));
	const long = new Map<number, number>();
	for (const r of run) {
		long.set(r, (long.get(r) ?? 0) + 1);
	}
	// (How many of a run's seats have one of the next's behind them.)
	const pairs = new Map<number, number>();
	for (let i = 0; i < n; i++) {
		const j = behind[i]!;
		if (j >= 0) {
			const k = run[i]! * n + run[j]!;
			pairs.set(k, (pairs.get(k) ?? 0) + 1);
		}
	}
	const block = Int32Array.from({ length: n }, (_, i) => i);
	for (const [k, seats] of pairs) {
		const a = Math.floor(k / n);
		const b = k % n;
		if (seats >= SAME_ENDS * Math.max(long.get(a)!, long.get(b)!)) {
			block[find(block, a)] = find(block, b);
		}
	}
	// (So many rows to each.)
	const rows = new Map<number, number>();
	for (const r of long.keys()) {
		const b = find(block, r);
		rows.set(b, (rows.get(b) ?? 0) + 1);
	}
	const of = Int32Array.from(run, (r) => find(block, r));
	// The odd rows left over, each seat with the nearest one's behind it or in
	// front - from the ones beside a section on out.
	let left = [...of.keys()].filter((i) => rows.get(of[i]!)! < LEAST_ROWS);
	const whole = new Uint8Array(n).fill(1);
	for (const i of left) {
		whole[i] = 0;
	}
	for (let round = 0; round < LEAST_ROWS && left.length > 0; round++) {
		const took: [number, number][] = [];
		for (const i of left) {
			const p = at[i]!;
			let best = Infinity;
			let to = -1;
			near(p, (j) => {
				const q = at[j]!;
				if (!whole[j] || p.fx * q.fx + p.fy * q.fy < 0.85) {
					return;
				}
				const dx = q.x - p.x;
				const dy = q.y - p.y;
				const off = Math.hypot(dx, dy);
				if (off < Math.min(best, NEXT_TO) && Math.abs(q.z - p.z) < UP[1]) {
					best = off;
					to = of[j]!;
				}
			});
			if (to >= 0) {
				took.push([i, to]);
			}
		}
		if (took.length === 0) {
			break;
		}
		for (const [i, b] of took) {
			of[i] = b;
			whole[i] = 1;
		}
		left = left.filter((i) => !whole[i]);
	}
	return { at, run, block: of };
};

// A point of a section's is in the block its nearest seat is in, this near
// (up counts for more: a deck hangs over the one under it).
const IN_BLOCK = 12;
const UP_COUNTS = 2;
// Rows no higher than this are the floor's own chairs.
const FLOOR = 4.4;
// A block this small on its own is a box's, not a section.
const LEAST_SEATS = 24;
// A deck starts this much over the one under it.
const DECK_UP = 9;
// Two rows: so much higher, or on the flat so much further back.
const ROW_UP = 0.14;
// Rows that climb along themselves: at least so much a foot.
const CLIMBS = 0.02;
const ROW_BACK = 1.5;
// The same row across an aisle: no more than this higher.
const SAME_ROW = 1;
// (And never the row right behind it: a seat this near, more back than along.)
const RIGHT_BEHIND = 4;
// A seat or three on their own are the next ones' along, this near.
const FEW = 4;
const NEXT_TO_FEW = 9;

const MID_X = COURT_W / 2;
const MID_Y = COURT_H / 2;
// How far round the building, clockwise from over the middle of the scorer's
// table (seen from above, the TV camera's side at the foot): 0..1.
const round = (x: number, y: number) =>
	(Math.atan2(x - MID_X, MID_Y - y) / (2 * Math.PI) + 1) % 1;

const middleOf = (at: At[], seats: number[]) => {
	let x = 0;
	let y = 0;
	let z = 0;
	for (const s of seats) {
		x += at[s]!.x;
		y += at[s]!.y;
		z += at[s]!.z;
	}
	const n = seats.length;
	return { x: x / n, y: y / n, z: z / n };
};

const groupBy = <T, K>(seats: Iterable<T>, by: (seat: T) => K) => {
	const groups = new Map<K, T[]>();
	for (const s of seats) {
		const k = by(s);
		const group = groups.get(k);
		if (group) {
			group.push(s);
		} else {
			groups.set(k, [s]);
		}
	}
	return groups;
};

// The rows of one block, from the front one back.
const blockRows = (at: At[], run: Int32Array, seats: number[]) => {
	const fx = seats.reduce((sum, s) => sum + at[s]!.fx, 0);
	const fy = seats.reduce((sum, s) => sum + at[s]!.fy, 0);
	const f = Math.hypot(fx, fy) || 1;
	const depth = (s: number) => -(at[s]!.x * fx + at[s]!.y * fy) / f;
	const beside = (s: number) => (at[s]!.y * fx - at[s]!.x * fy) / f;
	// (Its rows may climb from one end of them to the other, as the Omni's
	// corners do: so much a foot along, and a row is what is level but for that.)
	let climb = 0;
	let spread = 0;
	for (const own of groupBy(seats, (s) => run[s]!).values()) {
		const { z } = middleOf(at, own);
		const mid = own.reduce((sum, s) => sum + beside(s), 0) / own.length;
		for (const s of own) {
			climb += (beside(s) - mid) * (at[s]!.z - z);
			spread += (beside(s) - mid) ** 2;
		}
	}
	const slope = spread > 0 ? climb / spread : 0;
	const high = (s: number) => at[s]!.z - slope * beside(s);
	const rows: number[][] = [];
	let z = -Infinity;
	for (const s of seats.toSorted((a, b) => high(a) - high(b))) {
		const last = rows.at(-1);
		if (
			last &&
			(high(s) - z < ROW_UP ||
				(Math.abs(slope) > CLIMBS && run[last.at(-1)!] === run[s]))
		) {
			last.push(s);
		} else {
			rows.push([s]);
		}
		z = high(s);
	}
	return rows.flatMap((row) => {
		if (at[row[0]!]!.z > FLOOR) {
			return [row];
		}
		// (On the flat, one behind another.)
		const flat: number[][] = [];
		let last = -Infinity;
		for (const s of row.toSorted((a, b) => depth(a) - depth(b))) {
			if (depth(s) - last > ROW_BACK) {
				flat.push([]);
			}
			last = depth(s);
			flat.at(-1)!.push(s);
		}
		return flat;
	});
};

// (As the one faces, and as the two of them do between them: the next seat round
// a sharp bend is more back than along as one of them does alone.)
const isBehind = (at: At[], a: number[], b: number[]) =>
	a.some((s) => {
		const p = at[s]!;
		return b.some((t) => {
			const q = at[t]!;
			const dx = q.x - p.x;
			const dy = q.y - p.y;
			const back = (fx: number, fy: number) =>
				Math.abs(dx * fx + dy * fy) > Math.abs(dx * fy - dy * fx);
			return (
				Math.hypot(dx, dy) < RIGHT_BEHIND &&
				back(p.fx, p.fy) &&
				back(p.fx + q.fx, p.fy + q.fy)
			);
		});
	});

// A section's, the same: where it is in more than one block, a row goes on
// from one to the next at much the same height.
const rowsOf = (
	at: At[],
	{ block, run }: { block: Int32Array; run: Int32Array },
	seats: number[],
	back: boolean,
): number[][] => {
	const pieces = [...groupBy(seats, (s) => block[s]!).values()].toSorted(
		(a, b) => b.length - a.length,
	);
	const rows: { z: number; seats: number[] }[] = [];
	for (const piece of pieces) {
		// (The nearest in height first: a row this piece alone has would take the
		// next one's place, and every row after it be one off.)
		const own = blockRows(at, run, piece).map((seats) => ({
			z: middleOf(at, seats).z,
			seats,
		}));
		const pairs = own
			.flatMap((mine) =>
				rows.map((row) => ({ mine, row, up: Math.abs(row.z - mine.z) })),
			)
			.filter(({ up }) => up < SAME_ROW)
			.toSorted((a, b) => a.up - b.up);
		const has = new Set<object>();
		for (const { mine, row } of pairs) {
			if (
				!has.has(mine) &&
				!has.has(row) &&
				!isBehind(at, mine.seats, row.seats)
			) {
				has.add(mine);
				has.add(row);
				row.seats.push(...mine.seats);
			}
		}
		rows.push(...own.filter((mine) => !has.has(mine)));
	}
	const mid = middleOf(at, seats);
	const from = round(mid.x, mid.y);
	const along = (s: number) =>
		((round(at[s]!.x, at[s]!.y) - from + 1.5) % 1) * (back ? -1 : 1);
	return rows
		.toSorted((a, b) => a.z - b.z)
		.map((row) => row.seats.toSorted((a, b) => along(a) - along(b)));
};

// The real rows over the ones here, front to front and back to back: those on
// the floor over those on the floor, if it has any.
const calledRows = (
	front: number[][],
	own: number[][],
	real: RealRow[] | undefined,
): Pick<SeatSection, "rows" | "spare"> => {
	const all = [...front, ...own];
	if (!real) {
		return { rows: all.map((r, i) => rowOf(String(i + 1), r)), spare: [] };
	}
	const spare = new Set(all);
	const last = (rows: number[][]) => rows.length - 1;
	const over = (rows: number[][], names: RealRow[]) => {
		let [a, b, from, to] = [0, last(rows), 0, names.length - 1];
		return names.map((row, i) => {
			if (row.at) {
				[a, b] = row.at;
				from = i;
				const next = names.findIndex((r, j) => j > i && r.at);
				to = (next < 0 ? names.length : next) - 1;
			}
			const at = Math.round(
				a + ((i - from) * (b - a)) / Math.max(1, to - from),
			);
			const here = rows[Math.max(0, Math.min(last(rows), at))]!;
			spare.delete(here);
			return rowOf(row.name, here, row.from, row.to);
		});
	};
	const onFloor = real.filter((row) => row.floor);
	return {
		rows:
			front.length > 0 && onFloor.length > 0
				? [
						...over(front, onFloor),
						...over(
							own,
							real.filter((row) => !row.floor),
						),
					]
				: over(all, real),
		spare: [...spare].flat(),
	};
};

// THE ROWS ON THE FLOOR IN FRONT OF A SECTION'S OWN (risers rolled out for the
// game) are that section's: each seat with the one straight behind it.
const IN_FRONT = 60;
const STRAIGHT = 4;
const GAP = 28;
const LOW = 12;
const inFrontOf = (at: At[], block: number[], named: Map<string, number[]>) => {
	if (middleOf(at, block).z > LOW) {
		return undefined;
	}
	const has = new Map<string, number[]>();
	let gap = Infinity;
	let found = 0;
	for (const s of block) {
		const p = at[s]!;
		let best = Infinity;
		let of: string | undefined;
		for (const [name, seats] of named) {
			for (const j of seats) {
				const q = at[j]!;
				const dx = q.x - p.x;
				const dy = q.y - p.y;
				const back = -(dx * p.fx + dy * p.fy);
				const side = Math.abs(dy * p.fx - dx * p.fy);
				if (
					back > 0 &&
					back + side * 3 < best &&
					back < IN_FRONT &&
					side < STRAIGHT &&
					p.fx * q.fx + p.fy * q.fy > 0.7 &&
					q.z > p.z &&
					q.z - p.z < 3 + back * 0.7
				) {
					best = back + side * 3;
					of = name;
				}
			}
		}
		if (of !== undefined) {
			found += 1;
			gap = Math.min(gap, best);
			has.set(of, [...(has.get(of) ?? []), s]);
		}
	}
	return gap < GAP && found > block.length / 2 ? has : undefined;
};

const number = (name: string) => {
	const match = /^(\D*)(\d+)(.*)$/.exec(name);
	return match
		? { kind: match[1]! + match[3]!, n: Number(match[2]) }
		: undefined;
};

// EVERY SECTION OF A BUILDING, BY NAME: where its own chart says they are
// (see seatSections.ts), or numbered round it, deck by deck. What no section
// has is the floor's chairs or a suite's, numbered round too.
export const seatSections = (
	bowl: Seats,
	places?: SectionPlace[],
	real?: RealRows,
): SeatSection[] => {
	const split = seatBlocks(bowl);
	const { at, block } = split;
	const blocks = groupBy(at.keys(), (s) => block[s]!);
	const named = new Map<string, number[]>();
	const give = (name: string, seats: number[]) => {
		const have = named.get(name);
		if (have) {
			for (const s of seats) {
				have.push(s);
			}
		} else {
			named.set(name, seats.slice());
		}
	};
	const off = (s: number, p: { x: number; y: number; z: number }) =>
		Math.hypot(at[s]!.x - p.x, at[s]!.y - p.y, (at[s]!.z - p.z) * UP_COUNTS);

	let rest: number[][] = [];
	const front = new Map<string, number[]>();
	if (places) {
		const inBlock = new Map<number, SectionPlace[]>();
		for (const place of places) {
			let best = IN_BLOCK;
			let to = -1;
			for (let s = 0; s < at.length; s++) {
				const d = off(s, place);
				if (d < best) {
					best = d;
					to = block[s]!;
				}
			}
			if (to >= 0) {
				inBlock.set(to, [...(inBlock.get(to) ?? []), place]);
			}
		}
		const hasBlocks = new Map<string, number[]>();
		for (const [b, mine] of inBlock) {
			for (const { name } of mine) {
				hasBlocks.set(name, [...(hasBlocks.get(name) ?? []), b]);
			}
		}
		// Risers rolled out in front of a section, said to be its: low, and all
		// of it nearer the court than the rest.
		const onFloor = (b: number) =>
			blocks.get(b)!.every((s) => at[s]!.z <= FLOOR);
		const rolledOut = (b: number, name: string) => {
			const stands = hasBlocks.get(name)!.filter((c) => !onFloor(c));
			if (
				stands.length === 0 ||
				!onFloor(b) ||
				inBlock.get(b)!.some((p) => p.name !== name)
			) {
				return false;
			}
			const seats = blocks.get(b)!;
			const { fx, fy } = at[seats[0]!]!;
			const depth = (s: number) => -(at[s]!.x * fx + at[s]!.y * fy);
			const back = Math.max(...seats.map(depth));
			return stands.every((c) =>
				blocks.get(c)!.every((s) => depth(s) > back + ROW_BACK),
			);
		};
		for (const [b, seats] of blocks) {
			const mine = inBlock.get(b);
			if (!mine) {
				rest.push(seats);
				continue;
			}
			const { name: first } = mine[0]!;
			if (rolledOut(b, first)) {
				front.set(first, [...(front.get(first) ?? []), ...seats]);
				continue;
			}
			// (Two sections with no aisle between them: each seat the nearer's.)
			for (const [name, part] of groupBy(
				seats,
				(s) => mine.reduce((a, c) => (off(s, c) < off(s, a) ? c : a)).name,
			)) {
				give(name, part);
			}
		}
		// (Unless the real section is known to have none there.)
		rest = rest.filter((seats) => {
			const has = inFrontOf(at, seats, named);
			if (!has) {
				return true;
			}
			const [most] = [...has].reduce((a, b) =>
				b[1].length > a[1].length ? b : a,
			);
			const rows = real?.sections.get(most);
			if (rows && !rows[0]!.floor) {
				return true;
			}
			for (const [name, mine] of has) {
				front.set(name, [...(front.get(name) ?? []), ...mine]);
			}
			return false;
		});
	} else {
		const big: { seats: number[]; front: number; round: number }[] = [];
		for (const seats of blocks.values()) {
			const front = seats.reduce((z, s) => Math.min(z, at[s]!.z), Infinity);
			const { x, y, z } = middleOf(at, seats);
			if (seats.length >= LEAST_SEATS && z > FLOOR) {
				big.push({ seats, front, round: round(x, y) });
			} else {
				rest.push(seats);
			}
		}
		big.sort((a, b) => a.front - b.front);
		const decks: (typeof big)[] = [];
		for (const [i, one] of big.entries()) {
			if (i > 0 && one.front - big[i - 1]!.front < DECK_UP) {
				decks.at(-1)!.push(one);
			} else {
				decks.push([one]);
			}
		}
		for (const [deck, all] of decks.entries()) {
			all.sort((a, b) => a.round - b.round);
			for (const [i, { seats }] of all.entries()) {
				give(String((deck + 1) * 100 + i + 1), seats);
			}
		}
	}

	// (Suite by suite round each level.)
	const boxes: { seats: number[]; x: number; y: number; z: number }[] = [];
	for (const seats of rest.toSorted((a, b) => b.length - a.length)) {
		const mid = middleOf(at, seats);
		const next =
			seats.length < FEW
				? boxes.find((box) => box.seats.some((s) => off(s, mid) < NEXT_TO_FEW))
				: undefined;
		if (next) {
			next.seats.push(...seats);
		} else {
			boxes.push({ seats: seats.slice(), ...mid });
		}
	}
	const level = (z: number) => (z < FLOOR ? 0 : 1 + Math.floor(z / DECK_UP));
	boxes.sort(
		(a, b) => level(a.z) - level(b.z) || round(a.x, a.y) - round(b.x, b.y),
	);
	// (Called something else than the real ones, where those are known.)
	const called = (name: string, or: string) =>
		[...named.keys()].some((n) => n.startsWith(`${name} `)) ? or : name;
	const onFloor = called("Floor", "Riser");
	const over = called("Suite", "Box");
	let floor = 0;
	let suite = 0;
	for (const { seats, z } of boxes) {
		give(z < FLOOR ? `${onFloor} ${++floor}` : `${over} ${++suite}`, seats);
	}

	// Seat 1 is next to the section numbered before it.
	const middles = new Map(
		[...named].map(([name, seats]) => [name, middleOf(at, seats)]),
	);
	const beside = (name: string, by: number) => {
		const mine = number(name);
		const other =
			mine &&
			[...middles.keys()].find((o) => {
				const its = number(o);
				return its?.kind === mine.kind && its.n === mine.n + by;
			});
		if (other === undefined) {
			return undefined;
		}
		const a = middles.get(name)!;
		const b = middles.get(other)!;
		const way = ((round(b.x, b.y) - round(a.x, a.y) + 1.5) % 1) - 0.5;
		return Math.abs(way) < 0.25 ? way * by : undefined;
	};
	return [...named]
		.map(([name, seats]) => {
			const rows = real?.sections.get(name);
			const back =
				rows && real
					? real.left
					: (beside(name, 1) ?? beside(name, -1) ?? 1) < 0;
			return {
				name,
				...middles.get(name)!,
				...calledRows(
					rowsOf(at, split, front.get(name) ?? [], back),
					rowsOf(at, split, seats, back),
					rows,
				),
			};
		})
		.toSorted((a, b) => SORT.compare(a.name, b.name));
};

// The Barn splits sections both within uninterrupted rows and across
// aisles. Use the baker's labels only for the matching packed geometry.
const barnSections = (bowl: Seats): SeatSection[] | undefined => {
	let hash = 0;
	// Full loads can reorder near seats while the picker can also load
	// the seat array alone. Match the same order as barn_sections.py.
	const packed = bowl.seat;
	const order = Array.from({ length: bowl.seats }, (_, i) => i).sort(
		(a, b) =>
			packed[a * 4 + 2]! - packed[b * 4 + 2]! ||
			packed[a * 4 + 3]! - packed[b * 4 + 3]! ||
			packed[a * 4]! - packed[b * 4]! ||
			packed[a * 4 + 1]! - packed[b * 4 + 1]!,
	);
	for (const index of order) {
		const i = index * 4;
		for (let j = i; j < i + 3; j++) {
			hash = (31 * hash + bowl.seat[j]!) >>> 0;
		}
	}
	if (hash !== barnChecksum || bowl.unit !== 1 / 16) {
		return;
	}
	const at = seatsAt(bowl);
	const banks = new Map<number, Map<number, number[]>>();
	let seat = 0;
	for (let i = 0; i < barnRuns.length; i += 2) {
		const code = barnRuns[i]!;
		const section = Math.floor(code / 100);
		const row = code % 100;
		const rows = banks.get(section) ?? new Map<number, number[]>();
		banks.set(section, rows);
		const seats = rows.get(row) ?? [];
		rows.set(row, seats);
		for (let n = barnRuns[i + 1]!; n > 0; n--) {
			seats.push(order[seat++]!);
		}
	}
	if (seat !== bowl.seats) {
		return;
	}
	return [...banks]
		.sort(([a], [b]) => a - b)
		.map(([section, rows]) => ({
			name: String(section),
			...middleOf(at, [...rows.values()].flat()),
			rows: [...rows]
				.sort(([a], [b]) => a - b)
				.map(([row, seats]) => {
					const { fx, fy } = at[seats[0]!]!;
					const along = (i: number) => at[i]!.x * fy - at[i]!.y * fx;
					return rowOf(
						String(row),
						seats.sort((a, b) => along(a) - along(b)),
					);
				}),
			spare: [],
		}));
};

// All of it, the chairs on the floor first.
export const houseSections = (
	bowl: Seats,
	places?: SectionPlace[],
	real?: RealRows,
	building?: string,
): SeatSection[] => [
	...chairSections(bowl),
	...((building === "barn" ? barnSections(bowl) : undefined) ??
		seatSections(bowl, places, real)),
];

// (101 before 1000, and the numbers before the names.)
const SORT = new Intl.Collator("en", { numeric: true });

// The seat of a building nearest a place: a seat picked in one arena is the
// one closest to it in the next.
const farFrom =
	({ seat, unit }: Seats, [x, y, z]: SeatPlace) =>
	(s: number) => {
		const dx = seat[s * 4]! * unit - x;
		const dy = seat[s * 4 + 1]! * unit - y;
		const dz = (seat[s * 4 + 2]! * unit - z) * UP_COUNTS;
		return dx * dx + dy * dy + dz * dz;
	};
export const nearestSeat = (of: Seats, place: SeatPlace) => {
	const far = farFrom(of, place);
	let best = Infinity;
	let nearest = 0;
	for (let s = 0; s < of.seats; s++) {
		const d = far(s);
		if (d < best) {
			best = d;
			nearest = s;
		}
	}
	return nearest;
};
// And others near it, nearest first, each about half as many seats further
// off again: for one that sees nothing from there.
const TRIED = 10;
export const seatsNear = (of: Seats, place: SeatPlace): number[] => {
	const far = farFrom(of, place);
	const d = Float64Array.from({ length: of.seats }, (_, s) => far(s));
	const near = Array.from(d.keys()).sort((a, b) => d[a]! - d[b]! || a - b);
	const out: number[] = [];
	for (let i = 1; i < near.length && out.length < TRIED; i += (i >> 1) + 1) {
		out.push(near[i]!);
	}
	return out;
};
