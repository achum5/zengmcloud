import { COURT_W } from "../courtSpots.ts";
import {
	BENCH_LEN,
	BENCH_Y,
	benchStart,
	TABLE_X0,
	TABLE_X1,
} from "./geometry.ts";

// ALONG THE FAR SIDELINE, WHERE THE BUILDING'S ROWS MEET THE GAME'S OWN. The
// scorer's table, the benches, the staff behind them and the seats between
// stand in the same places whatever the building (see geometry.ts); how near
// them its own rows come is its own. On TV no building has anything hung
// behind the table: its crowd comes right down to it, or to a second row of
// people at work there, where there is the room.
//
// So, of each building as it is loaded, from its seats alone:
// - none of its seats where the game's own are;
// - the second row behind the table only where its first one is far enough
//   back (Bowl.secondRow);
// - its rows on the floor that stop at both ends of the table, as if
//   something stood behind it: on behind it from the one to the other.

// How far back the game's own go: behind the benches (their staff - see
// arena.ts STAFF_Y - and the backs of their chairs), behind the table (those
// at it), and with the second row (its step - see scorersTable.ts RISER_Y1).
const FLOOR_BACK = BENCH_Y - 3.3;
const TABLE_BACK = BENCH_Y - 1.2;
export const SECOND_ROW_BACK = -11.5;
// A seat's own depth in front of the middle of it (feet): the knees of whoever
// is in it.
const KNEES = 1.3;
// So many seats in line are a row; so far off each other, still one row.
const ROW_LEAST = 3;
const IN_LINE = 0.2;
// How far to each side of the table its rows are looked at, and how high a
// seat out on the floor may be, the step its row is up on and all (feet).
const BESIDE = 10;
const ON_FLOOR = 2.2;
// What stands in the second row's place, and only there: its counter, its
// step, what is on them (see gpu/props.ts PropsLook.without; the props are cut
// so that no piece is part in it - tools/court3d-arena/propsPieces.mjs).
export const SECOND_ROW_BOX = [
	TABLE_X0 - 0.5,
	SECOND_ROW_BACK - 0.5,
	-1,
	TABLE_X1 + 0.5,
	-9,
	8,
] as const;

type Seats = {
	unit: number;
	seats: number;
	seat: Int16Array;
	seatLight: Uint8Array;
};

const behindTable = (x: number) => x > TABLE_X0 - 0.6 && x < TABLE_X1 + 0.6;

export const farFloor = ({
	unit: u,
	seats,
	seat,
	seatLight,
}: Seats): Omit<Seats, "unit"> & { secondRow: boolean } => {
	const xOf = (s: number) => seat[s * 4]! * u;
	const yOf = (s: number) => seat[s * 4 + 1]! * u;
	const zOf = (s: number) => seat[s * 4 + 2]! * u;

	// Its first row behind the table.
	const behind: number[] = [];
	for (let s = 0; s < seats; s++) {
		if (behindTable(xOf(s)) && yOf(s) < TABLE_BACK) {
			behind.push(yOf(s));
		}
	}
	behind.sort((a, b) => b - a);
	const first = behind.find(
		(y, i) => (behind[i + ROW_LEAST - 1] ?? -Infinity) > y - IN_LINE,
	);
	const secondRow =
		first === undefined || first < SECOND_ROW_BACK - KNEES - IN_LINE;

	const x0 = benchStart(0) - 1;
	const x1 = benchStart(1) + BENCH_LEN + 1;
	const kept: number[] = [];
	for (let s = 0; s < seats; s++) {
		const x = xOf(s);
		const back = behindTable(x) && !secondRow ? TABLE_BACK : FLOOR_BACK;
		if (yOf(s) > 0 || yOf(s) < back || x < x0 || x > x1) {
			kept.push(s);
		}
	}

	// The rows that stop at each end of it: each as its seats, along the floor.
	const beside: { y: number; left: number[]; right: number[] }[] = [];
	for (const s of kept) {
		const off = Math.abs(xOf(s) - COURT_W / 2) - (TABLE_X1 - TABLE_X0) / 2;
		const y = yOf(s);
		if (
			zOf(s) > ON_FLOOR ||
			y > SECOND_ROW_BACK - KNEES + IN_LINE ||
			y < (first ?? -Infinity) + KNEES * 2 ||
			off < -0.6 ||
			off > BESIDE
		) {
			continue;
		}
		let row = beside.find((r) => Math.abs(r.y - y) < IN_LINE);
		if (!row) {
			row = { y, left: [], right: [] };
			beside.push(row);
		}
		(xOf(s) < COURT_W / 2 ? row.left : row.right).push(s);
	}
	const more: number[] = [];
	const moreLight: number[] = [];
	for (const { left, right } of beside) {
		if (left.length < ROW_LEAST || right.length < ROW_LEAST) {
			continue;
		}
		left.sort((a, b) => xOf(a) - xOf(b));
		right.sort((a, b) => xOf(a) - xOf(b));
		const from = left.at(-1)!;
		const to = right[0]!;
		const each = (xOf(from) - xOf(left[0]!)) / (left.length - 1);
		const n = Math.round((xOf(to) - xOf(from)) / each);
		for (let k = 1; k < n; k++) {
			const at = (all: Int16Array | Uint8Array, i: number) => {
				const a = all[from * 4 + i]!;
				return Math.round(a + ((all[to * 4 + i]! - a) * k) / n);
			};
			more.push(at(seat, 0), at(seat, 1), at(seat, 2), seat[from * 4 + 3]!);
			moreLight.push(
				at(seatLight, 0),
				at(seatLight, 1),
				at(seatLight, 2),
				seatLight[from * 4 + 3]!,
			);
		}
	}
	if (more.length === 0 && kept.length === seats) {
		return { seats, seat, seatLight, secondRow };
	}

	// (The new ones first: the near side's stay the last of them all.)
	const n = more.length / 4 + kept.length;
	const outSeat = new Int16Array(n * 4);
	const outLight = new Uint8Array(n * 4);
	outSeat.set(more);
	outLight.set(moreLight);
	for (const [i, s] of kept.entries()) {
		const to = more.length + i * 4;
		outSeat.set(seat.subarray(s * 4, s * 4 + 4), to);
		outLight.set(seatLight.subarray(s * 4, s * 4 + 4), to);
	}
	return { seats: n, seat: outSeat, seatLight: outLight, secondRow };
};
