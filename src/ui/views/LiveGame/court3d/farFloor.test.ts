import { assert, describe, test } from "vitest";
import { COURT_W } from "../courtSpots.ts";
import { ARENA_BOWLS, builtAs, COLLEGE_BOWLS, parseBowl } from "./bowlData.ts";
import { farFloor, SECOND_ROW_BACK } from "./farFloor.ts";
import {
	BENCH_LEN,
	BENCH_Y,
	benchStart,
	TABLE_X0,
	TABLE_X1,
} from "./geometry.ts";
import { TABLE_SEAT_Y } from "./crewWho.ts";

const load = async (key: string) => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(
		`public/img/arena/bowl${key ? `-${key}` : ""}.bin`,
	);
	return parseBowl(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

// Rows of seats, each from x to x every 1.75 ft, facing the floor.
const rows = (at: { y: number; z?: number; x0: number; x1: number }[]) => {
	const unit = 0.01;
	const seat: number[] = [];
	for (const { y, z = 1.5, x0, x1 } of at) {
		for (let x = x0; x <= x1; x += 1.75) {
			seat.push(x / unit, y / unit, z / unit, 16384);
		}
	}
	const n = seat.length / 4;
	return {
		unit,
		seats: n,
		seat: Int16Array.from(seat.map(Math.round)),
		seatLight: new Uint8Array(n * 4).fill(60),
	};
};
const ysBehind = ({ seats, seat }: { seats: number; seat: Int16Array }) => {
	const ys = new Set<number>();
	for (let s = 0; s < seats; s++) {
		const x = seat[s * 4]! / 100;
		if (x > TABLE_X0 && x < TABLE_X1) {
			ys.add(seat[s * 4 + 1]! / 100);
		}
	}
	return [...ys].sort((a, b) => b - a);
};

describe("where a building's rows meet the scorer's table", () => {
	test("its first row near the table: right behind it, no second row between", () => {
		const f = farFloor(rows([{ y: -10.4, x0: -4, x1: 98 }]));
		assert.isFalse(f.secondRow);
		assert.deepEqual(ysBehind(f), [-10.4]);
		// (And none of it in the staff's chairs behind the benches.)
		for (let s = 0; s < f.seats; s++) {
			const x = f.seat[s * 4]! / 100;
			assert.isTrue(x > TABLE_X0 - 1 && x < TABLE_X1 + 1, `${x}`);
		}
	});

	test("room behind the table: the second row, and its rows as they are", () => {
		const as = rows([{ y: -14.6, x0: -30, x1: 124 }]);
		const f = farFloor(as);
		assert.isTrue(f.secondRow);
		assert.strictEqual(f.seat, as.seat);
	});

	test("rows that stop at the table's ends go on behind it, clear of the second row", () => {
		const f = farFloor(
			rows([
				{ y: -10, x0: 18, x1: 31 },
				{ y: -10, x0: 63, x1: 76 },
				{ y: -13, x0: 18, x1: 31 },
				{ y: -13, x0: 63, x1: 76 },
				{ y: -16, x0: 18, x1: 31 },
				{ y: -16, x0: 63, x1: 76 },
				{ y: -20, z: 5, x0: 0, x1: 94 },
			]),
		);
		assert.isTrue(f.secondRow);
		assert.deepEqual(ysBehind(f), [-13, -16, -20]);
		assert.strictEqual(f.seatLight.length, f.seats * 4);
	});

	for (const part of [0, 1, 2, 3]) {
		test(`every building: none sat in the game's own seats, the crowd right behind (${part + 1} of 4)`, async () => {
			const keys = [
				"",
				...new Set(Object.keys(ARENA_BOWLS).map(builtAs)),
				...Object.keys(COLLEGE_BOWLS),
			].filter((_, i) => i % 4 === part);
			for (const key of keys) {
				const b = await load(key);
				let first = -Infinity;
				for (let s = 0; s < b.seats; s++) {
					const x = b.seat[s * 4]! * b.unit;
					const y = b.seat[s * 4 + 1]! * b.unit;
					if (y > 0) {
						continue;
					}
					const where = `${key} ${x.toFixed(1)}, ${y.toFixed(1)}`;
					if (x > TABLE_X0 && x < TABLE_X1) {
						first = Math.max(first, y);
						assert.isBelow(
							y,
							b.secondRow ? SECOND_ROW_BACK - 1 : TABLE_SEAT_Y - 1.7,
							where,
						);
					} else if (
						x > benchStart(0) &&
						x < benchStart(1) + BENCH_LEN &&
						Math.abs(x - COURT_W / 2) > (TABLE_X1 - TABLE_X0) / 2 + 1
					) {
						assert.isBelow(y, BENCH_Y - 3, where);
					}
				}
				// (No bare floor there: the crowd a few steps back at the most - or,
				// up on a wall of its own past a way round, as in one of them, or on
				// risers of their own past one, as in the Wireless Dome. Thompson-
				// Boling's front wall stands 41.4 ft from the middle of the floor,
				// measured off its photos: a way for people along the foot of it. In
				// the State Farm Center the students' risers begin 23 ft off the
				// line, that far behind the table on its photos too. Boston Garden's
				// is its rink's boards, 17.5 ft from the sideline, and the old
				// Chicago Stadium's 16. In the Forum it is a row of chairs along the
				// foot of the stand, 18 ft from it. In the Crisler Center the students'
				// rolled-out rows begin 17.7 ft off the line, wood all the way there;
				// Carver-Hawkeye Arena's chairs 18.2, off its broadcasts.)
				assert.isAbove(
					first,
					(b.secondRow ? SECOND_ROW_BACK : TABLE_SEAT_Y) -
						({
							wireless: 15,
							"college3-dome": 9,
							boling: 7,
							prairie: 12,
							bostonGarden: 7.5,
							chicagoStadium: 7.5,
							bostonGarden47: 7.5,
							forum68: 9,
							forum85: 9,
							forum: 9,
							spectrum68: 7.5,
							spectrum73: 7.5,
							spectrum83: 7.5,
							spectrum: 7.5,
							crisler: 7.5,
							carver: 8.5,
						}[key] ?? 6.5),
					key,
				);
			}
		});
	}
});
