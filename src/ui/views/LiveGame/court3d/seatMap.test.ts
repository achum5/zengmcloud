import { assert, describe, test } from "vitest";
import { ARENA_BOWLS, COLLEGE_BOWLS, type Bowl } from "./bowlData.ts";
import { seatStand, standCamera } from "./cameraView.ts";
import { parseCamera } from "./cameraSetting.ts";
import {
	houseSeats,
	houseSections,
	nearestSeat,
	placeIn,
	seatIn,
	seatsNear,
	seatSections,
	type Seats,
} from "./seatMap.ts";
import { parseRows, realRows } from "./seatRows.ts";
import { sectionPlaces } from "./seatSections.ts";
import { sitsUp } from "./sightLine.ts";

const REAL = [...Object.keys(ARENA_BOWLS), ...Object.keys(COLLEGE_BOWLS)];

// A little building: along each side of the court, two decks of three
// sections, the seats 1.7 feet apart, facing it.
const ROWS = 6;
const ACROSS = 10;
const building = (): Seats => {
	const seat: number[] = [];
	const unit = 0.01;
	for (const way of [-1, 1]) {
		for (const [back, z] of [
			[25, 6],
			[60, 50],
		] as const) {
			for (const mid of [15, 47, 79]) {
				for (let r = 0; r < ROWS; r++) {
					for (let i = 0; i < ACROSS; i++) {
						seat.push(
							(mid + (i - (ACROSS - 1) / 2) * 1.7) / unit,
							(25 + way * (25 + back + r * 2.8)) / unit,
							(z + r * 1.2) / unit,
							(-way / 2) * 32767,
						);
					}
				}
			}
		}
	}
	return {
		seats: seat.length / 4,
		seat: Int16Array.from(seat, Math.round),
		unit,
	};
};

describe("a building's sections, rows and seats", () => {
	const bowl = building();
	const sections = seatSections(bowl);

	test("each deck's numbered round it, its rows from the front, every seat in one", () => {
		assert.deepEqual(
			sections.map((s) => s.name),
			[101, 102, 103, 104, 105, 106, 201, 202, 203, 204, 205, 206].map(String),
		);
		const all = new Set<number>();
		for (const { rows } of sections) {
			assert.deepEqual(
				rows.map((r) => r.name),
				["1", "2", "3", "4", "5", "6"],
			);
			let last = -Infinity;
			for (const { seats } of rows) {
				assert.strictEqual(seats.length, ACROSS);
				const z = bowl.seat[seats[0]! * 4 + 2]!;
				assert.isAbove(z, last);
				last = z;
				for (const s of seats) {
					all.add(s);
				}
			}
		}
		assert.strictEqual(all.size, bowl.seats);
	});

	test("rows that climb from one end to the other: each one still a row of its own", () => {
		const { seat, seats, unit } = building();
		const slanting = seat.slice();
		for (let s = 0; s < seats; s++) {
			slanting[s * 4 + 2]! += 0.079 * seat[s * 4]! + 200;
		}
		const rowsOf = (seat: Int16Array) =>
			seatSections({ seat, seats, unit }).map((s) =>
				s.rows.map((r) => r.seats.toSorted((a, b) => a - b)),
			);
		assert.deepEqual(rowsOf(slanting), rowsOf(seat));
	});

	test("called what the building's own chart calls them", () => {
		const names = seatSections(bowl, [
			{ name: "Club 8", x: 47, y: 85, z: 9 },
			{ name: "12", x: 15, y: 85, z: 9 },
		]);
		const club = names.find((s) => s.name === "Club 8")!;
		assert.closeTo(club.x, 47, 0.1);
		assert.closeTo(club.y, 82, 1);
		assert.strictEqual(club.rows.length, ROWS);
		assert.isTrue(names.some((s) => s.name === "12"));
	});

	const club = (rows: string, left = false) =>
		seatSections(bowl, [{ name: "8", x: 47, y: 85, z: 9 }], {
			left,
			sections: new Map([["8", parseRows(rows)]]),
		}).find((s) => s.name === "8")!;

	test("its rows and seats what they are called on a ticket", () => {
		const { rows, spare } = club("AA-BB A-D:18");
		assert.deepEqual(
			rows.map((r) => r.name),
			["AA", "BB", "A", "B", "C", "D"],
		);
		assert.lengthOf(spare, 0);
		// (None known: as many as are here. Known: those, over the ones here.)
		assert.deepEqual([rows[0]!.from, rows[0]!.count], [1, ACROSS]);
		assert.deepEqual([rows[5]!.from, rows[5]!.count], [1, 18]);
		assert.strictEqual(seatIn(rows[5]!, 0), rows[5]!.seats[0]);
		assert.strictEqual(seatIn(rows[5]!, 17), rows[5]!.seats.at(-1));
		for (const s of rows[5]!.seats) {
			assert.strictEqual(seatIn(rows[5]!, placeIn(rows[5]!, s)), s);
		}
		// Seat 1 to the right, looking at the court, or to the left.
		const x = (s: number) => bowl.seat[s * 4]!;
		assert.isAbove(x(rows[0]!.seats[0]!), x(rows[0]!.seats[1]!));
		const [other] = club("AA-BB A-D", true).rows;
		assert.isBelow(x(other!.seats[0]!), x(other!.seats[1]!));
	});

	test("a section in two pieces: a row goes on at its own height, never as the next one", () => {
		// Six rows ten seats wide, and over an aisle six more that start a row
		// further up; and three narrow ones right in front of the first.
		const unit = 0.01;
		const seat: number[] = [];
		const row = (r: number, x0: number, n: number) => {
			for (let i = 0; i < n; i++) {
				seat.push(
					(x0 + i * 1.7) / unit,
					(60 + r * 2.8) / unit,
					(8 + r * 0.9) / unit,
					-32767 / 2,
				);
			}
		};
		for (let r = 0; r < 6; r++) {
			row(r, 30, 10);
			row(r + 1, 51, 9);
			if (r > 2) {
				row(r - 6, 34, 4);
			}
		}
		const { rows } = seatSections(
			{ seats: seat.length / 4, seat: Int16Array.from(seat, Math.round), unit },
			[
				{ name: "8", x: 37, y: 67, z: 10 },
				{ name: "8", x: 57, y: 70, z: 11 },
				{ name: "8", x: 36, y: 54, z: 6 },
			],
		).find((s) => s.name === "8")!;
		assert.deepEqual(
			rows.map((r) => r.seats.length),
			[4, 4, 4, 10, 19, 19, 19, 19, 19, 9],
		);
		for (const { seats } of rows) {
			assert.strictEqual(new Set(seats.map((s) => seat[s * 4 + 2]!)).size, 1);
		}
	});

	test("a section round a sharp bend: each row one, wherever on it the bend falls between two seats", () => {
		const unit = 0.01;
		const seat: number[] = [];
		const a = (51.3 / 180) * Math.PI;
		const put = (x: number, y: number, r: number, face: number) => {
			seat.push(
				x / unit,
				y / unit,
				(8 + r * 1.87) / unit,
				(face / Math.PI) * 32767,
			);
		};
		for (let r = 0; r < 6; r++) {
			const x = 60 + r * 2.75 * Math.tan(a / 2);
			const y = 60 + r * 2.75;
			const at = [0.1, 0.85, 1.6][r % 3]!;
			for (let i = 0; i < 8; i++) {
				put(x - at - i * 1.7, y, r, -Math.PI / 2);
				const on = 1.7 - at + i * 1.7;
				put(x + on * Math.cos(a), y - on * Math.sin(a), r, -Math.PI / 2 - a);
			}
		}
		const { rows } = seatSections(
			{ seats: seat.length / 4, seat: Int16Array.from(seat, Math.round), unit },
			[
				{ name: "8", x: 55, y: 67, z: 13 },
				{ name: "8", x: 69, y: 60, z: 13 },
			],
		).find((s) => s.name === "8")!;
		assert.deepEqual(
			rows.map((r) => r.seats.length),
			[16, 16, 16, 16, 16, 16],
		);
	});

	test("rows it has more of, or fewer, and where they are said to be", () => {
		const more = club("1-12");
		assert.lengthOf(more.rows, 12);
		assert.strictEqual(more.rows[0]!.seats, more.rows[1]!.seats);
		const fewer = club("H-K@1,3");
		assert.deepEqual(
			fewer.rows.map((r) => r.name),
			["H", "J", "K"],
		);
		assert.lengthOf(fewer.spare, 3 * ACROSS);
	});

	test("risers in front of it said to be its, each row its own", () => {
		// (Two rows off to its side, as high as its first ones.)
		const seat = [...bowl.seat];
		const ROW = [71, 73.8];
		for (const [r, y] of ROW.entries()) {
			for (let i = 0; i < ACROSS; i++) {
				seat.push(
					(60 + (i - (ACROSS - 1) / 2) * 1.7) / bowl.unit,
					y / bowl.unit,
					(3 + r * 0.8) / bowl.unit,
					-32767 / 2,
				);
			}
		}
		const more: Seats = {
			seats: seat.length / 4,
			seat: Int16Array.from(seat, Math.round),
			unit: bowl.unit,
		};
		const rows = (floor: string) =>
			seatSections(
				more,
				[
					{ name: "8", x: 47, y: 85, z: 9 },
					{ name: "8", x: 60, y: 71, z: 3 },
				],
				{ left: false, sections: new Map([["8", parseRows(floor)]]) },
			).find((s) => s.name === "8")!.rows;
		assert.deepEqual(
			rows("A-B/1-6").map((r) => [r.name, r.seats[0]! >= bowl.seats]),
			[
				["A", true],
				["B", true],
				...["1", "2", "3", "4", "5", "6"].map((n) => [n, false]),
			],
		);
	});

	test("every real building's rows are ones of its sections, each once, with seats in them", () => {
		for (const key of REAL) {
			const real = realRows(key);
			const names = new Set((sectionPlaces(key) ?? []).map((p) => p.name));
			for (const [name, rows] of real?.sections ?? []) {
				assert.isTrue(names.has(name), `${key} ${name}`);
				assert.strictEqual(
					new Set(rows.map((r) => r.name)).size,
					rows.length,
					`${key} ${name}`,
				);
				for (const { from, to } of rows) {
					assert.isTrue(
						from === undefined || (from > 0 && to! >= from && to! < 100),
						`${key} ${name}`,
					);
				}
			}
		}
	});

	test("a box nobody has a name for is not given a real one's", () => {
		const boxes = (name: string) =>
			seatSections(bowl, [{ name, x: 47, y: 85, z: 9 }]).filter((s) =>
				/^(Suite|Box) \d+$/.test(s.name),
			);
		assert.isTrue(boxes("8").every((s) => s.name.startsWith("Suite ")));
		const named = boxes("Suite 8").map((s) => s.name);
		assert.include(named, "Suite 8");
		assert.isTrue(named.every((n) => n === "Suite 8" || n.startsWith("Box ")));
	});

	test("with the chairs on the floor", () => {
		const house = houseSeats(bowl);
		const [first, ...rest] = houseSections(bowl);
		assert.strictEqual(first!.name, "Courtside 1");
		assert.strictEqual(
			[first!, ...rest]
				.flatMap((s) => s.rows)
				.reduce((n, r) => n + r.seats.length, 0),
			house.seats,
		);
		// (Each looks out at the court.)
		for (let s = bowl.seats; s < house.seats; s++) {
			const [x, y, , a] = house.seat.subarray(s * 4, s * 4 + 4);
			const an = (a! / 32767) * Math.PI;
			const to = [47 - x! * house.unit, 25 - y! * house.unit] as const;
			assert.isAbove(to[0] * Math.cos(an) + to[1] * Math.sin(an), 0);
		}
	});

	test("every real building's names are for one place each, somewhere in it", () => {
		for (const key of REAL) {
			for (const { name, x, y, z } of sectionPlaces(key) ?? []) {
				assert.isAbove(name.length, 0, key);
				// (A football dome's far end is a field away.)
				assert.isBelow(
					Math.hypot(x - 47, y - 25),
					key === "wireless" ? 420 : 300,
					`${key} ${name}`,
				);
				assert.isTrue(z >= 0 && z < 160, `${key} ${name}`);
			}
		}
	});
});

describe("watching from a seat", () => {
	const house = houseSeats(building());

	test("the one nearest the place picked, whatever the building", () => {
		const s = nearestSeat(house, [47, 80, 6]);
		assert.closeTo(house.seat[s * 4]! * house.unit, 47, 1);
		assert.closeTo(house.seat[s * 4 + 1]! * house.unit, 75, 3);
	});

	test("his eyes over it, on the play, closer in with his lens", () => {
		const s = nearestSeat(house, [47, 80, 6]);
		const look = { camX: 60, camY: 20, camZ: 5, camW: 40 };
		const at = (lens: number) =>
			standCamera(seatStand(house, s, lens), look as never, 1, 900, 506);
		const cam = at(1);
		assert.isAbove(cam.pos.z, house.seat[s * 4 + 2]! * house.unit + 2);
		assert.deepEqual(cam.seat?.eye, cam.pos);
		assert.isAbove(cam.fwd.x, 0);
		assert.isBelow(cam.fwd.y, 0);
		assert.closeTo(at(2).f / cam.f, 2, 0.05);
	});

	test("up over a rail in front of him, if he can see over it", () => {
		const wall = (z: number): Parameters<typeof sitsUp>[0] =>
			({
				unit: 1,
				opaque: 6,
				index: Uint16Array.from([0, 1, 2, 0, 2, 3]),
				pos: Int16Array.from([-50, 70, 0, 150, 70, 0, 150, 70, z, -50, 70, z]),
			}) as unknown as Bowl;
		const eye = (up: number) => ({ x: 47, y: 75, z: 40 + up });
		assert.strictEqual(sitsUp(wall(30), eye), 0);
		const up = sitsUp(wall(37), eye)!;
		assert.isTrue(up > 0 && up < 3, String(up));
		assert.isUndefined(sitsUp(wall(80), eye));
	});

	test("up over a counter at his chest, till it is out of his way", () => {
		// (Level, three feet wide, a foot in front of him and one under his eyes.)
		const counter = {
			unit: 0.1,
			opaque: 6,
			index: Uint16Array.from([0, 1, 2, 0, 2, 3]),
			pos: Int16Array.from([
				0, 1076, 590, 940, 1076, 590, 940, 1095, 590, 0, 1095, 590,
			]),
		} as unknown as Bowl;
		const up = sitsUp(counter, (up) => ({ x: 47, y: 110, z: 60 + up }))!;
		assert.isTrue(up > 0.3 && up < 2, String(up));
	});

	test("the seats near a place, nearest first, for one that sees nothing", () => {
		const s = nearestSeat(house, [47, 80, 6]);
		const near = seatsNear(house, [47, 80, 6]);
		assert.isAbove(near.length, 5);
		assert.notInclude(near, s);
	});

	test("kept only if it is a place", () => {
		const seat = [47, 80, 6];
		assert.deepEqual(parseCamera({ spot: "seat", seat }).seat, [47, 80, 6]);
		for (const bad of [[1, 2], "47", [1, 2, "3"], [1, 2, Number.NaN]]) {
			assert.isUndefined(parseCamera({ spot: "seat", seat: bad }).seat);
		}
	});
});
