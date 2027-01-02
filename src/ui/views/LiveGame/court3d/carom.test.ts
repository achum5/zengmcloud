import { assert, describe, test } from "vitest";
import { caromDrawn, caromOf, offIron } from "./carom.ts";
import { playShot, shotFlightMs } from "./physics.ts";

const RIM = { x: 88.75, y: 25 };

const dice = (seed: number) => {
	let s = seed;
	return () => {
		s = (s + 0x6d2b79f5) | 0;
		let x = Math.imul(s ^ (s >>> 15), 1 | s);
		x = (x + Math.imul(x ^ (x >>> 7), 61 | x)) ^ x;
		return ((x ^ (x >>> 14)) >>> 0) / 4294967296;
	};
};

const share = (v: number[], q: number): number =>
	v.toSorted((a, b) => a - b)[Math.floor(q * v.length)]!;

describe("how a miss comes off", () => {
	test("is drawn farther out the farther out the man who gets it is", () => {
		for (const u of [0.1, 0.5, 0.9]) {
			let last = 0;
			for (const his of [0, 4, 6, 8, 10, 14, 30]) {
				const { far } = caromDrawn(20, his, u, 0.5);
				assert(far >= last, `${his} ft, ${u}: ${far} after ${last}`);
				last = far;
			}
		}
		assert(caromDrawn(20, 8, 0.2, 0.5).far < caromDrawn(20, 8, 0.8, 0.5).far);
		assert(caromDrawn(20, 8, 0.5, 0.2).down < caromDrawn(20, 8, 0.5, 0.8).down);
	});

	// (SportVU 2015-16, 81 games: a man of his side's who plays on with it, 7 ft
	// out as it gets there, 5.7 ft at the median where one of theirs has it at
	// 4.6. From 12 ft out they are alike.)
	test("comes out farther to one of the shooter's own", () => {
		for (const u of [0.1, 0.3, 0.5, 0.7, 0.9]) {
			let last = 0;
			for (const his of [0, 5, 9, 12, 16, 30]) {
				const own = caromDrawn(20, his, u, 0.5, undefined, true).far;
				assert(own >= last, `${his} ft, ${u}: ${own} after ${last}`);
				last = own;
			}
			assert(
				caromDrawn(20, 7, u, 0.5, undefined, true).far >
					caromDrawn(20, 7, u, 0.5).far,
			);
		}
	});

	test("drops close for one who puts it straight back up", () => {
		for (const u of [0.25, 0.5, 0.75]) {
			const on = caromDrawn(20, 10, u, 0.5).far;
			const gather = caromDrawn(20, 10, u, 0.5, "gather").far;
			const tip = caromDrawn(20, 10, u, 0.5, "tip").far;
			assert(tip < gather, `${u}: tipped ${tip}, gathered ${gather}`);
			assert(gather < on, `${u}: gathered ${gather}, played on ${on}`);
		}
		assert(caromDrawn(20, 10, 0.95, 0.5, "tip").far < 3.4);
	});

	// Shots thrown with an NBA shooter's spread, nobody picking among them,
	// drop as NBA misses do (SportVU 2015-16, from 10 ft and out: 4.7 ft from
	// the rim at the median, a quarter past 7; 0.8 s after they get to it, a
	// quarter past 0.9).
	test("is how the ball comes off the rim, left alone", () => {
		const rand = dice(12345);
		const normal = () =>
			Math.sqrt(-2 * Math.log(rand() || 1e-9)) * Math.cos(2 * Math.PI * rand());
		const far: number[] = [];
		const down: number[] = [];
		for (let n = 0; n < 1500; n++) {
			const d = n % 2 ? 24 : 16;
			const a = Math.PI * rand();
			const from = {
				x: RIM.x - d * Math.sin(a),
				y: RIM.y + d * Math.cos(a) * 0.95,
			};
			const T = (shotFlightMs(8.3, d) * (0.95 + 0.1 * rand())) / 1000;
			const l = Math.hypot(RIM.x - from.x, RIM.y - from.y);
			const u = { x: (RIM.x - from.x) / l, y: (RIM.y - from.y) / l };
			const along = 0.1 + normal() * 0.7;
			const across = normal() * 0.42;
			const v = {
				x: (l * u.x + u.x * along - u.y * across) / T,
				y: (l * u.y + u.y * along + u.x * across) / T,
				z: 1.7 / T + 16.1 * T,
			};
			const s = T - 2.6 / Math.hypot(v.x, v.y);
			const play = playShot(
				1,
				{
					x: from.x + v.x * s,
					y: from.y + v.y * s,
					z: 8.3 + v.z * s - 16.1 * s * s,
				},
				{ ...v, z: v.z - 32.2 * s },
			);
			if (!play.made && play.touches.length > 0) {
				const c = caromOf(play, RIM);
				far.push(c.far);
				down.push(c.down);
			}
		}
		const near = (is: number, nba: number, by: number, what: string) => {
			assert(Math.abs(is - nba) < by, `${what}: ${is}, NBA ${nba}`);
		};
		near(share(far, 0.5), 4.7, 0.8, "ft out, half of them");
		near(share(far, 0.75), 7, 1, "ft out, a quarter past");
		near(share(down, 0.5), 0.8, 0.1, "s, half of them");
		near(share(down, 0.75), 0.92, 0.1, "s, a quarter past");
	});

	test("off the iron, one only put at it goes up and out as a ball does", () => {
		const p = { x: 4.4, y: 25, z: 10.25 };
		for (const far of [4, 7.5, 11]) {
			for (const s of [0.7, 0.9, 1.15]) {
				const v = offIron(p, { x: 1, y: 0 }, far, s, 8.9);
				const at = p.z + v.z * s - 16.1 * s * s;
				assert(Math.abs(at - 8.9) < 1e-9, `${at} ft up`);
				assert(Math.abs(v.x * s - far) < 1e-9, `${v.x * s} ft out`);
				// (34 and 90 ft up is where it used to wait for him.)
				const top = p.z + (v.z * v.z) / 64.4;
				assert(top > p.z && top < 15.5, `${top} ft at its highest`);
			}
		}
	});
});
