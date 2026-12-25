import { describe, expect, test } from "vitest";
import {
	OFF_LEAD,
	STAND_LAST,
	meetGo,
	meetRank,
	offCome,
	offGo,
	offManIn,
	offRank,
	offRunIn,
	offStand,
} from "./offScreen.ts";

describe("a screen off the ball", () => {
	test("the man setting it is on his spot as it starts", () => {
		for (const u of [0.1, 0.5, 0.9]) {
			// (Walked in from 10 ft off, 1.5 s before, a move at a time.)
			let d = 10;
			for (let ts = OFF_LEAD; ts > 0; ts -= 4) {
				d -= offCome(ts, d, u);
			}
			expect(Math.abs(d)).toBeLessThan(1.5);
		}
	});

	test("one there early waits", () => {
		expect(Math.abs(offCome(12, 0.5, 0.5))).toBeLessThan(0.5);
	});

	test("he stands on it while the man it is for runs by", () => {
		for (let tau = 0; tau < STAND_LAST; tau++) {
			expect(offStand(tau, 0.5)).toBeLessThan(offGo(14, tau, 0.5));
		}
		expect(offStand(0, 0.5)).toBeLessThan(1.5);
	});

	test("off it, he goes on at the pace he came at", () => {
		expect(offRank(14, 0)).toBeLessThan(offRank(14, 3));
		expect(offRank(14, 3)).toBeLessThan(offRank(14, 5));
		expect(offRank(14, 20)).toBeLessThan(2);
	});

	test("the man it is for and his man are at it by then", () => {
		for (const by of [offRunIn, offManIn]) {
			for (const u of [0.1, 0.5, 0.9]) {
				let d = 12;
				for (let ts = OFF_LEAD; ts > 0; ts -= 4) {
					d -= by(ts, d, u);
				}
				expect(Math.abs(d)).toBeLessThan(2);
			}
			// (Farther off with as long to go, he goes harder.)
			expect(by(8, 12, 0.5)).toBeGreaterThan(by(8, 6, 0.5));
		}
	});
});

describe("a mate's man run into a man off the ball", () => {
	test("he goes less the nearer that man is", () => {
		expect(meetGo(2, 0, 0.5)).toBeLessThan(meetGo(5, 0, 0.5));
		expect(meetGo(5, 0, 0.5)).toBeLessThan(meetGo(9, 0, 0.5));
	});

	test("his share is of men as fast as he was", () => {
		expect(meetRank(5, 0, 0)).toBe(0);
		let was = 0;
		for (let pace = 1; pace < 14; pace++) {
			const u = meetRank(5, 0, pace);
			expect(u).toBeGreaterThan(was);
			was = u;
		}
		expect(meetRank(5, 0, 30)).toBeLessThan(1);
	});
});
