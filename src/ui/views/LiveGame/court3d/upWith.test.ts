import { describe, expect, test } from "vitest";
import { raceOdds, type UpMan, upOdds, upPick } from "./upWith.ts";

const FIVE: UpMan[] = [
	{ pid: 1, rank: 0, pss: 70, skills: ["B", "Ps"] },
	{ pid: 2, rank: 2, pss: 55, skills: ["3"] },
	{ pid: 3, rank: 4, pss: 50 },
	{ pid: 4, rank: 6, pss: 45, skills: ["R"] },
	{ pid: 5, rank: 8, pss: 40, skills: ["Di", "R"] },
];

describe("who has it as the half court starts", () => {
	test("odds over the five add up, the draw follows them", () => {
		for (const half of [undefined, 1, 4, 9, 20]) {
			const p = upOdds(FIVE, {
				shooter: 2,
				made: false,
				gap: 14,
				...(half === undefined ? {} : { half }),
			});
			expect(p.reduce((a, b) => a + b, 0)).toBeCloseTo(1, 9);
			let acc = 0;
			for (const [k, m] of FIVE.entries()) {
				expect(
					upPick(
						FIVE,
						{
							shooter: 2,
							made: false,
							gap: 14,
							...(half === undefined ? {} : { half }),
						},
						acc + p[k]! / 2,
					),
				).toBe(m.pid);
				acc += p[k]!;
			}
		}
	});

	test("the quicker the half court, the likelier the man who shoots it had it", () => {
		for (const made of [true, false]) {
			const at = (half: number) =>
				upOdds(FIVE, { shooter: 3, made, gap: 12, half })[2]!;
			expect(at(1)).toBeGreaterThan(at(5));
			expect(at(5)).toBeGreaterThan(at(9));
		}
	});

	test("the man who only shoots them had seldom brought up a three he missed", () => {
		const with3 = (hgt: number, drb: number) =>
			upOdds(
				FIVE.map((m) => (m.pid === 3 ? { ...m, hgt, drb } : m)),
				{ shooter: 3, made: false, three: true, gap: 14, half: 8 },
			)[2]!;
		expect(with3(50, 30)).toBeLessThan(with3(40, 70));
	});

	test("a quick half court off a pass: its passer had it", () => {
		const w = { shooter: 3, made: true, passer: 2, gap: 9 };
		const quick = upOdds(FIVE, { ...w, half: 2 });
		const long = upOdds(FIVE, { ...w, half: 10 });
		expect(quick[1]!).toBeGreaterThan(long[1]!);
	});
});

describe("who takes it up the floor in a race", () => {
	const at = (won: number, shooter: number, more = {}) =>
		raceOdds(FIVE, { won, shooter, made: false, stole: false, ...more });

	test("a guard who wins it and shoots it goes, a center gives it up", () => {
		// (NBA: 93%, and a center who neither shoots it nor passes for it 9.)
		expect(at(1, 1)[0]!).toBeGreaterThan(0.85);
		expect(at(5, 3)[4]!).toBeLessThan(0.2);
	});

	test("the man who won it likelier than another like him", () => {
		const p = at(3, 1);
		expect(p.reduce((a, b) => a + b, 0)).toBeCloseTo(1, 9);
		expect(p[2]!).toBeGreaterThan(at(5, 1)[2]!);
	});

	test("a man who scores on his own brings it up himself, one off a pass does not", () => {
		// (NBA: 76, 50 and 5%.)
		const own = at(5, 3, { made: true })[2]!;
		const miss = at(5, 3)[2]!;
		const off = at(5, 3, { made: true, passer: 1 });
		expect(own).toBeGreaterThan(0.55);
		expect(miss).toBeLessThan(own);
		expect(off[2]!).toBeLessThan(0.1);
		expect(off[0]!).toBeGreaterThan(0.7);
	});

	test("a man who misses in close took it up himself oftener than one who misses a three", () => {
		const two = at(5, 3)[2]!;
		const three = at(5, 3, { three: true })[2]!;
		expect(two).toBeGreaterThan(three + 0.05);
		// (A make: off his own dribble or off a pass, whichever it was.)
		expect(at(5, 3, { made: true, three: true })[2]!).toBeCloseTo(
			at(5, 3, { made: true })[2]!,
			9,
		);
	});

	test("nobody won it live, or no shot to come: odds all the same", () => {
		for (const w of [
			{ shooter: 2, made: true, stole: false },
			{ won: 2, stole: true },
		]) {
			const p = raceOdds(FIVE, w);
			expect(p.reduce((a, b) => a + b, 0)).toBeCloseTo(1, 9);
			expect(p[1]!).toBeGreaterThan(0.2);
		}
	});
});
