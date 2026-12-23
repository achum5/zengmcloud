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

	test("a quick half court off a pass: its passer had it", () => {
		const w = { shooter: 3, made: true, passer: 2, gap: 9 };
		const quick = upOdds(FIVE, { ...w, half: 2 });
		const long = upOdds(FIVE, { ...w, half: 10 });
		expect(quick[1]!).toBeGreaterThan(long[1]!);
	});
});

describe("who takes it up the floor in a race", () => {
	const at = (won: number, shooter: number, stole = false, gap = 5.5) =>
		raceOdds(FIVE, { won, shooter, stole, gap });

	test("a guard who wins it and shoots it goes, a center gives it up", () => {
		// (NBA: 93 and 0%.)
		expect(at(1, 1)[0]!).toBeGreaterThan(0.85);
		expect(at(5, 3)[4]!).toBeLessThan(0.1);
	});

	test("the man who won it likelier than another like him, off a steal still more", () => {
		const p = at(3, 1);
		expect(p.reduce((a, b) => a + b, 0)).toBeCloseTo(1, 9);
		expect(p[2]!).toBeGreaterThan(at(5, 1)[2]!);
		expect(at(3, 1, true)[2]!).toBeGreaterThan(p[2]!);
		expect(at(3, 1, false, 7.5)[2]!).toBeLessThan(p[2]!);
	});
});
