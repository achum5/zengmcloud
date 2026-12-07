import { describe, expect, test } from "vitest";
import {
	simulateCollegeFutures,
	winTotalFromSamples,
	type CollegeFuturesInput,
} from "./collegeFutures.ts";

// Two conferences of four: each school's strength in order of its tid
// (tid 0 the best), a round robin left to play in each.
const league = (
	overrides: Partial<CollegeFuturesInput> = {},
): CollegeFuturesInput => {
	const teams = Array.from({ length: 8 }, (_, tid) => ({
		tid,
		cid: tid < 4 ? 0 : 1,
		won: 0,
		lost: 0,
		wonConf: 0,
		lostConf: 0,
		em: 20 - 5 * tid,
		tempo: 68,
		uncertainty: 3,
	}));
	const schedule = [];
	for (const cid of [0, 1]) {
		for (let a = 4 * cid; a < 4 * cid + 4; a++) {
			for (let b = a + 1; b < 4 * cid + 4; b++) {
				schedule.push(
					{ home: a, away: b, neutral: false, conf: true },
					{ home: b, away: a, neutral: false, conf: true },
				);
			}
		}
	}
	return {
		teams,
		schedule,
		events: [],
		confTourneys: [0, 1].map((cid) => ({
			cid,
			kind: "planned" as const,
			order: [1, 4, 2, 3],
			field: 4,
			campusRounds: 0,
		})),
		// Each conference's champion and the two best others, by score.
		national: {
			kind: "planned",
			place: (autoBids, scores) => {
				const rest = [...scores.keys()]
					.filter((tid) => !autoBids.includes(tid))
					.sort((a, b) => scores.get(b)! - scores.get(a)!);
				const field = [...autoBids, ...rest.slice(0, 2)].sort(
					(a, b) => scores.get(b)! - scores.get(a)!,
				);
				return [[field[0]!], [field[3]!], [field[1]!], [field[2]!]];
			},
		},
		avgTempo: 68,
		homeEdge: 2.35,
		gameSigma: 12,
		iterations: 2000,
		seed: 7,
		...overrides,
	};
};

const sum = (m: Map<number, number>, tids?: number[]) =>
	[...m]
		.filter(([tid]) => !tids || tids.includes(tid))
		.reduce((a, [, p]) => a + p, 0);

describe("simulateCollegeFutures", () => {
	test("every board adds up, and the best school is the favorite", () => {
		const out = simulateCollegeFutures(league());
		expect(sum(out.title)).toBeCloseTo(1, 6);
		expect(sum(out.finalFour)).toBeCloseTo(4, 6);
		for (const tids of [
			[0, 1, 2, 3],
			[4, 5, 6, 7],
		]) {
			expect(sum(out.confTourney, tids)).toBeCloseTo(1, 6);
			expect(sum(out.confRegular, tids)).toBeCloseTo(1, 6);
		}
		expect(out.title.get(0)!).toBeGreaterThan(out.title.get(1)!);
		expect(out.confRegular.get(4)!).toBeGreaterThan(out.confRegular.get(7)!);
		// Never more likely to win it all than to reach the semifinals.
		for (let tid = 0; tid < 8; tid++) {
			expect(out.title.get(tid)!).toBeLessThanOrEqual(out.finalFour.get(tid)!);
		}
	});

	test("the same state plays the same seasons", () => {
		const a = simulateCollegeFutures(league());
		const b = simulateCollegeFutures(league());
		expect([...a.title]).toEqual([...b.title]);
	});

	test("win totals: games left on top of the wins so far", () => {
		const out = simulateCollegeFutures(league());
		for (const [tid, samples] of out.wins) {
			expect(Math.max(...samples)).toBeLessThanOrEqual(6);
			const wt = winTotalFromSamples(samples);
			expect(wt.line % 1).toBe(0.5);
			expect(Math.abs(wt.pOver - 0.5)).toBeLessThan(0.35);
			if (tid === 0) {
				expect(wt.meanWins).toBeGreaterThan(4);
			}
		}
	});

	test("a tournament under way keeps its results", () => {
		const out = simulateCollegeFutures(
			league({
				schedule: [],
				confTourneys: [0, 1].map((cid) => ({
					cid,
					kind: "made" as const,
					topSeed: 4 * cid,
					bracket: {
						first: [
							[4 * cid, 4 * cid + 3],
							[4 * cid + 1, 4 * cid + 2],
						] as [number, number][],
						// The worst school beat the best.
						decided: new Map([["0-0", 4 * cid + 3]]),
						seeds: new Map(),
						campusRounds: 0,
					},
				})),
			}),
		);
		expect(out.confTourney.get(0)).toBe(0);
		expect(
			out.confTourney.get(3)! +
				out.confTourney.get(1)! +
				out.confTourney.get(2)!,
		).toBeCloseTo(1, 6);
		expect(out.confRegular.get(0)).toBe(1);
	});

	test("a finished national tournament", () => {
		const out = simulateCollegeFutures(
			league({
				national: { kind: "done", champion: 5, finalFour: [0, 5, 1, 6] },
			}),
		);
		expect(out.title.get(5)).toBe(1);
		expect(out.finalFour.get(6)).toBe(1);
		expect(out.finalFour.get(2)).toBe(0);
	});
});
