import { assert, describe, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { withoutMissingImpactStats } from "../../common/impactStats.ts";
import { computeImpactStats } from "./impactStats.basketball.ts";

const SEASON = 2027;
const HIDDEN_STAR = 0;
const BOX_STAR = 10;

// Six teams of ten. The hidden star's team outscores everybody while he's on
// the floor and his box score is like anybody's; the box star is the reverse.
const makeGames = (numGames: number, { size = 5 } = {}) => {
	const random = makeSeededRandom(1);
	const games: any[] = [];
	for (let i = 0; i < numGames; i++) {
		const t0 = i % 6;
		const t1 = (t0 + 1 + (Math.floor(i / 6) % 5)) % 6;
		const shifts: number[] = [];
		const box = new Map<number, any>();
		for (let k = 0; k < 20; k++) {
			const lineups = [t0, t1].map((t) => {
				const men = Array.from({ length: 10 }, (_, j) => t * 10 + j);
				men.sort(() => random() - 0.5);
				return men.slice(0, size).sort((a, b) => a - b);
			});
			const pts = lineups.map((men) => {
				const chance = 0.5 + (men.includes(HIDDEN_STAR) ? 0.1 : 0);
				let sum = 0;
				for (let p = 0; p < 5; p++) {
					sum += random() < chance ? 2 : 0;
				}
				return sum;
			});
			shifts.push(...lineups[0]!, ...lineups[1]!, 5, 5, pts[0]!, pts[1]!);
			for (const pid of lineups.flat()) {
				const line = box.get(pid) ?? {
					pid,
					min: 0,
					pts: 0,
					fga: 0,
					tpa: 0,
					fta: 0,
					ast: 0,
				};
				line.min += 2.4;
				line.pts += pid === BOX_STAR ? 3 : 1;
				line.fga += 1;
				line.ast += pid === BOX_STAR ? 1 : 0.2;
				box.set(pid, line);
			}
		}
		games.push({
			numPlayersOnCourt: size,
			shifts,
			teams: [t0, t1].map((tid) => ({
				tid,
				players: [...box.values()].filter(
					(p) => Math.floor(p.pid / 10) === tid,
				),
			})),
		});
	}
	return games;
};

const row = (pid: number, extra: object = {}) => ({
	season: SEASON,
	tid: Math.floor(pid / 10),
	playoffs: false,
	min: 1000,
	...extra,
});
const makePlayers = (before: Record<number, object[]> = {}) =>
	Array.from({ length: 60 }, (_, pid) => ({
		pid,
		born: { year: SEASON - 27 },
		stats: [...(before[pid] ?? []), row(pid)],
	}));

const compute = (
	games: any[],
	players: any[] = makePlayers(),
	playoffs = false,
) => computeImpactStats({ players, games, playoffs, season: SEASON });

const best = (
	out: Map<number, any>,
	value: (line: any) => number,
): number | undefined =>
	[...out].sort((a, b) => value(b[1]) - value(a[1]))[0]?.[0];

describe("computeImpactStats", () => {
	const games = makeGames(300);
	const out = compute(games)!;

	test("RAPM finds the player whose team wins with him, whatever his box score", () => {
		assert.strictEqual(
			best(out, (line) => line.orapm + line.drapm),
			HIDDEN_STAR,
		);
		// It's their scoring that he helps, not their defense.
		const star = out.get(HIDDEN_STAR)!;
		assert(star.orapm > 5);
		assert(Math.abs(star.drapm) < star.orapm / 2);
	});

	test("EPM counts the box score too", () => {
		assert.strictEqual(
			best(out, (line) => line.oepm + line.depm),
			BOX_STAR,
		);
		const typical = out.get(25)!;
		assert(out.get(HIDDEN_STAR)!.oepm > typical.oepm + 1);
	});

	test("an average player is 0", () => {
		for (const key of ["orapm", "drapm", "oepm", "depm"] as const) {
			let sum = 0;
			for (const line of out.values()) {
				sum += line[key];
			}
			// (Everybody plays about as much here.)
			assert(Math.abs(sum / out.size) < 0.1, key);
		}
	});

	test("DARKO remembers earlier seasons, more so early in this one", () => {
		const last = (oepm: number) => [
			{ season: SEASON - 1, tid: 2, playoffs: false, min: 2500, oepm, depm: 0 },
		];
		const players = makePlayers({ 25: last(6), 26: last(-3) });
		const early = compute(games.slice(0, 20), players)!;
		const late = compute(games, players)!;
		const gap = (o: Map<number, any>) => o.get(25)!.odarko - o.get(26)!.odarko;
		assert(gap(early) > 2);
		assert(gap(late) < gap(early));
		assert(gap(late) > 0);
	});

	test("a season from before EPM was kept counts by its BPM, a college one not at all", () => {
		const before = (extra: object) =>
			compute(
				games.slice(0, 20),
				makePlayers({
					25: [{ season: SEASON - 1, playoffs: false, min: 2500, ...extra }],
				}),
			)!.get(25)!.odarko;
		const none = before({ tid: 2 });
		assert(before({ tid: 2, obpm: 8, dbpm: 0 }) > none + 1);

		const college = computeImpactStats({
			players: makePlayers({
				25: [
					{
						season: SEASON - 1,
						tid: 100002,
						playoffs: false,
						min: 900,
						obpm: 8,
					},
				],
			}),
			games: games.slice(0, 20),
			playoffs: false,
			season: SEASON,
			isPro: (tid) => tid < 100000,
		})!;
		assert.strictEqual(college.get(25)!.odarko, none);
	});

	test("in the playoffs 0 is still the regular season's average player", () => {
		const players = makePlayers().map((p) => ({
			...p,
			stats: [
				row(p.pid, { orapm: 1, drapm: 1, oepm: 2, depm: 1 }),
				row(p.pid, { playoffs: true }),
			],
		}));
		const playoffs = compute(games, players, true)!;
		let sum = 0;
		for (const line of playoffs.values()) {
			sum += line.oepm;
		}
		assert(Math.abs(sum / playoffs.size - 2) < 0.1);
	});

	test("other numbers of players on the court", () => {
		const three = compute(makeGames(300, { size: 3 }))!;
		assert.strictEqual(
			best(three, (line) => line.orapm + line.drapm),
			HIDDEN_STAR,
		);
	});

	test("nothing without games that kept who was on the floor", () => {
		assert.strictEqual(compute([]), undefined);
		assert.strictEqual(
			compute([{ numPlayersOnCourt: 5, teams: [] }]),
			undefined,
		);
	});

	test("a player who hasn't played has no line", () => {
		const players = [
			...makePlayers(),
			{ pid: 99, born: { year: 2000 }, stats: [row(99, { min: 0 })] },
		];
		assert.strictEqual(compute(games, players)!.has(99), false);
	});
});

test("withoutMissingImpactStats", () => {
	const stats = ["per", "rapm", "oepm"];
	assert.deepStrictEqual(withoutMissingImpactStats(stats, [{ per: 1 }]), [
		"per",
	]);
	assert.deepStrictEqual(
		withoutMissingImpactStats(stats, [
			{ per: 1 },
			{ per: 1, rapm: 0, oepm: 0 },
		]),
		stats,
	);
	assert.deepStrictEqual(withoutMissingImpactStats(stats, []), stats);
});
