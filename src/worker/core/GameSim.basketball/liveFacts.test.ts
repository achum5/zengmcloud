import { assert, beforeAll, describe, test } from "vitest";
import {
	clockGame,
	clockGameAt,
	clockGameScore,
} from "../../../common/clockGame.ts";
import {
	gameSoFar,
	laterScore,
	liveBook,
	liveBox,
	liveFacts,
	liveStanding,
} from "../../../common/liveFacts.ts";
import { decodeStints } from "../../../common/stints.ts";
import { encodeBoxLog, encodeTimeline } from "../../util/gameTimeline.ts";
import { simRealGame } from "./realGameForTests.ts";

// What a live game's card and the header say of it, from real games: the box
// score's numbers by the end, and never anything that hasn't happened yet.

const TIP = 1_800_000_000_000;
const MS_PER_MINUTE = 60_000;

const rowOf = (result: any) => ({
	...encodeTimeline(result.timeline),
	boxLog: encodeBoxLog(result.timeline),
	numPeriods: 4,
	spread: 4.5,
	onClock: { tipAt: TIP, msPerMinute: MS_PER_MINUTE },
	teams: [0, 1].map((t) => ({
		players: result.team[t].player.map((p: any) => ({
			pid: p.id,
			name: `Man ${p.id}`,
			pos: "G",
		})),
	})),
});
type Row = ReturnType<typeof rowOf>;

// The row as it would be had the game stopped there.
const stoppedAt = (
	row: Row,
	period: number,
	played: number,
	// Whoever is on the floor, on it for this much longer.
	more = 0,
): Row => {
	const scores = row.scoring.filter(
		(_, i) => i % 3 === 0 && row.scoring[i]! <= played,
	).length;
	return {
		...row,
		scoring: row.scoring.slice(0, scores * 3),
		scorers: row.scorers.slice(0, scores),
		boxLog: row.boxLog.filter((_, i) => row.boxLog[i - (i % 2)]! <= played),
		stints: decodeStints(row.stints).flatMap(({ pid, spans }) => {
			const on = spans.filter(([from]) => from <= played);
			return on.length > 0
				? [
						pid,
						on.length,
						...on.flatMap(([from, to]) => [from, Math.min(to, played + more)]),
					]
				: [];
		}),
		// (How long regulation is, everyone knows.)
		periodEnds: row.periodEnds.slice(0, Math.max(4, period + 1)),
	};
};

const games: { row: Row; result: any }[] = [];
beforeAll(async () => {
	let overtime = false;
	for (let seed = 1; seed <= 6 || (!overtime && seed < 300); seed++) {
		const { result } = await simRealGame(seed);
		const row = rowOf(result);
		if (seed <= 6 || row.periodEnds.length > 4) {
			games.push({ row, result });
			overtime ||= row.periodEnds.length > 4;
		}
	}
	assert.isTrue(overtime);
}, 120_000);

describe("what a live game's card says", () => {
	test("is the box score by the end", () => {
		for (const { row, result } of games) {
			const game = clockGame(row)!;
			const facts = liveFacts(
				liveBook(row)!,
				clockGameScore(game, game.endsAt),
			);
			for (const side of [0, 1] as const) {
				assert.deepStrictEqual(
					facts.byPeriod[side],
					result.team[side].stat.ptsQtrs,
				);
				const men: any[] = result.team[side].player;
				assert.strictEqual(
					facts.leaders[side][0]!.pts,
					Math.max(...men.map((p) => p.stat.pts)),
				);
				assert.strictEqual(facts.leaders[side].length, 2);
				for (const leader of facts.leaders[side]) {
					const { stat } = men.find((p) => p.id === leader.pid);
					assert.deepStrictEqual(
						{
							pts: leader.pts,
							trb: leader.trb,
							ast: leader.ast,
							stl: leader.stl ?? 0,
							blk: leader.blk ?? 0,
							tp: leader.tp ?? 0,
						},
						{
							pts: stat.pts,
							trb: stat.orb + stat.drb,
							ast: stat.ast,
							stl: stat.stl,
							blk: stat.blk,
							tp: stat.tp,
						},
					);
				}
			}
			const margin = result.team[0].stat.pts - result.team[1].stat.pts;
			assert.strictEqual(facts.spread, margin);
		}
	});

	test("and so is its box score, man by man", () => {
		for (const { row, result } of games) {
			const game = clockGame(row)!;
			const box = liveBox(liveBook(row)!, clockGameScore(game, game.endsAt));
			assert.strictEqual(box.kept, "all");
			for (const side of [0, 1] as const) {
				const { player: men, stat: team } = result.team[side];
				assert.deepStrictEqual(box.byPeriod[side], team.ptsQtrs);
				assert.sameMembers(
					box.teams[side].map((p) => p.pid),
					men.filter((p: any) => p.stat.min > 0).map((p: any) => p.id),
				);
				const stats = [
					"pts",
					"fg",
					"fga",
					"tp",
					"tpa",
					"ft",
					"fta",
					"orb",
					"drb",
					"ast",
					"stl",
					"blk",
					"tov",
					"pf",
				] as const;
				for (const p of box.teams[side]) {
					const { stat } = men.find((man: any) => man.id === p.pid);
					for (const key of stats) {
						assert.strictEqual(p[key], stat[key], key);
					}
					assert.closeTo(p.min, stat.min, 0.35);
				}
				for (const key of stats) {
					assert.strictEqual(
						box.teams[side].reduce((sum, p) => sum + p[key], 0),
						team[key],
						key,
					);
				}
			}
		}
	});

	test("a man's points are his baskets and free throws at any moment", () => {
		const { row } = games[0]!;
		const game = clockGame(row)!;
		const book = liveBook(row)!;
		for (let now = TIP; now < game.endsAt; now += MS_PER_MINUTE / 6) {
			const score = clockGameScore(game, now);
			const { teams } = liveBox(book, score);
			for (const side of [0, 1] as const) {
				assert.strictEqual(
					teams[side].reduce((sum, p) => sum + p.pts, 0),
					score.pts[side],
				);
				for (const p of teams[side]) {
					assert.strictEqual(p.pts, 2 * p.fg + p.tp + p.ft);
					assert.isAtMost(p.fg, p.fga);
				}
			}
		}
	});

	test("a game from before all of it was kept has what was", () => {
		const { row } = games[0]!;
		const old = {
			...row,
			boxLog: row.boxLog.filter(
				(_, i) => row.boxLog[i - (i % 2) + 1]! % 8 !== 7,
			),
		};
		const game = clockGame(row)!;
		const score = clockGameScore(game, game.endsAt);
		assert.strictEqual(liveBox(liveBook(old)!, score).kept, "some");
		assert.deepStrictEqual(
			liveFacts(liveBook(old)!, score),
			liveFacts(liveBook(row)!, score),
		);
	});

	test("the live spread starts at the pregame one", () => {
		for (const { row } of games) {
			const facts = liveFacts(liveBook(row)!, {
				pts: [0, 0],
				q: "Q1",
				clock: "12:00",
			});
			assert.strictEqual(facts.spread, row.spread);
		}
	});

	test("gives nothing away: the same, second by second, as if the game had stopped there", () => {
		for (const { row } of games) {
			const game = clockGame(row)!;
			const book = liveBook(row)!;
			for (let now = TIP; now < game.endsAt; now += MS_PER_MINUTE / 6) {
				const score = clockGameScore(game, now);
				const { period, played } = clockGameAt(game, now);
				const stopped = liveBook(stoppedAt(row, period, played));
				const facts = liveFacts(book, score);
				if (stopped) {
					assert.deepStrictEqual(facts, liveFacts(stopped, score));
					assert.deepStrictEqual(
						liveBox(book, score),
						// (Nothing in it yet of what was kept of the whole game.)
						{ ...liveBox(stopped, score), kept: "all" },
					);
				} else {
					assert.deepStrictEqual(facts.leaders, [[], []]);
				}
				for (const side of [0, 1] as const) {
					assert.strictEqual(facts.byPeriod[side].length, period + 1);
					assert.strictEqual(
						facts.byPeriod[side].reduce((sum, pts) => sum + pts, 0),
						score.pts[side],
					);
				}
			}
		}
	});

	// (What the Sportsbook's live lines are made from.)
	test("nor does where the game stands, for playing the rest of it out", () => {
		let compared = 0;
		for (const { row } of games) {
			const game = clockGame(row)!;
			const book = liveBook(row)!;
			for (let now = TIP; now < game.endsAt; now += MS_PER_MINUTE / 6) {
				const score = clockGameScore(game, now);
				const { period, played } = clockGameAt(game, now);
				const stopped = liveBook(stoppedAt(row, period, played, 1));
				const soFar = gameSoFar(book, score)!;
				assert.isAtMost(soFar.played, played + 1);
				// (Before the first foul or turnover, nothing says all of it is
				// kept.)
				const there = stopped && gameSoFar(stopped, score);
				if (stopped && there) {
					compared += 1;
					assert.deepStrictEqual(soFar, there);
					assert.deepStrictEqual(
						liveStanding(book, score),
						liveStanding(stopped, score),
					);
				}
				for (const side of [0, 1] as const) {
					assert.strictEqual(
						soFar.teams[side].reduce((sum, man) => sum + man.pts, 0),
						score.pts[side],
					);
					assert.isAtMost(soFar.teams[side].filter(({ on }) => on).length, 5);
				}
			}
		}
		assert.isAbove(compared, 1500);
	});

	test("the later of two moments, whichever way round", () => {
		const { row } = games[0]!;
		const game = clockGame(row)!;
		const book = liveBook(row)!;
		const [a, b] = [0.4, 0.6].map((part) =>
			clockGameScore(game, TIP + part * (game.endsAt - TIP)),
		) as [any, any];
		assert.strictEqual(laterScore(book, a, b), b);
		assert.strictEqual(laterScore(book, b, a), b);
	});

	test("goes by the score of a league mate's screen, where its clock is a step ahead", () => {
		const { row } = games[0]!;
		const game = clockGame(row)!;
		const now = game.periods[1]!.endsAt;
		const score = clockGameScore(game, now);
		const before = liveFacts(liveBook(row)!, {
			...score,
			pts: [score.pts[0] - 1, score.pts[1]],
		});
		const total = before.byPeriod[0].reduce((sum, pts) => sum + pts, 0);
		assert.isAtMost(total, score.pts[0] - 1);
	});
});

test("a run, the biggest lead and who has led", () => {
	const row = {
		// Home 0-4, 2-4, 5-4, then ten in a row with two of theirs in it.
		scoring: [
			10, 1, 4, 20, 0, 2, 30, 0, 3, 40, 1, 2, 50, 0, 3, 60, 0, 3, 70, 0, 2,
		],
		periodEnds: [720, 1440, 2160, 2880],
		numPeriods: 4,
		teams: [{ players: [] }, { players: [] }],
	};
	const facts = liveFacts(liveBook(row)!, {
		pts: [13, 6],
		q: "Q1",
		clock: "10:00",
	});
	assert.deepStrictEqual(facts.run, { side: 0, pts: [13, 2] });
	assert.deepStrictEqual(facts.biggestLead, { side: 0, by: 7 });
	assert.strictEqual(facts.leadChanges, 3);
	assert.deepStrictEqual(facts.byPeriod, [[13], [6]]);
	assert.deepStrictEqual(facts.leaders, [[], []]);
});
