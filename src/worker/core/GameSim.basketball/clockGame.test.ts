import { assert, beforeAll, describe, test } from "vitest";
import {
	clockGame,
	clockGameAt,
	clockGameCursor,
	clockGameLines,
	clockGameLive,
	clockGameScore,
	elamFrom,
	type ClockGame,
} from "../../../common/clockGame.ts";
import { encodeTimeline } from "../../util/gameTimeline.ts";
import processLiveGameEvents from "../../../ui/util/processLiveGameEvents.basketball.tsx";
import { simRealGame } from "./realGameForTests.ts";

// A game as its row has it, from the real sim, played out by the clock: the
// header's score (from the row) and the page of somebody watching (from the
// play-by-play) have to agree at every moment.

const TIP = 1_800_000_000_000;
// A 20 minute day from 5 PM to midnight.
const MS_PER_MINUTE = (20 * 60_000) / (7 * 60);

type Played = {
	game: ClockGame;
	events: any[];
	result: any;
};
const games: Played[] = [];

const rowOf = (result: any) => ({
	...encodeTimeline(result.timeline),
	numPeriods: 4,
	onClock: { tipAt: TIP, msPerMinute: MS_PER_MINUTE },
});

const boxOf = (result: any): any => ({
	numPeriods: 4,
	quarter: "",
	teams: [0, 1].map((t) => ({
		pts: 0,
		ptsQtrs: [],
		players: result.team[t].player.map((p: any) => ({ pid: p.id, pm: 0 })),
	})),
});

// The page of somebody watching (LiveGame): lines played till the cursor.
const watch = (events: any[], result: any) => {
	const left = structuredClone(events);
	const box = boxOf(result);
	const n = left.length;
	let overtimes = 0;
	const quarters: string[] = [];
	return {
		box,
		to: (cursor: number) => {
			while (left.length > 0 && n - left.length < cursor) {
				const out = processLiveGameEvents({
					events: left,
					boxScore: box,
					overtimes,
					quarters,
				});
				overtimes = out.overtimes;
			}
			return n - left.length;
		},
	};
};

beforeAll(async () => {
	// (A dozen, and on till one goes to overtime.)
	let overtime = false;
	for (let seed = 1; seed <= 12 || (!overtime && seed < 300); seed++) {
		const { events, result } = await simRealGame(seed);
		const game = clockGame(rowOf(result))!;
		if (seed <= 12 || game.periods.length > 4) {
			games.push({ game, events, result });
			overtime ||= game.periods.length > 4;
		}
	}
	assert.isTrue(overtime);
}, 120_000);

describe("a game played out by the league's clock", () => {
	test("a regulation game takes two and a quarter hours of the clock", () => {
		const { game } = games.find(({ game }) => game.periods.length === 4)!;
		assert.closeTo((game.endsAt - TIP) / MS_PER_MINUTE, 135.2, 0.01);
		assert.isTrue(clockGameLive(game, game.endsAt - 1));
		assert.isFalse(clockGameLive(game, game.endsAt));
	});

	test("overtime adds to it", () => {
		const { game } = games.find(({ game }) => game.periods.length > 4)!;
		assert.closeTo(
			(game.endsAt - TIP) / MS_PER_MINUTE,
			135.2 + 14.5 * (game.periods.length - 4),
			0.01,
		);
		const ot = game.periods[4]!;
		assert.strictEqual(clockGameScore(game, ot.startsAt).q, "OT");
		assert.strictEqual(clockGameScore(game, ot.startsAt).clock, "5:00");
		const pts = clockGameScore(game, ot.startsAt).pts;
		assert.strictEqual(pts[0], pts[1]);
	});

	test("starts 0-0 with the whole first quarter to go, ends on the final", () => {
		for (const { game, result } of games) {
			assert.deepStrictEqual(clockGameScore(game, TIP), {
				pts: [0, 0],
				q: "Q1",
				clock: "12:00",
			});
			assert.deepStrictEqual(clockGameScore(game, game.endsAt).pts, [
				result.team[0].stat.pts,
				result.team[1].stat.pts,
			]);
		}
	});

	test("halftime is the long break, on 0.0", () => {
		const { game } = games[0]!;
		const [, q2, q3] = game.periods;
		assert.closeTo((q3!.startsAt - q2!.endsAt) / MS_PER_MINUTE, 15, 0.01);
		const half = clockGameScore(game, (q2!.endsAt + q3!.startsAt) / 2);
		assert.strictEqual(half.q, "Q2");
		assert.strictEqual(half.clock, "0.0");
	});

	test("the header and the page of a watcher agree all game long", () => {
		for (const { game, events, result } of games) {
			const lines = clockGameLines(game, events);
			const page = watch(events, result);
			for (let now = TIP; now < game.endsAt + 2000; now += 250) {
				const cursor = clockGameCursor(game, lines, now);
				// Never past the cursor: that would be the next play, early.
				assert.isAtMost(page.to(cursor), cursor);
				const score = clockGameScore(game, now);
				assert.deepStrictEqual(
					[page.box.teams[0].pts, page.box.teams[1].pts],
					score.pts,
					`${score.q} ${score.clock}`,
				);
				if (cursor > 0 && page.box.quarterShort) {
					assert.strictEqual(page.box.quarterShort, score.q);
				}
			}
			assert.strictEqual(lines.at(-1)!.cursor, events.length);
		}
	});

	test("coming in halfway is the same as having been there all along", () => {
		const { game, events, result } = games[0]!;
		const lines = clockGameLines(game, events);
		const now = TIP + (game.endsAt - TIP) * 0.6;
		const whole = watch(events, result);
		for (let t = TIP; t <= now; t += 1000) {
			whole.to(clockGameCursor(game, lines, t));
		}
		const late = watch(events, result);
		late.to(clockGameCursor(game, lines, now));
		whole.to(clockGameCursor(game, lines, now));
		assert.deepStrictEqual(late.box, whole.box);
	});

	test("an Elam ending has no clock to show, and keeps the page in step", async () => {
		const { events, result } = await simRealGame(5);
		// (The clock off for the last four minutes, as the sim logs it.)
		const untimed = events.map((event) =>
			typeof event.clock === "number" &&
			event.period !== undefined &&
			event.period === 4 &&
			event.clock <= 240
				? { ...event, clock: Infinity }
				: event,
		);
		const game = clockGame(rowOf(result))!;
		const from = elamFrom(game, {
			quarterLength: 12,
			elamMinutes: 4,
			elamOvertime: false,
		});
		assert.strictEqual(from, 4 * 720 - 4 * 60);
		const lines = clockGameLines(game, untimed);
		const page = watch(untimed, result);
		let blank = 0;
		for (let now = TIP; now < game.endsAt + 2000; now += 500) {
			const score = clockGameScore(game, now, from);
			const { played } = clockGameAt(game, now);
			if (played >= from && now < game.endsAt) {
				blank += score.clock === "" ? 1 : 0;
			}
			page.to(clockGameCursor(game, lines, now));
			assert.deepStrictEqual(
				[page.box.teams[0].pts, page.box.teams[1].pts],
				score.pts,
			);
		}
		assert.isAbove(blank, 10);
	});

	test("a game that kept no times still takes as long as any", () => {
		const game = clockGame({
			onClock: { tipAt: TIP, msPerMinute: MS_PER_MINUTE },
		})!;
		assert.closeTo((game.endsAt - TIP) / MS_PER_MINUTE, 135.2, 0.01);
		assert.isUndefined(clockGame({}));
	});
});
