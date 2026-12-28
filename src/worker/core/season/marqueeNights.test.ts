import { assert, describe, test } from "vitest";
import { resetG } from "../../../test/helpers.ts";
import { g, helpers } from "../../util/index.ts";
import { planMarqueeNights } from "./marqueeNights.ts";
import { buildNights } from "./generateCalendar.ts";
import { pairKey } from "./rivalries.ts";
import {
	nationalGamesOn,
	slateOf,
} from "../../../common/nationalBroadcasts.ts";
import newCalendarSchedule from "./newCalendarSchedule.ts";
import { daysBetween, weekdayOf } from "../../../common/calendarDates.ts";
import {
	isAllStarGame,
	isTradeDeadline,
} from "../../../common/specialGames.ts";

// Eight teams playing each other home and away, three times over. Teams 7 and
// 6 draw the most, then 5, and so on down.
const EIGHT = [0, 1, 2, 3, 4, 5, 6, 7];
const games: [number, number][] = [0, 1, 2].flatMap(() =>
	EIGHT.flatMap((a) =>
		EIGHT.flatMap((b): [number, number][] => (a === b ? [] : [[a, b]])),
	),
);
const draw = new Map(EIGHT.map((tid) => [tid, tid / 7]));
const { nights } = buildNights(2027, 82, 0.7);
const OPENING = "2026-10-20";
const CHRISTMAS = "2026-12-25";

const on = (plan: ReturnType<typeof planMarqueeNights>, date: string) =>
	[...plan.dates].filter(([, d]) => d === date).map(([i]) => games[i]!);

describe("planMarqueeNights", () => {
	test("opening night: the champion at home, against the biggest draw", () => {
		const plan = planMarqueeNights(games, nights, { draw, champion: 2 });
		const opening = on(plan, OPENING);
		assert.strictEqual(opening.length, 2);
		assert.deepStrictEqual(opening[0], [2, 7]);
		// Beside it, the biggest matchup left, the bigger draw at home.
		assert.deepStrictEqual(opening[1], [6, 5]);
	});

	test("Christmas: the biggest matchups, none of opening night's again", () => {
		const plan = planMarqueeNights(games, nights, { draw });
		assert.deepStrictEqual(on(plan, OPENING), [
			[7, 6],
			[5, 4],
		]);
		const christmas = on(plan, CHRISTMAS);
		// (Four games is everybody.)
		assert.strictEqual(new Set(christmas.flat()).size, christmas.length * 2);
		assert.includeMembers(christmas.flat(), [6, 7]);
		const keys = christmas.map((game) => pairKey(...game));
		assert.notInclude(keys, "6-7");
		assert.notInclude(keys, "4-5");
	});

	test("Rivals Week: a team twice at most, never two nights running", () => {
		const rivals = EIGHT.flatMap((a) =>
			EIGHT.slice(a + 1).map((b): [number, number] => [a, b]),
		);
		const plan = planMarqueeNights(games, nights, { draw, rivals });
		assert.isAtLeast(plan.rivals.length, 5);
		const days = new Map<number, string[]>();
		for (const [i, date] of plan.dates) {
			if (slateOf(date, OPENING) === "rivalsWeek") {
				for (const tid of games[i]!) {
					days.set(tid, [...(days.get(tid) ?? []), date].sort());
				}
			}
		}
		for (const list of days.values()) {
			assert.isAtMost(list.length, 2);
			if (list.length === 2) {
				assert.isAtLeast(daysBetween(list[0]!, list[1]!), 2);
			}
		}
	});

	test("nothing to plan", () => {
		assert.strictEqual(planMarqueeNights([], nights, { draw }).dates.size, 0);
		assert.strictEqual(planMarqueeNights(games, [], { draw }).dates.size, 0);
	});
});

// The whole way, as a season starts: the calendar keeps what was planned.
describe("a season's marquee nights", () => {
	// The NBA's shape, and a smaller league's.
	for (const [season, numTeams, numGames] of [
		[2027, 30, 82],
		[2028, 24, 60],
	] as const) {
		test(`${numTeams} teams, ${numGames} games`, () => {
			resetG();
			g.setWithoutSavingToDB("nbaCalendar", true);
			g.setWithoutSavingToDB("season", season);
			g.setWithoutSavingToDB("numGames", numGames);
			const teams = helpers
				.getTeamsDefault()
				.slice(0, numTeams)
				.map((t) => ({
					tid: t.tid,
					seasonAttrs: {
						cid: t.cid,
						did: t.did,
						abbrev: t.abbrev,
						region: t.region,
					},
				}));
			const bigDraw = new Map(
				teams.map((t) => [t.tid, ((t.tid * 7) % numTeams) / numTeams]),
			);
			// Two GMs a country apart: theirs come first in Rivals Week.
			const users = [2, 11];
			const champion = 5;
			const { tids, dates, rivals } = newCalendarSchedule(teams, undefined, {
				draw: bigDraw,
				champion,
				users,
			});
			const regular = tids.flatMap(([home, away], i) =>
				isAllStarGame(home, away) || isTradeDeadline(home, away)
					? []
					: [{ home, away, date: dates![i]! }],
			);
			const seen = new Set<string>();
			const played = new Map<number, number>();
			for (const { home, away, date } of regular) {
				for (const tid of [home, away]) {
					assert.isFalse(seen.has(`${tid} ${date}`), "a team twice a night");
					seen.add(`${tid} ${date}`);
					played.set(tid, (played.get(tid) ?? 0) + 1);
				}
			}
			for (const count of played.values()) {
				assert.strictEqual(count, numGames);
			}

			const opening = regular[0]!.date;
			const night = (date: string) => regular.filter((p) => p.date === date);
			assert.strictEqual(night(opening).length, 2);
			assert.ok(night(opening).some((p) => p.home === champion));
			const christmas = night(`${season - 1}-12-25`);
			if (christmas.length > 0 || numGames === 82) {
				assert.strictEqual(christmas.length, 5);
				const drawn = christmas.flatMap((p) => [
					bigDraw.get(p.home)!,
					bigDraw.get(p.away)!,
				]);
				assert.isAbove(drawn.reduce((a, b) => a + b, 0) / 10, 0.65);
			}

			const week = regular.filter(
				(p) => slateOf(p.date, opening) === "rivalsWeek",
			);
			const room = [...new Set(week.map((p) => p.date))].reduce(
				(sum, date) =>
					sum +
					nationalGamesOn(date, weekdayOf(date), opening, night(date).length),
				0,
			);
			assert.strictEqual(room, 11);
			assert.isAtLeast(rivals!.length, 9);
			assert.isAtMost(rivals!.length, room);
			assert.deepStrictEqual(rivals![0], [2, 11]);
			const inWeek = new Set(week.map((p) => pairKey(p.home, p.away)));
			for (const [a, b] of rivals!) {
				assert.ok(inWeek.has(pairKey(a, b)), `${a}-${b} in Rivals Week`);
			}
		});
	}
});
