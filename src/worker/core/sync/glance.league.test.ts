import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { dayWindows } from "../../../common/simWindows.ts";
import { newRule } from "../../../common/scheduleTime.ts";
import { game, league, phase, season } from "../index.ts";
import { getAutoPlayPreview } from "./autoPlayDays.ts";
import {
	buildGlance,
	GLANCE_DAYS,
	GLANCE_NEXT_GAMES,
	glanceIdOf,
	glancePos,
} from "./glance.ts";
import { clearRoomAutoPlay, setRoomAutoPlay } from "./roomAutoPlayClock.ts";

// A real league, a few days into a short season and then into its playoffs:
// the glance must say exactly what the league's own records and schedule say.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(31);
	(idb as any).league = undefined;
	await createArenaLeague(9412);
	// A season short enough to reach the playoffs in a test.
	await league.setGameAttributes({ numGames: 8 });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await game.play(3, conditions);
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

describe("glance", () => {
	test("records, places, last and next games are the league's own", async () => {
		const glance = await buildGlance();
		const s = g.get("season");
		assert.strictEqual(glance.season, s);
		assert.strictEqual(glance.phase, PHASE.REGULAR_SEASON);
		assert.strictEqual(glance.phaseText, "regular season");
		assert.strictEqual(glance.teams.length, g.get("numActiveTeams"));

		const teamSeasons = await idb.cache.teamSeasons.indexGetAll(
			"teamSeasonsBySeasonTid",
			[[s], [s, "Z"]],
		);
		const games = (await idb.cache.games.getAll()).filter(
			(gm) => gm.season === s,
		);
		const schedule = await season.getSchedule();
		assert.ok(games.length > 0, "days were played");

		for (const t of glance.teams) {
			const ts = teamSeasons.find((row) => row.tid === t.tid)!;
			assert.strictEqual(t.won, ts.won, `${t.abbrev} won`);
			assert.strictEqual(t.lost, ts.lost, `${t.abbrev} lost`);

			const own = games
				.filter((gm) => gm.teams.some((side) => side.tid === t.tid))
				.sort((a, b) => b.day! - a.day! || b.gid - a.gid);
			assert.deepStrictEqual(
				t.last.map((gm) => gm.gid),
				own.slice(0, 5).map((gm) => gm.gid),
			);
			for (const gm of t.last) {
				const real = own.find((row) => row.gid === gm.gid)!;
				const i = real.teams[0].tid === t.tid ? 0 : 1;
				assert.strictEqual(gm.pts, real.teams[i].pts);
				assert.strictEqual(gm.oppPts, real.teams[i === 0 ? 1 : 0].pts);
				assert.strictEqual(gm.opp, real.teams[i === 0 ? 1 : 0].tid);
				assert.strictEqual(gm.home, i === 0);
			}
			// (Wins and losses add up across the games shown, in a short start.)
			assert.strictEqual(
				t.last.filter((gm) => gm.pts! > gm.oppPts!).length,
				t.won,
			);

			const upcoming = schedule
				.filter((gm) => gm.homeTid === t.tid || gm.awayTid === t.tid)
				.slice(0, GLANCE_NEXT_GAMES);
			assert.deepStrictEqual(
				t.next.map((gm) => gm.gid),
				upcoming.map((gm) => gm.gid),
			);
			assert.ok(t.next.every((gm) => gm.pts === undefined));
		}

		// Places: 1 to n in each conference, the leader 0 games back.
		for (const conf of glance.confs) {
			const inConf = glance.teams.filter((t) => t.cid === conf.cid);
			assert.deepStrictEqual(
				inConf.map((t) => t.rank).sort((a, b) => a - b),
				inConf.map((_, i) => i + 1),
			);
			assert.strictEqual(inConf.find((t) => t.rank === 1)!.gb, 0);
			for (const t of inConf) {
				const ahead = inConf.filter((t2) => t2.rank < t.rank);
				assert.ok(
					ahead.every((t2) => t2.won - t2.lost >= t.won - t.lost),
					`${t.abbrev} is behind no one it's placed ahead of`,
				);
			}
		}

		// Each team's latest game names its best player, as the box score
		// picks him, by the stats he's picked for.
		for (const t of glance.teams) {
			const top = t.last[0]!.top!;
			const real = games.find((gm) => gm.gid === t.last[0]!.gid)!;
			const side = real.teams.find((side2) => side2.tid === t.tid)!;
			const p = side.players.find((p2) => p2.pid === top.pid)!;
			assert.ok(p, `${t.abbrev}'s best player played for it`);
			assert.strictEqual(top.name, p.name);
			assert.ok(top.stats.length > 0);
			for (const [stat, value] of top.stats) {
				if (stat === "pts" || stat === "ast") {
					assert.strictEqual(value, p[stat]);
				}
			}
			assert.isUndefined(t.last[1]?.top);
		}

		// The days ahead are the schedule's, soonest first; with the room's
		// auto play not heard of, no sim times.
		const days = [...new Set(schedule.map((gm) => gm.day))].slice(
			0,
			GLANCE_DAYS,
		);
		assert.deepStrictEqual(
			glance.days.map((day) => day.day),
			days,
		);
		for (const day of glance.days) {
			assert.strictEqual(
				day.games,
				schedule.filter(
					(gm) => gm.day === day.day && gm.homeTid >= 0 && gm.awayTid >= 0,
				).length,
			);
			assert.isUndefined(day.sim);
		}
		assert.isUndefined(glance.autoPlay);

		// Small enough for a widget to fetch every few minutes.
		assert.isBelow(JSON.stringify(glance).length, 40_000);
	});

	test("the room's auto play: the countdown, and when each day sims", async () => {
		const rules = [{ ...newRule(), everyMinutes: 20 }];
		const next = Date.now() + 7 * 60_000;
		try {
			setRoomAutoPlay({
				enabled: true,
				nextRunAt: next,
				rules: [],
				scheduleRules: rules,
			});
			const glance = await buildGlance();
			assert.strictEqual(glance.autoPlay!.next, next);
			// Each day ahead sims when every calendar in the room says it does.
			const windows = dayWindows({
				now: new Date(),
				preview: await getAutoPlayPreview(),
				rules,
			});
			for (const day of glance.days) {
				const window = windows.find((w) => w.day.day === day.day);
				assert.ok(window, `day ${day.day} has a sim`);
				assert.ok(
					Math.abs(day.sim! - window.window.end) < 60_000,
					`day ${day.day} sims when the calendars say`,
				);
			}
			// The sims after the next, soonest first, a day each by this rule.
			const then = glance.autoPlay!.then;
			assert.ok(then.length >= glance.days.length - 1);
			assert.ok(
				then.every((at, i) => at > next && (i === 0 || at > then[i - 1]!)),
			);

			// Paused: switched on, no countdown, no sim times.
			setRoomAutoPlay({
				enabled: true,
				nextRunAt: undefined,
				rules: [],
				scheduleRules: rules,
			});
			const paused = await buildGlance();
			assert.deepStrictEqual(paused.autoPlay, { then: [] });
			assert.ok(paused.days.every((day) => day.sim === undefined));

			// Switched off: no auto play at all.
			setRoomAutoPlay({ enabled: false, nextRunAt: undefined, rules: [] });
			assert.isUndefined((await buildGlance()).autoPlay);
		} finally {
			clearRoomAutoPlay();
		}
	});

	test("in the playoffs, each team's series", async () => {
		await game.play(100, conditions);
		await phase.newPhase(PHASE.PLAYOFFS, conditions);

		const glance = await buildGlance();
		assert.strictEqual(glance.phase, PHASE.PLAYOFFS);
		// (Bracket teams waiting on the play-in have no series yet; their next
		// game is still to be set.)
		const playoffSeries = await idb.cache.playoffSeries.get(g.get("season"));
		const round = playoffSeries!.currentRound;
		// (A play-in first, in this league.)
		assert.strictEqual(round, -1);
		const matchups = playoffSeries!.playIns!.flat();
		const shown = new Map<number, (typeof matchups)[number]>();
		for (const matchup of matchups) {
			shown.set(matchup.home.tid, matchup);
			shown.set(matchup.away.tid, matchup);
		}
		let inSeries = 0;
		for (const matchup of new Set(shown.values())) {
			for (const [own, opp] of [
				[matchup.home, matchup.away],
				[matchup.away, matchup.home],
			] as const) {
				if (shown.get(own.tid) !== matchup) {
					continue;
				}
				const t = glance.teams.find((t2) => t2.tid === own.tid)!;
				assert.deepInclude(t.series!, {
					round,
					opp: opp.tid,
					seed: own.seed,
					oppSeed: opp.seed,
					won: own.won,
					lost: opp.won,
				});
				assert.strictEqual(t.series!.roundName, "play-in tournament");
				assert.strictEqual(t.series!.toWin, 1);
				inSeries += 1;
			}
		}
		assert.ok(inSeries > 0);
		assert.strictEqual(glance.teams.filter((t) => t.series).length, inSeries);

		// Past the play-in, the first round's series, one a team.
		while (
			(await idb.cache.playoffSeries.get(g.get("season")))!.currentRound < 0
		) {
			await game.play(1, conditions);
		}
		await game.play(1, conditions);
		const round1 = await buildGlance();
		const series = (await idb.cache.playoffSeries.get(g.get("season")))!
			.series[0]!;
		for (const { home, away } of series) {
			const t = round1.teams.find((t2) => t2.tid === home.tid)!;
			assert.deepInclude(t.series!, {
				round: 0,
				opp: away!.tid,
				won: home.won,
				lost: away!.won,
				toWin: Math.ceil(g.get("numGamesPlayoffSeries", "current")[0]! / 2),
			});
		}
		assert.strictEqual(
			round1.teams.filter((t) => t.series).length,
			series.length * 2,
		);
		// The games so far are playoff games, with the next ones to come.
		const leader = round1.teams.find((t) => t.tid === series[0]!.home.tid)!;
		assert.ok(leader.last[0]!.playoffs);
		// (A whole season simmed.)
	}, 120_000);
});

describe("glance id and position", () => {
	test("the id is the same for a code, different across codes, and hex", async () => {
		const a = await glanceIdOf("domdomgm");
		assert.strictEqual(a, await glanceIdOf("domdomgm"));
		assert.notStrictEqual(a, await glanceIdOf("domdomgn"));
		assert.match(a, /^[\da-f]{40}$/);
	});

	test("positions only go forward through a league's life", () => {
		const order = [
			{ season: 2025, phase: PHASE.FREE_AGENCY, day: 0 },
			{ season: 2026, phase: PHASE.EXPANSION_DRAFT, day: 0 },
			{ season: 2026, phase: PHASE.PRESEASON, day: 0 },
			{ season: 2026, phase: PHASE.REGULAR_SEASON, day: 1 },
			{ season: 2026, phase: PHASE.REGULAR_SEASON, day: 160 },
			{ season: 2026, phase: PHASE.PLAYOFFS, day: 161 },
			{ season: 2026, phase: PHASE.DRAFT, day: 200 },
			{ season: 2027, phase: PHASE.PRESEASON, day: 0 },
		];
		for (let i = 1; i < order.length; i++) {
			assert.isAbove(glancePos(order[i]!), glancePos(order[i - 1]!));
		}
	});
});
