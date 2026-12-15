import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { dayWindows } from "../../../common/simWindows.ts";
import { newRule } from "../../../common/scheduleTime.ts";
import { draft, freeAgents, game, league, phase, season } from "../index.ts";
import { getAutoPlayPreview } from "./autoPlayDays.ts";
import {
	buildGlance,
	GLANCE_DAYS,
	GLANCE_FREE_AGENTS,
	GLANCE_NEXT_GAMES,
	glanceIdOf,
	glancePos,
	glancePosNow,
	type Glance,
} from "./glance.ts";
import { clearRoomAutoPlay, setRoomAutoPlay } from "./roomAutoPlayClock.ts";

// A real league, a few days into a short season, into its playoffs and on
// through its whole year: the glance must say exactly what the league's own
// records, schedule, draft and free agency say.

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
		// (The play-in's losers keep the series that ended their year.)
		assert.strictEqual(
			round1.teams.filter((t) => t.series?.round === 0).length,
			series.length * 2,
		);
		assert.deepStrictEqual(round1.playoffRound, {
			round: 0,
			name: round1.teams.find((t) => t.series?.round === 0)!.series!.roundName,
		});
		for (const t of round1.teams.filter((t2) => t2.series?.round === -1)) {
			assert.ok(
				t.series!.won < t.series!.toWin,
				`${t.abbrev} is out, by the play-in game it lost`,
			);
		}
		// The games so far are playoff games, with the next ones to come.
		const leader = round1.teams.find((t) => t.tid === series[0]!.home.tid)!;
		assert.ok(leader.last[0]!.playoffs);
		// (A whole season simmed.)
	}, 120_000);

	// What each glance of the year has, wherever it is: small enough for a
	// widget, and no part from the wrong time of it.
	const checkYear = (glance: Omit<Glance, "at">) => {
		assert.isBelow(JSON.stringify(glance).length, 150_000);
		assert.strictEqual(glance.salaryCap, g.get("salaryCap"));
		for (const t of glance.teams) {
			assert.isNumber(t.payroll);
			assert.isAtMost(t.moves.length, 5);
		}
		if (glance.phase !== PHASE.PLAYOFFS) {
			assert.isUndefined(glance.playoffRound);
		}
		if (glance.phase !== PHASE.FREE_AGENCY) {
			assert.isUndefined(glance.freeAgency);
		}
		if (glance.phase < PHASE.DRAFT_LOTTERY) {
			assert.isUndefined(glance.draft);
		}
	};

	test("the year after the playoffs: lottery, draft, re-signing, free agency, preseason", async () => {
		const s = g.get("season");
		const posses: number[] = [await glancePosNow()];
		const step = async () => {
			const pos = await glancePosNow();
			assert.isAtLeast(pos, posses.at(-1)!, "the place only goes forward");
			posses.push(pos);
		};

		// The rest of the playoffs, into the draft lottery.
		await game.play(100, conditions);
		if (g.get("phase") === PHASE.PLAYOFFS) {
			await phase.newPhase(PHASE.DRAFT_LOTTERY, conditions);
		}
		await step();
		const lottery = await buildGlance();
		checkYear(lottery);
		assert.strictEqual(lottery.phase, PHASE.DRAFT_LOTTERY);
		// Every team that made the playoffs keeps the series that ended its
		// year; the champion's is the last round's, won.
		const champ = lottery.teams.find(
			(t) => t.playoffRoundsWon === lottery.numPlayoffRounds,
		)!;
		assert.ok(champ, "a champion");
		assert.strictEqual(champ.series!.round, lottery.numPlayoffRounds - 1);
		assert.strictEqual(champ.series!.won, champ.series!.toWin);
		for (const t of lottery.teams) {
			if (t.playoffRoundsWon >= 0) {
				assert.strictEqual(
					t.series!.round,
					t.playoffRoundsWon - (t === champ ? 1 : 0),
				);
			}
		}
		// The draft order before the lottery: every pick of both rounds, the
		// lottery teams first with their chances at the first pick.
		const order = lottery.draft!;
		assert.isFalse(order.drawn);
		assert.strictEqual(order.picks.length, 2 * g.get("numActiveTeams"));
		const chances = order.picks.filter((dp) => dp.chance !== undefined);
		assert.ok(chances.length > 0, "lottery chances");
		assert.closeTo(
			chances.reduce((sum, dp) => sum + dp.chance!, 0),
			1,
			1e-6,
		);
		// (The worst record has the best chance, or ties it.)
		assert.strictEqual(
			chances[0]!.chance,
			Math.max(...chances.map((dp) => dp.chance!)),
		);
		assert.ok(order.picks.every((dp) => dp.player === undefined));

		// The draft: the order drawn, and each pick taken names who it took.
		await phase.newPhase(PHASE.DRAFT, conditions);
		await step();
		const drawn = await buildGlance();
		checkYear(drawn);
		assert.isTrue(drawn.draft!.drawn);
		assert.strictEqual(drawn.draft!.picks.length, 2 * g.get("numActiveTeams"));
		const first = (await draft.getOrder())[0]!;
		assert.deepInclude(drawn.draft!.picks[0]!, {
			round: 1,
			pick: 1,
			tid: first.tid,
		});
		// (Users' picks are theirs to make; the rest are run.)
		await draft.runPicks({ type: "untilYourNextPick" });
		await step();
		const during = await buildGlance();
		checkYear(during);
		const taken = (await idb.cache.players.getAll()).filter(
			(p) => p.draft.year === s && p.draft.round >= 1,
		);
		assert.ok(taken.length > 0, "picks were made");
		for (const p of taken) {
			const dp = during.draft!.picks.find(
				(row) => row.round === p.draft.round && row.pick === p.draft.pick,
			)!;
			assert.strictEqual(dp.player!.pid, p.pid);
			assert.strictEqual(dp.tid, p.draft.tid);
			assert.strictEqual(dp.player!.name, `${p.firstName} ${p.lastName}`);
		}
		assert.strictEqual(during.draft!.picks.length, 2 * g.get("numActiveTeams"));
		// Each team's move: the players it took.
		for (const p of taken) {
			const t = during.teams.find((t2) => t2.tid === p.draft.tid)!;
			assert.ok(
				t.moves.some((move) => move.type === "drafted" && move.pid === p.pid) ||
					t.moves.length === 5,
				`${t.abbrev} drafted ${p.pid}`,
			);
		}

		await draft.runPicks({ type: "untilEnd" });
		await phase.newPhase(PHASE.AFTER_DRAFT, conditions);
		await step();
		// (A person runs a team from here on, so it has players to re-sign.)
		await league.setGameAttributes({ spectator: false });
		await phase.newPhase(PHASE.RESIGN_PLAYERS, conditions);
		await step();
		const resign = await buildGlance();
		checkYear(resign);
		// After the draft, every pick it made, in order.
		assert.ok(resign.draft!.picks.every((dp) => dp.player));
		// The users' players whose deals are up, with what each asks.
		const negotiations = (await idb.cache.negotiations.getAll()).filter(
			(n) => n.resigning,
		);
		assert.ok(negotiations.length > 0, "players to re-sign");
		assert.strictEqual(
			resign.teams.reduce((sum, t) => sum + (t.expiring?.length ?? 0), 0),
			negotiations.length,
		);
		for (const n of negotiations) {
			const row = resign.teams
				.find((t) => t.tid === n.tid)!
				.expiring!.find((p) => p.pid === n.pid)!;
			assert.ok(row, `${n.pid} up for a new deal`);
			assert.isAbove(row.amount!, 0);
			assert.isBoolean(row.willing);
		}

		// Free agency: its days left, the best still out there.
		await phase.newPhase(PHASE.FREE_AGENCY, conditions);
		await step();
		const fa = await buildGlance();
		checkYear(fa);
		assert.strictEqual(fa.freeAgency!.daysLeft, g.get("daysLeft"));
		const pool = (
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.FREE_AGENT)
		).sort((a, b) => b.value - a.value);
		assert.deepStrictEqual(
			fa.freeAgency!.best.map((p) => p.pid),
			pool.slice(0, GLANCE_FREE_AGENTS).map((p) => p.pid),
		);
		assert.ok(fa.freeAgency!.best.every((p) => p.amount! > 0));
		await freeAgents.play(3, conditions);
		await step();
		const later = await buildGlance();
		assert.strictEqual(later.freeAgency!.daysLeft, fa.freeAgency!.daysLeft - 3);
		// Signings are moves, with their deals; a player signed away from the
		// team he last played for is that team's loss.
		const signed = later.teams.flatMap((t) =>
			t.moves.filter((move) => move.type === "signed"),
		);
		assert.ok(signed.length > 0, "free agents signed");
		for (const move of signed) {
			assert.isAbove(move.amount!, 0);
			if (move.other !== undefined) {
				const from = later.teams.find((t) => t.tid === move.other)!;
				assert.ok(
					from.moves.some((m) => m.type === "lost" && m.pid === move.pid) ||
						from.moves.length === 5,
				);
			}
		}

		// The new season: last season's record, no draft or free agency.
		await phase.newPhase(PHASE.PRESEASON, conditions);
		await step();
		const pre = await buildGlance();
		checkYear(pre);
		assert.strictEqual(pre.season, s + 1);
		assert.isUndefined(pre.draft);
		for (const t of pre.teams) {
			const old = later.teams.find((t2) => t2.tid === t.tid)!;
			assert.deepStrictEqual(t.prev, {
				won: old.won,
				lost: old.lost,
				tied: old.tied,
				otl: old.otl,
				playoffRoundsWon: old.playoffRoundsWon,
			});
			assert.isUndefined(t.series);
		}
		assert.isAbove(posses.at(-1)!, posses[0]!);
	}, 300_000);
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
			{ season: 2025, phase: PHASE.FREE_AGENCY, step: 1000 },
			{ season: 2026, phase: PHASE.EXPANSION_DRAFT, step: 0 },
			{ season: 2026, phase: PHASE.PRESEASON, step: 0 },
			{ season: 2026, phase: PHASE.REGULAR_SEASON, step: 1 },
			{ season: 2026, phase: PHASE.REGULAR_SEASON, step: 160 },
			{ season: 2026, phase: PHASE.PLAYOFFS, step: 161 },
			{ season: 2026, phase: PHASE.DRAFT, step: 940 },
			{ season: 2026, phase: PHASE.DRAFT, step: 941 },
			{ season: 2026, phase: PHASE.FREE_AGENCY, step: 970 },
			{ season: 2026, phase: PHASE.FREE_AGENCY, step: 971 },
			{ season: 2027, phase: PHASE.PRESEASON, step: 0 },
		];
		for (let i = 1; i < order.length; i++) {
			assert.isAbove(glancePos(order[i]!), glancePos(order[i - 1]!));
		}
	});
});
