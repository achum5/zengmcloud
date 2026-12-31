import { assert, beforeEach, describe, test } from "vitest";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { clockGame } from "../../../common/clockGame.ts";
import { PHASE } from "../../../common/constants.ts";
import { g } from "../../util/index.ts";
import { idb } from "../../db/index.ts";
import { eventPosts } from "./leaguePosts.ts";
import {
	noteLiveEventMark,
	setLiveSpoilerProvider,
} from "../../util/liveSpoilers.ts";
import {
	beginLotteryReveal,
	buildNotifications,
	endLotteryReveal,
	scoreSeparator,
	type SyncNotification,
} from "./notifications.ts";
import { channelPost } from "./discord.ts";
import { setGmsToAlert } from "./gmAlerts.ts";
import { isTurnPast } from "./newsNotices.ts";
import type { Changeset } from "./changeset.ts";

const opts = { isHost: true, authorName: "Alex" };

const playerPut = (pid: number, tid: number): Changeset["changes"][number] => ({
	store: "players",
	id: pid,
	type: "put",
	value: { pid, tid },
});

const phasePut = (phase: number): Changeset["changes"][number] => ({
	store: "gameAttributes",
	id: "phase",
	type: "put",
	value: { key: "phase", value: phase },
});

// A completed game: home team first, with won/lost carrying tid + points.
const gamePut = (
	gid: number,
	home: { tid: number; pts: number },
	away: { tid: number; pts: number },
	// Omitted by default so the legacy-game path (no `day`) stays covered.
	day?: number,
): Changeset["changes"][number] => {
	const [won, lost] = home.pts >= away.pts ? [home, away] : [away, home];
	return {
		store: "games",
		id: gid,
		type: "put",
		value: {
			gid,
			season: 2026,
			teams: [{ tid: home.tid }, { tid: away.tid }],
			won,
			lost,
			...(day === undefined ? {} : { day }),
		},
	};
};

describe("buildNotifications", () => {
	beforeEach(async () => {
		resetG();
		g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
		g.setWithoutSavingToDB("season", 2026);
		g.setWithoutSavingToDB("userTids", [0]);
		await resetCache({
			teams: [
				{ tid: 0, region: "LA", name: "Lakers", abbrev: "LAL" },
				{ tid: 1, region: "Boston", name: "Celtics", abbrev: "BOS" },
			],
		});
	});

	// A completed game with box scores, so we can check top-performer stat lines.
	const gameWithBoxScore = (): Changeset["changes"][number] => ({
		store: "games",
		id: 5,
		type: "put",
		value: {
			gid: 5,
			season: 2026,
			teams: [
				{
					tid: 0,
					players: [
						{
							name: "Star Guy",
							min: 34,
							pts: 30,
							orb: 2,
							drb: 6,
							ast: 11,
							fg: 11,
							fga: 18,
							ft: 6,
							fta: 7,
							stl: 2,
							blk: 1,
							pf: 2,
							tov: 3,
						},
						{
							name: "Bench Guy",
							min: 12,
							pts: 4,
							orb: 0,
							drb: 1,
							ast: 0,
							fg: 2,
							fga: 5,
							ft: 0,
							fta: 0,
							stl: 0,
							blk: 0,
							pf: 1,
							tov: 1,
						},
					],
				},
				{
					tid: 1,
					players: [
						{
							name: "Opp Ace",
							min: 33,
							pts: 25,
							orb: 1,
							drb: 4,
							ast: 5,
							fg: 9,
							fga: 20,
							ft: 5,
							fta: 6,
							stl: 1,
							blk: 0,
							pf: 3,
							tov: 2,
						},
					],
				},
			],
			won: { tid: 0, pts: 110 },
			lost: { tid: 1, pts: 86 },
		},
	});

	// (Told from the day the room has, not as this device played it: a day can
	// lose to another device's, with other rolls.)
	test("a free agency day tells what came of the boards", async () => {
		const player = { pid: 7, name: "Al Best", round: 1, exp: 2028 };
		const range = { mood: 0, abbrev: "ATL" };
		const news = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					{
						store: "faDayResults",
						id: "2026-12",
						type: "put",
						value: {
							key: "2026-12",
							season: 2026,
							daysLeft: 12,
							at: 1,
							items: [
								{
									...player,
									type: "contest",
									teams: [
										{ ...range, tid: 0, lo: 1, hi: 60, oddsPct: 60 },
										{ ...range, tid: 1, lo: 61, hi: 100, oddsPct: 40 },
									],
									roll: 70,
									winnerTid: 1,
									amount: 5000,
								},
								{
									...player,
									type: "unopposed",
									pid: 8,
									name: "Bo Next",
									tid: 0,
									abbrev: "ATL",
									amount: 1500,
								},
							],
						},
					},
				],
			} as Changeset,
			opts,
		);
		assert.deepStrictEqual(
			news.map(({ title, targetTids }) => [title, targetTids]),
			[
				["You lost Al Best", [0]],
				["You won Al Best", [1]],
				["You signed Bo Next", [0]],
			],
		);
	});

	test("host sim (multi-game) → per-team header + detailed blocks, targeted", async () => {
		const notifs = await buildNotifications(
			"playMenu.week",
			{
				changes: [
					gamePut(1, { tid: 0, pts: 110 }, { tid: 1, pts: 105 }),
					gamePut(2, { tid: 1, pts: 102 }, { tid: 0, pts: 98 }),
				],
			},
			opts,
		);
		assert.strictEqual(notifs.length, 1);
		assert.deepEqual(notifs[0]!.targetTids, [0]);
		// Multi-game: record is the title, per-game blocks are the body.
		assert.ok(notifs[0]!.title.includes("LA Lakers went 1-1 this week"));
		assert.ok(notifs[0]!.body.includes("W vs BOS 110-105"));
		assert.ok(notifs[0]!.body.includes("L @ BOS 98-102"));
	});

	test("the day leads the title: mm/dd/yy on the NBA calendar, a span for a week", async () => {
		const dated = (
			gid: number,
			home: { tid: number; pts: number },
			away: { tid: number; pts: number },
			date: string,
		) => {
			const change = gamePut(gid, home, away, gid);
			return {
				...change,
				value: { ...(change as any).value, date },
			} as Changeset["changes"][number];
		};
		const day = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					dated(7, { tid: 0, pts: 110 }, { tid: 1, pts: 86 }, "2025-11-12"),
				],
			},
			opts,
		);
		assert.strictEqual(day[0]!.title, "11/12/25 - Lakers 110 vs. Celtics 86");
		assert.strictEqual(day[0]!.body, "Final: Lakers 110 vs. Celtics 86.");

		const week = await buildNotifications(
			"playMenu.week",
			{
				changes: [
					dated(8, { tid: 0, pts: 110 }, { tid: 1, pts: 105 }, "2025-11-28"),
					dated(9, { tid: 1, pts: 102 }, { tid: 0, pts: 98 }, "2025-12-02"),
				],
			},
			opts,
		);
		assert.ok(
			week[0]!.title.startsWith("11/28–12/2/25 - Your LA Lakers went 1-1"),
			week[0]!.title,
		);
		assert.ok(week[0]!.body.startsWith("W vs BOS 110-105"), week[0]!.body);
	});

	test("on classic numbered days the day number leads the title", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{ changes: [gamePut(3, { tid: 0, pts: 110 }, { tid: 1, pts: 86 }, 34)] },
			opts,
		);
		assert.strictEqual(notifs[0]!.title, "Day 34 - Lakers 110 vs. Celtics 86");
		assert.ok(!notifs[0]!.body.includes("Day 34"), notifs[0]!.body);
	});

	test("single game → ESPN-style final-score title, top 2 stat lines per team", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{ changes: [gameWithBoxScore()] },
			opts,
		);
		// Winner first, team nicknames + final score.
		assert.strictEqual(notifs[0]!.title, "Lakers 110 vs. Celtics 86");
		const body = notifs[0]!.body;
		// Winner's top two (Star Guy outscores Bench Guy on Game Score; REB = orb +
		// drb = 8), then the loser's scorer - each tagged with the team abbrev.
		assert.ok(body.includes("LAL Star Guy: 30 PTS, 8 REB, 11 AST"), body);
		assert.ok(body.includes("LAL Bench Guy:"), body);
		assert.ok(body.includes("BOS Opp Ace: 25 PTS, 5 REB, 5 AST"), body);
	});

	test("a day played by the clock is told when it ends, its games with it", async () => {
		const game = (gameWithBoxScore() as { value: any }).value;
		await idb.cache.games.put({
			...game,
			day: 34,
			onClock: { tipAt: 1000, msPerMinute: 2857 },
		});
		// (Yesterday's, told then.)
		await idb.cache.games.put({
			...game,
			gid: 4,
			day: 33,
			onClock: { tipAt: 500, msPerMinute: 2857 },
		});
		const end = (day: number): Changeset => ({
			changes: [
				{
					store: "gameAttributes",
					id: "lastDailyCountdownDay",
					type: "put",
					value: {
						key: "lastDailyCountdownDay",
						value: { season: 2026, phase: PHASE.REGULAR_SEASON, day },
					},
				},
			],
		});
		const [n, ...rest] = await buildNotifications(
			"playMenu.sim",
			end(34),
			opts,
		);
		assert.strictEqual(rest.length, 0);
		assert.strictEqual(n!.title, "Day 34 - Lakers 110 vs. Celtics 86");
		assert.include(n!.body, "Star Guy: 30 PTS");
	});

	test("news of a game still live by the clock says when it's over", async () => {
		const now = Date.now();
		const game = (gameWithBoxScore() as { value: any }).value;
		// (Tipped two hours before the other, and over.)
		const rows = [
			{
				...game,
				day: 34,
				onClock: { tipAt: now - 200_000, msPerMinute: 1000 },
			},
			{
				...(gamePut(9, { tid: 2, pts: 90 }, { tid: 3, pts: 99 }, 34) as any)
					.value,
				onClock: { tipAt: now - 1000, msPerMinute: 1000 },
			},
		];
		for (const row of rows) {
			await idb.cache.games.put(row);
		}
		const end: Changeset = {
			changes: [
				{
					store: "gameAttributes",
					id: "lastDailyCountdownDay",
					type: "put",
					value: {
						key: "lastDailyCountdownDay",
						value: { season: 2026, phase: PHASE.REGULAR_SEASON, day: 34 },
					},
				},
			],
		};
		const { endsAt } = clockGame(rows[1])!;
		const until = async (userTids: number[], label = "playMenu.sim") => {
			g.setWithoutSavingToDB("userTids", userTids);
			const out = await buildNotifications(label, end, opts);
			return out.map(({ targetTids, notBefore }) => [targetTids, notBefore]);
		};
		// Its own game over: told now. The late one's teams, and a team with
		// the night off, whose news is all of them: when that's over.
		assert.deepEqual(await until([0, 2, 4]), [
			[[0], undefined],
			[[2], endsAt],
			[[4], endsAt],
		]);
		// The same, sent by a call that finished while the day was ending.
		assert.deepEqual(await until([4], "main.lockSet"), await until([4]));
		// The regular season's last night, the playoffs still kept quiet.
		g.setWithoutSavingToDB("phase", PHASE.PLAYOFFS);
		const [start] = await buildNotifications(
			"playMenu.sim",
			{ changes: [phasePut(PHASE.PLAYOFFS)] },
			opts,
		);
		assert.include(start!.title, "Playoffs are here");
		assert.strictEqual(start!.notBefore, endsAt);
	});

	test("single-game headline shows each team's record in parentheses", async () => {
		await resetCache({
			teams: [
				{ tid: 0, region: "LA", name: "Lakers", abbrev: "LAL" },
				{ tid: 1, region: "Boston", name: "Celtics", abbrev: "BOS" },
			],
			teamSeasons: [
				{ rid: 0, season: 2026, tid: 0, won: 5, lost: 2 },
				{ rid: 1, season: 2026, tid: 1, won: 3, lost: 4 },
			],
		});
		const notifs = await buildNotifications(
			"playMenu.day",
			{ changes: [gameWithBoxScore()] },
			opts,
		);
		assert.strictEqual(notifs[0]!.title, "Lakers 110 vs. Celtics 86");
	});

	test("what a game being watched made happen says so to Discord", async () => {
		// (Its own number: marks are kept between test files.)
		const gid = 9907;
		const row = (gamePut(gid, { tid: 0, pts: 9 }, { tid: 1, pts: 5 }) as any)
			.value;
		await idb.cache.games.put(row);
		setLiveSpoilerProvider(() => ({
			watching: new Set([gid]),
			room: new Set(),
		}));
		noteLiveEventMark(gid, 100);
		try {
			const posts = await eventPosts(
				[
					{
						eid: 99,
						type: "playoffs",
						text: "before",
						tids: [4],
						season: 2026,
					},
					{
						eid: 101,
						type: "playoffs",
						text: "clinch",
						tids: [5],
						season: 2026,
					},
					{
						eid: 102,
						type: "hallOfFame",
						text: "hof",
						tids: [5],
						season: 2026,
					},
					{
						eid: 103,
						type: "playerFeat",
						text: '<a href="/l/1/game_log/LAL/2026/8">feat</a>',
						tids: [5],
						season: 2026,
					},
				] as any,
				[],
				undefined,
			);
			assert.deepEqual(
				posts.map(({ gids }) => gids),
				[undefined, [gid], undefined, [8]],
			);
		} finally {
			setLiveSpoilerProvider(undefined);
		}
	});

	test("a road win reads @ instead of vs.", async () => {
		// gamePut takes home first, so this is the user's team (tid 0) winning in
		// Boston - the headline has to say so.
		const notifs = await buildNotifications(
			"playMenu.day",
			{ changes: [gamePut(7, { tid: 1, pts: 98 }, { tid: 0, pts: 110 })] },
			opts,
		);
		assert.strictEqual(notifs[0]!.title, "Lakers 110 @ Celtics 98");
	});

	test("team with a bye gets a targeted 'Bye day' notice listing the day's games", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				// The user's team (tid 0) didn't play; two other games did.
				changes: [
					gamePut(20, { tid: 1, pts: 120 }, { tid: 2, pts: 114 }),
					gamePut(21, { tid: 3, pts: 99 }, { tid: 4, pts: 90 }),
				],
			},
			opts,
		);
		assert.strictEqual(notifs.length, 1);
		assert.deepEqual(notifs[0]!.targetTids, [0]);
		assert.strictEqual(notifs[0]!.title, "Bye day for the Lakers");
		// The other games' results are listed, winner first.
		assert.ok(notifs[0]!.body.includes("BOS 120-114"), notifs[0]!.body);
	});

	test("a bye day reads the day's recap: its headline, then its first line", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					{
						store: "games",
						id: 20,
						type: "put",
						value: {
							gid: 20,
							season: 2026,
							day: 12,
							teams: [{ tid: 1 }, { tid: 2 }],
							won: { tid: 1, pts: 120 },
							lost: { tid: 2, pts: 114 },
							// The day's filed recap lives on its lowest-gid game.
							dayNote:
								"**Celtics stun the Bulls at the wire**\n\n*Kirk Hinrich pours in 40 · Bulls drop a third straight*\n\nThe Celtics beat the Bulls 120-114 on a buzzer-beater.\n\nElsewhere, nothing much happened.",
						},
					},
					gamePut(21, { tid: 3, pts: 99 }, { tid: 4, pts: 90 }, 12),
				],
			},
			opts,
		);
		// The headline takes the title, after the day, and the story's first
		// line goes under it.
		assert.strictEqual(
			notifs[0]!.title,
			"Day 12 - Celtics stun the Bulls at the wire",
		);
		assert.strictEqual(
			notifs[0]!.body,
			"The Celtics beat the Bulls 120-114 on a buzzer-beater.",
		);
		// The column of final scores it replaced, and the deck, are both gone.
		assert.ok(!notifs[0]!.body.includes("BOS 120-114"), notifs[0]!.body);
		assert.ok(!notifs[0]!.body.includes("pours in 40"), notifs[0]!.body);
	});

	test("a bye day opens the slate those games were played on", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					gamePut(20, { tid: 1, pts: 120 }, { tid: 2, pts: 114 }, 12),
					gamePut(21, { tid: 3, pts: 99 }, { tid: 4, pts: 90 }, 12),
				],
			},
			opts,
		);
		assert.strictEqual(notifs[0]!.path, "daily_schedule/2026/12");
	});

	test("a multi-day span opens the most recent day", async () => {
		// A week sim: the notice is about what just happened, so the latest day is
		// the useful one.
		const notifs = await buildNotifications(
			"playMenu.week",
			{
				changes: [
					gamePut(20, { tid: 1, pts: 120 }, { tid: 2, pts: 114 }, 12),
					gamePut(21, { tid: 3, pts: 99 }, { tid: 4, pts: 90 }, 15),
					gamePut(22, { tid: 1, pts: 88 }, { tid: 4, pts: 80 }, 14),
				],
			},
			opts,
		);
		assert.strictEqual(notifs[0]!.path, "daily_schedule/2026/15");
	});

	test("a bye day with dayless legacy games still goes somewhere useful", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [gamePut(20, { tid: 1, pts: 120 }, { tid: 2, pts: 114 })],
			},
			opts,
		);
		assert.strictEqual(notifs[0]!.path, "standings");
	});

	// A sim's writes can go up in two: whatever call finishes while it runs
	// takes the day so far, and the rest follows under the sim's own label.
	test("the rest of a sim, its games already sent, tells nobody anything", async () => {
		const rest: Changeset = {
			changes: [
				{
					store: "gameAttributes",
					id: "awardRacePulses",
					type: "put",
					value: { key: "awardRacePulses", value: [] },
				},
			],
		};
		for (const phase of [
			PHASE.REGULAR_SEASON,
			PHASE.PLAYOFFS,
			PHASE.FREE_AGENCY,
		]) {
			g.setWithoutSavingToDB("phase", phase);
			for (const label of [
				"playMenu.sim",
				"playMenu.day",
				"playMenu.closeDay",
			]) {
				assert.deepEqual(await buildNotifications(label, rest, opts), []);
			}
		}
	});

	describe("a day whose games weren't all played together", () => {
		const own = (gameWithBoxScore() as { value: any }).value;
		const late = (
			gamePut(9, { tid: 2, pts: 90 }, { tid: 3, pts: 99 }, 34) as any
		).value;
		const dayEnd: Changeset["changes"][number] = {
			store: "gameAttributes",
			id: "lastDailyCountdownDay",
			type: "put",
			value: {
				key: "lastDailyCountdownDay",
				value: { season: 2026, phase: PHASE.REGULAR_SEASON, day: 34 },
			},
		};
		const putGame = (value: any): Changeset["changes"][number] => ({
			store: "games",
			id: value.gid,
			type: "put",
			value,
		});
		beforeEach(async () => {
			own.day = 34;
			await idb.cache.games.put(own);
			await idb.cache.games.put(late);
		});

		test("the user's own, played before the rest of the day, is told at its end", async () => {
			const notifs = await buildNotifications(
				"playMenu.sim",
				{ changes: [putGame(late), dayEnd] },
				{ ...opts, told: new Set() },
			);
			assert.strictEqual(notifs.length, 1);
			assert.deepEqual(notifs[0]!.targetTids, [0]);
			assert.include(notifs[0]!.title, "Lakers");
			assert.include(notifs[0]!.body, "Star Guy");
		});

		test("told as it was played, it isn't told again, nor called a bye", async () => {
			const told = new Set<string>();
			// Watched live, with another game of the day still to play: the
			// other user's team isn't told the day was a bye.
			g.setWithoutSavingToDB("userTids", [0, 4]);
			await idb.cache.games.delete(late.gid);
			await idb.cache.schedule.put({
				gid: 9,
				day: 34,
				homeTid: 2,
				awayTid: 3,
			} as any);
			const first = await buildNotifications(
				"playMenu.simGame",
				{ changes: [putGame(own)] },
				{ ...opts, told },
			);
			assert.deepEqual(
				first.map(({ targetTids }) => targetTids),
				[[0]],
			);
			await idb.cache.schedule.delete(9);
			await idb.cache.games.put(late);
			const end = await buildNotifications(
				"playMenu.sim",
				{ changes: [putGame(late), dayEnd] },
				{ ...opts, told },
			);
			assert.deepEqual(
				end.map(({ targetTids }) => targetTids),
				[[4]],
			);
			// The end of it once more, on its own: all told.
			assert.lengthOf(
				await buildNotifications(
					"playMenu.sim",
					{ changes: [dayEnd] },
					{ ...opts, told },
				),
				0,
			);
		});
	});

	test("a free agency day tells the room, whatever sent it", async () => {
		g.setWithoutSavingToDB("phase", PHASE.FREE_AGENCY);
		g.setWithoutSavingToDB("daysLeft", 12);
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					{
						store: "gameAttributes",
						id: "daysLeft",
						type: "put",
						value: { key: "daysLeft", value: 12 },
					},
				],
			},
			opts,
		);
		assert.strictEqual(notifs.length, 1);
		assert.strictEqual(notifs[0]!.title, "Free agency day simmed");
		assert.ok(notifs[0]!.body.includes("12 days of free agency left."));
	});

	test("All-Star Weekend → room-wide recap with score, MVP, and contest winners", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					{
						store: "allStars",
						id: 2026,
						type: "put",
						value: {
							season: 2026,
							teamNames: ["Team LeBron", "Team Curry"],
							score: [148, 155],
							mvp: { pid: 1, tid: 0, name: "Star Guy" },
							dunk: {
								players: [{ pid: 2, name: "High Flyer" }],
								winner: 0,
							},
							three: {
								players: [{ pid: 3, name: "Sharp Shooter" }],
								winner: 0,
							},
						},
					},
					// The All-Star game itself is written with special tids -1/-2.
					gamePut(30, { tid: -1, pts: 148 }, { tid: -2, pts: 155 }),
				],
			},
			opts,
		);
		const allStar = notifs.find((n) => n.title === "All-Star Weekend");
		assert.ok(allStar, JSON.stringify(notifs));
		assert.strictEqual(allStar!.targetTids, null);
		// Winner first.
		assert.ok(
			allStar!.body.includes("Team Curry 155, Team LeBron 148"),
			allStar!.body,
		);
		assert.ok(allStar!.body.includes("MVP: Star Guy"), allStar!.body);
		assert.ok(
			allStar!.body.includes("Dunk contest: High Flyer"),
			allStar!.body,
		);
		assert.ok(
			allStar!.body.includes("3-point contest: Sharp Shooter"),
			allStar!.body,
		);
		// No per-team "bye day" notice during the All-Star break.
		assert.ok(
			!notifs.some((n) => n.title.startsWith("Bye day")),
			JSON.stringify(notifs),
		);
	});

	test("a series is news of its own game, and the next round of every one", async () => {
		g.setWithoutSavingToDB("phase", PHASE.PLAYOFFS);
		const team = (tid: number, won: number) => ({
			tid,
			won,
			abbrev: `T${tid}`,
		});
		const rowsOf = async (series: any[]) => {
			await idb.cache.playoffSeries.put({
				season: 2026,
				currentRound: 0,
				series: [series],
			} as any);
			const out = await buildNotifications(
				"playMenu.day",
				{
					changes: [
						gamePut(1, { tid: 0, pts: 110 }, { tid: 1, pts: 105 }),
						gamePut(2, { tid: 2, pts: 90 }, { tid: 3, pts: 98 }),
					],
				},
				opts,
			);
			return out.find(({ title }) => title.includes("Playoff scores"))!.rows;
		};
		assert.deepEqual(
			await rowsOf([
				{ home: team(0, 2), away: team(1, 1) },
				{ home: team(2, 0), away: team(3, 3) },
				{ home: team(4, 0), away: team(5, 1) },
			]),
			[
				{ gids: [1], text: "T0 2-1 T1" },
				{ gids: [2], text: "T3 3-0 T2" },
				{ gids: [], text: "T5 1-0 T4" },
			],
		);
		assert.isUndefined(await rowsOf([{ home: team(0, 0), away: team(3, 0) }]));
	});

	test("in the playoffs, series scores go to the WHOLE room (eliminated teams too)", async () => {
		g.setWithoutSavingToDB("phase", PHASE.PLAYOFFS);
		await idb.cache.playoffSeries.put({
			season: 2026,
			currentRound: 0,
			currentPlayoffs: undefined,
			series: [
				[
					{
						home: { tid: 0, abbrev: "LAL", seed: 1, cid: 0, won: 3 },
						away: { tid: 1, abbrev: "BOS", seed: 8, cid: 0, won: 1 },
					},
				],
			],
		} as any);

		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [gamePut(20, { tid: 0, pts: 120 }, { tid: 1, pts: 114 })],
			},
			opts,
		);
		// (The team that played gets its own game too.)
		assert.strictEqual(notifs.length, 2);
		// null = everyone in the room - a device whose team is eliminated (or was
		// never in the bracket) must still get the playoff scores.
		assert.strictEqual(notifs[0]!.targetTids, null);
		assert.strictEqual(notifs[0]!.title, "Playoff scores");
		assert.ok(notifs[0]!.body.includes("LAL 3-1 BOS"));
		assert.strictEqual(notifs[0]!.path, "playoffs");
	});

	test("a playing team gets the room-wide bracket AND its own game result", async () => {
		g.setWithoutSavingToDB("phase", PHASE.PLAYOFFS);
		await idb.cache.playoffSeries.put({
			season: 2026,
			currentRound: 0,
			currentPlayoffs: undefined,
			series: [
				[
					{
						home: { tid: 0, abbrev: "LAL", seed: 1, cid: 0, won: 3 },
						away: { tid: 1, abbrev: "BOS", seed: 8, cid: 0, won: 1 },
					},
				],
			],
		} as any);

		const notifs = await buildNotifications(
			"playMenu.day",
			{ changes: [gameWithBoxScore()] },
			opts,
		);
		const bracket = notifs.find((n) => n.title === "Playoff scores");
		assert.ok(bracket);
		assert.strictEqual(bracket!.targetTids, null);
		const gameResult = notifs.find((n) => n.title.includes("Lakers"));
		assert.ok(gameResult, JSON.stringify(notifs));
		assert.deepEqual(gameResult!.targetTids, [0]);
	});

	test("during the play-in tournament, the day's scoreboard goes to the WHOLE room", async () => {
		g.setWithoutSavingToDB("phase", PHASE.PLAYOFFS);
		// currentRound === -1 marks the play-in tournament (games are single
		// elimination, stored in playIns rather than series).
		await idb.cache.playoffSeries.put({
			season: 2026,
			currentRound: -1,
			series: [[]],
			playIns: [],
		} as any);

		const notifs = await buildNotifications(
			"playMenu.day",
			// Two play-in games the user's team (tid 0) isn't in.
			{
				changes: [
					gamePut(10, { tid: 1, pts: 120 }, { tid: 2, pts: 114 }),
					gamePut(11, { tid: 3, pts: 98 }, { tid: 4, pts: 105 }),
				],
			},
			opts,
		);
		assert.strictEqual(notifs.length, 1);
		assert.strictEqual(notifs[0]!.targetTids, null);
		assert.strictEqual(notifs[0]!.title, "Play-in scores");
		assert.ok(notifs[0]!.body.includes("BOS 120-114"), notifs[0]!.body);
		assert.strictEqual(notifs[0]!.path, "playoffs");
	});

	test("sim via a non-playMenu action (e.g. simToGame) is still a sim, not a trade", async () => {
		const notifs = await buildNotifications(
			"actions.simToGame",
			{
				changes: [
					gamePut(1, { tid: 0, pts: 110 }, { tid: 1, pts: 105 }),
					// A sim re-writes players across teams - must NOT read as a trade.
					playerPut(1, 0),
					playerPut(2, 1),
				],
			},
			opts,
		);
		// A boxscore-less game still reads as a sim (final-score headline), never a
		// trade. targetTids proves it went through the per-team sim path.
		assert.strictEqual(notifs[0]!.title, "Lakers 110 vs. Celtics 105");
		assert.deepEqual(notifs[0]!.targetTids, [0]);
	});

	test("a bulk player update with no games is not a trade", async () => {
		// e.g. end-of-season progression touches every player across teams.
		const changes = [];
		for (let pid = 0; pid < 40; pid++) {
			changes.push(playerPut(pid, pid % 2));
		}
		const notifs = await buildNotifications(
			"main.newSchedule",
			{ changes },
			opts,
		);
		assert.deepEqual(notifs, []);
	});

	test("two GMs who played each other both hear of it", async () => {
		g.setWithoutSavingToDB("userTids", [0, 1]);
		const notifs = await buildNotifications(
			"playMenu.day",
			{ changes: [gamePut(1, { tid: 0, pts: 110 }, { tid: 1, pts: 105 })] },
			opts,
		);
		const hears = (tid: number) =>
			notifs.filter(({ targetTids }) => targetTids?.includes(tid)).length;
		assert.deepStrictEqual([hears(0), hears(1)], [1, 1]);
	});

	test("with a Discord, every team's game is for it, and the phones ring the same", async () => {
		await resetCache({
			teams: ["Lakers", "Celtics", "Heat", "Bulls"].map((name, tid) => ({
				tid,
				region: `R${tid}`,
				name,
				abbrev: name.slice(0, 3).toUpperCase(),
			})),
		});
		const changeset: Changeset = {
			changes: [
				gamePut(1, { tid: 0, pts: 110 }, { tid: 1, pts: 105 }, 7),
				gamePut(2, { tid: 2, pts: 90 }, { tid: 3, pts: 98 }, 7),
				phasePut(PHASE.PLAYOFFS),
			],
		};
		const build = async (discord: boolean) =>
			await buildNotifications("playMenu.day", changeset, { ...opts, discord });
		const withDiscord = await build(true);
		const phones = ({ title, targetTids }: SyncNotification) => ({
			title,
			targetTids,
		});
		assert.sameDeepMembers(
			withDiscord
				.filter(({ targetTids }) => targetTids?.length !== 0)
				.map(phones),
			(await build(false)).map(phones),
		);

		// (One still being watched can wait without the other.)
		assert.deepEqual(
			withDiscord
				.find(({ title }) => title === "Day 7 scores")!
				.rows!.map(({ gids, text }) => [gids, text]),
			[
				[[1], "Lakers 110 vs. Celtics 105"],
				[[2], "Bulls 98 @ Heat 90"],
			],
		);

		// The day that ends the season still has its scores, once for everybody
		// and once for each team that played.
		const posts = withDiscord.flatMap((notif) => channelPost(notif) ?? []);
		const scores = posts.filter(({ title }) => title === "Day 7 scores");
		assert.lengthOf(scores, 1);
		assert.include(scores[0]!.text, "Lakers 110 vs. Celtics 105");
		assert.include(scores[0]!.text, "Bulls 98 @ Heat 90");
		for (const tid of [0, 1, 2, 3]) {
			assert.lengthOf(
				posts.filter(
					({ feed, teams }) => feed === false && teams?.includes(tid),
				),
				1,
			);
		}
	});

	test("host sim that crosses into a new phase → single phase announcement to everyone", async () => {
		const notifs = await buildNotifications(
			"playMenu.week",
			{ changes: [phasePut(PHASE.DRAFT)] },
			opts,
		);
		assert.strictEqual(notifs.length, 1);
		assert.strictEqual(notifs[0]!.title, "Advanced to 2026 Draft!");
		assert.strictEqual(notifs[0]!.targetTids, null);
		assert.strictEqual(notifs[0]!.path, "draft");
	});

	test("advancing to free agency → top free agents with OVR/pot, to everyone", async () => {
		await resetCache({
			teams: [
				{ tid: 0, region: "LA", name: "Lakers", abbrev: "LAL" },
				{ tid: 1, region: "Boston", name: "Celtics", abbrev: "BOS" },
			],
			players: [
				{
					pid: 100,
					tid: -1,
					firstName: "Prime",
					lastName: "Target",
					ratings: [{ ovr: 82, pot: 84, pos: "SF" }],
					draft: { year: 2020 },
					retiredYear: Infinity,
				},
				{
					pid: 101,
					tid: -1,
					firstName: "Solid",
					lastName: "Starter",
					ratings: [{ ovr: 74, pot: 76, pos: "PG" }],
					draft: { year: 2018 },
					retiredYear: Infinity,
				},
				{
					pid: 102,
					tid: -1,
					firstName: "Deep",
					lastName: "Bench",
					ratings: [{ ovr: 61, pot: 62, pos: "C" }],
					draft: { year: 2019 },
					retiredYear: Infinity,
				},
			],
		});
		const notifs = await buildNotifications(
			"playMenu.day",
			{ changes: [phasePut(PHASE.FREE_AGENCY)] },
			opts,
		);
		assert.strictEqual(notifs.length, 1);
		assert.strictEqual(notifs[0]!.title, "Advanced to 2026 Free Agency!");
		assert.strictEqual(notifs[0]!.targetTids, null);
		const body = notifs[0]!.body;
		// Ranked best-first, each with ovr/pot.
		assert.ok(body.includes("Prime Target (82/84)"), body);
		assert.ok(body.includes("Solid Starter (74/76)"), body);
		assert.ok(body.includes("Deep Bench (61/62)"), body);
		assert.ok(
			body.indexOf("Prime Target") < body.indexOf("Solid Starter"),
			body,
		);
	});

	test("filing a game note (setNote) sends no notification", async () => {
		// A recap/note write mutates the game record, which must not look like a sim.
		const notifs = await buildNotifications(
			"main.setNote",
			{ changes: [gamePut(1, { tid: 0, pts: 110 }, { tid: 1, pts: 105 })] },
			opts,
		);
		assert.deepEqual(notifs, []);
	});

	test("a batch recap pass sends no notification", async () => {
		// A whole-league recap pass rewrites a player row per player. That is the
		// exact shape the roster-move heuristics below look for, and the label is
		// the only thing separating "filed thirty writeups" from "made a trade".
		const notifs = await buildNotifications(
			"main.filePlayerSeasonRecaps",
			{
				changes: [
					playerPut(1, 0),
					playerPut(2, 0),
					playerPut(3, 1),
					playerPut(4, 1),
				],
			},
			opts,
		);
		assert.deepEqual(notifs, []);
	});

	test("non-host never announces a sim", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{ changes: [gamePut(1, { tid: 0, pts: 110 }, { tid: 1, pts: 105 })] },
			{ ...opts, isHost: false },
		);
		assert.deepEqual(notifs, []);
	});

	// A player record with ratings + contract, for trade/signing narration.
	const namedPlayer = (
		pid: number,
		tid: number,
		firstName: string,
		lastName: string,
		ovr: number,
		extra: Record<string, unknown> = {},
	): Changeset["changes"][number] => ({
		store: "players",
		id: pid,
		type: "put",
		value: {
			pid,
			tid,
			firstName,
			lastName,
			valueFuzz: ovr,
			ratings: [{ ovr, pot: ovr, pos: "PG" }],
			...extra,
		},
	});

	// A real trade event: tids plus each team's RECEIVED assets, exactly as
	// processTrade logs it. This (not the moved records) is what drives the trade
	// notification now, so it works for CPU-vs-CPU trades inside a sim too.
	const tradeEvent = (
		tids: [number, number],
		teamsAssets: [any[], any[]],
	): Changeset["changes"][number] => ({
		store: "events",
		id: 100,
		type: "put",
		value: {
			eid: 100,
			type: "trade",
			tids,
			teams: [{ assets: teamsAssets[0] }, { assets: teamsAssets[1] }],
		},
	});

	test("two-team trade → Shams-style blurb naming both sides, to everyone", async () => {
		const notifs = await buildNotifications(
			"main.proposeTrade",
			{
				changes: [
					namedPlayer(1, 1, "Star", "Wing", 88), // now on Boston (tid 1)
					namedPlayer(2, 0, "Role", "Player", 74), // now on LA (tid 0)
					{
						store: "draftPicks",
						id: 9,
						type: "put",
						value: { dpid: 9, tid: 0, round: 1, season: 2027 },
					},
					// LA (tid 0) gets Role Player + the pick; Boston (tid 1) gets Star Wing.
					tradeEvent(
						[0, 1],
						[
							[
								{ pid: 2, name: "Role Player" },
								{ dpid: 9, season: 2027, round: 1, originalTid: 0 },
							],
							[{ pid: 1, name: "Star Wing" }],
						],
					),
				],
			},
			opts,
		);
		assert.strictEqual(notifs.length, 1);
		// To the Lakers, as theirs: the best man in it leads.
		assert.strictEqual(notifs[0]!.title, "Boston gets Star Wing");
		assert.strictEqual(
			notifs[0]!.body,
			"You get Role Player and a 2027 first.",
		);
		assert.deepEqual(notifs[0]!.targetTids, [0]);
		// Straight to this trade's own summary, keyed by the event's eid - which
		// rides along in the synced row, so it resolves on the recipient too.
		assert.strictEqual(notifs[0]!.path, "trade_summary/100");
	});

	test("a trade roll-up has no single summary, so it lists trades", async () => {
		const many = Array.from({ length: 8 }, (_, i) => ({
			store: "events" as const,
			id: 200 + i,
			type: "put" as const,
			value: {
				eid: 200 + i,
				type: "trade",
				tids: [0, 1],
				teams: [
					{ assets: [{ pid: 1, name: `Player ${i}` }] },
					{ assets: [{ pid: 2, name: `Other ${i}` }] },
				],
			},
		}));
		const notifs = await buildNotifications(
			"main.proposeTrade",
			{ changes: many },
			opts,
		);
		const rollup = notifs.at(-1)!;
		assert.strictEqual(rollup.title, "Trades");
		assert.strictEqual(rollup.path, "transactions/all/2026/trade");
		// The individual ones still deep-link.
		assert.strictEqual(notifs[0]!.path, "trade_summary/200");
	});

	test("one-sided trade ('traded nothing for X') → Trade, not a Signing", async () => {
		const notifs = await buildNotifications(
			"main.proposeTrade",
			{
				changes: [
					// Chaney Johnson moves to LA (tid 0); Boston (tid 1) gets nothing, so
					// only one team's assets move - and he carries a contract, so without
					// the trade event this reads exactly like a free-agent signing.
					namedPlayer(1, 0, "Chaney", "Johnson", 51, {
						contract: { amount: 1000, exp: 2026 },
					}),
					// LA (tid 0) gets Chaney; Boston (tid 1) gets nothing.
					tradeEvent([0, 1], [[{ pid: 1, name: "Chaney Johnson" }], []]),
				],
			},
			opts,
		);
		assert.strictEqual(notifs[0]!.title, "You get Chaney Johnson");
		assert.strictEqual(notifs[0]!.body, "Boston gets nothing back.");
	});

	test("a trade INSIDE a sim day is announced alongside the game results", async () => {
		// A CPU trade that lands during a sim used to be swallowed - the sim
		// short-circuits to game summaries. Now the trade event gets its own ping
		// on top of the game notification.
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					gameWithBoxScore(),
					tradeEvent(
						[0, 1],
						[
							[{ pid: 21, name: "Traded Guy" }],
							[{ pid: 22, name: "Other Guy" }],
						],
					),
				],
			},
			opts,
		);
		assert.deepEqual(
			notifs.map(({ title }) => title),
			["Lakers 110 vs. Celtics 86", "You get Traded Guy"],
		);
		assert.strictEqual(notifs[1]!.body, "Boston gets Other Guy.");
	});

	test("the draft lottery result is announced (who won the #1 pick)", async () => {
		g.setWithoutSavingToDB("phase", PHASE.DRAFT_LOTTERY);
		const notifs = await buildNotifications(
			"main.draftLottery",
			{
				changes: [
					{
						store: "draftLotteryResults",
						id: 2026,
						type: "put",
						value: {
							season: 2026,
							result: [
								{ tid: 1, originalTid: 1, chances: 140, pick: 1, dpid: 10 },
								{ tid: 0, originalTid: 0, chances: 120, pick: 2, dpid: 11 },
							],
						},
					},
				],
			},
			opts,
		);
		const lotto = notifs.find((n) => n.title.includes("draft lottery"));
		assert.ok(lotto, JSON.stringify(notifs));
		assert.ok(lotto!.body.includes("#1 pick"), lotto!.body);
		// tid 1 (Boston) drew the top pick.
		assert.ok(lotto!.body.includes("Boston Celtics"), lotto!.body);
		assert.strictEqual(lotto!.path, "draft_lottery");
	});

	test("a live lottery reveal HOLDS the result push, then endLotteryReveal releases it", async () => {
		g.setWithoutSavingToDB("phase", PHASE.DRAFT_LOTTERY);
		const changeset: Changeset = {
			changes: [
				{
					store: "draftLotteryResults",
					id: 2026,
					type: "put",
					value: {
						season: 2026,
						result: [
							{ tid: 1, originalTid: 1, chances: 140, pick: 1, dpid: 10 },
							{ tid: 0, originalTid: 0, chances: 120, pick: 2, dpid: 11 },
						],
					},
				},
			],
		};

		// A reveal is in progress: the lottery push must NOT go out yet.
		beginLotteryReveal();
		const duringReveal = await buildNotifications(
			"main.draftLottery",
			changeset,
			opts,
		);
		assert.ok(
			!duringReveal.some((n) => n.title.includes("draft lottery")),
			JSON.stringify(duringReveal),
		);

		// When the reveal finishes, the held push is handed back so it can fire.
		const released = endLotteryReveal();
		const lotto = released.find((n) => n.title.includes("draft lottery"));
		assert.ok(lotto, JSON.stringify(released));
		assert.ok(lotto!.body.includes("Boston Celtics"), lotto!.body);
		assert.strictEqual(lotto!.path, "draft_lottery");

		// And the buffer is emptied - a second release yields nothing.
		assert.strictEqual(endLotteryReveal().length, 0);
	});

	describe("you're on the clock", () => {
		// A pick was just made in this changeset (its draft event), leaving the
		// picks below still on the board.
		const draftEvent: Changeset["changes"][number] = {
			store: "events",
			id: 1,
			type: "put",
			value: { type: "draft", pids: [999] },
		};

		const remainingPick = (dpid: number, tid: number, pick: number) => ({
			dpid,
			season: 2026,
			round: 1,
			pick,
			tid,
			originalTid: tid,
		});

		test("pings the user team now up after a pick", async () => {
			g.setWithoutSavingToDB("phase", PHASE.DRAFT);
			g.setWithoutSavingToDB("userTids", [0, 1]);
			await resetCache({
				teams: [
					{ tid: 0, region: "LA", name: "Lakers", abbrev: "LAL" },
					{ tid: 1, region: "Boston", name: "Celtics", abbrev: "BOS" },
				],
				draftPicks: [remainingPick(10, 1, 3), remainingPick(11, 0, 4)],
			});

			const notifs = await buildNotifications(
				"playMenu.onePick",
				{ changes: [draftEvent] },
				opts,
			);
			const clock = notifs.find((n) => n.title === "You're on the clock at 3");
			assert.ok(clock, JSON.stringify(notifs));
			// Boston owns the first remaining pick, so only Boston is pinged.
			assert.deepStrictEqual(clock!.targetTids, [1]);
			assert.strictEqual(clock!.path, "draft");
		});

		test("stays quiet when an AI team is up or nothing draft-related happened", async () => {
			g.setWithoutSavingToDB("phase", PHASE.DRAFT);
			g.setWithoutSavingToDB("userTids", [0]);
			await resetCache({
				teams: [
					{ tid: 0, region: "LA", name: "Lakers", abbrev: "LAL" },
					{ tid: 1, region: "Boston", name: "Celtics", abbrev: "BOS" },
				],
				// tid 1 is up next but is NOT a user team here.
				draftPicks: [remainingPick(10, 1, 3), remainingPick(11, 0, 4)],
			});

			const afterPick = await buildNotifications(
				"playMenu.onePick",
				{ changes: [draftEvent] },
				opts,
			);
			assert.ok(
				!afterPick.some((n) => n.title.startsWith("You're on the clock")),
				JSON.stringify(afterPick),
			);

			// A draft-phase changeset with no picks made must not re-ping either,
			// even though a user team is on the clock.
			g.setWithoutSavingToDB("userTids", [0, 1]);
			const noPicks = await buildNotifications(
				"main.setNote2",
				{
					changes: [
						{ store: "players", id: 5, type: "put", value: { pid: 5 } },
					],
				},
				opts,
			);
			assert.ok(
				!noPicks.some((n) => n.title.startsWith("You're on the clock")),
				JSON.stringify(noPicks),
			);
		});

		test("pings the first team up when the draft phase starts", async () => {
			g.setWithoutSavingToDB("phase", PHASE.DRAFT);
			g.setWithoutSavingToDB("userTids", [0]);
			await resetCache({
				teams: [
					{ tid: 0, region: "LA", name: "Lakers", abbrev: "LAL" },
					{ tid: 1, region: "Boston", name: "Celtics", abbrev: "BOS" },
				],
				draftPicks: [remainingPick(10, 0, 1), remainingPick(11, 1, 2)],
			});

			const notifs = await buildNotifications(
				"playMenu.day",
				{
					changes: [
						{
							store: "gameAttributes",
							id: "phase",
							type: "put",
							value: { key: "phase", value: PHASE.DRAFT },
						},
					],
				},
				opts,
			);
			const clock = notifs.find((n) => n.title === "You're on the clock at 1");
			assert.ok(clock, JSON.stringify(notifs));
			assert.deepStrictEqual(clock!.targetTids, [0]);
			assert.ok(clock!.body.includes("1st pick"), clock!.body);
		});

		test("a pick that comes close is told to its GM, as often as they want", async () => {
			g.setWithoutSavingToDB("phase", PHASE.DRAFT);
			g.setWithoutSavingToDB("userTids", [0, 1, 2]);
			setGmsToAlert({
				1: { name: "Bob", alerts: { picksAway: [5], discordId: "123" } },
				2: { name: "Cat", alerts: { picksAway: [] } },
			});
			const tids = [3, 3, 3, 3, 2, 0, 1, 0];
			const after = async (made: number, once: number, phase?: number) => {
				await resetCache({
					teams: ["Lakers", "Celtics", "Heat", "Hawks"].map((name, tid) => ({
						tid,
						region: `Place ${tid}`,
						name,
						abbrev: name,
					})),
					draftPicks: tids
						.map((tid, i) => remainingPick(i, tid, i + 1))
						.slice(made),
				});
				const events = Array.from({ length: once }, (_, i) => ({
					...draftEvent,
					id: i,
					value: { type: "draft", pids: [900 + i] },
				}));
				const notifs = await buildNotifications(
					"main.draftUser",
					{
						changes: [...events, ...(phase ? [phasePut(phase)] : [])] as any,
					},
					{ ...opts, discord: true },
				);
				return notifs.filter(({ title }) => title.endsWith("away"));
			};
			const said = (notifs: SyncNotification[]) =>
				notifs.map(({ title, targetTids }) => [title, targetTids![0]]);

			// Five picks in front of one, and none is close for the other.
			assert.deepEqual(said(await after(0, 0, PHASE.DRAFT)), []);
			assert.deepEqual(said(await after(1, 1)), [["You're 5 picks away", 1]]);
			const [near, ...rest] = await after(2, 1);
			assert.deepEqual(rest, []);
			assert.deepInclude(near, {
				title: "You're 3 picks away",
				body: "Pick 6, after the Hawks and the Heat.",
				targetTids: [0],
			});
			assert.deepInclude(near!.post, {
				title: "Place 0 is 3 picks away",
				feed: false,
				teams: [0],
			});
			// Several at once: as it is now, once.
			assert.deepEqual(said(await after(5, 5)), [["You're 1 pick away", 1]]);
			const [two] = await after(4, 4);
			assert.strictEqual(two!.title, "You're 1 pick away");
			assert.deepEqual(two!.targetTids, [0]);
			// (Theirs to be mentioned for in a channel too.)
			const five = (await after(4, 4)).find(({ targetTids }) =>
				targetTids!.includes(1),
			);
			assert.deepEqual((five!.post as any).asks, [1]);
			assert.notEqual(two!.onceId, near!.onceId);

			// By the time it's sent, there can be newer news of it: here four are
			// made, and the first is one away.
			const past = (tid: number, overall: number, away: number) =>
				isTurnPast({ tid, overall, away });
			assert.isTrue(await past(0, 6, 3));
			assert.isFalse(await past(0, 6, 1));
			// (Nothing newer is told to somebody who wants it at five only.)
			assert.isFalse(await past(1, 7, 5));
			assert.isTrue(await past(3, 4, 0), "made");
			setGmsToAlert({});
		});

		test("Discord hears who's on the clock from whoever's device it is", async () => {
			g.setWithoutSavingToDB("phase", PHASE.DRAFT);
			g.setWithoutSavingToDB("userTids", [0, 1]);
			g.setWithoutSavingToDB("userTid", 1);
			await resetCache({
				teams: [
					{ tid: 0, region: "LA", name: "Lakers", abbrev: "LAL" },
					{ tid: 1, region: "Boston", name: "Celtics", abbrev: "BOS" },
				],
				draftPicks: [remainingPick(10, 1, 3)],
			});
			const ids = async (userTid: number) => {
				g.setWithoutSavingToDB("userTid", userTid);
				const notifs = await buildNotifications(
					"main.draftUser",
					{ changes: [draftEvent] },
					{ ...opts, discord: true },
				);
				return notifs
					.filter(({ title }) => title.includes("on the clock"))
					.map(({ targetTids, onceId, post }) => [
						targetTids,
						onceId,
						post !== false && post !== undefined,
					]);
			};
			const id = `phaseReady-clock-2026-${PHASE.DRAFT}-3-1`;
			// (Their own device doesn't keep another from telling their phone.)
			assert.deepEqual(await ids(1), [
				[[1], undefined, false],
				[[], `${id}-discord`, true],
			]);
			assert.deepEqual(await ids(0), [
				[[1], id, false],
				[[], `${id}-discord`, true],
			]);
		});
	});

	const freeAgentEvent: Changeset["changes"][number] = {
		store: "events",
		id: 1,
		type: "put",
		value: { type: "freeAgent" },
	};

	test("single free-agent signing → contract terms", async () => {
		// beforeEach sets season 2026; 2026..2028 = 3 years, 15000/yr (thousands)
		// => $45M total.
		const notifs = await buildNotifications(
			"main.signFreeAgent",
			{
				changes: [
					freeAgentEvent,
					namedPlayer(1, 0, "New", "Guy", 80, {
						contract: { amount: 15000, exp: 2028 },
					}),
				],
			},
			opts,
		);
		assert.strictEqual(notifs[0]!.title, "Signing");
		assert.ok(
			notifs[0]!.body.includes("LA Lakers sign New Guy (80/80, PG)"),
			notifs[0]!.body,
		);
		assert.ok(notifs[0]!.body.includes("3-year, $45M"), notifs[0]!.body);
	});

	test("a sub-$1M signing reads as $350k, not $0M", async () => {
		// season 2026, exp 2026 => 1 year at 350/yr (thousands) => $350k total.
		// This used to round to "$0M".
		const notifs = await buildNotifications(
			"main.signFreeAgent",
			{
				changes: [
					freeAgentEvent,
					namedPlayer(1, 0, "Min", "Deal", 80, {
						contract: { amount: 350, exp: 2026 },
					}),
				],
			},
			opts,
		);
		assert.ok(notifs[0]!.body.includes("1-year, $350k"), notifs[0]!.body);
		assert.ok(!notifs[0]!.body.includes("$0M"), notifs[0]!.body);
	});

	const reSignEvent = (pids: number[]): Changeset["changes"][number] => ({
		store: "events",
		id: 1,
		type: "put",
		value: { type: "reSigned", pids },
	});

	test("re-signing a 60+ pot player notifies", async () => {
		const notifs = await buildNotifications(
			"main.reSign",
			{
				changes: [
					reSignEvent([1]),
					namedPlayer(1, 0, "Young", "Star", 72, {
						contract: { amount: 20000, exp: 2030 },
					}),
				],
			},
			opts,
		);
		assert.strictEqual(notifs[0]!.title, "Re-signing");
		assert.ok(notifs[0]!.body.includes("re-sign Young Star"), notifs[0]!.body);
	});

	// Re-signing happens AFTER the season is over, so the deal's first year is
	// the next one. Counting from g.get("season") made a 2027-2031 contract
	// signed in 2026 push as "6-year", one longer than it is.
	test("a re-signed contract is measured from the season it starts", async () => {
		g.setWithoutSavingToDB("phase", PHASE.RESIGN_PLAYERS);
		const notifs = await buildNotifications(
			"main.reSign",
			{
				changes: [
					reSignEvent([1]),
					namedPlayer(1, 0, "Young", "Star", 72, {
						contract: { amount: 13520, exp: 2031 },
					}),
				],
			},
			opts,
		);
		assert.ok(notifs[0]!.body.includes("5-year, $67.6M"), notifs[0]!.body);
	});

	// Free agency is after the deadline too, so it counts the same way.
	test("a free-agency contract is measured from the season it starts", async () => {
		g.setWithoutSavingToDB("phase", PHASE.FREE_AGENCY);
		const notifs = await buildNotifications(
			"main.signFreeAgent",
			{
				changes: [
					{
						store: "events",
						id: 1,
						type: "put",
						value: { type: "freeAgent", pids: [1] },
					},
					namedPlayer(1, 0, "New", "Guy", 72, {
						contract: { amount: 15000, exp: 2029 },
					}),
				],
			},
			opts,
		);
		assert.ok(notifs[0]!.body.includes("3-year, $45M"), notifs[0]!.body);
	});

	test("re-signing a sub-60 pot player is silent", async () => {
		const notifs = await buildNotifications(
			"main.reSign",
			{
				changes: [
					reSignEvent([1]),
					namedPlayer(1, 0, "Bench", "Guy", 50, {
						contract: { amount: 2000, exp: 2028 },
					}),
				],
			},
			opts,
		);
		assert.deepEqual(notifs, []);
	});

	test("bulk re-sign notifies only the 60+ pot players", async () => {
		const notifs = await buildNotifications(
			"main.reSignAll",
			{
				changes: [
					reSignEvent([1, 2, 3]),
					namedPlayer(1, 0, "Keeper", "One", 68, {
						contract: { amount: 15000, exp: 2029 },
					}),
					namedPlayer(2, 0, "Scrub", "Two", 45, {
						contract: { amount: 1500, exp: 2027 },
					}),
					namedPlayer(3, 0, "Keeper", "Three", 80, {
						contract: { amount: 30000, exp: 2031 },
					}),
				],
			},
			opts,
		);
		assert.strictEqual(notifs.length, 2);
		assert.ok(notifs.every((n) => n.title === "Re-signing"));
	});

	test("editing a player (no signing event) sends no notification", async () => {
		// A God Mode edit rewrites the whole player record - same team, same
		// contract - which must not read as a signing.
		const notifs = await buildNotifications(
			"main.upsertCustomizedPlayer",
			{
				changes: [
					namedPlayer(1, 0, "Trey", "Murphy", 67, {
						contract: { amount: 28000, exp: 2030 },
					}),
				],
			},
			opts,
		);
		assert.deepEqual(notifs, []);
	});

	test("draft picks → 'With the Nth pick...' per selection", async () => {
		g.setWithoutSavingToDB("phase", PHASE.DRAFT);
		g.setWithoutSavingToDB("numActiveTeams", 30);
		const notifs = await buildNotifications(
			"main.draftUser",
			{
				changes: [
					{
						store: "players",
						id: 7,
						type: "put",
						value: {
							pid: 7,
							tid: 0,
							firstName: "Rook",
							lastName: "Ie",
							college: "Duke",
							ratings: [{ ovr: 55, pot: 78, pos: "SF" }],
							draft: {
								round: 1,
								pick: 3,
								year: 2026,
								tid: 0,
								ovr: 55,
								pot: 78,
							},
						},
					},
					// The draft event is the authoritative "a pick just happened" signal.
					{
						store: "events",
						id: 100,
						type: "put",
						value: { eid: 100, type: "draft", pids: [7], tids: [0] },
					},
				],
			},
			opts,
		);
		assert.strictEqual(notifs[0]!.title, "Draft pick");
		assert.strictEqual(
			notifs[0]!.body,
			"With the 3rd pick in the 2026 draft, the LA Lakers select Rook Ie (55, 78), SF from Duke.",
		);
		// Deep-links to the drafted player's page.
		assert.strictEqual(notifs[0]!.path, "player/7");
	});

	test("a pick out of the college level names his school, not its nickname", async () => {
		g.setWithoutSavingToDB("phase", PHASE.DRAFT);
		g.setWithoutSavingToDB("numActiveTeams", 30);
		g.setWithoutSavingToDB("collegeLevel", true);
		const schoolInfoCache: any[] = [];
		schoolInfoCache[4] = {
			abbrev: "UGA",
			region: "Georgia",
			name: "Bulldogs",
			cid: 0,
		};
		schoolInfoCache[9] = {
			abbrev: "GONZ",
			region: "Gonzaga",
			name: "Bulldogs",
			cid: 1,
		};
		g.setWithoutSavingToDB("schoolInfoCache", schoolInfoCache);
		const notifs = await buildNotifications(
			"main.draftUser",
			{
				changes: [
					{
						store: "players",
						id: 7,
						type: "put",
						value: {
							pid: 7,
							tid: 0,
							firstName: "Bruce",
							lastName: "Branch III",
							// (Saved before 2026-12-20: the nickname alone.)
							college: "Bulldogs",
							school: { sid: 4, exit: "draft" },
							ratings: [{ ovr: 42, pot: 73, pos: "SF" }],
							draft: {
								round: 1,
								pick: 1,
								year: 2026,
								tid: 0,
								ovr: 42,
								pot: 73,
							},
						},
					},
					{
						store: "events",
						id: 100,
						type: "put",
						value: { eid: 100, type: "draft", pids: [7], tids: [0] },
					},
				],
			},
			opts,
		);
		assert.strictEqual(
			notifs[0]!.body,
			"With the 1st pick in the 2026 draft, the LA Lakers select Bruce Branch III (42, 73), SF from Georgia.",
		);
	});

	test("every first-round pick is announced, even CPU picks the simmer advances", async () => {
		// The simmer advances CPU picks via playMenu.onePick (a "sim"-looking label)
		// and the pick can even land in AFTER_DRAFT. A first-round pick for a team
		// that ISN'T the user's must still be narrated to the whole room.
		g.setWithoutSavingToDB("phase", PHASE.AFTER_DRAFT);
		g.setWithoutSavingToDB("numActiveTeams", 30);
		const notifs = await buildNotifications(
			"playMenu.onePick",
			{
				changes: [
					{
						store: "players",
						id: 12,
						type: "put",
						value: {
							pid: 12,
							tid: 1, // Celtics - NOT the user's team (userTids = [0])
							firstName: "Cpu",
							lastName: "Prospect",
							ratings: [{ ovr: 60, pot: 80, pos: "PG" }],
							draft: {
								round: 1,
								pick: 5,
								year: 2026,
								tid: 1,
								ovr: 60,
								pot: 80,
							},
						},
					},
					{
						store: "events",
						id: 101,
						type: "put",
						value: { eid: 101, type: "draft", pids: [12], tids: [1] },
					},
				],
			},
			opts,
		);
		assert.strictEqual(notifs[0]!.title, "Draft pick");
		assert.ok(
			notifs[0]!.body.includes("Boston Celtics select Cpu Prospect"),
			notifs[0]!.body,
		);
		assert.strictEqual(notifs[0]!.targetTids, null); // everyone
	});

	test("a rookie's record WITHOUT a draft event never re-announces the pick", async () => {
		// A rookie's player record keeps matching draft-shaped predicates all
		// offseason (draft.year === season, still on the drafting team). Any later
		// changeset carrying the record - a phase change, a free-agency day - used
		// to re-fire "Draft pick" pushes hours after the draft, once per changeset.
		g.setWithoutSavingToDB("phase", PHASE.FREE_AGENCY);
		g.setWithoutSavingToDB("numActiveTeams", 30);
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					{
						store: "players",
						id: 7,
						type: "put",
						value: {
							pid: 7,
							tid: 0,
							firstName: "Rook",
							lastName: "Ie",
							ratings: [{ ovr: 55, pot: 78, pos: "SF" }],
							draft: { round: 1, pick: 3, year: 2026, tid: 0 },
						},
					},
				],
			},
			opts,
		);
		assert.ok(
			!notifs.some((n) => n.title === "Draft pick"),
			JSON.stringify(notifs),
		);
	});

	test("deep-link paths: trade → that trade, signing → player page", async () => {
		const trade = await buildNotifications(
			"main.proposeTrade",
			{
				changes: [
					namedPlayer(1, 1, "Star", "Wing", 88),
					namedPlayer(2, 0, "Role", "Player", 74),
					tradeEvent(
						[0, 1],
						[
							[{ pid: 2, name: "Role Player" }],
							[{ pid: 1, name: "Star Wing" }],
						],
					),
				],
			},
			opts,
		);
		assert.strictEqual(trade[0]!.path, "trade_summary/100");

		const signing = await buildNotifications(
			"main.signFreeAgent",
			{
				changes: [
					freeAgentEvent,
					namedPlayer(9, 0, "New", "Guy", 80, {
						contract: { amount: 15000, exp: 2028 },
					}),
				],
			},
			opts,
		);
		assert.strictEqual(signing[0]!.path, "player/9");
	});

	test("a non-roster change → no notification", async () => {
		const notifs = await buildNotifications(
			"main.updateGameAttributes",
			{ changes: [{ store: "teams", id: 3, type: "put", value: { tid: 3 } }] },
			opts,
		);
		assert.deepEqual(notifs, []);
	});
	// Notifications read ratings straight off the stored player, so they never
	// went near the display coarsening every screen applies - a league running
	// Coarse Ratings was still getting "(82/84)" pushed to its phones, which is
	// the one place the mode couldn't be enforced by looking at the app.
	describe("hidden and coarsened ratings", () => {
		const freeAgents = async () => {
			await resetCache({
				teams: [
					{ tid: 0, region: "LA", name: "Lakers", abbrev: "LAL" },
					{ tid: 1, region: "Boston", name: "Celtics", abbrev: "BOS" },
				],
				players: [
					{
						pid: 100,
						tid: -1,
						firstName: "Prime",
						lastName: "Target",
						ratings: [{ ovr: 82, pot: 84, pos: "SF" }],
						draft: { year: 2020 },
						retiredYear: Infinity,
					},
					{
						pid: 101,
						tid: -1,
						firstName: "Solid",
						lastName: "Starter",
						ratings: [{ ovr: 74, pot: 76, pos: "PG" }],
						draft: { year: 2018 },
						retiredYear: Infinity,
					},
				],
			});
			const notifs = await buildNotifications(
				"playMenu.day",
				{ changes: [phasePut(PHASE.FREE_AGENCY)] },
				opts,
			);
			return notifs[0]!.body;
		};

		test("coarse ratings go out floored to the tens digit", async () => {
			g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
			try {
				const body = await freeAgents();
				assert.ok(body.includes("Prime Target (8/8)"), body);
				assert.ok(body.includes("Solid Starter (7/7)"), body);
				assert.ok(!body.includes("82"), `leaked the exact rating: ${body}`);
				assert.ok(!body.includes("84"), `leaked the exact rating: ${body}`);
			} finally {
				g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
			}
		});

		// The ordering is a calculation, so it stays on the true ratings - a
		// best-five picked from 0-10 inputs would be a coin flip.
		test("the free agents are still ranked by their real ratings", async () => {
			g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
			try {
				const body = await freeAgents();
				assert.ok(
					body.indexOf("Prime Target") < body.indexOf("Solid Starter"),
					body,
				);
			} finally {
				g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
			}
		});

		test("no visible player ratings sends no numbers at all", async () => {
			g.setWithoutSavingToDB("challengeNoRatings", true);
			try {
				const body = await freeAgents();
				assert.ok(body.includes("Prime Target"), body);
				assert.ok(!/\d/.test(body.split("\n")[0]!), `leaked a rating: ${body}`);
			} finally {
				g.setWithoutSavingToDB("challengeNoRatings", false);
			}
		});

		test("ratings go out in full when neither mode is on", async () => {
			const body = await freeAgents();
			assert.ok(body.includes("Prime Target (82/84)"), body);
		});

		// A draft class's numbers ARE the scouting report, so the prospects
		// exemption keeps them exact - the same carve-out the ratings pages make.
		test("a draft pick keeps exact ratings when prospects are exempt", async () => {
			g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
			g.setWithoutSavingToDB("hideRatingsOnesDigitExceptProspects", true);
			try {
				const notifs = await buildNotifications(
					"playMenu.onePick",
					{
						changes: [
							{
								store: "players",
								id: 7,
								type: "put",
								value: {
									pid: 7,
									tid: 0,
									firstName: "Rook",
									lastName: "Ie",
									ratings: [{ ovr: 55, pot: 78, pos: "SF" }],
									draft: {
										round: 1,
										pick: 3,
										year: 2026,
										tid: 0,
										ovr: 55,
										pot: 78,
									},
								},
							},
							{
								store: "events",
								id: 100,
								type: "put",
								value: { eid: 100, type: "draft", pids: [7], tids: [0] },
							},
						],
					},
					opts,
				);
				assert.ok(notifs[0]!.body.includes("(55, 78)"), notifs[0]!.body);
			} finally {
				g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
				g.setWithoutSavingToDB("hideRatingsOnesDigitExceptProspects", false);
			}
		});

		test("a draft pick is coarsened when prospects are not exempt", async () => {
			g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
			try {
				const notifs = await buildNotifications(
					"playMenu.onePick",
					{
						changes: [
							{
								store: "players",
								id: 7,
								type: "put",
								value: {
									pid: 7,
									tid: 0,
									firstName: "Rook",
									lastName: "Ie",
									ratings: [{ ovr: 55, pot: 78, pos: "SF" }],
									draft: {
										round: 1,
										pick: 3,
										year: 2026,
										tid: 0,
										ovr: 55,
										pot: 78,
									},
								},
							},
							{
								store: "events",
								id: 100,
								type: "put",
								value: { eid: 100, type: "draft", pids: [7], tids: [0] },
							},
						],
					},
					opts,
				);
				assert.ok(notifs[0]!.body.includes("(5, 7)"), notifs[0]!.body);
				assert.ok(
					!notifs[0]!.body.includes("78"),
					`leaked the exact rating: ${notifs[0]!.body}`,
				);
			} finally {
				g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
			}
		});
	});
});

// The headline's joint, on its own: which side of it the winner was standing.
describe("scoreSeparator", () => {
	test("the winner played at home", () => {
		assert.strictEqual(
			scoreSeparator({ teams: [{ tid: 0 }, { tid: 1 }], won: { tid: 0 } }),
			"vs.",
		);
	});

	test("the winner played on the road", () => {
		assert.strictEqual(
			scoreSeparator({ teams: [{ tid: 0 }, { tid: 1 }], won: { tid: 1 } }),
			"@",
		);
	});

	// Nobody travelled, so nobody gets credited with a road win.
	test("a neutral site belongs to neither team", () => {
		assert.strictEqual(
			scoreSeparator({
				teams: [{ tid: 0 }, { tid: 1 }],
				won: { tid: 1 },
				neutralSite: true,
			}),
			"vs.",
		);
	});

	test("an unreadable game claims the lesser thing", () => {
		assert.strictEqual(scoreSeparator({ won: { tid: 1 } }), "vs.");
		assert.strictEqual(scoreSeparator({ teams: [], won: { tid: 1 } }), "vs.");
	});
});

// With college on, a sim day plays the college level's nights too: its games
// (gid past COLLEGE_GID_MIN, school tids past SCHOOL_TID_OFFSET) ride in the
// same changeset as the pros'.
describe("buildNotifications with college games", () => {
	const DUKE = 100_001;
	const UNC = 100_002;
	const GONZ = 100_003;
	const collegeGid = (n: number) => 2026 * 100_000 + n;

	const collegeGamePut = (
		gid: number,
		home: { tid: number; pts: number; rank?: number },
		away: { tid: number; pts: number; rank?: number },
		day: number,
		date?: string,
	): Changeset["changes"][number] => {
		const [won, lost] = home.pts >= away.pts ? [home, away] : [away, home];
		const side = (t: { tid: number; rank?: number }, star: string) => ({
			tid: t.tid,
			...(t.rank !== undefined ? { rank: t.rank } : {}),
			players: [
				{
					name: star,
					min: 35,
					pts: 24,
					orb: 2,
					drb: 7,
					ast: 3,
					fg: 9,
					fga: 15,
					ft: 4,
					fta: 5,
					stl: 1,
					blk: 1,
					pf: 2,
					tov: 2,
				},
			],
		});
		return {
			store: "games",
			id: gid,
			type: "put",
			value: {
				gid,
				season: 2026,
				day,
				...(date ? { date } : {}),
				teams: [side(home, `${home.tid} Star`), side(away, `${away.tid} Star`)],
				won: { tid: won.tid, pts: won.pts },
				lost: { tid: lost.tid, pts: lost.pts },
			},
		};
	};

	const schoolSeason = (tid: number, won: number, lost: number) => ({
		rid: tid,
		tid,
		season: 2026,
		won,
		lost,
	});

	beforeEach(async () => {
		resetG();
		g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
		g.setWithoutSavingToDB("season", 2026);
		g.setWithoutSavingToDB("userTids", [0, 1]);
		await resetCache({
			teams: [
				{ tid: 0, region: "Charlotte", name: "Hornets", abbrev: "CHA" },
				{ tid: 1, region: "Boston", name: "Celtics", abbrev: "BOS" },
				{ tid: 2, region: "Miami", name: "Heat", abbrev: "MIA" },
			],
		});
		for (const [tid, region, name, abbrev] of [
			[DUKE, "Duke", "Blue Devils", "DUKE"],
			[UNC, "North Carolina", "Tar Heels", "UNC"],
			[GONZ, "Gonzaga", "Bulldogs", "GONZ"],
		] as const) {
			await idb.cache.teams.put({
				tid,
				sid: tid - 100_000,
				region,
				name,
				abbrev,
			} as any);
		}
		await idb.cache.teamSeasons.put(schoolSeason(DUKE, 18, 4) as any);
		await idb.cache.teamSeasons.put(schoolSeason(UNC, 15, 7) as any);
	});

	test("a pro bye day lists the pros' games only, never a school as ???", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					gamePut(20, { tid: 1, pts: 120 }, { tid: 2, pts: 114 }),
					collegeGamePut(
						collegeGid(1),
						{ tid: DUKE, pts: 92 },
						{ tid: UNC, pts: 70 },
						88,
					),
					collegeGamePut(
						collegeGid(2),
						{ tid: GONZ, pts: 86 },
						{ tid: DUKE, pts: 67 },
						88,
					),
				],
			},
			opts,
		);
		const bye = notifs.find((n) => n.targetTids?.[0] === 0);
		assert.ok(bye, JSON.stringify(notifs));
		assert.strictEqual(bye!.title, "Bye day for the Hornets");
		assert.strictEqual(bye!.body, "BOS 120-114 MIA");
		for (const n of notifs) {
			assert.ok(!`${n.title} ${n.body}`.includes("???"), JSON.stringify(n));
		}
	});

	test("the bye day's slate and date are the pros' night, not the college one", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					{
						...gamePut(20, { tid: 1, pts: 120 }, { tid: 2, pts: 114 }, 95),
						value: {
							...(gamePut(20, { tid: 1, pts: 120 }, { tid: 2, pts: 114 }, 95)
								.value as any),
							date: "2026-02-04",
						},
					} as Changeset["changes"][number],
					// College nights count from November, so its number is its own.
					collegeGamePut(
						collegeGid(1),
						{ tid: DUKE, pts: 92 },
						{ tid: UNC, pts: 70 },
						120,
						"2026-02-04",
					),
				],
			},
			opts,
		);
		const bye = notifs.find((n) => n.targetTids?.[0] === 0)!;
		assert.strictEqual(bye.path, "daily_schedule/2026/95");
		assert.ok(bye.title.startsWith("2/4/26 - "), bye.title);
	});

	test("a date only college plays on sends the pros no bye notices", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					collegeGamePut(
						collegeGid(1),
						{ tid: DUKE, pts: 92 },
						{ tid: UNC, pts: 70 },
						88,
					),
				],
			},
			opts,
		);
		assert.deepEqual(notifs, []);
	});

	test("a mate's school's game comes to them like their team's: ranks, records, top scorers", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					gamePut(20, { tid: 1, pts: 120 }, { tid: 2, pts: 114 }),
					collegeGamePut(
						collegeGid(1),
						{ tid: UNC, pts: 75 },
						{ tid: DUKE, pts: 82, rank: 3 },
						88,
						"2026-02-04",
					),
					collegeGamePut(
						collegeGid(2),
						{ tid: GONZ, pts: 86 },
						{ tid: 100_004, pts: 67 },
						88,
						"2026-02-04",
					),
				],
			},
			{
				...opts,
				// The Hornets' manager follows Duke; nobody has Gonzaga.
				memberSchools: async () => [{ tid: 0, sid: 1 }],
			},
		);
		const school = notifs.filter((n) => n.path?.startsWith("game_log/DUKE"));
		assert.strictEqual(school.length, 1, JSON.stringify(notifs));
		assert.strictEqual(
			school[0]!.title,
			"2/4/26 - No. 3 Duke (18-4) 82 @ North Carolina (15-7) 75",
		);
		assert.deepEqual(school[0]!.targetTids, [0]);
		assert.strictEqual(
			school[0]!.path,
			`game_log/DUKE_${DUKE}/2026/${collegeGid(1)}`,
		);
		assert.ok(
			school[0]!.body.includes(`DUKE ${DUKE} Star: 24 PTS, 9 REB, 3 AST`),
			school[0]!.body,
		);
		assert.ok(school[0]!.body.includes(`UNC ${UNC} Star`), school[0]!.body);
		// Gonzaga's game is nobody's here.
		assert.ok(
			!notifs.some((n) => `${n.title} ${n.body}`.includes("Gonzaga")),
			JSON.stringify(notifs),
		);
	});

	test("two mates with one school both get it; a week reads as the school's record", async () => {
		const notifs = await buildNotifications(
			"playMenu.week",
			{
				changes: [
					collegeGamePut(
						collegeGid(1),
						{ tid: DUKE, pts: 92 },
						{ tid: UNC, pts: 70 },
						86,
					),
					collegeGamePut(
						collegeGid(2),
						{ tid: GONZ, pts: 86 },
						{ tid: DUKE, pts: 67 },
						88,
					),
				],
			},
			{
				...opts,
				memberSchools: async () => [
					{ tid: 0, sid: 1 },
					{ tid: 1, sid: 1 },
				],
			},
		);
		const school = notifs.find((n) => n.path === `game_log/DUKE_${DUKE}/2026`);
		assert.ok(school, JSON.stringify(notifs));
		assert.strictEqual(
			school!.title,
			"Days 86–88 - Duke went 1-1 this week (now 18-4)",
		);
		assert.deepEqual(school!.targetTids, [0, 1]);
		assert.ok(school!.body.includes("W vs UNC 92-70"), school!.body);
		assert.ok(school!.body.includes("L @ GONZ 67-86"), school!.body);
	});

	test("no one's school played: nothing college goes out", async () => {
		const notifs = await buildNotifications(
			"playMenu.day",
			{
				changes: [
					gamePut(20, { tid: 0, pts: 120 }, { tid: 2, pts: 114 }),
					collegeGamePut(
						collegeGid(1),
						{ tid: GONZ, pts: 92 },
						{ tid: UNC, pts: 70 },
						88,
					),
				],
			},
			{ ...opts, memberSchools: async () => [{ tid: 0, sid: 1 }] },
		);
		assert.strictEqual(notifs.length, 2, JSON.stringify(notifs));
		assert.ok(notifs.every((n) => !n.path?.includes("_1000")));
	});

	test("a school's signing is college news, not a pro Signing push", async () => {
		const notifs = await buildNotifications(
			"collegeRecruiting.offer",
			{
				changes: [
					{
						store: "events",
						id: 9,
						type: "put",
						value: {
							eid: 9,
							type: "freeAgent",
							pids: [5],
							tids: [DUKE],
							season: 2026,
						},
					},
					{
						store: "players",
						id: 5,
						type: "put",
						value: {
							pid: 5,
							tid: DUKE,
							firstName: "Fresh",
							lastName: "Man",
							contract: { amount: 750, exp: 2027 },
							ratings: [{ ovr: 50, pot: 70, pos: "G", season: 2026 }],
						},
					},
				],
			},
			opts,
		);
		assert.deepEqual(notifs, []);
	});
});
