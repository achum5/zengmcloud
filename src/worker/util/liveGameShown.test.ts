import { assert, describe, test } from "vitest";
import {
	beforeSeasonEnd,
	buildLiveShown,
	playoffPlaceOf,
	schoolRowGoingIn,
} from "./liveGameShown.ts";
import { PLAYER } from "../../common/constants.ts";
import type { CollegePlayoffSeries } from "../../common/collegePlayoffSeries.ts";
import type { Game } from "../../common/types.ts";

const SEASON = 2025;

const box = (pid: number, stats: Record<string, unknown> = {}) => ({
	pid,
	name: `P${pid}`,
	pos: "G",
	skills: [],
	injury: { type: "Healthy", gamesRemaining: 0 },
	jerseyNumber: "1",
	gp: 1,
	gs: 1,
	min: 30,
	fg: 5,
	fga: 10,
	tp: 1,
	tpa: 3,
	ft: 2,
	fta: 2,
	orb: 1,
	drb: 4,
	ast: 3,
	tov: 2,
	stl: 1,
	blk: 0,
	ba: 0,
	pf: 2,
	pts: 13,
	pm: 4,
	...stats,
});

const team = (
	tid: number,
	pts: number,
	players: ReturnType<typeof box>[],
	extra: Record<string, unknown> = {},
) => ({
	tid,
	pts,
	min: 240,
	fg: 40,
	fga: 85,
	tp: 10,
	tpa: 30,
	ft: 10,
	fta: 12,
	orb: 10,
	drb: 30,
	ast: 22,
	tov: 12,
	stl: 7,
	blk: 4,
	pf: 18,
	dd: 0,
	td: 0,
	qd: 0,
	fxf: 0,
	players,
	...extra,
});

const game = (
	gid: number,
	day: number,
	home: ReturnType<typeof team>,
	away: ReturnType<typeof team>,
	extra: Partial<Game> = {},
) =>
	({
		gid,
		day,
		season: SEASON,
		overtimes: 0,
		att: 18000,
		teams: [home, away],
		won: {},
		lost: {},
		...extra,
	}) as unknown as Game;

// CLE (0) at home to SAC (1): CLE wins 110-100. Player 5 (CLE) scores 40 and
// hurts his ankle.
const liveGame = game(
	100,
	20,
	team(0, 110, [
		box(5, {
			pts: 40,
			injury: {
				type: "Sprained Ankle",
				gamesRemaining: 4,
				newThisGame: true,
			},
		}),
		box(6),
	]),
	team(1, 100, [box(7, { gp: 0, min: 0 })]),
);

// Earlier games, already shown.
const earlier = [
	game(90, 18, team(0, 99, [box(5, { pts: 31 })]), team(2, 101, [])),
	game(91, 19, team(3, 90, []), team(0, 95, [box(5, { pts: 22 })])),
];

const shown = (
	games: Game[] = [liveGame],
	seasonGames = [...earlier, liveGame],
	lastCountedDay?: number,
) =>
	buildLiveShown({
		games,
		lastCountedDay,
		season: SEASON,
		otlSetting: false,
		divByTid: new Map([
			[0, 0],
			[1, 1],
			[2, 0],
			[3, 1],
		]),
		confByTid: new Map([
			[0, 0],
			[1, 0],
			[2, 0],
			[3, 0],
		]),
		seasonGames: () => seasonGames,
		playoffSeries: undefined,
	});

const teamSeason = (tid: number, extra: Record<string, unknown> = {}) => ({
	tid,
	season: SEASON,
	won: 15,
	lost: 6,
	tied: 0,
	otl: 0,
	wonHome: 8,
	lostHome: 2,
	tiedHome: 0,
	otlHome: 0,
	wonAway: 7,
	lostAway: 4,
	tiedAway: 0,
	otlAway: 0,
	wonDiv: 3,
	lostDiv: 1,
	tiedDiv: 0,
	otlDiv: 0,
	wonConf: 10,
	lostConf: 3,
	tiedConf: 0,
	otlConf: 0,
	gpHome: 10,
	att: 180000,
	streak: 1,
	lastTen: [1, 1, 0],
	playoffRoundsWon: -1,
	...extra,
});

describe("teamSeason", () => {
	test("the record as it stood going in", () => {
		const out = shown().teamSeason(teamSeason(0)) as any;
		assert.strictEqual(out.won, 14);
		assert.strictEqual(out.lost, 6);
		assert.strictEqual(out.wonHome, 7);
		assert.strictEqual(out.wonAway, 7);
		assert.strictEqual(out.wonConf, 9);
		// Not a division game.
		assert.strictEqual(out.wonDiv, 3);
		assert.strictEqual(out.gpHome, 9);
		assert.strictEqual(out.att, 162000);
	});

	test("the loser's too, away", () => {
		const out = shown().teamSeason(teamSeason(1)) as any;
		assert.strictEqual(out.won, 15);
		assert.strictEqual(out.lost, 5);
		assert.strictEqual(out.lostAway, 3);
		assert.strictEqual(out.lostHome, 2);
		assert.strictEqual(out.gpHome, 10);
	});

	test("streak and last ten from the games before it", () => {
		const out = shown().teamSeason(teamSeason(0)) as any;
		// Lost on day 18, won on day 19; day 20 is the live game.
		assert.strictEqual(out.streak, 1);
		assert.deepStrictEqual(out.lastTen, [1, 0]);
	});

	test("other teams and seasons are the very same row", () => {
		const s = shown();
		const other = teamSeason(2);
		assert.strictEqual(s.teamSeason(other), other);
		const past = teamSeason(0, { season: SEASON - 1 });
		assert.strictEqual(s.teamSeason(past), past);
	});

	test("never touches the stored row", () => {
		const row = teamSeason(0);
		shown().teamSeason(row);
		assert.strictEqual(row.won, 15);
		assert.deepStrictEqual(row.lastTen, [1, 1, 0]);
	});
});

describe("teamStats", () => {
	test("the game's own and opponent totals out", () => {
		const row = {
			tid: 0,
			season: SEASON,
			playoffs: false,
			gp: 21,
			min: 5040,
			pts: 2300,
			oppPts: 2150,
			fg: 840,
			oppFg: 800,
		};
		const out = shown().teamStats(row) as any;
		assert.strictEqual(out.gp, 20);
		assert.strictEqual(out.min, 4800);
		assert.strictEqual(out.pts, 2190);
		assert.strictEqual(out.oppPts, 2050);
		assert.strictEqual(out.fg, 800);
		assert.strictEqual(out.oppFg, 760);
		assert.strictEqual(row.gp, 21);
	});

	test("the playoff row is left alone for a regular season game", () => {
		const row = { tid: 0, season: SEASON, playoffs: true, gp: 3, pts: 300 };
		assert.strictEqual(shown().teamStats(row), row);
	});
});

const player = (extra: Record<string, unknown> = {}) => ({
	pid: 5,
	tid: 0,
	injury: { type: "Sprained Ankle", gamesRemaining: 4 },
	injuries: [
		{ season: SEASON - 1, games: 3, type: "Bruised Knee" },
		{ season: SEASON, games: 4, type: "Sprained Ankle" },
	],
	ratings: [{ season: SEASON, ovr: 60 }],
	stats: [
		{ pid: 5, season: SEASON - 1, tid: 0, playoffs: false, gp: 70, pts: 900 },
		{
			pid: 5,
			season: SEASON,
			tid: 0,
			playoffs: false,
			gp: 21,
			gs: 21,
			min: 630,
			pts: 400,
			fg: 150,
			ptsMax: [40, 100],
			fgMax: [5, 90],
		},
	],
	...extra,
});

describe("player", () => {
	test("his line as it stood going in", () => {
		const p = player();
		const out = shown().player(p as any) as any;
		const row = out.stats[1];
		assert.strictEqual(row.gp, 20);
		assert.strictEqual(row.gs, 20);
		assert.strictEqual(row.min, 600);
		assert.strictEqual(row.pts, 360);
		assert.strictEqual(row.fg, 145);
		// Last season untouched.
		assert.strictEqual(out.stats[0], p.stats[0]);
		// The stored player untouched.
		assert.strictEqual(p.stats[1]!.gp, 21);
	});

	test("a season high set in it goes back to the best of the rest", () => {
		const out = shown().player(player() as any) as any;
		assert.deepStrictEqual(out.stats[1].ptsMax, [31, 90]);
		// Set in another game: kept.
		assert.deepStrictEqual(out.stats[1].fgMax, [5, 90]);
	});

	test("not hurt yet", () => {
		const out = shown().player(player() as any) as any;
		assert.deepStrictEqual(out.injury, { type: "Healthy", gamesRemaining: 0 });
		assert.strictEqual(out.injuries.length, 1);
		assert.strictEqual(out.injuries[0].type, "Bruised Knee");
	});

	test("still playing through what he had at tip-off", () => {
		const g = structuredClone(liveGame) as any;
		g.teams[0].players[0].injuryAtStart = {
			type: "Sore Back",
			gamesRemaining: 2,
		};
		const out = shown([g]).player(player() as any) as any;
		assert.deepStrictEqual(out.injury, {
			type: "Sore Back",
			gamesRemaining: 2,
		});
	});

	// Held out of a playoff game on 16 days (his team's setting 14): the night
	// is counted down as it's played, through two dates with no games to the
	// next night, so he's stored at 13 while the game is still on.
	const heldOut = () =>
		game(
			300,
			95,
			team(0, 110, [
				box(8, {
					gp: 0,
					min: 0,
					injury: {
						type: "Sore Foot",
						gamesRemaining: 7,
						daysRemaining: 16,
						gamesOut: { n: 6 },
					},
				}),
			]),
			team(1, 100, []),
			{ playoffs: true },
		);
	const kp = (injury: Record<string, unknown>) => ({
		pid: 8,
		tid: 0,
		injury,
		injuries: [{ season: SEASON, games: 9, type: "Sore Foot" }],
		ratings: [{ season: SEASON, ovr: 60 }],
		stats: [{ pid: 8, season: SEASON, tid: 0, playoffs: true, gp: 3 }],
	});

	test("an injury he had going in: the days it had at tip-off", () => {
		const live = heldOut();
		const out = shown([live], [live]).player(
			kp({
				type: "Sore Foot",
				gamesRemaining: 6,
				daysRemaining: 13,
				gamesOut: { n: 5 },
				score: 3,
			}) as any,
		) as any;
		assert.deepStrictEqual(out.injury, {
			type: "Sore Foot",
			gamesRemaining: 7,
			daysRemaining: 16,
			gamesOut: { n: 6 },
			score: 3,
		});
		// Healed by the countdown: still hurt till it's over.
		const healed = shown([live], [live]).player(
			kp({ type: "Healthy", gamesRemaining: 0 }) as any,
		) as any;
		assert.strictEqual(healed.injury.daysRemaining, 16);
	});

	test("a day played since: his injury as stored", () => {
		const live = heldOut();
		const later = game(301, 96, team(2, 90, []), team(3, 95, []), {
			playoffs: true,
		});
		const stored = {
			type: "Sore Foot",
			gamesRemaining: 6,
			daysRemaining: 12,
		};
		const out = shown([live], [live, later]).player(kp(stored) as any) as any;
		assert.deepStrictEqual(out.injury, stored);
	});

	test("the next day under way, but not over: what he had at tip-off", () => {
		const live = heldOut();
		const later = game(301, 96, team(2, 90, []), team(3, 95, []), {
			playoffs: true,
		});
		const stored = {
			type: "Sore Foot",
			gamesRemaining: 6,
			daysRemaining: 13,
		};
		const injury = (lastCountedDay: number) =>
			(
				shown([live], [live, later], lastCountedDay).player(
					kp(stored) as any,
				) as any
			).injury;
		assert.strictEqual(injury(95).daysRemaining, 16);
		// Over: counted down twice since.
		assert.deepStrictEqual(injury(96), stored);
	});

	test("hurt again playing through: the days he had going in", () => {
		const g = structuredClone(liveGame) as any;
		g.teams[0].players[0].injuryAtStart = {
			type: "Sore Back",
			gamesRemaining: 2,
			daysRemaining: 5,
		};
		const out = shown([g]).player(player() as any) as any;
		assert.deepStrictEqual(out.injury, {
			type: "Sore Back",
			gamesRemaining: 2,
			daysRemaining: 5,
		});
	});

	test("the ratings the injury cost him come back", () => {
		const p = player({
			ratings: [
				{ season: SEASON, ovr: 60 },
				{ season: SEASON, ovr: 55, injuryIndex: 1 },
			],
		});
		const out = shown().player(p as any) as any;
		assert.strictEqual(out.ratings.length, 1);
		assert.strictEqual(out.ratings[0].ovr, 60);
	});

	test("someone who sat out, or wasn't in it, is the same player", () => {
		const s = shown();
		const dnp = {
			pid: 7,
			injury: { type: "Healthy", gamesRemaining: 0 },
			stats: [{ season: SEASON, tid: 1, playoffs: false, gp: 10, pts: 50 }],
		};
		assert.strictEqual((s.player(dnp as any) as any).stats[0].gp, 10);
		const elsewhere = { ...dnp, pid: 99 };
		assert.strictEqual(s.player(elsewhere as any), elsewhere);
	});

	test("minutes available: out for whoever was healthy, played or not", () => {
		const s = shown();
		// Sat out healthy: SAC's 240 minutes / 5.
		const dnp = {
			pid: 7,
			injury: { type: "Healthy", gamesRemaining: 0 },
			stats: [
				{ season: SEASON, tid: 1, playoffs: false, gp: 10, minAvailable: 500 },
			],
		};
		assert.strictEqual(
			(s.player(dnp as any) as any).stats[0].minAvailable,
			452,
		);
		// Hurt in it: never counted.
		const hurt = player({
			stats: [
				{ season: SEASON, tid: 0, playoffs: false, gp: 21, minAvailable: 500 },
			],
		});
		assert.strictEqual(
			(s.player(hurt as any) as any).stats[0].minAvailable,
			500,
		);
		// Played healthy.
		const healthy = { ...dnp, pid: 6, stats: [{ ...dnp.stats[0], tid: 0 }] };
		assert.strictEqual(
			(s.player(healthy as any) as any).stats[0].minAvailable,
			452,
		);
	});

	test("his first playoff game's row didn't exist going in", () => {
		const playoffGame = game(
			200,
			90,
			team(0, 110, [box(5)]),
			team(1, 100, []),
			{ playoffs: true },
		);
		const p = player({
			stats: [
				...player().stats,
				{ season: SEASON, tid: 0, playoffs: true, gp: 1, pts: 13 },
			],
		});
		const out = shown([playoffGame], [playoffGame]).player(p as any) as any;
		assert.strictEqual(out.stats.length, 2);
		assert.isFalse(out.stats.some((row: any) => row.playoffs));
	});
});

describe("headToHead", () => {
	test("the game out of the pair's record", () => {
		const row = {
			season: SEASON,
			regularSeason: {
				0: {
					1: {
						won: 2,
						lost: 0,
						tied: 0,
						otl: 0,
						otw: 0,
						pts: 220,
						oppPts: 200,
					},
				},
			},
			playoffs: {},
		};
		const out = shown().headToHead(row as any) as any;
		assert.strictEqual(out.regularSeason[0][1].won, 1);
		assert.strictEqual(out.regularSeason[0][1].pts, 110);
		assert.strictEqual(row.regularSeason[0][1].won, 2);
	});

	test("their first meeting: no record yet", () => {
		const row = {
			season: SEASON,
			regularSeason: {
				0: {
					1: {
						won: 1,
						lost: 0,
						tied: 0,
						otl: 0,
						otw: 0,
						pts: 110,
						oppPts: 100,
					},
				},
			},
			playoffs: {},
		};
		const out = shown().headToHead(row as any) as any;
		assert.deepEqual(out.regularSeason, {});
	});

	test("more hidden games of a pair than its stored record holds", () => {
		const record = (won: number) => ({
			won,
			lost: 0,
			tied: 0,
			otl: 0,
			otw: 0,
			pts: 110 * won,
			oppPts: 100 * won,
		});
		const again = game(101, 21, team(0, 110, []), team(1, 100, []));
		// The pair's record holds one game (the stored row is behind); 0 also
		// has a record against 2, which stays.
		const row = {
			season: SEASON,
			regularSeason: { 0: { 1: record(1), 2: record(1) } },
			playoffs: {},
		};
		const out = shown([liveGame, again]).headToHead(row as any) as any;
		assert.deepEqual(out.regularSeason, { 0: { 2: record(1) } });

		// And with nothing else left in the team's record.
		const alone = { ...row, regularSeason: { 0: { 1: record(1) } } };
		const out2 = shown([liveGame, again]).headToHead(alone as any) as any;
		assert.deepEqual(out2.regularSeason, {});
	});
});

describe("events", () => {
	test("his injury story and the game's own story go; the rest stay", () => {
		const events = [
			{
				eid: 1,
				type: "injured",
				season: SEASON,
				pids: [5],
				text: "was injured! (Sprained Ankle, out for 9 days)",
			},
			{
				eid: 2,
				type: "injured",
				season: SEASON,
				pids: [5],
				text: "was injured! (Sprained Ankle, out for 4 days)",
			},
			{
				eid: 3,
				type: "playerFeat",
				season: SEASON,
				pids: [5],
				text: '<a href="/l/1/game_log/CLE/2025/100">40 points</a>',
			},
			{ eid: 4, type: "trade", season: SEASON, pids: [6], text: "traded" },
		];
		const out = shown().events(events);
		assert.deepStrictEqual(
			out.map((event) => event.eid),
			[1, 4],
		);
	});
});

describe("playoffPlaceOf", () => {
	test("a series round, or a play-in game", () => {
		const playoffSeries = {
			series: [
				[{ home: { tid: 0, won: 1 }, away: { tid: 1, won: 0 }, gids: [5] }],
				[{ home: { tid: 0, won: 0 }, away: { tid: 2, won: 0 }, gids: [9] }],
			],
			playIns: [[]],
		} as any;
		assert.strictEqual(playoffPlaceOf(9, playoffSeries), 1);
		assert.strictEqual(playoffPlaceOf(3, playoffSeries), "playIn");
		assert.isUndefined(playoffPlaceOf(3, { ...playoffSeries, playIns: [] }));
	});

	test("a series won in it isn't won yet", () => {
		const finalGame = game(300, 100, team(0, 110, []), team(1, 100, []), {
			playoffs: true,
		});
		const s = buildLiveShown({
			games: [finalGame],
			season: SEASON,
			otlSetting: false,
			divByTid: new Map(),
			confByTid: new Map(),
			seasonGames: () => [finalGame],
			playoffSeries: {
				series: [
					[
						{
							home: { tid: 0, won: 4 } as any,
							away: { tid: 1, won: 2 } as any,
							gids: [300],
						},
					],
				],
			},
		});
		const out = s.teamSeason(teamSeason(0, { playoffRoundsWon: 1 })) as any;
		assert.strictEqual(out.playoffRoundsWon, 0);
		// And the regular season record is not touched by a playoff game.
		assert.strictEqual(out.won, 15);
	});
});

describe("beforeSeasonEnd", () => {
	test("none of the season's end awards, nor the Hall of Fame", () => {
		const p = {
			pid: 1,
			hof: 1,
			awards: [
				{ season: SEASON - 1, type: "Most Valuable Player" },
				{ season: SEASON, type: "All-Star" },
				{ season: SEASON, type: "Most Valuable Player" },
				{ season: SEASON, type: "Inducted into the Hall of Fame" },
			],
		};
		const out = beforeSeasonEnd(p, SEASON);
		assert.deepStrictEqual(out.awards, [
			{ season: SEASON - 1, type: "Most Valuable Player" },
			{ season: SEASON, type: "All-Star" },
		]);
		assert.strictEqual(out.hof, 0);
		// (A copy.)
		assert.strictEqual(p.awards.length, 4);
		assert.strictEqual(p.hof, 1);
	});

	test("retired at it: still with the team he finished with", () => {
		const p = {
			pid: 1,
			tid: PLAYER.RETIRED,
			retiredYear: SEASON,
			stats: [
				{ season: SEASON, tid: 3 },
				{ season: SEASON, tid: 5 },
			],
		};
		const out = beforeSeasonEnd(p, SEASON);
		assert.strictEqual(out.tid, 5);
		assert.strictEqual(out.retiredYear, Infinity);
		assert.strictEqual(p.tid, PLAYER.RETIRED);
	});

	test("nothing from the season's end: the same player", () => {
		const died = {
			pid: 1,
			tid: PLAYER.RETIRED,
			retiredYear: SEASON,
			diedYear: SEASON,
			stats: [{ season: SEASON, tid: 3 }],
			awards: [{ season: SEASON, type: "All-Star" }],
		};
		assert.strictEqual(beforeSeasonEnd(died, SEASON), died);
	});
});

// A college tournament's game goes in its schools' records, and what it moved
// on is in their season rows and its bracket.
describe("college tournaments", () => {
	const GID = 2025_00001;
	const [A, B, C, D] = [100000, 100001, 100002, 100003] as const;
	const side = (tid: number, won: number, pts?: number) => ({
		tid,
		cid: 0,
		seed: 1,
		won,
		pts,
	});
	const semifinal = game(GID, 130, team(A, 80, []), team(B, 70, []), {
		playoffs: true,
		neutralSite: true,
	});
	const final = game(GID + 2, 131, team(A, 80, []), team(C, 70, []), {
		playoffs: true,
		neutralSite: true,
	});
	const tourney = (
		kind: CollegePlayoffSeries["college"]["kind"] = "confTourney",
	) =>
		({
			season: 1,
			currentRound: 1,
			series: [
				[
					{ home: side(A, 1, 80), away: side(B, 0, 70), gids: [GID] },
					{ home: side(C, 1, 80), away: side(D, 0, 70), gids: [GID + 1] },
				],
				[{ home: side(A, 1, 80), away: side(C, 0, 70), gids: [GID + 2] }],
			],
			college: {
				season: SEASON,
				kind,
				name: "Tournament",
				cid: 0,
				champion: A,
				mvp: { pid: 1, name: "P1", tid: A },
				nights: [
					[130, 130],
					[131, 131],
				],
			},
		}) as unknown as CollegePlayoffSeries;
	const shownCollege = (hidden: Game, rows: CollegePlayoffSeries[]) =>
		buildLiveShown({
			games: [hidden],
			season: SEASON,
			otlSetting: false,
			divByTid: new Map(),
			confByTid: new Map([
				[A, 0],
				[B, 0],
				[C, 0],
			]),
			seasonGames: () => [semifinal, final],
			playoffSeries: undefined,
			collegeTourneys: rows,
		});

	test("the record without it, the conference and home records as they are", () => {
		const out = shownCollege(final, [tourney()]).teamSeason(
			teamSeason(A, { confTourneyRoundsWon: 2, confTourneyWon: true }),
		) as any;
		assert.strictEqual(out.won, 14);
		assert.strictEqual(out.wonConf, 10);
		assert.strictEqual(out.wonHome, 8);
		assert.deepStrictEqual(out.lastTen, [1]);
		assert.strictEqual(out.confTourneyRoundsWon, 1);
		assert.isUndefined(out.confTourneyWon);
	});

	test("the final not over: no champion, no MVP", () => {
		const row = tourney();
		const out = shownCollege(final, [row]).playoffSeries(row)!;
		assert.strictEqual(out.series[1]![0]!.home.won, 0);
		assert.isUndefined(out.college.champion);
		assert.isUndefined(out.college.mvp);
		assert.strictEqual(row.college.champion, A);
		assert.strictEqual(row.series[1]![0]!.home.won, 1);
	});

	test("a semifinal not over: the final not made", () => {
		const row = tourney();
		const out = shownCollege(semifinal, [row]).playoffSeries(row)!;
		assert.deepStrictEqual(out.series[1], []);
		assert.strictEqual(out.series[0]![1]!.home.won, 1);
		assert.strictEqual(out.currentRound, 0);
	});

	test("an opening game not over: its place in the round of 64 waits again", () => {
		const row = tourney("ncaa");
		row.series[1] = [
			{ home: side(D, 0), away: { ...side(A, 0), seed: 16 }, gids: [GID + 3] },
		];
		const out = shownCollege(semifinal, [row]).playoffSeries(row)!;
		assert.strictEqual(out.series[1]!.length, 1);
		assert.isTrue(out.series[1]![0]!.away!.pendingPlayIn);
		assert.strictEqual(out.series[1]![0]!.away!.seed, 16);
		assert.isUndefined(out.series[1]![0]!.gids);
	});

	test("a national tournament drawn up from it isn't there yet", () => {
		const row = tourney("ncaa");
		row.college.nights = [[148, 149]];
		row.series = [];
		assert.isUndefined(shownCollege(final, [row]).playoffSeries(row));
		const school = { seed: 1, playoffRoundsWon: 0, tourneyRegion: 2 };
		for (const undo of schoolRowGoingIn([final], [row])(D)) {
			undo(school);
		}
		assert.deepStrictEqual(school as any, { playoffRoundsWon: -1 });
	});
});
