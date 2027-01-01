import { placeCollegePlayer } from "./players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
	putSchoolSeason,
	putTestSchools,
	schoolSeasonOf,
} from "../../../test/college/schoolSeasons.ts";
import {
	COLLEGE_GID_MIN,
	sidOfTid,
	schoolTid,
} from "../../../common/college.ts";
import { afterEach, assert, test, vi } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import type {
	LegacySchoolSeason,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { getGameSim, player } from "../index.ts";
import { playedAhead, sendAhead, setCollegeSimStarter } from "./helper.ts";
import { simCollegeGames, withCollegeRules } from "./sim.ts";
import { serveCollegeSim } from "./simGame.ts";
import { collegeReelPicks } from "./recapReels.ts";
import { noteLanded } from "../sync/v2/noteLanded.ts";

// College games sent to the second worker come back and are saved as if
// played here, and a game whose school has played since it was sent is
// played again here (it went off with that day's injuries).

const SIDS = [0, 1, 2, 3];

const setUp = async () => {
	resetG();
	const season = g.get("season");
	const players = [];
	let pid = 0;
	for (const sid of SIDS) {
		for (let i = 0; i < 13; i++) {
			const p: any = player.generate(PLAYER.COLLEGE, 19, season + 2, false, 0, {
				firstName: "A",
				lastName: `B${pid}`,
			} as any);
			await player.develop(p, 0);
			p.pid = pid;
			pid += 1;
			p.school = { sid, year0: season };
			placeCollegePlayer(p, season);
			players.push(p);
		}
	}
	await resetCache({ players });
	for (const sid of SIDS) {
		const ss: LegacySchoolSeason = {
			rid: legacyRid(season, sid),
			sid,
			season,
			cid: 0,
			gp: 0,
			won: 0,
			lost: 0,
			wonConf: 0,
			lostConf: 0,
			wonHome: 0,
			lostHome: 0,
			wonAway: 0,
			lostAway: 0,
			pts: 0,
			oppPts: 0,
			streak: 0,
			prestige: 50,
			tourneyRoundsWon: -1,
			confTourneyRoundsWon: 0,
		};
		await putLegacySchoolSeason(ss);
	}
	await putTestSchools(SIDS);
};

// A second worker in this one, on a real channel.
let served = 0;
const startHere = () => {
	served = 0;
	setCollegeSimStarter(async (port) => {
		const counting = new MessageChannel();
		serveCollegeSim(counting.port2, getGameSim(true) as any, withCollegeRules);
		counting.port1.onmessage = (event) => {
			served += event.data.played?.length ?? 0;
			port.postMessage(event.data);
		};
		port.onmessage = (event) => counting.port1.postMessage(event.data);
	});
};

afterEach(() => {
	setCollegeSimStarter(undefined);
});

const schoolSeasons = async () =>
	new Map(
		(await idb.cache.teamSeasons.getAllSchools()).map((ss) => [
			sidOfTid(ss.tid),
			ss as unknown as SchoolSeason,
		]),
	);

test("games played on the second worker are saved like any other", async () => {
	await setUp();
	startHere();
	const games = [
		{
			gid: 1,
			day: 1,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "reg" as const,
		},
		{
			gid: 2,
			day: 1,
			homeTid: schoolTid(2),
			awayTid: schoolTid(3),
			kind: "conf" as const,
		},
	];
	await sendAhead(games, 0);
	await simCollegeGames(games);
	assert.strictEqual(served, 2);

	for (const gid of [1, 2]) {
		const game = await idb.cache.games.get(gid);
		assert.isDefined(game);
		const [home, away] = game!.teams;
		for (const t of [home!, away!]) {
			assert.isAtLeast(t.players!.length, 5);
			assert.strictEqual(
				t.players!.reduce((sum: number, p: any) => sum + p.pts, 0),
				t.pts,
			);
		}
		assert.isAbove(home!.pts + away!.pts, 60);
	}
	for (const ss of (await schoolSeasons()).values()) {
		assert.strictEqual(ss.won + ss.lost, 1);
	}
});

test("a game sent before its school played again is played here", async () => {
	await setUp();
	startHere();
	const later = [
		{
			gid: 3,
			day: 2,
			homeTid: schoolTid(0),
			awayTid: schoolTid(2),
			kind: "reg" as const,
		},
		{
			gid: 4,
			day: 2,
			homeTid: schoolTid(1),
			awayTid: schoolTid(3),
			kind: "reg" as const,
		},
	];
	await sendAhead(later, 0);
	// School 0 plays a game that was never sent first.
	const ss0 = (await schoolSeasonOf(0, g.get("season")))!;
	ss0.won += 1;
	await putSchoolSeason(ss0);

	const ahead = await playedAhead(later, await schoolSeasons());
	assert.deepEqual([...ahead.keys()], [4]);
});

test("a game sent before a league mate changed a school's lineup is played here", async () => {
	await setUp();
	startHere();
	const later = [
		[3, 0, 2],
		[4, 1, 3],
	].map(([gid, home, away]) => ({
		gid: gid!,
		day: 2,
		homeTid: schoolTid(home!),
		awayTid: schoolTid(away!),
		kind: "reg" as const,
	}));
	await sendAhead(later, 0);
	const lands = async (action: string, sid: number) => {
		const [p] = await idb.cache.players.indexGetAll(
			"playersByTid",
			schoolTid(sid),
		);
		noteLanded({
			action,
			changeset: {
				changes: [{ store: "players", id: p!.pid, type: "put", value: p }],
			},
		});
	};
	// (A day simmed elsewhere says it by the games played.)
	await lands("playMenu.day", 1);
	await lands("main.updatePlayingTime", 0);
	const ahead = await playedAhead(later, await schoolSeasons());
	assert.deepEqual([...ahead.keys()], [4]);
});

test("each school goes off once a send; a page that can't start one plays here", async () => {
	await setUp();
	startHere();
	await sendAhead(
		[
			{
				gid: 5,
				day: 3,
				homeTid: schoolTid(0),
				awayTid: schoolTid(1),
				kind: "reg" as const,
			},
			{
				gid: 6,
				day: 4,
				homeTid: schoolTid(1),
				awayTid: schoolTid(2),
				kind: "reg" as const,
			},
		],
		0,
	);
	const ahead = await playedAhead(
		[
			{
				gid: 5,
				day: 3,
				homeTid: schoolTid(0),
				awayTid: schoolTid(1),
				kind: "reg" as const,
			},
			{
				gid: 6,
				day: 4,
				homeTid: schoolTid(1),
				awayTid: schoolTid(2),
				kind: "reg" as const,
			},
		],
		await schoolSeasons(),
	);
	assert.deepEqual([...ahead.keys()], [5]);

	setCollegeSimStarter(async () => {
		throw new Error("no Worker here");
	});
	const games = [
		{
			gid: 7,
			day: 5,
			homeTid: schoolTid(2),
			awayTid: schoolTid(3),
			kind: "reg" as const,
		},
	];
	await sendAhead(games, 0);
	await simCollegeGames(games);
	assert.isDefined(await idb.cache.games.get(7));
});

// A game for the night's recap video (recapReels.ts) goes off with every
// play kept and is saved from what comes back, its reel cut - not played
// again here.
test("a recap video's game played on the second worker keeps its plays", async () => {
	await setUp();
	startHere();
	g.setWithoutSavingToDB("collegeUserSids", [0]);
	const games = [
		{
			gid: COLLEGE_GID_MIN + 1,
			day: 1,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "reg" as const,
		},
		{
			gid: COLLEGE_GID_MIN + 2,
			day: 1,
			homeTid: schoolTid(2),
			awayTid: schoolTid(3),
			kind: "conf" as const,
		},
	];
	const picks = collegeReelPicks(games);
	assert.deepEqual([...picks], [COLLEGE_GID_MIN + 1]);
	await sendAhead(games, 0);
	await simCollegeGames(games, undefined, picks);
	// Both played there, none again here.
	assert.strictEqual(served, 2);
	const rows = await idb.cache.recapReels.getAll();
	assert.deepEqual(
		rows.map((row) => row.gid),
		[COLLEGE_GID_MIN + 1],
	);
	assert.isAbove(rows[0]!.reel.plays.length, 0);
});

// One that can't play its games (here, a sim that throws) says so: they're
// played here at once, not after the wait for a reply, and that page doesn't
// start another.
test("a second worker that fails is done with at once", async () => {
	await setUp();
	let started = 0;
	setCollegeSimStarter(async (port) => {
		started += 1;
		serveCollegeSim(
			port,
			class {
				run(): never {
					throw new Error("broken sim");
				}
			},
		);
	});
	const errors = vi.spyOn(console, "error").mockImplementation(() => {});
	const games = [
		{
			gid: 8,
			day: 6,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "reg" as const,
		},
	];
	await sendAhead(games, 0);
	const t0 = performance.now();
	await simCollegeGames(games);
	assert.isBelow(performance.now() - t0, 5000);
	assert.isDefined(await idb.cache.games.get(8));
	assert.strictEqual(errors.mock.calls.length, 1);
	assert.include(String(errors.mock.calls[0]![1]), "broken sim");
	errors.mockRestore();

	await sendAhead(
		[
			{
				gid: 9,
				day: 7,
				homeTid: schoolTid(2),
				awayTid: schoolTid(3),
				kind: "reg" as const,
			},
		],
		0,
	);
	assert.strictEqual(started, 1);
});

// One that never comes up (its file didn't load) is waited on the once.
test("a second worker that never comes up isn't started again", async () => {
	await setUp();
	let started = 0;
	setCollegeSimStarter(async () => {
		started += 1;
	});
	const games = [
		{
			gid: 10,
			day: 8,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "reg" as const,
		},
	];
	await sendAhead(games, 0);
	vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
	try {
		const ahead = playedAhead(games, await schoolSeasons());
		await vi.advanceTimersByTimeAsync(10_000);
		assert.strictEqual((await ahead).size, 0);
	} finally {
		vi.useRealTimers();
	}
	await sendAhead(
		[
			{
				gid: 11,
				day: 9,
				homeTid: schoolTid(2),
				awayTid: schoolTid(3),
				kind: "reg" as const,
			},
		],
		0,
	);
	assert.strictEqual(started, 1);
});
