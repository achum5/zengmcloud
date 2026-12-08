import { placeCollegePlayer } from "./players.ts";
import { SCHOOL_TID_OFFSET, schoolTid } from "../../../common/college.ts";
import {
	freshSchoolSeason,
	putSchoolSeason,
	putTestSchools,
	schoolSeasonOf,
} from "../../../test/college/schoolSeasons.ts";
import { schoolStatsNow } from "./read.ts";
import { assert, test, vi } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { player } from "../index.ts";
import { g } from "../../util/index.ts";
import { simCollegeGames } from "./sim.ts";
import {
	countDownCollegeInjuries,
	refreshCollegeInjuryDays,
} from "./injuryDays.ts";
import { collegeLineOf } from "./stats.ts";

// A college game's compact box score reads back to the same game: the
// players' points add up to the team's, and each line matches his season
// stat line.

test("college box scores read back to the game", async () => {
	resetG();
	const season = 2016;
	const players = [];
	let pid = 0;
	for (const sid of [0, 1, 2, 3]) {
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
	await putTestSchools([0, 1, 2, 3]);

	await simCollegeGames([
		{
			gid: 1,
			day: 1,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "reg",
		},
		{
			gid: 2,
			day: 1,
			homeTid: schoolTid(2),
			awayTid: schoolTid(3),
			kind: "conf",
		},
	]);

	for (const gid of [1, 2]) {
		const game = await idb.cache.games.get(gid);
		assert.isDefined(game);
		const [home, away] = game!.teams;
		for (const t of [home!, away!]) {
			const players = t.players!;
			assert.isAtLeast(players.length, 5);
			assert.strictEqual(
				players.reduce((sum: number, p: any) => sum + p.pts, 0),
				t.pts,
			);
			assert.strictEqual(
				players.reduce((sum: number, p: any) => sum + p.fga, 0),
				t.fga,
			);
			for (const p of players) {
				if (p.min > 0) {
					const row = collegeLineOf(
						(await idb.cache.players.get(p.pid))!,
						season,
					);
					assert.strictEqual(row!.pts, p.pts);
					assert.strictEqual(row?.gp, 1);
				}
			}
		}
		assert.strictEqual(game!.won.pts, Math.max(home!.pts, away!.pts));
		assert.isUndefined(await idb.cache.schedule.get(gid));
	}
});

test("each school's head-to-head records: regular season and postseason apart", async () => {
	resetG();
	const season = 2016;
	g.setWithoutSavingToDB("season", season);
	const players = [];
	let pid = 0;
	for (const sid of [0, 1]) {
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
	for (const sid of [0, 1]) {
		await putSchoolSeason(freshSchoolSeason(season, sid, 0, 50));
	}
	await putTestSchools([0, 1]);

	// (A night at a time, as the season plays them.)
	for (const game of [
		{
			gid: 1,
			day: 1,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "conf" as const,
		},
		{
			gid: 2,
			day: 2,
			homeTid: schoolTid(1),
			awayTid: schoolTid(0),
			kind: "reg" as const,
		},
		{
			gid: 3,
			day: 3,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "ncaa" as const,
		},
	]) {
		await simCollegeGames([game]);
	}

	const ss0 = (await schoolSeasonOf(0, season))!;
	const ss1 = (await schoolSeasonOf(1, season))!;
	// Head-to-head in the pros' headToHeads store, from the lower tid's side.
	const h2h = (await idb.cache.headToHeads.get(season))!;
	const regular = h2h.regularSeason[schoolTid(0)]![schoolTid(1)]!;
	assert.strictEqual(regular.won + regular.lost, 2);
	const post = h2h.playoffs[schoolTid(0)]![schoolTid(1)]!;
	assert.strictEqual(post.won + post.lost, 1);
	assert.strictEqual(post.result, post.won ? "won" : "lost");
	assert.strictEqual(ss0.won + ss0.lost, 3);
	assert.strictEqual(ss1.won + ss1.lost, 3);
	// Only the conference game in the conference record.
	assert.strictEqual(ss0.wonConf + ss0.lostConf, 1);
	// Its team stats rows, the postseason's apart, as a pro team's.
	const stats0 = await schoolStatsNow(0, season);
	assert.strictEqual(stats0.gp, 3);
	assert.strictEqual(stats0.pts, regular.pts + post.pts);
	// Advanced stats (BBGM's advStats) on both of a player's rows, the
	// regular season's too though his newest is the postseason's.
	const starter = (
		await idb.cache.players.indexGetAll("playersByTid", schoolTid(0))
	).find((p) => p.stats.filter((row) => (row.min ?? 0) > 10).length === 2)!;
	for (const row of starter.stats) {
		assert.isTrue(Number.isFinite(row.per) && row.per !== 0);
	}
});

test("a game on a neutral floor: played at its site, its crowd the box score's", async () => {
	resetG();
	const season = 2016;
	g.setWithoutSavingToDB("season", season);
	const players = [];
	let pid = 0;
	for (const sid of [0, 1, 2, 3]) {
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
	await putTestSchools([0, 1, 2, 3]);
	const site = {
		city: "Pittsburgh",
		state: "PA",
		seats: 19000,
		event: "National Tournament",
		crowd: { att: 17321, fans: [0.3, 0.2] as [number, number], energy: 0.8 },
	};
	await simCollegeGames([
		{
			gid: 1,
			day: 1,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "ncaa",
			neutralSite: true,
			site,
		},
		// (One scheduled before games had sites: given one now.)
		{
			gid: 2,
			day: 1,
			homeTid: schoolTid(2),
			awayTid: schoolTid(3),
			kind: "confTourney",
			neutralSite: true,
		},
	]);
	const placed = await idb.cache.games.get(1);
	assert.deepEqual(placed!.site, site);
	assert.strictEqual(placed!.att, 17321);
	const unplaced = await idb.cache.games.get(2);
	assert.isString(unplaced!.site?.city);
	assert.isAbove(unplaced!.att, 0);
	assert.strictEqual(unplaced!.att, unplaced!.site!.crowd!.att);
	// A game on a neutral floor is neither school's home or road game.
	for (const sid of [0, 1, 2, 3]) {
		const ss = (await schoolSeasonOf(sid, season))!;
		assert.strictEqual(ss.won + ss.lost, 1);
		assert.strictEqual(ss.wonHome + ss.lostHome + ss.wonAway + ss.lostAway, 0);
	}
});

const schoolsWithPlayers = async (sids: number[], season: number) => {
	const players = [];
	let pid = 0;
	for (const sid of sids) {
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
	await putTestSchools(sids, season);
	return players;
};

// College results are saved by BBGM's writers (game/resultsLeague.ts): an
// injury goes in the player's injury history as a pro's does, a long one
// can cost him athleticism (a ratings row of its own), and none of it goes
// in the news log (Alex 12-08).
test("a college injury is saved as a pro's, without news", async () => {
	resetG();
	const season = 2016;
	g.setWithoutSavingToDB("season", season);
	await schoolsWithPlayers([0, 1], season);
	// (Injuries every few minutes, each one long enough to cost ratings.)
	g.setWithoutSavingToDB("injuryRate", 0.002);
	const injury = vi
		.spyOn(player, "injury")
		.mockImplementation(() => ({ type: "Torn ACL", gamesRemaining: 100 }));
	try {
		await simCollegeGames([
			{
				gid: 1,
				day: 1,
				homeTid: schoolTid(0),
				awayTid: schoolTid(1),
				kind: "reg",
			},
		]);
	} finally {
		injury.mockRestore();
	}

	const hurt = (
		await idb.cache.players.indexGetAll("playersByTid", [
			SCHOOL_TID_OFFSET,
			Infinity,
		])
	).filter((p) => p.injuries.length > 0);
	assert.isAbove(hurt.length, 0);
	const box = (await idb.cache.games.get(1))!;
	for (const p of hurt) {
		const entry = p.injuries.at(-1)!;
		assert.strictEqual(entry.season, season);
		assert.strictEqual(entry.type, "Torn ACL");
		assert.strictEqual(entry.games, 100);
		// Counted down at the end of the pro day (injuryDays.ts), not by the
		// game; shown in days, as they'll read after that day's countdown.
		assert.strictEqual(p.injury.gamesRemaining, 100);
		assert.strictEqual(p.injury.daysRemaining, 99);
		assert.strictEqual(entry.days, 99);
		// 100 games: athleticism lost for sure (writePlayerStats).
		const row = p.ratings.at(-1)!;
		assert.strictEqual(row.injuryIndex, p.injuries.length - 1);
		assert.isNumber(entry.ovrDrop);
		const athleticism = (r: any) => r.spd + r.jmp + r.endu;
		assert.isBelow(athleticism(row), athleticism(p.ratings.at(-2)));
		// The box score shows it as a pro's.
		const line = box.teams
			.flatMap((t) => t.players)
			.find((line) => line.pid === p.pid);
		assert.isTrue(line.injury.newThisGame);
		assert.strictEqual(line.injury.type, "Torn ACL");
	}
	const events = await idb.cache.events.getAll();
	assert.isFalse(events.some((event) => event.type === "injured"));
});

test("college injuries count down by days, as pros' do, games or not", async () => {
	resetG();
	const season = 2016;
	g.setWithoutSavingToDB("season", season);
	g.setWithoutSavingToDB("injuryRate", 0);
	const players = await schoolsWithPlayers([0, 1, 2, 3], season);
	const [nearlyBack, out, offTonight] = [
		players[0]!,
		players[1]!,
		players[26]!,
	];
	for (const [p, gamesRemaining] of [
		[nearlyBack, 1],
		[out, 6],
		[offTonight, 6],
	] as const) {
		const cached = (await idb.cache.players.get(p.pid))!;
		cached.injury = { type: "Sprained Ankle", gamesRemaining };
		await idb.cache.players.put(cached);
	}
	await simCollegeGames([
		{
			gid: 1,
			day: 1,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "reg",
		},
	]);
	// The night's games don't count them down...
	assert.strictEqual(
		(await idb.cache.players.get(out.pid))!.injury.gamesRemaining,
		6,
	);
	// ...the day's end does, for everyone: a classic day, then two (a
	// calendar night can come to more).
	await countDownCollegeInjuries(1);
	assert.deepEqual((await idb.cache.players.get(nearlyBack.pid))!.injury, {
		type: "Healthy",
		gamesRemaining: 0,
	});
	assert.strictEqual(
		(await idb.cache.players.get(out.pid))!.injury.gamesRemaining,
		5,
	);
	// (His school had the night off: he heals all the same.)
	assert.strictEqual(
		(await idb.cache.players.get(offTonight.pid))!.injury.gamesRemaining,
		5,
	);
	await countDownCollegeInjuries(2);
	assert.strictEqual(
		(await idb.cache.players.get(out.pid))!.injury.gamesRemaining,
		3,
	);
	// What it shows on classic days: the days themselves.
	await refreshCollegeInjuryDays(undefined);
	assert.strictEqual(
		(await idb.cache.players.get(out.pid))!.injury.daysRemaining,
		3,
	);
	assert.isUndefined(
		(await idb.cache.players.get(nearlyBack.pid))!.injury.daysRemaining,
	);
});
