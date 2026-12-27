import { assert, describe, test } from "vitest";
import { simRealGame } from "../GameSim.basketball/realGameForTests.ts";
import { PHASE } from "../../../common/constants.ts";
import { ALL_STAR_GAME_TIDS } from "../../../common/specialGames.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { recapRowOf, storyOf } from "./gameStories.ts";
import {
	RECAP_NIGHTS,
	saveRecapReels,
	wantsRecapReel,
} from "./saveRecapReels.ts";
import { YEAR_PLAYS, YEAR_PLAYS_EACH } from "../../../common/yearPlays.ts";

// Everything a game's result says, but its play-by-play.
const box = (result: any) =>
	JSON.stringify(
		result.team.map((t: any) => ({
			id: t.id,
			stat: t.stat,
			players: t.player.map((p: any) => [p.id, p.stat, p.injury]),
		})),
	);

describe("saveRecapReels", () => {
	test("simming with play-by-play on changes no result", async () => {
		for (const seed of [3, 17, 40]) {
			const off = await simRealGame(seed, { playByPlay: false });
			const on = await simRealGame(seed, { playByPlay: true });
			assert.strictEqual(off.events, undefined);
			assert.isAbove(on.events.length, 1000);
			assert.strictEqual(box(on.result), box(off.result), `seed ${seed}`);
		}
	}, 120_000);

	test("which games get recap plays", () => {
		g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
		assert.isTrue(wantsRecapReel(3, 5));
		assert.isFalse(
			wantsRecapReel(ALL_STAR_GAME_TIDS[0], ALL_STAR_GAME_TIDS[1]),
		);
		// (Past the trade deadline, its own phase: no night had a recap from
		// the deadline to the playoffs.)
		g.setWithoutSavingToDB("phase", PHASE.AFTER_TRADE_DEADLINE);
		assert.isTrue(wantsRecapReel(3, 5));
		g.setWithoutSavingToDB("phase", PHASE.PLAYOFFS);
		assert.isTrue(wantsRecapReel(3, 5));
		g.setWithoutSavingToDB("phase", PHASE.DRAFT);
		assert.isFalse(wantsRecapReel(3, 5));
	});

	test("saves each game's plays, keeping the last nights only", async () => {
		const { result } = await simRealGame(5);
		g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
		const season = g.get("season");
		for (let day = 1; day <= 10; day++) {
			await idb.cache.games.put({
				gid: 100 + day,
				season,
				day,
				teams: [{ tid: 0 }, { tid: 1 }],
			} as any);
		}
		let first: unknown;
		// A game a night, nights 1 to 10 - and one from last season.
		await idb.cache.recapReels.put({
			gid: 900,
			season: season - 1,
			day: 50,
			reel: { events: [], plays: [] },
		});
		for (let day = 1; day <= 10; day++) {
			await saveRecapReels([{ ...result, gid: 100 + day, day }]);
			if (day === 1) {
				first = (await idb.cache.recapReels.get(101))!.reel;
			}
		}
		const all = await idb.cache.recapReels.getAll();
		const rows = all.filter((row) => !row.year);
		assert.deepEqual(
			rows.map((row) => row.day).sort((a, b) => a - b),
			[4, 5, 6, 7, 8, 9, 10],
		);
		assert.strictEqual(rows.length, RECAP_NIGHTS);
		// Last season's row, with no plays to keep, is gone.
		assert.isUndefined(await idb.cache.recapReels.get(900));

		// The nights past watching keep only their plays of the year: no more
		// than the year's count, from the nights gone, no whole game.
		const year = all.filter((row) => row.year);
		assert.isAbove(year.length, 0);
		for (const row of year) {
			assert.isBelow(row.day, 4);
			assert.isUndefined(row.game);
			assert.isAbove(row.reel.plays.length, 0);
		}
		const kept = year.flatMap((row) => row.reel.plays);
		assert.isAtMost(kept.length, YEAR_PLAYS);
		// The same game each night: its biggest plays, the same few each time
		// (no man more than YEAR_PLAYS_EACH), one night's worth of them.
		const each = new Map<number, number>();
		for (const play of kept) {
			each.set(play.pid, (each.get(play.pid) ?? 0) + 1);
		}
		for (const n of each.values()) {
			assert.isAtMost(n, YEAR_PLAYS_EACH);
		}
		const row = rows.find((row) => row.gid === 110)!;
		assert.strictEqual(row.season, season);
		assert.isAbove(row.reel.plays.length, 10);
		// (Only the reel: the whole game is three times its size.)
		assert.isUndefined(row.game);

		// The nights gone put their games' stories away, packed, the same
		// plays in them - all but last season's, which had none.
		const stories = await idb.cache.gameStories.getAll();
		assert.deepEqual(
			stories.map((story) => [story.gid, story.day]),
			[
				[101, 1],
				[102, 2],
				[103, 3],
			],
		);
		const story = (await storyOf(101))!;
		assert.strictEqual(stories[0]!.numPlays, story.reel.plays.length);
		assert.strictEqual(JSON.stringify(story.reel), JSON.stringify(first));
		assert.isBelow(stories[0]!.packed.length, 10_000);
		// The whole story, not what the plays of the year kept of the game; a
		// recent night's still its own.
		assert.isTrue((await idb.cache.recapReels.get(year[0]!.gid))!.year);
		assert.isAbove((await recapRowOf(year[0]!.gid))!.reel.plays.length, 10);
		assert.strictEqual(await recapRowOf(110), row);

		// Each team's best player is one of its stars: their best plays are in.
		const pids = new Set(row.reel.plays.map((p) => p.pid));
		for (const t of result.team) {
			assert.isTrue(
				t.player.some((p: any) => pids.has(p.id)),
				`a play of team ${t.id}`,
			);
		}

		// A game simmed without play-by-play (not a recap game) is passed by.
		await saveRecapReels([
			{ ...result, gid: 200, day: 11, playByPlay: undefined },
		]);
		assert.isUndefined(await idb.cache.recapReels.get(200));
	}, 120_000);
});
