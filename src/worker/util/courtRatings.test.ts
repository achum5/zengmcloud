import { assert, test } from "vitest";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { player } from "../core/index.ts";
import {
	COURT_RATING_KEYS,
	courtRatingsFor,
	ratingsAtTipOff,
	thawRatings,
} from "./courtRatings.ts";
import { idb } from "../db/index.ts";
import { boxScoreToLiveSim } from "../views/liveGame.ts";
import type { Game } from "../../common/types.ts";

// The 3D game plays a man by his ratings as of the game's season.
test("a man's ratings for the 3D game are his for that season", async () => {
	resetG();
	const p = player.generate(0, 25, 2014, true, DEFAULT_LEVEL);
	p.pid = 7;
	p.ratings = [
		{ ...p.ratings[0]!, season: 2014, spd: 40, tp: 30 },
		{ ...p.ratings[0]!, season: 2015, spd: 60, tp: 50 },
		{ ...p.ratings[0]!, season: 2016, spd: 80, tp: 70 },
	] as unknown as typeof p.ratings;
	await resetCache({ players: [p] });
	const got = await courtRatingsFor([7], 2015);
	assert.deepEqual(Object.keys(got), ["7"]);
	assert.strictEqual(got[7]!.spd, 60);
	assert.strictEqual(got[7]!.tp, 50);
	assert.isNumber(got[7]!.drb);
	// (A season before any of his: his first.)
	assert.strictEqual((await courtRatingsFor([7], 2010))[7]!.spd, 40);
});

// The same men on every device, and every time: a game keeps its men's
// ratings as they were at tip-off, and its 3D game is staged from those - not
// from the ratings an injury, an edit or a lagging sync has given them since.
test("a game's 3D ratings are its men's at tip-off, wherever it is watched", async () => {
	resetG();
	const p = player.generate(0, 25, 2014, true, DEFAULT_LEVEL);
	p.pid = 7;
	p.ratings = [
		{ ...p.ratings[0]!, season: 2014, spd: 60, jmp: 55 },
	] as unknown as typeof p.ratings;
	const q = player.generate(1, 25, 2014, true, DEFAULT_LEVEL);
	q.pid = 8;
	q.ratings = [
		{ ...q.ratings[0]!, season: 2014, spd: 45 },
	] as unknown as typeof q.ratings;
	await resetCache({ players: [p, q] });

	const tipOff = await ratingsAtTipOff(
		[
			{ gid: 1, pids: [7] },
			{ gid: 2, pids: [8] },
		],
		2014,
	);
	const one = tipOff.get(1)!;
	assert.deepEqual(Object.keys(one.of), ["7"]);
	assert.deepEqual(Object.keys(tipOff.get(2)!.of), ["8"]);
	assert.strictEqual(thawRatings(one)[7]!.spd, 60);
	assert.deepEqual(thawRatings(one), await courtRatingsFor([7], 2014));
	// (Kept small: a number a rating, in the keys' order.)
	assert.deepEqual(one.keys, [...COURT_RATING_KEYS]);
	assert.strictEqual(one.of[7]!.length, COURT_RATING_KEYS.length);

	// Hurt after the game, and replayed: the men as they were.
	await idb.cache.liveGamePlayByPlay.put({
		gid: 1,
		season: 2014,
		playByPlay: [],
		ratings: one,
	});
	p.ratings[0]!.spd = 40;
	await idb.cache.players.put(p);
	const box = (gid: number, pid: number) =>
		({
			gid,
			season: 2014,
			playoffs: true,
			numPeriods: 4,
			teams: [0, 1].map((tid) => ({
				tid,
				pts: 100 - tid,
				won: 60,
				lost: 22,
				players:
					tid === 0
						? [
								{
									pid,
									name: "x",
									injury: { type: "Healthy", gamesRemaining: 0 },
								},
							]
						: [],
			})),
		}) as unknown as Game;
	const ratedIn = async (gid: number, pid: number) => {
		const out = await boxScoreToLiveSim({
			allStars: undefined,
			boxScore: box(gid, pid),
			confetti: false,
			playByPlay: [],
		});
		return (out.initialBoxScore as any).teams[0].players[0].courtRatings;
	};
	assert.strictEqual((await ratedIn(1, 7)).spd, 60);
	// Its recap plays keep them too.
	await idb.cache.recapReels.put({
		gid: 2,
		season: 2014,
		day: 1,
		reel: { events: [], plays: [] },
		ratings: tipOff.get(2)!,
	});
	q.ratings[0]!.spd = 20;
	await idb.cache.players.put(q);
	assert.strictEqual((await ratedIn(2, 8)).spd, 45);
	// A game that kept none: as he is now.
	assert.strictEqual((await ratedIn(3, 7)).spd, 40);
});
