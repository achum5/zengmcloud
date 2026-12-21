import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { game, phase, season } from "../index.ts";
import { pidsPlayedOn, withoutPlayedToday } from "./dayClose.ts";

// The end of a day as a step of its own (dayClose.ts): held after the last
// game, it runs alone (game.closeDay) or first thing in the next sim; a
// single game of the next day runs it first; without a hold nothing changes;
// and a man who played today doesn't play again for a team he's traded to.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

describe("pure", () => {
	test("pidsPlayedOn takes this season's day, players who got in", () => {
		const games = [
			{
				season: 2025,
				day: 4,
				teams: [
					{
						players: [
							{ pid: 1, gp: 1, min: 20 },
							{ pid: 2, gp: 0, min: 0 },
						],
					},
					{ players: [{ pid: 3, gp: 1 }] },
				],
			},
			{ season: 2025, day: 3, teams: [{ players: [{ pid: 4, gp: 1 }] }] },
			{ season: 2024, day: 4, teams: [{ players: [{ pid: 5, gp: 1 }] }] },
		];
		assert.deepEqual([...pidsPlayedOn(games, 2025, 4)].sort(), [1, 3]);
		assert.equal(pidsPlayedOn(games, 2025, undefined).size, 0);
	});

	test("withoutPlayedToday keeps a lineup", () => {
		const players = [1, 2, 3, 4, 5, 6, 7].map((pid) => ({ pid }));
		assert.deepEqual(
			withoutPlayedToday(players, new Set([2, 6]), 5).map((p) => p.pid),
			[1, 3, 4, 5, 7],
		);
		// Two fresh men: three of those who played come back, in order.
		assert.deepEqual(
			withoutPlayedToday(players, new Set([1, 2, 3, 4, 5]), 5).map(
				(p) => p.pid,
			),
			[1, 2, 3, 6, 7],
		);
		assert.strictEqual(withoutPlayedToday(players, new Set(), 5), players);
	});
});

describe("league", () => {
	beforeAll(async () => {
		await importNode("fake-indexeddb/auto");
		Math.random = makeSeededRandom(4417);
		(idb as any).league = undefined;
		await createArenaLeague(9711);
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
		await game.play(2, conditions);
	}, 600_000);

	afterAll(() => {
		Math.random = realRandom;
	});

	const counted = () => g.get("lastDailyCountdownDay")?.day;

	// A man on one of the day's teams, hurt for a while, to see his day go by.
	const hurtOne = async (tid: number) => {
		const p = (await idb.cache.players.indexGetAll("playersByTid", tid))[0]!;
		p.injury = { type: "Sore Foot", gamesRemaining: 9 };
		await idb.cache.players.put(p);
		return p.pid;
	};
	const gamesLeft = async (pid: number) =>
		(await idb.cache.players.get(pid))!.injury.gamesRemaining;

	test("without a hold the day ends with its last game", async () => {
		const day = (await season.getSchedule(true))[0]!.day;
		await game.play(1, conditions);
		assert.equal(counted(), day);
		assert.isUndefined(g.get("dayCloseDue"));
	}, 120_000);

	test("held: the day waits, then ends as its own step", async () => {
		const today = await season.getSchedule(true);
		const day = today[0]!.day;
		const pid = await hurtOne(today[0]!.homeTid);
		await game.play(1, conditions, undefined, undefined, {
			holdDayClose: true,
		});

		assert.isTrue(
			(await season.getSchedule(true)).every((row) => row.day !== day),
			"the day's games are played",
		);
		assert.equal(g.get("dayCloseDue")?.day, day);
		assert.notEqual(counted(), day, "not ended yet");
		// (Its own game takes one off; the day's end the other.)
		const afterGame = await gamesLeft(pid);

		await game.closeDay(conditions);
		assert.isUndefined(g.get("dayCloseDue"));
		assert.equal(counted(), day);
		assert.equal(await gamesLeft(pid), afterGame - 1);

		// Once only.
		await game.closeDay(conditions);
		assert.equal(await gamesLeft(pid), afterGame - 1);
	}, 120_000);

	test("a held day ends before the next day's games", async () => {
		const day = (await season.getSchedule(true))[0]!.day;
		await game.play(1, conditions, undefined, undefined, {
			holdDayClose: true,
		});
		assert.equal(g.get("dayCloseDue")?.day, day);

		// A single game of the next day: the end first, then the game.
		const next = (await season.getSchedule(true))[0]!;
		await game.play(1, conditions, next.gid);
		assert.isUndefined(g.get("dayCloseDue"));
		assert.equal(counted(), day);
		assert.isDefined(await idb.cache.games.get(next.gid));

		// Days held one after another in a run: each ends before the next.
		await game.play(2, conditions, undefined, undefined, {
			holdDayClose: true,
		});
		assert.equal(counted(), next.day);
		assert.equal(g.get("dayCloseDue")?.day, next.day + 1);
		await game.play(1, conditions);
		assert.equal(counted(), next.day + 2);
		assert.isUndefined(g.get("dayCloseDue"));
	}, 240_000);

	test("a man who played today sits out for a team traded to", async () => {
		let today = await season.getSchedule(true);
		for (let i = 0; i < 10 && today.length < 2; i++) {
			await game.play(1, conditions);
			today = await season.getSchedule(true);
		}
		assert.isAtLeast(today.length, 2);
		const [first, later] = today;
		await game.play(1, conditions, first!.gid);
		const played = (await idb.cache.games.get(first!.gid))!;
		const mover = played.teams[0].players.find((p: any) => p.gp > 0)!;

		// Traded to a team still to play tonight.
		const p = (await idb.cache.players.get(mover.pid))!;
		p.tid = later!.homeTid;
		p.rosterOrder = -1;
		await idb.cache.players.put(p);

		await game.play(1, conditions);
		const laterGame = (await idb.cache.games.get(later!.gid))!;
		const pids = laterGame.teams.flatMap((t: any) =>
			t.players.map((p: any) => p.pid),
		);
		assert.notInclude(pids, mover.pid);

		// The next night he plays for them.
		for (let i = 0; i < 10; i++) {
			const next = await season.getSchedule(true);
			const his = next.find(
				(row) => row.homeTid === p.tid || row.awayTid === p.tid,
			);
			await game.play(1, conditions);
			if (his) {
				const box = (await idb.cache.games.get(his.gid))!;
				assert.include(
					box.teams.flatMap((t: any) => t.players.map((p: any) => p.pid)),
					mover.pid,
				);
				return;
			}
		}
		assert.fail("his new team never played");
	}, 240_000);

	test("playoffs: a held night sets the next one when it ends", async () => {
		await phase.newPhase(PHASE.PLAYOFFS, conditions);
		const day = (await season.getSchedule(true))[0]!.day;
		await game.play(1, conditions, undefined, undefined, {
			holdDayClose: true,
		});
		assert.equal(g.get("dayCloseDue")?.day, day);
		assert.equal((await season.getSchedule(true)).length, 0);
		assert.equal(g.get("phase"), PHASE.PLAYOFFS);

		await game.closeDay(conditions);
		assert.isUndefined(g.get("dayCloseDue"));
		assert.equal(counted(), day);
		assert.isAbove((await season.getSchedule(true)).length, 0);
	}, 240_000);
});
