import { assert, test, vi } from "vitest";
import { PHASE, PLAYER } from "../src/common/constants.ts";
import { newRule } from "../src/common/scheduleTime.ts";
import type { FaDayResults } from "../src/common/types.ts";
import { league, player, season } from "../src/worker/core/index.ts";
import { idb } from "../src/worker/db/index.ts";
import { g } from "../src/worker/util/index.ts";
import { sharedRows } from "./league.ts";
import {
	allReady,
	differing,
	MemoryRoom,
	quietRoom,
	rosters,
	server,
	setUp,
} from "./testRoom.ts";

// FREE AGENCY BY THE BOARDS: offers, how many to sign, the draw, and the same in
// the season.

setUp();

const freeAgents = async () =>
	(await idb.cache.players.indexGetAll("playersByTid", PLAYER.FREE_AGENT))
		.toSorted((a, b) => b.value - a.value)
		.map(({ pid }) => pid);
const tidOf = async (pid: number) => (await idb.cache.players.get(pid))!.tid;
const results = async () => {
	const rows: FaDayResults[] = [
		...(await (idb.league as any).getAll("faDayResults")),
		...(await idb.cache.faDayResults.getAll()),
	];
	return [...new Map(rows.map((row) => [row.key, row])).values()];
};
const same = async (room: MemoryRoom) =>
	assert.equal(await differing(room, await sharedRows()), 0);

const inFreeAgency = () =>
	quietRoom(undefined, async () => {
		for (const pids of rosters.values()) {
			for (const pid of pids.slice(0, 4)) {
				await player.release((await idb.cache.players.get(pid))!, false);
			}
		}
		await league.setGameAttributes({
			phase: PHASE.FREE_AGENCY,
			daysLeft: 30,
			salaryCapType: "none",
		});
	});

const playDays = async (room: MemoryRoom, daysLeft: number) => {
	room.ready = allReady(1000 - daysLeft);
	await server(room).wake();
	assert.equal(g.get("daysLeft"), daysLeft);
};

test("boards sign by offers and the draw, one a day, as many as they say", async () => {
	const room = await inFreeAgency();
	const [best, second, third, fourth] = await freeAgents();
	const boards = [
		room.move(1, "main.faBoardSet", { pids: [best, second], offers: {} }),
		room.move(2, "main.faBoardSet", {
			pids: [best, third],
			offers: { [best!]: 50, [third!]: 10 },
			most: 1,
		}),
		room.move(3, "main.faBoardSet", { pids: [fourth], most: 0 }),
	];
	await server(room).wake();
	for (const id of boards) {
		assert(room.answer(id).ok);
	}
	await playDays(room, 29);

	const [day] = await results();
	const contest = day!.items.find((item) => item.type === "contest")!;
	assert.equal(contest.pid, best);
	const [one, two] = [1, 2].map((tid) =>
		contest.teams.find((t) => t.tid === tid)!,
	) as [any, any];
	assert.isAbove(two.amount, one.amount * 1.2);
	assert.sameMembers(
		[one.lo, two.lo].filter((lo) => lo === 1),
		[1],
	);
	assert.equal(Math.max(one.hi, two.hi), 1000);
	const winner = contest.winnerTid === 1 ? one : two;
	assert(contest.roll >= winner.lo && contest.roll <= winner.hi);
	const p = (await idb.cache.players.get(best!))!;
	assert.equal(p.tid, winner.tid);
	assert.equal(contest.amount, winner.amount);
	const { contract } = (await player.format(p, { attrs: ["contract"] }))!;
	assert.equal(contract.amount * 1000, winner.amount);

	// Whoever lost him has their next.
	assert.equal(await tidOf(winner === one ? third! : second!), 3 - winner.tid);
	assert.equal(await tidOf(fourth!), PLAYER.FREE_AGENT);
	// (Nobody is told whom a board had besides.)
	assert(!JSON.stringify(day).includes(`"pid":${fourth}`));

	await playDays(room, 28);
	// The second of team 1's; team 2 has as many as it wanted.
	assert.equal(await tidOf(second!), 1);
	assert.equal(await tidOf(third!), winner === one ? 2 : PLAYER.FREE_AGENT);
	await same(room);
}, 60_000);

test("in the season they're settled before the day's games", async () => {
	const room = await quietRoom(undefined, () =>
		league.setGameAttributes({ salaryCapType: "none" }),
	);
	const cut = rosters.get(3)!.at(-1)!;
	const [open] = await quietDay(room);
	room.move(3, "main.releasePlayer", { pids: [cut] });
	room.move(5, "main.releasePlayer", { pids: [rosters.get(5)![0]] });
	room.move(6, "main.releasePlayer", { pids: [rosters.get(6)![0]] });
	room.move(5, "main.faBoardSet", { pids: [cut] });
	room.move(6, "main.faBoardSet", { pids: [cut] });
	await server(room).wake();
	assert.equal(await tidOf(cut), PLAYER.FREE_AGENT);

	const day = room.call("playMenu", "day");
	await server(room).wake();
	assert(room.answer(day).ok);
	const tid = await tidOf(cut);
	assert.include([5, 6], tid);
	const [row] = await results();
	assert.equal(row!.key, `${g.get("season")}-day${open}`);
	assert.equal(row!.items.length, 1);
	// (He was there for the day's game.)
	const games = await idb.cache.games.getAll();
	const theirs = games.find(({ teams }) => teams.some((t) => t.tid === tid));
	if (theirs) {
		assert(
			theirs.teams.some(({ players }) =>
				players.some((p: any) => p.pid === cut),
			),
		);
	}
	await same(room);
}, 60_000);

const quietDay = async (room: MemoryRoom) => {
	await server(room).wake();
	return [(await season.getSchedule())[0]!.day] as const;
};

test("a day that waits for a roster settles each board once, and is played after", async () => {
	let cut = -1;
	const room = await quietRoom(undefined, async () => {
		// Team 7 has one too many.
		cut = rosters.get(3)!.at(-1)!;
		const cuts = [5, 6, 8, 9, 10, 11].map((tid) => rosters.get(tid)![0]!);
		for (const pid of [cut, ...cuts]) {
			await player.release((await idb.cache.players.get(pid))!, false);
		}
		const extra = (await freeAgents()).filter((pid) => pid !== cut);
		const spots =
			g.get("maxRosterSize") -
			(await idb.cache.players.indexGetAll("playersByTid", 7)).length;
		for (const pid of extra.slice(0, spots + 1)) {
			const p = (await idb.cache.players.get(pid))!;
			await player.sign(
				p,
				7,
				{ amount: g.get("minContract"), exp: g.get("season") + 1 },
				PHASE.REGULAR_SEASON,
			);
			await idb.cache.players.put(p);
		}
		await league.setGameAttributes({ salaryCapType: "none" });
	});
	room.host.autoPlay = {
		enabled: true,
		rules: [{ ...newRule(), mode: "every", everyMinutes: 60 }],
		timeZone: "America/New_York",
		// (With a time limit the game would put it right.)
		limits: { step: null, faDay: null } as any,
	};
	const [day] = await quietDay(room);
	room.move(5, "main.faBoardSet", { pids: [cut] });
	await server(room).wake();
	vi.setSystemTime(Math.min(...room.wakeUps.filter((at) => at > Date.now())));
	for (let i = 0; i < 4; i++) {
		await server(room).wake();
		vi.setSystemTime(Date.now() + 10 * 60_000);
	}
	assert.equal((await season.getSchedule())[0]!.day, day);
	assert.equal(await tidOf(cut), 5);
	assert.equal((await results())[0]!.items.length, 1);

	// (Somebody who would play for them.)
	let willing = -1;
	for (const pid of await freeAgents()) {
		const p = (await idb.cache.players.get(pid))!;
		if ((await player.moodInfo(p, 6)).willing) {
			willing = pid;
			break;
		}
	}
	room.move(6, "main.faBoardSet", { pids: [willing] });
	room.move(7, "main.releasePlayer", { pids: [rosters.get(7)![0]] });
	await server(room).wake();
	assert.isAbove((await season.getSchedule())[0]!.day, day);
	assert.equal(await tidOf(willing), 6);
	assert.equal((await results())[0]!.items.length, 2);
	await same(room);
}, 60_000);
