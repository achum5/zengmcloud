import { assert, beforeAll, test, vi } from "vitest";
import { PHASE, PLAYER } from "../src/common/constants.ts";
import { newRule } from "../src/common/scheduleTime.ts";
import { draft, league, phase } from "../src/worker/core/index.ts";
import { waitedForTids } from "../src/worker/core/sync/absentGms.ts";
import { overallPickNumber } from "../src/worker/core/sync/draftReady.ts";
import getOrder from "../src/worker/core/draft/getOrder.ts";
import { idb } from "../src/worker/db/index.ts";
import { g } from "../src/worker/util/index.ts";
import type { RoomAutoPlay } from "./autoPlay.ts";
import { hashOfKey } from "./key.ts";
import { openCopy, packCopy, sharedRows } from "./league.ts";
import {
	allReady,
	conditions,
	differing,
	first,
	MemoryRoom,
	peopleOn,
	runTill,
	server,
	setUp,
	START,
} from "./testRoom.ts";

// NOTHING WAITS FOR ANYBODY FOR EVER: what the league does about its GMs who
// aren't there, a time limit at a time, through a whole year of it.

setUp();

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
const GMS = [0, 1, 2, 3];

let atLottery: Uint8Array;
let atReSigning: Uint8Array;
beforeAll(async () => {
	await openCopy(first);
	await phase.newPhase(PHASE.PLAYOFFS, conditions);
	await phase.newPhase(PHASE.DRAFT_LOTTERY, conditions);
	atLottery = await packCopy(0);
	await phase.newPhase(PHASE.DRAFT, conditions);
	await league.setGameAttributes({ userTids: [], spectator: true });
	await draft.runPicks({ type: "untilEnd" });
	await league.setGameAttributes({ userTids: GMS, spectator: false });
	await phase.newPhase(PHASE.RESIGN_PLAYERS, conditions);
	atReSigning = await packCopy(0);
}, 120_000);

// A room with these GMs in it, its league as it is in this copy.
const roomAt = async (
	copy: Uint8Array,
	autoPlay: Partial<RoomAutoPlay> = {},
	change?: () => Promise<void>,
	tids = GMS,
) => {
	const room = new MemoryRoom();
	room.host.people = peopleOn(tids);
	room.host.autoPlay = {
		enabled: true,
		rules: [{ ...newRule(), mode: "every", everyMinutes: 60 }],
		timeZone: "America/New_York",
		...autoPlay,
	};
	if (change) {
		await openCopy(copy);
		await change();
		copy = await packCopy(0);
	}
	room.copies.set("first", copy);
	return room;
};
const person = (room: MemoryRoom, tid: number) =>
	room.host.people!.list.find(({ team }) => team?.tid === tid)!;
const awayIn = (room: MemoryRoom) =>
	room.host.people!.list.flatMap(({ away, team }) => (away ? team!.tid : []));
const asGm = (room: MemoryRoom, tid: number, name: string, param?: unknown) =>
	room.send({ name, param, uid: `gm${tid}` });
const playersOf = (tid: number) =>
	idb.cache.players.indexGetAll("playersByTid", tid);

test("a year goes by with nobody there, and every copy is the same league", async () => {
	const room = await roomAt(first, {}, async () => {
		await league.setGameAttributes({ numGamesPlayoffSeries: [3, 3] } as any);
		const schedule = await idb.cache.schedule.getAll();
		for (const { gid, day } of schedule) {
			if (day > schedule[0]!.day) {
				await idb.cache.schedule.delete(gid);
			}
		}
		for (const tid of GMS) {
			const t = (await idb.cache.teams.get(tid))!;
			t.simAtTip = false;
			await idb.cache.teams.put(t);
		}
	});
	const season = g.get("season");
	const host = server(room);
	while (g.get("season") === season || g.get("phase") === PHASE.PRESEASON) {
		const { nextAt } = await host.wake();
		assert(room.host.autoPlay!.enabled, room.host.autoPlay!.paused);
		assert(Date.now() < START + 20 * DAY, "It's stuck");
		vi.setSystemTime(nextAt!);
	}
	assert.deepEqual(awayIn(room), GMS);
	assert.deepEqual(
		room.shown!.people.filter(({ away }) => away).map(({ team }) => team!.tid),
		GMS,
	);
	for (const tid of GMS) {
		const { length } = await playersOf(tid);
		assert(length >= 13 && length <= g.get("maxRosterSize"), `${length}`);
	}
	assert.equal(await differing(room, await sharedRows()), 0);
}, 120_000);

test("the game re-signs for whoever did nothing about it, and for nobody else", async () => {
	const room = await roomAt(atReSigning);
	await openCopy(atReSigning);
	const upTo = await idb.cache.negotiations.getAll();
	const theirs = new Map(
		GMS.map((tid) => [
			tid,
			upTo.filter((n) => n.resigning && n.tid === tid).map(({ pid }) => pid),
		]),
	);
	assert(
		GMS.every((tid) => theirs.get(tid)!.length > 0),
		JSON.stringify([...theirs]),
	);
	const kept = async (tid: number) => {
		const pids = theirs.get(tid)!;
		const there = new Set((await playersOf(tid)).map(({ pid }) => pid));
		return pids.filter((pid) => there.has(pid)).length;
	};

	await server(room).wake();
	assert.equal(room.told.at(-1)!.autoPlay!.step!.till, START + DAY);
	// (Whatever they do, they have been there.)
	const move = room.move(0, "main.releasePlayer", {
		pids: [(await playersOf(0)).at(-1)!.pid],
	});
	await runTill(room, START + DAY - MINUTE);
	assert.isUndefined(room.why(move));
	assert.equal(g.get("phase"), PHASE.RESIGN_PLAYERS);
	await runTill(room, START + DAY + MINUTE);
	assert.equal(g.get("phase"), PHASE.FREE_AGENCY);
	assert.equal(await kept(0), 0);
	assert.isAbove((await kept(1)) + (await kept(2)) + (await kept(3)), 0);
	assert.equal(await differing(room, await sharedRows()), 0);

	// Free agency: the first day takes as long, and the others a few hours.
	await runTill(room, START + 2 * DAY + MINUTE);
	assert.equal(g.get("daysLeft"), 29);
	await runTill(room, START + 2 * DAY + 12 * HOUR + MINUTE);
	assert.equal(g.get("daysLeft"), 26);
}, 60_000);

test("two in a row missed, and nobody waits for them till they're back", async () => {
	const room = await roomAt(atReSigning);
	const host = server(room);
	await host.wake();
	// (One looks in, one does something, one says it.)
	room.lookedIn.gm1 = START + HOUR;
	room.move(2, "main.updateSimAtTip", true);
	asGm(room, 3, "away", true);
	await host.wake();
	assert.deepEqual(awayIn(room), [3]);
	assert.isTrue(room.shown!.people.find(({ team }) => team?.tid === 3)!.away);
	assert.deepEqual(waitedForTids(), [0, 1, 2]);

	await runTill(room, START + DAY + MINUTE);
	assert.equal(g.get("phase"), PHASE.FREE_AGENCY);
	assert.deepEqual(awayIn(room), [3]);
	assert.equal(person(room, 0).missed!.length, 1);
	assert.isUndefined(person(room, 1).missed);
	await runTill(room, START + 2 * DAY + MINUTE);
	assert.deepEqual(awayIn(room).sort(), [0, 3]);

	// Nobody waits for those two: the league goes on as the others are ready.
	const { gm1, gm2 } = allReady(1000 - 28);
	room.ready = { gm1: gm1!, gm2: gm2! };
	await server(room).wake();
	assert.equal(g.get("daysLeft"), 28);

	// Anything they do, and it waits for them again.
	vi.setSystemTime(Date.now() + 1000);
	const move = room.move(0, "main.updateSimAtTip", true, Date.now() - 1000);
	const back = asGm(room, 3, "away", false);
	room.orders.get(back)!.at -= 1000;
	const { gm1: one, gm2: two } = allReady(1000 - 27);
	room.ready = { gm1: one!, gm2: two! };
	await server(room).wake();
	assert.isUndefined(room.why(move));
	assert.deepEqual(awayIn(room), []);
	assert.equal(g.get("daysLeft"), 28);
	assert.deepEqual(waitedForTids(), GMS);
}, 60_000);

test("a GM's pick has its time, and then the game makes it", async () => {
	const room = await roomAt(atLottery, {
		limits: { step: 1, faDay: 4, pick: 30 },
	});
	await runTill(room, START + HOUR + 1000);
	assert.equal(g.get("phase"), PHASE.DRAFT);
	// (Those before the first of theirs go by one after another.)
	const next = async () => (await getOrder())[0]!;
	while (!GMS.includes((await next()).tid)) {
		const before = Date.now();
		await server(room).wake();
		assert(Date.now() < before + 15 * MINUTE);
	}
	const pick = await next();
	const since = Date.now();
	const { step } = room.told.at(-1)!.autoPlay!;
	assert.closeTo(step!.till, since + 30 * MINUTE, MINUTE);
	const at = step!.till;
	await runTill(room, at - MINUTE);
	assert.equal((await next()).dpid, pick.dpid);
	await runTill(room, at + 1000);
	const after = await next();
	assert.isAbove(
		overallPickNumber(after, g.get("numActiveTeams")),
		overallPickNumber(pick, g.get("numActiveTeams")),
	);
	const drafted = (
		await idb.cache.players.indexGetAll("playersByDraftYearRetiredYear", [
			[g.get("season")],
			[g.get("season"), Infinity],
		])
	).filter((p) => p.draft.round === pick.round && p.draft.pick === pick.pick);
	assert.equal(drafted.length, 1);
	assert.equal(drafted[0]!.draft.tid, pick.tid);
	assert.equal(await differing(room, await sharedRows()), 0);
}, 60_000);

test("a mod gives it more time, and with no limit it waits", async () => {
	const room = await roomAt(atReSigning);
	room.host.people!.list.push({
		id: "mod",
		name: "Mod",
		level: "mod",
		devices: [{ uid: "mod" }],
	});
	const host = server(room);
	await host.wake();
	const more = room.send({ name: "moreTime", param: undefined, uid: "mod" });
	const theirs = asGm(room, 1, "moreTime");
	await host.wake();
	assert.isUndefined(room.why(more));
	assert.equal(room.why(theirs), "Only a commissioner or mod can do that.");
	assert.equal(room.told.at(-1)!.autoPlay!.step!.till, START + 2 * DAY);
	await runTill(room, START + 2 * DAY - MINUTE);
	assert.equal(g.get("phase"), PHASE.RESIGN_PLAYERS);

	const { rules, timeZone } = room.host.autoPlay!;
	const set = (limits: unknown) =>
		room.send({
			name: "autoPlay",
			param: { enabled: true, rules, timeZone, limits },
			uid: "mod",
		});
	const odd = set({ step: -1, faDay: 4, pick: 5 });
	const none = set({ step: null, faDay: null, pick: null });
	await host.wake();
	assert.equal(room.why(odd), "Not a time limit");
	assert.isUndefined(room.why(none));
	await runTill(room, START + 9 * DAY);
	assert.equal(g.get("phase"), PHASE.RESIGN_PLAYERS);
	assert.deepEqual(awayIn(room), []);

	// (Free agency's days are the schedule's then.)
	room.ready = allReady(1);
	await server(room).wake();
	assert.equal(g.get("phase"), PHASE.FREE_AGENCY);
	const daysLeft = g.get("daysLeft");
	await runTill(room, Date.now() + 3.5 * HOUR);
	assert.equal(g.get("daysLeft"), daysLeft - 3);
}, 60_000);

test("a stop has its time too, and then the day is the schedule's", async () => {
	let day = 0;
	const room = await roomAt(first, {}, async () => {
		day = Math.min(...(await idb.cache.schedule.getAll()).map((s) => s.day));
		await league.setGameAttributes({ simStopDays: `${day + 1}` } as any);
	});
	const now = async () =>
		Math.min(...(await idb.cache.schedule.getAll()).map((s) => s.day));
	await runTill(room, START + 23 * HOUR);
	assert.equal(await now(), day + 1);
	assert(room.told.at(-1)!.autoPlay!.step!.till > START + DAY);
	await runTill(room, START + 28 * HOUR);
	assert.isAbove(await now(), day + 1);
	assert.equal(person(room, 0).missed!.length, 1);
}, 60_000);

test("a roster that is over doesn't hold up a day, but with no time limit", async () => {
	const over = async () => {
		const free = await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.FREE_AGENT,
		);
		for (const p of free.slice(0, 5)) {
			p.tid = 2;
			await idb.cache.players.put(p);
		}
	};
	const room = await roomAt(first, {}, over);
	await openCopy(room.copies.get("first")!);
	assert.isAbove((await playersOf(2)).length, g.get("maxRosterSize"));
	const mine = (await playersOf(1)).length;
	await runTill(room, START + 2.5 * HOUR);
	assert.isUndefined(room.host.autoPlay!.held);
	assert.isAtMost((await playersOf(2)).length, g.get("maxRosterSize"));
	assert.equal((await playersOf(1)).length, mine);
	assert.equal(await differing(room, await sharedRows()), 0);

	vi.setSystemTime(START);
	const waits = await roomAt(
		first,
		{ limits: { step: null, faDay: 4, pick: 120 } },
		over,
	);
	await runTill(waits, START + 2.5 * HOUR);
	assert.match(waits.host.autoPlay!.held!, /maximum number of players/);
	// (Whoever is Away has it put right all the same.)
	asGm(waits, 2, "away", true);
	await runTill(waits, Date.now() + 1.5 * HOUR);
	assert.isUndefined(waits.host.autoPlay!.held);
	assert.isAtMost((await playersOf(2)).length, g.get("maxRosterSize"));
}, 60_000);

test("open teams that make no moves, as a mod sets it", async () => {
	const room = await roomAt(
		atReSigning,
		{ limits: { step: 1, faDay: 0.1, pick: 1 } },
		async () => {
			await league.setGameAttributes({ smartCpu: true, salaryCapType: "none" });
		},
	);
	room.host.people!.list.push({
		id: "mod",
		name: "Mod",
		level: "mod",
		devices: [{ key: hashOfKey("the mod") }],
	});
	const sets = (param: unknown) => {
		const id = room.call("main", "updateGameAttributesGodMode", param);
		room.orders.get(id)!.key = "the mod";
		return id;
	};
	const refused = [
		sets({ salaryCap: 1 }),
		sets({ cpuNoMoves: true, salaryCap: 1 }),
		sets({ cpuNoMoves: 5 }),
		sets({}),
	];
	const set = sets({ cpuNoMoves: true, smartCpu: false });
	const [wanted] = (await playersOf(9)).toSorted((a, b) => a.value - b.value);
	const [given] = (await playersOf(0)).toSorted((a, b) => b.value - a.value);
	const asset = (tid: number, pids: number[]) => ({
		tid,
		pids,
		pidsExcluded: [],
		dpids: [],
		dpidsExcluded: [],
	});
	const offer = () =>
		room.move(0, "main.proposeTrade", false, undefined, {
			trade: [asset(0, [given!.pid]), asset(9, [wanted!.pid])],
		});
	await server(room).wake();
	for (const id of refused) {
		assert.equal(room.why(id), "Only a commissioner can do that.");
	}
	assert.isUndefined(room.why(set));
	assert.isTrue(g.get("cpuNoMoves"));
	const proposed = offer();
	await server(room).wake();
	assert(room.answer(proposed).ok);
	assert.equal((await idb.cache.players.get(given!.pid))!.tid, 0);

	const before = new Map<number, number>();
	while (g.get("phase") !== PHASE.PRESEASON) {
		await runTill(room, Date.now() + HOUR);
		if (g.get("phase") === PHASE.FREE_AGENCY && before.size === 0) {
			for (const t of await idb.cache.teams.getAll()) {
				before.set(t.tid, (await playersOf(t.tid)).length);
			}
		}
		assert(Date.now() < START + 2 * DAY);
	}
	const events = await idb.cache.events.getAll();
	assert.equal(events.filter(({ type }) => type === "trade").length, 0);
	const signed = events.filter(
		({ type, tids }) => type === "freeAgent" && !GMS.includes(tids![0]!),
	);
	for (const { tids } of signed) {
		assert.isBelow(before.get(tids![0]!)!, g.get("minRosterSize"));
	}
}, 60_000);
