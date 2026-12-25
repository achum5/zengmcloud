import { assert, beforeAll, test, vi } from "vitest";
import { PHASE, PLAYER } from "../src/common/constants.ts";
import { newRule } from "../src/common/scheduleTime.ts";
import { league, phase } from "../src/worker/core/index.ts";
import getOrder from "../src/worker/core/draft/getOrder.ts";
import {
	decompressSerialized,
	deserializeChangeset,
} from "../src/worker/core/sync/serialize.ts";
import { draftBoardView } from "../src/worker/core/sync/draftBoard.ts";
import {
	setupOwnBoards,
	teardownOwnBoards,
} from "../src/worker/core/sync/ownBoards.ts";
import type { SyncTransport } from "../src/worker/core/sync/types.ts";
import { idb } from "../src/worker/db/index.ts";
import { g } from "../src/worker/util/index.ts";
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

// DRAFT NIGHT, with four GMs and 26 open teams: the lottery, the draft and a
// fantasy draft by each of the league's settings for them, and the buttons of
// whoever runs it.

setUp();

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
const GMS = [0, 1, 2, 3];
// (It's 7 PM as these begin, and the lottery is never the same evening.)
const LOTTERY = START + 25 * HOUR;
const DRAFT = LOTTERY + DAY;

let atLottery: Uint8Array;
let atDraft: Uint8Array;
let atFantasy: Uint8Array;
beforeAll(async () => {
	await openCopy(first);
	await phase.newPhase(PHASE.PLAYOFFS, conditions);
	await phase.newPhase(PHASE.DRAFT_LOTTERY, conditions);
	atLottery = await packCopy(0);
	await phase.newPhase(PHASE.DRAFT, conditions);
	// (A GM's first pick is the fifth.)
	const order = await getOrder();
	for (const [i, dp] of order.entries()) {
		dp.tid = i % 30 < 4 ? 10 + (i % 30) : i % 30 < 8 ? (i % 30) - 4 : i % 30;
		await idb.cache.draftPicks.put(dp);
	}
	atDraft = await packCopy(0);
	await openCopy(first);
	await phase.newPhase(
		PHASE.FANTASY_DRAFT,
		conditions,
		Array.from({ length: 30 }, (_, i) => (i + 26) % 30),
	);
	atFantasy = await packCopy(0);
}, 120_000);

const ALWAYS = { draftClock: "" };

type Settings = Parameters<typeof league.setGameAttributes>[0];
const roomAt = async (copy: Uint8Array, settings: Settings = {}) => {
	const room = new MemoryRoom();
	const people = peopleOn(GMS);
	people.list.push({
		id: "mod",
		name: "Mod",
		level: "mod",
		devices: [{ uid: "mod" }],
	});
	room.host.people = people;
	room.host.autoPlay = {
		enabled: true,
		rules: [{ ...newRule(), mode: "every", everyMinutes: 60 }],
		timeZone: "America/New_York",
	};
	await openCopy(copy);
	await league.setGameAttributes(settings);
	room.copies.set("first", await packCopy(0));
	return room;
};
const mod = (room: MemoryRoom, name: string, param?: unknown) => {
	const id = room.call("main", name, param);
	const order = room.orders.get(id)!;
	delete order.key;
	order.uid = "mod";
	return id;
};
const step = (room: MemoryRoom) => room.told.at(-1)!.autoPlay!.step;
const season = () => g.get("season");
const next = async () => (await getOrder())[0]!;
const undrafted = async () =>
	(await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED))
		.filter((p) => p.draft.year === season())
		.toSorted((a, b) => b.valueFuzz - a.valueFuzz || a.pid - b.pid);
const pickedAt = async ({ round, pick }: { round: number; pick: number }) => {
	const [p] = (
		await idb.cache.players.indexGetAll("playersByDraftYearRetiredYear", [
			[season()],
			[season(), Infinity],
		])
	).filter((p) => p.draft.round === round && p.draft.pick === pick);
	return p;
};
const onClock = async (room: MemoryRoom, tid: number) => {
	const till = Date.now() + DAY;
	while ((await next()).tid !== tid) {
		const { nextAt } = await server(room).wake();
		if ((await next()).tid !== tid) {
			vi.setSystemTime(nextAt!);
			assert(Date.now() < till, "It's stuck");
		}
	}
	await server(room).wake();
	return next();
};
const same = async (room: MemoryRoom) =>
	assert.equal(await differing(room, await sharedRows()), 0);

test("the lottery and the draft are at their hour, and each pick has its time", async () => {
	const room = await roomAt(atLottery);
	const lottery = () => idb.merged.draftLotteryResults.get(season());
	await server(room).wake();
	assert.deepInclude(step(room), { till: LOTTERY, starts: "lottery" });
	// (Everybody being ready doesn't start it early.)
	room.ready = allReady(5);
	await runTill(room, LOTTERY - MINUTE);
	assert.isUndefined(await lottery());
	await runTill(room, LOTTERY + 1000);
	const { result } = (await lottery())!;
	assert.equal(g.get("phase"), PHASE.DRAFT_LOTTERY);
	assert.deepInclude(step(room), { till: DRAFT, starts: "draft" });
	await runTill(room, DRAFT - MINUTE);
	assert.equal(g.get("phase"), PHASE.DRAFT_LOTTERY);
	await runTill(room, DRAFT + 1000);
	assert.equal(g.get("phase"), PHASE.DRAFT);
	assert.deepEqual((await lottery())!.result, result);

	let last = DRAFT;
	while (g.get("phase") === PHASE.DRAFT) {
		const [dp] = await getOrder();
		if (dp) {
			last = Date.now();
		}
		const { nextAt } = await server(room).wake();
		assert(Date.now() < DRAFT + 3 * HOUR, "It's stuck");
		vi.setSystemTime(nextAt!);
	}
	// (60 picks: the open teams' 5 seconds each, the GMs' 2 minutes.)
	const took = last - DRAFT;
	assert.isAbove(took, 6 * MINUTE);
	assert.isBelow(took, 60 * 2 * MINUTE);
	assert.equal((await getOrder()).length, 0);
	await same(room);
}, 60_000);

test("a GM's board picks for them, and then the CPU's way", async () => {
	const room = await roomAt(atDraft, ALWAYS);
	const { pid } = (await undrafted()).at(-1)!;
	const ranked = room.move(0, "main.draftBoardSet", [pid]);
	const bad = room.move(1, "main.draftBoardSet", "x");
	await server(room).wake();
	assert.isUndefined(room.why(ranked));
	assert.isString(room.why(bad));
	const dp = await onClock(room, 0);
	const till = step(room)!.till;
	assert.closeTo(till, Date.now() + 2 * MINUTE, 10_000);
	await runTill(room, till - 1000);
	assert.equal((await next()).dpid, dp.dpid);
	await runTill(room, till + 1000);
	assert.equal((await pickedAt(dp))!.pid, pid);
	// (And whoever has no board gets somebody all the same.)
	const other = await onClock(room, 1);
	await runTill(room, step(room)!.till + 1000);
	assert.equal((await pickedAt(other))!.draft.tid, 1);
	await same(room);
}, 60_000);

test("its clock runs in its hours only, and each round has its time", async () => {
	const room = await roomAt(atDraft, {
		draftPickTime: [120, null],
		draftClock: "20:00-21:30 America/New_York",
	});
	const dp = await onClock(room, 0);
	const at8 = START + HOUR;
	// (Half an hour is left for the next evening.)
	assert.equal(step(room)!.till, at8 + DAY + 30 * MINUTE);
	assert.equal(step(room)!.opens, at8);
	await runTill(room, at8 + 2 * HOUR);
	assert.equal((await next()).dpid, dp.dpid);
	await runTill(room, at8 + DAY + 31 * MINUTE);
	assert(await pickedAt(dp));
	await runTill(room, START + 20 * DAY);
	const waiting = await next();
	assert.equal(waiting.round, 2);
	assert.include(GMS, waiting.tid);
	assert.isUndefined(step(room));
	const [p] = await undrafted();
	const picked = room.move(waiting.tid, "main.draftUser", p!.pid);
	await server(room).wake();
	assert.isUndefined(room.why(picked));
	assert.equal((await pickedAt(waiting))!.pid, p!.pid);
}, 60_000);

test("a skipped pick is its GM's to make later, and comes back in the end", async () => {
	const room = await roomAt(atDraft, { draftTimeOut: "skip" });
	const mine = await onClock(room, 0);
	await runTill(room, step(room)!.till + 1000);
	assert.isUndefined(await pickedAt(mine));
	const theirs = await onClock(room, 1);
	const [p] = await undrafted();
	const late = room.move(0, "main.draftUser", p!.pid);
	await server(room).wake();
	assert.isUndefined(room.why(late));
	assert.equal((await pickedAt(mine))!.pid, p!.pid);
	assert.equal((await next()).dpid, theirs.dpid);
	const notMine = room.move(0, "main.draftUser", (await undrafted())[0]!.pid);
	await server(room).wake();
	assert.isString(room.why(notMine));

	// Nobody else comes: theirs are the last to be made.
	while (g.get("phase") === PHASE.DRAFT) {
		await runTill(room, Date.now() + 10 * MINUTE);
		assert(Date.now() < START + DAY, "It's stuck");
	}
	assert.equal((await pickedAt(theirs))!.draft.tid, 1);
	assert.equal((await getOrder()).length, 0);
	await same(room);
}, 60_000);

test("a mod pauses it, picks for a team and takes a pick back", async () => {
	const room = await roomAt(atDraft, ALWAYS);
	const dp = await onClock(room, 0);
	vi.setSystemTime(Date.now() + MINUTE);
	const refused = [
		room.move(1, "main.draftPause", true),
		room.move(1, "main.draftTakeBack"),
		room.move(1, "main.draftPickFor", { dpid: dp.dpid, pid: 0 }),
		room.move(1, "main.draftLottery"),
	];
	const paused = mod(room, "draftPause", true);
	await server(room).wake();
	for (const id of refused) {
		assert.equal(room.why(id), "Only a commissioner or mod can do that.");
	}
	assert.isUndefined(room.why(paused));
	assert.isUndefined(step(room));
	const [p, q] = await undrafted();
	const held = room.move(0, "main.draftUser", p!.pid);
	await runTill(room, Date.now() + DAY);
	assert.equal(room.why(held), "The draft is paused.");
	assert.equal((await next()).dpid, dp.dpid);

	// It goes on with the minute that was left, and one given on top.
	mod(room, "draftPause", false);
	await server(room).wake();
	assert.closeTo(step(room)!.till, Date.now() + MINUTE, 2000);
	room.send({ name: "moreTime", param: undefined, uid: "mod" });
	await server(room).wake();
	assert.closeTo(step(room)!.till, Date.now() + 3 * MINUTE, 2000);

	const forThem = mod(room, "draftPickFor", { dpid: dp.dpid, pid: p!.pid });
	await server(room).wake();
	assert.isUndefined(room.why(forThem));
	assert.equal((await pickedAt(dp))!.pid, p!.pid);
	assert.equal((await pickedAt(dp))!.draft.tid, 0);
	const back = mod(room, "draftTakeBack");
	await server(room).wake();
	assert.isUndefined(room.why(back));
	assert.equal((await next()).dpid, dp.dpid);
	assert.equal((await idb.cache.players.get(p!.pid))!.tid, PLAYER.UNDRAFTED);
	assert.isUndefined(step(room));
	// (Paused or not, a mod can pick for them.)
	mod(room, "draftPickFor", { dpid: dp.dpid, pid: q!.pid });
	await server(room).wake();
	assert.equal((await pickedAt(dp))!.pid, q!.pid);
	assert.equal(g.get("draftNow"), "paused");

	// And an open team is on the clock as it goes on.
	while (GMS.includes((await next()).tid)) {
		mod(room, "draftPickFor", {
			dpid: (await next()).dpid,
			pid: (await undrafted())[0]!.pid,
		});
		await server(room).wake();
	}
	const left = (await getOrder()).length;
	mod(room, "draftPause", false);
	await runTill(room, Date.now() + 30_000);
	assert.isBelow((await getOrder()).length, left);
	await same(room);
}, 60_000);

test("two at its buttons at once do one thing, and to the pick they saw", async () => {
	const room = await roomAt(atDraft, ALWAYS);
	const dp = await onClock(room, 0);
	const [p, q] = await undrafted();
	const pickFor = async (pid: number) => {
		mod(room, "draftPickFor", { dpid: (await next()).dpid, pid });
		await server(room).wake();
	};
	await pickFor(p!.pid);
	const after = await next();
	const takeBack = () => mod(room, "draftTakeBack", p!.pid);
	const said = (id: string) => {
		const answer = room.answer(id);
		return answer.ok ? answer.said?.map(({ text }) => text) : undefined;
	};
	const tooLate = ["That isn't the last pick any more."];
	const [first, second] = [takeBack(), takeBack()];
	await server(room).wake();
	assert.isUndefined(said(first));
	assert.deepEqual(said(second), tooLate);
	assert.equal((await next()).dpid, dp.dpid);

	// Somebody else has picked since: nothing is taken back, and it stands still.
	await pickFor(p!.pid);
	mod(room, "draftPause", false);
	await pickFor(q!.pid);
	const late = takeBack();
	await server(room).wake();
	assert.deepEqual(said(late), tooLate);
	assert.equal((await pickedAt(dp))!.pid, p!.pid);
	assert.equal((await pickedAt(after))!.pid, q!.pid);
	assert.equal(g.get("draftNow"), "paused");
	await same(room);

	// More time for a pick that is in.
	mod(room, "draftPause", false);
	const theirs = await onClock(room, 1);
	const { key, till } = step(room)!;
	const more = (param: unknown) =>
		room.send({ name: "moreTime", param, uid: "mod" });
	const old = more("the one before");
	await server(room).wake();
	assert.equal(room.why(old), "It has gone on since.");
	assert.equal(step(room)!.till, till);
	const right = more(key);
	await server(room).wake();
	assert.isUndefined(room.why(right));
	assert.closeTo(step(room)!.till, till + 2 * MINUTE, 2000);

	// A commissioner's own pick, once it isn't theirs.
	const [r] = await undrafted();
	const notTheirs = room.call("main", "draftUser", r!.pid, { tid: 2 });
	await server(room).wake();
	assert.equal(room.why(notTheirs), "It isn't your pick.");
	assert.equal((await next()).dpid, theirs.dpid);
}, 60_000);

test("or it starts when everybody is ready, or when one of them starts it", async () => {
	const ready = await roomAt(atLottery, { draftStart: "ready" });
	await server(ready).wake();
	assert.equal(step(ready)!.till, START + DAY);
	ready.ready = allReady(1);
	await server(ready).wake();
	assert(await idb.merged.draftLotteryResults.get(season()));
	assert.equal(g.get("phase"), PHASE.DRAFT_LOTTERY);
	ready.ready = allReady(2);
	await server(ready).wake();
	assert.equal(g.get("phase"), PHASE.DRAFT);

	vi.setSystemTime(START);
	const manual = await roomAt(atLottery, { draftStart: "manual" });
	manual.ready = allReady(5);
	await runTill(manual, START + 9 * DAY);
	assert.equal(g.get("phase"), PHASE.DRAFT_LOTTERY);
	assert.isUndefined(step(manual));
	const lottery = mod(manual, "draftLottery");
	await server(manual).wake();
	assert.isUndefined(manual.why(lottery));
	assert(await idb.merged.draftLotteryResults.get(season()));
}, 60_000);

test("a fantasy draft goes by the same settings", async () => {
	const room = await roomAt(atFantasy, { numPlayersOnCourt: 5 } as any);
	await server(room).wake();
	assert.deepInclude(step(room), { till: LOTTERY, starts: "draft" });
	const order = await getOrder();
	await runTill(room, LOTTERY - 1000);
	assert.equal((await getOrder()).length, order.length);
	mod(room, "draftPause", true);
	await runTill(room, LOTTERY + 2 * MINUTE);
	assert.equal((await getOrder()).length, order.length);
	mod(room, "draftPause", false);
	const mine = await onClock(room, 2);
	assert.closeTo(step(room)!.till, Date.now() + 2 * MINUTE, 10_000);
	const free = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	);
	const p = free.toSorted((a, b) => b.value - a.value)[0]!;
	const picked = room.move(2, "main.draftUser", p.pid);
	await server(room).wake();
	assert.isUndefined(room.why(picked));
	assert.equal((await idb.cache.players.get(p.pid))!.tid, 2);
	assert.notEqual((await next()).dpid, mine.dpid);
	await same(room);
}, 60_000);

test("a GM's board for a fantasy draft is there to see", async () => {
	const room = await roomAt(atFantasy);
	await server(room).wake();
	const free = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	);
	const pids = free
		.toSorted((a, b) => b.value - a.value)
		.slice(0, 5)
		.map(({ pid }) => pid);
	const set = room.move(2, "main.draftBoardSet", pids);
	await server(room).wake();
	assert.isUndefined(room.why(set));
	await league.setGameAttributes({ userTid: 2 });
	setupOwnBoards({
		subscribeOwnBoards: (tid: number, onChange: (boards: object) => void) => {
			onChange({ draft: room.picks[`team${tid}`] });
			return () => {};
		},
	} as unknown as SyncTransport);
	const board = await draftBoardView();
	teardownOwnBoards();
	assert.isTrue(board!.known);
	assert.deepEqual(
		board!.players.map(({ pid }) => pid),
		pids,
	);
}, 60_000);

test("every setting of it is a mod's, and nothing that isn't one", async () => {
	const room = await roomAt(atDraft);
	const set = (settings: object) =>
		mod(room, "updateGameAttributesGodMode", settings);
	const good = set({
		draftStart: "manual",
		draftStartTime: "21:30 Europe/London",
		draftPickTime: [5, null],
		draftClock: "",
		draftTimeOut: "cpu",
		draftCpuSeconds: 1,
		draftTrades: false,
		draftType: "random",
	});
	const bad = [
		set({ draftPickTime: [] }),
		set({ draftPickTime: [-1] }),
		set({ draftStartTime: "25:00" }),
		set({ draftClock: "8-9" }),
		set({ draftTimeOut: "later" }),
		set({ draftTrades: true, salaryCap: 1 }),
	];
	await server(room).wake();
	assert.isUndefined(room.why(good));
	for (const id of bad) {
		assert.isString(room.why(id), JSON.stringify(room.orders.get(id)!.param));
	}
	assert.deepEqual(g.get("draftPickTime"), [5, null]);
	const picks = (await idb.cache.draftPicks.getAll()).filter(
		(dp) => dp.season === season() + 1,
	);
	const side = (tid: number) => ({
		tid,
		pids: [],
		pidsExcluded: [],
		dpids: [picks.find((dp) => dp.tid === tid)!.dpid],
		dpidsExcluded: [],
	});
	const offer = room.move(0, "main.proposeTrade", false, undefined, {
		trade: [side(0), side(1)],
	});
	await server(room).wake();
	const { value } = room.answer(offer) as { value: string };
	assert.include(
		JSON.stringify(deserializeChangeset(await decompressSerialized(value))),
		"during the draft",
	);
}, 60_000);
