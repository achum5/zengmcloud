import { afterAll, assert, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import { captureChangeset } from "../core/sync/changeset.ts";
import { contractNegotiation, player } from "../core/index.ts";
import { changeTracker } from "../db/changeTracker.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import api from "./index.ts";

// A free agent signed in a shared league: what the signing did to the roster -
// its order too - goes to the league mates with it. The roster used to be put
// in order after the call had returned, which nobody else ever got.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(29);
	(idb as any).league = undefined;
	await createArenaLeague(9971);
}, 120_000);

afterAll(() => {
	Math.random = realRandom;
	changeTracker.disable();
	changeTracker.reset();
});

test("a signing's roster order goes up with it", async () => {
	const tid = g.get("userTid");
	const roster = await idb.cache.players.indexGetAll("playersByTid", tid);
	// (Room for him.)
	const waived = roster.sort((a, b) => a.value - b.value)[0]!;
	await player.release(waived, false);
	const freeAgents = await idb.cache.players.indexGetAll("playersByTid", -1);
	// A roster out of order, on a team that keeps itself sorted: the signing
	// puts everybody back in his place.
	const t = (await idb.cache.teams.get(tid))!;
	t.keepRosterSorted = true;
	await idb.cache.teams.put(t);
	for (const [i, p] of (
		await idb.cache.players.indexGetAll("playersByTid", tid)
	)
		.sort((a, b) => a.value - b.value)
		.entries()) {
		p.rosterOrder = i;
		await idb.cache.players.put(p);
	}
	const orders = async () =>
		new Map(
			(await idb.cache.players.indexGetAll("playersByTid", tid)).map((p) => [
				p.pid,
				p.rosterOrder,
			]),
		);
	const before = await orders();
	let signed: number | undefined;
	changeTracker.enable();
	changeTracker.reset();
	for (const p of freeAgents.sort((a, b) => b.value - a.value)) {
		if (p.pid === waived.pid) {
			continue;
		}
		const mood = await player.moodInfo(p, tid);
		if (!mood.willing || mood.contractAmount > g.get("minContract")) {
			continue;
		}
		const error = await contractNegotiation.create(p.pid, false);
		if (typeof error === "string") {
			continue;
		}
		const result = await changeTracker.runCaptured(() =>
			api.main.acceptContractNegotiation({
				pid: p.pid,
				amount: mood.contractAmount,
				exp: g.get("season") + 1,
			}),
		);
		if (typeof result !== "string") {
			signed = p.pid;
			break;
		}
	}
	assert.isDefined(signed);

	const sent = new Map(
		(await captureChangeset()).changes
			.filter((change) => change.store === "players" && change.type === "put")
			.map((change) => [change.id, structuredClone(change.value)]),
	);
	assert.strictEqual(sent.get(signed!)?.tid, tid);
	// Anything the call had left to do has had its time.
	await new Promise((resolve) => setTimeout(resolve, 200));
	const moved = [...(await orders())].filter(
		([pid, order]) => order !== before.get(pid),
	);
	assert.isAbove(moved.length, 1, "others moved to make way for him");
	for (const [pid, order] of moved) {
		assert.strictEqual(sent.get(pid)?.rosterOrder, order, `player ${pid}`);
	}
	assert.strictEqual(changeTracker.size(), 0);
}, 60_000);
