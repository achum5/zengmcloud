import { afterAll, assert, beforeAll, test } from "vitest";
import { SCHOOL_TID_OFFSET } from "../../../../common/college.ts";
import { makeSeededRandom } from "../../../../common/random.ts";
import { createArenaLeague } from "../../../../test/arena/runLeague.ts";
import {
	copyInto,
	differences,
	dump,
	loadLeague,
} from "../../../../test/twoDevices.ts";
import api from "../../../api/index.ts";
import { changeTracker } from "../../../db/changeTracker.ts";
import { connectLeague, idb } from "../../../db/index.ts";
import { g } from "../../../util/index.ts";
import { contractNegotiation, player } from "../../index.ts";
import { captureChangeset } from "../changeset.ts";
import { decompressSerialized, deserializeChangeset } from "../serialize.ts";
import type { ChangesetEntry } from "../types.ts";
import { applyVersionedChangeset, readAppliedVersion } from "./applyVersion.ts";
import type { TurnedDown } from "./moves.ts";
import { firstPart } from "./payloadParts.ts";
import { APPLIED_VERSION_KEY } from "./protocol.ts";

// TWO GMS MOVE THE SAME PLAYER IN THE SAME SECOND. The first one's move is the
// room's. The other's is taken back on its own device, every record of it, and
// both leagues are the same.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

// What each device keeps for itself.
const PER_DEVICE = [
	APPLIED_VERSION_KEY,
	"userTid",
	"trade ",
	"savedTrades",
	"tradeProposalsSeed",
];
const FIRST = 9981;
const SECOND = 9982;

type Entry = Omit<ChangesetEntry, "seq">;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(29);
	(idb as any).league = undefined;
	await createArenaLeague(FIRST);
	await idb.cache.flush();
}, 120_000);

afterAll(() => {
	Math.random = realRandom;
	changeTracker.disable();
	changeTracker.reset();
});

const asGm = (tid: number) => {
	g.setWithoutSavingToDB("userTid", tid);
	g.setWithoutSavingToDB("userTids", [tid]);
	g.setWithoutSavingToDB("spectator", false);
};

// A move made here, as it waits to go up.
const make = async (id: string, move: () => Promise<unknown>) => {
	changeTracker.enable();
	changeTracker.reset();
	const result = await changeTracker.runCaptured(move);
	if ((result as any)?.accepted === false) {
		assert.fail(`${id}: ${(result as any).message}`);
	}
	const { changes, before } = await captureChangeset();
	changeTracker.disable();
	assert.isDefined(before, `${id}: what it was made from is known`);
	const entry: Entry = {
		id,
		authorId: id,
		action: "main.move",
		changeset: { changes },
		before,
	};
	return { entry, result };
};

// The version a league mate's device gets of it.
const asVersion = async (entry: Entry) => {
	const { serialized, rest } = await firstPart(entry.changeset.changes);
	assert.lengthOf(rest, 0);
	return {
		version: (await readAppliedVersion()) + 1,
		authorId: entry.authorId,
		action: entry.action,
		changeset: deserializeChangeset(await decompressSerialized(serialized)),
		at: 1,
	};
};

const secondDevice = async () => {
	const other = await connectLeague(SECOND);
	await copyInto(idb.league, other);
	other.close();
};

const roster = async (tid: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", tid)).sort(
		(a, b) => b.value - a.value,
	);

// Both devices as they are once the first one's move is the room's.
const race = async (
	first: () => Promise<Entry>,
	second: () => Promise<Entry[]>,
) => {
	await secondDevice();
	await loadLeague(FIRST);
	const won = await first();
	await idb.cache.flush();
	const version = await asVersion(won);
	const onFirst = await dump(idb.league);

	await loadLeague(SECOND);
	let waiting = await second();
	// (Its own flush may have saved the move already.)
	await idb.cache.flush();
	const takenBack: TurnedDown[] = [];
	await applyVersionedChangeset(version, undefined, {
		entries: waiting,
		save: async () => {},
		takenBack: async (move) => {
			takenBack.push(move);
			waiting = waiting.filter((entry) => entry !== move.entry);
		},
	});
	await idb.cache.flush();
	const onSecond = await dump(idb.league);
	const cached = await roster(-1);
	return {
		won,
		version,
		waiting,
		takenBack,
		cached,
		onSecond,
		differ: differences(onFirst, onSecond).filter(
			(line) => !PER_DEVICE.some((text) => line.includes(text)),
		),
	};
};

test("the same free agent", async () => {
	const freeAgents = await roster(-1);
	for (const tid of [3, 4]) {
		// (Room for him.)
		await player.release((await roster(tid)).at(-1)!, false);
	}
	await idb.cache.flush();
	let pid: number | undefined;
	const offers = new Map<number, number>();
	// (One both teams can have.)
	for (const p of freeAgents) {
		offers.clear();
		for (const tid of [3, 4]) {
			asGm(tid);
			const mood = await player.moodInfo(p, tid);
			if (mood.willing && mood.contractAmount <= g.get("minContract")) {
				offers.set(tid, mood.contractAmount);
			}
		}
		if (offers.size === 2) {
			pid = p.pid;
			break;
		}
	}
	assert.isDefined(pid);
	const sign = (tid: number) => async () => {
		asGm(tid);
		const { entry, result } = await make(`gm${tid}`, async () => {
			assert.isNotString(await contractNegotiation.create(pid!, false));
			return api.main.acceptContractNegotiation({
				pid: pid!,
				amount: offers.get(tid)!,
				exp: g.get("season") + 1,
			});
		});
		assert.isNotString(result);
		assert.strictEqual((await idb.cache.players.get(pid!))!.tid, tid);
		return entry;
	};
	const { differ, takenBack } = await race(sign(3), async () => [
		await sign(4)(),
	]);
	assert.lengthOf(takenBack, 1);
	assert.strictEqual(takenBack[0]!.now!.tid, 3);
	assert.strictEqual((await idb.cache.players.get(pid!))!.tid, 3);
	assert.deepEqual(differ, []);
}, 60_000);

const conditions = {} as any;

// `tid` gives `gives` (and its first pick) to `other` for `gets`.
const trades = async (
	id: string,
	tid: number,
	gives: number,
	other: number,
	gets: number,
	readsFirst = async () => {},
) => {
	asGm(tid);
	const [pick] = await idb.cache.draftPicks.indexGetAll("draftPicksByTid", tid);
	const { entry } = await make(id, async () => {
		await readsFirst();
		await api.main.createTrade([
			{
				tid,
				pids: [gives],
				pidsExcluded: [],
				dpids: [pick!.dpid],
				dpidsExcluded: [],
			},
			{
				tid: other,
				pids: [gets],
				pidsExcluded: [],
				dpids: [],
				dpidsExcluded: [],
			},
		]);
		return api.main.proposeTrade(true, conditions);
	});
	assert.strictEqual((await idb.cache.players.get(gets))!.tid, tid);
	return entry;
};

test("a trade for a player who has just gone in another one, and what was done with those who came", async () => {
	await loadLeague(FIRST);
	const theirs = await roster(7);
	const wanted = theirs[2]!.pid;
	const { differ, takenBack, waiting, onSecond } = await race(
		async () => trades("first", 5, (await roster(5))[3]!.pid, 7, wanted),
		async () => {
			const gone = (await roster(6))[3]!.pid;
			const trade = await trades("trade", 6, gone, 7, wanted);
			// Then: a lineup with him in it,
			const lineup = await captureOrder(6);
			// him waived,
			const waived = await waive("waived him", 6, wanted);
			// and somebody waived who was here all along.
			const other = await waive(
				"waived another",
				6,
				(await roster(6)).at(-1)!.pid,
			);
			return [trade, lineup, waived, other];
		},
	);
	assert.deepEqual(
		takenBack.map((move) => move.entry.id),
		["trade", "waived him"],
	);
	assert.deepEqual(
		waiting.map((entry) => entry.id),
		["lineup", "waived another"],
	);
	assert.notInclude(
		waiting[0]!.changeset.changes.map((change) => change.id),
		wanted,
	);

	// Those two then go up, and both leagues are the same.
	assert.isAbove(differ.length, 0);
	const versions = [];
	for (const entry of waiting) {
		versions.push(await asVersion(entry));
	}
	await loadLeague(FIRST);
	// (Its own is version 1 here.)
	await idb.league.put("gameAttributes", {
		key: APPLIED_VERSION_KEY,
		value: 1,
	} as any);
	for (const [i, version] of versions.entries()) {
		await applyVersionedChangeset({ ...version, version: i + 2 });
	}
	await idb.cache.flush();
	assert.deepEqual(
		differences(await dump(idb.league), onSecond).filter(
			(line) => !PER_DEVICE.some((text) => line.includes(text)),
		),
		[],
	);
}, 60_000);

// With the college level on, a trade reads thousands of players who aren't in
// it before it gets to the two teams' seasons. What it moved from used to be
// lost there: it said nothing of it (make checks that it does), so both trades
// stood, and the teams' seasons went up whole, over a game played meanwhile.
test("a trade in a league with thousands of college players", async () => {
	await loadLeague(FIRST);
	const wanted = (await roster(7))[1]!.pid;
	const college = async () => {
		for (let i = 0; i < 9000; i++) {
			changeTracker.noteRead("players", 100_000 + i, {
				pid: 100_000 + i,
				tid: SCHOOL_TID_OFFSET + (i % 300),
			});
		}
	};
	const { takenBack, waiting, version, differ } = await race(
		async () =>
			trades("first", 5, (await roster(5))[4]!.pid, 7, wanted, college),
		async () => [
			await trades("second", 6, (await roster(6))[4]!.pid, 7, wanted, college),
		],
	);
	assert.deepEqual(
		takenBack.map((move) => move.entry.id),
		["second"],
	);
	assert.lengthOf(waiting, 0);
	assert.deepEqual(differ, []);
	// (Only what the trade changed of a team's season.)
	const seasons = version.changeset.changes.filter(
		(change: any) => change.store === "teamSeasons",
	);
	assert.isAbove(seasons.length, 0);
	for (const change of seasons) {
		assert.isDefined(change.paths);
	}
}, 60_000);

const waive = async (id: string, tid: number, pid: number) => {
	asGm(tid);
	const { entry, result } = await make(id, () =>
		api.main.releasePlayer({ pids: [pid] }),
	);
	assert.isNotString(result);
	return entry;
};

const captureOrder = async (tid: number): Promise<Entry> => {
	asGm(tid);
	changeTracker.enable();
	changeTracker.reset();
	const pids = (await roster(tid)).map((p) => p.pid).reverse();
	await changeTracker.runCaptured(async () => {
		await api.main.reorderRosterDrag(pids);
	});
	const { changes, before } = await captureChangeset();
	changeTracker.disable();
	assert.isUndefined(before, "a lineup is not a move");
	return {
		id: "lineup",
		authorId: "lineup",
		action: "main.reorderRosterDrag",
		changeset: { changes },
	};
};
