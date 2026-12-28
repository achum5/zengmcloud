import { afterAll, assert, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../../../common/random.ts";
import { createArenaLeague } from "../../../../test/arena/runLeague.ts";
import {
	copyInto,
	differences,
	dump,
	loadLeague,
} from "../../../../test/twoDevices.ts";
import { changeTracker } from "../../../db/changeTracker.ts";
import { connectLeague, idb } from "../../../db/index.ts";
import { g } from "../../../util/index.ts";
import { firstPick } from "../../collegeLevel/carousel.ts";
import { schoolTaken } from "../../collegeLevel/schoolTaken.ts";
import { league } from "../../index.ts";
import { captureChangeset } from "../changeset.ts";
import { decompressSerialized, deserializeChangeset } from "../serialize.ts";
import type { ChangesetEntry } from "../types.ts";
import { applyVersionedChangeset, readAppliedVersion } from "./applyVersion.ts";
import { firstPart } from "./payloadParts.ts";
import { APPLIED_VERSION_KEY } from "./protocol.ts";

// TWO DEVICES CHANGE THE SAME LIST IN THE SAME SECOND (mergeRows.ts). Whichever
// is the room's first, both changes are in both leagues.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const START = 9941;
const FIRST = 9942;
const SECOND = 9943;

type Entry = Omit<ChangesetEntry, "seq">;
type Doing = { by: "gm" | "sim"; act: () => Promise<unknown> };

const openLeague = async (lid: number) => {
	// (What a league has no row of stays in g from the one before.)
	g.setWithoutSavingToDB("collegeUserSids", undefined);
	await loadLeague(lid);
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(29);
	(idb as any).league = undefined;
	await createArenaLeague(START);
	await idb.cache.flush();
}, 120_000);

afterAll(() => {
	Math.random = realRandom;
	changeTracker.disable();
	changeTracker.reset();
});

// As it waits to go up.
const inLine = async (id: string, { by, act }: Doing): Promise<Entry> => {
	changeTracker.enable();
	changeTracker.reset();
	if (by === "sim") {
		changeTracker.beginSim();
		await act();
		changeTracker.endSim();
	} else {
		await changeTracker.runCaptured(act);
	}
	const { changes, before, undo, was } = await captureChangeset();
	changeTracker.disable();
	return {
		id,
		authorId: id,
		action: by === "sim" ? "playMenu.simGame" : "main.gm",
		changeset: { changes },
		before,
		undo,
		was,
	};
};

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

const freshPair = async () => {
	for (const lid of [FIRST, SECOND]) {
		await openLeague(START);
		const other = await connectLeague(lid);
		await copyInto(idb.league, other);
		other.close();
	}
};

// `one` is the room's first, and `two` was done without it. `check` in both
// leagues, which are the same.
const race = async (one: Doing, two: Doing, check: () => Promise<void>) => {
	await freshPair();
	await openLeague(FIRST);
	const first = await inLine("one", one);
	const firstVersion = await asVersion(first);
	await idb.cache.flush();

	await openLeague(SECOND);
	let waiting = await inLine("two", two);
	await applyVersionedChangeset(firstVersion, undefined, {
		entries: [waiting],
		save: async (entry) => {
			waiting = structuredClone(entry);
		},
	});
	await check();
	const secondVersion = await asVersion(waiting);
	await idb.cache.flush();
	const onSecond = await dump(idb.league);

	await openLeague(FIRST);
	await idb.league.put("gameAttributes", {
		key: APPLIED_VERSION_KEY,
		value: firstVersion.version,
	} as any);
	await applyVersionedChangeset(secondVersion);
	await check();
	await idb.cache.flush();
	assert.deepEqual(
		differences(await dump(idb.league), onSecond).filter(
			// (Each device's own.)
			(line) =>
				!line.includes(APPLIED_VERSION_KEY) && !line.includes("userSid"),
		),
		[],
	);
};

const both = async (one: Doing, two: Doing, check: () => Promise<void>) => {
	await race(one, two, check);
	await race(two, one, check);
};

// (As coaching a school does: collegeLevel/recruiting.ts.)
const pick = (sid: number): Doing => ({
	by: "gm",
	act: () =>
		league.setGameAttributes({
			collegeUserSids: [...(g.get("collegeUserSids") ?? []), sid],
			userSid: sid,
			userSidHistory: [{ start: g.get("season"), sid }],
		}),
});
const coached = async () =>
	(await idb.cache.gameAttributes.get("collegeUserSids"))!.value as number[];

// The schools coached before (undefined: nothing was ever saved of it).
const startWith = async (before: number[] | undefined) => {
	await openLeague(START);
	await idb.cache.gameAttributes.delete("collegeUserSids");
	if (before) {
		await idb.cache.gameAttributes.put({
			key: "collegeUserSids",
			value: before,
		});
	}
	await idb.cache.flush();
	await openLeague(START);
};

test("two GMs each pick a school", async () => {
	// The league's first two, and two more.
	for (const before of [undefined, [3]]) {
		await startWith(before);
		await both(pick(8), pick(11), async () => {
			assert.sameMembers(await coached(), [...(before ?? []), 8, 11]);
			assert.sameMembers(g.get("collegeUserSids")!, [...(before ?? []), 8, 11]);
		});
	}
}, 60_000);

test("one picked as soon as a league mate's has come in", async () => {
	await startWith([3]);
	await freshPair();
	await openLeague(FIRST);
	const version = await asVersion(await inLine("one", pick(8)));
	await openLeague(SECOND);
	await applyVersionedChangeset(version);
	// (Before the screen has been told.)
	await pick(11).act();
	assert.sameMembers(await coached(), [3, 8, 11]);
}, 60_000);

test("two GMs pick the same school: it is the first one's", async () => {
	await startWith([3]);
	await freshPair();
	await openLeague(FIRST);
	const version = await asVersion(await inLine("one", pick(8)));
	await openLeague(SECOND);
	let waiting = await inLine("two", pick(8));
	assert.strictEqual(g.get("userSid"), 8);
	const taken: number[] = [];
	await applyVersionedChangeset(version, undefined, {
		entries: [waiting],
		save: async (entry) => {
			waiting = structuredClone(entry);
		},
		schoolTaken: async (sid) => {
			taken.push(sid);
			await schoolTaken(sid);
		},
	});
	assert.deepEqual(taken, [8]);
	assert.isUndefined(g.get("userSid"));
	assert.isTrue(firstPick());
	assert.sameMembers(await coached(), [3, 8]);
	// What it still sends takes nothing from the first one.
	const own = waiting.changeset.changes.find(
		({ id }) => id === "collegeUserSids",
	);
	assert.sameMembers((own!.value as { value: number[] }).value, [3, 8]);
}, 60_000);

test("two coaches after the same recruit", async () => {
	await openLeague(START);
	const pid = (await idb.cache.players.getAll())[0]!.pid;
	const p = (await idb.cache.players.get(pid))!;
	(p as any).recruit = { suitors: [{ sid: 1, interest: 5 }] };
	await idb.cache.players.put(p);
	await idb.cache.flush();
	const goAfter = (sid: number): Doing => ({
		by: "gm",
		act: async () => {
			const him = (await idb.cache.players.get(pid)) as any;
			him.recruit.suitors.push({ sid, interest: 1 });
			him.recruit.coached = { ...him.recruit.coached, [sid]: { effort: 0 } };
			await idb.cache.players.put(him);
		},
	});
	await both(goAfter(4), goAfter(6), async () => {
		const { recruit } = (await idb.cache.players.get(pid)) as any;
		assert.sameMembers(
			recruit.suitors.map(({ sid }: { sid: number }) => sid),
			[1, 4, 6],
		);
		assert.hasAllKeys(recruit.coached, ["4", "6"]);
	});
}, 60_000);

test("a bet placed as a game pays out that team's other one", async () => {
	await openLeague(START);
	const bet = (betID: number, stake: number) =>
		({ betID, placedAt: betID, stake, decimalOdds: 3 }) as any;
	const t = (await idb.cache.teams.get(2))!;
	t.sportsbook = { balance: 900, bets: [bet(1, 100)], history: [] };
	await idb.cache.teams.put(t);
	await idb.cache.flush();
	const places: Doing = {
		by: "gm",
		act: async () => {
			const team = (await idb.cache.teams.get(2))!;
			team.sportsbook!.balance -= 50;
			team.sportsbook!.bets!.push(bet(2, 50));
			await idb.cache.teams.put(team);
		},
	};
	const paysOut: Doing = {
		by: "sim",
		act: async () => {
			const team = (await idb.cache.teams.get(2))!;
			team.sportsbook = {
				balance: team.sportsbook!.balance + 300,
				bets: [],
				history: [{ ...bet(1, 100), result: "won" }],
			};
			await idb.cache.teams.put(team);
		},
	};
	await both(places, paysOut, async () => {
		const { balance, bets, history } = (await idb.cache.teams.get(2))!
			.sportsbook!;
		assert.strictEqual(balance, 1150);
		assert.deepEqual(
			bets!.map(({ betID }) => betID),
			[2],
		);
		assert.deepEqual(
			history!.map(({ betID }) => betID),
			[1],
		);
	});
}, 60_000);
