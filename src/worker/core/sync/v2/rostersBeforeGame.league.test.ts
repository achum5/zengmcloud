import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE, PLAYER } from "../../../../common/constants.ts";
import { makeSeededRandom } from "../../../../common/random.ts";
import { createArenaLeague } from "../../../../test/arena/runLeague.ts";
import {
	captureWrites,
	copyInto,
	differences,
	dump,
	loadLeague,
} from "../../../../test/twoDevices.ts";
import { changeTracker } from "../../../db/changeTracker.ts";
import { connectLeague, idb } from "../../../db/index.ts";
import { g } from "../../../util/index.ts";
import { userControlsTeam } from "../../../util/userControlsTeam.ts";
import { getContractDemand } from "../../contract/index.ts";
import { game, phase, player, season } from "../../index.ts";
import { setAfterActionHook } from "../afterActionHook.ts";
import { captureChangeset } from "../changeset.ts";
import { decompressSerialized, deserializeChangeset } from "../serialize.ts";
import type { ChangesetEntry } from "../types.ts";
import { applyVersionedChangeset, readAppliedVersion } from "./applyVersion.ts";
import type { TurnedDown } from "./moves.ts";
import { firstPart } from "./payloadParts.ts";
import { APPLIED_VERSION_KEY } from "./protocol.ts";

// THE ROSTERS PUT RIGHT BEFORE A GAME are a change of their own: when somebody
// else moved one of those players at the same moment, the game that was played
// stands.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;
const FIRST = 9951;
const SECOND = 9952;

type Entry = Omit<ChangesetEntry, "seq">;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(29);
	(idb as any).league = undefined;
	await createArenaLeague(FIRST);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await captureWrites(() => game.play(1, conditions));
}, 120_000);

afterAll(() => {
	Math.random = realRandom;
	changeTracker.disable();
	changeTracker.reset();
	setAfterActionHook(undefined);
});

const roster = (tid: number) =>
	idb.cache.players.indexGetAll("playersByTid", tid);

// What `action` does here, change by change, as it waits to go up.
const inLine = async (authorId: string, action: () => Promise<unknown>) => {
	const entries: Entry[] = [];
	const take = async (type: string, name: string) => {
		const { changes, before, undo } = await captureChangeset();
		if (changes.length > 0) {
			entries.push({
				id: `${authorId}${entries.length}`,
				authorId,
				action: `${type}.${name}`,
				changeset: { changes },
				before,
				undo,
			});
		}
		return true;
	};
	changeTracker.enable();
	changeTracker.reset();
	setAfterActionHook(take);
	await changeTracker.runCaptured(action);
	await take("main", "releasePlayer");
	changeTracker.disable();
	return entries;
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

test("a player let go before a game, who went elsewhere first: only that is taken back", async () => {
	const [today] = await season.getSchedule(true);
	const { gid, homeTid, awayTid } = today!;
	const elsewhere = (await idb.cache.teams.getAll()).find(
		({ tid }) => tid !== homeTid && tid !== awayTid && !userControlsTeam(tid),
	)!.tid;
	assert.isFalse(userControlsTeam(homeTid));
	const max = g.get("maxRosterSize");
	for (const tid of [homeTid, elsewhere]) {
		for (const p of (await roster(PLAYER.FREE_AGENT)).slice(
			0,
			max + 1 - (await roster(tid)).length,
		)) {
			await player.sign(p, tid, getContractDemand(p), PHASE.REGULAR_SEASON);
			await idb.cache.players.put(p);
		}
		assert.lengthOf(await roster(tid), max + 1);
	}
	await idb.cache.flush();
	const other = await connectLeague(SECOND);
	await copyInto(idb.league, other);
	other.close();

	const mine = await inLine("mine", () => game.play(1, conditions, gid));
	assert.deepEqual(
		mine.map(({ action }) => action),
		["main.rosterSizes", "playMenu.simGame"],
	);
	const [rosters, played] = mine as [Entry, Entry];
	// A move, not a part of the sim.
	assert.isDefined(rosters.before);
	assert.isUndefined(rosters.undo);
	assert.isDefined(played.undo);
	// Of the team that plays. The other one's are for its own game.
	assert.lengthOf(await roster(homeTid), max);
	assert.lengthOf(await roster(elsewhere), max + 1);
	const gone = rosters.changeset.changes.find(
		({ store }) => store === "players",
	)!.id as number;
	assert.strictEqual(
		(await idb.cache.players.get(gone))!.tid,
		PLAYER.FREE_AGENT,
	);

	// Somebody else moves him in the same second, and is first.
	await loadLeague(SECOND);
	const [theirs] = await inLine("theirs", async () => {
		await player.release((await idb.cache.players.get(gone))!, false);
	});
	await idb.cache.flush();
	const theirVersion = await asVersion(theirs!);

	await loadLeague(FIRST);
	let waiting = mine;
	const takenBack: TurnedDown[] = [];
	await applyVersionedChangeset(theirVersion, undefined, {
		entries: waiting,
		save: async (entry) => {
			waiting = waiting.map((old) => (old.id === entry.id ? entry : old));
		},
		takenBack: async (move) => {
			takenBack.push(move);
			waiting = waiting.filter(({ id }) => id !== move.entry.id);
		},
	});
	assert.deepEqual(
		takenBack.map(({ entry }) => entry.action),
		["main.rosterSizes"],
	);
	assert.deepEqual(
		waiting.map(({ action }) => action),
		["playMenu.simGame"],
	);
	assert.isDefined(await idb.cache.games.get(gid));
	const version = await asVersion(waiting[0]!);
	await idb.cache.flush();
	const onFirst = await dump(idb.league);

	// And everybody has it.
	await loadLeague(SECOND);
	await idb.league.put("gameAttributes", {
		key: APPLIED_VERSION_KEY,
		value: theirVersion.version,
	} as any);
	await applyVersionedChangeset(version);
	await idb.cache.flush();
	assert.isDefined(await idb.cache.games.get(gid));
	assert.deepEqual(
		differences(onFirst, await dump(idb.league)).filter(
			(line) => !line.includes(APPLIED_VERSION_KEY),
		),
		[],
	);
}, 60_000);

test("nothing to put right, nothing sent for it", async () => {
	const [today] = await season.getSchedule(true);
	const mine = await inLine("mine", () => game.play(1, conditions, today!.gid));
	assert.deepEqual(
		mine.map(({ action }) => action),
		["playMenu.simGame"],
	);
});

test("two devices adding a feat and a player at the same moment", async () => {
	const add = async (lid: number) => {
		await loadLeague(lid);
		changeTracker.enable();
		const fid = await idb.cache.playerFeats.add({ gid: lid } as any);
		const free = (await player.genRandomFreeAgent()).pid;
		changeTracker.disable();
		changeTracker.reset();
		return { fid, free };
	};
	const mine = await add(FIRST);
	const theirs = await add(SECOND);
	assert.notStrictEqual(mine.fid, theirs.fid);
	assert.notStrictEqual(mine.free, theirs.free);
});
