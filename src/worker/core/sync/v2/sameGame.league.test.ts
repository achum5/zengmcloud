import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../../common/constants.ts";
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
import api from "../../../api/index.ts";
import { connectLeague, idb } from "../../../db/index.ts";
import { game, phase, season } from "../../index.ts";
import { setAfterActionHook } from "../afterActionHook.ts";
import { captureChangeset, type CapturedChangeset } from "../changeset.ts";
import { decompressSerialized, deserializeChangeset } from "../serialize.ts";
import type { ChangesetEntry } from "../types.ts";
import { applyVersionedChangeset } from "./applyVersion.ts";
import type { TurnedDown } from "./moves.ts";
import { firstPart } from "./payloadParts.ts";
import { APPLIED_VERSION_KEY } from "./protocol.ts";

// THE SAME GAME PLAYED ON TWO DEVICES: a phone that lost its line before its
// result got out, and the league, which couldn't wait. The first result in the
// room is the game, and the other device ends up with the league exactly as if
// it had never played it - whatever else it did since stays.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;
const PER_DEVICE = [APPLIED_VERSION_KEY];
const START = 9941;
const LEAGUE = 9942;
const PHONE = 9943;

// Which version both devices have.
const START_VERSION = 0;

type Entry = Omit<ChangesetEntry, "seq">;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(31);
	(idb as any).league = undefined;
	await createArenaLeague(START);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await captureWrites(() => game.play(3, conditions));
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	setAfterActionHook(undefined);
	changeTracker.disable();
	changeTracker.reset();
});

// Both devices as the league stands.
const twoDevices = async () => {
	for (const lid of [LEAGUE, PHONE]) {
		await loadLeague(START);
		const other = await connectLeague(lid);
		await copyInto(idb.league, other);
		other.close();
	}
};

let ids = 0;
const queued = (
	action: string,
	{ changes, before, undo, lost }: CapturedChangeset,
): Entry => {
	assert.isUndefined(lost);
	// (As the queue has it: a copy of its own.)
	return structuredClone({
		id: `${++ids}`,
		authorId: "phone",
		action,
		changeset: { changes },
		...(before ? { before } : {}),
		...(undo ? { undo } : {}),
	});
};

// What an action on the loaded device leaves waiting to go up.
const act = async (action: string, run: () => Promise<unknown>) => {
	const entries: Entry[] = [];
	const take = async () => {
		const captured = await captureChangeset();
		if (captured.changes.length > 0) {
			entries.push(queued(action, captured));
		}
		return true;
	};
	changeTracker.enable();
	changeTracker.reset();
	setAfterActionHook(take);
	await changeTracker.runCaptured(run);
	await take();
	changeTracker.disable();
	await idb.cache.flush();
	return entries;
};
const playDays = (days: number) =>
	act("playMenu.sim", () => game.play(days, conditions));
const playGame = (gid: number) =>
	act("playMenu.simGame", () => game.play(1, conditions, gid));

const asVersions = async (entries: Entry[], version = START_VERSION) => {
	const versions = [];
	for (const entry of entries) {
		const { serialized, rest } = await firstPart(entry.changeset.changes);
		assert.lengthOf(rest, 0);
		versions.push({
			version: ++version,
			authorId: "league",
			action: entry.action,
			changeset: deserializeChangeset(await decompressSerialized(serialized)),
			at: 1,
		});
	}
	return versions;
};

// The league's results land on the phone, under what it has waiting.
const landOnPhone = async (
	versions: Awaited<ReturnType<typeof asVersions>>,
	waiting: Entry[],
) => {
	await loadLeague(PHONE);
	let left = waiting;
	const takenBack: TurnedDown[] = [];
	for (const version of versions) {
		await applyVersionedChangeset(version, undefined, {
			entries: left,
			save: async (entry) => {
				left = left.map((other) => (other.id === entry.id ? entry : other));
			},
			takenBack: async (move) => {
				left = left.filter((other) => other.id !== move.entry.id);
				takenBack.push(move);
			},
		});
	}
	await idb.cache.flush();
	return { left, takenBack };
};

const dumpOf = async (lid: number) => {
	await loadLeague(lid);
	return dump(idb.league);
};
const apart = async () =>
	differences(await dumpOf(LEAGUE), await dumpOf(PHONE)).filter(
		(line) => !PER_DEVICE.some((text) => line.includes(text)),
	);

test("a game: the phone's goes, what its GM did after it stays", async () => {
	await twoDevices();
	await loadLeague(LEAGUE);
	const [today] = await season.getSchedule(true);
	const gid = today!.gid;
	const versions = await asVersions(await playGame(gid));

	await loadLeague(PHONE);
	const waiting = await playGame(gid);
	assert.lengthOf(waiting, 1);
	const [star] = await idb.cache.players.indexGetAll(
		"playersByTid",
		today!.homeTid,
	);
	waiting.push(
		...(await act("main.updatePlayingTime", () =>
			api.main.updatePlayingTime({ pid: star!.pid, ptModifier: 0.75 }),
		)),
	);
	assert.lengthOf(waiting, 2);
	assert.isAbove((await apart()).length, 20, "two different games");

	const { left, takenBack } = await landOnPhone(versions, waiting);
	assert.deepEqual(
		takenBack.map(({ store, now }) => [store, now?.gid]),
		[["games", gid]],
	);
	assert.deepEqual(
		left.map(({ action }) => action),
		["main.updatePlayingTime"],
	);
	assert.deepEqual(await apart(), [`players ${star!.pid}: differs`]);
	const p = (await idb.league.get("players", star!.pid))!;
	assert.strictEqual(p.ptModifier, 0.75);
	assert.deepEqual(
		p.stats,
		((await dumpOf(LEAGUE)).get("players")!.get(`${star!.pid}`) as any).stats,
	);
}, 120_000);

test("a game the league played some other version later than others", async () => {
	await twoDevices();
	await loadLeague(LEAGUE);
	const [one, two] = await season.getSchedule(true);
	const other = await playGame(one!.gid);
	const same = await playGame(two!.gid);
	const versions = await asVersions([...other, ...same]);

	await loadLeague(PHONE);
	const { left, takenBack } = await landOnPhone(
		versions,
		await playGame(two!.gid),
	);
	assert.lengthOf(left, 0);
	assert.lengthOf(takenBack, 1);
	assert.deepEqual(await apart(), []);
}, 120_000);

test("a day, and the one simmed on top of it", async () => {
	await twoDevices();
	await loadLeague(LEAGUE);
	const versions = await asVersions(await playDays(1));

	await loadLeague(PHONE);
	const waiting = [...(await playDays(1)), ...(await playDays(1))];
	assert.lengthOf(waiting, 2);
	const { left, takenBack } = await landOnPhone(versions, waiting);
	assert.lengthOf(left, 0);
	assert.lengthOf(takenBack, 2);
	assert.deepEqual(await apart(), []);
}, 120_000);

test("a day the league had one game of", async () => {
	await twoDevices();
	await loadLeague(LEAGUE);
	const today = await season.getSchedule(true);
	const versions = await asVersions(await playGame(today.at(-1)!.gid));

	await loadLeague(PHONE);
	const { left } = await landOnPhone(versions, await playDays(1));
	assert.lengthOf(left, 0);
	assert.deepEqual(await apart(), []);
	assert.lengthOf(await season.getSchedule(true), today.length - 1);
}, 120_000);

test("a day the league did something else during stays, on top of it", async () => {
	await twoDevices();
	await loadLeague(LEAGUE);
	const [star] = await idb.cache.players.indexGetAll("playersByTid", 3);
	const versions = await asVersions(
		await act("main.updatePlayingTime", () =>
			api.main.updatePlayingTime({ pid: star!.pid, ptModifier: 1.25 }),
		),
	);

	await loadLeague(PHONE);
	const { left, takenBack } = await landOnPhone(versions, await playDays(1));
	assert.lengthOf(takenBack, 0);
	assert.lengthOf(left, 1);
	assert.strictEqual(
		(await idb.league.get("players", star!.pid))!.ptModifier,
		1.25,
	);
	// And taken back after that, it goes back to the league with it.
	await loadLeague(LEAGUE);
	const day = await asVersions(await playDays(1), versions.length);
	assert.lengthOf((await landOnPhone(day, left)).left, 0);
	assert.deepEqual(await apart(), []);
}, 120_000);

test("every phase of a year, begun on both", async () => {
	await twoDevices();
	let version = START_VERSION;
	for (const next of [
		PHASE.PLAYOFFS,
		PHASE.DRAFT_LOTTERY,
		PHASE.DRAFT,
		PHASE.AFTER_DRAFT,
		PHASE.RESIGN_PLAYERS,
		PHASE.FREE_AGENCY,
		PHASE.PRESEASON,
		PHASE.REGULAR_SEASON,
	] as const) {
		const begin = () =>
			act("playMenu.untilNext", () => phase.newPhase(next, conditions));
		await loadLeague(LEAGUE);
		const versions = await asVersions(await begin(), version);
		version += versions.length;

		await loadLeague(PHONE);
		const waiting = await begin();
		const { left, takenBack } = await landOnPhone(versions, waiting);
		assert.lengthOf(left, 0);
		assert.isAbove(takenBack.length, 0);
		assert.deepEqual(await apart(), [], `phase ${next}`);
	}
}, 240_000);
