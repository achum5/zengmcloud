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
import { captureChangeset, type Changeset } from "../changeset.ts";
import { decompressSerialized, deserializeChangeset } from "../serialize.ts";
import type { ChangesetEntry } from "../types.ts";
import { applyVersionedChangeset, readAppliedVersion } from "./applyVersion.ts";
import { firstPart } from "./payloadParts.ts";
import { APPLIED_VERSION_KEY } from "./protocol.ts";

// TWO LEAGUE MATES EACH PLAY A GAME AT THE SAME MOMENT. One's is the room's
// next version; the other's, waiting to go up, has it land underneath and goes
// up after it. Both games' players come out the same on both devices, with the
// stats and injuries of whichever game they were in.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

// What each device keeps for itself.
const PER_DEVICE = [APPLIED_VERSION_KEY];
const FIRST = 9841;
const SECOND = 9842;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(29);
	(idb as any).league = undefined;
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	changeTracker.disable();
	changeTracker.reset();
});

type Entry = Omit<ChangesetEntry, "seq">;

// A game played here, as it waits to go up.
const playGame = async (authorId: string, gid: number): Promise<Entry> => {
	changeTracker.enable();
	changeTracker.reset();
	const taken: Changeset[] = [];
	const take = async () => {
		const changeset = await captureChangeset();
		if (changeset.changes.length > 0) {
			taken.push(changeset);
		}
		return true;
	};
	setAfterActionHook(take);
	await changeTracker.runCaptured(() => game.play(1, conditions, gid));
	await take();
	changeTracker.disable();
	assert.lengthOf(taken, 1);
	return {
		id: authorId,
		authorId,
		action: "playMenu.simGame",
		changeset: taken[0]!,
	};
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

const currentStats = async () => {
	await idb.cache.flush();
	const out: Record<number, unknown> = {};
	for (const p of await idb.league.getAll("players")) {
		// (As it goes over the wire, where -0 is 0.)
		out[p.pid] = JSON.parse(
			JSON.stringify({ injury: p.injury, stats: p.stats.at(-1) }),
		);
	}
	return out as Record<number, { injury: any; stats: any }>;
};

test("both games' stats and injuries, the same on both devices", async () => {
	await createArenaLeague(FIRST);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await captureWrites(() => game.play(4, conditions));
	const [one, two] = await season.getSchedule(true);
	const other = await connectLeague(SECOND);
	await copyInto(idb.league, other);
	other.close();
	const before = await currentStats();

	const first = await playGame("first", one!.gid);
	const afterFirst = await currentStats();

	await loadLeague(SECOND);
	const second = await playGame("second", two!.gid);
	const afterSecond = await currentStats();
	// The first game is the room's before the second goes up.
	let waiting = second;
	await applyVersionedChangeset(await asVersion(first), undefined, {
		entries: [second],
		save: async (entry) => {
			waiting = entry;
		},
	});
	const version = await asVersion(waiting);
	const onSecond = await currentStats();
	const allOfSecond = await dump(idb.league);

	await loadLeague(FIRST);
	// (Its own game is version 1 here.)
	await idb.league.put("gameAttributes", {
		key: APPLIED_VERSION_KEY,
		value: 1,
	} as any);
	await applyVersionedChangeset(version);
	const onFirst = await currentStats();
	const allOfFirst = await dump(idb.league);

	// Every record of the league, not only those two games' players.
	assert.deepEqual(
		differences(allOfFirst, allOfSecond).filter(
			(line) => !PER_DEVICE.some((text) => line.includes(text)),
		),
		[],
	);
	// And the season's one record of who beat whom has both games in it.
	const [headToHead] = await idb.league.getAll("headToHeads");
	for (const { homeTid, awayTid } of [one!, two!]) {
		const [low, high] = [homeTid, awayTid].sort((a, b) => a - b);
		assert.isAbove(
			(
				Object.values(
					headToHead!.regularSeason[low!]?.[high!] ?? {},
				) as number[]
			).length,
			0,
		);
	}

	const inGame = (tids: number[], after: typeof before) =>
		Object.keys(after)
			.map(Number)
			.filter(
				(pid) =>
					tids.includes(after[pid]!.stats?.tid) &&
					after[pid]!.stats.gp !== before[pid]!.stats?.gp,
			);
	const inFirst = inGame([one!.homeTid, one!.awayTid], afterFirst);
	const inSecond = inGame([two!.homeTid, two!.awayTid], afterSecond);
	assert.isAbove(inFirst.length, 15);
	assert.isAbove(inSecond.length, 15);
	for (const [pids, after] of [
		[inFirst, afterFirst],
		[inSecond, afterSecond],
	] as const) {
		for (const pid of pids) {
			for (const here of [onFirst, onSecond]) {
				assert.strictEqual(here[pid]!.stats.gp, after[pid]!.stats.gp);
				assert.strictEqual(here[pid]!.stats.pts, after[pid]!.stats.pts);
				assert.deepEqual(here[pid]!.injury, after[pid]!.injury);
			}
		}
	}
	assert.deepEqual(onFirst, onSecond);
	// A game goes up as those who were in it, not everybody in the league.
	for (const entry of [first, second]) {
		assert.isBelow(
			entry.changeset.changes.filter(({ store }) => store === "players").length,
			100,
		);
	}
}, 120_000);

test("a playing time change made as the game is simmed: both stay, whichever was first", async () => {
	await loadLeague(FIRST);
	const [today] = await season.getSchedule(true);
	const gid = today!.gid;
	await idb.cache.flush();
	for (const gameFirst of [true, false]) {
		// Two fresh copies of the league as it is before the game.
		const START = 9843;
		for (const [from, to] of [
			[FIRST, START],
			[FIRST, SECOND],
		] as const) {
			await loadLeague(from);
			const other = await connectLeague(to);
			await copyInto(idb.league, other);
			other.close();
		}

		await loadLeague(START);
		const applied = await readAppliedVersion();
		const game = await playGame("simmer", gid);
		const played = await currentStats();
		// The star of the home team, by tonight's minutes.
		const star = Math.max(
			0,
			...(await idb.cache.players.indexGetAll("playersByTid", today!.homeTid))
				.sort((a, b) => (b.stats.at(-1)?.min ?? 0) - (a.stats.at(-1)?.min ?? 0))
				.slice(0, 1)
				.map((p) => p.pid),
		);
		assert.isAbove(played[star]!.stats.gp, 0);

		await loadLeague(SECOND);
		changeTracker.enable();
		changeTracker.reset();
		await changeTracker.runCaptured(() =>
			api.main.updatePlayingTime({ pid: star, ptModifier: 0 }),
		);
		const edit: Entry = {
			id: "gm",
			authorId: "gm",
			action: "main.updatePlayingTime",
			changeset: { changes: (await captureChangeset()).changes },
		};
		changeTracker.disable();
		await idb.cache.flush();

		const devices = [
			{ lid: START, own: game },
			{ lid: SECOND, own: edit },
		];
		if (!gameFirst) {
			devices.reverse();
		}
		const [winner, loser] = devices as [
			(typeof devices)[0],
			(typeof devices)[0],
		];
		await loadLeague(loser.lid);
		await applyVersionedChangeset(await asVersion(winner.own), undefined, {
			entries: [loser.own],
			save: async () => {},
		});
		const next = await asVersion(loser.own);
		await idb.cache.flush();
		const onLoser = await dump(idb.league);

		await loadLeague(winner.lid);
		await idb.league.put("gameAttributes", {
			key: APPLIED_VERSION_KEY,
			value: applied + 1,
		} as any);
		await applyVersionedChangeset(next);
		await idb.cache.flush();
		assert.deepEqual(
			differences(await dump(idb.league), onLoser).filter(
				(line) => !PER_DEVICE.some((text) => line.includes(text)),
			),
			[],
		);
		const p = (await idb.league.get("players", star))!;
		assert.strictEqual(p.ptModifier, 0);
		assert.strictEqual(p.stats.at(-1)!.gp, played[star]!.stats.gp);
		assert.strictEqual(p.stats.at(-1)!.pts, played[star]!.stats.pts);
	}
}, 120_000);
