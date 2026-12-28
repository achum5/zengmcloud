import { afterAll, assert, beforeAll, test } from "vitest";
import { isCollegeGid } from "../../../common/college.ts";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import {
	conditions,
	createLeague,
} from "../../../test/college/proCollegeRun.ts";
import {
	captureWrites,
	copyInto,
	differences,
	dump,
	loadLeague,
} from "../../../test/twoDevices.ts";
import api from "../../api/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { collegeGidsTonight } from "../collegeLevel/season.ts";
import { game, phase, season } from "../index.ts";
import { createMissedGames, findMissedGames } from "./missedGames.ts";
import { decompressSerialized, deserializeChangeset } from "./serialize.ts";
import { applyVersionedChangeset } from "./v2/applyVersion.ts";
import { APPLIED_VERSION_KEY } from "./v2/protocol.ts";

// A PHONE WHOSE MARKER IS PAST A VERSION IT NEVER HAD. It sent its GM's college
// game and was closed before that was saved: the league has the result, and on
// the phone the game is still to be played, days later. It gets it from the
// room, and ends up with the league everybody else has, record for record.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const LEAGUE = 9971;
const PHONE = 9972;

// The room: its versions, from 1.
const room: { serialized: string; authorId: string; action: string }[] = [];
let reads = 0;
// Versions the room doesn't keep any more: the ones before this.
let keptFrom = 1;
const transport = {
	fetchV2Delta: async (version: number) => {
		reads += 1;
		const found = version < keptFrom ? undefined : room[version - 1];
		return found && { ...found, at: version };
	},
};

const publish = async (
	authorId: string,
	action: string,
	run: () => Promise<unknown>,
) => {
	for (const serialized of await captureWrites(run)) {
		room.push({ serialized, authorId, action });
	}
};

const setMarker = async (version: number) => {
	await idb.league.put("gameAttributes", {
		key: APPLIED_VERSION_KEY,
		value: version,
	} as any);
};
const catchUp = async (from: number) => {
	for (let version = from; version <= room.length; version++) {
		const { serialized, authorId, action } = room[version - 1]!;
		await applyVersionedChangeset({
			version,
			authorId,
			action,
			at: version,
			changeset: deserializeChangeset(await decompressSerialized(serialized)),
		});
	}
	await idb.cache.flush();
};

const dumpOf = async (lid: number) => {
	await loadLeague(lid);
	return dump(idb.league);
};
const apart = async () =>
	differences(await dumpOf(LEAGUE), await dumpOf(PHONE)).filter(
		(line) => !line.includes(APPLIED_VERSION_KEY),
	);

const missedGames = (waiting = 0) =>
	createMissedGames(
		{
			transport,
			isCaughtUp: () => true,
			getPersistedSeq: () => room.length,
			pendingUploadCount: async () => waiting,
		},
		() => true,
	);

// A college game tonight between two schools that have played before. (One's
// first game missed shows by itself: the next has nothing to be laid on.)
const tonight = async () => {
	const gids = new Set(await collegeGidsTonight());
	const played = new Set<number>();
	for (const row of await idb.league.getAll("games")) {
		for (const { tid } of row.teams) {
			played.add(tid);
		}
	}
	return (await idb.cache.collegeSchedule()).find(
		({ gid, homeTid, awayTid }) =>
			gids.has(gid) && played.has(homeTid) && played.has(awayTid),
	)?.gid;
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(37);
	(idb as any).league = undefined;
	await createLeague(LEAGUE, true);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	// A few days in, with college games tonight.
	const day = () =>
		publish("computer", "playMenu.day", () => game.play(1, conditions));
	do {
		await day();
	} while (room.length < 4 || (await tonight()) === undefined);
	await setMarker(room.length);
	await loadLeague(LEAGUE);
	const other = await connectLeague(PHONE);
	await copyInto(idb.league, other);
	other.close();

	// The phone's own two games tonight, and what the league did after them.
	const mine = (await tonight())!;
	const [pro] = await season.getSchedule(true);
	await publish("phone", "playMenu.simGame", () =>
		game.play(1, conditions, mine),
	);
	await publish("phone", "playMenu.simGame", () =>
		game.play(1, conditions, pro!.gid),
	);
	missedFrom = room.length - 1;
	missedGids = [pro!.gid, mine];
	const [star] = await idb.cache.players.indexGetAll(
		"playersByTid",
		pro!.homeTid,
	);
	for (let i = 0; i < 40; i++) {
		await publish("gm", "main.updatePlayingTime", () =>
			api.main.updatePlayingTime({
				pid: star!.pid,
				ptModifier: i % 2 === 0 ? 1.25 : 0.75,
			}),
		);
	}
	for (let i = 0; i < 4; i++) {
		await day();
	}
	await setMarker(room.length);
}, 600_000);

let missedFrom: number;
let missedGids: number[];

afterAll(() => {
	Math.random = realRandom;
	changeTracker.disable();
	changeTracker.reset();
});

test("the results are fetched, and all they did, whatever was done since", async () => {
	await loadLeague(PHONE);
	// (Sent, and closed before it was saved.)
	await setMarker(missedFrom + 1);
	await catchUp(missedFrom + 2);

	await loadLeague(PHONE);
	// (The pros' first: the league's day is told from their schedule.)
	const missed = async () => (await findMissedGames()).map(({ gid }) => gid);
	assert.deepStrictEqual(await missed(), [missedGids[0]!]);
	assert.isTrue(isCollegeGid(missedGids[1]!));
	for (const gid of missedGids) {
		assert.isUndefined(await idb.league.get("games", gid));
	}
	const before = await apart();
	assert.isAbove(before.length, 10);

	// Not under a change of its own that is still to go up.
	await loadLeague(PHONE);
	assert.isFalse(await missedGames(1).settle(60_000));
	assert.deepStrictEqual(await missed(), [missedGids[0]!]);

	reads = 0;
	changeTracker.enable();
	changeTracker.reset();
	assert.isTrue(await missedGames().settle(60_000));
	assert.strictEqual(changeTracker.size(), 0, "nothing goes up");
	changeTracker.disable();
	assert.lengthOf(await findMissedGames(), 0);
	for (const gid of missedGids) {
		assert.isDefined(await idb.league.get("games", gid));
	}
	await idb.cache.flush();
	assert.deepStrictEqual(await apart(), []);
	assert.isBelow(reads, 3 * room.length);
}, 300_000);

test("on a league that has them all, nothing is asked", async () => {
	await loadLeague(LEAGUE);
	reads = 0;
	assert.lengthOf(await findMissedGames(), 0);
	assert.isTrue(await missedGames().settle(60_000));
	assert.strictEqual(reads, 0);
}, 60_000);

test("a game nobody has played stays, one the room keeps nothing of any more goes", async () => {
	await loadLeague(PHONE);
	const [other] = await idb.cache.collegeSchedule();
	const gid = other!.gid + 90_000;
	const row = { ...other!, gid, day: 1 };
	const isThere = async () =>
		(await idb.cache.collegeSchedule()).some((game) => game.gid === gid);

	await idb.cache.schedule.put(row);
	assert.isTrue(await missedGames().settle(60_000));
	assert.isTrue(await isThere());

	keptFrom = room.length - 1;
	assert.isTrue(await missedGames().settle(60_000));
	assert.isFalse(await isThere());
	keptFrom = 1;
}, 60_000);
