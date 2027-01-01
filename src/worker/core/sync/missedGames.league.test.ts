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
import {
	createMissedGames,
	findMissedGames,
	type MissedGamesEngine,
} from "./missedGames.ts";
import { decompressSerialized, deserializeChangeset } from "./serialize.ts";
import { applyVersionedChangeset } from "./v2/applyVersion.ts";
import { recordKey } from "./v2/moves.ts";
import { APPLIED_VERSION_KEY, LOOKED_KEY } from "./v2/protocol.ts";

// A PHONE WHOSE MARKER IS PAST A VERSION IT NEVER HAD. It sent its GM's college
// game and was closed before that was saved: the league has the result, and on
// the phone the game is still to be played, days later. It gets it from the
// room, and ends up with the league everybody else has, record for record.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const LEAGUE = 9821;
const PHONE = 9822;

// The room: its versions, from 1.
const room: { serialized: string; authorId: string; action: string }[] = [];
let reads = 0;
// The oldest version read of late.
let oldestRead = Infinity;
// Versions the room doesn't keep any more: the ones before this.
let keptFrom = 1;
const transport = {
	fetchV2Delta: async (version: number) => {
		reads += 1;
		oldestRead = Math.min(oldestRead, version);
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

const missedGames = (more: Partial<MissedGamesEngine> = {}) =>
	createMissedGames(
		{
			transport,
			isCaughtUp: () => true,
			getPersistedSeq: () => room.length,
			isWaitingOn: async () => false,
			...more,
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
	const statsRows = async () =>
		new Map(
			(await idb.cache.players.getAll()).map((p) => [p.pid, p.stats.length]),
		);
	const unplayed = await statsRows();
	// A few days in, with college games tonight.
	const day = () =>
		publish("computer", "playMenu.day", () => game.play(1, conditions));
	do {
		await day();
	} while (room.length < 4 || (await tonight()) === undefined);
	// The phone's own two games tonight. Nobody has his first for
	// his team in them: that too would show by itself, like a school's.
	const mine = (await tonight())!;
	const [pro] = await season.getSchedule(true);
	const school = (await idb.cache.collegeSchedule()).find(
		({ gid }) => gid === mine,
	)!;
	const tids = new Set([
		pro!.homeTid,
		pro!.awayTid,
		school.homeTid,
		school.awayTid,
	]);
	await publish("gm", "main.upsertCustomizedPlayer", async () => {
		for (const p of await idb.cache.players.getAll()) {
			if (
				tids.has(p.tid) &&
				(p.stats.length === unplayed.get(p.pid) ||
					p.stats.at(-1)?.tid !== p.tid)
			) {
				p.injury = { type: "Torn ACL", gamesRemaining: 82 };
				await idb.cache.players.put(p);
			}
		}
	});
	await setMarker(room.length);
	await loadLeague(LEAGUE);
	const other = await connectLeague(PHONE);
	await copyInto(idb.league, other);
	other.close();

	const rowsBefore = await statsRows();
	await publish("phone", "playMenu.simGame", () =>
		game.play(1, conditions, mine),
	);
	await publish("phone", "playMenu.simGame", () =>
		game.play(1, conditions, pro!.gid),
	);
	missedFrom = room.length - 1;
	missedGids = [pro!.gid, mine];
	assert.deepStrictEqual(await statsRows(), rowsBefore);
	// ...and what the league did after them.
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

	// Not under a change of its own to the same players that is still to go up,
	// and not on a line that breaks off at every few versions. What came is kept.
	await loadLeague(PHONE);
	reads = 0;
	let waiting = true;
	let calls = 0;
	const onBadLine = missedGames({
		transport: {
			...transport,
			fetchV2Delta: async (version) => {
				calls += 1;
				if (calls % 5 === 0) {
					throw new Error("line dropped");
				}
				return transport.fetchV2Delta(version);
			},
		},
		isWaitingOn: async (records) => {
			assert.isTrue(records.has(recordKey("games", missedGids[0]!)));
			return waiting;
		},
	});
	assert.isFalse(await onBadLine.settle(3000));
	assert.deepStrictEqual(await missed(), [missedGids[0]!]);

	waiting = false;
	changeTracker.enable();
	changeTracker.reset();
	assert.isTrue(await onBadLine.settle(60_000));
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
	const add = async (gid: number) => {
		await idb.cache.schedule.put({ ...other!, gid, day: 1 });
		return async () =>
			(await idb.cache.collegeSchedule()).some((game) => game.gid === gid);
	};
	const nobodys = await add(other!.gid + 90_000);
	assert.isTrue(await missedGames().settle(60_000));
	assert.isTrue(await nobodys());

	keptFrom = room.length - 1;
	const gone = await add(other!.gid + 91_000);
	assert.isTrue(await missedGames().settle(60_000));
	assert.isFalse(await gone());
	keptFrom = 1;
	// (Known to be nobody's from before they went.)
	assert.isTrue(await missedGames().settle(60_000));
	assert.isTrue(await nobodys());
	await idb.cache.schedule.delete(other!.gid + 90_000);
}, 60_000);

test("a night nobody has played yet is asked about once, however many games", async () => {
	await loadLeague(PHONE);
	const rows = (await idb.cache.collegeSchedule()).slice(0, 30);
	const gids = new Set<number>();
	for (const row of rows) {
		const gid = row.gid + 90_000;
		gids.add(gid);
		await idb.cache.schedule.put({ ...row, gid, day: 1 });
	}
	reads = 0;
	const games = missedGames();
	assert.isTrue(await games.settle(60_000));
	assert.isBelow(reads, 2 * room.length);
	reads = 0;
	assert.isTrue(await games.settle(60_000));
	assert.strictEqual(reads, 0);
	for (const gid of gids) {
		await idb.cache.schedule.delete(gid);
	}
}, 60_000);

test("...nor looked for from the beginning again when the app is next opened", async () => {
	await loadLeague(PHONE);
	const [other] = await idb.cache.collegeSchedule();
	const row = { ...other!, gid: other!.gid + 92_000, day: 1 };
	await idb.cache.schedule.put(row);
	reads = 0;
	assert.isTrue(await missedGames().settle(60_000));
	assert.isAbove(reads, 0);
	// (A new one each time: what it was told is all it has.)
	reads = 0;
	assert.isTrue(await missedGames().settle(60_000));
	assert.strictEqual(reads, 0);

	// Played since, while this device was away and its marker went past it: it
	// is found all the same.
	const before = room.length;
	await publish("computer", "playMenu.day", () => idb.cache.schedule.put(row));
	await publish("computer", "playMenu.day", () =>
		idb.cache.schedule.delete(row.gid),
	);
	await idb.cache.schedule.put(row);
	await setMarker(room.length);
	oldestRead = Infinity;
	assert.isTrue(await missedGames().settle(60_000));
	assert.isFalse(
		(await idb.cache.collegeSchedule()).some(({ gid }) => gid === row.gid),
	);
	// (A few before the one it was played in: whether they are parts of it.)
	assert.isAtLeast(oldestRead, before - 4);
	room.length = before;
	await setMarker(before);
	await idb.league.delete("gameAttributes", LOOKED_KEY as any);
}, 60_000);

test("a game the room has as played and as to be played is no reason to wait", async () => {
	await loadLeague(PHONE);
	const [other] = await idb.cache.collegeSchedule();
	const row = { ...other!, gid: other!.gid + 90_000, day: 1 };
	const before = room.length;
	await publish("computer", "playMenu.day", () => idb.cache.schedule.put(row));
	await publish("computer", "playMenu.day", () =>
		idb.cache.schedule.delete(row.gid),
	);
	await publish("gm", "main.other", () => idb.cache.schedule.put(row));
	assert.strictEqual(room.length, before + 3);
	await setMarker(room.length);
	assert.isTrue(await missedGames().settle(20_000));
	assert.isTrue(
		(await idb.cache.collegeSchedule()).some(({ gid }) => gid === row.gid),
	);
	await idb.cache.schedule.delete(row.gid);
	room.length = before;
	await setMarker(before);
}, 60_000);

test("a version that can't be used doesn't hold the device for good", async () => {
	await loadLeague(PHONE);
	const [other] = await idb.cache.collegeSchedule();
	const row = { ...other!, gid: other!.gid + 90_000, day: 1 };
	await idb.cache.schedule.put(row);
	const broken = missedGames({
		transport: {
			fetchV2Delta: async () => undefined,
			isV2DeltaGone: async () => false,
		},
	});
	assert.isTrue(await broken.settle(20_000));
	assert.isFalse(
		(await idb.cache.collegeSchedule()).some(({ gid }) => gid === row.gid),
	);
}, 60_000);
