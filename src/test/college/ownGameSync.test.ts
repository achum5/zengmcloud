import { afterAll, assert, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { PHASE } from "../../common/constants.ts";
import { connectLeague, idb } from "../../worker/db/index.ts";
import Cache from "../../worker/db/Cache.ts";
import { changeTracker } from "../../worker/db/changeTracker.ts";
import { game, league, phase } from "../../worker/core/index.ts";
import { g } from "../../worker/util/index.ts";
import {
	applyChangeset,
	captureChangeset,
	type SyncChange,
} from "../../worker/core/sync/changeset.ts";
import {
	decompressSerialized,
	deserializeChangeset,
} from "../../worker/core/sync/serialize.ts";
import {
	firstPart,
	queuePieces,
} from "../../worker/core/sync/v2/payloadParts.ts";
import { setAfterActionHook } from "../../worker/core/sync/afterActionHook.ts";
import { conditions, createLeague } from "./proCollegeRun.ts";
import {
	collegeGidsTonight,
	playOwnCollegeGame,
} from "../../worker/core/collegeLevel/season.ts";

// A LEAGUE MATE'S OWN COLLEGE GAME IN A SHARED LEAGUE (Alex, 2026-12-08:
// the school a device coaches or follows, watched or simmed for fun where
// someone else is in charge of simming, as the pros' own game). The league
// mate plays his school's game alone (playOwnCollegeGame); what it writes
// goes up the way a shared league sends it (captured, split into payloads,
// gzipped) and is applied on the simming device's copy. The two leagues must
// then be the same, record for record. Then the simming device plays the
// day - the rest of that night with it - and the league mate applies that:
// the same again, and the game played once. Skipped unless OWN_GAME_SYNC is
// set (a few minutes).

const env = (globalThis as any).process?.env ?? {};
const RUN = !!env.OWN_GAME_SYNC;

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(7);
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

const storeNames = (db: any): string[] => [...db.objectStoreNames];

const dump = async (db: any) => {
	const out = new Map<string, Map<string, unknown>>();
	for (const store of storeNames(db)) {
		const tx = db.transaction(store);
		const rows = new Map<string, unknown>();
		let cursor = await tx.store.openCursor();
		while (cursor) {
			rows.set(JSON.stringify(cursor.key), cursor.value);
			cursor = await cursor.continue();
		}
		out.set(store, rows);
	}
	return out;
};

const copyInto = async (from: any, to: any) => {
	for (const store of storeNames(from)) {
		const rows = await from.getAll(store);
		const keys = await from.getAllKeys(store);
		const tx = to.transaction(store, "readwrite");
		await tx.store.clear();
		const inline = tx.store.keyPath !== null;
		for (let i = 0; i < rows.length; i++) {
			if (inline) {
				await tx.store.put(rows[i]);
			} else {
				await tx.store.put(rows[i], keys[i]);
			}
		}
		await tx.done;
	}
};

// What goes up for a changeset (engine.ts publish + payloadParts.ts).
const payloadsOf = async (changes: SyncChange[]) => {
	const pieces = queuePieces(changes) ?? [changes];
	const payloads: string[] = [];
	for (const piece of pieces) {
		let rest = piece;
		while (rest.length > 0) {
			const part = await firstPart(rest);
			payloads.push(part.serialized);
			rest = part.rest;
		}
	}
	return payloads;
};

const loadLeague = async (lid: number) => {
	idb.cache.stopAutoFlush();
	idb.league = await connectLeague(lid);
	g.setWithoutSavingToDB("lid", lid);
	idb.cache = new Cache();
	await idb.cache.fill();
	await league.loadGameAttributes();
};

// Same JSON, keys in any order.
const canonical = (value: unknown): string =>
	JSON.stringify(value, (_key, v) =>
		v && typeof v === "object" && !Array.isArray(v)
			? Object.fromEntries(
					Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1)),
				)
			: v,
	);

// Every record of one league against another's.
const differences = (
	a: Map<string, Map<string, unknown>>,
	b: Map<string, Map<string, unknown>>,
) => {
	const problems: string[] = [];
	for (const [store, rows] of a) {
		const other = b.get(store) ?? new Map();
		for (const [key, value] of rows) {
			if (!other.has(key)) {
				problems.push(`${store} ${key}: only on the first`);
			} else if (canonical(value) !== canonical(other.get(key))) {
				problems.push(`${store} ${key}: differs`);
			}
		}
		for (const key of other.keys()) {
			if (!rows.has(key)) {
				problems.push(`${store} ${key}: only on the second`);
			}
		}
	}
	return problems;
};

// What an action writes, as it goes up (a sim window's end, through the
// hook, and after).
const captureWrites = async (action: () => Promise<unknown>) => {
	changeTracker.enable();
	changeTracker.reset();
	const captured: SyncChange[] = [];
	setAfterActionHook(async () => {
		captured.push(...(await captureChangeset()).changes);
		return true;
	});
	await changeTracker.runCaptured(action);
	captured.push(...(await captureChangeset()).changes);
	await idb.cache.flush();
	changeTracker.disable();
	return payloadsOf(captured);
};

const applyPayloads = async (payloads: string[]) => {
	for (const payload of payloads) {
		const changeset = deserializeChangeset(await decompressSerialized(payload));
		await applyChangeset(changeset, { refreshUI: false });
	}
	await idb.cache.flush();
};

const LEADER = 9931;
const MATE = 9932;

test.skipIf(!RUN)(
	"a league mate's own college game, then the day: both leagues the same, the game played once",
	{ timeout: 3600 * 1000 },
	async () => {
		await createLeague(LEADER, true);
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
		// To the first night with college games.
		for (let i = 0; i < 40 && (await collegeGidsTonight()).length === 0; i++) {
			await game.play(1, conditions);
		}
		const tonight = await collegeGidsTonight();
		assert.isAbove(tonight.length, 1);
		await idb.cache.flush();
		const leader = idb.league;
		const mate = await connectLeague(MATE);
		await copyInto(leader, mate);
		mate.close();

		// The league mate's game.
		await loadLeague(MATE);
		const gid = tonight[0]!;
		const night = (await idb.cache.collegeSchedule()).find(
			(row) => row.gid === gid,
		)!.day;
		const asked: number[][] = [];
		const up = await captureWrites(async () => {
			const played = await playOwnCollegeGame(gid, false, async (_day, gids) => {
				asked.push(gids);
				return true;
			});
			assert.isDefined(played);
		});
		assert.deepEqual(asked, [[gid]]);
		assert.isDefined(await idb.cache.games.get(gid));
		const mateAfterGame = await dump(idb.league);

		// The simming device gets it.
		await loadLeague(LEADER);
		await applyPayloads(up);
		assert.isDefined(await idb.cache.games.get(gid));
		assert.isUndefined(
			(await idb.cache.collegeSchedule()).find((row) => row.gid === gid),
		);
		let problems = differences(await dump(idb.league), mateAfterGame);
		console.log(`after the game: ${up.length} payloads`, problems.slice(0, 30));
		assert.deepEqual(problems, []);

		// It plays the day: the rest of the night with it, not that game.
		const before = await idb.cache.games.get(gid);
		const down = await captureWrites(() => game.play(1, conditions));
		assert.strictEqual(
			canonical(await idb.cache.games.get(gid)),
			canonical(before),
		);
		for (const other of tonight) {
			assert.isDefined(await idb.cache.games.get(other), `${other} played`);
		}
		assert.isFalse(
			(await idb.cache.collegeSchedule()).some((row) => row.day <= night),
		);
		const leaderAfterDay = await dump(idb.league);

		// And the league mate gets that.
		await loadLeague(MATE);
		await applyPayloads(down);
		problems = differences(leaderAfterDay, await dump(idb.league));
		console.log(`after the day: ${down.length} payloads`, problems.slice(0, 30));
		assert.deepEqual(problems, []);
	},
);
