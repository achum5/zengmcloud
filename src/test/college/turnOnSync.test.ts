import { afterAll, assert, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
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

// TURN ON COLLEGE IN THE MIDDLE OF A SHARED LEAGUE'S SEASON (Alex,
// 2026-12-08: "this must work on cloud sync perfectly"). The device in
// charge of simming presses Turn On College in the regular season: the
// whole college season so far is played (catchUpCollegeSeason). Everything
// that writes goes up the way a shared league sends it (captured, split into
// payloads, gzipped) and is applied on a league mate's copy of the league
// from before the press. The two leagues must then be the same, record for
// record, in every store. A real players league, so the draft classes run
// free (collegeReplaceRealClasses). Skipped unless TURN_ON_SYNC is set
// (a few minutes).

const env = (globalThis as any).process?.env ?? {};
const RUN = !!env.TURN_ON_SYNC;
const DAYS = Number(env.TURN_ON_SYNC_DAYS ?? 45);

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
	const pieces = queuePieces(changes).map((piece) => piece.changes);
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

test.skipIf(!RUN)(
	"turned on mid-season, a league mate ends with the same league",
	{ timeout: 3 * 3600 * 1000 },
	async () => {
		await createLeague(9911, false);
		// A real players league: real prospects in the draft classes, one
		// with a college line.
		const prospects = await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.UNDRAFTED,
		);
		for (const [i, p] of prospects.entries()) {
			if (i % 3 === 0) {
				p.real = true;
				p.college = ["Duke", "Kentucky", "Kansas", "Gonzaga"][i % 4]!;
				await idb.cache.players.put(p);
			}
		}
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
		await game.play(DAYS, conditions);
		await idb.cache.flush();
		assert.strictEqual(g.get("phase"), PHASE.REGULAR_SEASON);

		// The league mate's copy, as of before the press.
		const leader = idb.league;
		const mate = await connectLeague(9912);
		await copyInto(leader, mate);
		mate.close();

		// Pressed on the device in charge of simming: what it captures,
		// mid-action (a sim window's end, through the hook) and after.
		const api = (await import("../../worker/api/index.ts")).default as any;
		changeTracker.enable();
		changeTracker.reset();
		const captured: SyncChange[] = [];
		setAfterActionHook(async () => {
			captured.push(...(await captureChangeset()).changes);
			return true;
		});
		const t0 = performance.now();
		await changeTracker.runCaptured(async () => {
			await api.main.turnOnCollegeLevel();
		});
		captured.push(...(await captureChangeset()).changes);
		await idb.cache.flush();
		console.log(
			`turned on: ${((performance.now() - t0) / 1000).toFixed(1)} s, ${captured.length} writes`,
		);
		assert.isTrue(g.get("collegeLevel"));
		assert.isTrue(g.get("collegeReplaceRealClasses"));
		assert.isAbove((await idb.cache.schools.getAll()).length, 300);
		const leaderAfter = await dump(idb.league);

		const payloads = await payloadsOf(captured);
		const bytes = payloads.reduce((sum, p) => sum + p.length, 0);
		console.log(
			`up: ${payloads.length} payloads, ${(bytes / 1e6).toFixed(1)} MB, biggest ${(Math.max(...payloads.map((p) => p.length)) / 1e6).toFixed(2)} MB`,
		);

		// The league mate's device applies them, in order.
		changeTracker.disable();
		await loadLeague(9912);
		assert.isFalse(!!g.get("collegeLevel"));
		for (const payload of payloads) {
			const changeset = deserializeChangeset(
				await decompressSerialized(payload),
			);
			await applyChangeset(changeset, { refreshUI: false });
		}
		await idb.cache.flush();
		assert.isTrue(g.get("collegeLevel"));
		const mateAfter = await dump(idb.league);

		// Record for record.
		const problems: string[] = [];
		for (const [store, rows] of leaderAfter) {
			const other = mateAfter.get(store) ?? new Map();
			for (const [key, value] of rows) {
				if (!other.has(key)) {
					problems.push(`${store} ${key}: missing on the league mate`);
				} else if (canonical(value) !== canonical(other.get(key))) {
					problems.push(`${store} ${key}: differs`);
				}
			}
			for (const key of other.keys()) {
				if (!rows.has(key)) {
					problems.push(`${store} ${key}: only on the league mate`);
				}
			}
		}
		const byStore = new Map<string, number>();
		for (const problem of problems) {
			const store = problem.split(" ")[0]!;
			byStore.set(store, (byStore.get(store) ?? 0) + 1);
		}
		console.log(
			"stores compared:",
			[...leaderAfter].map(([s, r]) => `${s} ${r.size}`).join(", "),
		);
		console.log("differences by store:", Object.fromEntries(byStore));
		console.log(problems.slice(0, 40).join("\n"));
		assert.deepEqual(problems, []);
	},
);
