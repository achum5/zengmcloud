import { test } from "vitest";
import { cdp, commands } from "vitest/browser";
import "../../../index.ts";
import { idb } from "../../../db/index.ts";
import { changeTracker } from "../../../db/changeTracker.ts";
import { game, phase, season } from "../../index.ts";
import { g } from "../../../util/index.ts";
import { PHASE } from "../../../../common/constants.ts";
import { makeSeededRandom } from "../../../../common/random.ts";
import { captureChangeset, type SyncChange } from "../changeset.ts";
import { decompressSerialized, deserializeChangeset } from "../serialize.ts";
import { setAfterActionHook } from "../afterActionHook.ts";
import { firstPart, queuePieces } from "./payloadParts.ts";
import {
	applyVersionedChangeset,
	commitRun,
	openRun,
	stageVersion,
	type VersionRun,
} from "./applyVersion.ts";
import { APPLIED_VERSION_KEY } from "./protocol.ts";
import {
	conditions,
	createLeague,
} from "../../../../test/college/proCollegeRun.ts";

// How long a league mate takes to catch up on a room's sim days, in a real
// browser (real IndexedDB, the cache's own 4 s auto-flush running, as on a
// device). One league sims DAYS days, each day packed into versions the way
// it goes up; a second league made from the same seed (the league mate, as
// it was before those days) unpacks and applies them one by one. Reports the
// walk's time, the writes still owed when it ends, and whether the league
// mate's database came out identical to the simmer's. Run:
//   BROWSER_CHECKS=1 npx vitest --run --project browser-basketball \
//     src/worker/core/sync/v2/catchUpSpeed.check.browser.ts
// Settings from src/test/college/out/catchup.json ({ days, college,
// throttle, byGame, runVersions, ownSaves, name }), output to src/test/college/out/<name>.json.

const OUT_DIR = "src/test/college/out";

const readConfig = async () => {
	try {
		return JSON.parse(await commands.readFile(`${OUT_DIR}/catchup.json`)) as {
			days?: number;
			college?: boolean;
			throttle?: number;
			name?: string;
			// Each version written alone (applyVersionedChangeset), as before
			// runs.
			perVersion?: boolean;
			// Each game its own version, as a league played game by game sends
			// them.
			byGame?: boolean;
			// At most this many versions to a transaction (20 at most in the
			// game, fewer while it waits on reads).
			runVersions?: number;
			// This device saves something small of its own every this many ms
			// during the walk.
			ownSaves?: number;
		};
	} catch {
		return {};
	}
};

// Every synced store's rows, as text, store by store (device-local rows
// left out).
const SKIP_STORES = new Set(["playerFeats"]);
const dump = async () => {
	const db = idb.league as any;
	const out: Record<string, Map<string, string>> = {};
	for (const store of db.objectStoreNames as Iterable<string>) {
		if (SKIP_STORES.has(store)) {
			continue;
		}
		const tx = db.transaction(store);
		const os = tx.objectStore(store);
		const keys = await os.getAllKeys();
		const values = await os.getAll();
		const rows = new Map<string, string>();
		for (const [i, key] of keys.entries()) {
			if (store === "gameAttributes" && key === APPLIED_VERSION_KEY) {
				continue;
			}
			rows.set(JSON.stringify(key), JSON.stringify(values[i]));
		}
		out[store] = rows;
	}
	return out;
};

test(
	"a league mate catching up on sim days",
	{ timeout: 6 * 3600 * 1000 },
	async () => {
		const config = await readConfig();
		const days = config.days ?? 30;
		const college = config.college ?? false;
		const name = config.name ?? "catchup";
		const realRandom = Math.random;

		// The simmer.
		Math.random = makeSeededRandom(7);
		await createLeague(9801, college);
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
		await idb.cache.flush();
		changeTracker.enable();
		changeTracker.reset();

		let captured: SyncChange[] = [];
		setAfterActionHook(async () => {
			captured.push(...(await captureChangeset()).changes);
			return true;
		});
		const payloads: string[] = [];
		const tSim = performance.now();
		for (let day = 0; day < days; day++) {
			const gids = config.byGame
				? (await season.getSchedule(true)).map(({ gid }) => gid)
				: [undefined];
			for (const gid of gids) {
				captured = [];
				await changeTracker.runCaptured(async () => {
					await game.play(1, conditions, gid);
				});
				captured.push(...(await captureChangeset()).changes);
				for (const piece of queuePieces(captured).map((p) => p.changes)) {
					let rest = piece;
					while (rest.length > 0) {
						const part = await firstPart(rest);
						payloads.push(part.serialized);
						rest = part.rest;
					}
				}
			}
		}
		setAfterActionHook(undefined as any);
		await idb.cache.flush();
		const simSecs = (performance.now() - tSim) / 1000;
		const simmer = await dump();
		changeTracker.disable();

		// The league mate, from the same seed: where the simmer was before.
		Math.random = makeSeededRandom(7);
		await createLeague(9802, college);
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
		await idb.cache.flush();
		Math.random = realRandom;

		if (config.throttle) {
			await (cdp() as any).send("Emulation.setCPUThrottlingRate", {
				rate: config.throttle,
			});
		}

		// The walk: unpack, apply, one version after another, with the cache
		// flushing on its own as it does in the game.
		idb.cache.startAutoFlush();
		const origFlush = idb.cache.flush.bind(idb.cache);
		let flushMs = 0;
		let flushes = 0;
		let flushedRows = 0;
		(idb.cache as any).flush = async (...args: any[]) => {
			const t = performance.now();
			for (const rows of Object.values((idb.cache as any)._dirtyRecords)) {
				flushedRows += (rows as Set<unknown>).size;
			}
			try {
				return await (origFlush as any)(...args);
			} finally {
				flushMs += performance.now() - t;
				flushes += 1;
			}
		};
		const ownSaves =
			config.ownSaves === undefined
				? undefined
				: setInterval(() => {
						void idb.cache.trade.put({ rid: 0, ownSave: Date.now() } as any);
					}, config.ownSaves);
		let records = 0;
		let unpackMs = 0;
		let applyMs = 0;
		const t0 = performance.now();
		// As the walk does with versions already here: laid on a run until it
		// is full, then written (perVersion: each written alone).
		const versionMs = new Map<number, number>();
		let run: VersionRun | undefined;
		let runs = 0;
		const commit = async () => {
			if (run) {
				const t = performance.now();
				await commitRun(run);
				const last = run.versions.at(-1)!.vcs.version;
				versionMs.set(last, (versionMs.get(last) ?? 0) + performance.now() - t);
				applyMs += performance.now() - t;
				runs += 1;
				run = undefined;
			}
		};
		for (const [i, serialized] of payloads.entries()) {
			const t1 = performance.now();
			const changeset = deserializeChangeset(
				await decompressSerialized(serialized),
			) as any;
			const t2 = performance.now();
			unpackMs += t2 - t1;
			records += changeset.changes.length;
			const vcs = {
				version: i + 1,
				authorId: "simmer",
				action: "playMenu.sim",
				changeset,
				at: Date.now(),
			};
			let outcome;
			if (config.perVersion) {
				outcome = await applyVersionedChangeset(vcs, undefined, {
					entries: [],
					save: async () => {},
				});
				runs += 1;
			} else {
				run ??= await openRun({ entries: [], save: async () => {} });
				outcome = await stageVersion(run, vcs);
			}
			if (outcome !== "apply") {
				throw new Error(`version ${i + 1}: ${outcome}`);
			}
			versionMs.set(i + 1, performance.now() - t2);
			applyMs += performance.now() - t2;
			if (
				run &&
				(run.versions.length >= (config.runVersions ?? 20) ||
					run.records >= 15_000 ||
					i === payloads.length - 1)
			) {
				await commit();
			}
		}
		const perVersion = [...versionMs.values()].map(Math.round);
		const walkMs = performance.now() - t0;
		clearInterval(ownSaves);
		// What the cache still owes the disk once the walk is done.
		const t3 = performance.now();
		await idb.cache.flush();
		const tailMs = performance.now() - t3;
		idb.cache.stopAutoFlush();
		if (config.throttle) {
			await (cdp() as any).send("Emulation.setCPUThrottlingRate", { rate: 1 });
		}

		// The two databases, row by row.
		const mate = await dump();
		const differ: Record<string, number> = {};
		for (const store of new Set([
			...Object.keys(simmer),
			...Object.keys(mate),
		])) {
			const a = simmer[store] ?? new Map();
			const b = mate[store] ?? new Map();
			let n = 0;
			for (const key of new Set([...a.keys(), ...b.keys()])) {
				if (a.get(key) !== b.get(key)) {
					n += 1;
				}
			}
			if (n > 0) {
				differ[store] = n;
			}
		}
		let mateText = "";
		for (const store of Object.keys(mate).sort()) {
			for (const [key, value] of [...mate[store]!].sort()) {
				mateText += `${store} ${key} ${value}\n`;
			}
		}
		const digest = await crypto.subtle.digest(
			"SHA-256",
			new TextEncoder().encode(mateText),
		);
		const hash = [...new Uint8Array(digest)]
			.slice(0, 8)
			.map((b) => b.toString(16).padStart(2, "0"))
			.join("");

		const sorted = [...perVersion].sort((a, b) => a - b);
		const result = {
			name,
			days,
			college,
			throttle: config.throttle ?? 1,
			season: g.get("season"),
			simSecs: Math.round(simSecs),
			versions: payloads.length,
			transactions: runs,
			records,
			walkSecs: Math.round(walkMs / 100) / 10,
			unpackSecs: Math.round(unpackMs / 100) / 10,
			applySecs: Math.round(applyMs / 100) / 10,
			msPerRecord: Math.round((100 * applyMs) / records) / 100,
			versionMs: {
				median: sorted[Math.floor(sorted.length / 2)],
				p90: sorted[Math.floor(sorted.length * 0.9)],
				max: sorted.at(-1),
			},
			tailFlushMs: Math.round(tailMs),
			flushes,
			flushMs: Math.round(flushMs),
			flushedRows,
			differFromSimmer: differ,
			mateHash: hash,
		};
		console.log(JSON.stringify(result));
		await commands.writeFile(
			`${OUT_DIR}/${name}.json`,
			JSON.stringify(result, null, "\t") + "\n",
		);
	},
);
