import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { PHASE } from "../../common/constants.ts";
import { isCollegeGid, SCHOOL_TID_OFFSET } from "../../common/college.ts";
import { idb } from "../../worker/db/index.ts";
import { changeTracker } from "../../worker/db/changeTracker.ts";
import { game, phase, freeAgents } from "../../worker/core/index.ts";
import { g } from "../../worker/util/index.ts";
import {
	applyChangeset,
	captureChangeset,
	type SyncChange,
} from "../../worker/core/sync/changeset.ts";
import {
	decompressSerialized,
	deserializeChangeset,
	serializeChangeset,
} from "../../worker/core/sync/serialize.ts";
import {
	firstPart,
	queuePieces,
	wireChange,
} from "../../worker/core/sync/v2/payloadParts.ts";
import { setAfterActionHook } from "../../worker/core/sync/afterActionHook.ts";
import { conditions, createLeague } from "./proCollegeRun.ts";

// What a shared league sends up, step by step (each sim day, each phase
// change), with the college level on (SYNC_COST_COLLEGE=0 for the same
// league without it): records by store, bytes as JSON and gzipped as they go
// up, the versions and Firestore documents the upload takes, and the time a
// league mate spends unpacking and applying it. One JSON line a step to
// SYNC_COST_OUT. SYNC_COST_SEASONS seasons (default 1), SYNC_COST_STEPS
// steps at most; SYNC_COST_APPLY=0 skips the apply timing. Skipped unless
// SYNC_COST_OUT is set.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.SYNC_COST_OUT as string | undefined;
const COLLEGE = env.SYNC_COST_COLLEGE !== "0";
const SEASONS = Number(env.SYNC_COST_SEASONS ?? 1);
const STEPS = Number(env.SYNC_COST_STEPS ?? Infinity);
const APPLY = env.SYNC_COST_APPLY !== "0";
// FirebaseTransport: a payload up to INLINE goes up with the pointer in one
// transaction; a bigger one in CHUNK-sized documents, then the commit.
const CHUNK = 700_000;
const INLINE = 150_000;

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(1);
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

const isSchoolRow = (change: SyncChange) => {
	const v = (change as any).value;
	return (
		(typeof v?.tid === "number" && v.tid >= SCHOOL_TID_OFFSET) ||
		(change.store === "games" && isCollegeGid(Number(change.id)))
	);
};

// The versions and documents a changeset goes up as (engine.ts publish +
// payloadParts.ts).
const upload = async (changes: SyncChange[]) => {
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
	let docWrites = 0;
	let transactions = 0;
	for (const payload of payloads) {
		if (payload.length <= INLINE) {
			docWrites += 2;
			transactions += 1;
		} else {
			docWrites += Math.ceil(payload.length / CHUNK) + 1;
			transactions += 2;
		}
	}
	return { payloads, docWrites, transactions };
};

const measure = async (
	label: string,
	changes: SyncChange[],
	extra: Record<string, unknown>,
) => {
	const byStore: Record<string, [number, number]> = {};
	let schoolRecords = 0;
	let patches = 0;
	let wholeJsonBytes = 0;
	for (const change of changes) {
		const size = serializeChangeset(wireChange(change)).length;
		wholeJsonBytes += serializeChangeset({
			...change,
			patch: undefined,
		}).length;
		const entry = (byStore[change.store] ??= [0, 0]);
		entry[0] += 1;
		entry[1] += size;
		if (isSchoolRow(change)) {
			schoolRecords += 1;
		}
		if (change.type === "put" && change.patch !== undefined) {
			patches += 1;
		}
	}
	const t1 = performance.now();
	const up = await upload(changes);
	const tPack = performance.now() - t1;

	let tUnpack: number | undefined;
	let tApply: number | undefined;
	if (APPLY) {
		// A league mate's side: unpack each version, then write its records
		// (onto this same league - the same writes, patches laid on records
		// already at their new values).
		tUnpack = 0;
		tApply = 0;
		changeTracker.disable();
		for (const payload of up.payloads) {
			const t2 = performance.now();
			const back = deserializeChangeset(await decompressSerialized(payload));
			tUnpack += performance.now() - t2;
			const t3 = performance.now();
			await applyChangeset(back, { refreshUI: false });
			await idb.cache.flush();
			tApply += performance.now() - t3;
		}
		changeTracker.enable();
		changeTracker.reset();
	}
	const round = (x: number | undefined) =>
		x === undefined ? undefined : Math.round(x);
	return {
		label,
		season: g.get("season"),
		phase: g.get("phase"),
		...extra,
		records: changes.length,
		schoolRecords,
		patches,
		wholeJsonBytes,
		jsonBytes: Object.values(byStore).reduce((sum, [, n]) => sum + n, 0),
		gzBytes: up.payloads.reduce((sum, p) => sum + p.length, 0),
		versions: up.payloads.length,
		docWrites: up.docWrites,
		transactions: up.transactions,
		ms: {
			pack: round(tPack),
			unpack: round(tUnpack),
			apply: round(tApply),
		},
		byStore: Object.fromEntries(
			Object.entries(byStore)
				.sort((a, b) => b[1][1] - a[1][1])
				.map(([store, [n, bytes]]) => [store, [n, Math.round(bytes / 1000)]]),
		),
	};
};

test.skipIf(!OUT)(
	"shared league upload cost",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		const write = (line: object) =>
			fs.appendFileSync(OUT, JSON.stringify(line) + "\n");

		// What a step changed, taken where a shared league takes it: a sim's
		// at its end, inside its window (afterAction, through this hook), the
		// rest after the step.
		let captured: SyncChange[] = [];
		let simBases = 0;
		setAfterActionHook(async () => {
			simBases = Math.max(simBases, changeTracker.debugState().simBases);
			captured.push(...(await captureChangeset()).changes);
			return true;
		});
		await createLeague(9900, COLLEGE);
		await idb.cache.flush();
		changeTracker.enable();
		changeTracker.reset();

		let stepsDone = 0;
		const step = async (
			label: string,
			fn: () => Promise<unknown>,
			extra: () => Promise<Record<string, unknown>> = async () => ({}),
		) => {
			stepsDone += 1;
			const before = await extra();
			const t0 = performance.now();
			captured = [];
			simBases = 0;
			await changeTracker.runCaptured(async () => {
				await fn();
			});
			captured.push(...(await captureChangeset()).changes);
			const simMs = Math.round(performance.now() - t0);
			if (captured.length > 0) {
				write(await measure(label, captured, { ...before, simMs, simBases }));
			}
		};

		// Pro games about to be played today.
		const today = async () => {
			const pro = (await idb.cache.schedule.getAll()).filter(
				(row) => !isCollegeGid(row.gid),
			);
			const day = Math.min(...pro.map((row) => row.day));
			return {
				day: Number.isFinite(day) ? day : undefined,
				proGames: pro.filter((row) => row.day === day).length,
			};
		};

		const target = g.get("season") + SEASONS;
		while (
			!(g.get("season") === target && g.get("phase") === PHASE.PRESEASON) &&
			stepsDone < STEPS
		) {
			if (stepsDone > 2000) {
				throw new Error("stuck");
			}
			const ph = g.get("phase");
			if (ph === PHASE.PRESEASON) {
				await step("newPhase.regularSeason", () =>
					phase.newPhase(PHASE.REGULAR_SEASON, conditions),
				);
			} else if (
				ph === PHASE.REGULAR_SEASON ||
				ph === PHASE.AFTER_TRADE_DEADLINE ||
				ph === PHASE.PLAYOFFS
			) {
				await step("playMenu.day", () => game.play(1, conditions), today);
			} else if (ph === PHASE.DRAFT_LOTTERY) {
				await step("newPhase.draft", () =>
					phase.newPhase(PHASE.DRAFT, conditions),
				);
			} else if (ph === PHASE.DRAFT) {
				await step("newPhase.afterDraft", () =>
					phase.newPhase(PHASE.AFTER_DRAFT, conditions),
				);
			} else if (ph === PHASE.AFTER_DRAFT) {
				await step("newPhase.resign", () =>
					phase.newPhase(PHASE.RESIGN_PLAYERS, conditions),
				);
			} else if (ph === PHASE.RESIGN_PLAYERS) {
				await step("newPhase.freeAgency", () =>
					phase.newPhase(PHASE.FREE_AGENCY, conditions),
				);
			} else if (ph === PHASE.FREE_AGENCY) {
				await step("freeAgents.day", () => freeAgents.play(1, conditions));
			} else {
				throw new Error(`phase ${ph}`);
			}
		}
	},
);
