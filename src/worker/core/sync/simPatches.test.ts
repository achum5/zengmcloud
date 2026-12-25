import { assert, beforeEach, describe, test } from "vitest";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { player } from "../index.ts";
import { g } from "../../util/index.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { applyChangeset, captureChangeset } from "./changeset.ts";
import {
	applyPatch,
	deepEqual,
	patchOf,
	PatchMismatchError,
} from "./fieldPaths.ts";
import {
	compressSerialized,
	decompressSerialized,
	deserializeChangeset,
	NewerAppNeededError,
	serializeChangeset,
	SYNC_FORMAT,
} from "./serialize.ts";
import { firstPart, wireChange } from "./v2/payloadParts.ts";

// A SIM'S PLAYERS GO UP AS WHAT THE SIM CHANGED (fieldPaths.ts PatchSet), and
// every device builds the same whole record from its own copy.

let nextPid = 1;
const genPlayer = () => {
	const p = player.generate(g.get("userTid"), 30, 2017, true, DEFAULT_LEVEL);
	p.pid = nextPid++;
	p.stats.push({ season: 2017, tid: p.tid, gp: 0, pts: 0 } as any);
	return p as typeof p & { pid: number };
};

// What a league mate's device makes of a payload.
const unpack = async (serialized: string) =>
	deserializeChangeset(await decompressSerialized(serialized));

describe("patches", () => {
	const base = () => ({
		pid: 3,
		injury: { type: "Healthy", gamesRemaining: 0 },
		stats: [
			{ season: 2025, gp: 30, pts: 400, min: 811.25 },
			{ season: 2026, gp: 10, pts: 150, min: 301.5 },
		],
		ratings: [{ ovr: 50 }],
		awards: [] as unknown[],
		note: "x" as string | undefined,
		jerseyNumber: "12",
	});

	test("a day's changes, on a copy of what they were made from, are the record", () => {
		const before = base();
		const after = base();
		after.stats[1]!.gp = 11;
		after.stats[1]!.pts = 171;
		after.stats[1]!.min = Infinity;
		after.stats.push({ season: 2027, gp: 0, pts: 0, min: Number.NaN });
		after.injury = { type: "Sprained Ankle", gamesRemaining: 3 };
		after.ratings = [];
		delete after.note;
		const patch = patchOf(before, after)!;
		// Over the wire and back.
		const sent = deserializeChangeset(serializeChangeset(patch));
		const built = applyPatch(base(), sent);
		assert.isTrue(deepEqual(built, after));
		assert.isFalse("note" in built);
		assert.isTrue(Number.isNaN(built.stats[2]!.min));
		assert.strictEqual(built.stats[1]!.min, Infinity);
		// Only the changes went.
		assert.isBelow(
			serializeChangeset(patch).length,
			serializeChangeset(after).length,
		);
	});

	test("only what it goes through is copied, and the copy it was laid on is unchanged", () => {
		const before = base();
		const frozen = JSON.stringify(before);
		const after = base();
		after.stats[1]!.gp = 11;
		const built = applyPatch(before, patchOf(base(), after)!);
		assert.isTrue(deepEqual(built, after));
		assert.strictEqual(JSON.stringify(before), frozen);
		// The changed row and the levels above it are new; the rest is shared.
		assert.notStrictEqual(built.stats, before.stats);
		assert.notStrictEqual(built.stats[1], before.stats[1]);
		assert.strictEqual(built.stats[0], before.stats[0]);
		assert.strictEqual(built.ratings, before.ratings);
	});

	test("markers come back as numbers wherever they are, like JSON.parse's reviver", () => {
		const value = {
			a: Infinity,
			b: [1, -Infinity, { c: Number.NaN, d: "__Infinity__x" }],
			e: "__",
			f: "",
			g: null,
			h: [[Infinity]],
		};
		const text = serializeChangeset(value);
		const reviver = (_key: string, v: unknown) =>
			v === "__Infinity__"
				? Infinity
				: v === "__-Infinity__"
					? -Infinity
					: v === "__NaN__"
						? Number.NaN
						: v;
		const back = deserializeChangeset(text);
		assert.isTrue(deepEqual(back, JSON.parse(text, reviver)));
		assert.strictEqual(back.a, Infinity);
		assert.strictEqual(back.b[1], -Infinity);
		assert.isTrue(Number.isNaN(back.b[2].c));
		assert.strictEqual(back.b[2].d, "__Infinity__x");
		assert.strictEqual(back.h[0][0], Infinity);
		assert.strictEqual(
			deserializeChangeset(serializeChangeset(Infinity)),
			Infinity,
		);
	});

	test("a copy it wasn't made from is refused, not guessed at", () => {
		const after = base();
		after.stats[1]!.gp = 11;
		const patch = patchOf(base(), after)!;
		const other = base() as any;
		other.stats = [];
		assert.throws(() => applyPatch(other, patch), PatchMismatchError);
		assert.throws(() => applyPatch(undefined, patch), PatchMismatchError);
	});
});

describe("a sim's players over the wire", () => {
	beforeEach(() => {
		changeTracker.disable();
		changeTracker.reset();
	});

	const simDay = async (pid: number, games: number) => {
		const p = (await idb.cache.players.get(pid))!;
		const row = p.stats.at(-1) as any;
		row.gp += games;
		row.pts += 20 * games;
		p.injury = { type: "Bruised Knee", gamesRemaining: games };
		await idb.cache.players.put(p);
	};

	test("goes up as a patch and lands as the whole record on another device", async () => {
		resetG();
		const p0 = genPlayer();
		await resetCache({ players: [structuredClone(p0)] });
		changeTracker.enable();

		let changes: any[] = [];
		changeTracker.beginSim("playMenu.day");
		try {
			await simDay(p0.pid, 1);
			// Taken inside the window, as afterAction does.
			changes = (await captureChangeset()).changes;
		} finally {
			changeTracker.endSim("playMenu.day");
		}
		const author = structuredClone(await idb.cache.players.get(p0.pid));

		assert.strictEqual(changes.length, 1);
		assert.isDefined(changes[0].patch);
		// Whole here (the outbox), the patch alone on the wire.
		assert.strictEqual(changes[0].value.pid, p0.pid);
		assert.isUndefined((wireChange(changes[0]) as any).value);

		const part = await firstPart(changes);
		assert.isTrue(part.serialized.startsWith(`GZ${SYNC_FORMAT}:`));
		const arrived = await unpack(part.serialized);

		// Another device, at the record the sim started from.
		changeTracker.disable();
		changeTracker.reset();
		await resetCache({ players: [structuredClone(p0)] });
		await applyChangeset(arrived, { refreshUI: false });
		const there = await idb.cache.players.get(p0.pid);
		assert.isTrue(deepEqual(there, author));
	});

	test("a record that already went up in the window goes whole after", async () => {
		resetG();
		const p0 = genPlayer();
		await resetCache({ players: [p0] });
		changeTracker.enable();

		changeTracker.beginSim("playMenu.sim");
		try {
			const p = (await idb.cache.players.get(p0.pid))!;
			const injury = p.injury;
			p.injury = { type: "Bruised Knee", gamesRemaining: 1 };
			await idb.cache.players.put(p);
			// A drain partway through (an edit made meanwhile).
			const first = (await captureChangeset()).changes[0] as any;
			assert.isDefined(first.patch);
			// Healed again: against the first base nothing changed, and the
			// room would keep him hurt.
			const again = (await idb.cache.players.get(p0.pid))!;
			again.injury = injury;
			await idb.cache.players.put(again);
			const second = (await captureChangeset()).changes[0] as any;
			assert.isUndefined(second.patch);
			assert.deepEqual(second.value.injury, injury);
		} finally {
			changeTracker.endSim("playMenu.sim");
		}
	});

	test("a league mate's version landing on a record in the window: whole", async () => {
		resetG();
		const p0 = genPlayer();
		await resetCache({ players: [p0] });
		changeTracker.enable();

		changeTracker.beginSim("playMenu.day");
		try {
			await idb.cache.players.get(p0.pid);
			changeTracker.forget("players", p0.pid);
			await simDay(p0.pid, 1);
			const change = (await captureChangeset()).changes[0] as any;
			assert.isUndefined(change.patch);
		} finally {
			changeTracker.endSim("playMenu.day");
		}
	});

	test("an ordinary edit keeps its fields and goes whole", async () => {
		resetG();
		const p0 = genPlayer();
		await resetCache({ players: [p0] });
		changeTracker.enable();
		await changeTracker.runCaptured(async () => {
			const p = (await idb.cache.players.get(p0.pid))!;
			p.tid += 1;
			await idb.cache.players.put(p);
		});
		const change = (await captureChangeset()).changes[0] as any;
		assert.deepEqual(change.paths, [["tid"]]);
		assert.isUndefined(change.patch);
		assert.isDefined((wireChange(change) as any).value);
	});

	// A WRITE'S BASE IS THE RECORD BEFORE THAT WRITE, WHOEVER READS IT AFTER.
	//
	// A synced league's draft lost pick 1-3 (2026-12-14): the pick, the
	// draft pick row and its news reached every league mate, the player
	// didn't - he stayed in the draft pool everywhere but on the device that
	// made the pick. The pick's player had been read again, as drafted, by
	// another window before his change was taken, and the change was worked
	// out against that read: nothing had changed, so nothing went.

	// What a league mate's device makes of a change: its own copy with the
	// fields the change carries set, or the whole record.
	const landed = (mine: any, change: any) => {
		if (change.paths) {
			const out = structuredClone(mine);
			for (const path of change.paths) {
				let from = change.value;
				let to = out;
				for (const k of path.slice(0, -1)) {
					from = from[k];
					to = to[k];
				}
				to[path.at(-1)] = structuredClone(from[path.at(-1)]);
			}
			return out;
		}
		if (change.patch) {
			return applyPatch(mine, change.patch);
		}
		return change.value;
	};

	const draft = async (pid: number) => {
		const p = (await idb.cache.players.get(pid))!;
		p.tid = 20;
		p.draft = { ...p.draft, round: 1, pick: 3, tid: 20, year: 2026 };
		await idb.cache.players.put(p);
	};

	test("a sim's write taken after an edit read the record goes up with what the sim changed", async () => {
		resetG();
		const p0 = genPlayer();
		await resetCache({ players: [structuredClone(p0)] });
		changeTracker.enable();

		changeTracker.beginSim();
		try {
			await idb.cache.players.get(p0.pid);
			await draft(p0.pid);
		} finally {
			changeTracker.endSim();
		}
		// Something cloud-tracked reads him, drafted, before the pick is taken.
		await changeTracker.runCaptured(async () => {
			await idb.cache.players.indexGetAll("playersByTid", 20);
		});
		const change = (await captureChangeset()).changes[0] as any;
		const there = landed(structuredClone(p0), change);
		assert.strictEqual(there.tid, 20);
		assert.strictEqual(there.draft.pick, 3);
	});

	test("a sim's write taken in a later sim window that read the record goes up with what it changed", async () => {
		resetG();
		const p0 = genPlayer();
		await resetCache({ players: [structuredClone(p0)] });
		changeTracker.enable();

		changeTracker.beginSim();
		try {
			await idb.cache.players.get(p0.pid);
			await draft(p0.pid);
		} finally {
			changeTracker.endSim();
		}
		let change: any;
		changeTracker.beginSim();
		try {
			// The next pick's window reads the draft class, him included.
			await idb.cache.players.get(p0.pid);
			change = (await captureChangeset()).changes[0];
		} finally {
			changeTracker.endSim();
		}
		const there = landed(structuredClone(p0), change);
		assert.strictEqual(there.tid, 20);
		assert.strictEqual(there.draft.pick, 3);
	});

	test("an edit's write taken after a sim read the record goes up with what the edit changed", async () => {
		resetG();
		const p0 = genPlayer();
		await resetCache({ players: [structuredClone(p0)] });
		changeTracker.enable();

		await changeTracker.runCaptured(async () => {
			await idb.cache.players.get(p0.pid);
			await draft(p0.pid);
		});
		let change: any;
		changeTracker.beginSim("playMenu.day");
		try {
			await idb.cache.players.get(p0.pid);
			change = (await captureChangeset()).changes[0];
		} finally {
			changeTracker.endSim("playMenu.day");
		}
		const there = landed(structuredClone(p0), change);
		assert.strictEqual(there.tid, 20);
		assert.strictEqual(there.draft.pick, 3);
	});

	test("a patch for a record this device doesn't have stops the apply", async () => {
		resetG();
		const p0 = genPlayer();
		// (Nobody has this one, whatever league another file left open here.)
		p0.pid = 1_000_000;
		await resetCache({ players: [] });
		let failed = false;
		try {
			await applyChangeset(
				{
					changes: [
						{
							store: "players",
							id: p0.pid,
							type: "put",
							value: undefined,
							patch: [[["tid"], 4]],
						},
					],
				},
				{ refreshUI: false },
			);
		} catch {
			failed = true;
		}
		assert.isTrue(failed);
		assert.isUndefined(await idb.cache.players.get(p0.pid));
	});
});

describe("payload formats", () => {
	test("this build reads its own and every older format", async () => {
		const json = serializeChangeset({ changes: [{ a: 1 }] });
		assert.strictEqual(await decompressSerialized(json), json);
		for (const format of [1, SYNC_FORMAT]) {
			const packed = await compressSerialized(json, format);
			assert.strictEqual(await decompressSerialized(packed), json);
		}
		assert.strictEqual(
			await decompressSerialized(`PJ${SYNC_FORMAT}:${json}`),
			json,
		);
		// Anything not a sync version keeps the old marker.
		assert.isTrue((await compressSerialized(json)).startsWith("GZ1:"));
	});

	// THE GATE. A newer build's version is never read with this build's code.
	test("a newer format stops this build", async () => {
		const json = serializeChangeset({ changes: [] });
		const newer = (await compressSerialized(json, SYNC_FORMAT)).replace(
			`GZ${SYNC_FORMAT}:`,
			`GZ${SYNC_FORMAT + 1}:`,
		);
		for (const payload of [newer, `PJ${SYNC_FORMAT + 1}:${json}`]) {
			let error: unknown;
			try {
				await decompressSerialized(payload);
			} catch (error_) {
				error = error_;
			}
			assert.instanceOf(error, NewerAppNeededError);
			assert.strictEqual(
				(error as NewerAppNeededError).format,
				SYNC_FORMAT + 1,
			);
		}
	});

	// And builds from before the gate: they read anything but "GZ1:" as plain
	// JSON, which this isn't - so they stop too, rather than apply it.
	test("a build from before the gate can't parse a sync version", async () => {
		const packed = await compressSerialized(
			serializeChangeset({ changes: [] }),
			SYNC_FORMAT,
		);
		assert.throws(() => JSON.parse(packed));
		assert.throws(() => JSON.parse(`PJ${SYNC_FORMAT}:{}`));
	});
});
