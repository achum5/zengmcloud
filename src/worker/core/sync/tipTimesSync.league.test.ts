import process from "node:process";
import { afterAll, assert, beforeAll, test, vi } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import type { ScheduleGame } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { game, league, phase } from "../index.ts";
import { scheduleTips, setTips } from "../season/setTips.ts";
import { setAfterActionHook } from "./afterActionHook.ts";
import {
	applyChangeset,
	captureChangeset,
	type Changeset,
} from "./changeset.ts";
import {
	compressSerialized,
	decompressSerialized,
	deserializeChangeset,
	serializeChangeset,
} from "./serialize.ts";

// TIP TIMES ARE THE SAME ON EVERY DEVICE OF A ROOM. The tips a page shows
// before a row has its own (a league from before tip times) come from synced
// data only - not the device's clock or time zone - showing them writes
// nothing, and the day's close on the device in charge writes them into the
// schedule, which reaches the others with the day (and is what any device
// would have written).

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const realTZ = process.env.TZ;
const conditions = {} as any;

// What a league mate's device gets.
const overTheWire = async (changeset: Changeset): Promise<Changeset> =>
	deserializeChangeset(
		await decompressSerialized(
			await compressSerialized(serializeChangeset(changeset)),
		),
	);

const rowsByGid = async () =>
	new Map(
		(await idb.cache.schedule.getAll()).map((s) => [s.gid, structuredClone(s)]),
	);

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(61);
	(idb as any).league = undefined;
	await createArenaLeague(4411);
	await league.setGameAttributes({ nbaCalendar: true });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	process.env.TZ = realTZ;
	vi.useRealTimers();
	changeTracker.disable();
	changeTracker.reset();
});

test("a new schedule's games all have tips", async () => {
	const rows = (await idb.cache.schedule.getAll()).filter(
		(s) => s.homeTid >= 0 && s.awayTid >= 0,
	);
	assert.isAbove(rows.length, 1000);
	assert.deepEqual(
		rows.filter((s) => s.tip === undefined).map((s) => s.gid),
		[],
	);
});

test("before the fill: the same tips on a device anywhere, at any time", async () => {
	// A league from before tip times.
	for (const s of await idb.cache.schedule.getAll()) {
		const { tip, ...rest } = s;
		await idb.cache.schedule.put(rest as ScheduleGame);
	}
	const shown = async (tz: string, now: string) => {
		process.env.TZ = tz;
		vi.useFakeTimers({ now: new Date(now), toFake: ["Date"] });
		try {
			return [...(await scheduleTips(await idb.cache.schedule.getAll()))];
		} finally {
			vi.useRealTimers();
		}
	};
	const la = await shown("America/Los_Angeles", "2025-10-21T02:00:00Z");
	const tokyo = await shown("Asia/Tokyo", "2031-06-02T19:45:00Z");
	const london = await shown("Europe/London", "2026-03-29T00:59:00Z");
	assert.isAbove(la.length, 1000);
	assert.deepEqual(tokyo, la);
	assert.deepEqual(london, la);
});

test("the day's close on the device in charge gives the other device the same tips", async () => {
	// Both devices hold the schedule without tips.
	const before = await rowsByGid();

	// The device in charge sims a day; its writes are captured as they are for
	// the room.
	// (What the room is sent: what each of the sim's publishes captures.)
	const sent: Changeset["changes"] = [];
	setAfterActionHook(async () => {
		sent.push(...(await captureChangeset()).changes);
		return true;
	});
	changeTracker.enable();
	changeTracker.reset();
	await changeTracker.runCaptured(() => game.play(1, conditions));
	sent.push(...(await captureChangeset()).changes);
	changeTracker.disable();
	const changeset = await overTheWire({ changes: sent });
	const inCharge = await rowsByGid();

	// The day's close filled every game to come.
	const toCome = [...inCharge.values()].filter(
		(s) => s.homeTid >= 0 && s.awayTid >= 0,
	);
	assert.isAbove(toCome.length, 1000);
	assert.deepEqual(
		toCome.filter((s) => s.tip === undefined).map((s) => s.gid),
		[],
	);
	assert.isAbove(
		changeset.changes.filter(
			(c: any) => c.store === "schedule" && c.type === "put" && c.value.tip,
		).length,
		1000,
	);

	// The other device: its schedule as it was (tipless, the day unplayed),
	// then the changeset.
	const restore = async (skip = new Set<number>()) => {
		await idb.cache.schedule.clear();
		for (const s of before.values()) {
			if (!skip.has(s.gid)) {
				await idb.cache.schedule.put(structuredClone(s));
			}
		}
	};
	await restore();
	await applyChangeset(changeset, { refreshUI: false });
	const other = await rowsByGid();
	assert.deepEqual([...other.keys()].sort(), [...inCharge.keys()].sort());
	for (const [gid, s] of inCharge) {
		assert.deepEqual(other.get(gid), s, `gid ${gid}`);
	}

	// Were a second device ever to fill too, from the same league, it would
	// write the same tips.
	const played = new Set(
		[...before.keys()].filter((gid) => !inCharge.has(gid)),
	);
	assert.isAbove(played.size, 0);
	await restore(played);
	await setTips({ nextNight: true });
	const second = await rowsByGid();
	for (const [gid, s] of inCharge) {
		assert.deepEqual(second.get(gid), s, `gid ${gid}`);
	}
}, 600_000);

test("showing tips writes nothing", async () => {
	for (const s of await idb.cache.schedule.getAll()) {
		const { tip, ...rest } = s;
		await idb.cache.schedule.put(rest as ScheduleGame);
	}
	changeTracker.enable();
	changeTracker.reset();
	await changeTracker.runCaptured(async () => {
		await scheduleTips(await idb.cache.schedule.getAll());
	});
	assert.deepEqual((await captureChangeset()).changes, []);
	changeTracker.disable();
});
