import { assert, beforeEach, describe, test } from "vitest";
import { changeTracker } from "./changeTracker.ts";

describe("changeTracker capture windows", () => {
	beforeEach(() => {
		changeTracker.disable();
		changeTracker.reset();
		changeTracker.enable();
	});

	test("writes record only while a capture or sim window is open", async () => {
		// No window: a write from a non-tracked call (view load, import) records
		// nothing.
		changeTracker.record("players", 1, "put");
		assert.strictEqual(changeTracker.size(), 0);

		await changeTracker.runCaptured(async () => {
			changeTracker.record("players", 1, "put");
		});
		assert.strictEqual(changeTracker.size(), 1);
	});

	test("a concurrent non-tracked call can never switch recording off", async () => {
		// The old model suppressed recording globally around non-tracked calls, so
		// an action's writes made while a view load was in flight were silently
		// swallowed - and two overlapping suppressed calls could even leave
		// recording off FOREVER (the wedge that killed sync until refresh). Under
		// the opt-in model the action's own window keeps recording no matter what
		// else is running.
		let releaseSuppressed!: () => void;
		const suppressed = changeTracker.runSuppressed(
			() => new Promise<void>((resolve) => (releaseSuppressed = resolve)),
		);

		await changeTracker.runCaptured(async () => {
			changeTracker.record("players", 1, "put");
		});
		assert.strictEqual(
			changeTracker.size(),
			1,
			"capture wins over suppression",
		);

		releaseSuppressed();
		await suppressed;

		// And after everything settles, a new captured write still records.
		await changeTracker.runCaptured(async () => {
			changeTracker.record("players", 2, "put");
		});
		assert.strictEqual(changeTracker.size(), 2);
	});

	test("overlapping capture windows are counted, not toggled", async () => {
		let releaseA!: () => void;
		const a = changeTracker.runCaptured(
			() => new Promise<void>((resolve) => (releaseA = resolve)),
		);

		// B opens and closes while A is still in flight; A's window must survive.
		await changeTracker.runCaptured(async () => {});
		changeTracker.record("players", 1, "put");
		assert.strictEqual(changeTracker.size(), 1);

		releaseA();
		await a;

		// All windows closed: recording is off again.
		changeTracker.record("players", 2, "put");
		assert.strictEqual(changeTracker.size(), 1);
	});

	// What a sim is taken back to if the room had its game first (sync/v2/moves.ts).
	test("a sim's records are kept as they were, whatever is written to them after", async () => {
		const wasNow = async () =>
			Promise.all(
				changeTracker.drain().map(async (change) => ({
					id: change.id,
					was: await changeTracker.wasOf(change),
					lost: change.lost,
				})),
			);
		const p = { pid: 1, tid: 3, gp: 10 };
		const write = (gp: number) => {
			p.gp = gp;
			changeTracker.notePut("players", 1, p, p);
			changeTracker.record("players", 1, "put", undefined, {
				prev: p,
				next: p,
			});
		};
		changeTracker.beginSim();
		try {
			changeTracker.noteRead("players", 1, p);
			write(11);
			write(12);
			// Read from disk, and new.
			const old = { gid: 5, pts: 1 };
			changeTracker.record("games", 5, "put", undefined, {
				prev: undefined,
				next: { gid: 5, pts: 2 },
				onDisk: async () => old,
			});
			changeTracker.record("games", 6, "put", undefined, {
				prev: undefined,
				next: { gid: 6 },
				onDisk: async () => undefined,
			});
			assert.deepEqual(await wasNow(), [
				{ id: 1, was: { pid: 1, tid: 3, gp: 10 }, lost: undefined },
				{ id: 5, was: old, lost: undefined },
				{ id: 6, was: null, lost: undefined },
			]);

			// Sent as it stood at 12, and written again.
			changeTracker.dropSimBase("players", 1, p);
			write(13);
			// The very game being played comes in from somebody else.
			changeTracker.record("games", 7, "put", undefined, {
				prev: undefined,
				next: { gid: 7, pts: 90 },
				isNew: true,
			});
			const theirs = { gid: 7, pts: 80 };
			changeTracker.land(
				"games",
				7,
				{ type: "put", value: theirs },
				{ gid: 7, pts: 90 },
			);
			assert.deepEqual(await wasNow(), [
				{ id: 1, was: { pid: 1, tid: 3, gp: 12 }, lost: undefined },
				{ id: 7, was: theirs, lost: true },
			]);

			// One that came in before this sim wrote its own.
			changeTracker.land("games", 8, { type: "put", value: theirs }, undefined);
			changeTracker.record("games", 8, "put", undefined, {
				prev: theirs,
				next: { gid: 8 },
			});
			assert.deepEqual(await wasNow(), [{ id: 8, was: theirs, lost: true }]);
		} finally {
			changeTracker.endSim();
		}
	});

	test("a sim window records fire-and-forget writes after the action resolved", () => {
		changeTracker.beginSim();
		changeTracker.record("players", 1, "put");
		changeTracker.endSim();
		assert.strictEqual(changeTracker.size(), 1);

		changeTracker.record("players", 2, "put");
		assert.strictEqual(
			changeTracker.size(),
			1,
			"closed sim window records nothing",
		);
	});
});
