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

	// What a league mate's version lands under a call that had read it already.
	describe("a version landing on what was read", () => {
		const team = { pid: 1, tid: 3, gp: 10, demand: undefined as unknown };
		const free = { pid: 1, tid: -1, gp: 10, demand: { amount: 5 } };
		// The row in the cache, and a version that sets these fields of it.
		let row: any;
		const land = (value: any) => {
			const fields = [["tid"], ["demand"], ["gp"]];
			changeTracker.land("players", 1, { type: "put", value, fields }, row);
			row = value;
		};
		const read = () => {
			changeTracker.noteRead("players", 1, row);
		};
		const write = (changes: any) => {
			Object.assign(row, changes);
			changeTracker.notePut("players", 1, row, row);
			changeTracker.record("players", 1, "put", undefined, {
				prev: row,
				next: row,
			});
		};
		const drained = async () => {
			const [change] = changeTracker.drain();
			changeTracker.clearBases();
			return {
				was: (await changeTracker.wasOf(change!)) as any,
				lost: change!.lost === true,
			};
		};

		// 12-28: the computer in charge came back from a dropped line, a player
		// released and signed again while it was gone. The call that started its
		// sim had read him before.
		test("released and signed again before the sim: the sim goes back to the last of it", async () => {
			row = { ...team };
			await changeTracker.runCaptured(async () => {
				read();
				changeTracker.beginSim("playMenu.sim");
				try {
					read();
					land({ ...free });
					land({ ...team, gp: 11 });
					changeTracker.simReadsAfresh();
					read();
					write({ gp: 12 });
				} finally {
					changeTracker.endSim("playMenu.sim");
				}
			});
			const { was, lost } = await drained();
			assert.strictEqual(was.tid, 3);
			assert.strictEqual(was.gp, 11);
			assert.isFalse(lost);
		});

		test("released before the sim reads what it plays with: the sim can sign him", async () => {
			row = { ...team };
			await changeTracker.runCaptured(async () => {
				read();
				changeTracker.beginSim("playMenu.sim");
				try {
					read();
					land({ ...free });
					changeTracker.simReadsAfresh();
					write({ tid: 8 });
				} finally {
					changeTracker.endSim("playMenu.sim");
				}
			});
			assert.deepInclude(await drained(), { lost: false });
		});

		test("released under a sim that is playing: what it does to him can't stand", async () => {
			row = { ...team };
			changeTracker.beginSim("playMenu.sim");
			try {
				changeTracker.simReadsAfresh();
				read();
				land({ ...free });
				land({ ...team, tid: 5 });
				write({ tid: 8 });
			} finally {
				changeTracker.endSim("playMenu.sim");
			}
			const { was, lost } = await drained();
			assert.isTrue(lost);
			assert.strictEqual(was.tid, 5, "the last the room had of him");
		});

		test("an edit goes back to what landed under it, his team the same or not", async () => {
			for (const [tid, lost] of [
				[3, false],
				[-1, true],
			] as const) {
				row = { ...team };
				await changeTracker.runCaptured(async () => {
					read();
					land({ ...team, tid, gp: 11 });
					write({ tid: 8 });
				});
				const after = await drained();
				assert.strictEqual(after.was.gp, 11);
				assert.strictEqual(after.was.tid, tid);
				assert.strictEqual(after.lost, lost);
			}
		});

		test("what landed whole is kept as it landed, whatever the call does to it", async () => {
			row = { ...team };
			await changeTracker.runCaptured(async () => {
				read();
				const value = { ...team, gp: 11 };
				changeTracker.land("players", 1, { type: "put", value }, row);
				row = value;
				write({ tid: 8, gp: 0 });
			});
			const { was } = await drained();
			assert.strictEqual(was.tid, 3);
			assert.strictEqual(was.gp, 11);
		});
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
