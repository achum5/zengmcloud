import { assert, describe, test } from "vitest";
import {
	advanceTookEffect,
	lastHoldoutToNotify,
	onClockTeamToNotify,
	overallPickNumber,
	readyMapKey,
	readyTeamTids,
	stopStep,
} from "./draftReady.ts";
import { nudgeId } from "./nudgeId.ts";

describe("draft ready-up", () => {
	test("overall pick number spans rounds", () => {
		assert.strictEqual(overallPickNumber({ round: 1, pick: 1 }, 30), 1);
		assert.strictEqual(overallPickNumber({ round: 1, pick: 16 }, 30), 16);
		assert.strictEqual(overallPickNumber({ round: 2, pick: 1 }, 30), 31);
	});

	test("readiness is counted per TEAM, not per device", () => {
		const userTids = [0, 5, 9];
		const key = "2026-5";

		// Two devices covering the same team (a user on phone + laptop) count
		// once; a third team readied by one device completes nothing yet.
		const ready = {
			uidA1: { untilPick: 3, draftKey: key, tid: 0 },
			uidA2: { untilPick: 9, draftKey: key, tid: 0 },
			uidB: { untilPick: 3, draftKey: key, tid: 5 },
		};
		assert.deepEqual(readyTeamTids(ready, userTids, key, 3), [0, 5]);

		// Team 9 readies → full coverage.
		assert.deepEqual(
			readyTeamTids(
				{ ...ready, uidC: { untilPick: 3, draftKey: key, tid: 9 } },
				userTids,
				key,
				3,
			),
			[0, 5, 9],
		);
	});

	test("ready-through expires as picks pass, and per pick target", () => {
		const userTids = [0];
		const key = "2026-5";
		const ready = { uid: { untilPick: 16, draftKey: key, tid: 0 } };

		// Ready through pick 16: covers picks up to 16, not 17.
		assert.deepEqual(readyTeamTids(ready, userTids, key, 16), [0]);
		assert.deepEqual(readyTeamTids(ready, userTids, key, 17), []);
	});

	test("free-agency steps: ready-through-days-left math", () => {
		// daysLeft counts DOWN; steps count UP as days sim. With 30 days left the
		// next day's step is 971 (1000 - 30 + 1); "ready until 25 left" is step
		// 975, which covers exactly the next 5 day-sims.
		const FA_STEP_BASE = 1000;
		const stepFor = (daysLeft: number) => FA_STEP_BASE - daysLeft + 1;
		const untilDaysLeft = (target: number) => FA_STEP_BASE - target;

		const until25 = untilDaysLeft(25);
		assert.ok(stepFor(30) <= until25, "day 30→29 covered");
		assert.ok(stepFor(26) <= until25, "day 26→25 covered");
		assert.ok(stepFor(25) > until25, "day 25→24 NOT covered");
		// End of free agency covers every remaining day.
		const untilEnd = untilDaysLeft(0);
		assert.ok(stepFor(1) <= untilEnd);
	});

	test("stale entries from another draft or team never count", () => {
		const userTids = [0, 5];

		// Last season's ready entry (different draftKey) is ignored, as is an
		// entry for a team that is no longer user-controlled, and a cleared
		// (null) entry.
		const ready = {
			uidOld: { untilPick: 999, draftKey: "2025-5", tid: 0 },
			uidGone: { untilPick: 999, draftKey: "2026-5", tid: 7 },
			uidCleared: null,
		};
		assert.deepEqual(readyTeamTids(ready, userTids, "2026-5", 1), []);
	});

	// The listener's copy and the server's are compared to catch a listener
	// that stopped delivering - Firestore hands the fields back in any order,
	// and a cleared entry is no entry.
	test("two copies of the ready map compare by what they say", () => {
		const a = { untilPick: 3, draftKey: "2026-5", tid: 0 };
		const b = { untilPick: 1, draftKey: "2026-5", tid: 5 };
		assert.strictEqual(
			readyMapKey({ uidA: a, uidB: b }),
			readyMapKey({ uidB: b, uidA: a, uidC: null }),
		);
		assert.strictEqual(readyMapKey(undefined), readyMapKey({}));
		assert.notStrictEqual(
			readyMapKey({ uidA: a }),
			readyMapKey({ uidA: { ...a, untilPick: 4 } }),
		);
		assert.notStrictEqual(readyMapKey({ uidA: a }), readyMapKey({}));
	});

	describe("last-holdout notification", () => {
		const base = {
			userTids: [0, 5, 9],
			readyTids: [0, 5],
			onClockUser: false,
		};

		test("names the sole holdout, to any ready team's device", () => {
			// Every open device of a ready team may send it: the room keeps one
			// copy by its id (nudgeId), so none has to be the one that's open.
			assert.strictEqual(lastHoldoutToNotify({ ...base, myTid: 0 }), 9);
			assert.strictEqual(lastHoldoutToNotify({ ...base, myTid: 5 }), 9);
		});

		test("the holdout's own device never publishes", () => {
			// The holdout (team 9) has an open, connected device that just hasn't
			// readied - it must not send itself the nudge.
			assert.strictEqual(lastHoldoutToNotify({ ...base, myTid: 9 }), undefined);
		});

		test("a device of no user team (a spectator) never publishes", () => {
			assert.strictEqual(
				lastHoldoutToNotify({ ...base, myTid: 14 }),
				undefined,
			);
		});

		test("no nudge when two or more teams are still out", () => {
			assert.strictEqual(
				lastHoldoutToNotify({ ...base, readyTids: [0], myTid: 0 }),
				undefined,
			);
		});

		test("no nudge when everyone is ready", () => {
			assert.strictEqual(
				lastHoldoutToNotify({ ...base, readyTids: [0, 5, 9], myTid: 0 }),
				undefined,
			);
		});

		test("no nudge while a human is on the clock", () => {
			assert.strictEqual(
				lastHoldoutToNotify({ ...base, onClockUser: true, myTid: 0 }),
				undefined,
			);
		});

		test("no nudge in a single-team room", () => {
			assert.strictEqual(
				lastHoldoutToNotify({
					userTids: [0],
					readyTids: [],
					onClockUser: false,
					myTid: 0,
				}),
				undefined,
			);
		});

		test("one id per stuck state, the same on every device", () => {
			assert.strictEqual(
				nudgeId("holdout", "2026-7", 1, 15),
				nudgeId("holdout", "2026-7", 1, 15),
			);
			assert.notStrictEqual(
				nudgeId("holdout", "2026-7", 1, 15),
				nudgeId("holdout", "2026-7", 1, 23),
			);
			assert.notStrictEqual(
				nudgeId("holdout", "2026-7", 1, 15),
				nudgeId("holdout", "2026-8", 1, 15),
			);
			// No slash: it is a document id.
			assert.notInclude(nudgeId("holdout", "2026-7", 1, 15, "m1"), "/");
		});
	});
});

// THE BUG: a league that pauses on day 15 and again at the trade deadline
// arrived at the deadline with everybody already showing ready. Every regular-
// season stop used step 1, and a stage key is only season-and-phase, so the
// ready entry published on day 15 went on satisfying every later stop in the
// season - the room was never asked a second time.
describe("regular-season sim stops are separate gates", () => {
	const key = "2026-4";
	const userTids = [0, 5];

	test("each stop has its own step, increasing through the season", () => {
		assert.strictEqual(stopStep({ kind: "day", day: 15 }), 15);
		assert.strictEqual(stopStep({ kind: "day", day: 41 }), 41);
		// The deadline sits on its own day, later than any day stop that can
		// still be pending in the same phase.
		assert.strictEqual(stopStep({ kind: "deadline", gid: 500, day: 60 }), 60);
		assert.isAbove(
			stopStep({ kind: "deadline", gid: 500, day: 60 }),
			stopStep({ kind: "day", day: 41 }),
		);
	});

	test("readying up for day 15 does NOT ready you for the deadline", () => {
		const dayStop = stopStep({ kind: "day", day: 15 });
		const deadline = stopStep({ kind: "deadline", gid: 500, day: 60 });

		// Both teams ready for the day-15 stop, exactly as the UI publishes it.
		const ready = {
			uidA: { untilPick: dayStop, draftKey: key, tid: 0 },
			uidB: { untilPick: dayStop, draftKey: key, tid: 5 },
		};
		assert.deepEqual(readyTeamTids(ready, userTids, key, dayStop), [0, 5]);

		// The room plays day 15 and reaches the deadline. Nobody has agreed to
		// anything since, so nobody is ready.
		assert.deepEqual(readyTeamTids(ready, userTids, key, deadline), []);
	});

	test("a legacy sentinel with no day still gets a step past every day stop", () => {
		const step = stopStep({ kind: "deadline", gid: 500, day: undefined });
		assert.isAbove(step, stopStep({ kind: "day", day: 82 }));
		assert.deepEqual(
			readyTeamTids(
				{ uidA: { untilPick: 82, draftKey: key, tid: 0 } },
				userTids,
				key,
				step,
			),
			[],
		);
	});

	test("readying up for the stop in front of you still counts", () => {
		const deadline = stopStep({ kind: "deadline", gid: 500, day: 60 });
		assert.deepEqual(
			readyTeamTids(
				{
					uidA: { untilPick: deadline, draftKey: key, tid: 0 },
					uidB: { untilPick: deadline, draftKey: key, tid: 5 },
				},
				userTids,
				key,
				deadline,
			),
			[0, 5],
		);
	});
});

// THE BUG: the advance winner's playGames declined cleanly (its stop-crossing
// permission had been eaten by a concurrent single-game sim), the claim was
// marked completed anyway, and the step was sealed: every device showed 3/3
// ready at the day-15 stop and nothing ever simmed again. Completing the claim
// now requires the world to have actually moved past the step.
describe("advanceTookEffect", () => {
	const before = { phaseBefore: 1, stepBefore: 15 };

	test("the day stop was crossed: the next stop is a later step (or none)", () => {
		// Played through day 15; the next configured stop is day 30.
		assert.strictEqual(
			advanceTookEffect({
				...before,
				phaseAfter: 1,
				stageAfter: { nextStep: 30 },
			}),
			true,
		);
		// Played through day 15 and no stop is pending any more.
		assert.strictEqual(
			advanceTookEffect({ ...before, phaseAfter: 1, stageAfter: undefined }),
			true,
		);
	});

	test("a phase change is an advance even if the new stage reuses step numbers", () => {
		// Crossing the deadline moves REGULAR_SEASON → AFTER_TRADE_DEADLINE;
		// preseason/lottery/re-sign advances all move the phase too.
		assert.strictEqual(
			advanceTookEffect({
				...before,
				phaseAfter: 2,
				stageAfter: { nextStep: 15 },
			}),
			true,
		);
	});

	test("the world did not move: the advance was refused, do NOT complete the claim", () => {
		assert.strictEqual(
			advanceTookEffect({
				...before,
				phaseAfter: 1,
				stageAfter: { nextStep: 15 },
			}),
			false,
		);
	});
	describe("the team on the clock is told", () => {
		const base = { userTids: [0, 5, 9], onClockTid: 9 };

		test("any other user team's device may send it", () => {
			assert.strictEqual(onClockTeamToNotify({ ...base, myTid: 5 }), 9);
			assert.strictEqual(onClockTeamToNotify({ ...base, myTid: 0 }), 9);
		});

		test("one id per pick, the same on every device", () => {
			assert.strictEqual(
				nudgeId("clock", "2026-5", 12, 9),
				nudgeId("clock", "2026-5", 12, 9, "any-mark"),
			);
			assert.notStrictEqual(
				nudgeId("clock", "2026-5", 12, 9),
				nudgeId("clock", "2026-5", 13, 9),
			);
		});

		test("the team on the clock never publishes to itself", () => {
			// The author is skipped when the push fans out, so a self-published
			// notification would be silently dropped.
			assert.strictEqual(onClockTeamToNotify({ ...base, myTid: 9 }), undefined);
		});

		test("a device of no user team never publishes", () => {
			assert.strictEqual(
				onClockTeamToNotify({ ...base, myTid: 22 }),
				undefined,
			);
		});

		test("an AI team on the clock is nobody's notification", () => {
			assert.strictEqual(
				onClockTeamToNotify({ ...base, onClockTid: 22, myTid: 5 }),
				undefined,
			);
			assert.strictEqual(
				onClockTeamToNotify({ ...base, onClockTid: undefined, myTid: 5 }),
				undefined,
			);
		});

		test("a solo league never pushes", () => {
			assert.strictEqual(
				onClockTeamToNotify({ ...base, userTids: [9], myTid: 9 }),
				undefined,
			);
		});
	});
});
