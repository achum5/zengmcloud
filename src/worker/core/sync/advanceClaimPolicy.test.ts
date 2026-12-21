import { assert, describe, test } from "vitest";
import {
	COMPLETED_RECLAIM_GRACE_MS,
	claimAdvance,
	decideAdvanceClaim,
	type AdvanceClaimDoc,
} from "./advanceClaimPolicy.ts";

const LEASE = 90_000;
const NOW = 1_784_169_868_841;

const doc = (over: Partial<AdvanceClaimDoc> = {}): AdvanceClaimDoc => ({
	holderId: "device-a",
	draftKey: "2084-8",
	pick: 40,
	at: NOW - 5_000,
	maxPick: 40,
	completed: false,
	...over,
});

const ask = (
	pick: number,
	over: Partial<{ draftKey: string; now: number }> = {},
) => ({
	draftKey: over.draftKey ?? "2084-8",
	pick,
	now: over.now ?? NOW,
	leaseMs: LEASE,
});

describe("decideAdvanceClaim", () => {
	test("no existing claim: granted", () => {
		const d = decideAdvanceClaim(undefined, ask(12));
		assert.deepStrictEqual(d, { grant: true, maxPick: 12 });
	});

	test("a claim from a different stage: granted (fence resets per stage)", () => {
		const d = decideAdvanceClaim(
			doc({ draftKey: "2084-5", maxPick: 99, completed: true }),
			ask(1),
		);
		assert.deepStrictEqual(d, { grant: true, maxPick: 1 });
	});

	test("REGRESSION: a step below the high-water mark is never re-claimable, even long after the lease", () => {
		// The 2084 free-agency incident: a device rejoined ~20 days stale, its
		// ready-through entries still covered the old steps, the lease on them had
		// long expired, and it re-claimed + re-simmed finished days - publishing
		// regressed daysLeft/rosters as new history and dragging the whole room
		// back from 1 day left to 21.
		const existing = doc({ pick: 60, maxPick: 60, at: NOW - 10 * 60_000 });
		for (const stalePick of [40, 45, 59]) {
			const d = decideAdvanceClaim(existing, ask(stalePick));
			assert.deepStrictEqual(d, { grant: false, reason: "step-already-run" });
		}
	});

	test("legacy doc without maxPick: its pick is the fence", () => {
		const legacy = {
			holderId: "device-a",
			draftKey: "2084-8",
			pick: 50,
			at: NOW - 10 * 60_000,
		};
		assert.deepStrictEqual(decideAdvanceClaim(legacy, ask(49)), {
			grant: false,
			reason: "step-already-run",
		});
		assert.deepStrictEqual(decideAdvanceClaim(legacy, ask(51)), {
			grant: true,
			maxPick: 51,
		});
	});

	test("the newest step, lease alive: rejected (someone is running it)", () => {
		const d = decideAdvanceClaim(doc({ at: NOW - 1_000 }), ask(40));
		assert.deepStrictEqual(d, { grant: false, reason: "lease-held" });
	});

	test("the newest step, freshly completed: rejected (it just ran; this asker is stale by one)", () => {
		const d = decideAdvanceClaim(
			doc({ completed: true, at: NOW - LEASE - 1 }),
			ask(40),
		);
		assert.deepStrictEqual(d, { grant: false, reason: "step-completed" });
	});

	test("the newest step, lease lapsed, not completed: granted (crash recovery)", () => {
		const d = decideAdvanceClaim(doc({ at: NOW - LEASE - 1 }), ask(40));
		assert.deepStrictEqual(d, { grant: true, maxPick: 40 });
	});

	test("a genuinely newer step: granted, fence advances", () => {
		// Even while the previous step's lease is technically alive - its advance
		// published the state this step was derived from.
		const d = decideAdvanceClaim(doc({ at: NOW - 1_000 }), ask(41));
		assert.deepStrictEqual(d, { grant: true, maxPick: 41 });
	});

	describe("REGRESSION: a step seen to take effect is never re-run", () => {
		// A league's last day of free agency, which rolls into the preseason and
		// runs progs. An out-of-date copy of the game on a league-mate's phone
		// still derived that day five minutes later, the grace let it claim it,
		// and it ran the day and the rollover again for everyone.
		test("verified completion, long past the grace: still sealed", () => {
			const d = decideAdvanceClaim(
				doc({
					completed: true,
					verified: true,
					at: NOW - 10 * COMPLETED_RECLAIM_GRACE_MS,
				}),
				ask(40),
			);
			assert.deepStrictEqual(d, { grant: false, reason: "step-completed" });
		});

		test("verified completion: the next step is still free to claim", () => {
			const d = decideAdvanceClaim(
				doc({ completed: true, verified: true }),
				ask(41),
			);
			assert.deepStrictEqual(d, { grant: true, maxPick: 41 });
		});
	});

	describe("REGRESSION: a falsely-completed step is not a permanent wedge", () => {
		// A live league at a day-15 stop: the advance winner's sim declined
		// cleanly (its stop-crossing permission had been consumed by a
		// concurrent single-game sim), the claim was still marked completed, and
		// from then on every device showed 3/3 ready while every claim was
		// refused "step-completed" - forever. A completed newest step that the
		// caught-up room STILL derives, long after the claim, is a false
		// completion; it must reopen.
		test("completed and past the reclaim grace: granted", () => {
			const d = decideAdvanceClaim(
				doc({ completed: true, at: NOW - COMPLETED_RECLAIM_GRACE_MS }),
				ask(40),
			);
			assert.deepStrictEqual(d, { grant: true, maxPick: 40 });
		});

		test("completed within the grace: still sealed (covers catch-up races and clock skew)", () => {
			const d = decideAdvanceClaim(
				doc({ completed: true, at: NOW - COMPLETED_RECLAIM_GRACE_MS + 1 }),
				ask(40),
			);
			assert.deepStrictEqual(d, { grant: false, reason: "step-completed" });
		});

		test("only the NEWEST completed step reopens - older history stays sealed", () => {
			// The world can only stop moving at the newest step; an ask for an
			// older one is a stale device, whatever the clock says.
			const d = decideAdvanceClaim(
				doc({
					pick: 60,
					maxPick: 60,
					completed: true,
					at: NOW - 2 * COMPLETED_RECLAIM_GRACE_MS,
				}),
				ask(40),
			);
			assert.deepStrictEqual(d, { grant: false, reason: "step-already-run" });
		});

		test("a re-claimed step re-seals: the fresh claim's lease holds off a third device", () => {
			// After recovery, the transaction writes a fresh doc (new at,
			// completed false) - so the next asker sees an ordinary held lease,
			// not another instant recovery.
			const reclaimed = doc({ at: NOW - 1_000, completed: false });
			const d = decideAdvanceClaim(reclaimed, ask(40));
			assert.deepStrictEqual(d, { grant: false, reason: "lease-held" });
		});
	});
});

// A claim transaction whose commit landed but whose reply was lost is retried
// by Firestore, and the retry reads the claim it just wrote. A claim that timed
// out on the device may have landed too. Both used to lock the asker - and the
// room - out until the lease ran out (ten minutes with the smart CPU).
describe("the same run asking again for its own claim", () => {
	const mine = { holderId: "device-a", holderRun: "run-1" };
	const own = (over: Partial<AdvanceClaimDoc> = {}) =>
		doc({ ...mine, at: NOW - 1_000, ...over });
	const askAs = (
		pick: number,
		asker: Partial<{ holderId: string; holderRun: string }>,
	) => ({ ...ask(pick), ...asker });

	test("REGRESSION: a retried claim reads its own write and is granted, not lease-held", () => {
		assert.deepStrictEqual(decideAdvanceClaim(own(), askAs(40, mine)), {
			grant: true,
			maxPick: 40,
		});
	});

	test("another copy of the game on the same device (another run) is still held off", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(
				own(),
				askAs(40, { holderId: "device-a", holderRun: "run-2" }),
			),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("another device is still held off", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(
				own(),
				askAs(40, { holderId: "device-b", holderRun: "run-1" }),
			),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("an asker with no run (older client) gets no pass", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(own(), askAs(40, { holderId: "device-a" })),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("a doc from an older client (no run) gives no pass either", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(doc({ at: NOW - 1_000 }), askAs(40, mine)),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("its own completed step stays sealed", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(
				own({ completed: true, verified: true }),
				askAs(40, mine),
			),
			{ grant: false, reason: "step-completed" },
		);
	});

	test("its own older step stays history", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(own({ pick: 41, maxPick: 41 }), askAs(40, mine)),
			{ grant: false, reason: "step-already-run" },
		);
	});
});

// The app on the holding device closed or reloaded mid-step: the run that
// replaced it there takes the step at once (runAlive.ts says the old one is
// gone).
describe("a claim held by a gone run of the asker's own device", () => {
	const old = { holderId: "device-a", holderRun: "run-1" };
	const held = (over: Partial<AdvanceClaimDoc> = {}) =>
		doc({ ...old, at: NOW - 1_000, ...over });
	const reopened = (
		pick: number,
		over: Partial<{
			holderId: string;
			holderRun: string;
			goneRun: string;
		}> = {},
	) => ({
		...ask(pick),
		holderId: "device-a",
		holderRun: "run-2",
		goneRun: "run-1",
		...over,
	});

	test("REGRESSION: the reopened app takes its step straight back, inside the lease", () => {
		assert.deepStrictEqual(decideAdvanceClaim(held(), reopened(40)), {
			grant: true,
			maxPick: 40,
		});
	});

	test("without the proof the old run is gone, it waits out the lease as before", () => {
		const { goneRun: _, ...noProof } = reopened(40);
		assert.deepStrictEqual(decideAdvanceClaim(held(), noProof), {
			grant: false,
			reason: "lease-held",
		});
	});

	test("a gone run named that isn't the holder's gives nothing", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(held(), reopened(40, { goneRun: "run-9" })),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("another device can never use it, whatever run it names", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(held(), reopened(40, { holderId: "device-b" })),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("a doc from an older client (no run) gives no pass", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(doc({ at: NOW - 1_000 }), reopened(40)),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("its completed step stays sealed, and older steps stay history", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(
				held({ completed: true, verified: true }),
				reopened(40),
			),
			{ grant: false, reason: "step-completed" },
		);
		assert.deepStrictEqual(
			decideAdvanceClaim(held({ pick: 41, maxPick: 41 }), reopened(40)),
			{ grant: false, reason: "step-already-run" },
		);
	});

	test("a claim on another step of the stage gives no pass", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(held({ pick: 39, maxPick: 40 }), reopened(40)),
			{ grant: false, reason: "lease-held" },
		);
	});
});

// A step that ran and didn't move the world is handed back at once.
describe("a released claim", () => {
	const released = doc({
		holderId: "device-a",
		holderRun: "run-1",
		at: NOW - 1_000,
		released: true,
	});

	test("any device may take it, lease or not", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(released, {
				...ask(40),
				holderId: "device-b",
				holderRun: "run-9",
			}),
			{ grant: true, maxPick: 40 },
		);
	});

	test("it frees only that step: older ones stay history", () => {
		assert.deepStrictEqual(decideAdvanceClaim(released, ask(39)), {
			grant: false,
			reason: "step-already-run",
		});
	});
});

// A holder whose page has stopped beating (claimBeat.ts, stepBeat.ts).
describe("a claim whose holder went quiet", () => {
	const beating = doc({
		holderId: "device-a",
		holderRun: "run-1",
		at: NOW - 80_000,
		beat: { run: "run-1", pick: 40, n: 3 },
	});
	const proof = {
		holderId: "device-a",
		holderRun: "run-1",
		pick: 40,
		at: NOW - 80_000,
		beat: { run: "run-1", pick: 40, n: 3 },
	};
	const asker = { holderId: "device-b", holderRun: "run-9" };

	test("is another device's to take, inside the lease", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(beating, { ...ask(40), ...asker, quiet: proof }),
			{ grant: true, maxPick: 40 },
		);
	});

	test("not without the proof: the lease holds", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(beating, { ...ask(40), ...asker }),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("not once it has beaten again since it was watched", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(
				{ ...beating, beat: { run: "run-1", pick: 40, n: 4 } },
				{ ...ask(40), ...asker, quiet: proof },
			),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("not once the step was claimed again (a new claim, a new watch)", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(
				{ ...beating, at: NOW - 1_000 },
				{ ...ask(40), ...asker, quiet: proof },
			),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("not a holder whose page never beat: it keeps its lease, as claims always did", () => {
		const silent = { ...beating, beat: { run: "run-1", pick: 40, n: 0 } };
		assert.deepStrictEqual(
			decideAdvanceClaim(silent, {
				...ask(40),
				...asker,
				quiet: { ...proof, beat: { run: "run-1", pick: 40, n: 0 } },
			}),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("not a claim from an older client, which carries no beat", () => {
		const { beat: _beat, ...old } = beating;
		assert.deepStrictEqual(
			decideAdvanceClaim(old, { ...ask(40), ...asker, quiet: proof }),
			{ grant: false, reason: "lease-held" },
		);
	});

	test("a quiet holder's finished step stays finished", () => {
		assert.deepStrictEqual(
			decideAdvanceClaim(
				{ ...beating, completed: true, verified: true },
				{ ...ask(40), ...asker, quiet: proof },
			),
			{ grant: false, reason: "step-completed" },
		);
	});

	test("a granted claim starts its beat at 0, naming its run and step", () => {
		const result = claimAdvance(undefined, {
			...ask(41),
			holderId: "device-b",
			holderRun: "run-9",
		});
		assert.deepStrictEqual("doc" in result && result.doc.beat, {
			run: "run-9",
			pick: 41,
			n: 0,
		});
	});
});
