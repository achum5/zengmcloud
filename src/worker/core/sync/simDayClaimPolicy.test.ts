import { assert, describe, test } from "vitest";
import {
	claimForServer,
	decideSimDayClaim,
	SIM_DAY_LEGACY_COMPLETED_GRACE_MS,
	type SimDayClaimDoc,
} from "./simDayClaimPolicy.ts";

const LEASE = 90_000;
const NOW = 1_784_169_868_841;

const doc = (over: Partial<SimDayClaimDoc> = {}): SimDayClaimDoc => ({
	holderId: "device-a",
	stageKey: "sim:2000",
	day: 32,
	gids: [407, 408, 409, 410],
	at: NOW - 5_000,
	maxDay: 32,
	completed: false,
	...over,
});

const ask = (
	day: number,
	gids: number[],
	over: Partial<{ stageKey: string; now: number }> = {},
) => ({
	stageKey: over.stageKey ?? "sim:2000",
	day,
	gids,
	now: over.now ?? NOW,
	leaseMs: LEASE,
});

describe("claimForServer", () => {
	const claim = (existing: SimDayClaimDoc | undefined, gids: number[]) =>
		claimForServer(existing, { ...ask(32, gids), holderId: "server" });

	test("what it sims is done as it's claimed", () => {
		const claimed = claim(undefined, [407, 408])!;
		assert.deepEqual(
			claimed,
			doc({
				holderId: "server",
				gids: [407, 408],
				at: NOW,
				completed: true,
				completedGids: [407, 408],
			}),
		);
		// (And a device that is behind can't have it.)
		assert.deepEqual(decideSimDayClaim(claimed, ask(32, [408])), {
			grant: false,
			reason: "games-already-simmed",
		});
		assert.deepEqual(decideSimDayClaim(claimed, ask(31, [400])), {
			grant: false,
			reason: "day-already-run",
		});
	});

	test("it keeps off a game a device is playing, till that is in or its time is up", () => {
		const playing = doc({ gids: [407], completedGids: [] });
		assert.isUndefined(claim(playing, [407, 408]));
		assert.isDefined(claim({ ...playing, at: NOW - LEASE }, [407, 408]));
		// The others of the day it can have, and the claim is left as it was.
		assert.deepEqual(claim(playing, [408]), {
			...playing,
			gids: [407, 408],
			completed: true,
			completedGids: [408],
		});
		const done = { ...playing, completed: true, completedGids: [407] };
		assert.deepEqual(claim(done, [408])!.completedGids, [407, 408]);
	});

	test("the league as it has it is what counts, whatever was claimed before", () => {
		assert.isDefined(claim(doc({ day: 40, maxDay: 40 }), [407]));
		assert.isDefined(claim(doc({ stageKey: "sim:1999" }), [407]));
		assert.isDefined(claim(doc({ completed: true }), [407]));
	});
});

describe("decideSimDayClaim", () => {
	test("no existing claim: granted", () => {
		const d = decideSimDayClaim(undefined, ask(1, [0, 1, 2]));
		assert.deepStrictEqual(d, {
			grant: true,
			day: 1,
			maxDay: 1,
			gids: [0, 1, 2],
		});
	});

	test("a claim from a different season: granted (fence resets per stage)", () => {
		const d = decideSimDayClaim(
			doc({ stageKey: "sim:1999", maxDay: 93, completed: true }),
			ask(1, [0, 1]),
		);
		assert.deepStrictEqual(d, { grant: true, day: 1, maxDay: 1, gids: [0, 1] });
	});

	test("a day below the high-water mark: rejected, even from a fresh holder", () => {
		const d = decideSimDayClaim(
			doc({ day: 33, maxDay: 33, completed: true }),
			ask(32, [500, 501]),
		);
		assert.deepStrictEqual(d, { grant: false, reason: "day-already-run" });
	});

	test("a newer day: granted without waiting for the completion mark", () => {
		const d = decideSimDayClaim(doc({ completed: false }), ask(33, [420, 421]));
		assert.deepStrictEqual(d, {
			grant: true,
			day: 33,
			maxDay: 33,
			gids: [420, 421],
		});
	});

	test("same day, disjoint games (live-simmed game then rest of day): granted, gids merged", () => {
		const d = decideSimDayClaim(
			doc({ gids: [410], completed: true }),
			ask(32, [407, 408, 409]),
		);
		assert.deepStrictEqual(d, {
			grant: true,
			day: 32,
			maxDay: 32,
			gids: [410, 407, 408, 409],
			completedGids: undefined,
		});
	});

	test("same day, overlapping games, completed: rejected (the double-sim case)", () => {
		const d = decideSimDayClaim(
			doc({ completed: true }),
			ask(32, [407, 408, 409, 410]),
		);
		assert.deepStrictEqual(d, {
			grant: false,
			reason: "games-already-simmed",
		});
	});

	test("same day, overlapping games, lease still held: rejected (concurrent sim)", () => {
		const d = decideSimDayClaim(doc({ completed: false }), ask(32, [407]));
		assert.deepStrictEqual(d, { grant: false, reason: "lease-held" });
	});

	test("same day, overlapping games, lease lapsed without completion: granted (crash recovery)", () => {
		const d = decideSimDayClaim(
			doc({ completed: false, at: NOW - LEASE - 1 }),
			ask(32, [407, 408, 409, 410, 411]),
		);
		assert.deepStrictEqual(d, {
			grant: true,
			day: 32,
			maxDay: 32,
			gids: [407, 408, 409, 410, 411],
			completedGids: undefined,
		});
	});

	test("doc without maxDay (pre-fence shape): day serves as the mark", () => {
		const d = decideSimDayClaim(
			doc({ maxDay: undefined, day: 40 }),
			ask(39, [600]),
		);
		assert.deepStrictEqual(d, { grant: false, reason: "day-already-run" });
	});

	// THE WEDGE, as a playoff room actually hit it: a slice claims a game and
	// dies before queuing anything; another slice of the same day finishes and
	// the old day-level `completed` stamped the union - fencing the dead
	// slice's game forever with "games-already-simmed" while its results never
	// existed. Completion is per gid now, and the legacy mark only holds for a
	// grace window.
	describe("a dead slice cannot be fenced by someone else's completion", () => {
		test("slice-accurate doc: a claimed-but-never-completed game recovers by lease, whatever else completed", () => {
			const d = decideSimDayClaim(
				doc({
					gids: [15440, 15441, 15442, 15443],
					completed: true,
					completedGids: [15440, 15441, 15442],
					at: NOW - LEASE - 1,
				}),
				ask(32, [15443]),
			);
			assert.deepStrictEqual(d, {
				grant: true,
				day: 32,
				maxDay: 32,
				gids: [15440, 15441, 15442, 15443],
				completedGids: [15440, 15441, 15442],
			});
		});

		test("...but stays fenced while the lease is live", () => {
			const d = decideSimDayClaim(
				doc({
					gids: [15440, 15443],
					completedGids: [15440],
					at: NOW - 5_000,
				}),
				ask(32, [15443]),
			);
			assert.deepStrictEqual(d, { grant: false, reason: "lease-held" });
		});

		test("a gid whose results are durably queued is fenced forever", () => {
			const d = decideSimDayClaim(
				doc({
					gids: [15440, 15443],
					completedGids: [15440, 15443],
					at: NOW - SIM_DAY_LEGACY_COMPLETED_GRACE_MS - 1,
				}),
				ask(32, [15443]),
			);
			assert.deepStrictEqual(d, {
				grant: false,
				reason: "games-already-simmed",
			});
		});

		test("completedGids outranks the legacy boolean when both are present", () => {
			const d = decideSimDayClaim(
				doc({
					gids: [15440, 15443],
					completed: true,
					completedGids: [15440],
					at: NOW - LEASE - 1,
				}),
				ask(32, [15443]),
			);
			assert.ok(d.grant);
		});

		test("legacy day-level completion holds only for the grace window", () => {
			const wedged = doc({
				gids: [15440, 15441, 15442, 15443],
				completed: true,
				at: NOW - SIM_DAY_LEGACY_COMPLETED_GRACE_MS + 1_000,
			});
			assert.deepStrictEqual(decideSimDayClaim(wedged, ask(32, [15443])), {
				grant: false,
				reason: "games-already-simmed",
			});

			const stale = doc({
				gids: [15440, 15441, 15442, 15443],
				completed: true,
				at: NOW - SIM_DAY_LEGACY_COMPLETED_GRACE_MS - 1,
			});
			// Recovery converts the doc to the slice-accurate shape, so the
			// ambiguity that caused the wedge cannot recur on this day.
			assert.deepStrictEqual(decideSimDayClaim(stale, ask(32, [15443])), {
				grant: true,
				day: 32,
				maxDay: 32,
				gids: [15440, 15441, 15442, 15443],
				completedGids: [],
			});
		});

		test("a disjoint slice's grant never erases completion state", () => {
			const d = decideSimDayClaim(
				doc({ gids: [15440], completedGids: [15440] }),
				ask(32, [15441]),
			);
			assert.deepStrictEqual(d, {
				grant: true,
				day: 32,
				maxDay: 32,
				gids: [15440, 15441],
				completedGids: [15440],
			});
		});
	});
});

// The sim-day fence had the same self-lockout as the ready-up claim: a claim
// whose reply was lost (or that timed out here and landed anyway) read as a
// rival's, and the device in charge couldn't sim its own day till the lease
// ran out.
describe("the same run asking again for its own slice", () => {
	const mine = { holderId: "device-a", holderRun: "run-1" };
	const own = (over: Partial<SimDayClaimDoc> = {}) =>
		doc({
			...mine,
			holderGids: [409, 410],
			completedGids: [407, 408],
			...over,
		});

	test("REGRESSION: its own open games are granted back, fence unchanged", () => {
		const d = decideSimDayClaim(own(), {
			...ask(32, [409, 410]),
			...mine,
		});
		assert.deepStrictEqual(d, {
			grant: true,
			day: 32,
			maxDay: 32,
			gids: [407, 408, 409, 410],
			completedGids: [407, 408],
			resumed: true,
		});
	});

	test("a part of its own slice too", () => {
		const d = decideSimDayClaim(own(), { ...ask(32, [410]), ...mine });
		assert.isTrue(d.grant);
	});

	test("games of an earlier slice (not the newest claim's) are still held", () => {
		const d = decideSimDayClaim(own({ completedGids: [] }), {
			...ask(32, [407]),
			...mine,
		});
		assert.deepStrictEqual(d, { grant: false, reason: "lease-held" });
	});

	test("finished games stay fenced, even for their own run", () => {
		const d = decideSimDayClaim(own({ holderGids: [407, 408, 409, 410] }), {
			...ask(32, [407]),
			...mine,
		});
		assert.deepStrictEqual(d, {
			grant: false,
			reason: "games-already-simmed",
		});
	});

	test("another run of the same device is held off", () => {
		const d = decideSimDayClaim(own(), {
			...ask(32, [409, 410]),
			holderId: "device-a",
			holderRun: "run-2",
		});
		assert.deepStrictEqual(d, { grant: false, reason: "lease-held" });
	});

	test("another device is held off", () => {
		const d = decideSimDayClaim(own(), {
			...ask(32, [409, 410]),
			holderId: "device-b",
			holderRun: "run-1",
		});
		assert.deepStrictEqual(d, { grant: false, reason: "lease-held" });
	});
});
