import { assert, describe, test } from "vitest";
import {
	claimForServer,
	claimSimDaySlice,
	completeSimDayGames,
	decideSimDayClaim,
	releaseSimDaySlice,
	SIM_DAY_UNPROVEN_GRACE_MS,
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
				verifiedGids: [407, 408],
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
			verifiedGids: [408],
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
		assert.deepStrictEqual(d, {
			grant: false,
			reason: "lease-held",
			until: NOW - 5_000 + LEASE,
			heldBy: [{ holderId: "device-a", holderRun: undefined }],
		});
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
			assert.deepInclude(d, { grant: false, reason: "lease-held" });
		});

		test("a gid whose results are durably queued is fenced forever", () => {
			const d = decideSimDayClaim(
				doc({
					gids: [15440, 15443],
					completedGids: [15440, 15443],
					verifiedGids: [15440, 15443],
					at: NOW - SIM_DAY_UNPROVEN_GRACE_MS - 1,
				}),
				ask(32, [15443]),
			);
			assert.deepStrictEqual(d, {
				grant: false,
				reason: "games-already-simmed",
			});
		});

		// THE WEDGE OF 2026-12-28: an older build, refused a game it had once
		// claimed, marked it done on its way out. Two devices and the day itself
		// were then turned away from a game nobody had played.
		test("REGRESSION: a done mark nobody vouches for holds only for the grace window", () => {
			const marked = (at: number) =>
				doc({
					gids: [15440, 15441, 15443],
					completed: true,
					completedGids: [15440, 15441, 15443],
					verifiedGids: [15440],
					at,
				});
			assert.deepStrictEqual(
				decideSimDayClaim(marked(NOW - 60_000), ask(32, [15443])),
				{ grant: false, reason: "games-already-simmed" },
			);
			// Free again, and the day with it; the other marks stand.
			const lapsed = marked(NOW - SIM_DAY_UNPROVEN_GRACE_MS - 1);
			assert.deepStrictEqual(decideSimDayClaim(lapsed, ask(32, [15443])), {
				grant: true,
				day: 32,
				maxDay: 32,
				gids: [15440, 15441, 15443],
				completedGids: [15440, 15441],
			});
			// One of the games asked for being proven done is enough to refuse.
			assert.isFalse(decideSimDayClaim(lapsed, ask(32, [15440, 15443])).grant);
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
				at: NOW - SIM_DAY_UNPROVEN_GRACE_MS + 1_000,
			});
			assert.deepStrictEqual(decideSimDayClaim(wedged, ask(32, [15443])), {
				grant: false,
				reason: "games-already-simmed",
			});

			const stale = doc({
				gids: [15440, 15441, 15442, 15443],
				completed: true,
				at: NOW - SIM_DAY_UNPROVEN_GRACE_MS - 1,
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
		assert.deepInclude(d, { grant: false, reason: "lease-held" });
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
		assert.deepInclude(d, { grant: false, reason: "lease-held" });
	});

	test("another device is held off", () => {
		const d = decideSimDayClaim(own(), {
			...ask(32, [409, 410]),
			holderId: "device-b",
			holderRun: "run-1",
		});
		assert.deepInclude(d, { grant: false, reason: "lease-held" });
	});
});

// Every claim has a lease of its own, and is over by its own word.
describe("the day's open claims", () => {
	const claim = (
		existing: SimDayClaimDoc | undefined,
		who: string,
		gids: number[],
		over: { now?: number; leaseMs?: number; day?: number; id?: string } = {},
	) => {
		const result = claimSimDaySlice(existing, {
			...ask(over.day ?? 32, gids, over),
			leaseMs: over.leaseMs ?? LEASE,
			oldLeaseMs: 10 * LEASE,
			id: over.id ?? `${who}:${gids.join()}`,
			holderId: who,
			holderRun: `${who}-run`,
		});
		return "doc" in result ? result.doc : result.refused;
	};
	const granted = (...args: Parameters<typeof claim>): SimDayClaimDoc => {
		const result = claim(...args);
		assert.notProperty(result, "grant");
		return result as SimDayClaimDoc;
	};
	const who = (holderId: string, day = 32) => ({
		stageKey: "sim:2000",
		day,
		holderId,
		holderRun: `${holderId}-run`,
	});

	test("REGRESSION: another game being claimed doesn't make a dead claim last longer", () => {
		let d = granted(undefined, "ben", [407]);
		d = granted(d, "simmer", [408, 409], {
			now: NOW + LEASE - 1,
			leaseMs: 10 * LEASE,
		});
		assert.deepInclude(claim(d, "dom", [407], { now: NOW + LEASE - 1 }), {
			reason: "lease-held",
			until: NOW + LEASE,
		});
		d = granted(d, "dom", [407], { now: NOW + LEASE });
		// The simmer's is its own still.
		assert.deepInclude(claim(d, "dom", [408], { now: NOW + 5 * LEASE }), {
			reason: "lease-held",
		});
	});

	test("a claim handed back frees its games and nobody else's", () => {
		let d = granted(undefined, "ben", [407]);
		d = granted(d, "dom", [408]);
		assert.isUndefined(
			releaseSimDaySlice(d, { ...who("dom"), id: "ben:407" }),
			"not another's to hand back",
		);
		d = releaseSimDaySlice(d, { ...who("ben"), id: "ben:407" })!;
		assert.deepEqual(d.gids, [408]);
		assert.isFalse("grant" in claim(d, "simmer", [407]));
		assert.isTrue("grant" in claim(d, "simmer", [408]));
		// The day before is done all the same.
		assert.deepInclude(claim(d, "simmer", [300], { day: 31 }), {
			reason: "day-already-run",
		});
	});

	test("a late word on an old claim leaves the new one alone", () => {
		let d = granted(undefined, "ben", [407], { id: "first" });
		d = granted(d, "ben", [407], { id: "second" });
		assert.isUndefined(releaseSimDaySlice(d, { ...who("ben"), id: "first" }));
	});

	test("done games are proven, whoever has claimed since; the rest stay open", () => {
		let d = granted(undefined, "ben", [407]);
		d = granted(d, "dom", [408]);
		d = completeSimDayGames(d, {
			...who("ben"),
			gids: [407],
			oldLeaseMs: LEASE,
		})!;
		assert.strictEqual(d.holderId, "ben", "stamped by its writer");
		assert.deepEqual(d.verifiedGids, [407]);
		assert.deepInclude(claim(d, "simmer", [407], { now: NOW + 1e9 }), {
			reason: "games-already-simmed",
		});
		assert.deepInclude(claim(d, "simmer", [408]), { reason: "lease-held" });
		assert.isUndefined(
			completeSimDayGames(d, {
				...who("ben", 31),
				gids: [300],
				oldLeaseMs: LEASE,
			}),
		);
	});

	test("an older build's document is read as it wrote it", () => {
		// (It says who claimed last, and when; the other game is somebody's.)
		const old = doc({
			holderId: "ben",
			holderRun: "ben-run",
			holderGids: [407],
			gids: [406, 407],
		});
		assert.isFalse("grant" in claim(old, "ben", [407]), "his own, back");
		for (const gid of [406, 407]) {
			assert.deepInclude(claim(old, "dom", [gid]), {
				reason: "lease-held",
				until: old.at + 10 * LEASE,
			});
		}
		// And one written over a new build's leaves nothing of it behind.
		assert.notProperty(old, "slices");
		const d = granted(old, "dom", [408]);
		assert.deepEqual(
			d.slices!.map(({ gids, holderId }) => [holderId, gids]),
			[
				["ben", [407]],
				["", [406]],
				["dom", [408]],
			],
		);
	});

	test("a claim stamped by a clock hours ahead isn't held till then", () => {
		const d = granted(undefined, "ben", [407], { now: NOW + 1e8 });
		assert.isFalse("grant" in claim(d, "dom", [407]));
	});
});

// A week, a month, a round simmed in one go: every day of it is claimed before
// any of it is in the room.
describe("a sim of several days", () => {
	type Over = {
		now?: number;
		day?: number;
		goneRuns?: string[];
		heard?: Record<string, number>;
		hasResult?: boolean;
		renewal?: boolean;
	};
	const claim = (
		existing: SimDayClaimDoc | undefined,
		who: string,
		day: number,
		gids: number[],
		over: Over = {},
	) => {
		const result = claimSimDaySlice(existing, {
			...ask(day, gids, over),
			...over,
			id: `${who}:${day}`,
			holderId: who.split("/")[0]!,
			holderRun: who,
		});
		return "doc" in result ? result.doc : result.refused;
	};
	const granted = (...args: Parameters<typeof claim>): SimDayClaimDoc => {
		const result = claim(...args);
		assert.notProperty(result, "grant");
		return result as SimDayClaimDoc;
	};
	const reason = (...args: Parameters<typeof claim>) => {
		const result = claim(...args);
		return "grant" in result ? result.reason : "granted";
	};
	const done = (d: SimDayClaimDoc, who: string, day: number, gids: number[]) =>
		completeSimDayGames(d, {
			stageKey: "sim:2000",
			day,
			gids,
			holderId: who.split("/")[0]!,
			holderRun: who,
			oldLeaseMs: LEASE,
		})!;
	// Day 31 is in the room, and ann sims from day 32 on.
	const week = () => {
		let d = done(
			granted(undefined, "ann/1", 31, [310, 311]),
			"ann/1",
			31,
			[310, 311],
		);
		for (const day of [32, 33, 34]) {
			d = granted(d, "ann/1", day, [day * 10]);
		}
		return d;
	};

	test("REGRESSION: one that came to nothing doesn't end the league", () => {
		const d = week();
		// While it may go on, its days are its.
		assert.strictEqual(reason(d, "ben/1", 32, [320]), "lease-held");
		assert.strictEqual(reason(d, "ann/2", 32, [320]), "lease-held");
		// Its page was closed: gone for the device itself at once, and for the
		// others once it has been quiet.
		const back = granted(d, "ann/2", 32, [320], { goneRuns: ["ann/1"] });
		assert.deepInclude(back, { day: 32, maxDay: 32, gids: [320] });
		assert.deepEqual(
			back.slices!.map(({ id }) => id),
			["ann/2:32"],
		);
		assert.strictEqual(
			reason(d, "ben/1", 32, [320], {
				now: NOW + 80_000,
				heard: { "ann/1": NOW },
			}),
			"granted",
		);
		assert.strictEqual(
			reason(d, "ben/1", 32, [320], { now: NOW + LEASE }),
			"granted",
		);
		// The same run, its sim having failed.
		assert.strictEqual(reason(d, "ann/1", 32, [320]), "granted");
		// And it goes on from there as ever.
		const on = done(back, "ann/2", 32, [320]);
		assert.strictEqual(
			reason(on, "ben/1", 32, [320], { now: NOW + 1e9 }),
			"games-already-simmed",
		);
		assert.strictEqual(reason(on, "ben/1", 33, [330]), "granted");
	});

	test("what the room has stays done, however far the sim went", () => {
		const late = { now: NOW + 1e9 };
		const d = week();
		assert.strictEqual(
			reason(d, "ben/1", 31, [310], late),
			"games-already-simmed",
		);
		assert.strictEqual(reason(d, "ben/1", 30, [300], late), "day-already-run");
		// Gone back to, the day keeps its marks.
		const back = granted(d, "ben/1", 31, [312], late);
		assert.deepEqual(back.verifiedGids, [310, 311]);
		assert.strictEqual(
			reason(back, "ann/1", 31, [311], late),
			"games-already-simmed",
		);
		// The whole of it arrived: its last day's mark says so.
		const all = done(d, "ann/1", 34, [340]);
		for (const day of [32, 33]) {
			assert.strictEqual(
				reason(all, "ben/1", day, [day * 10], late),
				"day-already-run",
			);
		}
	});

	test("a game of an earlier day that arrives late counts", () => {
		const late = { now: NOW + 1e9 };
		const d = done(week(), "ben/1", 32, [321]);
		assert.strictEqual(d.day, 34);
		assert.strictEqual(
			reason(d, "cat/1", 32, [321], late),
			"games-already-simmed",
		);
		assert.strictEqual(reason(d, "cat/1", 31, [312], late), "day-already-run");
		assert.strictEqual(reason(d, "cat/1", 32, [320], late), "granted");
		// Nothing to note: later days are in the room, or it is the newest.
		assert.isUndefined(done(done(d, "ann/1", 34, [340]), "ben/1", 33, [331]));
		assert.isUndefined(done(d, "ben/1", 31, [312]));
	});

	test("only a sim about to begin goes back: a claim made anew and a result waiting don't", () => {
		const late = { now: NOW + 1e9 };
		for (const more of [{ renewal: true }, { hasResult: true }]) {
			assert.strictEqual(
				reason(week(), "ann/1", 32, [320], { ...late, ...more }),
				"day-already-run",
			);
		}
	});

	test("an older build's document can't tell, and is believed for ten minutes", () => {
		const d = doc({ day: 34, maxDay: 34, at: NOW });
		const at = (now: number) => reason(d, "ben/1", 32, [320], { now });
		assert.strictEqual(
			at(NOW + SIM_DAY_UNPROVEN_GRACE_MS - 1),
			"day-already-run",
		);
		assert.strictEqual(at(NOW + SIM_DAY_UNPROVEN_GRACE_MS), "granted");
	});
});
