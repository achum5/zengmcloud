import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { resetG } from "../../../test/helpers.ts";
import { SimDayRoom } from "../../../test/simDayRoom.ts";
import { g } from "../../util/index.ts";
import * as toUI from "../../util/toUI.ts";
import { setSyncEngine } from "./engineHolder.ts";
import { syncRunId } from "./instanceOwner.ts";
import { holdRunLock } from "./runAlive.ts";
import { startRunBeat, stopRunBeat } from "./runBeat.ts";
import {
	claimSimDayFence,
	completeClaimedSimDayFence,
	completeDeferredSimDayFence,
	fencedGamesIn,
	giveBackSimDaySlices,
	lastSimDayRejection,
	releaseUnplayedSlices,
	renewSimDaySlices,
	revalidateQueuedSingleGame,
	setupSimDayFence,
	sliceBeingWritten,
	slicePlayed,
	teardownSimDayFence,
} from "./simDayFence.ts";

// THIS DEVICE ("me") IN A ROOM WITH OTHERS, over one real fence document
// (test/simDayRoom.ts). The others ask the room directly.

const MIN = 60_000;
const stage = "sim:2026";
const START = 1_784_169_868_841;

let room: SimDayRoom;
let me: ReturnType<SimDayRoom["device"]>;
// Games whose result is waiting on this device to go up.
let waiting: number[];

const settled = async () => {
	for (let i = 0; i < 10; i++) {
		await Promise.resolve();
	}
};

type Ask = Parameters<SimDayRoom["claim"]>[1];
const asked = (
	who: string,
	day: number,
	gids: number[],
	more: Partial<Ask> = {},
): Ask => ({
	id: `${who}-${day}-${gids.join()}-${Date.now()}`,
	stageKey: stage,
	day,
	gids,
	leaseMs: 2 * MIN,
	run: `${who}-run`,
	...more,
});
const other = (...ask: Parameters<typeof asked>) =>
	room.claim(ask[0], asked(...ask));

// Another device that claimed and simmed games, and the room has them.
const otherPlays = async (who: string, day: number, gids: number[]) => {
	assert.isTrue(other(who, day, gids).granted);
	await room.device(who).transport.completeSimDay!({
		stageKey: stage,
		day,
		gids,
		oldLeaseMs: 2 * MIN,
		run: `${who}-run`,
	});
};

beforeEach(() => {
	vi.useFakeTimers();
	vi.setSystemTime(START);
	resetG();
	g.setWithoutSavingToDB("season", 2026);
	g.setWithoutSavingToDB("smartCpu", true);
	waiting = [];
	setSyncEngine({
		catchUp: async () => true,
		drainOutbox: async () => true,
		hasGameWaiting: async (gids: number[]) =>
			gids.some((gid) => waiting.includes(gid)),
	} as any);
	room = new SimDayRoom();
	me = room.device("me");
	setupSimDayFence(me.transport);
});
afterEach(() => {
	teardownSimDayFence();
	setSyncEngine(undefined);
	vi.unstubAllGlobals();
	vi.useRealTimers();
});

// A sim of this device's, as game/play.ts runs one.
const sim = () => ({});
const claimGame = (gid: number, owner: object, day = 12) =>
	claimSimDayFence(day, [gid], { singleGame: true, owner });
const playGame = async (gid: number, owner: object, day = 12) => {
	assert.isTrue(await claimGame(gid, owner, day));
	sliceBeingWritten(owner);
	slicePlayed(owner);
};

const gameEntry = (action: string, games: { gid: number; day: number }[]) => ({
	action,
	changeset: {
		changes: games.map((gm) => ({
			store: "games" as any,
			id: gm.gid,
			type: "put" as const,
			value: { gid: gm.gid, day: gm.day },
		})),
	},
});

describe("a game claimed and never played", () => {
	// THE FIELD FAILURE (2026-12-28, CLE at CHA): one game nobody could sim, on
	// any device, and the day it was on with it. The first try had claimed the
	// game and died; a claim on another game made the next try a refusal; and
	// the sim that was refused, on its way out, closed "its" claim - marking a
	// game nobody had played as done, for good.
	test("REGRESSION: a sim that is refused marks nothing done", async () => {
		const first = sim();
		assert.isTrue(await claimGame(77, first));
		// Its lease lapses and someone else is on the game when it is tried
		// again here.
		vi.advanceTimersByTime(3 * MIN);
		assert.isTrue(other("dom", 12, [77]).granted);
		assert.isFalse(await claimGame(77, first));
		assert.strictEqual(lastSimDayRejection()?.reason, "lease-held");
		completeClaimedSimDayFence({ synced: true, owner: first });
		await settled();
		assert.deepEqual(me.done, []);
		assert.isUndefined(room.doc!.completedGids);
	});

	test("a sim that fails hands its game back at once", async () => {
		const failing = sim();
		assert.isTrue(await claimGame(77, failing));
		assert.isFalse(other("dom", 12, [77]).granted);
		releaseUnplayedSlices(failing);
		await settled();
		assert.isTrue(other("dom", 12, [77]).granted);
	});

	test("...but not one it had begun to write", async () => {
		const failing = sim();
		assert.isTrue(await claimGame(77, failing));
		sliceBeingWritten(failing);
		releaseUnplayedSlices(failing);
		await settled();
		assert.deepEqual(me.released, []);
		completeClaimedSimDayFence({ synced: true, owner: failing });
		await settled();
		assert.deepEqual(me.done, [], "nor is it done");
		// (Its lease is what frees it, and nothing here keeps that going.)
		vi.advanceTimersByTime(1.5 * MIN);
		renewSimDaySlices();
		await settled();
		vi.advanceTimersByTime(MIN);
		assert.isTrue(other("dom", 12, [77]).granted);
	});

	test("one sim ending never hands back another's game", async () => {
		const [first, second] = [sim(), sim()];
		await playGame(77, first);
		assert.isTrue(await claimGame(78, second));
		completeClaimedSimDayFence({ synced: true, owner: first });
		releaseUnplayedSlices(first);
		await settled();
		assert.deepEqual(me.done, [{ day: 12, gids: [77] }]);
		assert.isFalse(other("dom", 12, [78]).granted);
	});

	// A phone on a bad connection: the claim got there, the answer didn't come
	// back in time, and the player was told somebody else had the game. It was
	// his own claim that then kept everybody out.
	test("a claim that times out here and lands anyway is handed back", async () => {
		const { claimSimDay } = me.transport;
		me.transport.claimSimDay = async (ask) => {
			await new Promise((resolve) => {
				setTimeout(resolve, 15_000);
			});
			return claimSimDay!(ask);
		};
		const claiming = claimGame(77, sim());
		await vi.advanceTimersByTimeAsync(10_000);
		assert.isFalse(await claiming);
		assert.deepEqual(lastSimDayRejection(), { reason: "no-answer" });
		await vi.advanceTimersByTimeAsync(5_000);
		assert.strictEqual(me.released.length, 1);
		assert.isTrue(other("dom", 12, [77]).granted);
	});

	test("...unless it was asked for again meanwhile, and is being played", async () => {
		const { claimSimDay } = me.transport;
		let slow = 15_000;
		me.transport.claimSimDay = async (ask) => {
			const ms = slow;
			slow = 0;
			await new Promise((resolve) => {
				setTimeout(resolve, ms);
			});
			return claimSimDay!(ask);
		};
		const claiming = claimGame(77, sim());
		await vi.advanceTimersByTimeAsync(10_000);
		assert.isFalse(await claiming);
		const again = claimGame(77, sim());
		await vi.advanceTimersByTimeAsync(0);
		assert.isTrue(await again);
		// The first one, landing now, hands back only itself.
		await vi.advanceTimersByTimeAsync(5_001);
		assert.strictEqual(me.released.length, 1);
		assert.isFalse(other("dom", 12, [77]).granted);
	});

	test("the room not answering isn't somebody else having the game", async () => {
		me.transport.claimSimDay = async () => {
			throw new Error("unavailable");
		};
		assert.isFalse(await claimGame(77, sim()));
		assert.deepEqual(lastSimDayRejection(), { reason: "no-answer" });
	});
});

describe("the app closed in the middle of a sim", () => {
	const locks = (alive: string[]) => {
		const held = [syncRunId(), ...alive].map((run) => ({
			name: `zengm-sync-run:${run}`,
		}));
		vi.stubGlobal("navigator", {
			locks: {
				request: () => new Promise(() => {}),
				query: async () => ({ held }),
			},
		});
		holdRunLock();
	};

	test("opened again on the same device, it has its game back at once", async () => {
		assert.isTrue(other("me", 12, [77], { run: "before" }).granted);
		locks([]);
		assert.isTrue(await claimGame(77, sim()));
	});

	test("REGRESSION: opened again in the middle of a week's sim, it starts the week over", async () => {
		for (const day of [12, 13, 14]) {
			assert.isTrue(other("me", day, [day * 10], { run: "before" }).granted);
		}
		locks(["before"]);
		assert.isFalse(await claimSimDayFence(12, [120], { owner: sim() }));
		assert.strictEqual(lastSimDayRejection()?.reason, "lease-held");
		locks([]);
		const owner = sim();
		for (const day of [12, 13]) {
			assert.isTrue(await claimSimDayFence(day, [day * 10], { owner }));
			sliceBeingWritten(owner);
			slicePlayed(owner);
		}
		completeClaimedSimDayFence({ synced: true, owner });
		await settled();
		assert.deepEqual(me.done, [{ day: 13, gids: [130] }]);
		assert.isFalse(other("ben", 12, [120]).granted);
	});

	test("one that failed on a later day can be begun again", async () => {
		const first = sim();
		for (const day of [12, 13, 14]) {
			assert.isTrue(await claimSimDayFence(day, [day * 10], { owner: first }));
		}
		releaseUnplayedSlices(first);
		await settled();
		assert.isTrue(await claimSimDayFence(12, [120], { owner: sim() }));
		assert.strictEqual(room.doc!.day, 12);
	});

	test("not while that copy is still open, in another tab", async () => {
		assert.isTrue(other("me", 12, [77], { run: "before" }).granted);
		locks(["before"]);
		assert.isFalse(await claimGame(77, sim()));
		assert.strictEqual(lastSimDayRejection()?.reason, "lease-held");
	});

	test("not if it left the game's result waiting to go up", async () => {
		assert.isTrue(other("me", 12, [77], { run: "before" }).granted);
		locks([]);
		waiting = [77];
		assert.isFalse(await claimGame(77, sim()));
		assert.deepEqual(lastSimDayRejection(), { reason: "waiting-here" });
	});

	test("another device waits for the game's own lease, and no longer (an older build's)", async () => {
		const ask = { ...asked("ben", 12, [77]) };
		assert.isTrue(room.claim("ben", ask, { heardOf: false }).granted);
		vi.advanceTimersByTime(MIN);
		// The device in charge plays the rest of the night meanwhile.
		assert.isTrue(other("simmer", 12, [80, 81], { leaseMs: 10 * MIN }).granted);
		assert.isFalse(await claimGame(77, sim()));
		assert.deepEqual(lastSimDayRejection(), {
			reason: "lease-held",
			until: START + 2 * MIN,
		});
		vi.advanceTimersByTime(MIN);
		assert.isTrue(await claimGame(77, sim()));
	});
});

// THE FIELD FAILURE (2026-12-29, 10:13 PM, HOU at NOP): the night's last game,
// tapped on a phone that was gone a moment later. Whoever plays the last one ends
// the day with it, front offices and all, so its claim was good for ten minutes,
// and for ten minutes nobody could sim it.
describe("a claim lasts while its device is there", () => {
	const TEN = { leaseMs: 10 * MIN };

	test("REGRESSION: a phone gone right after its claim keeps the night's last game a minute, not ten", async () => {
		assert.isTrue(other("ben", 172, [37765], TEN).granted);
		await vi.advanceTimersByTimeAsync(30_000);
		assert.isFalse(await claimGame(37765, sim(), 172));
		assert.deepEqual(lastSimDayRejection(), {
			reason: "lease-held",
			until: START + 75_000,
		});
		// (Tapped again when Alex did.)
		await vi.advanceTimersByTimeAsync(85_000);
		assert.isTrue(await claimGame(37765, sim(), 172));
		assert.deepEqual(
			room.doc!.slices!.map(({ holderId, gids }) => [holderId, gids]),
			[["me", [37765]]],
		);
	});

	test("a page that goes on beating keeps it, however long its sim takes", async () => {
		assert.isTrue(other("ben", 172, [37765], TEN).granted);
		for (let at = 0; at < 9 * MIN; at += MIN) {
			await vi.advanceTimersByTimeAsync(MIN);
			assert.isFalse(await claimGame(37765, sim(), 172), `${at}`);
			// (A desktop tab nobody looks at runs its timers once a minute.)
			room.beat("ben-run");
		}
		await vi.advanceTimersByTimeAsync(MIN);
		assert.isTrue(await claimGame(37765, sim(), 172), "to its lease's end");
	});

	test("an older build, never heard of, keeps its whole lease", async () => {
		room.claim("ben", asked("ben", 172, [37765], TEN), { heardOf: false });
		await vi.advanceTimersByTimeAsync(9 * MIN);
		assert.isFalse(await claimGame(37765, sim(), 172));
		await vi.advanceTimersByTimeAsync(MIN);
		assert.isTrue(await claimGame(37765, sim(), 172));
	});

	// Its other claim's last beat was long ago; this one is new.
	test("a new claim is never taken for a quiet one", async () => {
		assert.isTrue(other("ben", 172, [1]).granted);
		await vi.advanceTimersByTimeAsync(5 * MIN);
		assert.isTrue(other("ben", 172, [2], TEN).granted);
		assert.isFalse(await claimGame(2, sim(), 172));
	});

	// Back after somebody else took it over: it doesn't go up on top of theirs.
	test("a device that comes back asks before its result goes up", async () => {
		await playGame(37765, sim(), 172);
		vi.advanceTimersByTime(2 * MIN);
		assert.isTrue(other("alex", 172, [37765], TEN).granted);
		assert.strictEqual(
			await revalidateQueuedSingleGame(
				gameEntry("playMenu.simGame", [{ gid: 37765, day: 172 }]),
			),
			"wait",
		);
	});

	describe("this device's page", () => {
		let said: ("start" | "stop")[];
		let target: any;
		beforeEach(() => {
			said = [];
			me.transport.runBeatTarget = async () => ({
				projectId: "p",
				path: ["leagues", "room", "control", "runBeats"],
				token: "t",
				uid: "me",
			});
			vi.spyOn(toUI, "toUIWithoutWaiting").mockImplementation(((
				name: string,
				[message]: any[],
			) => {
				if (name === "runBeat") {
					said.push("start" in message ? "start" : "stop");
					target = message.start ?? target;
				}
			}) as any);
		});
		afterEach(() => {
			vi.restoreAllMocks();
		});

		test("goes on while the league is still marked as being simmed", async () => {
			const owner = sim();
			await startRunBeat(me.transport, 60_000, "sim");
			await playGame(77, owner);
			assert.deepEqual(said, ["start", "start"]);
			stopRunBeat("sim");
			stopRunBeat("sim");
			assert.deepEqual(said, ["start", "start"], "the game is still held");
			await startRunBeat(me.transport, 60_000, "sim");
			stopRunBeat("day");
			assert.lengthOf(said, 3);
			stopRunBeat("sim");
			assert.strictEqual(said.at(-1), "stop");
		});

		test("beats from the claim to the result being in the room", async () => {
			const owner = sim();
			await playGame(77, owner);
			assert.deepEqual(said, ["start"]);
			assert.strictEqual(target.run, syncRunId());
			assert.strictEqual(target.until, START + 2 * MIN);
			completeClaimedSimDayFence({ synced: false, owner });
			releaseUnplayedSlices(owner);
			assert.deepEqual(said, ["start"], "still waiting to go up");
			completeDeferredSimDayFence();
			assert.deepEqual(said, ["start", "stop"]);
		});

		test("...on past the lease it began with, while it is needed", async () => {
			await playGame(77, sim());
			for (let i = 0; i < 6; i++) {
				await vi.advanceTimersByTimeAsync(MIN / 2);
				renewSimDaySlices();
			}
			await settled();
			assert.isAbove(target.until, Date.now() + MIN);
			assert.notInclude(said, "stop");
		});

		test("not for a claim refused; and it stops when its sim comes to nothing", async () => {
			assert.isTrue(other("dom", 12, [78]).granted);
			assert.isFalse(await claimGame(78, sim()));
			assert.deepEqual(said, []);
			const failing = sim();
			assert.isTrue(await claimGame(77, failing));
			assert.strictEqual(said.at(-1), "start");
			releaseUnplayedSlices(failing);
			assert.strictEqual(said.at(-1), "stop");
		});

		// "Sim game" on two games, one right after the other.
		test("a game's upload landing while the next is claimed leaves it beating", async () => {
			const [first, second] = [sim(), sim()];
			await playGame(77, first);
			const { claimSimDay } = me.transport;
			me.transport.claimSimDay = async (ask) => {
				completeClaimedSimDayFence({ synced: true, owner: first });
				return claimSimDay!(ask);
			};
			assert.isTrue(await claimGame(78, second));
			assert.deepEqual(said, ["start", "stop", "start"]);
		});

		test("a whole day waiting to go up is still beaten for", async () => {
			const owner = sim();
			assert.isTrue(await claimSimDayFence(12, [77, 78], { owner }));
			sliceBeingWritten(owner);
			slicePlayed(owner);
			completeClaimedSimDayFence({ synced: false, owner });
			releaseUnplayedSlices(owner);
			assert.deepEqual(said, ["start"]);
			completeDeferredSimDayFence();
			assert.deepEqual(said, ["start", "stop"]);
		});

		test("a token that never comes doesn't keep the sim", async () => {
			me.transport.runBeatTarget = () => new Promise(() => {});
			const claiming = claimGame(77, sim());
			await vi.advanceTimersByTimeAsync(2000);
			assert.isTrue(await claiming);
		});
	});
});

describe("completion", () => {
	test("a confirmed publish completes the slice at once", async () => {
		const owner = sim();
		await playGame(77, owner);
		completeClaimedSimDayFence({ synced: true, owner });
		await settled();
		assert.deepEqual(me.done, [{ day: 12, gids: [77] }]);
		assert.deepEqual(room.doc!.verifiedGids, [77]);
		vi.advanceTimersByTime(60 * MIN);
		assert.deepInclude(other("dom", 12, [77]), {
			granted: false,
			reason: "games-already-simmed",
		});
	});

	// THE PHONE PUT AWAY. "Sim my game", pocket the phone before the upload
	// lands: the result is durably queued and WILL go up when the app comes
	// back, so the slice must not be handed to the room's next scheduled sim as
	// crash recovery.
	test("a queued single game completes when its upload lands, not before", async () => {
		const owner = sim();
		await playGame(77, owner);
		completeClaimedSimDayFence({ synced: false, owner });
		releaseUnplayedSlices(owner);
		await settled();
		assert.deepEqual(me.done, [], "nothing confirmed yet");

		completeDeferredSimDayFence();
		await settled();
		assert.deepEqual(me.done, [{ day: 12, gids: [77] }]);
		// Once only.
		completeDeferredSimDayFence();
		await settled();
		assert.strictEqual(me.done.length, 1);
	});

	test("...and stays this device's while the app waits to upload it", async () => {
		const owner = sim();
		await playGame(77, owner);
		completeClaimedSimDayFence({ synced: false, owner });
		releaseUnplayedSlices(owner);
		for (let i = 0; i < 20; i++) {
			await vi.advanceTimersByTimeAsync(MIN / 2);
			renewSimDaySlices();
			await settled();
			assert.isFalse(other("simmer", 12, [77]).granted, `${i / 2} minutes`);
		}
	});

	test("a queued whole DAY is left to its lease, as before", async () => {
		// A day advance can still be discarded by the engine if it lost a race;
		// completing it on a later unrelated upload would fence games the room
		// never received.
		const owner = sim();
		assert.isTrue(await claimSimDayFence(12, [70, 71, 72], { owner }));
		sliceBeingWritten(owner);
		slicePlayed(owner);
		completeClaimedSimDayFence({ synced: false, owner });
		completeDeferredSimDayFence();
		await settled();
		assert.deepEqual(me.done, []);
	});

	test("a sim of several days closes its last", async () => {
		const owner = sim();
		for (const day of [12, 13, 14]) {
			assert.isTrue(await claimSimDayFence(day, [day * 10], { owner }));
			sliceBeingWritten(owner);
			slicePlayed(owner);
		}
		completeClaimedSimDayFence({ synced: true, owner });
		await settled();
		assert.deepEqual(me.done, [{ day: 14, gids: [140] }]);
	});
});

// With the smart CPU, one day's front offices can hold the worker for
// minutes: a day still being simmed must not read as a crashed one. A game on
// its own has none of that in it.
test("how long a claim holds", async () => {
	const leases = async (smartCpu: boolean) => {
		g.setWithoutSavingToDB("smartCpu", smartCpu);
		me.asked.length = 0;
		const day = smartCpu ? 13 : 12;
		await claimSimDayFence(day, [day * 10]);
		await claimSimDayFence(day, [day * 10 + 1], { singleGame: true });
		await claimSimDayFence(day, [day * 10 + 2], {
			singleGame: true,
			endsDay: true,
		});
		return me.asked.map(({ leaseMs }) => leaseMs);
	};
	assert.deepEqual(await leases(false), [90_000, 2 * MIN, 90_000]);
	assert.deepEqual(await leases(true), [10 * MIN, 2 * MIN, 10 * MIN]);
});

test("why a claim was refused is kept for the message, and cleared by a grant", async () => {
	await otherPlays("simmer", 90, [30_000]);
	assert.isFalse(await claimGame(21_828, sim(), 79));
	assert.strictEqual(lastSimDayRejection()?.reason, "day-already-run");
	assert.isTrue(await claimGame(30_001, sim(), 90));
	assert.isUndefined(lastSimDayRejection());
});

describe("revalidateQueuedSingleGame", () => {
	const entry = gameEntry("playMenu.simGame", [{ gid: 77, day: 12 }]);

	// Claimed, played, publish attempt failed, completion deferred.
	const queueOne = async () => {
		const owner = sim();
		await playGame(77, owner);
		completeClaimedSimDayFence({ synced: false, owner });
		releaseUnplayedSlices(owner);
		me.asked.length = 0;
	};

	test("reads the fenced games off the changeset", () => {
		assert.deepEqual(fencedGamesIn(entry), { day: 12, gids: [77] });
		assert.isUndefined(
			fencedGamesIn(gameEntry("main.updatePlayingTime", [{ gid: 1, day: 2 }])),
			"not a single-game label",
		);
		assert.isUndefined(
			fencedGamesIn({ action: "playMenu.simGame", changeset: { changes: [] } }),
		);
	});

	test("a college game is fenced on the pro day it was claimed on", () => {
		const collegeGid = 2026 * 100000 + 5;
		const entry = gameEntry("actions.simGame", []);
		entry.changeset.changes.push({
			store: "games" as any,
			id: collegeGid,
			type: "put",
			value: { gid: collegeGid, day: 40, fenceDay: 12 } as any,
		});
		assert.deepEqual(fencedGamesIn(entry), { day: 12, gids: [collegeGid] });
		// Played with no slice of its own (a day's): not one.
		(entry.changeset.changes[0]!.value as any).fenceDay = undefined;
		assert.isUndefined(fencedGamesIn(entry));
	});

	test("a result just played goes up without asking", async () => {
		await playGame(77, sim());
		me.asked.length = 0;
		// (Another device claiming a slice of the same day changes nothing.)
		assert.isTrue(other("dom", 12, [78]).granted);
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "publish");
		assert.deepEqual(me.asked, []);
	});

	// THE PHONE PUT AWAY MID-SIM, past its lease. (Whether its result still
	// counts is for the version that brings the other one to say: v2/moves.ts.)
	test("a first attempt that took longer than the lease is asked about", async () => {
		await playGame(77, sim());
		me.asked.length = 0;
		vi.advanceTimersByTime(5 * MIN);
		await otherPlays("simmer", 12, [77]);
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "publish");
		assert.lengthOf(me.asked, 1);
	});

	test("...and holds the game again while it goes up", async () => {
		const owner = sim();
		await playGame(77, owner);
		vi.advanceTimersByTime(5 * MIN);
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "publish");
		assert.isFalse(other("simmer", 12, [77]).granted);
		completeClaimedSimDayFence({ synced: true, owner });
		await settled();
		assert.deepEqual(me.done, [{ day: 12, gids: [77] }]);
	});

	// THE RESTARTED PHONE: the result was queued in an earlier session, so this
	// session has no record of it - and the room has since played on.
	test("a result queued before a restart holds nothing if the room played on", async () => {
		await otherPlays("simmer", 30, [200]);
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "publish");
	});

	test("a result queued before a restart publishes if still ours to give", async () => {
		assert.isTrue(other("me", 12, [77], { run: "before" }).granted);
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "publish");
		assert.isFalse(other("simmer", 12, [77]).granted, "held while it goes up");
		completeDeferredSimDayFence();
		await settled();
		assert.deepEqual(room.doc!.verifiedGids, [77], "and done once it's up");
	});

	// THE REPLAYED GAME, from the other side: the room simmed it while we were
	// away. Our result is now a second sim of a game the room already has.
	test("a game the room completed elsewhere is not ours to complete", async () => {
		await queueOne();
		vi.advanceTimersByTime(5 * MIN);
		await otherPlays("simmer", 12, [77, 78, 79]);
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "publish");
		// And nothing left to complete later.
		completeDeferredSimDayFence();
		await settled();
		assert.deepEqual(me.done, []);
	});

	test("...even marked so by an older build, however long ago", async () => {
		await queueOne();
		room.doc = {
			holderId: "simmer",
			stageKey: stage,
			day: 12,
			gids: [77],
			at: Date.now(),
			maxDay: 12,
			completedGids: [77],
		};
		vi.advanceTimersByTime(60 * MIN);
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "publish");
	});

	test("...nor one of a day the room has moved past", async () => {
		await queueOne();
		vi.advanceTimersByTime(5 * MIN);
		assert.isTrue(other("simmer", 14, [90]).granted);
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "publish");
	});

	test("somebody mid-sim on these games means wait", async () => {
		await queueOne();
		vi.advanceTimersByTime(5 * MIN);
		assert.isTrue(other("simmer", 12, [77]).granted);
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "wait");
		vi.advanceTimersByTime(5 * MIN);
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "publish");
	});

	// THE FIELD FAILURE (2026-12-28, ORL at BOS): simmed on a phone while the
	// device in charge simmed the games that had tipped, so its upload waited
	// for that. By then that device's was the day's newest claim, the only one
	// whose holder was written down: the phone was told its own game was
	// somebody else's, for ten minutes from the latest claim, and there was one
	// every few minutes all night. The day couldn't end meanwhile either.
	test("REGRESSION: other games being simmed all night don't keep a result from going up", async () => {
		await queueOne();
		for (let gid = 80; gid < 90; gid++) {
			assert.isTrue(other("simmer", 12, [gid], { leaseMs: 10 * MIN }).granted);
			assert.strictEqual(
				await revalidateQueuedSingleGame(entry),
				"publish",
				`with ${gid} claimed`,
			);
			vi.advanceTimersByTime(MIN);
		}
		// The day waits for it (its game isn't played again), and ends once it's
		// up.
		assert.deepInclude(other("simmer", 12, [77, 95]), {
			granted: false,
			reason: "lease-held",
		});
		completeDeferredSimDayFence();
		await settled();
		assert.isTrue(other("simmer", 12, [95]).granted);
	});

	test("...nor on the app opened again since", async () => {
		assert.isTrue(other("me", 12, [77], { run: "before" }).granted);
		assert.isTrue(other("simmer", 12, [80], { leaseMs: 10 * MIN }).granted);
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "publish");
	});

	test("no answer from the room means wait", async () => {
		await queueOne();
		vi.advanceTimersByTime(5 * MIN);
		me.transport.claimSimDay = async () => {
			throw new Error("offline");
		};
		assert.strictEqual(await revalidateQueuedSingleGame(entry), "wait");
	});

	test("an entry that is not a single game is never questioned", async () => {
		await otherPlays("simmer", 12, [77]);
		assert.strictEqual(
			await revalidateQueuedSingleGame(
				gameEntry("main.updatePlayingTime", [{ gid: 77, day: 12 }]),
			),
			"publish",
		);
	});
});

// THE FIELD CAPTURE: playoff games simmed one after another on the device in
// charge of simming. The gameSim lock frees before a game finishes uploading, so
// the second "Sim game" claimed while the first was still publishing, and the
// first call's drain then swept the second game's records into its own entry.
// The first game's completion used to close the SECOND game's claim (one shared
// slot), that entry was then refused as "games-already-simmed" on the very
// device that simmed it, and the game never reached anyone else.
describe("overlapping single-game sims", () => {
	// Simmed on top of a game the room had already (v2/moves.ts): nobody has it.
	test("a game taken back is anybody's again, and never marked done", async () => {
		const [first, second] = [sim(), sim()];
		await playGame(77, first);
		await playGame(78, second);
		completeClaimedSimDayFence({ synced: false, owner: first });
		assert.isFalse(other("simmer", 12, [77]).granted);
		giveBackSimDaySlices({ gids: [77], advance: false });
		await settled();
		assert.isTrue(other("simmer", 12, [77]).granted);
		assert.isFalse(other("simmer", 12, [78]).granted, "the other still ours");
		completeDeferredSimDayFence();
		completeClaimedSimDayFence({ synced: true, owner: first });
		await settled();
		assert.deepEqual(me.done, []);
	});

	test("...and a day, with its end", async () => {
		const day = sim();
		assert.isTrue(await claimSimDayFence(40, [1, 2, 3], { owner: day }));
		sliceBeingWritten(day);
		slicePlayed(day);
		giveBackSimDaySlices({ gids: [], advance: true });
		completeClaimedSimDayFence({ synced: true, owner: day });
		await settled();
		assert.deepEqual(me.done, []);
		assert.isTrue(other("simmer", 40, [1, 2, 3]).granted);
	});

	test("each game closes its own claim, and the swept game still publishes", async () => {
		const [first, second] = [sim(), sim()];
		await playGame(21995, first, 92);
		await playGame(21998, second, 92);

		// Game 1 lands and closes - only game 1.
		completeClaimedSimDayFence({ synced: true, owner: first });
		await settled();
		assert.deepEqual(me.done, [{ day: 92, gids: [21995] }]);

		// Game 2's records went out under the generic label.
		const swept = gameEntry("actions.simGame", [{ gid: 21998, day: 92 }]);
		assert.strictEqual(await revalidateQueuedSingleGame(swept), "publish");

		// Game 2's own drain found nothing (already swept) while that entry was
		// still on its way up: deferred, not closed.
		completeClaimedSimDayFence({ synced: false, owner: second });
		await settled();
		assert.strictEqual(me.done.length, 1);
		// The deferred game is still ours.
		assert.strictEqual(await revalidateQueuedSingleGame(swept), "publish");

		completeDeferredSimDayFence();
		await settled();
		assert.deepEqual(me.done[1], { day: 92, gids: [21998] });
	});

	test("a game this session closed itself is never dropped as someone else's", async () => {
		const owner = sim();
		await playGame(21998, owner, 92);
		completeClaimedSimDayFence({ synced: true, owner });
		await settled();
		assert.isTrue(other("dom", 92, [21999]).granted);
		vi.advanceTimersByTime(5 * MIN);
		assert.strictEqual(
			await revalidateQueuedSingleGame(
				gameEntry("actions.simGame", [{ gid: 21998, day: 92 }]),
			),
			"publish",
		);
	});

	test("a day sim's completion is not taken by a single game claimed after it", async () => {
		const [day, game] = [sim(), sim()];
		assert.isTrue(await claimSimDayFence(40, [1, 2, 3], { owner: day }));
		sliceBeingWritten(day);
		slicePlayed(day);
		await playGame(9, game, 40);
		completeClaimedSimDayFence({ synced: true, owner: day });
		await settled();
		assert.deepEqual(me.done, [{ day: 40, gids: [1, 2, 3] }]);
	});
});
