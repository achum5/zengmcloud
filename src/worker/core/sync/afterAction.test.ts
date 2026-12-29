import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { PHASE } from "../../../common/constants.ts";
import { g } from "../../util/index.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { afterAction } from "./afterAction.ts";
import {
	asOneSim,
	beginSingleGameSim,
	queueSoFar,
	resetSingleGameSims,
	setAfterActionHook,
} from "./afterActionHook.ts";
import { landBetweenEdits } from "./editTurns.ts";
import { setSyncEngine } from "./engineHolder.ts";
import {
	beginLiveSimNotificationHold,
	endLiveSimNotificationHold,
} from "./liveSimNotificationHold.ts";

// A minimal stand-in for the connected SyncEngine, recording what afterAction
// fans out to it.
const makeEngine = () => {
	const published: { label: string; count: number }[] = [];
	const notifications: { title: string; body: string; gids?: number[] }[] = [];
	const engine = {
		// Notifications now ride INTO the engine with the changeset (third
		// argument) instead of being published behind it - the engine holds them
		// until the changeset is confirmed in the log, so a push can never
		// announce data the room cannot fetch. For these tests, "handed to the
		// engine" is the observable contract.
		onLocalChangeset: async (
			changeset: any,
			label: string,
			handedNotifications?: any[],
		) => {
			published.push({ label, count: changeset.changes.length });
			notifications.push(...(handedNotifications ?? []));
			return "confirmed" as const;
		},
		getIsHost: () => true,
		getAuthority: () => undefined,
		localName: "Alex",
		publishNotification: async (n: any) => {
			notifications.push(n);
		},
	};
	return { engine, published, notifications };
};

describe("afterAction silent publishing", () => {
	beforeEach(async () => {
		resetG();
		g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
		g.setWithoutSavingToDB("season", 2026);
		g.setWithoutSavingToDB("userTids", [0]);
		await resetCache({
			teams: [
				{ tid: 0, region: "LA", name: "Lakers", abbrev: "LAL" },
				{ tid: 1, region: "Boston", name: "Celtics", abbrev: "BOS" },
			],
		});
		changeTracker.reset();
		changeTracker.enable();
	});

	afterEach(() => {
		changeTracker.disable();
		changeTracker.reset();
		setSyncEngine(undefined);
		setAfterActionHook(undefined);
		// Never let one test's hold leak into the next.
		endLiveSimNotificationHold();
		resetSingleGameSims();
	});

	// Record one finished game into the cache (inside a sim capture window, so it
	// lands in the change tracker just like a real sim would).
	const seedOneGame = async () => {
		changeTracker.beginSim();
		try {
			await idb.cache.games.add({
				gid: 0,
				season: 2026,
				day: 5,
				teams: [{ tid: 0 }, { tid: 1 }],
				won: { tid: 0, pts: 110 },
				lost: { tid: 1, pts: 105 },
			} as any);
		} finally {
			changeTracker.endSim();
		}
	};

	test("a normal sim publishes AND pushes a notification", async () => {
		const { engine, published, notifications } = makeEngine();
		setSyncEngine(engine as any);

		await seedOneGame();
		await afterAction("playMenu", "sim");

		assert.strictEqual(published.length, 1, "changeset must reach the room");
		assert.ok(published[0]!.count > 0);
		assert.ok(
			notifications.length >= 1,
			"a normal sim should push at least one notification",
		);
	});

	test("nothing of a sim is saved until it is queued", async () => {
		const { engine } = makeEngine();
		const waits: boolean[] = [];
		setSyncEngine({
			...engine,
			onLocalChangeset: async (
				_changeset: any,
				_label: string,
				_notifications: any,
				turn: { onQueued: () => void },
			) => {
				waits.push(idb.cache.savesWait);
				turn.onQueued();
				waits.push(idb.cache.savesWait);
				return "queued" as const;
			},
		} as any);
		changeTracker.setCanary(true);
		try {
			await seedOneGame();
			assert.isTrue(idb.cache.savesWait);
			await afterAction("playMenu", "sim");
			assert.deepStrictEqual(waits, [true, false]);
			assert.isFalse(idb.cache.savesWait);
		} finally {
			changeTracker.setCanary(false);
		}
	});

	// A day simmed while the line was bad: what takes long before it is queued
	// doesn't let a league mate's version in under it unseen.
	test("no version lands on what is taken from the tracker and not queued yet", async () => {
		const { engine } = makeEngine();
		const log: string[] = [];
		setSyncEngine({
			...engine,
			onLocalChangeset: async (
				_changeset: any,
				_label: string,
				_notifications: any,
				turn: { onQueued: () => void },
			) => {
				await new Promise((resolve) => setTimeout(resolve, 40_000));
				log.push("queued");
				turn.onQueued();
				return "queued" as const;
			},
		} as any);
		await seedOneGame();
		vi.useFakeTimers();
		try {
			const sim = afterAction("playMenu", "sim");
			await vi.advanceTimersByTimeAsync(1000);
			const landing = landBetweenEdits(async () => {
				log.push("landed");
			});
			await vi.advanceTimersByTimeAsync(50_000);
			await Promise.all([sim, landing]);
			assert.deepStrictEqual(log, ["queued", "landed"]);
		} finally {
			vi.useRealTimers();
		}
	});

	test("what couldn't be queued goes up next time as it would have", async () => {
		const { engine } = makeEngine();
		const captured: any[] = [];
		let full = true;
		setSyncEngine({
			...engine,
			onLocalChangeset: async (changeset: any) => {
				captured.push(structuredClone(changeset));
				if (full) {
					throw new Error("QuotaExceededError");
				}
				return "confirmed" as const;
			},
		} as any);
		await seedOneGame();
		const write = async (pop: number) => {
			const t = (await idb.cache.teams.get(1))!;
			t.pop = pop;
			await idb.cache.teams.put(t);
		};
		changeTracker.beginSim();
		await write(5);
		changeTracker.endSim();
		assert.isFalse(await afterAction("playMenu", "sim"));
		full = false;
		await changeTracker.runCaptured(() => write(6));
		assert.isTrue(await afterAction("playMenu", "sim"));
		const [failed, retried] = captured;
		assert.isNull(retried.before["games:0"]);
		assert.deepStrictEqual(retried.before, failed.before);
		assert.sameMembers(
			retried.changes.map(({ store, id }: any) => `${store}:${id}`),
			failed.changes.map(({ store, id }: any) => `${store}:${id}`),
		);
		assert.strictEqual(
			retried.changes.find(({ store }: any) => store === "teams").value.pop,
			6,
		);
	});

	test("a long sim that goes up in parts tells its news once, when it is over", async () => {
		const { engine, published, notifications } = makeEngine();
		setSyncEngine(engine as any);
		setAfterActionHook(afterAction);

		await seedOneGame();
		await queueSoFar();
		assert.strictEqual(published.length, 1);
		assert.strictEqual(notifications.length, 0);

		changeTracker.beginSim();
		await idb.cache.teams.put((await idb.cache.teams.get(1))!);
		changeTracker.endSim();
		await afterAction("playMenu", "sim");
		assert.strictEqual(published.length, 2);
		assert.isAtLeast(notifications.length, 1);
		assert.include(JSON.stringify(notifications), "110");
	});

	test("a silent sim still publishes but pushes NO notification", async () => {
		const { engine, published, notifications } = makeEngine();
		setSyncEngine(engine as any);

		await seedOneGame();
		// silent: true is how a single-game sim (Sim one game / live game) drains.
		await afterAction("playMenu", "sim", { silent: true });

		assert.strictEqual(
			published.length,
			1,
			"sync must stay sound - the game still reaches the room",
		);
		assert.ok(published[0]!.count > 0);
		assert.strictEqual(
			notifications.length,
			0,
			"a single-game sim must not ping anyone",
		);
	});

	test("the single-game action labels are silent even without the flag", async () => {
		// The generic worker wrapper fires afterAction("actions", "simGame"/
		// "liveGame") without the silent flag - these labels must self-silence so a
		// fire-and-forget live game can't ping anyone.
		for (const name of ["simGame", "liveGame"]) {
			const { engine, published, notifications } = makeEngine();
			setSyncEngine(engine as any);
			changeTracker.reset();
			await resetCache({
				teams: [
					{ tid: 0, region: "LA", name: "Lakers", abbrev: "LAL" },
					{ tid: 1, region: "Boston", name: "Celtics", abbrev: "BOS" },
				],
			});

			await seedOneGame();
			await afterAction("actions", name);

			assert.strictEqual(published.length, 1, `${name} must still sync`);
			assert.strictEqual(
				notifications.length,
				0,
				`${name} must not push a notification`,
			);
		}
	});

	// THE PLAYOFF INCIDENT: watching a game instead of simming it announced
	// nothing to anyone, ever. Silence during a live sim is there so the watcher
	// doesn't broadcast the score while they're on Q1 - but it dropped the push
	// rather than delaying it, and the silent window closes seconds in (when the
	// sim finishes COMPUTING), long before the playback ends. So nothing re-fired
	// it. A playoff run watched game by game told the room nothing.
	// (The engine keeps it in the room till then: lateNotices.test.ts.)
	test("a live sim's push goes up with its game, saying which it waits for", async () => {
		const { engine, published, notifications } = makeEngine();
		setSyncEngine(engine as any);

		beginLiveSimNotificationHold();
		await seedOneGame();
		await afterAction("actions", "liveGame");

		assert.strictEqual(published.length, 1, "the game still syncs immediately");
		assert.isNotEmpty(notifications);
		for (const { gids } of notifications) {
			assert.isNotEmpty(gids);
		}
		endLiveSimNotificationHold();
	});

	test("'Sim one game' stays silent outright - it has no playback to wait for", async () => {
		const { engine, published, notifications } = makeEngine();
		setSyncEngine(engine as any);

		// No hold armed: play.ts only arms it for a live sim (playByPlay).
		await seedOneGame();
		await afterAction("actions", "simGame");

		assert.strictEqual(published.length, 1);
		assert.strictEqual(notifications.length, 0);
	});

	// The label the engine sees decides whether a lost race means "rebase" or
	// "discard" (isTimelineAdvanceLabel), and a live sim's playback spawns
	// interleaved worker calls, any of which can be the one that drains the
	// game. Whichever it is, the result must go up AS a single game.
	test("a single game drained by an interleaved call publishes as one", async () => {
		const { engine, published } = makeEngine();
		setSyncEngine(engine as any);
		beginSingleGameSim();

		await seedOneGame();
		await afterAction("main", "updatePlayingTime");

		assert.strictEqual(published.length, 1);
		assert.strictEqual(published[0]!.label, "playMenu.simGame");
	});

	// Sim game clicked twice: the first sim's window closes while the second is
	// still writing its game. A drain in between must still see a single game.
	test("one sim closing its window leaves an overlapping one open", async () => {
		const { engine, published } = makeEngine();
		setSyncEngine(engine as any);
		const closeFirst = beginSingleGameSim();
		const closeSecond = beginSingleGameSim();
		closeFirst();
		closeFirst();

		await seedOneGame();
		await afterAction("main", "updatePlayingTime");

		assert.strictEqual(published.length, 1);
		assert.strictEqual(published[0]!.label, "playMenu.simGame");
		closeSecond();
	});

	test("a window opened before a reset can't close one opened after", async () => {
		const { engine, published } = makeEngine();
		setSyncEngine(engine as any);
		const closeStale = beginSingleGameSim();
		resetSingleGameSims();
		beginSingleGameSim();
		closeStale();

		await seedOneGame();
		await afterAction("main", "updatePlayingTime");

		assert.strictEqual(published[0]!.label, "playMenu.simGame");
	});

	test("a single game drained under its own label keeps it", async () => {
		const { engine, published } = makeEngine();
		setSyncEngine(engine as any);
		beginSingleGameSim();

		await seedOneGame();
		await afterAction("actions", "liveGame");

		assert.strictEqual(published[0]!.label, "actions.liveGame");
	});

	test("outside the single-game window, labels are left alone", async () => {
		const { engine, published } = makeEngine();
		setSyncEngine(engine as any);

		await seedOneGame();
		await afterAction("playMenu", "sim");

		assert.strictEqual(published[0]!.label, "playMenu.sim");
	});

	// A day (or more) being simmed, or a phase change under way, and an edit
	// made meanwhile - a lock toggled, or any page opened. It used to send what
	// there was of it: half a day, or half a new season, for good if the app was
	// closed before the rest was up.
	test("a day being simmed isn't sent by an edit made meanwhile, but whole when it is done", async () => {
		const { engine, published } = makeEngine();
		setSyncEngine(engine as any);
		setAfterActionHook(afterAction);
		let queued = 0;
		changeTracker.beginSim("playMenu.sim");
		try {
			await seedOneGame();
			assert.isTrue(
				await afterAction("main", "lockSet", { onQueued: () => (queued += 1) }),
			);
			assert.strictEqual(queued, 1, "the edit's turn is over");
			assert.strictEqual(published.length, 0);
			assert.isAbove(changeTracker.size(), 0);

			// (The sim itself says when a part of it is whole.)
			await queueSoFar();
			assert.strictEqual(published.length, 1);
			assert.strictEqual(published[0]!.label, "playMenu.sim");
		} finally {
			changeTracker.endSim("playMenu.sim");
		}
	});

	test("a GM's change made while a step runs here is noted, a page's own isn't", async () => {
		const engine = { ...makeEngine().engine, askedMidStep: vi.fn() };
		setSyncEngine(engine as any);
		await changeTracker.runAdvance(async () => {
			await seedOneGame();
			await afterAction("main", "sportsbookSettle", {
				onTurnedDown: () => {},
			});
			assert.strictEqual(engine.askedMidStep.mock.calls.length, 0);
			await afterAction("main", "setNote", { onTurnedDown: () => {} });
			assert.strictEqual(engine.askedMidStep.mock.calls.length, 1);
		});
	});

	test("nor picks made one after another by a call still going on", async () => {
		const { engine, published } = makeEngine();
		setSyncEngine(engine as any);
		await changeTracker.runAdvance(async () => {
			await seedOneGame();
			await afterAction("main", "lockSet");
			assert.strictEqual(published.length, 0);
		});
		await afterAction("playMenu", "untilYourNextPick");
		assert.strictEqual(published.length, 1);
	});

	test("a sim that hasn't written for minutes holds nobody's changes up", async () => {
		vi.useFakeTimers({ toFake: ["Date"] });
		const { engine, published } = makeEngine();
		setSyncEngine(engine as any);
		changeTracker.beginSim("playMenu.sim");
		try {
			await seedOneGame();
			vi.setSystemTime(Date.now() + 3 * 60 * 1000);
			await afterAction("main", "lockSet");
			assert.strictEqual(published.length, 1);
		} finally {
			changeTracker.endSim("playMenu.sim");
			vi.useRealTimers();
		}
	});

	test("one that breaks off with an error is dropped, not sent", async () => {
		const { engine, published } = makeEngine();
		const dropped: string[] = [];
		setSyncEngine({
			...engine,
			dropUnsent: async (what: string) => {
				dropped.push(what);
				changeTracker.reset();
			},
		} as any);
		setAfterActionHook(afterAction);
		let error: unknown;
		try {
			await asOneSim("playMenu.day", ["playMenu", "day"], async () => {
				await seedOneGame();
				throw new Error("Not today");
			});
		} catch (error_) {
			error = error_;
		}
		assert.strictEqual((error as Error).message, "Not today");
		assert.deepStrictEqual(dropped, ["playMenu.day"]);
		await afterAction("main", "lockSet");
		assert.strictEqual(published.length, 0);
	});

	test("an advance drained under its own label keeps it; once the sim is done, so does an edit", async () => {
		const { engine, published } = makeEngine();
		setSyncEngine(engine as any);
		changeTracker.beginSim("playMenu.day");
		await seedOneGame();
		await afterAction("playMenu", "untilPlayoffs", { bySim: true });
		changeTracker.endSim("playMenu.day");
		// (An edit's own write, in its own capture.)
		changeTracker.beginSim();
		try {
			await idb.cache.games.put({
				gid: 1,
				season: 2026,
				day: 6,
				teams: [{ tid: 0 }, { tid: 1 }],
			} as any);
		} finally {
			changeTracker.endSim();
		}
		await afterAction("main", "lockSet");

		assert.deepEqual(
			published.map((x) => x.label),
			["playMenu.untilPlayoffs", "main.lockSet"],
		);
	});

	test("auto play still running when a day sim inside it ends: still an advance", async () => {
		const { engine, published } = makeEngine();
		setSyncEngine(engine as any);
		changeTracker.beginSim("playMenu.day");
		changeTracker.beginSim("playMenu.sim");
		changeTracker.endSim("playMenu.sim");
		await seedOneGame();
		await afterAction("main", "queueSoFar", { bySim: true });
		changeTracker.endSim("playMenu.day");

		assert.strictEqual(published[0]!.label, "playMenu.day");
	});

	test("a full-day sim to a game (simToGame) DOES notify", async () => {
		// simToGame sims whole days up to a target game, so it is a real sim and
		// must still notify - it must NOT be caught by the single-game silencing.
		const { engine, published, notifications } = makeEngine();
		setSyncEngine(engine as any);

		await seedOneGame();
		await afterAction("actions", "simToGame");

		assert.strictEqual(published.length, 1);
		assert.ok(
			notifications.length >= 1,
			"simToGame is a multi-day sim and should notify",
		);
	});
});
