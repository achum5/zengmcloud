import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { PHASE } from "../../common/constants.ts";
import {
	clockFrom,
	clockReaches,
	msPerClockMinute,
	playoffClockTo,
	type ClockDay,
	type LeagueClock,
} from "../../common/leagueClock.ts";
import type { SyncedAutoPlay } from "../../common/types.ts";
import {
	autoPlayCountdownText,
	autoPlayCountdownVisible,
} from "./autoPlayCountdownVisible.ts";
import type { autoPlayScheduler as Scheduler } from "./autoPlayScheduler.ts";

// A CLOUD LEAGUE ON THE REAL CLOCK, with several devices in it: each its own
// copy of the real scheduler (its own storage, connection and tabs), around one
// league the device in charge of simming moves on, and the one snapshot of the
// schedule it shares with the room. What every header says is worked out as
// AutoPlayCountdown does: the simmer from its own scheduler, everybody else
// from the snapshot.

const MIN = 60_000;
const NOON = new Date(2026, 11, 21, 12).getTime();
const LID = 1;

type FakeGame = { gid: number; tip: number; user?: string };

// Each user's team.
const TEAMS = [{ abbrev: "ATL" }, { abbrev: "BOS" }, { abbrev: "MIL" }];
const TIDS: Record<string, number> = { Dom: 1, Ben: 2 };

class Room {
	days: {
		key: string;
		all: FakeGame[];
		left: FakeGame[];
		stop: boolean;
		playoffs: boolean;
		collegeOnly: boolean;
	}[];
	snapshot: SyncedAutoPlay | undefined;
	phase: number = PHASE.REGULAR_SEASON;
	// The users who have "Sim my games at tip" on.
	atTip = new Set<string>();
	simmed: { gid: number; at: number; by: string }[] = [];
	ended: { key: string; at: number; by: string }[] = [];
	// A game on its way from another device (its live game not landed yet).
	onItsWay: number | undefined;
	broken = false;
	// What the worker says to "may this device sim now?".
	safety: () => unknown = () => ({ safe: true });
	// How fast the games of each tip go in 3D.
	speeds: number[] = [];
	// The games being played live: till when, and by whom, if by hand.
	live: { gid: number; till: number; user?: string; day: string }[] = [];
	// The users told their night waits for them.
	told: string[] = [];

	constructor(days: FakeGame[][], playoffs: FakeGame[][] = []) {
		this.days = [...days, ...playoffs].map((games, i) => ({
			key: `2027:${i + 1}`,
			all: games,
			left: [...games],
			stop: false,
			playoffs: i >= days.length,
			collegeOnly: false,
		}));
		if (days.length === 0) {
			this.phase = PHASE.PLAYOFFS;
		}
	}

	liveNow() {
		return this.live.filter(({ till }) => till > Date.now());
	}

	waits() {
		const live = this.liveNow();
		const byHand = live.filter(({ user }) => user !== undefined);
		return {
			tids: [...this.days[0]!.left, ...byHand].flatMap(({ user }) =>
				user !== undefined && !this.atTip.has(user) ? [TIDS[user]!] : [],
			),
			live: live.length > 0,
			...(live.length > 0 && byHand.length === 0
				? { liveTill: Math.max(...live.map(({ till }) => till)) }
				: {}),
		};
	}

	clockDay(): ClockDay | undefined {
		const day = this.days[0];
		if (
			!day ||
			(this.phase !== PHASE.REGULAR_SEASON && this.phase !== PHASE.PLAYOFFS)
		) {
			return undefined;
		}
		const tips = day.all.map(({ tip }) => tip);
		return {
			key: day.key,
			begun: day.left.length < day.all.length,
			due: day.left.length === 0 && !day.collegeOnly,
			atStop: day.stop,
			...(day.collegeOnly ? { collegeOnly: true } : {}),
			fromEt: clockFrom(tips),
			...(day.playoffs ? { toEt: playoffClockTo(tips) } : {}),
			tips: this.toTip().map(({ tip }) => tip),
			...(day.playoffs ? { waits: this.waits() } : {}),
		};
	}

	// A user plays his own game out live, on his own device.
	watch(gid: number, user: string, ms: number) {
		this.play([gid], user);
		this.live.push({
			gid,
			user,
			till: Date.now() + ms,
			day: this.days[0]!.key,
		});
	}

	toTip() {
		return this.days[0]!.left.filter(
			({ user }) => user === undefined || this.atTip.has(user),
		);
	}

	play(gids: number[], by: string) {
		const day = this.days[0]!;
		if (day.playoffs) {
			assert.isFalse(
				this.liveNow().some((game) => game.day !== day.key),
				"a playoff game tipped with last night's still live",
			);
		}
		for (const gid of gids) {
			assert.isTrue(
				day.left.some((game) => game.gid === gid),
				`game ${gid} simmed twice`,
			);
			this.simmed.push({ gid, at: Date.now(), by });
		}
		day.left = day.left.filter(({ gid }) => !gids.includes(gid));
	}

	close(by: string) {
		const day = this.days[0]!;
		this.play(
			day.left.map(({ gid }) => gid),
			by,
		);
		this.ended.push({ key: day.key, at: Date.now(), by });
		this.days.shift();
		if (!day.playoffs && !(this.days[0]?.playoffs === false)) {
			this.phase = PHASE.PLAYOFFS;
		} else if (this.days.length === 0) {
			this.phase = PHASE.DRAFT_LOTTERY;
		}
	}

	at(gid: number) {
		return this.simmed.find((game) => game.gid === gid)?.at;
	}
}

const latency = (ms: number) =>
	new Promise<void>((resolve) => setTimeout(resolve, ms));

type Device = {
	name: string;
	scheduler: typeof Scheduler;
	state: Record<string, any>;
	header: () => string | undefined;
	inCharge: (inCharge: boolean) => void;
	// A page that's been put away: its timers run when it's back.
	asleep: boolean;
};

const connect = async (
	room: Room,
	name: string,
	{
		storage = new Map<string, string>(),
		inCharge = false,
	}: { storage?: Map<string, string>; inCharge?: boolean } = {},
): Promise<Device> => {
	const state: Record<string, any> = {
		mpSyncActive: true,
		mpSyncIsHost: inCharge,
		get phase() {
			return room.phase;
		},
	};
	const device = { name, state, asleep: false } as Device;

	const worker = async (type: string, call: string, param: any) => {
		await latency(20);
		if (type === "main" && call === "getClockDay") {
			return room.clockDay();
		}
		if (type === "main" && call === "getAutoPlayPreview") {
			return {
				phase: room.phase,
				season: 2027,
				upcomingDays: room.days.map((day, i) => ({
					day: i + 1,
					numGames: day.left.length,
					simStop: day.stop,
				})),
				amountDays: { day: 1, week: 7, month: 30 },
			};
		}
		if (type === "main" && call === "liveSimBlocksDaySim") {
			return room.onItsWay === param;
		}
		if (type === "main" && call === "getAutoSimSafety") {
			return room.safety();
		}
		if (type === "main" && call === "publishAutoPlayState") {
			await latency(100);
			if (!state.mpSyncIsHost) {
				// (The room takes the schedule from the device in charge alone.)
				return false;
			}
			// (Over the wire: nothing but what it says.)
			room.snapshot = structuredClone(param);
			return true;
		}
		if (type === "actions" && call === "simTips") {
			assert.isTrue(state.mpSyncIsHost, `${name} isn't in charge of simming`);
			if (room.broken) {
				return;
			}
			assert.strictEqual(param.key, room.days[0]!.key);
			state.gameSimInProgress = true;
			await latency(300);
			const games = room
				.toTip()
				.filter(
					({ gid, tip }) => tip <= param.through && gid !== param.leaveOut,
				);
			room.play(
				games.map(({ gid }) => gid),
				name,
			);
			for (const { gid, tip } of games) {
				room.live.push({
					gid,
					till:
						clockReaches(param.clock, tip) +
						135 * msPerClockMinute(param.clock),
					day: param.key,
				});
			}
			room.speeds.push(param.speed3d);
			state.gameSimInProgress = false;
			return;
		}
		if (type === "playMenu" && call === "closeDay") {
			assert.isTrue(state.mpSyncIsHost, `${name} isn't in charge of simming`);
			if (room.days[0]?.key !== param) {
				return;
			}
			if (room.days[0]!.playoffs) {
				// (The worker would turn it away: the scheduler never asks.)
				assert.deepStrictEqual(room.waits(), { tids: [], live: false });
			}
			state.gameSimInProgress = true;
			await latency(1500);
			room.close(name);
			state.gameSimInProgress = false;
			return;
		}
		if (type === "playMenu" && call === "day") {
			room.close(name);
			return;
		}
		if (type === "main" && call === "notifyNightWaits") {
			for (const { gid, user } of room.days[0]!.left) {
				// (Once a game, for the room.)
				if (user !== undefined && !room.told.includes(`${gid} ${user}`)) {
					room.told.push(`${gid} ${user}`);
				}
			}
			return;
		}
		throw new Error(`Not in this league: ${type}.${call}`);
	};

	vi.resetModules();
	vi.doMock("./toWorker.ts", () => ({ toWorker: worker }));
	const heard: ((state: any, before: any) => void)[] = [];
	vi.doMock("./local.ts", () => ({
		local: {
			getState: () => state,
			subscribe: (fn: (typeof heard)[number]) => void heard.push(fn),
		},
	}));
	device.inCharge = (inCharge) => {
		const before = { ...state };
		state.mpSyncIsHost = inCharge;
		for (const fn of heard) {
			fn(state, before);
		}
	};
	vi.doMock("./syncDebugStore.ts", () => ({
		pushSyncDebugEntry: () => {},
		registerCaptureExtra: () => {},
	}));
	vi.doMock("./safeLocalStorage.ts", () => ({
		safeLocalStorage: {
			getItem: (key: string) => storage.get(key) ?? null,
			setItem: (key: string, value: string) => void storage.set(key, value),
			removeItem: (key: string) => void storage.delete(key),
		},
	}));
	const { autoPlayScheduler } = await import("./autoPlayScheduler.ts");
	device.scheduler = autoPlayScheduler;
	const onTimer = (autoPlayScheduler as any).onTimer.bind(autoPlayScheduler);
	(autoPlayScheduler as any).onTimer = async () => {
		while (device.asleep) {
			await latency(1000);
		}
		await onTimer();
	};
	autoPlayScheduler.loadForLeague(LID);

	device.header = () => {
		const now = Date.now();
		const own = state.mpSyncIsHost;
		const enabled = own
			? autoPlayScheduler.settings.enabled
			: !!room.snapshot?.enabled;
		const { nextRunAt, clock, waitsFor } = own
			? autoPlayScheduler.state
			: (room.snapshot ?? ({} as Partial<SyncedAutoPlay>));
		if (
			nextRunAt === undefined ||
			!autoPlayCountdownVisible({
				enabled,
				nextRunAt,
				waitsFor,
				gated: false,
				now,
			})
		) {
			return undefined;
		}
		return autoPlayCountdownText({
			nextRunAt,
			clock,
			waitsFor,
			teamInfoCache: TEAMS,
			now,
		});
	};
	return device;
};

const everyTwenty = (device: Device) => {
	const [rule] = device.scheduler.settings.rules;
	device.scheduler.setRules([{ ...rule!, everyMinutes: 20 }]);
	device.scheduler.setRealClock(true);
};

const NIGHT = (first: number): FakeGame[] => [
	{ gid: first, tip: 19 * 60 },
	{ gid: first + 1, tip: 19 * 60, user: "Dom" },
	{ gid: first + 2, tip: 19 * 60 + 30 },
	{ gid: first + 3, tip: 20 * 60 },
	{ gid: first + 4, tip: 22 * 60 + 30 },
];

// (Half an hour before the first tip.)
const clockOf = (start: number, fromEt = 18 * 60 + 30): LeagueClock => ({
	opensAt: start,
	closesAt: start + 20 * MIN,
	fromEt,
});

beforeEach(() => {
	vi.useFakeTimers({ now: NOON + 500 });
	vi.stubGlobal("navigator", {});
});
afterEach(() => {
	vi.useRealTimers();
	vi.unstubAllGlobals();
	vi.doUnmock("./toWorker.ts");
	vi.doUnmock("./local.ts");
	vi.doUnmock("./syncDebugStore.ts");
	vi.doUnmock("./safeLocalStorage.ts");
});

// A second at a time, up to a time; look: at every second.
const until = async (at: number, look?: () => void) => {
	while (Date.now() < at) {
		await vi.advanceTimersByTimeAsync(Math.min(1000, at - Date.now()));
		look?.();
	}
};

const tipped = (room: Room, clock: LeagueClock, gid: number, tip: number) => {
	const at = room.at(gid);
	assert.isDefined(at, `game ${gid} was never simmed`);
	const late = at! - clockReaches(clock, tip);
	assert.isTrue(late >= -250 && late < 3000, `game ${gid} was ${late} ms late`);
};

describe("days only college plays on, simmed right away", () => {
	const setUp = async (realClock: boolean) => {
		const room = new Room([NIGHT(1), [], [], NIGHT(11), NIGHT(21)]);
		room.days[1]!.collegeOnly = true;
		room.days[2]!.collegeOnly = true;
		const alex = await connect(room, "Alex", { inCharge: true });
		const dom = await connect(room, "Dom");
		everyTwenty(alex);
		alex.scheduler.setRealClock(realClock);
		alex.scheduler.setCollegeAtOnce(true);
		alex.scheduler.start();
		return { room, alex, dom };
	};
	const endedAt = (room: Room) =>
		room.ended.map(({ at }) => Math.round((at - NOON) / MIN));

	test("on the real clock: the next day takes the very next stretch, on every device", async () => {
		const { room, alex, dom } = await setUp(true);
		await until(NOON + 21 * MIN);
		assert.deepStrictEqual(endedAt(room), [20, 20, 20]);
		assert.strictEqual(alex.header(), dom.header());
		assert.match(alex.header()!, /PM ET$/);
		await until(NOON + 41 * MIN);
		assert.deepStrictEqual(endedAt(room), [20, 20, 20, 40]);
		tipped(room, clockOf(NOON + 20 * MIN), 14, 20 * 60);
	});

	test("on a countdown: they go with the sim before them", async () => {
		const { room, alex, dom } = await setUp(false);
		await until(NOON + 21 * MIN);
		assert.deepStrictEqual(endedAt(room), [20, 20, 20]);
		assert.isUndefined(alex.scheduler.state.clock);
		assert.strictEqual(alex.header(), dom.header());
		assert.isDefined(alex.header());
		await until(NOON + 41 * MIN);
		assert.deepStrictEqual(endedAt(room), [20, 20, 20, 40]);
	});

	test("off: each takes a turn of its own", async () => {
		const { room, alex } = await setUp(true);
		alex.scheduler.setCollegeAtOnce(false);
		assert.notProperty(alex.scheduler.settings.rules[0], "collegeAtOnce");
		await until(NOON + 81 * MIN);
		assert.deepStrictEqual(endedAt(room), [20, 40, 60, 80]);
	});
});

describe("the real clock in a cloud league", () => {
	test("four devices: the same time on every header, each game simmed as it tips", async () => {
		const room = new Room([NIGHT(1), NIGHT(11)]);
		const alex = await connect(room, "Alex", { inCharge: true });
		const others = [
			await connect(room, "Dom"),
			await connect(room, "Ben"),
			await connect(room, "Alex's phone"),
		];
		everyTwenty(alex);
		alex.scheduler.start();

		// (Said a moment after it's set, over the wire.)
		await until(NOON + 2000);
		const seen = new Set<string>();
		let apart = 0;
		const same = () => {
			const header = alex.header();
			assert.isDefined(header);
			seen.add(header!);
			for (const device of others) {
				if (device.header() !== header) {
					apart += 1;
				}
			}
		};
		await until(NOON + 19 * MIN, same);
		assert.strictEqual(apart, 0, "a header said something else");
		assert.isTrue(seen.has("8:30 PM ET"));
		assert.isTrue([...seen].every((text) => text.endsWith("PM ET")));

		const clock = clockOf(NOON);
		tipped(room, clock, 1, 19 * 60);
		tipped(room, clock, 3, 19 * 60 + 30);
		tipped(room, clock, 4, 20 * 60);
		tipped(room, clock, 5, 22 * 60 + 30);
		assert.isUndefined(room.at(2), "Dom's game waits for Dom");
		assert.lengthOf(room.ended, 0);

		// Over the day's end: at most a couple of seconds till the next day's
		// clock has reached everyone.
		apart = 0;
		await until(NOON + 20 * MIN + 30_000, same);
		assert.isAtMost(apart, 3 * others.length);
		assert.strictEqual(room.ended[0]!.key, "2027:1");
		assert.isTrue(room.ended[0]!.at - (NOON + 20 * MIN) < 3000);
		assert.isTrue(room.simmed.every(({ by }) => by === "Alex"));
		apart = 0;
		await until(NOON + 39 * MIN, same);
		assert.strictEqual(apart, 0);
		tipped(room, clockOf(NOON + 20 * MIN), 14, 20 * 60);
	});

	test("Sim my games at tip: on, a user's games go with the rest", async () => {
		const room = new Room([NIGHT(1), NIGHT(11)]);
		const alex = await connect(room, "Alex", { inCharge: true });
		everyTwenty(alex);
		alex.scheduler.start();
		room.atTip.add("Dom");
		await until(NOON + 15 * MIN);
		tipped(room, clockOf(NOON), 2, 19 * 60);
		// Off again: his next one waits, and he sims it himself before the end.
		room.atTip.delete("Dom");
		await until(NOON + 35 * MIN);
		assert.isUndefined(room.at(12));
		room.play([12], "Dom");
		await until(NOON + 41 * MIN);
		assert.lengthOf(room.ended, 2);
		assert.lengthOf(room.simmed, 10);
	});

	test("the device in charge asleep: it catches up, and nothing is simmed twice", async () => {
		const room = new Room([NIGHT(1), NIGHT(11), NIGHT(21)]);
		const alex = await connect(room, "Alex", { inCharge: true });
		const dom = await connect(room, "Dom");
		everyTwenty(alex);
		alex.scheduler.start();
		await until(NOON + MIN);
		alex.asleep = true;
		await until(NOON + 9 * MIN);
		assert.lengthOf(room.simmed, 0);
		assert.strictEqual(dom.header(), "8:58 PM ET", "the time goes on");
		alex.asleep = false;
		await until(NOON + 9 * MIN + 5000);
		assert.deepStrictEqual(
			room.simmed.map(({ gid }) => gid),
			[1, 3, 4],
		);
		// Asleep over the day's end.
		alex.asleep = true;
		await until(NOON + 24 * MIN);
		assert.lengthOf(room.ended, 0);
		alex.asleep = false;
		await until(NOON + 24 * MIN + 10_000);
		assert.deepStrictEqual(
			room.ended.map(({ key }) => key),
			["2027:1"],
		);
		await until(NOON + 41 * MIN);
		assert.deepStrictEqual(
			room.ended.map(({ key }) => key),
			["2027:1", "2027:2"],
		);
		tipped(room, clockOf(NOON + 20 * MIN), 15, 22 * 60 + 30);
	});

	test("another device takes over mid-day: the same clock, the same day", async () => {
		const room = new Room([NIGHT(1), NIGHT(11), NIGHT(21)]);
		const alex = await connect(room, "Alex", { inCharge: true });
		const dom = await connect(room, "Dom");
		everyTwenty(alex);
		alex.scheduler.start();
		await until(NOON + 7 * MIN);
		const before = room.simmed.length;
		assert.isAbove(before, 0);

		// Dom presses Sim here, with the same schedule of his own.
		alex.inCharge(false);
		dom.inCharge(true);
		everyTwenty(dom);
		dom.scheduler.start();
		await until(NOON + 7 * MIN + 5000);
		await until(NOON + 19 * MIN, () => {
			assert.strictEqual(dom.header(), alex.header());
			assert.isDefined(dom.header());
		});
		tipped(room, clockOf(NOON), 5, 22 * 60 + 30);
		assert.strictEqual(room.simmed.at(-1)!.by, "Dom");
		await until(NOON + 41 * MIN);
		// And Alex again: at once, with nothing to press but Sim here.
		dom.inCharge(false);
		alex.inCharge(true);
		await until(Date.now() + 2000);
		assert.isTrue(alex.scheduler.state.running);
		await until(NOON + 60 * MIN - 5000);
		tipped(room, clockOf(NOON + 40 * MIN), 25, 22 * 60 + 30);
		assert.lengthOf(room.ended, 2);
		assert.lengthOf(room.simmed, 14);
	});

	test("the page reloaded past the day's end still ends that day", async () => {
		const room = new Room([NIGHT(1), NIGHT(11)]);
		const storage = new Map<string, string>();
		const first = await connect(room, "Alex", { inCharge: true, storage });
		everyTwenty(first);
		first.scheduler.start();
		await until(NOON + 12 * MIN);
		first.asleep = true;
		first.state.mpSyncIsHost = false;
		await until(NOON + 26 * MIN);
		const again = await connect(room, "Alex", { inCharge: true, storage });
		assert.isTrue(again.scheduler.settings.enabled);
		await until(NOON + 26 * MIN + 10_000);
		assert.deepStrictEqual(
			room.ended.map(({ key }) => key),
			["2027:1"],
		);
		await until(NOON + 41 * MIN);
		assert.lengthOf(room.ended, 2);
	});

	test("a league mate's live game on its way: the rest tip without it", async () => {
		const room = new Room([NIGHT(1), NIGHT(11)]);
		const alex = await connect(room, "Alex", { inCharge: true });
		everyTwenty(alex);
		room.atTip.add("Dom");
		alex.scheduler.start();
		await until(NOON + MIN);
		room.onItsWay = 2;
		alex.state.mpLiveBroadcast = { active: true, gid: 2 };
		await until(NOON + 2 * MIN);
		tipped(room, clockOf(NOON), 1, 19 * 60);
		assert.isUndefined(room.at(2));
		room.play([2], "Dom");
		room.onItsWay = undefined;
		await until(NOON + 21 * MIN);
		assert.lengthOf(room.ended, 1);
		assert.lengthOf(room.simmed, 5);
	});

	test("a sim that doesn't go is tried again, less and less often", async () => {
		const room = new Room([NIGHT(1)]);
		const alex = await connect(room, "Alex", { inCharge: true });
		everyTwenty(alex);
		room.broken = true;
		alex.scheduler.start();
		await until(NOON + 8 * MIN);
		assert.lengthOf(room.simmed, 0);
		room.broken = false;
		await until(NOON + 10 * MIN);
		assert.lengthOf(room.simmed, 3);
	});

	// A shared league answers that with a thrown "not done" when its line is
	// bad for a moment. That was the end of it: no timer was set again, and the
	// computer in charge sat there till its page was loaded anew.
	test.each([
		["turned away", () => ({ safe: false, reason: "No connection" })],
		[
			"an error",
			() => {
				throw new Error("No connection");
			},
		],
	])(
		"a bad moment on the line (%s) holds it up only for as long",
		async (_, safety) => {
			for (const realClock of [true, false]) {
				vi.setSystemTime(NOON + 500);
				const room = new Room([NIGHT(1), NIGHT(11), NIGHT(21)]);
				const alex = await connect(room, "Alex", { inCharge: true });
				everyTwenty(alex);
				alex.scheduler.setRealClock(realClock);
				alex.scheduler.start();
				await until(NOON + 19 * MIN);
				room.safety = safety;
				await until(NOON + 21 * MIN);
				assert.lengthOf(room.ended, 0);
				room.safety = () => ({ safe: true });
				await until(NOON + 62 * MIN);
				assert.isAtLeast(room.ended.length, 2);
				alex.scheduler.stop();
			}
		},
	);

	test("a stop: nothing till everyone's ready, then the day on now", async () => {
		const room = new Room([NIGHT(1), NIGHT(11)]);
		room.days[0]!.stop = true;
		const alex = await connect(room, "Alex", { inCharge: true });
		everyTwenty(alex);
		alex.scheduler.start();
		await until(NOON + 28 * MIN);
		assert.lengthOf(room.simmed, 0);
		room.days[0]!.stop = false;
		await until(NOON + 28 * MIN + 30_000);
		assert.lengthOf(room.simmed, 3);
		await until(NOON + 40 * MIN + 5000);
		assert.deepStrictEqual(
			room.ended.map(({ key }) => key),
			["2027:1"],
		);
	});

	test("switched off with the day's games all played: the day ends", async () => {
		for (const off of ["stop", "countdown"] as const) {
			vi.setSystemTime(NOON + 500);
			const room = new Room([NIGHT(1), NIGHT(11)]);
			const alex = await connect(room, "Alex", { inCharge: true });
			const dom = await connect(room, "Dom");
			everyTwenty(alex);
			room.atTip.add("Dom");
			alex.scheduler.start();
			await until(NOON + 17 * MIN);
			assert.lengthOf(room.simmed, 5);
			assert.lengthOf(room.ended, 0);
			if (off === "stop") {
				alex.scheduler.stop("Turned off");
			} else {
				alex.scheduler.setRealClock(false);
			}
			await until(NOON + 17 * MIN + 5000);
			assert.lengthOf(room.ended, 1);
			assert.strictEqual(
				dom.header(),
				off === "stop" ? undefined : alex.header(),
			);
			if (off === "countdown") {
				assert.match(dom.header()!, /^2:5\d$/);
			}
			alex.scheduler.stop();
		}
	});

	test("the 3D speed: the games' from the next tip, on every device", async () => {
		const room = new Room([NIGHT(1), NIGHT(11)]);
		const storage = new Map<string, string>();
		const alex = await connect(room, "Alex", { inCharge: true, storage });
		await connect(room, "Dom");
		everyTwenty(alex);
		alex.scheduler.setClockSpeed(1.5);
		alex.scheduler.start();
		await until(NOON + 3 * MIN);
		assert.deepStrictEqual(room.speeds, [1.5]);
		assert.strictEqual(room.snapshot!.scheduleRules![0]!.speed3d, 1.5);
		const { clock } = room.snapshot!;
		alex.scheduler.setClockSpeed(2);
		await until(NOON + 17 * MIN);
		// (The day goes on as it was.)
		assert.deepStrictEqual(room.snapshot!.clock, clock);
		assert.deepStrictEqual(room.speeds, [1.5, 2, 2, 2]);
		assert.strictEqual(room.snapshot!.scheduleRules![0]!.speed3d, 2);
		alex.scheduler.stop();
		// (Kept through a reload.)
		const again = await connect(room, "Alex", { inCharge: true, storage });
		assert.strictEqual(again.scheduler.settings.rules[0]!.speed3d, 2);
	});

	test("the season's last day: a countdown stops with it", async () => {
		const room = new Room([NIGHT(1)], [NIGHT(11)]);
		const alex = await connect(room, "Alex", { inCharge: true });
		const dom = await connect(room, "Dom");
		everyTwenty(alex);
		alex.scheduler.setRealClock(false);
		alex.scheduler.start();
		await until(NOON + 21 * MIN);
		assert.lengthOf(room.ended, 1);
		assert.isFalse(alex.scheduler.settings.enabled);
		assert.isUndefined(alex.header());
		assert.isUndefined(dom.header());
	});

	test("set to stop at the season's end: the real clock does too", async () => {
		const room = new Room([NIGHT(1)], [NIGHT(11)]);
		const alex = await connect(room, "Alex", { inCharge: true });
		const dom = await connect(room, "Dom");
		everyTwenty(alex);
		alex.scheduler.setStopAtPlayoffs(true);
		alex.scheduler.start();
		await until(NOON + 41 * MIN);
		assert.lengthOf(room.ended, 1);
		assert.strictEqual(room.phase, PHASE.PLAYOFFS);
		assert.isFalse(alex.scheduler.settings.enabled);
		assert.isUndefined(alex.header());
		assert.isUndefined(dom.header());

		// Started again as it is, it's off at once; set to go on, it does.
		alex.scheduler.start();
		assert.isFalse(alex.scheduler.settings.enabled);
		alex.scheduler.setStopAtPlayoffs(false);
		alex.scheduler.start();
		await until(NOON + 42 * MIN);
		assert.isTrue(alex.scheduler.settings.enabled);
		assert.isDefined(alex.header());
	});

	test("two tabs of one device: one of them sims", async () => {
		// (The browser's Web Locks: the first to ask holds it.)
		const held = new Map<string, Promise<void>>();
		vi.stubGlobal("navigator", {
			locks: {
				request: async (name: string, _opts: unknown, fn: () => any) => {
					const before = held.get(name);
					const mine = (async () => {
						await before;
						await fn();
					})();
					held.set(name, mine);
					await mine;
				},
			},
		});
		const room = new Room([NIGHT(1), NIGHT(11), NIGHT(21)]);
		const storage = new Map<string, string>();
		const one = await connect(room, "Alex", { inCharge: true, storage });
		everyTwenty(one);
		one.scheduler.start();
		const two = await connect(room, "Alex", { inCharge: true, storage });
		await until(NOON + 41 * MIN, () => {
			assert.strictEqual(two.scheduler.state.isDriver, false);
		});
		assert.lengthOf(room.ended, 2);
		assert.lengthOf(room.simmed, 10);
	});
});

// The playoffs: every night waits for each user's own game, however long that
// takes, and for whatever is still being played live.
describe("the real clock in the playoffs", () => {
	// To 1 AM ET, the last game (10:30 PM) over by then.
	const nightClock = (start: number): LeagueClock => ({
		...clockOf(start),
		toEt: 25 * 60,
	});
	const apartFrom = (room: Device[], lead: Device) => {
		const count = { apart: 0, seen: new Set<string | undefined>() };
		return {
			count,
			look: () => {
				const header = lead.header();
				count.seen.add(header);
				count.apart += room.filter(
					(device) => device.header() !== header,
				).length;
			},
		};
	};

	test("the season's end, a night played in time, one that waits, the title", async () => {
		const room = new Room([NIGHT(1)], [NIGHT(11), NIGHT(21), NIGHT(31)]);
		const alex = await connect(room, "Alex", { inCharge: true });
		const others = [
			await connect(room, "Dom"),
			await connect(room, "Ben"),
			await connect(room, "Alex's phone"),
		];
		everyTwenty(alex);
		alex.scheduler.start();
		await until(NOON + 20 * MIN + 30_000);
		assert.lengthOf(room.ended, 1);
		assert.strictEqual(room.phase, PHASE.PLAYOFFS);
		assert.isTrue(alex.scheduler.settings.enabled, "on into the playoffs");

		// The season's last games are live for a while yet: the first playoff
		// night starts with their finals.
		const last = Math.max(...room.live.map(({ till }) => till));
		assert.isAbove(last, Date.now() + MIN);
		assert.match(alex.header()!, /^\d:\d\d$/);
		const { count, look } = apartFrom(others, alex);
		await until(NOON + 39 * MIN, look);
		assert.strictEqual(count.apart, 0);
		const { clock } = room.snapshot!;
		assert.strictEqual(clock!.opensAt, last);
		assert.strictEqual(clock!.closesAt, NOON + 40 * MIN);
		for (const [gid, tip] of [
			[11, 19 * 60],
			[13, 19 * 60 + 30],
			[14, 20 * 60],
			[15, 22 * 60 + 30],
		] as const) {
			tipped(room, clock!, gid, tip);
		}
		// Dom plays his before the night's end, and it ends on time.
		room.play([12], "Dom");
		await until(NOON + 40 * MIN + 5000);
		assert.deepStrictEqual(
			room.ended.map(({ key }) => key),
			["2027:1", "2027:2"],
		);
		assert.isBelow(room.ended[1]!.at - (NOON + 40 * MIN), 3000);

		// The next one, he doesn't: it waits, for hours, and says so everywhere.
		await until(NOON + 60 * MIN - 5000);
		tipped(room, nightClock(NOON + 40 * MIN), 25, 22 * 60 + 30);
		assert.lengthOf(room.told, 0);
		await until(NOON + 60 * MIN + 5000);
		const waiting = apartFrom(others, alex);
		await until(NOON + 5 * 60 * MIN + 2 * MIN, waiting.look);
		assert.deepStrictEqual([...waiting.count.seen], ["Waiting for BOS"]);
		assert.strictEqual(waiting.count.apart, 0);
		assert.lengthOf(room.ended, 2);
		assert.deepStrictEqual(room.told, ["22 Dom"]);

		// He watches it live: the league goes on at his final.
		room.watch(22, "Dom", 4 * MIN);
		const over = Date.now() + 4 * MIN;
		await until(over - 1000, waiting.look);
		assert.deepStrictEqual([...waiting.count.seen], ["Waiting for BOS"]);
		await until(over + 25_000);
		assert.lengthOf(room.ended, 3);
		assert.isBelow(room.ended[2]!.at - over, 18_000);

		// Six minutes into a stretch: the last night has the rest of it.
		const finals = apartFrom(others, alex);
		await until(NOON + 5 * 60 * MIN + 19 * MIN, finals.look);
		assert.strictEqual(finals.count.apart, 0);
		assert.isTrue([...finals.count.seen].every((text) => / ET$/.test(text!)));
		room.play([32], "Dom");
		await until(NOON + 5 * 60 * MIN + 20 * MIN + 10_000);
		assert.lengthOf(room.ended, 4);
		assert.strictEqual(room.phase, PHASE.DRAFT_LOTTERY);
		assert.isFalse(alex.scheduler.settings.enabled, "over with the title");
		for (const device of [alex, ...others]) {
			assert.isUndefined(device.header());
		}
		assert.lengthOf(room.told, 1);
	});

	test("two users: the header has whoever is left", async () => {
		const room = new Room(
			[],
			[
				[...NIGHT(1).slice(0, 2), { gid: 9, tip: 21 * 60, user: "Ben" }],
				NIGHT(11),
			],
		);
		const alex = await connect(room, "Alex", { inCharge: true });
		const dom = await connect(room, "Dom");
		everyTwenty(alex);
		alex.scheduler.start();
		await until(NOON + 21 * MIN);
		assert.strictEqual(dom.header(), "Waiting for BOS, MIL");
		room.play([2], "Dom");
		await until(NOON + 21 * MIN + 20_000);
		assert.strictEqual(dom.header(), "Waiting for MIL");
		assert.strictEqual(alex.header(), "Waiting for MIL");
		assert.lengthOf(room.ended, 0);
		// "Sim my games at tip" on: it waits for him no more, and his game tips
		// with the night's next stretch.
		room.atTip.add("Ben");
		await until(NOON + 62 * MIN);
		assert.lengthOf(room.ended, 1);
		assert.isDefined(room.at(9));
	});

	test("One Day while a night waits", async () => {
		const room = new Room([], [NIGHT(1), NIGHT(11)]);
		const alex = await connect(room, "Alex", { inCharge: true });
		const dom = await connect(room, "Dom");
		everyTwenty(alex);
		alex.scheduler.start();
		await until(NOON + 24 * MIN);
		assert.lengthOf(room.ended, 0);
		room.close("Alex");
		await until(NOON + 25 * MIN);
		assert.match(alex.header()!, /ET$/);
		assert.strictEqual(alex.header(), dom.header());
		room.play([12], "Dom");
		await until(NOON + 41 * MIN);
		assert.lengthOf(room.ended, 2);
	});

	test("reloaded, asleep and taken over while it waits", async () => {
		const room = new Room([], [NIGHT(1), NIGHT(11)]);
		const storage = new Map<string, string>();
		const first = await connect(room, "Alex", { inCharge: true, storage });
		const dom = await connect(room, "Dom");
		everyTwenty(first);
		first.scheduler.start();
		await until(NOON + 22 * MIN);
		assert.strictEqual(dom.header(), "Waiting for BOS");
		first.asleep = true;
		first.state.mpSyncIsHost = false;
		await until(NOON + 50 * MIN);
		assert.strictEqual(dom.header(), "Waiting for BOS");
		const again = await connect(room, "Alex", { inCharge: true, storage });
		await until(NOON + 52 * MIN);
		assert.strictEqual(again.header(), "Waiting for BOS");
		assert.lengthOf(room.ended, 0);

		// Dom presses Sim here, with a schedule of his own, and plays his game.
		again.inCharge(false);
		dom.inCharge(true);
		everyTwenty(dom);
		dom.scheduler.start();
		await until(NOON + 55 * MIN);
		assert.strictEqual(dom.header(), "Waiting for BOS");
		assert.strictEqual(again.header(), "Waiting for BOS");
		assert.lengthOf(room.ended, 0);
		room.play([2], "Dom");
		await until(NOON + 56 * MIN);
		assert.deepStrictEqual(
			room.ended.map(({ by }) => by),
			["Dom"],
		);
		// (Too little of the stretch left: the next night has the next one.)
		await until(NOON + 59 * MIN);
		assert.lengthOf(room.simmed, 5);
		await until(NOON + 79 * MIN);
		tipped(room, nightClock(NOON + 60 * MIN), 15, 22 * 60 + 30);
		assert.deepStrictEqual(room.told, ["2 Dom"]);
	});

	test("in charge with no auto play on: a night left held ends", async () => {
		const room = new Room([], [NIGHT(1), NIGHT(11)]);
		const alex = await connect(room, "Alex", { inCharge: true });
		const ben = await connect(room, "Ben");
		everyTwenty(alex);
		alex.scheduler.start();
		room.play([2], "Dom");
		await until(NOON + 17 * MIN);
		assert.isTrue(room.clockDay()!.due);
		// Alex's device is gone, and Ben presses Sim here.
		alex.asleep = true;
		alex.inCharge(false);
		room.live = [];
		ben.inCharge(true);
		await until(NOON + 17 * MIN + 5000);
		assert.deepStrictEqual(
			room.ended.map(({ by }) => by),
			["Ben"],
		);
	});
});
