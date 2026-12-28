import {
	afterAll,
	afterEach,
	assert,
	beforeAll,
	beforeEach,
	describe,
	test,
	vi,
} from "vitest";
import { setRoomClockOffset } from "../../../common/roomClock.ts";
import {
	expectClockGames,
	forgetClockGame,
	liveClockGame,
	liveClockGames,
	liveClockGids,
	noteClockGame,
	resetClockGames,
	setClockGamesListener,
	writingClockGames,
} from "../../util/clockGames.ts";
import g from "../../util/g.ts";
import {
	clockGamesShown,
	clockStartedAt,
	createClockGamePlays,
	createClockTicker,
	type ClockGameTransport,
} from "./clockLive.ts";

const TIP = 1_800_000_000_000;
const MINUTE = 60_000;
// A game's row, each minute on the league's clock a real one: 2.4 of them to
// a minute of the game.
const row = (
	gid: number,
	{ tipAt = TIP, tids = [0, 1] }: { tipAt?: number; tids?: number[] } = {},
): any => ({
	gid,
	day: 12,
	season: 2026,
	numPeriods: 4,
	onClock: { tipAt, msPerMinute: MINUTE },
	periodEnds: [720, 1440, 2160, 2880],
	scoring: [],
	teams: tids.map((tid) => ({ tid })),
});

beforeEach(() => {
	vi.useFakeTimers({ now: TIP });
	setRoomClockOffset(0);
	resetClockGames();
});
afterEach(() => {
	setClockGamesListener(undefined);
	resetClockGames();
	setRoomClockOffset(0);
	vi.useRealTimers();
});

describe("the games live by the clock on this device", () => {
	test("each from its row coming in to its end", () => {
		noteClockGame(row(1));
		noteClockGame(row(2, { tipAt: TIP + 30 * MINUTE }));
		const { onClock, ...simmed } = row(3);
		noteClockGame(simmed);
		assert.deepEqual([...liveClockGids()], [1, 2]);
		const { endsAt } = liveClockGame(1)!;
		assert.isAtLeast(endsAt, TIP + 48 * MINUTE);
		vi.setSystemTime(endsAt - 1);
		assert.deepEqual([...liveClockGids()], [1, 2]);
		vi.setSystemTime(endsAt);
		assert.deepEqual([...liveClockGids()], [2]);
		assert.strictEqual(liveClockGame(1), undefined);
	});

	test("goes by the room's time, not this device's", () => {
		// (Four hours fast, and known to be.)
		vi.setSystemTime(TIP + 240 * MINUTE);
		noteClockGame(row(1));
		assert.deepEqual([...liveClockGids()], []);
		setRoomClockOffset(-240 * MINUTE);
		noteClockGame(row(1));
		assert.deepEqual([...liveClockGids()], [1]);
		// (Slow: it hasn't tipped by this device's clock, and is live.)
		vi.setSystemTime(TIP - 10 * MINUTE);
		setRoomClockOffset(0);
		assert.deepEqual([...liveClockGids()], [1]);
	});

	test("is known before its row is written, and that it isn't yet", () => {
		const heard = vi.fn();
		setClockGamesListener(heard);
		expectClockGames([row(1)]);
		assert.isTrue(writingClockGames());
		assert.deepEqual([...liveClockGids()], [1]);
		noteClockGame(row(1));
		assert.isFalse(writingClockGames());
		assert.strictEqual(heard.mock.calls.length, 2);
		// (A sim that failed part way: not expected for good.)
		expectClockGames([row(2)]);
		vi.setSystemTime(TIP + 2 * MINUTE);
		assert.isFalse(writingClockGames());
		assert.deepEqual([...liveClockGids()], [1]);
		forgetClockGame(1);
		assert.deepEqual(liveClockGames(), []);
	});
});

describe("the tick", () => {
	test("is on the second, only while there's something live", async () => {
		vi.setSystemTime(TIP + 430);
		let live = true;
		const at: number[] = [];
		const ticker = createClockTicker({
			live: () => live,
			watching: () => false,
			onTick: () => {
				at.push(Date.now() - TIP);
			},
		});
		await vi.advanceTimersByTimeAsync(5000);
		assert.deepEqual(at, []);
		ticker.changed();
		ticker.changed();
		await vi.advanceTimersByTimeAsync(2000);
		assert.deepEqual(at, [5480, 6000, 7000]);
		live = false;
		await vi.advanceTimersByTimeAsync(5000);
		assert.deepEqual(at, [5480, 6000, 7000, 8000]);
		assert.strictEqual(vi.getTimerCount(), 0);
	});
});

describe("in the header", () => {
	beforeAll(() => {
		g.setWithoutSavingToDB("userTid", [{ start: -Infinity, value: 5 }] as any);
		g.setWithoutSavingToDB("quarterLength", 12);
		g.setWithoutSavingToDB("elam", false);
		g.setWithoutSavingToDB("elamASG", true);
		g.setWithoutSavingToDB("elamMinutes", 4);
		g.setWithoutSavingToDB("elamOvertime", false);
		g.setWithoutSavingToDB("teamInfoCache", [
			{ abbrev: "ATL" },
			{ abbrev: "BAL" },
			{ abbrev: "BK" },
			{ abbrev: "BOS" },
			{ abbrev: "CHI" },
			{ abbrev: "CIN" },
		] as any);
	});
	afterAll(() => {
		g.setWithoutSavingToDB("teamInfoCache", [] as any);
	});

	test("your own team's first, then as they tipped, each told apart", () => {
		const rows = [
			row(7, { tipAt: TIP + MINUTE, tids: [0, 1] }),
			row(6, { tipAt: TIP, tids: [2, 3] }),
			row(5, { tipAt: TIP + 2 * MINUTE, tids: [4, 5] }),
			row(8, { tipAt: TIP, tids: [-1, -2] }),
		];
		for (const game of rows) {
			noteClockGame(game);
		}
		const shown = clockGamesShown(
			liveClockGames(),
			TIP + 3 * MINUTE + 15_000,
			6,
		);
		assert.deepEqual(
			shown.map(({ label, score, watching, tids }) => [
				label,
				`${score!.q} ${score!.clock}`,
				watching,
				tids,
			]),
			[
				["CIN @ CHI", "Q1 11:29", false, [4, 5]],
				["BOS @ BK", "Q1 10:39", true, [2, 3]],
				["All-Star Game", "Q1 10:39", false, undefined],
				["BAL @ ATL", "Q1 11:04", false, [0, 1]],
			],
		);
		assert.strictEqual(new Set(shown.map((x) => x.startedAt)).size, 4);
		assert.strictEqual(
			shown[1]!.startedAt,
			clockStartedAt({ gid: 6, tipAt: TIP }),
		);
	});
});

describe("a game's play-by-play, for the room", () => {
	const makeRoom = () => {
		const docs = new Map<number, { data: string; until: number }>();
		const room = {
			docs,
			online: true,
			transport: {
				publishClockGame: async (gid, data, until) => {
					if (!room.online) {
						throw new Error("offline");
					}
					docs.set(gid, { data, until });
				},
				fetchClockGame: async (gid) => docs.get(gid)?.data,
				clearOldClockGames: async (now) => {
					for (const [gid, { until }] of docs) {
						if (until < now) {
							docs.delete(gid);
						}
					}
				},
			} satisfies ClockGameTransport,
		};
		return room;
	};
	const plays = { playByPlay: [{ type: "jumpBall", t: 0, pid: 3 }] };

	test("any device can have it while the game is live", async () => {
		vi.useRealTimers();
		const room = makeRoom();
		const ends = new Map([[1, 100]]);
		let now = 0;
		const device = () =>
			createClockGamePlays({
				transport: () => room.transport,
				endsAt: (gid) => (now < ends.get(gid)! ? ends.get(gid) : undefined),
				now: () => now,
			});
		const simmer = device();
		const mate = device();
		assert.strictEqual(await mate.get(1), undefined);
		await simmer.add(1, plays);
		await simmer.share();
		assert.deepEqual(await mate.get(1), plays);
		assert.deepEqual(await simmer.get(1), plays);
		now = 101;
		simmer.tick();
		await new Promise((resolve) => {
			setTimeout(resolve, 0);
		});
		assert.strictEqual(room.docs.size, 0);
	});

	test("is fetched once, till the game is over", async () => {
		const room = makeRoom();
		let ends: number | undefined = 100;
		const mate = createClockGamePlays({
			transport: () => room.transport,
			endsAt: () => ends,
			now: () => 0,
		});
		const simmer = createClockGamePlays({
			transport: () => room.transport,
			endsAt: () => ends,
			now: () => 0,
		});
		await simmer.add(1, plays);
		await simmer.share();
		assert.deepEqual(await mate.get(1), plays);
		room.docs.clear();
		assert.deepEqual(await mate.get(1), plays);
		// (Played again another way: another game.)
		const again = { playByPlay: [{ type: "another" }] };
		await simmer.add(1, again);
		await simmer.share();
		ends = 120;
		assert.deepEqual(await mate.get(1), again);
	});

	test("is fetched once for all that want it at the same time, and again if that didn't work", async () => {
		let asked = 0;
		let answer: () => Promise<string | undefined> = async () => {
			throw new Error("timeout");
		};
		const mate = createClockGamePlays({
			transport: () => ({
				fetchClockGame: () => {
					asked += 1;
					return answer();
				},
			}),
			endsAt: () => 100,
			now: () => 0,
		});
		const both = await Promise.allSettled([mate.get(1), mate.get(1)]);
		assert.deepStrictEqual(
			both.map(({ status }) => status),
			["rejected", "rejected"],
		);
		assert.strictEqual(asked, 1);
		// (Not up yet.)
		answer = async () => undefined;
		assert.strictEqual(await mate.get(1), undefined);
		const room = makeRoom();
		const simmer = createClockGamePlays({
			transport: () => room.transport,
			endsAt: () => 100,
			now: () => 0,
		});
		await simmer.add(1, plays);
		await simmer.share();
		answer = async () => room.docs.get(1)?.data;
		assert.deepEqual(await Promise.all([mate.get(1), mate.get(1)]), [
			plays,
			plays,
		]);
		assert.strictEqual(asked, 3);
	});

	test("goes up once the connection is back", async () => {
		vi.useRealTimers();
		const room = makeRoom();
		room.online = false;
		let now = 0;
		const simmer = createClockGamePlays({
			transport: () => room.transport,
			endsAt: () => 1_000_000,
			now: () => now,
		});
		await simmer.add(1, plays);
		await simmer.share();
		room.online = true;
		now = 5000;
		simmer.tick();
		assert.strictEqual(room.docs.size, 0);
		now = 16_000;
		simmer.tick();
		await new Promise((resolve) => {
			setTimeout(resolve, 0);
		});
		assert.strictEqual(room.docs.size, 1);
	});
});
