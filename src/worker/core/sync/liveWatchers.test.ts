import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { roomNow } from "../../../common/roomClock.ts";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import {
	foldWatchSnapshot,
	noteLiveGames,
	setGamesOnScreen,
	setupLiveWatchers,
	teardownLiveWatchers,
	WATCH_BEAT_MS,
	WATCH_STALE_MS,
	watchersByGame,
} from "./liveWatchers.ts";
import type { LiveWatchEntry, SyncTransport } from "./types.ts";

const entry = (tid: number, at: number, ...gids: number[]) => ({
	gids,
	tid,
	at,
});
const watchers = (
	heard: ReturnType<typeof foldWatchSnapshot>,
	now: number,
	own?: { gids: number[]; tid: number },
) => watchersByGame({ heard, live: [7, 8], now, own, selfId: "me" });

describe("who is watching", () => {
	test("a beat counts from when this device sees it change", () => {
		let heard = foldWatchSnapshot(new Map(), { a: entry(3, 5, 7) }, 1e6, 10);
		expect(watchers(heard, 1e6)).toEqual({ 7: [3] });

		// The same beat seen again later does not refresh it...
		heard = foldWatchSnapshot(heard, { a: entry(3, 5, 7) }, 1e6 + 20, 30);
		expect(watchers(heard, 1e6 + WATCH_STALE_MS)).toEqual({});

		// ...a new one does, whatever that device's clock says.
		heard = foldWatchSnapshot(heard, { a: entry(3, 6, 7) }, 1e6 + 40, 1e9);
		expect(watchers(heard, 1e6 + WATCH_STALE_MS)).toEqual({ 7: [3] });
	});

	test("one left behind by a device that's gone never shows", () => {
		const heard = foldWatchSnapshot(
			new Map(),
			{ a: entry(3, 5, 7), b: entry(4, WATCH_STALE_MS, 7) },
			0,
			WATCH_STALE_MS + 5,
		);
		expect(watchers(heard, 1)).toEqual({ 7: [4] });
	});

	test("each live game's teams, once each, this device's own from here", () => {
		const heard = foldWatchSnapshot(
			new Map(),
			{
				a: entry(5, 1, 7, 8), // (two games side by side)
				b: entry(5, 2, 7), // (same team, second device)
				c: entry(6, 1, 99), // (not live)
				me: entry(9, 1, 8),
				e: null,
				f: { junk: true },
				g: entry(4, 1, 7),
			},
			0,
			10,
		);
		expect(watchers(heard, 10, { gids: [7], tid: 2 })).toEqual({
			7: [2, 4, 5],
			8: [5],
		});
		expect(
			watchers(foldWatchSnapshot(heard, { g: entry(4, 1, 7) }, 20, 30), 30),
		).toEqual({ 7: [4] });
	});
});

describe("what this device tells the room", () => {
	const publishLiveWatch = vi.fn(async (_: LiveWatchEntry | null) => {});
	const stop = vi.fn();
	const subscribeLiveWatchers = vi.fn(
		(_: (entries: Record<string, LiveWatchEntry | null>) => void) => stop,
	);
	const said = () => publishLiveWatch.mock.calls.map(([e]) => e?.gids ?? null);

	beforeEach(() => {
		vi.useFakeTimers();
		vi.clearAllMocks();
		resetG();
		g.setWithoutSavingToDB("userTid", 2);
		setupLiveWatchers(
			{
				publishLiveWatch,
				subscribeLiveWatchers,
			} as unknown as SyncTransport,
			"me",
		);
	});
	afterEach(() => {
		teardownLiveWatchers();
		vi.useRealTimers();
	});

	test("the live games on any of its pages, on a change and a beat", () => {
		noteLiveGames([7, 8]);
		expect(said()).toEqual([]);
		setGamesOnScreen([7], 1);
		expect(publishLiveWatch).toHaveBeenLastCalledWith({
			gids: [7],
			tid: 2,
			at: roomNow(),
		});
		setGamesOnScreen([8, 7], 2);
		setGamesOnScreen([7], 1);
		noteLiveGames([7, 8]);
		expect(said()).toEqual([[7], [7, 8]]);

		vi.advanceTimersByTime(WATCH_BEAT_MS);
		noteLiveGames([7, 8]);
		expect(said()).toEqual([[7], [7, 8], [7, 8]]);

		// (One of them over, then neither page on one.)
		noteLiveGames([7]);
		setGamesOnScreen([], 2);
		setGamesOnScreen([], 1);
		setGamesOnScreen([], 1);
		expect(said().slice(3)).toEqual([[7], null]);
	});

	test("a page closed without a word stops counting", () => {
		noteLiveGames([7]);
		setGamesOnScreen([7], 1);
		vi.advanceTimersByTime(61_000);
		noteLiveGames([7]);
		expect(said()).toEqual([[7], null]);
	});

	test("what it left up before its page was loaded again is taken down, once", () => {
		noteLiveGames([7]);
		const [onChange] = subscribeLiveWatchers.mock.calls[0]!;
		onChange({ me: entry(2, 1, 7) });
		onChange({ me: entry(2, 1, 7) });
		expect(said()).toEqual([null]);
	});

	test("the room is read only while a game is live", () => {
		noteLiveGames([]);
		expect(subscribeLiveWatchers).not.toHaveBeenCalled();
		noteLiveGames([7]);
		noteLiveGames([7, 8]);
		expect(subscribeLiveWatchers).toHaveBeenCalledTimes(1);
		noteLiveGames([]);
		expect(stop).toHaveBeenCalledTimes(1);
	});
});
