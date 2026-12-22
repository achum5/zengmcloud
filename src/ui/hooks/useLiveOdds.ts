import isEqual from "fast-deep-equal";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { isCollegeGid } from "../../common/college.ts";
import type { LiveScore, MpLiveGame } from "../../common/types.ts";
import { local } from "../util/local.ts";
import { toWorker } from "../util/toWorker.ts";
import { inLiveOrder, useLiveOrder } from "./useLiveGames.ts";

// THE SPORTSBOOK'S LINES ON THE GAMES BEING PLAYED LIVE, asked for as they go
// on (the worker's core/sportsbook/liveGames.ts makes them): a moment after a
// score changes, and every few seconds while a clock runs.

const AFTER_SCORE_MS = 500;
const AFTER_CLOCK_MS = 4000;

// Asks one at a time, each this long after the last at the earliest. Asked to
// again meanwhile, it goes by the sooner.
const askInTurn = (ask: () => Promise<void>) => {
	let askedAt = -Infinity;
	let due = Infinity;
	let asking = false;
	let timer: number | undefined;
	const arm = () => {
		window.clearTimeout(timer);
		if (!asking && due < Infinity) {
			timer = window.setTimeout(run, Math.max(0, due - Date.now()));
		}
	};
	const run = async () => {
		askedAt = Date.now();
		due = Infinity;
		asking = true;
		try {
			await ask();
		} catch (error) {
			console.error("Live lines failed", error);
		}
		asking = false;
		arm();
	};
	return {
		again: (after: number) => {
			due = Math.min(due, askedAt + after);
			arm();
		},
		stop: () => {
			window.clearTimeout(timer);
			due = Infinity;
		},
	};
};

type Seen = Record<number, LiveScore>;

// `on`: which live games it's about. `board`: what the page has from its view,
// new after a bet.
const useAsked = <T>(
	on: (gid: number) => boolean,
	ask: (seen: Seen) => Promise<T>,
	board: unknown,
) => {
	const games: MpLiveGame[] = local(
		(state) => state.mpLiveGames.filter(({ gid }) => on(gid)),
		isEqual,
	);
	const [answer, setAnswer] = useState<Awaited<T>>();
	const latest = useRef(ask);
	const [{ again, stop }] = useState(() =>
		askInTurn(async () => {
			setAnswer(await latest.current(local.getState().mpLiveSeen));
		}),
	);
	useEffect(() => {
		latest.current = ask;
	}, [ask]);
	useEffect(() => stop, [stop]);

	const any = games.length > 0;
	const scores = games
		.map(({ gid, gameOver, score, stalled }) =>
			[gid, score?.pts, score?.q, gameOver, !!stalled].join(" "),
		)
		.join();
	const clocks = games.map(({ score }) => score?.clock).join();
	useEffect(() => {
		if (any) {
			again(AFTER_SCORE_MS);
		}
	}, [again, any, ask, board, scores]);
	useEffect(() => {
		if (any) {
			again(AFTER_CLOCK_MS);
		}
	}, [again, any, clocks]);

	// One is over: the bets on it are settled, for the page to show.
	const count = useRef(0);
	useEffect(() => {
		if (games.length < count.current) {
			void toWorker("main", "sportsbookSettle", undefined);
		}
		count.current = games.length;
	}, [games.length]);

	return { again, answer, games };
};

// Every live game's, the most exciting first.
export const useLiveLines = (college: boolean, board: unknown) => {
	const { answer, games } = useAsked(
		useCallback((gid: number) => isCollegeGid(gid) === college, [college]),
		useCallback(
			(seen: Seen) => toWorker("main", "sportsbookLive", { college, seen }),
			[college],
		),
		board,
	);
	const order = useLiveOrder();
	return useMemo(
		() =>
			inLiveOrder(
				(answer ?? []).filter(({ gid }) => games.some((g) => g.gid === gid)),
				order,
			),
		[answer, games, order],
	);
};

// All there is to bet on in this one. `live`: it's being played, its lines
// here yet or not.
export const useLiveBoard = (gid: number, board: unknown) => {
	const { again, answer, games } = useAsked(
		useCallback((one: number) => one === gid, [gid]),
		useCallback(
			(seen: Seen) => toWorker("main", "sportsbookLiveGame", { gid, seen }),
			[gid],
		),
		board,
	);
	const live = games.length > 0;
	useEffect(() => {
		if (live && answer?.working) {
			again(AFTER_SCORE_MS);
		}
	}, [again, answer, live]);
	return { live, board: live && answer?.gid === gid ? answer : undefined };
};
