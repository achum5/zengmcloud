import type { LocalStateUI } from "../../../../common/types.ts";
import { local } from "../../../util/local.ts";
import { toWorker } from "../../../util/toWorker.ts";
import { onGamesPlayed } from "../../../util/leagueRefresh.ts";

// WHEN TO STAGE AHEAD, and whether a 3D picture is up - kept apart from the
// staging itself (see ahead.ts), which is only loaded once there is a game
// to stage.

// EVERY 3D PICTURE UP, by the game it is of (see Court3D): nothing is
// staged ahead beside one - a page and a worker staging are each heavy, and
// on a phone the two together came to more than the browser lets a page
// have (Ben's iPhone 15, 12-16).
const up = new Map<symbol, number | undefined>();
const told = new Set<() => void>();
export const courtUp = (gid: number | undefined): (() => void) => {
	const me = Symbol("court");
	up.set(me, gid);
	for (const fn of told) {
		fn();
	}
	return () => {
		up.delete(me);
		for (const fn of told) {
			fn();
		}
	};
};
export const courtsUp = (): (number | undefined)[] => [...up.values()];
export const onCourts = (fn: () => void): (() => void) => {
	told.add(fn);
	return () => {
		told.delete(fn);
	};
};

// THE LEAGUE'S GAMES PLAYED - simmed here, or a league-mate's results come
// in: the games this device is likely to watch next (its own team's, the
// one it is asked to watch - see the worker's courtGamesAhead) staged ahead
// and saved, once nothing else is on (see ahead.ts). Asked a moment after
// the last word of it: a day's results come in a few at a time. And the games
// on the league's clock (see clockReel.ts), as they tip off, or on already as
// this device comes in: each of them a tap away, and gone on without it as
// long as its 3D takes to build.
const liveOnClock = (state: Pick<LocalStateUI, "mpLiveGames">) =>
	state.mpLiveGames
		.filter((game) => game.byName === undefined && !game.gameOver)
		.map((game) => game.gid);
// (The Live Games page's own order, while it is up: the game it is on, then
// those it is likeliest to go to - see AllLive.tsx.)
let watchedNext: readonly number[] | undefined;
const SETTLE_MS = 3000;
let soon: ReturnType<typeof setTimeout> | undefined;
const gamesPlayed = () => {
	if (__SPORT !== "basketball") {
		return;
	}
	clearTimeout(soon);
	soon = setTimeout(() => {
		soon = undefined;
		if (local.getState().lid === undefined) {
			return;
		}
		void (async () => {
			try {
				const gids = await toWorker(
					"main",
					"courtGamesAhead",
					liveOnClock(local.getState()),
				);
				if (watchedNext) {
					const order = watchedNext;
					const at = (gid: number) => {
						const i = order.indexOf(gid);
						return i < 0 ? order.length : i;
					};
					gids.sort((a, b) => at(a) - at(b));
				}
				if (gids.length > 0) {
					const { stageGamesAhead } = await import("./ahead.ts");
					stageGamesAhead(gids);
				}
			} catch (error) {
				console.error("3D: games to stage ahead", error);
			}
		})();
	}, SETTLE_MS);
};

export const setWatchedNext = (gids: readonly number[] | undefined) => {
	watchedNext = gids;
	gamesPlayed();
};

// A GAME BUILT AHEAD, all of it saved on this device: told to whoever waits
// for it.
const builtTold = new Set<(gid: number) => void>();
const built = new Set<number>();
export const onBuiltAhead = (fn: (gid: number) => void): (() => void) => {
	builtTold.add(fn);
	return () => {
		builtTold.delete(fn);
	};
};
export const isBuiltAhead = (gid: number) => built.has(gid);
export const builtAhead = (gid: number) => {
	built.add(gid);
	for (const fn of builtTold) {
		fn(gid);
	}
};

// (Listened for from the start: see ui/index.tsx.)
export const watchGamesPlayed = () => {
	onGamesPlayed(gamesPlayed);
	let live = "";
	local.subscribe((state) => {
		const now = liveOnClock(state).join(",");
		if (now !== live) {
			live = now;
			gamesPlayed();
		}
	});
};
