import type { LocalStateUI } from "../../../../common/types.ts";
import { local } from "../../../util/local.ts";
import { toWorker } from "../../../util/toWorker.ts";
import { qualityHere } from "./quality.ts";
import { onGamesPlayed } from "../../../util/leagueRefresh.ts";
import { courtsUp, courtUp, onCourts } from "./courtsUp.ts";

export { courtsUp, courtUp, onCourts };

// WHEN TO STAGE AHEAD, and whether a 3D picture is up - kept apart from the
// staging itself (see ahead.ts), which is only loaded once there is a game
// to stage.

// NOTHING ELSE ON: no 3D picture up, the league not simming, the page in
// front - what is done ahead is done then.
export const freeNow = () =>
	courtsUp().length === 0 &&
	!local.getState().gameSimInProgress &&
	local.getState().lid !== undefined &&
	(typeof document === "undefined" || document.visibilityState === "visible");
const CHECK_MS = 2000;
export const whenFree = () =>
	new Promise<void>((resolve) => {
		const check = () => {
			if (freeNow()) {
				resolve();
			} else {
				setTimeout(check, CHECK_MS);
			}
		};
		check();
	});

// The worker leaves what can wait till no picture is up (packAway.ts). Said
// over and over, so that a page closed with one up doesn't hold it for good.
const SAY_EVERY_MS = 20_000;
let saying: ReturnType<typeof setInterval> | undefined;
const sayCourtUp = () => {
	const ms = courtsUp().length > 0 ? 2 * SAY_EVERY_MS : 0;
	toWorker("main", "noteCourtUp", ms).catch(() => {});
	return ms > 0;
};
onCourts(() => {
	if (courtsUp().length > 0 === (saying !== undefined)) {
		return;
	}
	clearInterval(saying);
	saying = sayCourtUp() ? setInterval(sayCourtUp, SAY_EVERY_MS) : undefined;
});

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
// (None of it on a device told to do nothing before it is asked to: see
// quality.ts `ahead`.)
// (The Live Games page's own order, while it is up: the game it is on, then
// those it is likeliest to go to - see AllLive.tsx.)
let watchedNext: readonly number[] | undefined;
// (And the one whose page this is, a tap from being on: before any other.)
let watchedFirst: number | undefined;
const SETTLE_MS = 3000;
// The heads of the day's games still to be played (see headsAhead.ts
// headsNext), as the league is opened and after each day of it: a game simmed
// and watched at once is built beside its own picture, and on a phone no head
// is made till that is done.
const headsForNext = async () => {
	if (!qualityHere().ahead) {
		return;
	}
	const games = await toWorker("main", "courtGamesNext", undefined);
	if (games.length > 0) {
		const { headsNext } = await import("./headsAhead.ts");
		headsNext(games);
	}
};
let soon: ReturnType<typeof setTimeout> | undefined;
const gamesPlayed = () => {
	if (__SPORT !== "basketball") {
		return;
	}
	clearTimeout(soon);
	soon = setTimeout(() => {
		soon = undefined;
		if (local.getState().lid === undefined || !qualityHere().ahead) {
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
				if (watchedFirst !== undefined && gids.includes(watchedFirst)) {
					gids.sort(
						(a, b) => Number(b === watchedFirst) - Number(a === watchedFirst),
					);
				}
				if (gids.length > 0) {
					const { stageGamesAhead } = await import("./ahead.ts");
					stageGamesAhead(gids);
				}
				await headsForNext();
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

// GOING FROM GAME TO GAME BY ITSELF, on a phone (AllLive.tsx's Auto switch):
// those it is likeliest to go to next, the best of them first - each to have
// enough in hand for its picture to come up at once (see nextUp.ts). None said:
// it stays on the one it is on.
let gameToGame = false;
export const goesFromGameToGame = () => gameToGame;
let nextUpKey = "";
export const setNextUp = (next: readonly number[] | undefined, on?: number) => {
	const gids = qualityHere().ahead ? next : undefined;
	const key = gids?.join(",") ?? "";
	if (key === nextUpKey) {
		return;
	}
	nextUpKey = key;
	gameToGame = !!gids && gids.length > 0;
	import("./nextUp.ts")
		.then((nextUp) => {
			if (key === nextUpKey) {
				nextUp.setNextUp(gids ?? [], on);
			}
		})
		.catch((error: unknown) => {
			console.error("3D: the games likely to be next", error);
		});
};

export const setWatchedFirst = (gid: number | undefined) => {
	watchedFirst = gid;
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
	let lid: number | undefined;
	local.subscribe((state) => {
		if (state.lid !== lid) {
			lid = state.lid;
			if (lid !== undefined && __SPORT === "basketball") {
				setTimeout(() => {
					if (local.getState().lid === state.lid) {
						headsForNext().catch((error) => {
							console.error("3D: heads made ahead", error);
						});
					}
				}, SETTLE_MS);
			}
		}
		const now = liveOnClock(state).join(",");
		if (now !== live) {
			live = now;
			gamesPlayed();
		}
	});
};
