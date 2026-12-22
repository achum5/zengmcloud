// A dependency-free indirection so the game engine can start a live-sim
// broadcast WITHOUT statically importing the sync layer (which would create an
// import cycle, exactly like afterActionHook). worker/index.ts wires it to the
// real implementation in connect.ts at startup; game/play.ts calls
// runLiveBroadcastStart the moment a live single-game sim's play-by-play is
// ready, so followers navigate with minimal lag behind the simmer.
//
// The hook is a no-op unless this device is connected, so a single-player live
// sim never touches the cloud. The person in charge of simming broadcasts the
// room's watch-party (everyone navigated in); anyone else live-simming their
// own game broadcasts opt-in (a header pill others may click).

import type { FrozenRatings } from "../../../common/types.ts";

type LiveBroadcastStartFn = (gid: number, playByPlay: any[]) => void;

let startHook: LiveBroadcastStartFn | undefined;

export const setLiveBroadcastStartHook = (fn: LiveBroadcastStartFn) => {
	startHook = fn;
};

export const runLiveBroadcastStart = (gid: number, playByPlay: any[]) => {
	startHook?.(gid, playByPlay);
};

// The same for the games simmed at their tips on the league's clock
// (clockLive.ts): their play-by-play, for whoever wants to watch one - on this
// device, or any other in the room.
export type ClockGameSimmed = {
	gid: number;
	playByPlay: any[];
	frozenRatings?: FrozenRatings;
};
type ClockGamesSimmedFn = (games: ClockGameSimmed[]) => Promise<void>;

let clockHook: ClockGamesSimmedFn | undefined;

export const setClockGamesSimmedHook = (fn: ClockGamesSimmedFn) => {
	clockHook = fn;
};

export const runClockGamesSimmed = async (games: ClockGameSimmed[]) => {
	if (games.length > 0) {
		await clockHook?.(games);
	}
};
