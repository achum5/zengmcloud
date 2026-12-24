import { buildsBesideHere } from "./buildFirst.ts";

// HOW LONG A GAME ON THE LEAGUE'S CLOCK TAKES TO COME UP IN 3D is this
// device's own to know: as long as it took the last time (see clockJoin.ts,
// AllLive.tsx).
// (A phone that starts on the first part of it, another matter: its own.)
const joinKey = () =>
	buildsBesideHere() ? "court3dJoinFastMs" : "court3dJoinMs";
const JOIN_MOST = 60_000;
export const JOIN_USUAL_MS = 8000;
export const joinTakes = (usual: number): number => {
	try {
		const ms = Number(localStorage.getItem(joinKey()));
		return ms > 0 ? Math.min(ms, JOIN_MOST) : usual;
	} catch {
		return usual;
	}
};
// It took this long, just now. (One quicker than the last goes only half of
// the way: a game built already comes up at once, and the next may not be.)
export const joinTook = (ms: number, usual: number) => {
	const was = joinTakes(usual);
	try {
		localStorage.setItem(
			joinKey(),
			String(Math.round(Math.min(JOIN_MOST, ms < was ? (ms + was) / 2 : ms))),
		);
	} catch {
		// As long as is usual, then.
	}
};
