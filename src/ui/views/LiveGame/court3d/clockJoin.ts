import {
	clockGameCursor,
	clockGameLines,
	type ClockGame,
} from "../../../../common/clockGame.ts";
import { buildsBesideHere } from "./buildFirst.ts";
import { partsOf, stagedSpan, type Staged } from "./parts.ts";

// COMING IN ON A GAME ON THE LEAGUE'S CLOCK (see clockReel.ts): what of it to
// build. It goes on meanwhile - a part of it is over in twenty seconds, on a
// day of twenty minutes - so the part to build first is the one that will be
// on once it is built and the picture is up, not the one on now; and from
// there on, one after another. A device that falls behind the clock all the
// same aims ahead of it again.
//
// How long that takes is this device's own to know: as long as it took the
// last time.
// (A phone that starts on the first part of it, another matter: its own.)
const joinKey = () =>
	buildsBesideHere() ? "court3dJoinFastMs" : "court3dJoinMs";
const JOIN_MOST = 60_000;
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

// How much of a game is staged: from the part with this line, through all
// before that one.
export type Have = { line: number; upTo: number };
export const haveOf = (tl: Staged | undefined): Have | undefined => {
	if (!tl) {
		return undefined;
	}
	const { from } = stagedSpan(tl);
	return {
		line: tl.beats.find((b) => b.preStart >= from)?.i ?? 0,
		upTo: tl.upTo ?? Infinity,
	};
};

// The part to have next at `now` (the room's time) - what is not staged yet
// up `takes` ms from when it is begun, with all of it to build.
export type ClockJoin = {
	(now: number, have: Have | undefined, takes: number): number;
	// The part the clock is in.
	on: (now: number) => number;
	// How much of it is still to be built, 1 to 0: that much of the time it
	// takes. (Built before its page came up, or before its picture does - see
	// ahead.ts, buildFirst.ts: in on it where the clock is.)
	left: number;
	// As it was found to be, before any of it was asked for here: aimed anew.
	found: (left: number) => void;
};
export const makeClockJoin = (game: ClockGame, events: any[]): ClockJoin => {
	const lines = clockGameLines(game, events);
	const parts = partsOf(events);
	const last = parts.length - 1;
	// (The part the clock is in - as the page's cursor is.)
	const on = (now: number) => {
		const cursor = clockGameCursor(game, lines, now);
		const k = parts.findIndex((part) => cursor <= part.to);
		return k < 0 ? last : k;
	};
	let aim: number | undefined;
	const join = (now: number, have: Have | undefined, takes: number) => {
		const at = on(now);
		let next = 0;
		if (have) {
			const first = parts.findIndex((part) => part.to >= have.line);
			next = parts.findIndex((part) => part.to >= have.upTo);
			next = next < 0 ? last : next;
			if (at <= next) {
				return Math.max(first, at);
			}
		}
		// (Kept to till the clock is past it: the time to build it goes by.)
		if (aim === undefined || at > aim || (have && aim <= next)) {
			aim = Math.max(at, on(now + takes * whole.left));
		}
		return aim;
	};
	const whole: ClockJoin = Object.assign(join, {
		on,
		left: 1,
		found: (left: number) => {
			whole.left = left;
			aim = undefined;
		},
	});
	return whole;
};
