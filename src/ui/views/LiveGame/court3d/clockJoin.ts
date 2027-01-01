import {
	clockGameCursor,
	clockGameLines,
	clockGameWhen,
	type ClockGame,
} from "../../../../common/clockGame.ts";
import { partsOf, stagedSpan, type Staged } from "./parts.ts";

// COMING IN ON A GAME ON THE LEAGUE'S CLOCK (see clockReel.ts): what of it to
// build. It goes on meanwhile - a part of it is over in twenty seconds, on a
// day of twenty minutes - so the part to build first is the one that will be
// on once it is built and the picture is up, not the one on now; and from
// there on, one after another. A device that falls behind the clock all the
// same aims ahead of it again.
//
// (How long that takes: joinTime.ts.)

// (As much time in hand as a part of a game watched with nothing to hurry it
// is, for what a builder does meanwhile: see ClockJoin's hand. A turn of four
// laid out, a fresh builder up and the first of them played out are some 7 s of
// it, on Alex's iPhone.)
const PART_MS = 15_000;

// (The horn, and what is seen of the players after it.)
const HORN_MS = 4000;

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
	// How soon the clock is in part `k` (0: in it, or past it), counted as the
	// stager counts what a game has in hand - in parts, as long as each takes
	// to watch where nothing hurries it (see stager.ts TURN_PER). On the clock
	// one is over in a few seconds: a turn laid out for two of those would be
	// for a minute of the picture, and the picture out of game long before.
	hand: (k: number, now: number) => number;
	// Whether the clock is past the last of a period, the next one's first line
	// (`upTo`) still to come: in the break, nothing of the game on.
	over: (upTo: number | undefined, now: number) => boolean;
	// How much of it is still to be built, 1 to 0: that much of the time it
	// takes. (Built before its page came up, or before its picture does - see
	// ahead.ts, buildFirst.ts: in on it where the clock is.)
	left: number;
	// As it was found to be, before any of it was asked for here: aimed anew.
	// (`left`: of what its picture comes up on. `rest`: of all of it from there
	// on, for one that falls behind the clock later.)
	found: (left: number, rest?: number) => void;
};

// SO MUCH OF IT IN HAND AND NO MORE, where the picture may be on another game
// in a few seconds (see nextUp.ts): through the part the clock is in `most` ms
// from now, and again that far once there are only `least` left of it - a good
// many parts at a time, for each go costs a fresh builder its code to compile
// (see stager.ts's TURN_PER). Those `least` first, on their own.
export const makeReach = (
	on: (now: number) => number,
	least: number,
	most: number,
) => {
	let far = -1;
	return (now: number): number => {
		if (on(now + least) > far) {
			far = on(now + (far < 0 ? least : most));
		}
		return far;
	};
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
	let rest = 1;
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
			aim = Math.max(at, on(now + takes * (have ? rest : whole.left)));
		}
		return aim;
	};
	const whole: ClockJoin = Object.assign(join, {
		on,
		hand: (k: number, now: number) => {
			const from = parts[k - 1]?.to;
			const line =
				from === undefined ? lines[0] : lines.find((x) => x.cursor > from);
			return line
				? Math.max(0, clockGameWhen(game, line) - now) / PART_MS
				: Math.max(0, game.endsAt - now) / PART_MS;
		},
		over: (upTo: number | undefined, now: number) => {
			const n = lines.findIndex((x) => x.cursor >= (upTo ?? Infinity));
			const was = lines[n - 1]?.period;
			return (
				was !== undefined &&
				lines[n]!.period > was &&
				now >= game.periods[was]!.endsAt + HORN_MS
			);
		},
		left: 1,
		found: (left: number, all = left) => {
			whole.left = left;
			rest = all;
			aim = undefined;
		},
	});
	return whole;
};
