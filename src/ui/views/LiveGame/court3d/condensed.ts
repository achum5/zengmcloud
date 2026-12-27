import { safeLocalStorage } from "../../../util/safeLocalStorage.ts";
import type { Beat, CourtTimeline } from "./director.ts";
import {
	ballOf,
	merge,
	reelCursors,
	settledSoFar,
	type KeySegment,
} from "./keyPlays.ts";

// THE CONDENSED GAME. Every trip down the floor, the way it ended - the
// misses and the turnovers as much as the baskets, every free throw - and
// none of the time in between: no ball walked up, no timeout, no sub. Each
// trip from a couple of seconds before what ends it to the ball coming
// down, then the rest run through quick (see between.ts), on to the next. (A
// game takes about 20 minutes at 1x,
// 16 at 1.25x, 13 at 1.5x, 11 at 1.75x, 10 at 2x.)
//
// Planned as the key plays are (see keyPlays.ts) - stretches of the
// timeline, the page caught up to each as it starts - and played by the
// same machinery, so nothing about the game changes, only what of it is
// shown. On or off is saved in this browser only.

const KEY = "bbgmCondensed";

export const getCondensed = (): boolean => {
	try {
		const raw = safeLocalStorage.getItem(KEY);
		return raw ? JSON.parse(raw)?.on === true : false;
	} catch {
		return false;
	}
};

export const setCondensed = (on: boolean) => {
	try {
		safeLocalStorage.setItem(KEY, JSON.stringify({ on }));
	} catch {
		// (Kept for this visit all the same.)
	}
};

// Played along with another device (see the live game's sync3d): what it
// says it shows, as its `keys` - a condensed game as CONDENSED_KEYS. (Key
// plays say their settings there, a whole game nothing.)
export const CONDENSED_KEYS = JSON.stringify({ condensed: true });
export const isCondensedKeys = (keys: string): boolean => {
	if (!keys) {
		return false;
	}
	try {
		return JSON.parse(keys)?.condensed === true;
	} catch {
		return false;
	}
};

// What of each trip is shown (ms at 1x): from this long before what ends it
// (the catch, the move, the shot going up) ...
const LEAD_MS = 2500;
// ... to this long after it is over, or after a rebound is had.
const TAIL_MS = 600;
const BOARD_MS = 700;
// A basket: down through the net and this long more.
const NET_MS = 400;
// A whistle (a shooting foul, a foul in the bonus): this long from it.
const WHISTLE_MS = 1200;
// A free throw: from this long before it goes up to the ball coming down
// (no later than FT_MAX after it goes up).
const FT_LEAD = 700;
const FT_MAX = 1800;
// On the league's clock, where what is left out is cut past (see
// clockReel.ts): from one trip on to the next, a quick dip to black (screen ms): down over
// the last CONDENSED_OUT_MS of the one, up over CONDENSED_IN_MS into the
// next - quicker than the key plays' (see keyOutAt), a cut every few
// seconds.
export const CONDENSED_OUT_MS = 110;
export const CONDENSED_IN_MS = 150;
// The clock run out at the end of a period: this long of it.
const HORN_MS = 3500;
// The ball loose: no longer than this (ms) after the play to come down.
const SETTLE_MS = 3000;

const ATTEMPT = /^fga/;
// What came of a shot: in, off the rim, blocked.
const RESULT = /^(fg|tp|miss|blk)/;
const MADE = /^(fg|tp)/;
// What ends a trip on its own: a shot (with or without an attempt line - a
// putback has none), a turnover, a foul in the bonus.
const isAnchor = (type: string, prev: string | undefined) =>
	ATTEMPT.test(type) ||
	type === "tov" ||
	type === "pfBonus" ||
	(RESULT.test(type) && !(prev !== undefined && ATTEMPT.test(prev)));
// And what follows it as part of it.
const FOLLOWS = /^(fg|tp|miss|blk|orb$|drb$|pfFG$|pfTP$|stl$|outOfBounds$)/;
const isFreeThrow = (type: string) => type === "ft" || type === "missFt";

type Clip = { t0: number; t1: number; close: boolean };

export const planCondensed = (
	// (Staged through `upTo` of the events, if not the whole game: see
	// parts.ts.)
	tl: CourtTimeline & { upTo?: number },
	events: any[],
): KeySegment[] => {
	const beats = tl.beats;
	if (beats.length === 0) {
		return [{ t0: 0, t1: tl.end, cursor: 0, close: false }];
	}
	const staged = Math.min(events.length, tl.upTo ?? Infinity);
	const whole = staged >= events.length;
	const typeOf = (b: Beat): string => {
		const e = events[b.i];
		return typeof e?.type === "string" ? e.type : b.type;
	};
	const ball = ballOf(tl);
	const BOARD = /^(orb|drb)$/;
	const shown: Clip[] = [];
	const show = (t0: number, t1: number) => {
		shown.push({ t0, t1: Math.max(t1, t0 + 300), close: false });
	};
	const tip = beats.findIndex((b) => typeOf(b) === "jumpBall");
	beats.forEach((b, k) => {
		const type = typeOf(b);
		const prev = k > 0 ? typeOf(beats[k - 1]!) : undefined;
		if (type === "jumpBall") {
			// (The opening tip from the start: the teams lined up for it.)
			show(
				k === tip ? 0 : Math.max(b.preStart, b.actionStart - 1500),
				b.end + TAIL_MS,
			);
			return;
		}
		if (isFreeThrow(type)) {
			const up = ball.shotFrom(b.actionStart - 50);
			const down = up === undefined ? undefined : ball.settle(up);
			let t1 = Math.min(
				b.actionStart + FT_MAX,
				Math.max(b.actionStart + 900, (down?.net ?? down?.t ?? 0) + NET_MS),
			);
			// (Off the rim on the last one: on to the board.)
			const next = beats[k + 1];
			if (type === "missFt" && next && BOARD.test(typeOf(next))) {
				t1 = next.actionStart + BOARD_MS;
			}
			show(Math.max(b.preStart, b.actionStart - FT_LEAD), t1);
			return;
		}
		if (type === "endOfPeriod") {
			show(Math.max(b.preStart, b.actionStart - HORN_MS), b.end);
			return;
		}
		if (!isAnchor(type, prev)) {
			return;
		}
		// What follows it as part of it, up to a rebound (what comes of that is
		// the next trip's).
		let last = k;
		while (
			last + 1 < beats.length &&
			last - k < 4 &&
			FOLLOWS.test(typeOf(beats[last + 1]!)) &&
			!ATTEMPT.test(typeOf(beats[last + 1]!))
		) {
			last++;
			if (BOARD.test(typeOf(beats[last]!))) {
				break;
			}
		}
		const end = beats[last]!;
		const endType = typeOf(end);
		const made = beats
			.slice(k, last + 1)
			.find((x) => MADE.test(typeOf(x)) && !ATTEMPT.test(typeOf(x)));
		let t1: number;
		if (BOARD.test(endType)) {
			t1 = end.actionStart + BOARD_MS;
		} else if (made) {
			const up = ball.shotFrom(ATTEMPT.test(type) ? b.actionStart : b.preStart);
			const down = up === undefined ? undefined : ball.settle(up);
			t1 = down
				? Math.max(
						Math.min(made.end + TAIL_MS, down.t),
						(down.net ?? up!) + NET_MS,
					)
				: made.end + TAIL_MS;
		} else if (/^pf/.test(endType)) {
			t1 = end.actionStart + WHISTLE_MS;
		} else {
			const down = ball.settle(end.actionStart);
			t1 = Math.max(
				end.end + TAIL_MS,
				Math.min(down.t + 400, end.end + SETTLE_MS),
			);
		}
		show(Math.max(b.preStart, b.actionStart - LEAD_MS), t1);
	});
	// The end of the game, once it is in: its last play, the horn and after.
	if (whole) {
		const last = beats.at(-1)!;
		show(Math.max(last.preStart, last.actionStart - HORN_MS), tl.end);
	}
	return reelCursors(
		settledSoFar(
			merge(
				// (Never left with the ball in the air: on till it comes down.)
				merge(shown).map((p) => ({
					...p,
					t1: ball.inAir(p.t1) ? ball.settle(p.t1).t + 300 : p.t1,
				})),
			),
			tl,
			whole,
		),
		tl,
		events.length,
	);
};
