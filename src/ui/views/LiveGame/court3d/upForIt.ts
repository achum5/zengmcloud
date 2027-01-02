// WHO GOES UP FOR IT WITH HIM. A miss comes down among three or four men, and
// most of them stay on the floor: a man behind another's back has no way to it,
// one a step too far sees it, and holds his ground. Of 50 boards taken up in the
// air (an NBA game, off film, a picture every sixth of a second round each miss)
// nobody else was up for it on 56%, one more man on 38%, two or more on 6%. And
// those who go do it each in his own time - a sixth of a second apart, a third of
// them half a second - each as high as he gets, most with the one hand.
//
// And nobody goes up for one he can't get a hand near: see boardJumps.ts, which asks
// this of those who can.
//
// (Ours went up two and three together, all by one jump: whoever of theirs was
// nearest, every time, and the two men nearest after him.)

import type { Act } from "./director.ts";
import { hash01 } from "./hash01.ts";

// Him: what it asks of him to have a hand at it (0, nothing; 1, as hard as men go
// for one - see boardJumps.ts, which asks nobody who can't), how good a rebounder
// (0 to 1, if the game knows), and whether a man of theirs has him behind him.
export type Near = {
	pid: number;
	cost: number;
	reb?: number;
	held: boolean;
};

// How often he goes: nothing in his way, and less and less the more it asks. A good
// man on the glass so much more often than a poor one, and one with a back in front
// of him so much less, and one with somebody up at it beside him already.
const GOES = 0.33;
const GOES_COST = 1.2;
const GOES_REB = [0.55, 1.45] as const;
const GOES_HELD = 0.5;
const GOES_AFTER = 0.25;
// How high, at the most (ft).
const PEAK = [0.25, 0.45, 0.7, 1.05, 1.5] as const;
// (By how he jumps, as everything else he gets up for: a leaper so many times
// it, a poor one so many - see the director's leap.)
const PEAK_JMP = [0.7, 0.6] as const;

const drawn = (of: readonly number[], u: number): number => {
	const x = u * (of.length - 1);
	const i = Math.min(of.length - 2, Math.floor(x));
	return of[i]! + (of[i + 1]! - of[i]!) * (x - i);
};
const his = (pid: number, k: number, key: number) =>
	hash01(pid * 23 + k, Math.round(key / 3));

// (When, 0 to 1: of the men who go, each in his own time.)
export const beatOf = (pid: number, key: number): number => his(pid, 3, key);

export const howHigh = (
	pid: number,
	key: number,
	reb = 0.5,
	jmp?: number,
): number =>
	drawn(PEAK, 0.75 * his(pid, 2, key) + 0.25 * reb) *
	(jmp === undefined ? 1 : PEAK_JMP[0] + PEAK_JMP[1] * jmp);

// THE MAN WHO GETS IT goes up no more than it asks of him. He lets it come down to
// where his own arms get to it, and is off the floor the last of the way: half a foot
// in the middle, a foot and a quarter one time in ten. (2,200 boards by NBA tracking,
// SportVU 2015-16, 81 games: half of them no higher than a man reaches from the floor,
// one in ten a foot and a quarter over that or more; off film, feet .34 ft up at the
// 10th of a hundred, .55 at the middle, .78 at the 90th.) Higher with men of theirs at
// it too, lower out from the rim, where nobody is. (Ours took it as high as they could
// get to it, up to 2.6 ft off the floor.) The 0th, 10th, 25th, 50th, 75th, 90th of a
// hundred, and the most of it (ft).
const HIS_SHARES = [0, 0.1, 0.25, 0.5, 0.75, 0.9, 1] as const;
const HIS_UP = [0.15, 0.22, 0.35, 0.55, 0.85, 1.25, 2] as const;
const HIS_FOUGHT = 1.15;
const HIS_ALONE = 0.9;
const HIS_OUT = [7, 14] as const;
const HIS_OUT_LESS = 0.45;
// (`out` how far from the rim he takes it, `foe` how near the nearest of theirs is, ft.)
export const hisLeap = (
	pid: number,
	key: number,
	jmp: number | undefined,
	out: number,
	foe?: number,
): number => {
	const u = his(pid, 5, key);
	let k = 1;
	while (k < HIS_SHARES.length - 1 && u > HIS_SHARES[k]!) {
		k++;
	}
	const [a, b] = [HIS_SHARES[k - 1]!, HIS_SHARES[k]!];
	const up =
		HIS_UP[k - 1]! + ((HIS_UP[k]! - HIS_UP[k - 1]!) * (u - a)) / (b - a);
	const far = (out - HIS_OUT[0]) / (HIS_OUT[1] - HIS_OUT[0]);
	return (
		up *
		(jmp === undefined ? 1 : PEAK_JMP[0] + PEAK_JMP[1] * jmp) *
		(1 - HIS_OUT_LESS * Math.max(0, Math.min(1, far))) *
		(foe === undefined ? 1 : foe < 3 ? HIS_FOUGHT : foe > 6 ? HIS_ALONE : 1)
	);
};

// (`others`: up at it already, besides the man who gets it.)
export const goesUp = (him: Near, key: number, others: number): boolean =>
	his(him.pid, 1, key) <
	GOES *
		Math.max(0, 1 - him.cost / GOES_COST) *
		(GOES_REB[0] + (GOES_REB[1] - GOES_REB[0]) * (him.reb ?? 0.5)) *
		(him.held ? GOES_HELD : 1) *
		(others > 0 ? GOES_AFTER : 1);

// Whether a man of theirs (`backs`) has him behind him: nearer the ball's spot
// than he is, right in front of him.
const HELD_NEAR = 3.6;
const HELD_NEARER = 0.7;
type At = { x: number; y: number };
export const heldOff = (me: At, spot: At, backs: readonly At[]): boolean => {
	const dx = spot.x - me.x;
	const dy = spot.y - me.y;
	const d = Math.sqrt(dx * dx + dy * dy);
	return backs.some((b) => {
		const bx = b.x - me.x;
		const by = b.y - me.y;
		const off = Math.sqrt(bx * bx + by * by);
		const on = Math.sqrt((spot.x - b.x) ** 2 + (spot.y - b.y) ** 2);
		// (Within 45 degrees of straight at it.)
		return (
			off < HELD_NEAR &&
			on < d - HELD_NEARER &&
			bx * dx + by * dy > 0.7071 * off * d
		);
	});
};

// UP AT IT WITH THE ONE HAND, not to come down with it: off the floor and down
// again then (ms), so high, that hand at the ball at a moment (see Act.handTo) -
// gathered for it this long, and as long over his landing.
const HAND_GATHER = 240;
const HAND_LAND = 200;
export const handUp = (
	off: number,
	down: number,
	peak: number,
	left: boolean,
	handTo: NonNullable<Act["handTo"]>,
): Act => {
	const t0 = off - HAND_GATHER;
	const t1 = down + HAND_LAND;
	return {
		t0,
		t1,
		anim: "rebound",
		look: { x: handTo.at.x, y: handTo.at.y },
		jump: [(off - t0) / (t1 - t0), (down - t0) / (t1 - t0), peak],
		oneHand: left ? "L" : "R",
		handTo,
	};
};
