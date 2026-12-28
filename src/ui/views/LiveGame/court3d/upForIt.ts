// WHO GOES UP FOR IT WITH HIM. A miss comes down among three or four men, and
// most of them stay on the floor: a man behind another's back has no way to it,
// one a step too far sees it, and holds his ground. Of 50 boards taken up in the
// air (an NBA game, off film, a picture every sixth of a second round each miss)
// nobody else was up for it on 56%, one more man on 38%, two or more on 6%. And
// those who go do it each in his own time - a sixth of a second apart, a third of
// them half a second - each as high as he gets, most with the one hand.
//
// (Ours went up two and three together, all by one jump: whoever of theirs was
// nearest, every time, and the two men nearest after him.)

import { GRAVITY } from "./bounce.ts";
import { hash01 } from "./stepper.ts";

// Him, as the first hand gets to it: how far off it he is (ft), how good a
// rebounder (0 to 1, if the game knows), and whether a man of theirs has him
// behind him.
export type Under = {
	pid: number;
	d: number;
	reb?: number;
	// (How he jumps, 0 to 1.)
	jmp?: number;
	held: boolean;
};
// Up off the floor when, and down (ms), so high (ft) - the left hand to it, or
// the right.
export type Up = { off: number; down: number; peak: number; left: boolean };

// How often he goes: right under it, and less and less out to where nobody does
// (ft). A good man on the glass so much more often than a poor one, and one with a
// back in front of him so much less.
const GOES = 0.9;
const GOES_NEAR = 1.5;
const GOES_FAR = 6.5;
const GOES_REB = [0.55, 1.45] as const;
const GOES_HELD = 0.3;
// The top of his jump next to when the first hand is on it (ms): most a little
// late, some before it. One who has a step to go, so much later a foot.
const TOP = [-150, -50, 30, 110, 260] as const;
const TOP_FOOT = 18;
// How high (ft).
const PEAK = [0.25, 0.45, 0.7, 1.05, 1.5] as const;
// (By how he jumps, as everything else he gets up for: a leaper so many times
// it, a poor one so many - see the director's leap.)
const PEAK_JMP = [0.7, 0.6] as const;

const drawn = (of: readonly number[], u: number): number => {
	const x = u * (of.length - 1);
	const i = Math.min(of.length - 2, Math.floor(x));
	return of[i]! + (of[i + 1]! - of[i]!) * (x - i);
};

export const goesUp = (him: Under, key: number): Up | undefined => {
	const u = (k: number) => hash01(him.pid * 23 + k, Math.round(key / 3));
	const near = Math.max(
		0,
		Math.min(1, (GOES_FAR - him.d) / (GOES_FAR - GOES_NEAR)),
	);
	const reb = him.reb ?? 0.5;
	const odds =
		GOES *
		near *
		(GOES_REB[0] + (GOES_REB[1] - GOES_REB[0]) * reb) *
		(him.held ? GOES_HELD : 1);
	if (u(1) >= odds) {
		return undefined;
	}
	const peak =
		drawn(PEAK, 0.75 * u(2) + 0.25 * reb) *
		(him.jmp === undefined ? 1 : PEAK_JMP[0] + PEAK_JMP[1] * him.jmp);
	const half = Math.sqrt((2 * peak) / GRAVITY) * 1000;
	const top =
		key + drawn(TOP, u(3)) + TOP_FOOT * Math.max(0, him.d - GOES_NEAR);
	return { off: top - half, down: top + half, peak, left: u(4) < 0.4 };
};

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
