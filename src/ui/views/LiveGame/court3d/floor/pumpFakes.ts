// SHOWING IT TO HIM: the pump fake, and the man who goes for it. An NBA man
// who catches it and keeps it shows his man the shot now and then: the ball up
// over his head and down again, on 3.7% of the touches he holds .6 s and more
// before a bounce (SportVU 2015-16, 81 games: 719 of 19,409). Seldom on a quick
// one, on one in eight held past 2 s; most of all 10 to 22 ft out; and the more
// the nearer his man is. Ours did on the plays the director stages itself, and
// never on the learned floor's, which are nearly all of a half court.
//
// How often, by how long he holds it, how far out he is and how far off his
// man is; and when in the touch.

import { GRAVITY } from "../bounce.ts";

// [held up to so long, s; how often]
const HELD = [
	[0.9, 0.002],
	[1.3, 0.015],
	[2, 0.053],
	[3, 0.114],
	[Infinity, 0.14],
] as const;
// [from the rim up to so far, ft; times that]
const OUT = [
	[10, 0.55],
	[22, 1.75],
	[26, 0.85],
	[34, 0.55],
	[Infinity, 0],
] as const;
// [his man up to so far off, ft; times that]
const MAN = [
	[4.5, 1.35],
	[6, 1.1],
	[8, 0.85],
	[Infinity, 0.55],
] as const;
const upTo = (tab: readonly (readonly [number, number])[], v: number) =>
	tab.find(([to]) => v < to)?.[1] ?? 0;
export const fakeOdds = (heldS: number, outFt: number, manFt: number) =>
	upTo(HELD, heldS) * upTo(OUT, outFt) * upTo(MAN, manFt);

// (How long it takes, ms; how long after the catch at the soonest, and how long
// before he does the next thing at the latest.)
export const FAKE_MS = 640;
const FROM = 260;
const DONE = 60;
export const FAKE_ROOM = FROM + FAKE_MS + DONE;
// When it starts, ms from the catch: half of theirs were at the top .8 s in, a
// quarter 1.3 s and later (the ball is up a third of the way through).
export const fakeWhen = (heldMs: number, u: number): number =>
	Math.min(heldMs - DONE - FAKE_MS, FROM - 500 * Math.log(1 - 0.97 * u));

// GOING FOR IT. His man this near, his feet going no more than so far off one
// line while he is up (he cannot turn in the air), leaves the floor for it as
// often as this; else only his hand goes up. (As the director has them:
// biteOnFakes.)
export const BITE_NEAR = 6;
export const BITE_ODDS = 0.45;
export const BITE_LATE = 130;
export const BITE_MS = 560;
// (Off the floor so much of that, as high as gravity has him in so long.)
const UP = 0.8;
export const BITE_JUMP: [number, number, number] = [
	(1 - UP) / 2,
	(1 + UP) / 2,
	(GRAVITY * ((BITE_MS * UP) / 1000) * ((BITE_MS * UP) / 1000)) / 8,
];
const BITE_BEND = 0.6;
type Pt = { x: number; y: number };
export const straightOn = (a: Pt, mid: Pt, b: Pt): boolean =>
	Math.hypot((a.x + b.x) / 2 - mid.x, (a.y + b.y) / 2 - mid.y) <= BITE_BEND;
