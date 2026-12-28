// A HESITATION. A man going somewhere with the ball all but stops, as if he had
// what he wanted, and goes again the same way: his chest comes up over his hips
// as he slows, and stays up over them as he drops into his legs and is gone. He
// has his man standing up with him. Ours only slowed down and sped up, bent
// further over as he went.
//
// (Men on film with the ball, as they go on out of one: a third of a second
// after they were slowest their hips are .35 ft lower than there, their chest
// as far up over them as it was; ours were .18 lower, 12 degrees further
// over.)
//
// Nobody is told to do one: they are read off the way he goes.

import type { Pt } from "../geometry.ts";

// When he was slowest in it (ms), and how much of one it was (0 to 1).
export type Hesitation = { t: number; hard: number };

export const HESITATES_STEP = 100;
// (How he goes at each, over so many either side; slowest of so many either
// side; from as quick as he was in so many before to as quick in so many after.)
const OVER = 1;
const SLOWEST = 3;
const ROUND = 8;
// (All of one is this much slower than on either side of it, feet a second, none
// of it that much; and on about the same way after it as before: the cosine of
// the turn.)
const SLOWS = [2, 5.5] as const;
const SAME_WAY = [0.4, 0.8] as const;

const rises = (x: number, [a, b]: readonly [number, number]): number => {
	const u = Math.max(0, Math.min(1, (x - a) / (b - a)));
	return u * u * (3 - 2 * u);
};

// Where he is every HESITATES_STEP ms from `from` on.
export const hesitationsIn = (
	at: readonly Pt[],
	from: number,
): Hesitation[] => {
	const n = at.length;
	const ways = at.map((_, k): Pt => {
		const a = at[Math.max(0, k - OVER)]!;
		const b = at[Math.min(n - 1, k + OVER)]!;
		const s =
			((Math.min(n - 1, k + OVER) - Math.max(0, k - OVER)) * HESITATES_STEP) /
			1000;
		return s > 0 ? { x: (b.x - a.x) / s, y: (b.y - a.y) / s } : { x: 0, y: 0 };
	});
	const paces = ways.map((v) => Math.hypot(v.x, v.y));
	const fastest = (a: number, b: number): number => {
		let i = a;
		for (let k = a + 1; k <= b; k++) {
			if (paces[k]! > paces[i]!) {
				i = k;
			}
		}
		return i;
	};
	const out: Hesitation[] = [];
	for (let k = SLOWEST; k < n - SLOWEST; k++) {
		const pace = paces[k]!;
		let slowest = true;
		for (let j = k - SLOWEST; j <= k + SLOWEST; j++) {
			slowest &&= j === k || paces[j]! > pace || (j > k && paces[j] === pace);
		}
		if (!slowest) {
			continue;
		}
		const i = fastest(Math.max(0, k - ROUND), k);
		const j = fastest(k, Math.min(n - 1, k + ROUND));
		const slows = Math.min(paces[i]!, paces[j]!) - pace;
		if (slows <= SLOWS[0]) {
			continue;
		}
		const [a, b] = [ways[i]!, ways[j]!];
		const hard =
			rises(slows, SLOWS) *
			rises((a.x * b.x + a.y * b.y) / (paces[i]! * paces[j]!), SAME_WAY);
		if (hard > 0) {
			out.push({ t: from + k * HESITATES_STEP, hard });
		}
	}
	return out;
};

// How far he is in one at `t` - up tall as he slows, over so long, and down out
// of that as he goes - and how far on his way out of it, down in his legs (ms
// from when he is slowest).
const UP = [-420, 0, 330] as const;
const ON = [-30, 330, 1000] as const;
const over = (x: number, [a, b, c]: readonly [number, number, number]) =>
	x < b ? rises(x, [a, b]) : 1 - rises(x, [b, c]);
export const hesitatingAt = (
	all: readonly Hesitation[],
	t: number,
	into: [up: number, on: number],
): void => {
	into[0] = 0;
	into[1] = 0;
	for (const h of all) {
		if (h.t + UP[0] > t) {
			break;
		}
		if (h.t + ON[2] > t) {
			into[0] = Math.max(into[0], h.hard * over(t - h.t, UP));
			into[1] = Math.max(into[1], h.hard * over(t - h.t, ON));
		}
	}
};
