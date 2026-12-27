// WHAT HE IS AFTER. The planner always knew why a man goes where he goes -
// whom he guards - and his body was only ever told where: so off the ball he
// could do no better than turn square to it, wherever it was. This is the
// planner telling him: from each moment till the next, what he is after, and
// whom. Put down once, as the game is staged - out of the learned floor, each
// tenth of it, where it plays; the director's own record of who has whom
// everywhere else - so it is the same on every device, and his body only looks
// it up. It says nothing of how he does it: that is his body's (evaluate.ts).

import type { Guard } from "./possession/defense.ts";

// From when (ms), what - "guard", keeping a man of theirs from the ball and
// the basket; "lost", his still, but he is watching the ball and has not seen
// him go (learned/reads.ts); "screen", on his way to put himself in a man of theirs' way, and
// stood in it; "none", nothing anybody has told him - and whom (pid).
export type Aim = [
	t0: number,
	what: "guard" | "lost" | "screen" | "none",
	whom: number,
];

// (Let go of no longer than this, ms, he had him all the while.)
const HELD_ON = 400;
// (A man had for less than this, ms, was never his.)
const LEAST = 300;

// From the director's record of whom a defender has.
export const aimsOf = (guards: readonly Guard[] | undefined): Aim[] => {
	const out: Aim[] = [];
	let till = -Infinity;
	for (const g of guards ?? []) {
		if (g.t1 - g.t0 < LEAST) {
			continue;
		}
		const last = out.at(-1);
		if (last && g.t0 - till > HELD_ON) {
			out.push([till, "none", -1]);
		}
		const now = out.at(-1);
		if (now?.[1] !== "guard" || now[2] !== g.man) {
			out.push([now ? Math.max(g.t0, now[0]) : g.t0, "guard", g.man]);
		}
		till = Math.max(till, g.t1);
	}
	if (out.length > 0 && Number.isFinite(till)) {
		out.push([till, "none", -1]);
	}
	return out;
};

// From the learned floor: whom he has at each of its tenths, from `t0` on.
export const aimsOnFloor = (
	whom: readonly number[],
	t0: number,
	every: number,
): Aim[] => {
	const out: Aim[] = [];
	for (let k = 0; k < whom.length; k++) {
		const man = whom[k]!;
		if (out.at(-1)?.[2] === man) {
			continue;
		}
		// (One he has only for a moment he never had.)
		let n = 1;
		while (k + n < whom.length && whom[k + n] === man) {
			n++;
		}
		if (out.length === 0 || n * every >= LEAST) {
			out.push([t0 + k * every, man < 0 ? "none" : "guard", man]);
		}
	}
	return out;
};

// The same, with his man lost to him over some of it (tenths, from the start):
// till he looks for him again he watches the ball.
export const lostOnFloor = (
	aims: Aim[],
	lost: readonly { at: number; long: number }[],
	t0: number,
	every: number,
): Aim[] => {
	let out = aims;
	for (const { at, long } of lost) {
		const from = t0 + at * every;
		const had = out[aimAt(out, from)];
		if (had?.[1] === "guard" && long * every >= LEAST) {
			out = withAims(
				out,
				[[from, "lost", had[2]]],
				from,
				from + Math.round(long) * every,
			);
		}
	}
	return out;
};

// The screens he sets on it: the tenths he stood on each (`a` to `b`), and in
// whose way. He is off to it SCREEN_FROM before he is there (ms) - or from
// when he is done with the last.
const SCREEN_FROM = 1300;
export const screensOnFloor = (
	sets: readonly { a: number; b: number; whom: number }[],
	t0: number,
	every: number,
): Aim[] => {
	const out: Aim[] = [[t0, "none", -1]];
	for (const { a, b, whom } of [...sets].sort((x, y) => x.a - y.a)) {
		const last = out.at(-1)!;
		const from = Math.max(last[0], t0 + a * every - SCREEN_FROM);
		if (last[0] >= from) {
			out.pop();
		}
		out.push([from, "screen", whom], [t0 + (b + 1) * every, "none", -1]);
	}
	return out;
};

// Which of them he is on at t: -1, none yet.
export const aimAt = (aims: readonly Aim[], t: number): number => {
	let lo = 0;
	let hi = aims.length;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (aims[mid]![0] <= t) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	return lo - 1;
};

// His, with `own` in place of whatever he had from `from` to `to`: after it he
// goes on with what he would have been at by then.
export const withAims = (
	aims: readonly Aim[] | undefined,
	own: readonly Aim[],
	from: number,
	to: number,
): Aim[] => {
	const was = aims ?? [];
	const after = aimAt(was, to);
	return [
		...was.filter(([t]) => t < from),
		...own.filter(([t]) => t < to),
		after < 0
			? ([to, "none", -1] satisfies Aim)
			: ([to, was[after]![1], was[after]![2]] satisfies Aim),
		...was.slice(after + 1),
	];
};
