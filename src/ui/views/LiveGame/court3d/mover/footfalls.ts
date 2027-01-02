// WHICH FOOT IS NEXT. A man on the go comes down on one foot and then on the other, and
// is never off the floor for long. Far from anything he is told, a network can't tell
// which of the two it is: half of it says his left and half his right, so neither comes
// down and both jog along under him. So after its first look he makes his mind up - of
// all the ways his feet may fall from where he is known to be to where he is next, the
// one most like what it said of them, each too long in the air and each hop counted
// against it (all of them gone through, the best kept: Viterbi's way) - and the second
// look moves the rest of him to go with it.

// (What it says of a foot, at the most: so sure it is.)
const SAYS = 2;
// (Off the floor: for how many frames he may be for nothing. And on one foot: till it is
// so far behind him, feet, from where he came down on it. What each frame more costs.)
const AIR_FREE = 2;
const ON_FREE = 2.8;
const COSTS = [1, 4, 5] as const;
// (The same foot twice; on both of them; the next one sooner than so many frames after
// the last; and off it again after one frame: no foot bears him that quickly.)
const HOP = 2;
const ON_BOTH = 0.5;
const QUICK = [3, 1.2] as const;
const TOUCH = 2.5;

// Each state: the foot he is on (0 right, 1 left), and for how many frames; or the one he
// was on last, whether that was for one frame or more, and for how many he has been off
// it; or on both, and that the one he was on before.
const ONS = 9;
const AIRS = 8;
const BOTH = ONS + 2 * AIRS;
const PER = BOTH + 1;
const STATES = 2 * PER;
const onIt = (foot: number, frames: number) =>
	foot * PER + Math.min(ONS, frames) - 1;
const offIt = (foot: number, long: boolean, frames: number) =>
	foot * PER + ONS + (long ? AIRS : 0) + Math.min(AIRS, frames) - 1;

const MOST = 64;
const cost = new Float64Array(STATES);
const next = new Float64Array(STATES);
const came = new Uint8Array(MOST * STATES);
// (To state `to` at frame `t`, by way of `from`, if that costs less than any way yet.)
const go = (t: number, from: number, to: number, c: number) => {
	if (c < next[to]!) {
		next[to] = c;
		came[t * STATES + to] = from;
	}
};
const over = (frames: number) =>
	frames <= 0 ? 0 : COSTS[Math.min(Math.ceil(frames), COSTS.length) - 1]!;

// `down`: his feet, frame by frame, right and left, as they are known before `past` and
// from `last` on - and as he puts them down between, filled in here. `sure`: what the
// network says of each then, over nought for down. `far`: how far he goes, feet a frame.
// `runs`: 1 for a frame he is running in to 0 for one he is not: his feet are his own
// then, and off the floor in a leap. `told`: 1 for a frame whose feet he is told, in
// `down` already.
export const footfalls = (
	down: Uint8Array,
	n: number,
	past: number,
	last: number,
	sure: ArrayLike<number>,
	far: ArrayLike<number>,
	runs: ArrayLike<number>,
	told?: ArrayLike<number>,
): void => {
	const knows = (t: number) => t < past || t >= last || !!told?.[t];
	cost.fill(Infinity);
	for (const foot of [0, 1]) {
		cost[onIt(foot, 1)] = 0;
		cost[foot * PER + BOTH] = 0;
	}
	for (let t = 0; t < n; t++) {
		const known = knows(t);
		const r = known
			? down[t * 2]
				? 1e3
				: -1e3
			: Math.max(-SAYS, Math.min(SAYS, sure[t * 2]!));
		const l = known
			? down[t * 2 + 1]
				? 1e3
				: -1e3
			: Math.max(-SAYS, Math.min(SAYS, sure[t * 2 + 1]!));
		const run = runs[t]!;
		const both = -r - l + run * ON_BOTH;
		const stays = ON_FREE / Math.max(far[t]!, 0.01);
		next.fill(Infinity);
		for (let i = 0; i < STATES; i++) {
			const c = cost[i]!;
			if (c === Infinity) {
				continue;
			}
			const foot = i >= PER ? 1 : 0;
			const k = i - foot * PER;
			const other = foot === 0 ? 1 : 0;
			const onBoth = foot * PER + BOTH;
			// (On the one he was on, on the other.)
			const own = foot === 0 ? l - r : r - l;
			const its = -own;
			if (k === BOTH) {
				go(t, i, i, c + both);
				go(t, i, onIt(other, 2), c + its);
				go(t, i, offIt(other, true, 1), c + r + l);
				go(t, i, onIt(foot, 2), c + own + run * HOP);
				continue;
			}
			if (k < ONS) {
				const was = k + 1;
				go(t, i, onIt(foot, was + 1), c + own + run * over(was + 1 - stays));
				const touch = was === 1 ? run * TOUCH : 0;
				go(t, i, offIt(foot, was > 1, 1), c + r + l + touch);
				go(
					t,
					i,
					onIt(other, 1),
					c + its + touch + (was < QUICK[0] ? run * QUICK[1] : 0),
				);
				go(t, i, onBoth, c + both);
				continue;
			}
			const long = k >= ONS + AIRS;
			const off = k - ONS - (long ? AIRS : 0) + 1;
			const quick = off + (long ? 2 : 1) < QUICK[0] ? run * QUICK[1] : 0;
			go(
				t,
				i,
				offIt(foot, long, off + 1),
				c + r + l + run * over(off + 1 - AIR_FREE),
			);
			go(t, i, onIt(other, 1), c + its + quick);
			go(t, i, onIt(foot, 1), c + own + run * HOP);
			go(t, i, onBoth, c + both + (run * HOP) / 2);
		}
		cost.set(next);
	}
	let at = 0;
	for (let i = 1; i < STATES; i++) {
		if (cost[i]! < cost[at]!) {
			at = i;
		}
	}
	for (let t = n - 1; t >= 0; t--) {
		if (!knows(t)) {
			const foot = at >= PER ? 1 : 0;
			const k = at - foot * PER;
			down[t * 2 + foot] = k < ONS || k === BOTH ? 1 : 0;
			down[t * 2 + 1 - foot] = k === BOTH ? 1 : 0;
		}
		at = came[t * STATES + at]!;
	}
};
