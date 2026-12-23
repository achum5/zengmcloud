// EACH MAN ON HIS OWN CLOCK.
//
// Something happens - a whistle, a basket, the end of a timeout - and several
// men are to do something about it. No two people take a thing in at the same
// instant, or are done with what they were at together: one is off at once,
// the next a second later. Men all given the moment it happened start and stop
// as one, like a drill team. So whoever gives a man something to do that is
// his own to do - stand up out of his stance, put his hands on his hips, set
// off for his spot - asks here how long after the moment he does it: his own
// time, the same on every device, from who he is and when it happened.
//
// (Not what two do together, or do with the ball: a hand to slap is there when
// the other man's is.)

// (Whole-number sums only: the same everywhere - see sameMath.ts.)
const draw = (pid: number, at: number, k: number): number => {
	let h =
		Math.imul(Math.round(pid) | 0, 0x9e3779b1) ^
		Math.imul(Math.round(at) | 0, 0x85ebca77) ^
		Math.imul(k | 0, 0xc2b2ae3d);
	h = Math.imul(h ^ (h >>> 16), 0x7feb352d);
	h = Math.imul(h ^ (h >>> 15), 0x846ca68b);
	return ((h ^ (h >>> 16)) >>> 0) / 4294967296;
};

// How much of it is the man - quick about things, or never in a hurry - and
// how much of it this time.
const HIS_WAY = 0.3;

// How long after `at` (ms) man `pid` does something about it: from `least` to
// `most` ms, more often early than late, as people are. `k` tells apart two
// things he does about the one moment.
export const ownTime = (
	pid: number,
	at: number,
	least: number,
	most: number,
	k = 0,
): number => {
	const u = HIS_WAY * draw(pid, 0, 1) + (1 - HIS_WAY) * draw(pid, at, 2 + k);
	return least + (most - least) * u * (0.4 + 0.6 * u);
};

// How long after `at` each of several men does something about it, all of them
// told of it at once (their five sent back out, say): one after another, in
// an order of its own each time - never, by chance, all of them in the one
// moment.
export const ownTurns = (
	pids: readonly number[],
	at: number,
	least: number,
	most: number,
): Map<number, number> =>
	new Map(
		pids
			.map((pid) => ({ pid, u: draw(pid, at, 50) }))
			.sort((a, b) => a.u - b.u || a.pid - b.pid)
			.map(({ pid }, i) => {
				const u = (i + 0.15 + 0.7 * draw(pid, at, 51)) / pids.length;
				return [pid, least + (most - least) * u * (0.4 + 0.6 * u)];
			}),
	);

// Any of 0 to 1 as likely, his own, about a moment.
export const ownDraw = (pid: number, at: number, k = 0): number =>
	draw(pid, at, 101 + k);

// WHAT IS HIS OWN TO DO, given to him for so long (`t0` to `t1`): from and to
// when he is really at it. In his own time within what he is given - what
// comes before it, and after, as it was. (Straight on from something else,
// he does not stop in between.)
const LATE = 900;
const SOON = 1200;
const OF_IT = 0.3;
export const ownSpan = (
	pid: number,
	t0: number,
	t1: number,
	straightOn: boolean,
): [number, number] => {
	const ms = t1 - t0;
	return [
		straightOn ? t0 : t0 + ownTime(pid, t0, 0, Math.min(LATE, ms * OF_IT), 1),
		t1 - ownTime(pid, t1, 0, Math.min(SOON, ms * OF_IT), 2),
	];
};
