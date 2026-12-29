// PATIENCE: how long a man keeps the ball next to an ordinary NBA man given
// it in the same spot, by who he is - and who the four with him are.
//
// NBA tracking (81 SportVU games of 2015-16, 36,000 touches in the half court
// that ended in a pass or his shot, each player with his BBGM ratings that
// season): the men who run a team keep it far longer than the men who play off
// them, whatever they go on to do with it, and one number a man says how much.
// It is what he is rated less what his four mates are, on average: fitted on
// the rate he lets it go, tenth by tenth, for as long as he has had it, players
// left out in turn. The same number holds for his passes (1.09 of it, +-.04;
// the man who brought it up .83, +-.07), for the shots of his own he missed
// (1.50, +-.09) and those he made off no pass (.80, +-.18) or off one (.74,
// +-.11). Handling, passing, quickness and a post game keep it; height, a
// three-point shot and rebounding give it up.
//
// Being next to his mates, it is the same whatever the league's level is, and
// adds up to nothing over a five: one man's longer touch is another's shorter.
//
// Of all this the ball plan's own ratings inputs carried under half, once the
// time left, the way being open and the sim's word on the shot had their say,
// and the shooter's own touch (ownTouch.ts) none: a star kept it no longer than
// a bench man. `PASSES` and `KEEPS` are what makes the whole come to the NBA's.

import type { RatingKey } from "../ratings.ts";

// (A rating point, each.)
const WORTH: Partial<Record<RatingKey, number>> = {
	hgt: -0.0052,
	stre: -0.0009,
	spd: 0.0075,
	jmp: -0.0046,
	endu: -0.0014,
	ins: 0.0038,
	dnk: -0.0023,
	ft: -0.0018,
	fg: 0.0021,
	tp: -0.0055,
	oiq: 0.0022,
	diq: -0.0001,
	drb: 0.0025,
	pss: 0.0049,
	reb: -0.0028,
};

// Each man's, of the `men` on offense: `rated` is the nets' own ratings inputs
// (../rated/inputs.ts), so many a man, a 1 after them for a man who has his. 0
// where any of them has none.
export const patienceOf = (
	rated: ArrayLike<number>,
	men: readonly number[],
	keys: readonly string[],
	sd: readonly number[],
): number[] => {
	const n = keys.length + 1;
	const own = men.map((m) => {
		if (rated[(m + 1) * n - 1] !== 1) {
			return Number.NaN;
		}
		let sum = 0;
		for (const [k, key] of keys.entries()) {
			sum += (WORTH[key as RatingKey] ?? 0) * sd[k]! * rated[m * n + k]!;
		}
		return sum;
	});
	const all = own.reduce((a, b) => a + b, 0);
	return own.map((p) =>
		Number.isNaN(all) || men.length < 2 ? 0 : p - (all - p) / (men.length - 1),
	);
};

// How much of it goes on top of what each part of the engine does by itself.
// (More than the NBA's own: a trip here is as long as the sim has it, and
// every hold has to fit in it. Fitted by playing trips on from the same starts,
// 1,716 of the game's and 2,102 NBA ones with the men who played them, till
// each came to the NBA's.)
// The ball plan's time to his pass: the man the trip starts with, any after.
const PASSES = [0.6, 1.8];
// His own touch before his shot, trips of the same length together: his miss,
// his basket off no pass (+-.19), his basket off one. [rim, post, mid, three]
const SHOTS = {
	miss: [2.3, 1.4, 2.2, 2],
	alone: [1, 1, 1, 1],
	fed: [0.8, 1, 1.8, 0.6],
};
// (And a three he misses so much the sooner, whoever he is: with each man's own
// way of it, on the same 185 threes shot by a man who only shoots them, 70 in 100
// were let go within 1.2 s of the catch, from 52; NBA 79. By one who runs the team
// 43, from 39; NBA 44.)
const THREES = 1.3;
// Whether the man who starts a trip with it keeps it all the way to his shot
// (log odds: NBA 2.5 on his baskets, 3.3 on his misses; the more here as the
// spread of a five's is the less, .16 to .22).
const KEEPS = { alone: 3.5, miss: 5 };

// A trip mostly starts with the man who runs the team, so the plan's times from
// the start are already such a man's: he is next to the usual one of them, not
// next to his mates. This is the NBA's (.19 to a pass, .20 to a shot of his
// own; 2,102 trips); a man who catches it is .01, near enough the average man.
const STARTER = 0.19;
// (0: no ratings, nothing known of him.)
export const nextToStarters = (patience: number): number =>
	patience === 0 ? 0 : patience - STARTER;

// (Everybody lets it go so much sooner than the planner has him: he waits till he
// is near enough to throw it - throwFrom.ts nearEnough - and the man he had it from
// is no way out any more - gaveIt.ts. Without it touches off a pass over 5 s were
// 7.5 in 100 of whole games, NBA 5.8; 2,102 NBA trips played on, 6.8 and 5.9 with
// it, theirs 6.1, and as many passes a trip as theirs.)
export const LETS = 1.12;

// The rate he lets it go next to an ordinary man's.
export const passRate = (patience: number, first: boolean, w = 1): number =>
	Math.exp(-w * PASSES[first ? 0 : 1]! * patience);
export const shotRate = (
	patience: number,
	word: keyof typeof SHOTS,
	kind: number,
	w = 1,
): number =>
	(word === "miss" && kind === 3 ? THREES : 1) *
	Math.exp(-w * SHOTS[word][Math.max(0, Math.min(3, kind))]! * patience);
export const keepMore = (
	patience: number,
	word: keyof typeof KEEPS,
	w = 1,
): number => w * KEEPS[word] * patience;

// The share still to come after a time, for a man who lets it go at `rate`
// times the rate `left` is of.
export const stillHas = (left: number, rate: number): number =>
	left <= 0 ? 0 : left >= 1 ? 1 : Math.exp(rate * Math.log(left));

// When he lets it go, by the bin (logs, up to a constant), at `rate` times the
// rate they have him: in place.
export const atRate = (logs: Float32Array | Float64Array, rate: number) => {
	if (rate === 1) {
		return;
	}
	let most = -Infinity;
	for (const l of logs) {
		most = Math.max(most, l);
	}
	if (most === -Infinity) {
		return;
	}
	let all = 0;
	for (const l of logs) {
		all += Math.exp(l - most);
	}
	// (Summed from the end, where it is small.)
	let after = 0;
	let was = 0;
	for (let b = logs.length - 1; b >= 0; b--) {
		after += Math.exp(logs[b]! - most) / all;
		const now = stillHas(after, rate);
		logs[b] = Math.log(Math.max(now - was, 1e-12));
		was = now;
	}
};
