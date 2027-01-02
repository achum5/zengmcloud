// WHICH FINISH AT THE RIM, from how he comes in and what he is - fitted to
// NBA tracking (2015-16 SportVU, 636 games, 19,174 layups with the man's
// ratings known: laid up 83.7%, finger rolls 7.7%, reverses 8.6%). Each a
// logistic fit on how fast he comes in over the last half second before he
// lets it go, where he picks it up from (straight on to the rim, 0 degrees,
// round to the baseline, 90), whether he all but stopped on the way in (no
// faster than 3 ft/s in its last 0.7 s: a jump stop - one layup in five,
// one in twelve for the smallest men, three in eight for the biggest), and
// his height, handle and speed. Coming in fast, the more often a finger
// roll; from the baseline, a reverse (3% straight on, 30% from along it);
// big and slow, less of either.
//
// Only numbers and plain arithmetic (Math.exp is the same on every device),
// and the draw (0-1) passed in - so every device stages the same finish.

// Feet from the rim where the last strides begin. The same limit
// applies when deciding whether a rebounder needs a dribble first.
export const gatherRadius = (dunk: boolean): number => (dunk ? 6 : 7);

export type FinishName =
	| "layup"
	| "fingerRoll"
	| "reverseLayup"
	| "powerLayup"
	| "scoop";

export type FinishIn = {
	// His pace over the last half second (feet a second).
	pace: number;
	// Where he picked it up from, round from straight on (degrees, 0-180).
	from: number;
	// All but stopped on the way in.
	stopped: boolean;
	// His ratings (0-1, see ratings.ts levelOf) - undefined, none.
	hgt?: number;
	drb?: number;
	spd?: number;
	stre?: number;
	// A man there at the rim to go up at him (a block, a foul).
	met?: boolean;
};

// [intercept, pace/10, from/90, hgt, drb, spd, stopped]
const FINGER_ROLL = [-2.63, 0.54, -1.01, -0.33, 0.35, 0.05, -1.0] as const;
const REVERSE = [-5.44, 1.38, 3.15, 0.13, 0.33, -0.49, -0.45] as const;
// Off a stop, he goes up off both feet this often (his own build: the
// stronger, the more); on the move now and then, a big mostly.
const POWER_STOPPED = 0.55;
const POWER_STOPPED_STRONG = 0.2;
const POWER_MOVING = 0.03;
const POWER_MOVING_BIG = 0.07;
// Scooped up under a man come to meet it - and now and then anyway.
const SCOOP = 0.01;
const SCOOP_MET = 0.06;

// Our men come in slower than NBA men (7.9 ft/s over the last half second
// to 9.4, on the floor), and a reverse needs the room the director gives it
// (see the finish at the rim): each the more likely by this much (added to
// the fit's intercept), so as many come through as in the league (56 games
// of 2026-27, all the play-by-play calls: 6.2 finger rolls and 2.6 reverses
// a game).
const FINGER_ROLL_IN_GAME = 0.7;
const REVERSE_IN_GAME = 1.8;
const logit = (w: readonly number[], f: FinishIn, add = 0): number => {
	const z =
		w[0]! +
		add +
		w[1]! * (Math.min(20, f.pace) / 10) +
		w[2]! * (Math.min(150, f.from) / 90) +
		w[3]! * (f.hgt ?? 0.45) +
		w[4]! * (f.drb ?? 0.45) +
		w[5]! * (f.spd ?? 0.45) +
		w[6]! * (f.stopped ? 1 : 0);
	return 1 / (1 + Math.exp(-z));
};

// The odds of each, as he comes in.
export const finishOdds = (
	f: FinishIn,
	reverse = true,
): [FinishName, number][] => {
	const power = f.stopped
		? POWER_STOPPED + POWER_STOPPED_STRONG * ((f.stre ?? 0.45) - 0.45)
		: POWER_MOVING + POWER_MOVING_BIG * (f.hgt ?? 0.45);
	const scoop = f.met ? SCOOP_MET : SCOOP;
	const fr = logit(FINGER_ROLL, f, FINGER_ROLL_IN_GAME);
	const rev = reverse ? logit(REVERSE, f, REVERSE_IN_GAME) : 0;
	// (Up off both feet, a layup or a finger roll is laid in strong: the
	// rest of a stopped man's finishes are his one-foot ones.)
	const one = Math.max(0, 1 - power - scoop);
	return [
		["powerLayup", power],
		["scoop", scoop * (1 - power)],
		["fingerRoll", one * fr],
		["reverseLayup", one * rev],
		["layup", one * Math.max(0, 1 - fr - rev)],
	];
};

export const pickFinish = (
	odds: [FinishName, number][],
	r: number,
): FinishName => {
	const total = odds.reduce((a, [, w]) => a + w, 0);
	let x = r * total;
	for (const [name, w] of odds) {
		x -= w;
		if (x <= 0) {
			return name;
		}
	}
	return "layup";
};

// Where he picked it up from, round from straight on to the rim (degrees):
// rim at `rim`, the floor's end line at x = 0 or 94.
export const finishFrom = (
	at: { x: number; y: number },
	rim: { x: number; y: number },
): number => {
	const out = rim.x < 47 ? at.x - rim.x : rim.x - at.x;
	return (Math.atan2(Math.abs(at.y - rim.y), out) * 180) / Math.PI;
};
