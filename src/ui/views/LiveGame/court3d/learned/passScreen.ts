// THE SCREEN THAT COMES WITH THE PASS. Half the ball screens set for a man
// who has caught a pass were set within a second of his catch, seven in ten
// of those by the man who threw it - he hands it over and stands his man up,
// or throws it and follows it. The screener was on his way before the catch.
// Ours was picked at the catch: he set off then, and those that came at all
// came 1.8 s after it (NBA 1), the man with it 4 ft farther in by then.
//
// So whether one comes in the first second after a catch, whose and when is
// settled as the ball is thrown: each mate's odds by how far he is from where
// it is caught and whether he is on his way there, whether he threw it or
// handed it over, his height among the five, and how far out the catch is.
// (The action planner settles the rest at the catch, as before.)
//
// 48 SportVU games of 2015-16 outside the 21 the 3D game is measured against:
// 11,642 catches 16 to 42 ft out, a screen in a second at 12 in 100. On the 21,
// 4,861 catches, of the eighth it gives the best odds (64 in 100) 54 had one,
// of the four least likely eighths 1 in 100 (it gives them 1).
import { between } from "./screenUse.ts";

// (So many times those odds. As many plans as NBA men had come of them only
// where the screener gets there; ours lost some on the way, and set the ones
// left four tenths later in a touch than NBA men had theirs.)
export const PASS_SCREEN = 2.5;
// (Settled at the throw: one set by this many tenths after the catch.)
export const PASS_SCR_TILL = 10;
// (The man it is set on, ft from the catcher then: NBA, the median.)
export const PASS_SCR_D = 4.8;
// (Logits. He handed it over; or he threw it, or did not: ft from the catch.)
const HAND = 3.09;
const FT = [4, 8, 12, 16, 20, 26, 34];
const THREW = [2.49, 1.37, 0.07, -1.39, -3.05, -3.8, -3.8];
const MATE = [3.52, 1.41, -0.38, -1.42, -2.96, -4.93, -5.55];
// (By how many of the five are taller.)
const THREW_RANK = [0, -0.2, -1.33, -2.29, -3.17];
const MATE_RANK = [0, -0.09, -0.83, -2.05, -2.15];
// (By how far from the rim the catch is, ft.)
const OUT_FT = [18, 22, 26, 30, 36];
const OUT = [-3.37, -2.37, -2.33, -2.85, -3.28];
// (Each 10 ft/s he is going toward it already; a catch at a sideline; a
// catcher who is one of the two shortest.)
const COMING = 2.85;
const SIDE = 0.11;
const SMALL = 0.38;
// (Caught 16 to 42 ft out: where it was fitted.)
export const PASS_SCR_OUT = [16, 42] as const;

// FOR THE MAN WHO SHOOTS IT. How long he will have it is settled by then, and
// NBA screens for him go by that: caught to shoot 1 to 3 s later he had one
// within 1.2 s of his catch 1 time in 4, later 1 in 8, sooner next to none (81
// games, 9,300 catches 17 ft out or farther). Ours were asked for no more often
// than for a man who passes it on, and never with so little left: 1 in 20.
// (Logits more, by the seconds he has it.)
// (And more again than the screens set for him alone say, sooner most: NBA men
// who shot within 2.5 s of a catch had the one they were given it by, or one
// who came, on their man twice as often as ours, 18 to 11 in 100 trips; and
// nearly half of ours were let go again, not there in time.)
const SHOT_S = [0.4, 0.7, 1, 1.4, 2.7, 3.5];
const SHOT = [2.3, 1.6, 1.6, 2.8, 2.6, 1.6];
export const passScreenShot = (s: number): number => at(SHOT_S, SHOT, s);
// (Set this many tenths before the shot at the least; one for the man who
// shoots it, this many: it frees him for it as he goes up.)
export const PASS_SCR_SHOT = 4;
export const PASS_SCR_HIS = 1;

const at = (X: number[], Y: number[], x: number): number => {
	const [i, a] = between(X, x);
	return a > 0 ? Y[i]! * (1 - a) + Y[i + 1]! * a : Y[i]!;
};

export type PassMate = {
	// (0 handed it over, 1 threw it, 2 neither.)
	kind: 0 | 1 | 2;
	ft: number;
	// (Toward the catch, ft/s.)
	toward: number;
	taller: number;
};

// (A mate's odds, a logit against no screen at all.)
export const passScreenOdds = (
	{ kind, ft, toward, taller }: PassMate,
	out: number,
	offMiddle: number,
	catcherTaller: number,
): number =>
	at(OUT_FT, OUT, out) +
	(SIDE * offMiddle) / 25 +
	(catcherTaller >= 3 ? SMALL : 0) +
	(kind === 2 ? MATE_RANK : THREW_RANK)[taller]! +
	(kind === 0
		? HAND
		: at(FT, kind === 1 ? THREW : MATE, ft) +
			(COMING * Math.min(12, Math.max(-8, toward))) / 10);

// WHEN: tenths after the catch, by who and how far from it he was as it was
// thrown - the 5th, 15th ... 95th percentiles.
const WHEN: { ft: number[]; q: number[][] }[] = [
	{
		ft: [2.7, 5],
		q: [
			[0, 0.2, 0.6, 1.2, 1.6, 2, 2.6, 3.3, 4.3, 7.2],
			[0, 0.6, 1.4, 2.5, 2.9, 3.6, 4.5, 5.4, 6.6, 8.7],
		],
	},
	{
		ft: [8.1, 10.6, 13.5, 17.4],
		q: [
			[1.2, 2, 3.4, 4.1, 4.5, 5.4, 6.2, 7.1, 8.1, 9.3],
			[1.4, 3.1, 4.2, 4.9, 5.4, 5.8, 6.4, 7.1, 8.3, 9.6],
			[4.2, 5.1, 6, 6.5, 7.2, 7.7, 8, 8.6, 9.4, 10],
			[4.2, 6.2, 6.8, 7.2, 7.6, 8.8, 9.4, 9.8, 10, 10],
		],
	},
	{
		ft: [4.7, 7.2, 10.6, 14.8, 18.5],
		q: [
			[0, 0, 0.1, 0.2, 0.4, 0.7, 1.7, 2.3, 4.5, 6.9],
			[0, 0, 0.2, 0.5, 1.6, 3, 4.2, 5.8, 7.4, 9.2],
			[0.3, 2.3, 3.9, 4.9, 5.8, 6.6, 7.6, 8.3, 9.3, 10],
			[4.8, 5.9, 6.5, 7.4, 8, 8.2, 8.6, 9.1, 9.7, 10],
			[4.9, 6.6, 7.7, 8.5, 8.9, 9.2, 9.5, 9.9, 10, 10],
		],
	},
];
export const passScreenWhen = (
	kind: 0 | 1 | 2,
	ft: number,
	u: number,
): number => {
	const w = WHEN[kind]!;
	const q = Math.min(9, Math.max(0, u * 10 - 0.5));
	const q0 = Math.min(8, Math.floor(q));
	const row = (k: number) =>
		w.q[k]![q0]! + (w.q[k]![q0 + 1]! - w.q[k]![q0]!) * (q - q0);
	const [i, a] = between(w.ft, ft);
	return Math.round(a > 0 ? row(i) * (1 - a) + row(i + 1) * a : row(i));
};
