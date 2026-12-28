// WHEN EACH OF THEM TAKES A PASS IN.
//
// A defender's every step goes by the man with the ball (guardStep.ts,
// helpStep.ts), and as it left his hands that was at once another man, thirty
// feet off, for all five of them: they set off 2.7 times as often as usual
// within the same two tenths, like puppets on one string. NBA defenders set off
// no oftener as a pass is let go than at any other moment (1.1), and no two of
// them together more than chance has it: one saw it coming off the passer's
// eyes, one a beat after it had gone.
//
// So each has a moment of his own for each pass, and goes over to it bit by
// bit: his step is still the one for the passer as the ball leaves, more and
// more the one for the man it goes to, and by then only that. And who reads the
// game sooner is there sooner (reads.ts).
//
// That alone had them late. An NBA man whose own gets it 11 to 14 ft off him is
// after him at 3.6 ft/s .2 s before it leaves, 5.9 .4 s after, and slowing by
// .8 s (27,505 passes of 105 SportVU games); ours went at 2.0, 3.9 and 5.2. So
// both steps are told of the pass as well - that it is about to go or has just
// gone, and to whom (Passing, guardStep.ts) - and were learned on with just this
// going over, the moments of it with them (tools/court3d-defense).
//
// (1,494 possessions of 8 games played again, before -> now (NBA): the same man,
// ft/s, 2.0 -> 2.9 (3.6), 3.9 -> 5.1 (5.9), 5.2 -> 4.3 (4.0); the man on one who
// shoots it off the catch, off him .4 s before it leaves 11.5 -> 12.7 ft (14.1);
// off a man out wide with the ball far off 11.2 -> 12.8 ft (11.9), from the rim
// 16.4 -> 14.8 (14.3); nobody in the way in 6 to 15 / 15 to 22 / 22 to 30 ft out
// 6.9, 4.0, 2.5 -> 7.4, 5.1, 5.0% (6.2, 4.8, 4.5).)

// The middle of it, s from the ball leaving the hand, and how long he is over
// it: the man on whom it goes to - on one who shoots it off the catch, he was off
// helping -, the man on the passer, the rest. (Learned with the steps.)
export const TAKES = { his: 0.02, shoots: 0.08, passer: -0.02, rest: 0.03 };
export const TAKES_OVER = { his: 1.32, shoots: 1.11, passer: 1.57, rest: 1.33 };
// How far each pass of his is off that, s.
export const TAKES_OFF = 0.35;
// (A shot off it: from so far out, ft, so soon after, tenths.)
export const TAKES_SHOT_OUT = 20;
export const TAKES_SHOT_SOON = 10;
// (All of them are on it by so long after it left; none till so long before.)
export const TAKES_DONE = 1.5;
export const TAKES_FROM = 1.3;

// How much of him is on it, 0 to 1, `since` s after it left (less than 0:
// before): `draw` his own for this pass, so many spreads off; `late` how late he
// reads the game, s.
export const takenIn = (
	since: number,
	who: keyof typeof TAKES,
	draw: number,
	late: number,
): number => {
	const middle = TAKES[who] + TAKES_OFF * draw + late;
	const k = Math.max(0, Math.min(1, (since - middle) / TAKES_OVER[who] + 0.5));
	return k * k * (3 - 2 * k);
};
