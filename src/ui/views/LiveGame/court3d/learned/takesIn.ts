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
// more the one for the man it goes to, and by then only that. His own man is
// about to get it: he is on his way before it leaves, as NBA ones are (they
// push off hard 24 times in 100 from .4 s before) - but for a jumper: he was off
// helping, one of the rest, or the shot would not be there. He was on the
// passer: he has no hurry. And who reads the game sooner is there sooner
// (reads.ts).
//
// (Beside four SportVU games of 2015-16, half court. 96 pieces of 8 games staged
// without it and with it (NBA): help pushing over 12 ft/s2 as the ball leaves 19
// -> 10% (9), the man on the passer 37 -> 27% (12), the man on whom it goes to 37
// -> 27% (19); setting off just before it leaves, beside their usual, 2.3 -> 1.1
// (1.0). Nobody in the way in 4.8 -> 5.1% (3.8), as near at catches and shots.
// The rest .2 s and the passer's .3 s after it left: somebody late on the whole,
// the way in open 5.7%.)

// The middle of it, s from the ball being let go: the man on whom it goes to,
// the man on the passer, the rest.
export const TAKES = { his: -0.25, passer: 0.1, rest: 0 };
// How far each pass of his is off that, s; and how long he is over it, s.
export const TAKES_OFF = 0.35;
export const TAKES_OVER = 1.1;

// How much of him is on it, 0 to 1, `since` s after it was let go (less than 0:
// before): `draw` his own for this pass, so many spreads off; `late` how late he
// reads the game, s.
export const takenIn = (
	since: number,
	who: keyof typeof TAKES,
	draw: number,
	late: number,
): number => {
	const middle = TAKES[who] + TAKES_OFF * draw + late;
	const k = Math.max(0, Math.min(1, (since - middle) / TAKES_OVER + 0.5));
	return k * k * (3 - 2 * k);
};
