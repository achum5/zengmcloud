// SCREENS COME AS THE SHOT DOES. NBA teams kept the ball's side of the floor
// clear while they ran their stuff, and screened for the man with it as they
// went at the rim: 0.5 ball screens per 10 s with 9 s and more to go till the
// shot, 1.2 with 2 to 3 (21 SportVU games). Which screens a play has is drawn
// by what it looked like, not by when it ends, so ours came evenly all through
// it: someone stood within 10 ft of the ball 32% of the time with more than 6 s
// to go (NBA 23) and too few as he shot (28, NBA 38).
//
// How much likelier (log odds) a screen is, begun SCREEN_TILL.at tenths before
// the trip's shot, than the draw alone has it: set so that they come as often
// as the NBA's at every time till the end.
export const SCREEN_TILL = {
	at: [3, 8, 15, 25, 37, 52, 75, 110, 200],
	lg: [1.5, 1, 1.25, 0.9, 0.25, 0, -0.9, -0.75, 0],
};

export const screenTill = (left: number): number => {
	const { at, lg } = SCREEN_TILL;
	let k = 0;
	while (k < at.length - 2 && left >= at[k + 1]!) {
		k++;
	}
	const f = Math.min(1, Math.max(0, (left - at[k]!) / (at[k + 1]! - at[k]!)));
	return lg[k]! + (lg[k + 1]! - lg[k]!) * f;
};
