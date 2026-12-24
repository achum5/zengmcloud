// THE SCREEN CALLED OFF. A ball screen planned as the man with it caught it
// was set wherever he had got to by then: one in four of ours inside 18 ft of
// the rim (NBA 4 in 100), the man with it on his way in, the screener with
// nowhere to roll to. An NBA screener on his way to a man who goes without
// him clears out. How likely one is to be set for a man with the ball in the
// next second is level from 24 to 31 ft out, and falls off nearer: half that
// at 21, a seventh at 16. So one planned stays on as he goes in as often as that
// says, its own draw settling where it is let go.
//
// 48 SportVU games of 2015-16, every tenth a man had it, no screen for him in
// the second before: 0.14 of the most at 16 ft, 0.29 at 19, 0.5 at 21, 0.79 at
// 23.
//
// Those are for a man with no screen coming. With one on its way he gets it
// farther in: one in 20 of NBA men's was set inside 18 ft, one in
// seven from 18 to 22. Called off by the plain odds, by where he would be
// 0.8 s on, ours lost 45 of 130 a hundred trips, half with the screener beside
// him by then - 60 set in 100 trips, NBA 70, and most of the men who stood round
// the ball with nothing to do. So more of them stay on, and by where he will be
// 0.4 s on; and he waits on it as NBA men did (awaitScreen.ts): 70.
import { between } from "./screenUse.ts";

// (By where he will be as it is set, going in as he is: so many tenths on.)
export const SCREEN_OFF_SEE = 4;
const OUT_FT = [7, 16, 19, 21, 23, 25];
// (In 100 of those a second at each, over the 17 farther out.)
const RATE = [0.01, 0.1, 0.6, 1, 1, 1];
export const screenRate = (ft: number): number => {
	const [i, a] = between(OUT_FT, ft);
	return a > 0 ? RATE[i]! * (1 - a) + RATE[i + 1]! * a : RATE[i]!;
};
