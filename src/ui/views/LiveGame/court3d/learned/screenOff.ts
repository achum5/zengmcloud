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
// 23. And those are all of them. Of ours inside 18 ft nobody plans 3 or 4 in
// 100 trips, a mate by the rim as the ball comes in on him, as many as NBA men
// had in all: so next to none planned is left on there. The same at 19 ft:
// those that just happen come on top (inside 19 ft 13 per 100 trips, NBA 5).
// At 21 and 23 more than that says since mates come to him one at a time
// (oneNear.ts) and fewer just happen: in whole games 7.5 a minute he had it
// 20 to 24 ft out, NBA 9 and 12.
import { between } from "./screenUse.ts";

// (By where he will be as it is set, going in as he is: so many tenths on.)
export const SCREEN_OFF_SEE = 8;
const OUT_FT = [7, 16, 19, 21, 23, 25];
// (In 100 of those a second at each, over the 17 farther out.)
const RATE = [0.01, 0.015, 0.12, 0.7, 1, 1];
export const screenRate = (ft: number): number => {
	const [i, a] = between(OUT_FT, ft);
	return a > 0 ? RATE[i]! * (1 - a) + RATE[i + 1]! * a : RATE[i]!;
};
