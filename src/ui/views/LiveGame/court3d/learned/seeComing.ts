// HE SEES IT COMING. A mate off the ball made room for the man with it only once
// he was near him already, by where the two would be 0.4 s on (mateRoom.ts,
// oneNear.ts): by then it takes a sharp push, or he is caught there. Two mates
// were within 12 ft of the ball 4.8% of the time in whole games' half courts, NBA
// ones 3.5, half of it from the very moment of a catch; pushed off harder at the
// last, it went, and they jerked: pushes over 12 ft/s2 8.8 -> 11.7% (NBA 7.1).
//
// So each looks farther on: he, the man with the ball and the rest going on as
// they are, will he be by the ball as another of them is there - or by where it
// is to be caught next, as it is? The one with less to do there eases off from
// now: only so much more of a push at a time, the sooner seen the smaller. The
// screener on his way, one cutting by or off a screen, and the nearer of two
// have the floor.
//
// (1,500 half courts of 8 whole games played again, with more ball screens
// set: 4.8 -> 3.9%, pushes 8.8 -> 9.3. On the NBA's own 2,102 trips 4.0 -> 3.1,
// theirs 3.5.)

// (So far on, tenths; for a catch no farther than this before it.)
export const SEE_ON = 16;
export const SEE_CATCH = 22;
// (By the ball: nearer than this, ft. It is farther than the 12 counted, for
// all he can't know of where they will go.)
export const SEE_NEAR = 16;
// (At most this much farther off 0.4 s on than going as he is, ft; and no more
// than this past that.)
const SEE_PUSH = 1.2;
export const SEE_BAND = 1;
// (How hard he is kept to it.)
export const SEE_W = 2000;
// (Not with the ball this near the rim, ft: there they are by each other.)
export const SEE_RIM = 10;
// (Nor one it is to go to in less than this, tenths: he comes to it.)
export const SEE_NEXT = 30;
// (A screener is there with the ball, due so many tenths after.)
export const SEE_SCREEN = 6;

// How much farther off he should be `ahead` tenths on, ft: he will be `mine`
// off it `on` tenths on, another `his`, who has the floor of the two (`first`)
// or not. 0, no need.
export const seeRoom = (
	mine: number,
	his: number,
	first: boolean,
	on: number,
	ahead: number,
): number =>
	mine < SEE_NEAR && his < SEE_NEAR && (first || his < mine)
		? Math.min(SEE_PUSH, ((SEE_NEAR - mine) * ahead) / Math.max(ahead, on))
		: 0;
