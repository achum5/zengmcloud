import { pow } from "../sameMath.ts";

// THE PASS LEADS HIM. Where he catches it was set as the man before him got it,
// a second or three ahead, and there it stayed: whatever he had to go round or
// wait for on the way, he made up for in the last of it, still running as it
// came (7.7 ft/s, NBA 5.3) and pulled up hard with it in his hands (over 12
// ft/s/s in 37% of the first half second, NBA 23). An NBA passer throws it to
// where he is going: fastest 0.6 s before, he eases into it.
//
// So from LEAD_FROM on it comes to him: no farther from where he is easing on to
// than it was for NBA men with that long to go, by his pace and his own place
// among them. (77,532 looks at 11,076 catches, 81 SportVU games. How far off it
// was goes with the time to one power from 0.3 s to 1.3, at every pace.)

// (Tenths.)
export const LEAD_FROM = 11;
// (The rest of the way he is waited for, so many tenths at the most: before
// the ball is let go it comes to him only so far as leaves him this many times
// as far off as they were. All of it by the ball coming to him, a man on his
// way out to the arc had it short of there: caught 24 to 40 ft out 83 times in
// 100 trips, 93 before, NBA 97.)
export const LEAD_FIRST = 1.5;
export const LEAD_WAIT = 3;
// (Nearer the man with it than this, ft, he may be coming for it.)
export const LEAD_HAND = 9;
// (He eases on: this much of the ground his pace would take him, less this
// times the seconds.)
const EASE = 0.88;
const EASE_ON = 0.065;
export const easeOn = (T: number): number => T * (EASE - EASE_ON * T);

// (Off it, ft with 1 s to go: half of them within the first and the second a
// ft/s of pace, spread so (log), and none past the last.)
const OFF = 2.05;
const OFF_PACE = 0.16;
const OFF_SPREAD = 0.7;
const OFF_MOST = 10;
const OFF_ON = 1.55;
// (Most of ours are nearer than that as it is, which this leaves alone: his
// place is so much farther out that all of them together come out as NBA men.)
const OUT_BY = 0.35;

// How far off, ft, T s before it: z his place among them, a normal draw.
export const leadFar = (T: number, pace: number, z: number): number =>
	Math.min(
		OFF_MOST,
		(OFF + OFF_PACE * pace) * Math.exp(OFF_SPREAD * z + OUT_BY),
	) * pow(Math.max(0.1, T), OFF_ON);

// THE SHOOTER'S, no farther from where he shoots it than he has the time for,
// ft: `left` s from the catch to the shot. (A quarter to a tenth of NBA jump
// shooters were as far: shotCatch.ts.)
const SHOT_THREE = 4.3;
const SHOT_TWO = 7.5;
const SHOT_ON = 1.25;
export const leadShot = (left: number, three: boolean): number =>
	(three ? SHOT_THREE : SHOT_TWO) * pow(Math.max(0.5, left), SHOT_ON);
