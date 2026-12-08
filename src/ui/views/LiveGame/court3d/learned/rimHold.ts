// CAUGHT AND FINISHED: the pass for a shot at the rim timed as NBA ones are
// (SportVU, 15 training games, 2015-16: shots from under 4 ft off a mate's
// pass, 184). Two kinds of it - caught on the move in close, the cut and
// the dump-off, up 0.4 to 0.8 s later; caught out on the floor, a drive
// after - and which, by how long the man with it has till the shot: from
// his catch 2 s before the shot, a third of them are let go within half a
// second of the catch; 5 s before, a tenth. The planner timed the pass off
// the man with it alone (how long he holds it, the flight): ours were let
// go 1.6 s after the catch (NBA 1.0), 2% of them inside 0.6 s (NBA 23%).
// Now 1.1 s and 22% (ten games). See engine.ts (samplePlan).

// [from the passer's catch to the release, the shooter's catch to the
// release] (tenths), one a shot.
// prettier-ignore
const NBA_HOLDS: number[] = [
	10, 2, 10, 5, 13, 6, 14, 4, 14, 4, 14, 8, 14, 9, 15, 5,
	16, 5, 16, 6, 17, 7, 17, 7, 17, 9, 18, 4, 18, 6, 18, 6,
	18, 14, 19, 4, 19, 5, 19, 5, 19, 6, 19, 9, 19, 10, 19, 12,
	20, 3, 20, 4, 20, 8, 21, 5, 22, 6, 22, 6, 22, 7, 22, 11,
	23, 4, 23, 4, 23, 6, 23, 9, 23, 15, 24, 5, 24, 7, 24, 7,
	24, 10, 24, 13, 25, 3, 25, 6, 25, 6, 25, 7, 26, 9, 27, 6,
	27, 7, 27, 8, 27, 10, 28, 4, 28, 6, 28, 15, 28, 17, 28, 21,
	29, 6, 29, 20, 30, 5, 30, 5, 30, 26, 31, 7, 31, 9, 32, 6,
	32, 7, 32, 7, 32, 12, 32, 22, 33, 7, 33, 14, 33, 16, 35, 15,
	35, 27, 36, 10, 37, 5, 37, 9, 37, 9, 37, 10, 37, 21, 38, 5,
	38, 8, 38, 20, 39, 5, 39, 16, 40, 23, 40, 26, 40, 34, 42, 7,
	42, 8, 42, 14, 43, 5, 43, 6, 43, 17, 45, 5, 46, 32, 46, 33,
	47, 6, 47, 8, 47, 37, 48, 6, 48, 18, 48, 35, 49, 29, 49, 30,
	50, 12, 50, 16, 50, 26, 50, 38, 51, 38, 52, 9, 52, 21, 53, 5,
	54, 7, 54, 21, 54, 26, 55, 6, 55, 45, 56, 31, 57, 30, 57, 45,
	57, 48, 58, 43, 59, 6, 59, 10, 60, 6, 61, 7, 61, 18, 61, 35,
	61, 40, 61, 52, 62, 10, 63, 6, 64, 8, 64, 8, 64, 56, 65, 18,
	65, 35, 66, 44, 67, 4, 67, 33, 68, 23, 70, 35, 70, 59, 72, 36,
	72, 39, 74, 16, 75, 5, 75, 24, 76, 4, 76, 6, 77, 17, 77, 39,
	79, 9, 79, 11, 80, 70, 81, 6, 82, 28, 83, 63, 87, 4, 88, 74,
	90, 82, 91, 23, 93, 79, 94, 37, 94, 73, 96, 10, 100, 17, 101, 69,
	102, 28, 103, 6, 104, 29, 105, 19, 108, 7, 109, 15, 111, 10, 118, 32,
	119, 24, 127, 14, 140, 131, 143, 48, 149, 36, 161, 92, 167, 10, 182, 157,
];
// (Both catches as the tracking first has the ball in his hands: the holder
// flag above (frames.py) takes 3 tenths running to call it his, 0.2 s after
// - ours then caught theirs 0.2 s late, 30% of them inside 0.6 s of the
// shot, NBA 18%.)
const TRUE_CATCH = 2;
// How much the NBA ones count, by how near their time left is to his (a
// spread of a fifth of it, half a second at the least), and how near their
// hold (tenths).
const BY_REM = 0.2;
const BY_REM_LEAST = 5;
const BY_HOLD = 1;
const FLOOR = 1e-4;
// (A hold's spread over the tenths adds up to one, as a hold let go at his
// soonest does.)
const NORM = 1 / (Math.sqrt(2 * Math.PI) * BY_HOLD);

// The log of how likely, with `rem` tenths left from the catch of the man
// with it, the shooter lets it go `hold` tenths after his own catch - for
// each hold from `h0` on (out[k]: hold h0 + k), the soonest he can.
export const holdLogs = (rem: number, h0: number, out: Float64Array) => {
	const sr = Math.max(BY_REM_LEAST, BY_REM * rem);
	out.fill(0);
	let sw = 0;
	for (let i = 0; i < NBA_HOLDS.length; i += 2) {
		const dr = (NBA_HOLDS[i]! + TRUE_CATCH - rem) / sr;
		if (dr * dr > 16) {
			continue;
		}
		const w = Math.exp(-0.5 * dr * dr);
		sw += w;
		// (Any let go as soon as he can be or sooner - off the floor already
		// when he catches it - is his soonest.)
		const h = NBA_HOLDS[i + 1]! + TRUE_CATCH;
		if (h <= h0) {
			out[0] = out[0]! + w;
			continue;
		}
		for (let k = 1; k < out.length; k++) {
			const dh = (h0 + k - h) / BY_HOLD;
			if (dh * dh < 16) {
				out[k] = out[k]! + w * NORM * Math.exp(-0.5 * dh * dh);
			}
		}
	}
	for (let k = 0; k < out.length; k++) {
		out[k] = Math.log(out[k]! / Math.max(sw, 1e-9) + FLOOR);
	}
};
