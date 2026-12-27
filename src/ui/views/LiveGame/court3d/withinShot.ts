import type { Pt } from "./geometry.ts";
import type { Spans, WantTo } from "./stepper.ts";

// THE PICTURE'S CUTS ARE WALLS. At one (see CourtTimeline's cuts) everyone
// may be somewhere else a moment later - a highlight reel's next clip - and
// nobody ran there. So a man stepped along sees no further than the cut that
// ends the shot he is in: how fast he is going, where he is off to, what he
// is easing up for all come from this side of it, and just after it he is
// where the next shot has him. (Taken across one, his pace was the length of
// the floor in a step, and he was flung off at it.)
//
// The moment itself (PUT_MS): the play has everyone where they were as it
// begins and where they are going to be as it ends.
export const PUT_MS = 1;

// Since when he has been in the shot he is in at t - everyone where it has
// him - of the picture's `cuts`, in order. How he comes into anything (where
// he was a moment before, how fast that has him going) reads back no further.
export const shotSince = (cuts: readonly number[], t: number): number => {
	let lo = 0;
	let hi = cuts.length;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (cuts[mid]! <= t) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	return lo === 0 ? -Infinity : Math.min(t, cuts[lo - 1]! + PUT_MS);
};

export type WithinShot = {
	// Stepping him at t now.
	from: (t: number) => void;
	// Where the play wants him - past the end of the shot, where it has him
	// as it ends.
	want: WantTo;
	// When the next of these begins, from t on - in this shot.
	next: (of: Spans, t: number) => number;
};
export const withinShot = (want: WantTo, cut: Spans): WithinShot => {
	let ends = Infinity;
	return {
		from: (t) => {
			ends = cut.next(t);
		},
		want: (t: number, out: Pt) => want(t > ends ? ends : t, out),
		next: (of, t) => {
			const at = of.next(t);
			return at > ends ? Infinity : at;
		},
	};
};
