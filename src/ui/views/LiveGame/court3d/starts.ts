import { keepingAll } from "./beatGrid.ts";
import { withEndsOf } from "./geometry.ts";
import type { Track } from "./director.ts";
import { forgetTurns, stageStarts, stageStartsBy } from "./evaluate.ts";
import type { Staged } from "./parts.ts";
import { sameEverywhere } from "./sameMath.ts";
import { copyOf } from "./takeBack.ts";
import { movesOf, packStrides, type StrideCols } from "./runs.ts";
import type { Starts } from "./startsKept.ts";

// EACH MAN'S STRIDES AND THE BALL'S PRINT AS EACH RUN AND PIECE BEGINS - AND
// A POSSESSION-SIM MAN'S EVERY STEP (see evaluate.ts's stageStarts): worked
// out once a part is staged, the same on every device - so however the game
// is shown, played straight through, cut to, or a clip of it, the legs, the
// feet and the ball are the very same.
//
// Working them out takes a third as long again as staging the part (as long
// again, the possession sim's steps), so they come after it (see stager.ts's
// `later`), and it is put on the game with them (see stageCourt.ts STRIDES
// AHEAD): never worked out in the picture's own time.
//
// Sent as numbers: each man's strides, a run at a time (see runs.ts's
// packStrides - a run begun afresh has none); his steps, as kept (see KeptSteps); and
// each piece of the ball's print (see startsKept.ts).

// In the worker, the part just staged and sent.
export const startsOf = (tl: Staged): Starts => {
	asStaged(tl, () => stageStarts(tl));
	return told(tl);
};
// ON THE PAGE, A LITTLE AT A TIME. A phone builds a game whole before its
// picture comes up (see buildFirst.ts), and a quarter of that was every
// stride of it to the final horn - none of them wanted till its men are on
// the floor taking them. So those are left for the page: each part's worked
// out as the one before it is shown, a moment of every frame (see
// stageCourt.ts's STRIDES AHEAD) - from the part as it came, the very sums
// the worker does, so the very same strides. Said back: that much more of it
// done, for as long as `goOn` says to - and, the last of it done, all of
// them.
export const startsBy = (
	part: Staged,
): ((goOn: () => boolean) => Starts | undefined) => {
	const steps = strided(part);
	return (goOn) => {
		do {
			const { value, done } = steps.next(goOn);
			if (done) {
				return value;
			}
		} while (goOn());
		return undefined;
	};
};
function* strided(part: Staged): Generator<undefined, Starts, () => boolean> {
	// (Its men's runs laid out again, as they were staged, their strides to go
	// on them - and all of it its own: what the page works out for its picture
	// of them by the way, in its browser's own sums, is not to come into it.)
	const { tracks, keptSteps: _kept, ...rest } = part;
	const men = new Map<number, Track>();
	for (const [pid, tr] of tracks) {
		const { runs: _runs, moves: _moves, ...his } = tr;
		men.set(pid, { ...copyOf(his), moves: movesOf(tr) });
		yield;
	}
	const tl: Staged = { ...copyOf(rest), tracks: men };
	const by = stageStartsBy(tl);
	let goOn = yield;
	while (!asStaged(tl, () => by(goOn))) {
		goOn = yield;
	}
	return told(tl);
}
const asStaged = <T>(tl: Staged, f: () => T): T =>
	// (A part in the second half: worked out with the baskets switched, as
	// it was staged - see geometry.ts.)
	// (Everything worked out for its men by the beat kept while it is: see
	// beatGrid.ts.)
	withEndsOf(tl, () => sameEverywhere(() => keepingAll(f)));
const told = (tl: Staged): Starts => {
	// (Not what those sums left kept on him - which way he glanced back at a
	// moment of it, say: the page works him out in its own - see withSpots.)
	forgetTurns(tl.tracks.values());
	const pids: number[] = [];
	const legs: StrideCols[] = [];
	const steps: (Float64Array | undefined)[] = [];
	const kept = tl.keptSteps?.[0];
	for (const [pid, tr] of tl.tracks) {
		pids.push(pid);
		legs.push(packStrides(tr.moves));
		steps.push(kept?.get(pid)?.a);
	}
	const faces = new Float64Array(tl.ball.length).fill(Number.NaN);
	tl.ball.forEach((seg, j) => {
		faces[j] = seg.faces ?? Number.NaN;
	});
	return { pids, legs, steps, faces };
};
