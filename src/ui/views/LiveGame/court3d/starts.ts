import { keepingAll } from "./beatGrid.ts";
import { withBaskets } from "./geometry.ts";
import type { KeptSteps } from "./director.ts";
import {
	forgetTurns,
	keptStepsOf,
	STRIDES_PER_RUN,
	stageStarts,
} from "./evaluate.ts";
import type { Staged } from "./parts.ts";
import { sameEverywhere } from "./sameMath.ts";
import { legsIn } from "./runs.ts";

// EACH MAN'S STRIDES AND THE BALL'S PRINT AS EACH RUN AND PIECE BEGINS - AND
// A POSSESSION-SIM MAN'S EVERY STEP (see evaluate.ts's stageStarts): worked
// out once a part is staged, the same on every device - so however the game
// is shown, played straight through, cut to, or a clip of it, the legs, the
// feet and the ball are the very same.
//
// Working them out takes a third as long again as staging the part (as long
// again, the possession sim's steps), so it is not waited on: the part goes
// to the page as soon as it is staged, and these after it (see stager.ts's
// `later`). Till they are in, a part played from its start - the game
// watched from the tip - works each run out from the one before it, the very
// sums these are, and comes out the same; and from the run they are in on,
// every man goes from them. (A clip waits for them: see stageCourt.ts.)
//
// Sent as numbers: each man's strides, a run at a time (see Move's strides:
// NaN for none, a run begun afresh); his steps, as kept (see KeptSteps); and
// each piece of the ball's print.
export type Starts = {
	pids: number[];
	legs: Float64Array[];
	steps: (Float64Array | undefined)[];
	faces: Float64Array;
};
const PER_RUN = STRIDES_PER_RUN;

// In the worker, the part just staged and sent.
export const startsOf = (tl: Staged): Starts => {
	// (A part in the second half: worked out with the baskets switched, as
	// it was staged - see geometry.ts.)
	// (Everything worked out for its men by the beat kept while it is: see
	// beatGrid.ts.)
	withBaskets(tl.switchedFrom !== undefined, () =>
		sameEverywhere(() => keepingAll(() => stageStarts(tl))),
	);
	// (Not what those sums left kept on him - which way he glanced back at a
	// moment of it, say: the page works him out in its own - see withSpots.)
	forgetTurns(tl.tracks.values());
	const pids: number[] = [];
	const legs: Float64Array[] = [];
	const steps: (Float64Array | undefined)[] = [];
	const kept = tl.keptSteps?.[0];
	for (const [pid, tr] of tl.tracks) {
		const a = new Float64Array(tr.moves.length * PER_RUN).fill(Number.NaN);
		tr.moves.forEach((mv, k) => {
			if (mv.strides) {
				a.set(mv.strides, k * PER_RUN);
			}
		});
		pids.push(pid);
		legs.push(a);
		steps.push(kept?.get(pid)?.a);
	}
	const faces = new Float64Array(tl.ball.length).fill(Number.NaN);
	tl.ball.forEach((seg, j) => {
		faces[j] = seg.faces ?? Number.NaN;
	});
	return { pids, legs, steps, faces };
};

// As they go to the page: handed over, not copied (see stager.ts's
// forPage) - the worker is done with them.
export const startsForPage = (
	s: Starts,
): { value: Starts; transfer: ArrayBuffer[] } => {
	const buffers = new Set<ArrayBuffer>();
	for (const a of [...s.legs, ...s.steps, s.faces]) {
		if (a) {
			buffers.add(a.buffer as ArrayBuffer);
		}
	}
	return { value: s, transfer: [...buffers] };
};

// A part as it comes in, before it goes on the end of the game so far: room
// for its men's steps, once they are in - the game so far's own, too (see
// parts.ts's mergeCourt).
export const roomForStarts = (tl: Staged): KeptSteps =>
	(tl.keptSteps ??= [new Map()])[0]!;

// On the page, onto the part they were worked out for, as the worker sent it
// (the same runs and pieces, in the same order) - and so onto the game so
// far, which has the part's own.
export const withStarts = (tl: Staged, s: Starts): void => {
	const room = roomForStarts(tl);
	s.pids.forEach((pid, i) => {
		const steps = s.steps[i];
		if (steps) {
			room.set(pid, keptStepsOf(steps));
		}
		const tr = tl.tracks.get(pid);
		const a = s.legs[i]!;
		// (His runs packed, as the part came: see runs.ts.)
		const cols =
			tr?.runs?.pieces.length === 1 ? tr.runs.pieces[0]!.cols : undefined;
		if (cols) {
			if (cols.n * PER_RUN === a.length) {
				legsIn(cols, a);
			}
			return;
		}
		const moves = tr?.moves;
		if (!moves || moves.length * PER_RUN !== a.length) {
			return;
		}
		// (Kept as they came, each run reading its own: see Move's legs.)
		moves.forEach((mv, k) => {
			const o = k * PER_RUN;
			if (Number.isNaN(a[o]!)) {
				return;
			}
			mv.legs = a;
			mv.leg = o;
		});
	});
	if (s.faces.length === tl.ball.length) {
		tl.ball.forEach((seg, j) => {
			const f = s.faces[j]!;
			if (!Number.isNaN(f)) {
				seg.faces = f;
			}
		});
	}
};
