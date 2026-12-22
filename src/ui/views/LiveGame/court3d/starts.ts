import { keepingAll } from "./beatGrid.ts";
import { withBaskets } from "./geometry.ts";
import type { KeptSteps, Track } from "./director.ts";
import {
	forgetTurns,
	keptStepsOf,
	stageStarts,
	stageStartsBy,
} from "./evaluate.ts";
import type { Staged } from "./parts.ts";
import { sameEverywhere } from "./sameMath.ts";
import { copyOf } from "./takeBack.ts";
import {
	legsIn,
	legsOn,
	movesOf,
	packStrides,
	type StrideCols,
} from "./runs.ts";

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
// Sent as numbers: each man's strides, a run at a time (see runs.ts's
// packStrides - a run begun afresh has none); his steps, as kept (see KeptSteps); and
// each piece of the ball's print.
export type Starts = {
	pids: number[];
	legs: StrideCols[];
	steps: (Float64Array | undefined)[];
	faces: Float64Array;
};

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
// done, for about `ms` - and, the last of it done, all of them.
export const startsBy = (
	part: Staged,
): ((ms: number) => Starts | undefined) => {
	const steps = strided(part);
	return (ms) => {
		const until = performance.now() + ms;
		do {
			const { value, done } = steps.next(until);
			if (done) {
				return value;
			}
		} while (performance.now() < until);
		return undefined;
	};
};
function* strided(part: Staged): Generator<undefined, Starts, number> {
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
	let until = yield;
	while (!asStaged(tl, () => by(until - performance.now()))) {
		until = yield;
	}
	return told(tl);
}
const asStaged = <T>(tl: Staged, f: () => T): T =>
	// (A part in the second half: worked out with the baskets switched, as
	// it was staged - see geometry.ts.)
	// (Everything worked out for its men by the beat kept while it is: see
	// beatGrid.ts.)
	withBaskets(tl.switchedFrom !== undefined, () =>
		sameEverywhere(() => keepingAll(f)),
	);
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

// As they go to the page: handed over, not copied (see stager.ts's
// forPage) - the worker is done with them.
export const startsForPage = (
	s: Starts,
): { value: Starts; transfer: ArrayBuffer[] } => {
	const buffers = new Set<ArrayBuffer>();
	for (const a of [
		...s.legs.flatMap((l) => [l.nums, l.up]),
		...s.steps,
		s.faces,
	]) {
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
			if (cols.n === a.n) {
				legsIn(cols, a);
			}
			return;
		}
		const moves = tr?.moves;
		if (!moves || moves.length !== a.n) {
			return;
		}
		// (Kept as they came, each run reading its own: see Move's legs.)
		moves.forEach((mv, k) => {
			legsOn(mv, a, k);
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
