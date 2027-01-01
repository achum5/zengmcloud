import type { KeptSteps } from "./director.ts";
import { keptStepsOf } from "./keptSteps.ts";
import type { Staged } from "./parts.ts";
import { legsIn, legsOn, type StrideCols } from "./runs.ts";

// A PART'S STRIDES, WORKED OUT (see starts.ts): how they are sent, and put on
// it where it is kept. Of a file of its own, with nothing of what works them
// out: the page has them from a builder, and hands them on to the court's own
// thread.
export type Starts = {
	pids: number[];
	legs: StrideCols[];
	steps: (Float64Array | undefined)[];
	faces: Float64Array;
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
