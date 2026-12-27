import type { BallSeg, Track } from "./director.ts";
import { spotAt } from "./possession/through.ts";

// A HIGHLIGHT REEL'S CLIPS, EACH ON ITS OWN. At the cut from one clip to the
// next (see the director's newClip) everyone is put where the next one picks
// up - not however he would have got there from the last. So what lays a
// man's runs on from what he did before them (a pass caught on the move, a
// pull-up gathered into, a closeout still coming: see possession/through.ts)
// never reaches back across one: it is worked a clip at a time - every man's
// runs, his acts and the ball from just after the cut that begins the clip
// (each man on the spot it put him on) to the next cut - and his runs put
// back. (The moment of the cut itself - each man put on his spot - is no
// clip's: nobody runs it.) Without clips, the whole game at once.
export const byClip = (
	tracks: Map<number, Track>,
	ball: BallSeg[],
	clips: readonly number[] | undefined,
	// (`since`: when the clip begins - each man there, stood, from then.)
	work: (tracks: Map<number, Track>, ball: BallSeg[], since: number) => void,
): void => {
	if (!clips || clips.length === 0) {
		work(tracks, ball, 0);
		return;
	}
	const cuts = [...clips].sort((a, b) => a - b);
	for (let i = 0; i <= cuts.length; i++) {
		// (From just after the cut - its one-moment move onto his spot - to
		// the next.)
		const lo = i === 0 ? -Infinity : cuts[i - 1]! + 1;
		const hi = i === cuts.length ? Infinity : cuts[i]!;
		if (hi <= lo) {
			continue;
		}
		const inClip = (t: number) => t >= lo && t < hi;
		const mine = new Map<number, Track>();
		for (const [pid, tr] of tracks) {
			mine.set(pid, {
				...tr,
				start: lo === -Infinity ? tr.start : spotAt(tr, lo),
				moves: tr.moves.filter((m) => inClip(m.t0)),
				acts: tr.acts.filter((a) => inClip(a.t0)),
			});
		}
		work(
			mine,
			ball.filter((s) => inClip(s.t0)),
			Math.max(0, lo),
		);
		for (const [pid, tr] of tracks) {
			const own = mine.get(pid)!;
			// (Set off in time for what is coming, however soon it is - and no
			// sooner than the clip begins: not run, from where this one puts
			// him, over the end of the last.)
			own.moves = own.moves.filter((m) => m.t1 > lo);
			for (const m of own.moves) {
				m.t0 = Math.max(m.t0, lo);
			}
			tr.moves = [...tr.moves.filter((m) => !inClip(m.t0)), ...own.moves].sort(
				(a, b) => a.t0 - b.t0,
			);
		}
	}
};
