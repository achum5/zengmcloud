// REAL MOVEMENT, READ BACK (see stage.ts): a man at any moment, by time
// alone, from his moves as they were staged.

import { J, type Move } from "./library.ts";
import { FPS } from "./match.ts";
import { offAt, onAt, playedAt, type Played, STEP } from "./player.ts";

export const KEY_MS = 1000 / (FPS / STEP);

// A stretch of a man's movement: from t0 (ms; key 0) - his own from `lo`
// to `hi` - its keys (see player.ts) and where his feet came down (see
// plant.ts).
export type MoveSeg = {
	t0: number;
	lo: number;
	hi: number;
	keys: Played;
	plants: Float32Array;
};
export type Moves = Map<number, MoveSeg[]>;

// The game so far's, and a part's from when it takes over (`c`: see parts.ts's
// mergeCourt).
export const joinedMoves = (
	a: Moves | undefined,
	b: Moves | undefined,
	c: number,
): Moves | undefined => {
	if (!a || !b) {
		return undefined;
	}
	const out: Moves = new Map();
	for (const pid of new Set([...a.keys(), ...b.keys()])) {
		const segs = [
			...(a.get(pid) ?? [])
				.filter((s) => s.lo < c)
				.map((s) => (s.hi > c ? { ...s, hi: c } : s)),
			...(b.get(pid) ?? [])
				.filter((s) => s.hi > c)
				.map((s) => (s.lo < c ? { ...s, lo: c } : s)),
		];
		if (segs.length > 0) {
			out.set(pid, segs);
		}
	}
	return out;
};

// HIM AT A MOMENT, as staged: his joints in his own frame (legs - see
// library.ts), how much of him is in them, and where his feet came down.
export type Moved = {
	j: Float32Array;
	w: number;
	seg: MoveSeg;
	lib: readonly Move[];
	// The frame (30 a second from the stretch's first key).
	k: number;
	// How far he is drawn from where the court has him (feet, radians -
	// see player.ts's HELD).
	off: { x: number; y: number; yaw: number };
	// With the ball: how much each hand of his, his right and his left, is on it
	// (0 to 1) - where the game has it, not that man (see mover/men.ts).
	hands?: readonly [number, number];
	// The ball in both his own hands, so much (0 to 1), not where `hands` have it:
	// it goes between them - or, so much, in the one of them.
	holds?: number;
	one?: { hand: "L" | "R"; w: number };
	// Just up off his dribble, or about to go down on it: how much the hand he dribbles
	// with has it alone still, under it as it was (0 to 1).
	under?: { hand: "L" | "R"; w: number };
	// A pass of his just gone: how much his hands (or the one he threw it with) still
	// go on through it (0 to 1).
	sent?: { hand?: "L" | "R"; w: number };
};
export const movedAt = (
	moves: Moves | undefined,
	library: readonly Move[] | undefined,
	pid: number,
	t: number,
): Moved | undefined => {
	const segs = moves?.get(pid);
	if (!segs || !library) {
		return undefined;
	}
	let seg: MoveSeg | undefined;
	for (const s of segs) {
		if (t >= s.lo && t < s.hi) {
			seg = s;
			break;
		}
	}
	if (!seg) {
		return undefined;
	}
	const kf = (t - seg.t0) / KEY_MS;
	const w = onAt(seg.keys, kf);
	if (w <= 0) {
		return undefined;
	}
	const j = new Float32Array(J * 3);
	if (!playedAt(library, seg.keys, kf, j)) {
		return undefined;
	}
	return { j, w, seg, lib: library, k: kf * STEP, off: offAt(seg.keys, kf) };
};
