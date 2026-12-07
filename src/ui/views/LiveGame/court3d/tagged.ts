import type { BallSeg, CourtTimeline } from "./director.ts";
import { COURT_H, endX, RIM_Z } from "./geometry.ts";

// WHOSE NAME IS UNDER HIM (see scene.ts's overlays): whoever has the ball -
// and, once it is out of his hands and up at the rim, the man who put it up.
// A shot's (a jumper, a layup, a free throw) till it gets there: off the
// iron, or in - or till it is blocked. A dunk's - made or not - till somebody has the ball again
// (the other team taking it out, whoever comes down with the miss). Read
// off what the timeline already holds: the play is as it was.

// A throw up at the rim, not a pass: where it goes is this close to either
// rim across the floor (feet) - a bank off the glass, a floater over it -
// and at least this high.
const TAG_RIM_NEAR = 6;
const TAG_RIM_HIGH = RIM_Z - 2.5;
// The rim reached: off the iron, or through it, this soon after the throw
// gets there at the latest (ms) - else, an airball, as it gets there.
const TAG_RIM_LATE = 1500;
// A shot blocked: thrown to the hand that blocks it, the block then (ms).
const TAG_BLOCK_NEAR = 30;
// A dunk's name kept no longer than this after it (ms), whatever - nobody
// after the ball at the end of a period, say: it is back in somebody's
// hands well before, most often in under a second.
const TAG_DUNK_MS = 6000;
// How far back the ball's pieces are looked through for the throw (off the
// rim, down through the net, bounces, a man's pickup...).
const TAG_WALK = 12;

type Named = { pid: number; until: number };

// What a throw out of a man's hands keeps his name up for, once worked out.
// (null: not at all - a pass, a throw to the official.)
const namedMemo = new WeakMap<BallSeg, Named | null>();

const lastAtOrBefore = (list: readonly number[], t: number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]! <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};

const segIndexAt = (list: readonly { t0: number }[], t: number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]!.t0 <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};

// The first of the game's effects from t on.
const firstFxFrom = (tl: CourtTimeline, t: number): number => {
	let lo = 0;
	let hi = tl.fx.length;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (tl.fx[mid]!.t < t) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	return lo;
};

const throwNamed = (
	tl: CourtTimeline,
	seg: Extract<BallSeg, { kind: "fly" }>,
	pid: number,
): Named | null => {
	const to = seg.to;
	const from = firstFxFrom(tl, seg.t0);
	if ("pid" in to) {
		// Into a man's hands: a pass - or a shot, blocked as it gets to him.
		for (
			let k = from;
			k < tl.fx.length && tl.fx[k]!.t <= seg.t1 + TAG_BLOCK_NEAR;
			k++
		) {
			const f = tl.fx[k]!;
			if (
				f.kind === "block" &&
				f.pid === to.pid &&
				Math.abs(f.t - seg.t1) <= TAG_BLOCK_NEAR
			) {
				return { pid, until: seg.t1 };
			}
		}
		return null;
	}
	const up =
		to.z >= TAG_RIM_HIGH &&
		Math.min(
			Math.hypot(to.x - endX(0), to.y - COURT_H / 2),
			Math.hypot(to.x - endX(1), to.y - COURT_H / 2),
		) < TAG_RIM_NEAR;
	if (!up) {
		return null;
	}
	// A dunk: his hands on the rim through it - or, made, the slam.
	let dunk =
		tl.tracks
			.get(pid)
			?.acts.some(
				(a) =>
					a.rim !== undefined && a.t0 <= seg.t0 + 20 && a.t1 >= seg.t0 - 100,
			) ?? false;
	for (
		let k = from;
		!dunk && k < tl.fx.length && tl.fx[k]!.t <= seg.t1 + 100;
		k++
	) {
		dunk = tl.fx[k]!.kind === "dunk";
	}
	if (dunk) {
		return { pid, until: seg.t0 + TAG_DUNK_MS };
	}
	let until = seg.t1;
	for (
		let k = from;
		k < tl.fx.length && tl.fx[k]!.t <= seg.t1 + TAG_RIM_LATE;
		k++
	) {
		const f = tl.fx[k]!;
		if (f.kind === "clank" || f.kind === "swish") {
			until = f.t;
			break;
		}
	}
	return { pid, until };
};

// Whose name goes under him at t: `holder`, whoever has the ball - or, with
// nobody holding it, the man who just shot or dunked it (see above).
export const namedAt = (
	tl: CourtTimeline,
	t: number,
	holder: number | undefined,
): number | undefined => {
	if (holder !== undefined) {
		return holder;
	}
	const i = segIndexAt(tl.ball, t);
	for (let k = i; k >= 0 && k > i - TAG_WALK; k--) {
		const seg = tl.ball[k]!;
		if (seg.kind === "hold") {
			return undefined;
		}
		if (seg.kind !== "fly" || !("pid" in seg.from)) {
			continue;
		}
		// (The picture cut since: somewhere else in the game.)
		const c = lastAtOrBefore(tl.cuts, t);
		if (c >= 0 && tl.cuts[c]! > seg.t0) {
			return undefined;
		}
		let named = namedMemo.get(seg);
		if (named === undefined) {
			named = throwNamed(tl, seg, seg.from.pid);
			namedMemo.set(seg, named);
		}
		return named && t < named.until ? named.pid : undefined;
	}
	return undefined;
};
