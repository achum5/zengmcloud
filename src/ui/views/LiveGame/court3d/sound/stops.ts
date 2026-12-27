import { inboundCaught } from "../clock.ts";
import type { CourtTimeline } from "../director.ts";
import { clipTill } from "../withinShot.ts";

// PLAY STOPPED: from a whistle to the ball back in a man's hands off the
// throw-in, or off the shooter's at the line - whoever holds it in between.
// (evaluate.ts deadSpansOf is how long the men have to stand easy: only when
// the ball is in nobody's hands. A whistle and an official holding the ball
// out for the throw-in is a stoppage to everybody in the building.) What the
// crowd, the building's music and the broadcast's microphones all go by.
export type Stop = readonly [number, number];

const AT_LINE = new Set(["ft", "missFt"]);
// A free throw is let go about this long before the play-by-play has it
// decided (ms).
export const LINE_LET_GO = 700;

const stops = new WeakMap<CourtTimeline, Stop[]>();
export const stopsOf = (tl: CourtTimeline): Stop[] => {
	const known = stops.get(tl);
	if (known) {
		return known;
	}
	const over = tl.beats.find((b) => b.type === "gameOver")?.actionStart;
	const last = over ?? Infinity;
	// (A break is one from its whistle, and to the ball in after it.)
	const from: [number, number][] = [
		...tl.fx
			.filter((f) => f.kind === "whistle")
			.map((f): [number, number] => [f.t, f.t]),
		...(tl.huddles ?? []).map((h): [number, number] => [h.called, h.t1]),
	];
	const out: [number, number][] = [];
	from.sort((a, b) => a[0] - b[0]);
	for (const [a, b] of from) {
		if (a >= last) {
			break;
		}
		const was = out.at(-1);
		if (was && b < was[1]) {
			continue;
		}
		// (Nor into the next clip of a reel: the ball is live there.)
		let end = Math.min(
			last,
			clipTill(tl.clips, b),
			inboundCaught(tl.ball, b, Infinity) ?? tl.end,
		);
		// (At the line before it is thrown in: till the last of them is up.)
		let line: number | undefined;
		for (const l of tl.beats) {
			if (l.actionStart <= a || !AT_LINE.has(l.type)) {
				continue;
			}
			if (l.preStart >= end) {
				break;
			}
			line = l.actionStart - LINE_LET_GO;
		}
		if (line !== undefined) {
			end = Math.max(b, line);
		}
		if (was && a <= was[1]) {
			was[1] = Math.max(was[1], end);
		} else if (end > a) {
			out.push([a, end]);
		}
	}
	stops.set(tl, out);
	return out;
};

// The last one begun at or before t.
export const stopAt = (tl: CourtTimeline, t: number): Stop | undefined => {
	const list = stopsOf(tl);
	let lo = 0;
	let hi = list.length;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]![0] <= t) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	return list[lo - 1];
};
