// HOW THE FRAMES CAME, SAID IN THE 3D LOG - always, not only with the frame
// rate looked at (see gpu/meter.ts, which says far more, at a cost): a log
// sent for a picture that feels slow is no use without how slow it was. How
// many frames a second, how many late, the longest apart, how long the page
// worked on each - and how often the screen refreshes, as a frame's turn
// falls unevenly on some.
import { screenHz } from "./betweenFrames.ts";
import { logLine } from "./runLog.ts";

// Said after so long (ms of the picture up), then every EVERY_MS.
const SAID_AT = [5000, 15_000, 30_000];
const EVERY_MS = 60_000;
// (Further apart: out of sight, or stopped - no frame at all. Late: further
// apart than this much of a frame at the pace it is drawn.)
const BREAK_MS = 2000;
const LATE = 1.5;

export type FrameLine = {
	last: number;
	up: number;
	said: number;
	next: number;
	n: number;
	late: number;
	worst: number;
	// (Of them worked out ahead, and how long it took them all.)
	ahead: number;
	work: number;
	held: number;
};
export const makeFrameLine = (): FrameLine => ({
	last: -Infinity,
	up: 0,
	said: 0,
	next: 0,
	n: 0,
	late: 0,
	worst: 0,
	ahead: 0,
	work: 0,
	held: 0,
});

// A frame drawn at `now`, a frame `frameMs` at the pace it is drawn;
// `ahead`: what the page did for it before (worked out in so long, begun so
// long after it was asked for - ms).
export const frameTold = (
	f: FrameLine,
	now: number,
	ahead: { spent?: number; held: number } | undefined,
	frameMs: number,
	say: (text: string) => void = logLine,
) => {
	const gap = now - f.last;
	f.last = now;
	if (!(gap < BREAK_MS)) {
		return;
	}
	f.up += gap;
	f.n += 1;
	f.late += gap > frameMs * LATE ? 1 : 0;
	f.worst = Math.max(f.worst, gap);
	if (ahead?.spent !== undefined) {
		f.ahead += 1;
		f.work += ahead.spent;
		f.held += ahead.held;
	}
	if (f.up < (SAID_AT[f.next] ?? Infinity) && f.up - f.said < EVERY_MS) {
		return;
	}
	const ms = f.up - f.said;
	const hz = screenHz();
	say(
		`frames: ${Math.round((f.n * 1000) / ms)} a second over ${Math.round(ms / 1000)} s · ${Math.round((100 * f.late) / f.n)}% late · longest ${Math.round(f.worst)} ms${f.ahead > 0 ? ` · worked out in ${(f.work / f.ahead).toFixed(1)} ms, begun after ${(f.held / f.ahead).toFixed(1)}` : ""}${hz > 0 ? ` · screen ${hz} Hz` : ""}`,
	);
	f.next += 1;
	f.said = f.up;
	f.n = 0;
	f.late = 0;
	f.worst = 0;
	f.ahead = 0;
	f.work = 0;
	f.held = 0;
};
