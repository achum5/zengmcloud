// WHAT THE PICTURE ASKS OF A TIMELINE THAT ISN'T THE DIRECTOR'S WORK. Drawing a
// game takes the game as staged, never what staged it: director.ts, with the
// learned engine behind it, is 2 MB of script to load and hold - twice over
// on a phone, the page and the court's own thread. So whatever is drawn
// from a timeline has the director's types only, and what little it runs is
// here (see tools/lib/loadedAtOnce.test.ts).
import type { CourtTimeline } from "./director.ts";

// A picture's timeline with nothing in it but how long it runs (ms): the
// men in it and the cameras on them its own (a scene of the team's day -
// see teamDay/stageKit.ts - men on their own: see studio.ts).
export const stillTimeline = (end = 60_000): CourtTimeline => ({
	tracks: new Map(),
	ball: [],
	fx: [],
	beats: [],
	poss: [[0, 1]],
	cuts: [],
	shots: [],
	tension: [],
	fast: [],
	warmup: true,
	end,
});

// How long pulling the warm-up off takes.
export const STRIP_MS = 1400;

// How dark the picture is at t for a cut between clips of a highlight reel:
// a quick dip to black and back across each.
const CLIP_DIP = 170;
export const clipDipAt = (tl: CourtTimeline, t: number): number => {
	let dark = 0;
	for (const c of tl.clips ?? []) {
		const d = Math.abs(t - c);
		if (d < CLIP_DIP) {
			dark = Math.max(dark, 1 - d / CLIP_DIP);
		}
	}
	return dark;
};
