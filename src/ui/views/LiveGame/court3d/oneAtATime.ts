import { onWorkersUp } from "./held.ts";
import { coarseHere } from "./here.ts";
import { shortLately } from "./memory.ts";
import { logLine } from "./runLog.ts";

// ONE COURT AT A TIME ON A PHONE. A court on threads of its own (see
// courtHost.ts, far/screenHost.ts) is not gone the moment its picture is: its
// threads have the card to let go of first, and all they hold - their compiled
// code, the men, the building - goes with them only when they are put down. The
// next court begun meanwhile was a second whole one beside it: one play's
// picture closed and another's opened at once (a highlight after a highlight, a
// headline's play after a play), and an iPhone short of memory already let go
// of the page within a second of it (Alex's log WYQ597GQ, 2026-12-28).
//
// So the next is begun once the one before is gone: some hundredths of a second
// for its threads to say so, and a moment for the browser to have it all back -
// a longer one on a phone that was short of memory just before. (Only courts on
// their way out are waited for: several games up at once are nobody's to wait
// for. A computer waits for none.)
const SETTLES_MS = 150;
const SETTLES_SHORT_MS = 1200;
const SHORT_LATELY_MS = 5000;
// NOR ON TOP OF THE BUILDERS THAT BUILT IT. A worker put down is gone at once as
// far as the page can tell, but not what it held: with a game built whole before
// its 3D came up, its two builders put down and the picture begun 0.2 s later,
// the 250-300 MB they held was all still there for 0.7 s, the last of it for 1 s
// (WebKit at an iPhone's size on GitHub's machine, 2026-12-28) - the picture's
// own start, its heaviest moment, on top of it. An iPhone was short of memory
// from the first second of one, and its page gone 3 s in (log HEZYTXSM). (Only
// builders well into their work: at it this long, one holds 100 MB and more, a
// fresh one little. Not one started ahead of any game and hardly begun on this
// one: counted by how long it was up, till 2026-12-31, it kept the picture of a
// game skipped to waiting a second for next to nothing.)
const BUILDER_SETTLES_MS = 1000;
const FULL_BUILDER_MS = 10_000;
// (Told only when it is a wait to be seen.)
const TOLD_MS = 400;

let going = 0;
// (Till when the browser is given to have the last one back.)
let settledAt = 0;
let waiting: (() => void)[] = [];

// (Each builder, since when at work. At it since before this was here to see:
// taken for one well into it.)
const atWorkFrom = new WeakMap<object, number>();
onWorkersUp((went) => {
	if (went?.role !== "builder" || !went.atWork) {
		return;
	}
	const now = performance.now();
	if (went.up) {
		atWorkFrom.set(went.w, now);
	} else if (now - (atWorkFrom.get(went.w) ?? -Infinity) >= FULL_BUILDER_MS) {
		settledAt = Math.max(settledAt, now + BUILDER_SETTLES_MS);
	}
});

// A court's thread on its way out: `down` puts it down, once it says it has
// let go of all it can (`gone`), or after `mostMs` without a word from it.
export const goesOut = (down: () => void, mostMs: number): (() => void) => {
	going += 1;
	const wasShort = shortLately(SHORT_LATELY_MS);
	let done = false;
	const gone = () => {
		if (done) {
			return;
		}
		done = true;
		clearTimeout(late);
		try {
			down();
		} finally {
			going -= 1;
			settledAt = Math.max(
				settledAt,
				performance.now() + (wasShort ? SETTLES_SHORT_MS : SETTLES_MS),
			);
			if (going === 0) {
				const all = waiting;
				waiting = [];
				for (const fn of all) {
					fn();
				}
			}
		}
	};
	const late = setTimeout(gone, mostMs);
	return gone;
};

// Once none is on its way out, and what they held had back.
export const whenAlone = async (): Promise<void> => {
	if (!coarseHere()) {
		return;
	}
	const from = performance.now();
	while (going > 0 || performance.now() < settledAt) {
		await new Promise<void>((resolve) => {
			if (going > 0) {
				waiting.push(resolve);
			} else {
				setTimeout(resolve, settledAt - performance.now());
			}
		});
	}
	const waited = performance.now() - from;
	if (waited >= TOLD_MS) {
		logLine(
			`what was up before it let go of first: ${(waited / 1000).toFixed(1)} s`,
		);
	}
};
