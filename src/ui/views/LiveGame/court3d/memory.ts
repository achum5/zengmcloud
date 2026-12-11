import { logLine } from "./runLog.ts";

// THE DEVICE SHORT OF MEMORY, AS THE BROWSER SHOWS IT. A phone's browser
// lets a page have so much of the phone's memory and no more: past it, the
// page is let go of whole - a game on the screen gone to a page loaded
// again, its final score (Ben's iPhone 15, a game at its start, every game).
// The page is told nothing first. But Safari's JavaScriptCore clears up
// through ALL of the page's memory every time it clears any once the page
// holds most of what it may have (over 80% of it - JSC's Heap
// overCriticalMemoryThreshold): seven to ten times a second where it clears
// through all of it a few times a minute otherwise (Ben's log: "memory
// cleared 100 times (59 through all of it)" for the ten seconds before the
// page went). So a thing kept a few seconds and then let go of is collected
// only by a clear-up through all of it (see gpu/meter.ts, its count for the
// log), and how often those come says how near the page is to its end.
//
// What the game can do without for a while - the work that makes more of
// what it keeps (his head with depth, a game staged ahead for later) -
// waits while the page is short, and goes on once it is not; and a worker
// done with its work is put down straight away rather than kept for the
// next (see stager.ts). What the game cannot do without (the game on the
// screen, its next part) goes on.

// (One kept this often, each for this long: then let go of.)
const EVERY_MS = 100;
const KEPT_MS = 3000;
// (Told this near together: one clear-up.)
const TOGETHER_MS = 4;
// SHORT: this many clear-ups through all of it within SHORT_SPAN_MS - none
// of the device's ordinary clear-ups come so close together (a few a
// minute; Alex's phone's whole games, 0-3 every 10 s). No longer short once
// no more than EASED_MOST within EASED_SPAN_MS.
const SHORT_FULLS = 5;
const SHORT_SPAN_MS = 2000;
const EASED_MOST = 1;
const EASED_SPAN_MS = 4000;

const fulls: number[] = [];
// (All of them told, for the log: see Court3D's start.)
let fullsAll = 0;
export const fullsSeen = () => fullsAll;
let lastFull = -Infinity;
let short = false;
let shortSince = 0;
let eased: (() => void)[] = [];

const countIn = (now: number, span: number) => {
	let n = 0;
	for (let i = fulls.length - 1; i >= 0 && now - fulls[i]! <= span; i--) {
		n += 1;
	}
	return n;
};
const judge = (now: number) => {
	while (fulls.length > 0 && now - fulls[0]! > EASED_SPAN_MS) {
		fulls.shift();
	}
	if (!short) {
		const n = countIn(now, SHORT_SPAN_MS);
		if (n >= SHORT_FULLS) {
			short = true;
			shortSince = now;
			logLine(
				`memory short: the browser cleared through all of it ${n} times in ${SHORT_SPAN_MS / 1000} s - work that can wait held`,
			);
		}
	} else if (countIn(now, EASED_SPAN_MS) <= EASED_MOST) {
		short = false;
		logLine(
			`memory no longer short after ${((now - shortSince) / 1000).toFixed(1)} s`,
		);
		const go = eased;
		eased = [];
		for (const fn of go) {
			fn();
		}
	}
};

const gone =
	typeof FinalizationRegistry === "undefined"
		? undefined
		: new FinalizationRegistry<number>(() => {
				const now = performance.now();
				if (now - lastFull > TOGETHER_MS) {
					fullsAll += 1;
					fulls.push(now);
					judge(now);
				}
				lastFull = now;
			});
const kept: { at: number; it: object }[] = [];
let watchers = 0;
let timer: ReturnType<typeof setInterval> | undefined;
const tick = () => {
	const now = performance.now();
	const it = {};
	gone!.register(it, 0);
	kept.push({ at: now, it });
	while (kept.length > 0 && now - kept[0]!.at > KEPT_MS) {
		kept.shift();
	}
	// (Eased is judged on time passing too: with none at all, nothing told.)
	judge(now);
};

// Watched while what asks this wants it (a game's scene up: see Court3D) -
// what this gives back stops it.
export const watchMemory = (): (() => void) => {
	if (!gone) {
		return () => {};
	}
	watchers += 1;
	timer ??= setInterval(tick, EVERY_MS);
	let done = false;
	return () => {
		if (done) {
			return;
		}
		done = true;
		watchers -= 1;
		if (watchers === 0) {
			clearInterval(timer);
			timer = undefined;
			kept.length = 0;
			fulls.length = 0;
			// (Nobody watching: nothing held for it.)
			if (short) {
				short = false;
				const go = eased;
				eased = [];
				for (const fn of go) {
					fn();
				}
			}
		}
	};
};

export const memoryShort = () => short;

// `fn` now, or once the page is no longer short.
export const whenMemoryEases = (fn: () => void) => {
	if (short) {
		eased.push(fn);
	} else {
		fn();
	}
};

// (For tests: clear-ups told as if at `at`.)
export const memoryTest = {
	full: (at: number) => {
		fulls.push(at);
		judge(at);
	},
	tick: (at: number) => {
		judge(at);
	},
	reset: () => {
		fulls.length = 0;
		short = false;
		eased = [];
	},
};
