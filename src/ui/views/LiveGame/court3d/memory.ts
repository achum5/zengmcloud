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
// HOW IT IS TOLD, BY THE HEAP WATCHED. The page's own heap is big (the
// league's, the page's, the game's): its clear-ups through all of it come
// close together only once the page is past that line - the count says it
// (`count`, as calibrated on Ben's and Alex's iPhones). A worker's heap of
// its own is small - the court on a thread of its own (see courtThread.ts),
// a few dozen MB made over and over -, so it clears up through all of it
// several times a second well short of the line (Alex's iPhone, 12-14: 8 a
// second, the page's 0 to 1 in the same game; every head held all game).
// What the line does there is what it does everywhere - every clear-up is
// one through all of it, none of the quick kind (JSC's Heap past
// overCriticalMemoryThreshold) -, so there it is told by their share
// (`share`): a little thing let go of at once, every frame or so, is gone
// at the next clear-up of either kind.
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

// SHARE: as well as SHORT_FULLS, this much of all the clear-ups in that
// span through all of it; no longer short once under SHARE_EASED of them
// within EASED_SPAN_MS (or no more than EASED_MOST through all of it).
const SHARE_SHORT = 0.9;
const SHARE_EASED = 0.75;
// (A little thing let go of at once this often, ms: one alive at most
// clear-ups, as often as a phone clears up.)
const QUICK_EVERY_MS = 16;
type By = "count" | "share";
let by: By = "count";

const fulls: number[] = [];
// (Clear-ups of either kind, told by the little things: share only.)
const alls: number[] = [];
let lastAny = -Infinity;
// (All of them told, for the log: see Court3D's start.)
let fullsAll = 0;
export const fullsSeen = () => fullsAll;
// (... and in the last `ms`, no more than EASED_SPAN_MS.)
export const fullsLately = (ms: number) => countIn(performance.now(), ms);
let lastFull = -Infinity;
let short = false;
let shortSince = 0;
let eased: (() => void)[] = [];
// (Told each time the page becomes short: see detail.ts, a step down.)
const onShort: (() => void)[] = [];
export const onMemoryShort = (fn: () => void): (() => void) => {
	onShort.push(fn);
	return () => {
		const i = onShort.indexOf(fn);
		if (i >= 0) {
			onShort.splice(i, 1);
		}
	};
};

const becameShort = () => {
	for (const fn of onShort) {
		fn();
	}
};
const easedNow = () => {
	const go = eased;
	eased = [];
	for (const fn of go) {
		fn();
	}
};
// (Short on the other side of the wall - a court on a thread of its own and
// its page are one tab: see far/besides.ts. Short here with it.)
let shortThere = false;
// (When it was last short, as it stopped being so.)
let lastShort = -Infinity;
export const tellMemoryShort = (on: boolean) => {
	if (on === shortThere) {
		return;
	}
	shortThere = on;
	lastShort = performance.now();
	if (!short) {
		if (on) {
			becameShort();
		} else {
			easedNow();
		}
	}
};
export const memoryShortHere = () => short;

const countIn = (now: number, span: number) => {
	let n = 0;
	for (let i = fulls.length - 1; i >= 0 && now - fulls[i]! <= span; i--) {
		n += 1;
	}
	return n;
};
const allsIn = (now: number, span: number) => {
	let n = 0;
	for (let i = alls.length - 1; i >= 0 && now - alls[i]! <= span; i--) {
		n += 1;
	}
	return n;
};
// (Through all of it, as a share of all of them: 1 with none counted.)
const shareIn = (now: number, span: number, n: number) => {
	const all = allsIn(now, span);
	return all > 0 ? n / all : 1;
};
const judge = (now: number) => {
	while (fulls.length > 0 && now - fulls[0]! > EASED_SPAN_MS) {
		fulls.shift();
	}
	while (alls.length > 0 && now - alls[0]! > EASED_SPAN_MS) {
		alls.shift();
	}
	if (!short) {
		const n = countIn(now, SHORT_SPAN_MS);
		if (
			n >= SHORT_FULLS &&
			(by === "count" || shareIn(now, SHORT_SPAN_MS, n) >= SHARE_SHORT)
		) {
			short = true;
			shortSince = now;
			logLine(
				`memory short: the browser cleared through all of it ${n} times in ${SHORT_SPAN_MS / 1000} s${by === "share" ? ` (${Math.round(shareIn(now, SHORT_SPAN_MS, n) * 100)}% of its clear-ups)` : ""} - work that can wait held`,
			);
			if (!shortThere) {
				becameShort();
			}
		}
	} else if (
		countIn(now, EASED_SPAN_MS) <= EASED_MOST ||
		(by === "share" &&
			shareIn(now, EASED_SPAN_MS, countIn(now, EASED_SPAN_MS)) < SHARE_EASED)
	) {
		short = false;
		lastShort = now;
		logLine(
			`memory no longer short after ${((now - shortSince) / 1000).toFixed(1)} s`,
		);
		if (!shortThere) {
			easedNow();
		}
	}
};

const gone =
	typeof FinalizationRegistry === "undefined"
		? undefined
		: new FinalizationRegistry<number>((kind) => {
				const now = performance.now();
				if (now - lastAny > TOGETHER_MS) {
					alls.push(now);
				}
				lastAny = now;
				if (kind === QUICK) {
					return;
				}
				if (now - lastFull > TOGETHER_MS) {
					fullsAll += 1;
					fulls.push(now);
					judge(now);
				}
				lastFull = now;
			});
// (What a little thing let go of at once is registered as; one kept is 0.)
const QUICK = 1;
const kept: { at: number; it: object }[] = [];
let watchers = 0;
let timer: ReturnType<typeof setInterval> | undefined;
let quickTimer: ReturnType<typeof setInterval> | undefined;
const quick = () => {
	gone!.register({}, QUICK);
};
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
// what this gives back stops it. (`how`: as the heap it is in is told - see
// By, above.)
export const watchMemory = (how: By = "count"): (() => void) => {
	if (!gone) {
		return () => {};
	}
	watchers += 1;
	by = how;
	timer ??= setInterval(tick, EVERY_MS);
	if (how === "share") {
		quickTimer ??= setInterval(quick, QUICK_EVERY_MS);
	}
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
			clearInterval(quickTimer);
			quickTimer = undefined;
			by = "count";
			kept.length = 0;
			fulls.length = 0;
			alls.length = 0;
			// (Nobody watching: nothing held for it.)
			if (short) {
				lastShort = performance.now();
				short = false;
				if (!shortThere) {
					easedNow();
				}
			}
		}
	};
};

export const memoryShort = () => short || shortThere;
// Short of it now, or in the last `ms` - told also once nobody watches any more
// (one picture gone, the next not up yet).
export const shortLately = (ms: number) =>
	memoryShort() || performance.now() - lastShort < ms;

// `fn` now, or once the page is no longer short.
export const whenMemoryEases = (fn: () => void) => {
	if (memoryShort()) {
		eased.push(fn);
	} else {
		fn();
	}
};

// (For tests: clear-ups told as if at `at`.)
export const memoryTest = {
	full: (at: number) => {
		fulls.push(at);
		alls.push(at);
		judge(at);
	},
	// (A quick one, not through all of it.)
	quick: (at: number) => {
		alls.push(at);
		judge(at);
	},
	by: (how: By) => {
		by = how;
	},
	tick: (at: number) => {
		judge(at);
	},
	reset: () => {
		by = "count";
		alls.length = 0;
		fulls.length = 0;
		short = false;
		shortThere = false;
		eased = [];
	},
};
