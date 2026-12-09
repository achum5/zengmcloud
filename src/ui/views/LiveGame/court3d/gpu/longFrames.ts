// THE BROWSER'S OWN WORD ON ITS LONG FRAMES, into the log with each of the
// meter's lines (see meter.ts): Chrome tells of every frame of its that took
// 50 ms or more (its "long animation frames"), and of each script run in
// one - what ran it (a timer, a message from a worker, the frame itself...),
// where it is in the page's code, and how long it ran - and how long it
// spent on the page's look (style and layout) and drawing it. What is left
// of such a frame is the browser's own: clearing up the page's memory, or
// waiting on the card to hand the picture over. A frame kept late by
// something besides the 3D picture's own work (see meter.ts lateBy: "held",
// "other", "not the page") says what kept it here. Where the browser can't
// tell (Safari, Firefox), nothing is said.
//
// Its code is told by file and place (the character it starts at), as the
// page is served - built the same again from that build's commit, the file's
// map says what it is.

// (Chrome's, not yet in TypeScript's own.)
type LongScript = {
	invoker?: string;
	invokerType?: string;
	sourceURL?: string;
	sourceFunctionName?: string;
	sourceCharPosition?: number;
	duration: number;
};
type LongFrame = {
	startTime: number;
	duration: number;
	blockingDuration?: number;
	renderStart?: number;
	styleAndLayoutStart?: number;
	scripts?: LongScript[];
};

// Each frame's sums, kept since the last line.
type Told = {
	n: number;
	ms: number;
	blocking: number;
	scripts: number;
	look: number;
	drawing: number;
	by: Map<string, { ms: number; n: number; longest: number }>;
};
const fresh = (): Told => ({
	n: 0,
	ms: 0,
	blocking: 0,
	scripts: 0,
	look: 0,
	drawing: 0,
	by: new Map(),
});
let told = fresh();
let watching = false;

// (A script's name for the log: what ran it, its function, its file and
// place - the file without its path.)
const scriptName = (s: LongScript): string => {
	const file = (s.sourceURL ?? "").split("/").pop()?.split("?")[0] ?? "";
	const where =
		file !== ""
			? `${s.sourceFunctionName || "?"}@${file}:${s.sourceCharPosition ?? -1}`
			: s.sourceFunctionName || "";
	return `${s.invoker || s.invokerType || "?"}${where ? ` ${where}` : ""}`;
};

const take = (f: LongFrame) => {
	const end = f.startTime + f.duration;
	told.n += 1;
	told.ms += f.duration;
	told.blocking += f.blockingDuration ?? 0;
	// (Its look worked out and the page drawn: from when it began on them.)
	const render = f.renderStart ? Math.max(0, end - f.renderStart) : 0;
	const look = f.styleAndLayoutStart
		? Math.max(0, end - f.styleAndLayoutStart)
		: 0;
	told.look += look;
	told.drawing += Math.max(0, render - look);
	for (const s of f.scripts ?? []) {
		told.scripts += s.duration;
		const k = scriptName(s);
		const was = told.by.get(k) ?? { ms: 0, n: 0, longest: 0 };
		was.ms += s.duration;
		was.n += 1;
		was.longest = Math.max(was.longest, s.duration);
		told.by.set(k, was);
	}
};

// Begun once, with the first meter on a page (Chrome's only: elsewhere
// nothing).
export const watchLongFrames = () => {
	if (watching) {
		return;
	}
	watching = true;
	try {
		if (
			typeof PerformanceObserver === "undefined" ||
			!PerformanceObserver.supportedEntryTypes?.includes("long-animation-frame")
		) {
			return;
		}
		new PerformanceObserver((list) => {
			for (const e of list.getEntries()) {
				take(e as unknown as LongFrame);
			}
		}).observe({ type: "long-animation-frame", buffered: false });
	} catch {
		// (Not to be had: nothing said.)
	}
};

// (Scripts told by name: the longest in all, as many as this.)
const SCRIPTS_TOLD = 4;

// Since the last line (then counted from 0 again): " · long frames N, M ms
// (scripts S: the longest few; style and layout L; drawing D; the browser's
// own B)", or nothing if there were none.
export const longFramesText = (): string => {
	const t = told;
	told = fresh();
	if (t.n === 0) {
		return "";
	}
	const own = Math.max(0, t.ms - t.scripts - t.look - t.drawing);
	const most = [...t.by]
		.sort((a, b) => b[1].ms - a[1].ms)
		.slice(0, SCRIPTS_TOLD)
		.map(
			([k, x]) =>
				`${k} ${Math.round(x.ms)}${x.n > 1 ? ` (${x.n} times, longest ${Math.round(x.longest)})` : ""}`,
		);
	return ` · long frames ${t.n}, ${Math.round(t.ms)} ms, blocking ${Math.round(t.blocking)} (scripts ${Math.round(t.scripts)}${most.length > 0 ? `: ${most.join(", ")}` : ""}; style and layout ${Math.round(t.look)}; drawing ${Math.round(t.drawing)}; the browser's own ${Math.round(own)})`;
};
