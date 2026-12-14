// THE 3D GAME'S LOG ("Copy log", under the frame rate meter - see
// gpu/setting.ts): what each run of the 3D game did on this device, as text
// to paste - how long it took to come up (each part of the game staged, the
// pregame show, the first frame of the game), the frame rate every few
// seconds, the slow frames and what took them, the card's test (see
// gpu/bench.ts). The last few runs, kept in this browser.

const KEY = "court3dLog";
// (Runs kept; lines a run - its first ones kept, how it came up, the rest
// the latest; a line staged ahead of a run, how long before it still told.)
const RUNS = 8;
const LINES = 300;
const FIRST = 60;
const BEFORE_MS = 5 * 60_000;
const SAVE_MS = 5000;
// (A run's first so long, kept within QUICK_MS of each line - on its own,
// apart from the runs before it, so as not to write them all each time: a
// phone's browser closing the page as a game comes up loses what was not
// kept yet, and that is where the page went.)
const KEY_NOW = "court3dLogNow";
const QUICK_FOR_MS = 90_000;
const QUICK_MS = 1000;

type Run = { at: number; head: string; lines: string[] };
type Pending = { t: number; text: string };

let runs: Run[] | undefined;
// The run now: when it began (performance.now()).
let now: { run: Run; t0: number } | undefined;
// Told before any run began (a game staged ahead of its page - see
// prestage.ts).
let pending: Pending[] = [];
let saving: ReturnType<typeof setTimeout> | undefined;
let savingAt = Infinity;
// (The runs before the one now changed since they were last kept: all of
// them kept, not the one now alone.)
let allChanged = false;
// AWAY: the page out of sight (another app, another tab - the phone doesn't
// run it then): since when, and the spans it was, lately - so a frame that
// came long after the one before over one isn't told as slow (see
// gpu/meter.ts).
const AWAY_KEPT = 8;
let hiddenAt: number | undefined;
let aways: { t0: number; t1: number }[] = [];
let watching = false;
// The page out of sight or back (`t`, performance.now()): kept - and, where
// the page is this thread's own, told the log.
export const pageAway = (hidden: boolean, t = performance.now()) => {
	const said = !!now && !sink;
	if (hidden) {
		hiddenAt ??= t;
		if (said) {
			logLine("page out of sight");
		}
		return;
	}
	if (hiddenAt !== undefined) {
		aways.push({ t0: hiddenAt, t1: t });
		aways = aways.slice(-AWAY_KEPT);
		if (said) {
			logLine(`page back after ${((t - hiddenAt) / 1000).toFixed(1)} s`);
		}
		hiddenAt = undefined;
	}
};
const onSeen = () => {
	pageAway(document.visibilityState === "hidden");
};
const watch = () => {
	if (!watching && typeof document !== "undefined") {
		watching = true;
		document.addEventListener("visibilitychange", onSeen);
	}
};

// OFF THE PAGE (the court on a thread of its own - see courtThread.ts): each
// line handed to the page's log as it is told, with when (ms since 1970, the
// same on every thread) - none kept here, where nothing can be.
let sink: ((at: number, text: string) => void) | undefined;
export const logTo = (f: ((at: number, text: string) => void) | undefined) => {
	sink = f;
};

// THE LAST CUT (on to the next key play, into a replay, into the next
// part): so a slow frame soon after it says how soon (see meter.ts) - what
// a cut sets off on the page lands a second or two later.
let cutAt = -Infinity;
export const noteCut = (at: number) => {
	cutAt = at;
};
const CUT_SAID_MS = 5000;
export const sinceCut = (at: number): string | undefined =>
	at - cutAt <= CUT_SAID_MS
		? `${((at - cutAt) / 1000).toFixed(1)} s after a cut`
		: undefined;

// Whether the page was out of sight any time from t0 to t1
// (performance.now()).
export const awayIn = (t0: number, t1: number): boolean =>
	(hiddenAt !== undefined && hiddenAt <= t1) ||
	aways.some((a) => a.t0 <= t1 && a.t1 >= t0);

const isRun = (r: unknown): r is Run =>
	!!r &&
	typeof r === "object" &&
	typeof (r as Run).at === "number" &&
	typeof (r as Run).head === "string" &&
	Array.isArray((r as Run).lines);
const loaded = (): Run[] => {
	if (!runs) {
		runs = [];
		try {
			const v = JSON.parse(localStorage.getItem(KEY) ?? "[]") as unknown;
			if (Array.isArray(v)) {
				runs = v.filter(isRun);
			}
			// (The last run's latest, kept on its own: see KEY_NOW.)
			const last = JSON.parse(
				localStorage.getItem(KEY_NOW) ?? "null",
			) as unknown;
			if (isRun(last)) {
				const i = runs.findLastIndex((r) => r.at === last.at);
				if (i >= 0) {
					runs[i] = last;
				} else {
					runs.push(last);
					runs.splice(0, Math.max(0, runs.length - RUNS));
				}
			}
		} catch {
			// (Nothing kept, or nowhere to keep it.)
		}
	}
	return runs;
};

const keep = () => {
	if (saving !== undefined) {
		clearTimeout(saving);
		saving = undefined;
	}
	savingAt = Infinity;
	try {
		if (allChanged || !now) {
			localStorage.setItem(KEY, JSON.stringify(loaded()));
			localStorage.removeItem(KEY_NOW);
			allChanged = false;
		} else {
			localStorage.setItem(KEY_NOW, JSON.stringify(now.run));
		}
	} catch {
		// (Kept in this tab only.)
	}
};
const save = () => {
	const t = performance.now();
	const at = t + (now && t - now.t0 < QUICK_FOR_MS ? QUICK_MS : SAVE_MS);
	if (saving !== undefined) {
		if (savingAt <= at) {
			return;
		}
		clearTimeout(saving);
	}
	savingAt = at;
	saving = setTimeout(keep, at - t);
};

const secs = (ms: number) =>
	`${ms < 0 ? "-" : "+"}${(Math.abs(ms) / 1000).toFixed(1)}s`;

// A RUN BEGINS: the game, how it is to be shown.
export const logRun = (head: string) => {
	const all = loaded();
	const t0 = performance.now();
	const run: Run = {
		at: Date.now(),
		head,
		lines: pending
			.filter((p) => p.t > t0 - BEFORE_MS)
			.map((p) => `${secs(p.t - t0)} ${p.text}`),
	};
	pending = [];
	all.push(run);
	all.splice(0, Math.max(0, all.length - RUNS));
	now = { run, t0 };
	allChanged = true;
	watch();
	keep();
};

// Something that happened, now.
export const logLine = (text: string) => {
	const t = performance.now();
	if (sink) {
		sink(performance.timeOrigin + t, text);
		return;
	}
	lineAt(t, text);
};
// WHAT FAILED WHERE NOTHING ELSE SAYS SO (a head left plain, a fan's face
// left out): the first few of each kind, with why - the rest only counted.
const failsTold = new Map<string, number>();
export const logFailed = (what: string, error: unknown) => {
	const n = (failsTold.get(what) ?? 0) + 1;
	failsTold.set(what, n);
	if (n <= FAILS_TOLD) {
		logLine(`${what} failed (${n}): ${String(error)}`);
	}
};
const FAILS_TOLD = 3;
// Something that happened on another thread, then (ms since 1970: see
// logTo).
export const logLineAt = (at: number, text: string) => {
	lineAt(at - performance.timeOrigin, text);
};
const lineAt = (t: number, text: string) => {
	if (!now) {
		pending.push({ t, text });
		pending.splice(0, Math.max(0, pending.length - FIRST));
		return;
	}
	const { lines } = now.run;
	lines.push(`${secs(t - now.t0)} ${text}`);
	if (lines.length > LINES) {
		lines.splice(FIRST, lines.length - LINES);
	}
	save();
};

// Something that happened, now, kept at once rather than within SAVE_MS:
// the page is about to go (see freshReload.ts).
export const logLineNow = (text: string) => {
	logLine(text);
	if (!sink) {
		keep();
	}
};

// When the run now began (performance.now()), if one has.
export const runAt = (): number | undefined => now?.t0;

// ALL OF IT, to paste, in parts no longer than PART_CHARS each (a phone
// won't send much more in one message) - or in `count` parts as near the
// same length as whole lines let them be: the device atop each, then each
// run kept, the latest first - so the first part has the game just shown.
export const PART_CHARS = 24_000;
export const logParts = (count?: number): string[] => {
	const nav = navigator as Navigator & { deviceMemory?: number };
	const scr = typeof screen === "undefined" ? undefined : screen;
	const head = [
		`3D log · ${new Date().toISOString()}`,
		`build ${(window as { bbgmVersion?: string }).bbgmVersion ?? "?"}`,
		nav.userAgent,
		`screen ${scr ? `${scr.width}x${scr.height}` : "?"} @${window.devicePixelRatio}x · window ${window.innerWidth}x${window.innerHeight}`,
		`cores ${nav.hardwareConcurrency ?? "?"}${nav.deviceMemory ? ` · ${nav.deviceMemory} GB` : ""}`,
	];
	const blocks: string[][] = [];
	if (pending.length > 0) {
		const t = performance.now();
		blocks.push([
			"== (no run yet)",
			...pending.map((p) => `${secs(p.t - t)} ${p.text}`),
		]);
	}
	for (const r of [...loaded()].reverse()) {
		blocks.push([`== ${new Date(r.at).toISOString()} ${r.head}`, ...r.lines]);
	}
	return count === undefined
		? splitParts(head, blocks, PART_CHARS)
		: splitEven(head, blocks, count);
};
const withHead = (head: string[], parts: string[][]) =>
	parts.map((lines, i) =>
		[
			...head,
			...(parts.length > 1 ? [`part ${i + 1} of ${parts.length}`] : []),
			"",
			...lines,
		]
			.join("\n")
			.trimEnd(),
	);
// In `count` parts (1 at least), each about as long, cut at a line.
export const splitEven = (
	head: string[],
	blocks: string[][],
	count: number,
): string[] => {
	const n = Math.max(1, Math.floor(count));
	const lines = blocks.flatMap((b) => [...b, ""]);
	const total = lines.reduce((sum, l) => sum + l.length + 1, 0);
	const parts: string[][] = Array.from({ length: n }, () => []);
	let size = 0;
	let k = 0;
	for (const line of lines) {
		// (On to the next part once this one has its share - a line left
		// for each part still to come, if the lines run short.)
		if (k < n - 1 && parts[k]!.length > 0 && size >= (total * (k + 1)) / n) {
			k += 1;
		}
		parts[k]!.push(line);
		size += line.length + 1;
	}
	return withHead(head, parts);
};
// The head atop each part, the blocks after it in order, a blank line
// between; a block too long for a part of its own cut at a line.
export const splitParts = (
	head: string[],
	blocks: string[][],
	most: number,
): string[] => {
	const parts: string[][] = [];
	let part: string[] = [];
	let size = 0;
	const room = Math.max(1000, most - head.join("\n").length - 40);
	const flush = () => {
		if (part.length > 0) {
			parts.push(part);
		}
		part = [];
		size = 0;
	};
	for (const block of blocks) {
		const len = block.join("\n").length + 2;
		if (size > 0 && size + len > room) {
			flush();
		}
		for (const line of block) {
			if (size > 0 && size + line.length + 1 > room) {
				flush();
			}
			part.push(line);
			size += line.length + 1;
		}
		part.push("");
		size += 1;
	}
	flush();
	if (parts.length === 0) {
		parts.push([]);
	}
	return withHead(head, parts);
};

// Onto the clipboard - or, where the browser won't, picked out to copy by
// hand. Whether it went.
export const copyLog = async (part = 0, count?: number): Promise<boolean> => {
	const text = logParts(count)[part];
	if (text === undefined) {
		return false;
	}
	try {
		await navigator.clipboard.writeText(text);
		return true;
	} catch {
		const area = document.createElement("textarea");
		area.value = text;
		area.setAttribute("readonly", "");
		area.style.position = "fixed";
		area.style.top = "0";
		area.style.opacity = "0";
		document.body.append(area);
		area.select();
		let ok = false;
		try {
			ok = document.execCommand("copy");
		} catch {
			ok = false;
		}
		area.remove();
		return ok;
	}
};
