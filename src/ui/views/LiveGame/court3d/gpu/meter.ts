// THE FRAME RATE OVER THE PICTURE (see setting.ts) - and, into the log
// (see runLog.ts) every so often: over the last couple of seconds, frames a
// second, how many came late (and what kept each), the time the page's own
// thread spent on each (the mean, and the slowest twentieth) and on each
// part of it (the game worked out - where everybody is, the camera, the
// clocks - then the men's poses and the drawing, or today's drawing), the
// time between frames off the page's own (the card, the browser), how long
// the card itself took over a frame now and then, the slowest frame and the
// part of it that took longest, how much was asked of the card a frame (see
// glCount.ts), the men made ready a frame, the picture's size (and the
// page's sheet's - see floor.ts PageSheet), where the browser tells the
// page's memory, a check of the page's own speed (see speedCheck), and how
// often the browser cleared up after the page (see watchClears).
// (Paused, the picture is drawn slower on purpose - see pace.ts: those
// frames left out of all of it, the time paused told on its own.)

import { awayIn, logLine, sinceCut } from "../runLog.ts";
import { renderTaken } from "../renderTime.ts";
import { longFramesText, watchLongFrames } from "./longFrames.ts";
import type { GlCount } from "./glCount.ts";
import { runsKept } from "../runs.ts";

const SPAN_MS = 2000;
const EVERY_MS = 500;
// (Into the log - see runLog.ts: what the meter says, every so often; and
// the frames that came this long after the one before, a line a second at
// most - how many, and what took the slowest.)
const LOG_EVERY_MS = 10_000;
const SLOW_MS = 100;
const SLOW_EVERY_MS = 1000;
// (The frame before a slow one told with it if the page's work on it was
// this long, ms.)
const PRIOR_MS = 8;
// (A slow frame's line held at least this long after it, ms: the browser
// tells of a clear-up a little after it - see watchClears - and one in the
// wait for the frame, told only once the frame is in, is still its.)
const CLEARS_TOLD_MS = 250;

export type Parts = Record<string, number>;
export type Meter = {
	at: number[];
	work: number[];
	parts: Parts[];
	// (Calls to the card, draws and faces, each frame - with `at`.)
	calls: number[];
	draws: number[];
	faces: number[];
	// (And the men made ready each frame, of those in sight - see scene.ts
	// readied: on a phone the most of the page's own work.)
	made: number[];
	seen: number[];
	// The card's time on a whole frame each time it was looked at since the
	// log's last line (see GpuScene whole), and when the last was.
	wholes: number[];
	wholeAt: number;
	shownAt: number;
	loggedAt: number;
	// (The slowest since the last line: from and to when.)
	slow: {
		n: number;
		gap: number;
		text: string;
		at: number;
		from: number;
		to: number;
	};
	// Since the log's last line: frames, and what the picture was on in
	// each (see Court3D's shotName) - and how long it was paused (ms).
	since: {
		from: number;
		n: number;
		shots: Map<string, number>;
		paused: number;
	};
	// The last frame drawn, paused or not.
	lastAt: number;
	// What was sent the card once in the frame before (see glCount.ts): a
	// slow frame's wait can be the card's over it.
	sent: { px: number; mips: number; progs: number };
	// (And the scoreboard's screens painted again in it, and the shot
	// clocks - see scene.ts.)
	boardSent: number;
	clocksSent: number;
	// Since the log's last line, each frame as it came (see lateText).
	lates: Lates;
	// (And the card's own speed, checked: see cardSpeed.ts.)
	speeds: number[];
	// (Let go of at once each frame: gone by the next if the browser
	// cleared up between them.)
	clearRef?: WeakRef<object>;
};
// THE LATE FRAMES THE PAGE DIDN'T KEEP (see lateBy): what came just before
// each - pictures sent the card (a picture of its own: not the men's
// numbers or the page's sheet, sent every frame), the scoreboard painted
// again, the browser clearing up, the page's own time short of a frame's -
// beside how often that came before a frame on time; and how late (a frame
// missed on an iPhone's screen of 120 comes 25 ms after the last, or 33).
type Lates = {
	frames: number;
	free: number;
	freeSent: number;
	freeBoard: number;
	freeClocks: number;
	freeCleared: number;
	freePage: number[];
	freeHalf: number;
	// (Every late one, the page's or not: what kept it, and how many frames
	// the screen went without for it - see lostText.)
	// (`known`: told, not worked out.)
	lost: {
		by: string;
		known: boolean;
		n: number;
		from: number;
		to: number;
	}[];
	on: number;
	onSent: number;
	onBoard: number;
	onClocks: number;
	onCleared: number;
	onPage: number[];
	// (The page's thread free after each frame's work and before the next:
	// the time the browser clears up in when it can - see idleText.)
	idle: number[];
};
const noLates = (): Lates => ({
	frames: 0,
	free: 0,
	freeSent: 0,
	freeBoard: 0,
	freeClocks: 0,
	freeCleared: 0,
	freePage: [],
	freeHalf: 0,
	lost: [],
	on: 0,
	onSent: 0,
	onBoard: 0,
	onClocks: 0,
	onCleared: 0,
	onPage: [],
	idle: [],
});
const median = (xs: number[]) =>
	xs.length === 0 ? 0 : [...xs].sort((a, b) => a - b)[xs.length >> 1]!;
const lateText = (l: Lates): string | undefined => {
	if (l.free === 0) {
		return undefined;
	}
	const share = (k: number) => `${Math.round((k / Math.max(1, l.on)) * 100)}%`;
	return `late, not the page: ${l.free} of ${l.frames} (after pictures sent ${l.freeSent}, on time ${share(l.onSent)}; after the scoreboard painted ${l.freeBoard}, on time ${share(l.onBoard)}; after the shot clocks painted ${l.freeClocks}, on time ${share(l.onClocks)}; after memory cleared ${l.freeCleared}, on time ${share(l.onCleared)}; page ${median(l.freePage).toFixed(1)} ms, on time ${median(l.onPage).toFixed(1)}; 25 ms apart ${l.freeHalf})`;
};
// (Lost from this much of a frame's time on: an iPhone's screen of 120 puts
// a late one up half a frame late, 25 ms after the last to the ms.)
const LOST = 1.25;
// WHAT KEPT A FRAME: the page's own thread busy more than a frame's time
// between the one before and it - by the most of it: the frame before's work,
// the wait before this one was worked out, the working out, what else came
// after - or not the page: the card, the browser. (The frame before waited
// for the card to time it - see GpuScene whole: its own doing.)
const keptBy = (
	before: number,
	parts: Parts,
	timedBefore: number,
	due: number,
): string => {
	if (timedBefore > 0) {
		return "timing the card";
	}
	const kept: [string, number][] = [
		["work", before],
		["held", parts.held ?? 0],
		["ahead", parts.ahead ?? 0],
		["other", parts.other ?? 0],
	];
	const page = kept.reduce((a, [, ms]) => a + ms, 0);
	return page > due ? kept.sort((a, b) => b[1] - a[1])[0]![0] : "not the page";
};
// THE FRAMES LOST SINCE THE LOG'S LAST LINE, by what kept them, the most
// first: the whole of the time, not only its last couple of seconds. (One with
// a clear-up through all of the page's memory in it is that clear-up's: told a
// little after - see watchClears.)
const lostText = (l: Lates): string | undefined => {
	const by = new Map<string, number>();
	for (const x of l.lost) {
		const why =
			!x.known &&
			fullsAt.some((at) => at >= x.from && at <= x.to + CLEARS_TOLD_MS)
				? "memory cleared through"
				: x.by;
		by.set(why, (by.get(why) ?? 0) + x.n);
	}
	if (by.size === 0) {
		return undefined;
	}
	const all = [...by].sort((a, b) => b[1] - a[1]);
	return `frames lost ${Math.round(all.reduce((a, [, n]) => a + n, 0))} (${all.map(([k, n]) => `${k} ${n < 10 ? Math.round(n * 2) / 2 : Math.round(n)}`).join(", ")})`;
};
// THE PAGE'S THREAD FREE BETWEEN FRAMES: a frame's time less the page's
// own on it - the frame's work, the wait for the next to be worked out
// ahead, the working out, the browser's own after it (see Court3D's frame
// loop), the page drawn. Safari clears up the page's memory in that time
// when it fits (its "opportunistic" clear-ups - WebKit's VM.cpp
// performOpportunisticallyScheduledTasks); when it no longer does, it clears
// up while the page works instead, and through all of it (see watchClears).
// The middle of them, and how many under IDLE_SHORT_MS.
const IDLE_SHORT_MS = 4;
const idleText = (l: Lates): string | undefined => {
	if (l.idle.length < 10) {
		return undefined;
	}
	const short = l.idle.filter((ms) => ms < IDLE_SHORT_MS).length;
	return `the page free between frames ${median(l.idle).toFixed(1)} ms (under ${IDLE_SHORT_MS} ms ${Math.round((short / l.idle.length) * 100)}%)`;
};
export const makeMeter = (): Meter => {
	// (The browser's word on its long frames from here on - see
	// longFrames.ts: a game before's let go of.)
	watchLongFrames();
	longFramesText();
	return makeMeterHere();
};
const makeMeterHere = (): Meter => ({
	at: [],
	work: [],
	parts: [],
	calls: [],
	draws: [],
	faces: [],
	made: [],
	seen: [],
	wholes: [],
	wholeAt: -Infinity,
	shownAt: 0,
	loggedAt: 0,
	slow: { n: 0, gap: 0, text: "", at: 0, from: 0, to: 0 },
	since: { from: -1, n: 0, shots: new Map(), paused: 0 },
	lastAt: -1,
	sent: { px: 0, mips: 0, progs: 0 },
	boardSent: 0,
	clocksSent: 0,
	lates: noLates(),
	speeds: [],
});
// The frames since the log's last line, a second, and what share of them
// each shot took (a shot under a tenth of them left unsaid).
const sinceText = (m: Meter, now: number): string | undefined => {
	const { since } = m;
	const secs = (now - since.from) / 1000;
	// (The frames played: paused, none counted.)
	const played = secs - since.paused / 1000;
	if (since.from < 0 || played < 1 || awayIn(since.from, now)) {
		return undefined;
	}
	const shots = [...since.shots]
		.filter(([, k]) => k >= since.n / 10)
		.sort((a, b) => b[1] - a[1])
		.map(([name, k]) => `${name} ${Math.round((k / since.n) * 100)}%`);
	const paused =
		since.paused >= 500 ? `, paused ${(since.paused / 1000).toFixed(0)} s` : "";
	return `${Math.round(secs)} s: ${Math.round(since.n / played)} fps${shots.length > 0 ? ` (${shots.join(", ")}${paused})` : paused ? ` (${paused.slice(2)})` : ""}`;
};
const slowOut = (m: Meter, now: number) => {
	const { slow } = m;
	if (
		slow.n > 0 &&
		now - slow.at >= SLOW_EVERY_MS &&
		now - slow.to >= CLEARS_TOLD_MS
	) {
		const cleared = clearedIn(slow.from, slow.to + CLEARS_TOLD_MS);
		logLine(
			`${
				slow.n === 1
					? `slow frame ${slow.text}`
					: `${slow.n} slow frames, the slowest ${slow.text}`
			}${cleared ? ` · ${cleared}` : ""}`,
		);
		slow.n = 0;
		slow.gap = 0;
		slow.at = now;
	}
};

// The parts of a frame that took longest (ms), as many as `n` of those that
// took one at least; said in brackets.
const topParts = (parts: Parts | undefined, n: number): string[] =>
	Object.entries(parts ?? {})
		.filter(([, ms]) => ms >= 1)
		.sort((a, b) => b[1] - a[1])
		.slice(0, n)
		.map(([k, ms]) => `${k} ${Math.round(ms)}`);
const parted = (said: string[]): string =>
	said.length > 0 ? ` (${said.join(", ")})` : "";

// The card's pictures by the part of the frame each was sent in (MB, the
// biggest first): ": bowl 52, bodies 40, ...".
const heldText = (by: Record<string, number>) => {
	const parts = Object.entries(by)
		.map(([k, b]) => [k, Math.round(b / 2 ** 20)] as const)
		.filter(([, mb]) => mb >= 1)
		.sort((a, b) => b[1] - a[1])
		.slice(0, 6);
	return parts.length > 0
		? `: ${parts.map(([k, mb]) => `${k} ${mb}`).join(", ")}`
		: "";
};
// (Pictures sent the card worth a word: more than the men's numbers and
// the page's sheet, sent every frame - see men.ts, floor.ts sheetSend.)
const BIG_PX = 50_000;
const bigSend = (px: number, mips: number) => px >= BIG_PX || mips > 0;
// What was sent the card once (see glCount.ts), said - or nothing.
const sentText = (
	px: number,
	mips: number,
	progs: number,
): string | undefined => {
	const said = [
		...(px >= BIG_PX ? [`${(px / 1e6).toFixed(1)} MP of pictures`] : []),
		...(mips > 0 ? [`${mips} mipmap${mips === 1 ? "" : "s"} made`] : []),
		...(progs > 0 ? [`${progs} program${progs === 1 ? "" : "s"} made`] : []),
	];
	return said.length > 0 ? said.join(", ") : undefined;
};

// A FRAME DRAWN WITHOUT THE ONE WORKED OUT AHEAD FOR IT (see Court3D's
// frame loop) - that one too late for it, or never begun: what kept the
// page's thread meanwhile, for its line if it is slow. (Untold, a frame
// worked out ahead and thrown away was the page's time on nothing at all:
// Alex's pregame shows' waits of 0.7 s, "work 7", 2026-12-02.)
export type Missed = {
	// The frame worked out ahead and thrown away: the page's time on it,
	// on each part of it, and the men new to the card in it (see scene.ts
	// menCount).
	ahead: number;
	parts?: Parts;
	fresh: number;
	// The wait before it was begun; what else kept the page's thread after
	// it (see Court3D `other`), and the longest of that at once.
	held: number;
	other: number;
	most: number;
	// Heads come in since the frame before (each a new look for its man).
	heads: number;
};
export const missedText = (x: Missed): string => {
	const said: string[] = [];
	if (x.ahead >= 1) {
		const top = topParts(x.parts, 3);
		if (x.fresh > 0) {
			top.push(`${x.fresh} m${x.fresh === 1 ? "a" : "e"}n new to the card`);
		}
		said.push(
			`worked out ahead and thrown away ${Math.round(x.ahead)}${top.length > 0 ? ` (${top.join(", ")})` : ""}`,
		);
	}
	const kept = x.held + x.other;
	if (kept >= 1) {
		said.push(
			`page busy ${Math.round(kept)} (${Math.round(Math.max(x.held, x.most))} at once)`,
		);
	}
	if (x.heads > 0) {
		said.push(`${x.heads} head${x.heads === 1 ? "" : "s"} in`);
	}
	return said.length > 0
		? said.join(" · ")
		: "the page free (the card, the browser)";
};

// Held a while, not a frame drawn (the page round it busy - see
// broadcast.ts runFrames held): the time held neither a slow frame nor
// frames lost, as when paused - the frames before it let go of.
export const meterHeld = (m: Meter, now: number) => {
	if (m.lastAt >= 0 && now > m.lastAt) {
		m.since.paused += now - m.lastAt;
	}
	m.lastAt = now;
	m.at = [];
	m.work = [];
	m.parts = [];
	m.calls = [];
	m.draws = [];
	m.faces = [];
	m.made = [];
	m.seen = [];
};

export const meterTick = (
	m: Meter,
	// (The frame rate over the picture, said to the page - see wall.ts.)
	sayFps: ((text: string) => void) | null,
	now: number,
	workMs: number,
	parts: Parts,
	{
		gpu,
		fps,
		w,
		h,
		sheet,
		card,
		faces: facesBy,
		men,
		whole,
		cardSpeed,
		board = 0,
		clocks = 0,
		where,
		shot,
		gl,
		still = false,
		gap: kept,
		by,
	}: {
		gpu: boolean | undefined;
		fps: number;
		w: number;
		h: number;
		sheet?: { wide: number; tall: number };
		// The card's own time on each part of a frame, now and then (see
		// GpuScene card).
		card?: Record<string, number>;
		// The card's own time on a whole frame, the last time it was looked
		// at (see GpuScene whole), and the picture's pixels then.
		whole?: { ms: number; px: number; at?: number };
		// The same small sums timed on the card, now and then (ms).
		cardSpeed?: number;
		// The scoreboard's screens painted again and sent up this frame
		// (see gpu/scene.ts).
		board?: number;
		// (And the shot clocks on the stanchions.)
		clocks?: number;
		// Where in the game the picture is, for the log.
		where?: string;
		// What the picture is on: the play, a huddle, a replay...
		shot?: string;
		// The calls to the card since the last frame (see glCount.ts),
		// counted from 0 again here.
		gl?: GlCount;
		// The faces in each part of the last frame drawn (see scene.ts).
		faces?: Record<string, number>;
		// The men made ready this frame, and those in sight (see scene.ts).
		men?: { made: number; seen: number };
		// Paused: drawn slower on purpose (see pace.ts) - nothing to judge
		// the device by.
		still?: boolean;
		// What kept the page's thread before this frame, when the frame
		// worked out ahead for it never was drawn (see Court3D's frame
		// loop): for its line if it is slow.
		gap?: string;
		// What a frame late is put down to, where that is known (worked out
		// off the page: see far/aheadOfScreen.ts).
		by?: string;
	},
) => {
	const last = m.lastAt;
	m.lastAt = now;
	watchClears(now);
	const calls = gl?.calls ?? 0;
	const draws = gl?.draws ?? 0;
	const faces = gl?.faces ?? 0;
	// (Sent the card once: in the frame before, and in this one.)
	const sentBefore = sentText(m.sent.px, m.sent.mips, m.sent.progs);
	const sentNow = sentText(gl?.px ?? 0, gl?.mips ?? 0, gl?.progs ?? 0);
	// (Sent in the frame before, or worked out ahead of this one: a picture
	// of its own, as sentText says one.)
	const sentJust =
		bigSend(m.sent.px, m.sent.mips) || bigSend(gl?.px ?? 0, gl?.mips ?? 0);
	const boardJust = m.boardSent + board > 0;
	m.boardSent = board;
	const clocksJust = m.clocksSent + clocks > 0;
	m.clocksSent = clocks;
	// (The browser cleared up since the frame before.)
	const clearedJust =
		m.clearRef !== undefined && m.clearRef.deref() === undefined;
	m.clearRef =
		typeof WeakRef === "function" && !still ? new WeakRef({}) : undefined;
	m.sent.px = gl?.px ?? 0;
	m.sent.mips = gl?.mips ?? 0;
	m.sent.progs = gl?.progs ?? 0;
	if (gl) {
		gl.calls = 0;
		gl.draws = 0;
		gl.faces = 0;
		gl.px = 0;
		gl.mips = 0;
		gl.progs = 0;
	}
	if (m.since.from < 0) {
		m.since.from = now;
	}
	if (still) {
		// (Its time told on its own; the frames before it let go of, the
		// frame rate after it from the frames played again.)
		m.since.paused += last < 0 ? 0 : Math.min(now - last, 250);
		m.at = [];
		m.work = [];
		m.parts = [];
		m.calls = [];
		m.draws = [];
		m.faces = [];
		m.made = [];
		m.seen = [];
		renderTaken();
		slowOut(m, now);
		return;
	}
	if (cardSpeed !== undefined) {
		m.speeds.push(cardSpeed);
	}
	// (And the page's own drawing since the frame before - see renderTime.ts.)
	parts = { ...parts, page: renderTaken() };
	const gap = now - (m.at.at(-1) ?? now);
	if (m.at.length > 0 && !awayIn(now - gap, now)) {
		const due = 1000 / fps;
		const page =
			m.work.at(-1)! +
			(parts.held ?? 0) +
			(parts.ahead ?? 0) +
			(parts.other ?? 0);
		const l = m.lates;
		l.frames += 1;
		l.idle.push(Math.max(0, gap - page - (parts.page ?? 0)));
		if (gap > due * LOST) {
			l.lost.push({
				by:
					by ?? keptBy(m.work.at(-1)!, parts, m.parts.at(-1)?.timed ?? 0, due),
				known: by !== undefined,
				n: gap / due - 1,
				from: now - gap,
				to: now,
			});
		}
		if (gap <= due * 1.5) {
			l.on += 1;
			l.onSent += sentJust ? 1 : 0;
			l.onBoard += boardJust ? 1 : 0;
			l.onClocks += clocksJust ? 1 : 0;
			l.onCleared += clearedJust ? 1 : 0;
			l.onPage.push(page);
		} else if (!((m.parts.at(-1)?.timed ?? 0) > 0) && page <= due) {
			l.free += 1;
			l.freeSent += sentJust ? 1 : 0;
			l.freeBoard += boardJust ? 1 : 0;
			l.freeClocks += clocksJust ? 1 : 0;
			l.freeCleared += clearedJust ? 1 : 0;
			l.freePage.push(page);
			l.freeHalf += gap < due * 1.75 ? 1 : 0;
		}
	}
	if (gap > SLOW_MS && !awayIn(now - gap, now)) {
		m.slow.n += 1;
		if (gap > m.slow.gap) {
			const most = topParts(parts, 4);
			// (And the frame before it, if the page was long on it: what
			// kept it from this one may well be its - its line is this one's.)
			const before = m.work.at(-1);
			const prior =
				before !== undefined && before >= PRIOR_MS
					? `the frame before: work ${Math.round(before)}${parted(topParts(m.parts.at(-1), 3))}`
					: undefined;
			const cut = sinceCut(now);
			m.slow.gap = gap;
			m.slow.from = now - gap;
			m.slow.to = now;
			// (Whether the browser cleared up in the wait: told with the
			// line - see slowOut.)
			const sent =
				sentBefore || sentNow
					? `sent the card: ${[
							...(sentBefore ? [`the frame before ${sentBefore}`] : []),
							...(sentNow ? [`this one ${sentNow}`] : []),
						].join("; ")}`
					: undefined;
			m.slow.text = [
				`${Math.round(gap)} ms · work ${Math.round(workMs)}${parted(most)}`,
				where,
				cut,
				prior,
				kept,
				sent,
			]
				.filter((x) => !!x)
				.join(" · ");
		}
	}
	slowOut(m, now);
	if (whole?.at !== undefined && whole.at > m.wholeAt) {
		m.wholeAt = whole.at;
		m.wholes.push(whole.ms);
	}
	m.since.n += 1;
	const named = shot ?? "play";
	m.since.shots.set(named, (m.since.shots.get(named) ?? 0) + 1);
	m.at.push(now);
	m.work.push(workMs);
	m.parts.push(parts);
	m.calls.push(calls);
	m.draws.push(draws);
	m.faces.push(faces);
	m.made.push(men?.made ?? 0);
	m.seen.push(men?.seen ?? 0);
	while (m.at.length > 0 && m.at[0]! < now - SPAN_MS) {
		m.at.shift();
		m.work.shift();
		m.parts.shift();
		m.calls.shift();
		m.draws.shift();
		m.faces.shift();
		m.made.shift();
		m.seen.shift();
	}
	if (now - m.shownAt < EVERY_MS || m.at.length < 2) {
		return;
	}
	m.shownAt = now;
	const span = (m.at.at(-1)! - m.at[0]!) / 1000;
	const rate = (m.at.length - 1) / span;
	const due = 1000 / fps;
	let late = 0;
	// (Each late one: the page's own thread kept from it more than a frame's
	// time - the frame before's work, the wait before the next was worked
	// out, the working out, what else came after - by the most of it; or
	// not the page: the card, the browser.)
	const lateBy = new Map<string, number>();
	// (And how far apart: a frame missed on a screen of 60 a second comes
	// 33 ms after the last, on one of 120 (an iPhone's, Safari's frames
	// still 60 a second) as soon as 25.)
	const lateGaps: number[] = [];
	for (let i = 1; i < m.at.length; i++) {
		if (m.at[i]! - m.at[i - 1]! > due * 1.5) {
			late++;
			lateGaps.push(m.at[i]! - m.at[i - 1]!);
			const by = keptBy(
				m.work[i - 1]!,
				m.parts[i]!,
				m.parts[i - 1]!.timed ?? 0,
				due,
			);
			lateBy.set(by, (lateBy.get(by) ?? 0) + 1);
		}
	}
	const n = m.work.length;
	const sorted = [...m.work].sort((a, b) => a - b);
	const mean = m.work.reduce((a, b) => a + b, 0) / n;
	const p95 = sorted[Math.floor(n * 0.95)] ?? mean;
	const each = Object.keys(parts).map((k) => {
		const sum = m.parts.reduce((a, p) => a + (p[k] ?? 0), 0);
		return `${k} ${(sum / n).toFixed(1)}`;
	});
	let worst = 0;
	for (let i = 1; i < n; i++) {
		if (m.work[i]! > m.work[worst]!) {
			worst = i;
		}
	}
	const wp = Object.entries(m.parts[worst] ?? {}).sort(
		(a, b) => b[1] - a[1],
	)[0];
	const mem = (performance as { memory?: { usedJSHeapSize: number } }).memory;
	const text = [
		gpu === undefined ? "Today" : gpu ? "GPU" : "GPU: none, today's",
		`${Math.round(rate)} fps${fps < 60 ? ` (held to ${fps})` : ""}`,
		`${Math.round((late / (m.at.length - 1)) * 100)}% late${late > 0 ? ` (${[...lateBy].map(([k, n]) => `${k} ${n}`).join(", ")}; ${Math.round(lateGaps.sort((a, b) => a - b)[lateGaps.length >> 1]!)} ms apart)` : ""}`,
		`${mean.toFixed(1)} ms (${p95.toFixed(1)})`,
		// (Between frames, off the page's own time: the card, the browser.)
		`between ${Math.max(0, 1000 / rate - mean).toFixed(1)}`,
		...each,
		...(card === undefined ? [] : [cardText(card)]),
		...(whole === undefined
			? []
			: [
					// (Each look told to the ms alone by a phone's clock: the
					// mean of those since the log's last line finer than that.)
					m.wholes.length > 1
						? `frame on the card ${(m.wholes.reduce((a, b) => a + b, 0) / m.wholes.length).toFixed(1)} ms (${m.wholes.length} looks, ${Math.min(...m.wholes).toFixed(0)}-${Math.max(...m.wholes).toFixed(0)}) at ${(whole.px / 1e6).toFixed(2)} MP`
						: `frame on the card ${whole.ms.toFixed(1)} ms at ${(whole.px / 1e6).toFixed(2)} MP`,
				]),
		...(gl === undefined
			? []
			: [
					`${Math.round(m.calls.reduce((a, b) => a + b, 0) / n)} calls to the card (${Math.round(m.draws.reduce((a, b) => a + b, 0) / n)} draws, ${Math.round(m.faces.reduce((a, b) => a + b, 0) / n / 1000)}k faces${facesText(facesBy)})`,
					// (What the card keeps for the page - see glCount.ts.)
					`${Math.round((gl.held.pics + gl.held.points) / 2 ** 20)} MB on the card (pictures ${Math.round(gl.held.pics / 2 ** 20)}${heldText(gl.held.by)})`,
				]),
		...(men === undefined
			? []
			: [
					`men made ready ${Math.round(m.made.reduce((a, b) => a + b, 0) / n)} of ${Math.round(m.seen.reduce((a, b) => a + b, 0) / n)} a frame`,
				]),
		// (The staged game's runs made again from where they lie packed, as
		// they are shown - see runs.ts.)
		...(runsKept() > 0 ? [`runs made ${runsKept()} (rest packed)`] : []),
		`worst ${Math.round(m.work[worst]!)}${wp ? ` (${wp[0]} ${Math.round(wp[1])})` : ""}`,
		`${w}×${h}${sheet ? ` (sheet ${sheet.wide}×${sheet.tall})` : ""}`,
		...(mem ? [`${Math.round(mem.usedJSHeapSize / 2 ** 20)} MB`] : []),
	].join(" · ");
	// (Over the picture, only the frame rate: the rest is for the log.)
	sayFps?.(`${Math.round(rate)} fps`);
	// (Not off a second or less of frames played again after a pause.)
	if (now - m.loggedAt >= LOG_EVERY_MS && span >= 1) {
		m.loggedAt = now;
		const since = sinceText(m, now);
		const lates = lateText(m.lates);
		const idle = idleText(m.lates);
		const lost = lostText(m.lates);
		const starts =
			m.speeds.length > 0
				? ` · card speed check ${median(m.speeds).toFixed(1)} ms (${m.speeds.length} looks)`
				: "";
		logLine(
			`${where ? `${where} · ` : ""}${text} · ${speedCheck()}${clearsText(now)}${lost ? ` · ${lost}` : ""}${idle ? ` · ${idle}` : ""}${lates ? ` · ${lates}` : ""}${starts}${since ? ` · ${since}` : ""}${longFramesText()}`,
		);
		m.lates = noLates();
		m.speeds = [];
		m.since = { from: now, n: 0, shots: new Map(), paused: 0 };
		m.wholes = [];
	}
};

// THE PAGE'S OWN SPEED, CHECKED: with each line into the log, the same sums
// done for a couple of ms, and the same small things made and let go - how
// many of each in a ms. A phone hot, its chip slowed: both fewer, the page's
// work on a frame up with them. The page's work up and the sums as many:
// not the phone - the browser clearing up after the page, say (the things
// made fewer), or more to work out. (Timed from a tick of the clock: a
// phone's tells the ms alone.)
const CHECK_MS = 2;
const CHECK_BATCH = 500;
let checkX = 1;
// (Kept where the page can read them: neither left out as doing nothing.)
export let checkMade: { a: number; b: number[] } | undefined;
const sumsBatch = () => {
	for (let i = 0; i < CHECK_BATCH; i++) {
		checkX = checkX * 0.999999 + 1e-7;
	}
};
const madeBatch = () => {
	for (let i = 0; i < CHECK_BATCH; i++) {
		checkMade = { a: i, b: [i, checkX] };
	}
};
const perMs = (batch: () => void): number => {
	const t0 = performance.now();
	let from = t0;
	// (From a tick: waited for, a ms at most.)
	while ((from = performance.now()) === t0) {
		// (Waiting.)
	}
	let n = 0;
	let now = from;
	while ((now = performance.now()) - from < CHECK_MS) {
		batch();
		n += 1;
	}
	return (n * CHECK_BATCH) / (now - from);
};
// (The first time, each done once before it is timed: the browser's first
// go at the same sums slower than every go after it.)
let checkWarm = false;
const speedCheck = (): string => {
	if (!checkWarm) {
		checkWarm = true;
		perMs(sumsBatch);
		perMs(madeBatch);
	}
	const sums = perMs(sumsBatch);
	const things = perMs(madeBatch);
	return `speed check ${Math.round(sums / 1000)}k sums, ${Math.round(things / 1000)}k things made a ms`;
};

// THE BROWSER CLEARING UP AFTER THE PAGE (its garbage collection), watched:
// a little thing made each frame and let go of at once - gone at the next
// clear-up, and told so (FinalizationRegistry); and one every tenth of a
// second kept a few seconds first, long enough to be counted among what the
// page keeps - gone only when the browser clears up through all of that
// (most of all the game's staged moves), the long kind. How many of each
// since the log's last line, and of the long kind how many each second; and
// a slow frame with one in it says so. (Told a little after each, and two
// told together counted once: at least so many. One kept every tenth of a
// second tells ten of the long kind a second apart: one kept a second, as
// till 2026-12-07, told one a second at most - Alex's phone's "10 through
// all of it" every 10 s was that ceiling, not how many there were.)
const KEEP_MS = 3000;
const LONG_EVERY_MS = 100;
// (Told this near together: one clear-up.)
const TOGETHER_MS = 4;
const clears = { n: 0, full: 0, at: -Infinity, fullAt: -Infinity };
// (And when each of the last few was told - for a slow frame's line, told
// a little after it: see slowOut. The long kind's kept as long as the
// log's line tells of them a second each: see clearsText.)
const CLEARS_KEPT = 16;
const FULLS_KEPT_MS = 11_000;
const clearsAt: number[] = [];
const fullsAt: number[] = [];
const keepAt = (list: number[], at: number) => {
	list.push(at);
	if (list.length > CLEARS_KEPT) {
		list.shift();
	}
};
const gone =
	typeof FinalizationRegistry === "undefined"
		? undefined
		: new FinalizationRegistry<boolean>((longKept) => {
				const now = performance.now();
				if (longKept) {
					if (now - clears.fullAt > TOGETHER_MS) {
						clears.full += 1;
						fullsAt.push(now);
						while (fullsAt.length > 0 && now - fullsAt[0]! > FULLS_KEPT_MS) {
							fullsAt.shift();
						}
					}
					clears.fullAt = now;
				} else {
					if (now - clears.at > TOGETHER_MS) {
						clears.n += 1;
						keepAt(clearsAt, now);
					}
					clears.at = now;
				}
			});
const longKept: { at: number; it: object }[] = [];
const watchClears = (now: number) => {
	if (!gone) {
		return;
	}
	gone.register({}, false);
	if (now - (longKept.at(-1)?.at ?? -Infinity) >= LONG_EVERY_MS) {
		const it = {};
		gone.register(it, true);
		longKept.push({ at: now, it });
	}
	while (longKept.length > 0 && now - longKept[0]!.at > KEEP_MS) {
		longKept.shift();
	}
};
// The browser's clear-ups through all of it from `from` to `to` (ms, the
// page's clock) - the last minute's, at most. (Undefined: not told here.)
const fullsIn = (from: number, to: number): number | undefined =>
	gone ? fullsAt.filter((at) => at >= from && at < to).length : undefined;
// (Into the log: since its last line - then counted from 0 again; the long
// kind a second each, the oldest first.)
let clearsFrom = -Infinity;
const clearsText = (now: number): string => {
	if (!gone) {
		return "";
	}
	const secs = Math.min(10, Math.max(1, Math.round((now - clearsFrom) / 1000)));
	const each: number[] = [];
	for (let i = secs; i >= 1; i--) {
		each.push(fullsIn(now - i * 1000, now - (i - 1) * 1000) ?? 0);
	}
	const text = ` · memory cleared ${clears.n} times (${clears.full} through all of it${clears.full > 0 && Number.isFinite(clearsFrom) ? `; a second: ${each.join(" ")}` : ""})`;
	clears.n = 0;
	clears.full = 0;
	clearsFrom = now;
	return text;
};
// (A slow frame: the browser cleared up while it was waited for.)
const clearedIn = (from: number, to: number): string | undefined =>
	fullsAt.some((at) => at >= from && at <= to)
		? "memory cleared through all of it"
		: clearsAt.some((at) => at >= from && at <= to)
			? "memory cleared"
			: undefined;

// The card's time on a frame, and on each part that took it any.
const cardText = (card: Record<string, number>) => {
	const all = Object.values(card).reduce((a, b) => a + b, 0);
	const most = Object.entries(card)
		.filter(([, ms]) => ms >= 0.5)
		.sort((a, b) => b[1] - a[1])
		.map(([k, ms]) => `${k} ${ms.toFixed(1)}`);
	return `card ${all.toFixed(1)}${most.length > 0 ? ` (${most.join(", ")})` : ""}`;
};
// The parts of the last frame with the most faces (thousands), as many as
// say anything.
const facesText = (faces: Record<string, number> | undefined) => {
	const most = Object.entries(faces ?? {})
		.filter(([, n]) => n >= FACES_TOLD)
		.sort((a, b) => b[1] - a[1])
		.slice(0, 6)
		.map(([k, n]) => `${k} ${Math.round(n / 1000)}k`);
	return most.length > 0 ? `: ${most.join(", ")}` : "";
};
const FACES_TOLD = 2000;
