// THE PAGE'S MEMORY PUT TO THE TEST, for the log (only with the frame rate
// meter on - see setting.ts): what tips a phone into the browser clearing
// up through all of the page's memory every second (see meter.ts
// watchClears) - the frames late a fifth of the time, the page's own work
// on each twice as slow (Alex's iPhone logs, 12-02 to 12-07).
//
// Safari (WebKit's JavaScriptCore, Heap.cpp) sizes what the page may make
// before it clears up again by the whole page's memory against the
// phone's: under a quarter of it, twice what the page keeps; to a half, one
// and a half times; over that, a quarter more - and at one and a half or
// less, every clear-up after anything is kept leaves the next one through
// all of it. It clears up the quick kind in the time between frames the
// page leaves it, if that is long enough (VM.cpp
// performOpportunisticallyScheduledTasks); if not, when the page has made
// enough, in the middle of the page's work - through all of it, if so
// left. And what the card keeps for the page counts as the page's memory
// on a phone. So either can tip it: the page's memory and the card's, or
// what the page makes and throws away on a frame (the time it leaves
// between). Each tested once a page, in play, 20 s, with the meter calm
// (the browser through all of it 5 times or fewer the 10 s before):
//
// 1. MEMORY_MB more held on the card (a list of points never drawn): if
// the clear-ups through all of it come at once and stop when it is let go
// of, the page's and the card's memory is what tips it - the cure the card's
// memory cut till well under it.
// 2. The same frames with GARBAGE_EACH more little things made a frame and
// let go of the next (some 400 KB a frame; working out where the men are
// makes about half that on its own): if they come
// then, what the page makes and throws away tips it - the cure making less
// of it each frame.
//
// Each told in the log, at its start and its end (and a line 20 s after
// that) with the browser's clear-ups through all of it a second.

import { logLine } from "../runLog.ts";
import { fullsIn } from "./meter.ts";

const MEMORY_MB = 96;
const GARBAGE_EACH = 8000;
const TEST_MS = 20_000;
// (Played this long before the first; and between them.)
const PLAYED_MS = 30_000;
const CALM_FULLS = 5;
// (The line after a test: so long after its end.)
const AFTER_MS = 20_000;

type Test = "memory" | "garbage";
type Running = {
	test: Test;
	from: number;
	before: number;
	buffer?: WebGLBuffer | null;
	held?: unknown[];
};
// (Once a page: not again in the page's next game.)
const done = new Set<Test>();
let running: Running | undefined;
let after: { test: Test; at: number; during: string } | undefined;
let playedFrom: number | undefined;
let lastAt = -Infinity;

const perSecond = (from: number, to: number): string => {
	const each: number[] = [];
	for (let t = from; t + 500 <= to; t += 1000) {
		each.push(fullsIn(t, Math.min(t + 1000, to)) ?? 0);
	}
	return each.join(" ");
};

const start = (gl: WebGL2RenderingContext, now: number, test: Test) => {
	const before = fullsIn(now - 10_000, now) ?? 0;
	const r: Running = { test, from: now, before };
	if (test === "memory") {
		// (A list of points the card makes room for and fills with naught -
		// WebGL's rule - never drawn.)
		const was = gl.getParameter(gl.ARRAY_BUFFER_BINDING) as WebGLBuffer | null;
		r.buffer = gl.createBuffer();
		gl.bindBuffer(gl.ARRAY_BUFFER, r.buffer);
		gl.bufferData(gl.ARRAY_BUFFER, MEMORY_MB * 2 ** 20, gl.STATIC_DRAW);
		gl.bindBuffer(gl.ARRAY_BUFFER, was);
	}
	running = r;
	done.add(test);
	logLine(
		test === "memory"
			? `memory test: ${MEMORY_MB} MB more held on the card for ${TEST_MS / 1000} s (through all of it the 10 s before: ${before})`
			: `memory test: ${GARBAGE_EACH} more little things made a frame and let go of for ${TEST_MS / 1000} s (through all of it the 10 s before: ${before})`,
	);
};

const end = (gl: WebGL2RenderingContext, now: number) => {
	const r = running!;
	running = undefined;
	if (r.buffer) {
		gl.deleteBuffer(r.buffer);
	}
	r.held = undefined;
	const during = fullsIn(r.from, now) ?? 0;
	const says =
		r.test === "memory"
			? `the ${MEMORY_MB} MB let go of`
			: "the little things stopped";
	logLine(
		`memory test: ${says} - through all of it ${during} times in ${Math.round((now - r.from) / 1000)} s (a second: ${perSecond(r.from, now)}), ${r.before} the 10 s before`,
	);
	after = { test: r.test, at: now, during: String(during) };
};

// Each frame drawn on the card, with the meter on. `playing`: the game in
// play, not the pregame, paused, under black or out of sight. (A test
// running through a pause or a cut goes on: it tells of the page, not the
// play.)
export const memTestTick = (
	gl: WebGL2RenderingContext,
	now: number,
	playing: boolean,
) => {
	if (typeof FinalizationRegistry === "undefined") {
		return;
	}
	// (A frame long after the last - the page out of sight: start again.)
	if (now - lastAt > 1000) {
		playedFrom = undefined;
	}
	lastAt = now;
	if (running) {
		if (running.test === "garbage") {
			const made: unknown[] = new Array(GARBAGE_EACH);
			for (let i = 0; i < GARBAGE_EACH; i++) {
				made[i] = { x: i, y: now, z: i * 0.5, w: i + now };
			}
			running.held = made;
		}
		if (now - running.from >= TEST_MS) {
			end(gl, now);
			playedFrom = now;
		}
		return;
	}
	if (after && now - after.at >= AFTER_MS) {
		logLine(
			`memory test: ${AFTER_MS / 1000} s after the ${after.test === "memory" ? "card's" : "little things'"} - through all of it ${fullsIn(after.at, now) ?? 0} times (a second: ${perSecond(after.at, now)})`,
		);
		after = undefined;
	}
	if (!playing) {
		playedFrom = undefined;
		return;
	}
	playedFrom ??= now;
	if (done.size >= 2 || after || now - playedFrom < PLAYED_MS) {
		return;
	}
	if ((fullsIn(now - 10_000, now) ?? Infinity) > CALM_FULLS) {
		return;
	}
	start(gl, now, done.has("memory") ? "garbage" : "memory");
};

// The page's 3D court put down mid-test (another game, another page): the
// card's let go of with it; the test told as cut short.
export const memTestStop = () => {
	if (running) {
		logLine(`memory test: cut short (${running.test})`);
		running = undefined;
	}
	after = undefined;
	playedFrom = undefined;
};
