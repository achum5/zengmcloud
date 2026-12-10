// WORK DONE A LITTLE AT A TIME BETWEEN THE GAME'S FRAMES - the men's heads
// made (see faces.ts), long painting in slices (see slices.ts), the men
// made ahead under the open (see Court3D's menIdle): in the time the page
// has left after one of the game's frames, before its next is due.
//
// One budget for all of them, measured each frame: the next of the game's
// frames is due a frame of its after the last (see pace.ts: 60 a second,
// or 30), on the first of the screen's own refreshes from then on (60 a
// second on a phone, 120, 144 or 240 on many a desktop's); whatever the
// game's own frame left of that, less a little for the page's own work, is
// the time to work in. Each piece of work waits its turn, in the order
// asked for, and goes if the time its kind's pieces take still fits - as
// many as fit, one after another (a small one going ahead of a bigger one
// that does not fit). A fast desktop gets through a whole head in the time
// a phone does a piece of one, and a phone's frames never wait on work
// that does not fit; only the first in line, kept waiting a few of the
// game's frames running, goes anyway - so all of it still gets done on a
// device with no time to spare at all.
//
// (Before this, each kind of work had a turn of its own after every frame:
// a face drawn, a slice painted, the men's sliver - whatever each took, the
// next frame late behind them on a phone; on a fast desktop, most of each
// frame idle and the heads in long after the game began.)
import { FRAME_GAP_MS, SLACK_MS } from "./pace.ts";

// When the game last drew a frame (its frame's time - see broadcast.ts
// runFrames), and how long till its next (ms, at the pace it is drawn).
let drawnAt = -Infinity;
let gameGap = 1000 / 60;
export const frameDrawn = (now: number, gap = 1000 / 60) => {
	drawnAt = now;
	gameGap = gap;
};
// How often the screen itself refreshes (ms between its frames, kept up
// with as they come - see broadcast.ts runFrames).
let screenGap = 1000 / 60;
let screenAt = -Infinity;
export const screenFrame = (now: number) => {
	const d = now - screenAt;
	screenAt = now;
	if (d > 2 && d < 50) {
		screenGap += (d - screenGap) * 0.2;
	}
};
// (Kept back of the time before the next frame for the page's own: a
// timer's lateness, what the browser does round a frame.)
export const RESERVE_MS = 3;
// (The first in line kept waiting this many of the game's frames - no time
// for it in any: it goes anyway.)
const STARVED_FRAMES = 3;

// When the next of the game's frames is due, after one at `at`: the first
// of the screen's refreshes at least a frame of the game's after it (less
// the slack it is drawn early by - see pace.ts due).
export const nextFrameAt = (at: number) =>
	at +
	screenGap * Math.max(1, Math.ceil((gameGap - SLACK_MS) / screenGap - 1e-6));

// Each kind of work: how long its pieces took lately (ms, the last few) -
// how long the next is taken to take: about the longest of most of them
// (not the odd one that took far longer, the page busy with something
// else); or, work that goes on as long as there is time (see timeLeft),
// the least it can do.
type Kind = { took: number[]; cost: number; fills: boolean };
// (And the turn it was asked for in.)
type Piece = { go: () => void; kind: Kind; from: number };
const KEPT = 8;
const costOf = (took: readonly number[]) => {
	const s = [...took].sort((a, b) => a - b);
	return s[Math.floor((s.length - 1) * 0.75)]! * 1.2;
};
const queue: Piece[] = [];
let asked = false;
let lastTurn = -Infinity;
// (Turns so far.)
let turns = 0;
// Till when the last turn had to work in (performance.now() terms).
let deadline = -Infinity;

// The time left to work in before the game's next frame is due (ms) - for
// work that goes on as long as there is time (see slices.ts, Court3D's
// menIdle).
export const timeLeft = () => deadline - performance.now();

const turn = (now: number) => {
	asked = false;
	const gameOn = now - drawnAt < 2 * gameGap + 50;
	// (A game being drawn: just after one of its frames - not a fast
	// screen's in between, when its next is nearer than the time it took.
	// None: no sooner than a frame of 60 after the last turn. No frames at
	// all - a test: each turn as it comes.)
	if (
		typeof requestAnimationFrame === "function" &&
		(gameOn ? drawnAt !== now : now - lastTurn < FRAME_GAP_MS)
	) {
		soon();
		return;
	}
	lastTurn = now;
	deadline = (gameOn ? nextFrameAt(now) : now + 1000 / 60) - RESERVE_MS;
	const run = (p: Piece) => {
		queue.splice(queue.indexOf(p), 1);
		const from = performance.now();
		try {
			p.go();
		} catch (error) {
			// (One piece that fails is that piece's own: never the end of
			// the turn - nor of every piece after it, waiting in the same
			// line, for good. A man made ahead, a head, a slice of painting
			// stuck behind it, the picture held black on it: see Court3D's
			// warming.)
			failed(error);
		} finally {
			const took = performance.now() - from;
			if (!p.kind.fills) {
				p.kind.took.push(took);
				if (p.kind.took.length > KEPT) {
					p.kind.took.shift();
				}
				p.kind.cost = costOf(p.kind.took);
			}
		}
	};
	// (The first in line, kept waiting long enough: now, whatever the time.)
	turns += 1;
	const first = queue[0];
	if (first && turns - first.from - 1 >= STARVED_FRAMES) {
		run(first);
	}
	// (Then as many as fit, first come first: one that does not fit yet
	// lets the next that does go ahead of it - never one of its own kind,
	// whose pieces take as long as it.)
	for (;;) {
		const left = timeLeft();
		const p = queue.find((q) => q.kind.cost <= left);
		if (!p) {
			break;
		}
		run(p);
	}
	if (queue.length > 0) {
		soon();
	}
};
const soon = () => {
	if (asked) {
		return;
	}
	asked = true;
	if (typeof requestAnimationFrame !== "function") {
		setTimeout(() => {
			turn(performance.now());
		}, 0);
		return;
	}
	requestAnimationFrame((now) => {
		// (Once all of this frame's are through: the game's own, whose frame
		// it may be, with them.)
		setTimeout(() => {
			turn(now);
		}, 0);
	});
};

// (A piece that failed: told once a kind of failure, not every frame.)
const told = new Set<string>();
const failed = (error: unknown) => {
	const what = String(error);
	if (!told.has(what)) {
		told.add(what);
		console.error("3D work between frames failed", error);
		onFailed?.(what);
	}
};
// (And told the game's log - see Court3D.)
let onFailed: ((what: string) => void) | undefined;
export const onBetweenFailed = (tell: typeof onFailed) => {
	onFailed = tell;
};

// A kind of work of its own (its pieces timed together): `ask(go)` runs
// `go` when its turn comes and there is time for it. (`fills`: work that
// goes on as long as there is time - see timeLeft - given its turn once
// there is this much, ms.)
export const betweenFrames = (fills?: number): ((go: () => void) => void) => {
	const kind: Kind = { took: [], cost: fills ?? 1, fills: fills !== undefined };
	return (go) => {
		queue.push({ go, kind, from: turns });
		soon();
	};
};
