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
// But work something on the screen is held on right now - the picture
// kept black, nothing on it moving, till the men are made ahead; the reel
// kept on black till the key play it cuts to is worked out - goes first,
// every turn, whatever the time: nothing on the screen to keep on time
// meanwhile. Then as much more of it as fits; then the rest, as ever. (In
// one line with the rest, the men's making waited behind every picture of
// every head asked for since its last slice: on a phone with no time to
// spare after a frame, one piece a turn, the first in line - the men a
// slice every few dozen turns, the picture black six seconds, then made
// all at once in its first frame, two seconds of the page's thread:
// Alex's iPhone, 12-15.)
//
// And work the frames themselves will do if it is not done by then - every
// man's next step (see courtFrames.ts stepSoon) - says in how many turns it is
// wanted (`within`): its share of that goes each turn, time for it or not. Left
// to whatever time was over, a phone with little of it had a third of the step
// done by the time the frames got there, and the one frame that did did all the
// rest: 20 to 50 ms, a few times a second, the picture stopped each time (seen
// played in real time, 2026-12-23). As much work spread over the frames before
// it is a ms or two in each. (No more of it than its share, however much time
// there is: all of it in the one frame with room for it left that frame none to
// spare, and the next late behind anything else that came up.)
//
// (Before this, each kind of work had a turn of its own after every frame:
// a face drawn, a slice painted, the men's sliver - whatever each took, the
// next frame late behind them on a phone; on a fast desktop, most of each
// frame idle and the heads in long after the game began.)
import { FRAME_GAP_MS, SLACK_MS } from "./pace.ts";
import { logLine } from "./runLog.ts";

// When the game last drew a frame (its frame's time - see broadcast.ts
// runFrames), and how long till its next (ms, at the pace it is drawn) -
// and that frame's turn on the screen (see pace.ts slotOf: begun late, its
// next is due no later for it - nor is the time to work in before it).
let drawnAt = -Infinity;
let slotAt = -Infinity;
let gameGap = 1000 / 60;
export const frameDrawn = (now: number, gap = 1000 / 60, slot = now) => {
	drawnAt = now;
	slotAt = slot;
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
		lately[latelyAt++ % lately.length] = d;
	}
};
// (How often it refreshes, as told in the log - see frameLine.ts: of its
// last frames, one of the soonest, as a page that is busy misses some.)
const lately = new Float64Array(64);
let latelyAt = 0;
export const screenHz = (): number => {
	const got = lately.slice(0, latelyAt).sort();
	return got.length > 0 ? Math.round(1000 / got[got.length >> 2]!) : 0;
};
// (Kept back of the time before the next frame for the page's own: a
// timer's lateness, what the browser does round a frame.)
export const RESERVE_MS = 3;
// (Work something on the screen is held on, with nothing moving there to keep
// on time: as much of it a turn as leaves the page quick to a tap.)
const HELD_MS = 40;
// (The first in its line kept waiting this many of the game's frames, or as
// long with none drawn - no time for it in any: it goes anyway.)
const STARVED_FRAMES = 3;

// When the next of the game's frames is due, after one whose turn was
// `at`: the first of the screen's refreshes at least a frame of the game's
// after it (less the slack it is drawn early by - see pace.ts due).
export const nextFrameAt = (at: number) =>
	at +
	screenGap * Math.max(1, Math.ceil((gameGap - SLACK_MS) / screenGap - 1e-6));

// EACH KIND OF WORK ITS OWN LINE. What there is time for goes first come,
// first served - but the piece that goes with no time for it is the first of
// the line longest without a turn, not the first of all there is: a kind that
// asks for more than a busy page has time to do (every man's next step, a
// dozen or two pieces a step - see courtFrames.ts stepSoon) kept every other
// kind waiting behind its own, for good. And a piece nobody wants any more
// (`wanted`: the step gone by) is let go of, no turn of its own taken to do
// nothing: over two thousand of those stood in front of the men's heads on a
// computer with a game being built beside it, none of the heads ever in
// (Alex's Mac, 2026-12-22 20:51Z).

// Each kind of work: how long its pieces took lately (ms, the last few) -
// how long the next is taken to take: about the longest of most of them
// (not the odd one that took far longer, the page busy with something
// else); or, work that goes on as long as there is time (see timeLeft),
// the least it can do. And whether something on the screen is held on it
// (asked each turn).
type Kind = {
	took: number[];
	cost: number;
	fills: boolean;
	held?: () => boolean;
	// (What a turn's share of it is done in - see betweenFrames.)
	round?: (all: () => void) => void;
	// (When a piece of it last went.)
	servedAt: number;
};
// (And when it was asked for; whether it is wanted still.)
type Piece = {
	go: () => void;
	kind: Kind;
	from: number;
	wanted?: () => boolean;
	// (The turn it has to be done by - see `turns`: none, whenever there is
	// time. And how many turns there are left for it, asked every turn, where
	// that is not known for good as it is asked for.)
	by?: number;
	left?: () => number;
};
const KEPT = 8;
const costOf = (took: readonly number[]) => {
	const s = [...took].sort((a, b) => a - b);
	return s[Math.floor((s.length - 1) * 0.75)]! * 1.2;
};
const queue: Piece[] = [];
let asked = false;
let lastTurn = -Infinity;
// (How many turns there have been.)
let turns = 0;
// Till when the last turn had to work in (performance.now() terms).
let deadline = -Infinity;

// The time left to work in before the game's next frame is due (ms) - for
// work that goes on as long as there is time (see slices.ts, Court3D's
// menIdle).
export const timeLeft = () => deadline - performance.now();

// One piece, now (and how long it took, for its kind's next).
const run = (p: Piece) => {
	queue.splice(queue.indexOf(p), 1);
	const from = performance.now();
	p.kind.servedAt = from;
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
// (As many of these as fit, first come first: one that does not fit yet
// lets the next that does go ahead of it - never one of its own kind, whose
// pieces take as long as it.)
const fit = (these: (p: Piece) => boolean, till = deadline) => {
	for (;;) {
		const left = till - performance.now();
		const p = queue.find((q) => these(q) && q.kind.cost <= left);
		if (!p) {
			return;
		}
		run(p);
	}
};
// How many of these - `by` the turn each has to be done by, the soonest first -
// go this turn, for none of them to be late and no turn to have more of them
// than the next.
export const dueNow = (by: readonly number[], turn: number): number => {
	let need = 0;
	for (const [i, at] of by.entries()) {
		need = Math.max(need, Math.ceil((i + 1) / Math.max(1, at - turn + 1)));
	}
	return need;
};
const starvedOf = (held: ReadonlySet<Kind>): Piece | undefined => {
	const since = performance.now() - STARVED_FRAMES * gameGap;
	const seen = new Set<Kind>(held);
	let best: Piece | undefined;
	for (const p of queue) {
		if (seen.has(p.kind) || p.by !== undefined) {
			continue;
		}
		seen.add(p.kind);
		if (p.from <= since && (!best || p.kind.servedAt < best.kind.servedAt)) {
			best = p;
		}
	}
	return best;
};
const turn = (now: number) => {
	asked = false;
	if (given) {
		return;
	}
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
	work(now, (gameOn ? nextFrameAt(slotAt) : now + 1000 / 60) - RESERVE_MS);
	if (queue.length > 0) {
		soon();
	}
};
// (Its turns given it instead, one after each frame worked out: a court whose
// frames are worked out ahead of the screen - see far/aheadOfScreen.ts - has
// time to spare as long as it has enough of them in hand, whenever the screen's
// next is.)
let given = false;
export const turnsGiven = (on: boolean) => {
	given = on;
	if (!on && queue.length > 0) {
		soon();
	}
};
export const turnGiven = (till: number) => {
	if (queue.length > 0) {
		work(performance.now(), till);
	}
};
const work = (now: number, till: number) => {
	lastTurn = now;
	turns += 1;
	deadline = till;
	// (Those nobody wants any more, out of the line - and how long there is for
	// the rest.)
	for (let i = queue.length - 1; i >= 0; i--) {
		const p = queue[i]!;
		if (p.wanted?.() === false) {
			queue.splice(i, 1);
		} else if (p.left) {
			const left = p.left();
			p.by = left < Infinity ? turns + Math.max(1, left) - 1 : undefined;
		}
	}
	// (The work something is held on, this turn: the first in line of each
	// kind of it now, whatever the time - the men made and their heads side
	// by side, neither waiting out the other - then as much of it as fits.)
	const held = new Set<Kind>();
	const looked = new Set<Kind>();
	for (const { kind } of queue) {
		if (kind.held && !looked.has(kind)) {
			looked.add(kind);
			if (kind.held()) {
				held.add(kind);
			}
		}
	}
	if (held.size > 0) {
		const till = performance.now() + HELD_MS;
		for (const kind of held) {
			const first = queue.find((q) => q.kind === kind);
			if (first) {
				run(first);
			}
		}
		fit((q) => held.has(q.kind) && !q.kind.fills, till);
		fit((q) => held.has(q.kind));
	}
	// (Then this turn's share of what has to be done in time: what has to be
	// done soonest first. In the order asked for, everybody's next step behind
	// a cut's few hundred pieces, wanted a second later, had all of those gone
	// through in the frame or two there were for the step.)
	const timed = queue
		.filter((q) => q.by !== undefined && !held.has(q.kind))
		.sort((a, b) => a.by! - b.by!);
	const share = dueNow(
		timed.map((q) => q.by!),
		turns,
	);
	const goes = timed.slice(0, share);
	for (const kind of new Set(goes.map((p) => p.kind))) {
		const all = () => {
			for (const p of goes) {
				if (p.kind === kind) {
					run(p);
				}
			}
		};
		if (kind.round) {
			kind.round(all);
		} else {
			all();
		}
	}
	// (Then the rest: of the first in each line kept waiting long enough, the
	// one whose line has been longest without a turn - now, whatever the
	// time; then as many as fit.)
	const starved = starvedOf(held);
	if (starved) {
		run(starved);
	}
	fit((q) => !held.has(q.kind) && q.by === undefined);
};
const soon = () => {
	if (asked || given) {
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

// (A piece that failed: told once a kind of failure, not every frame - and
// told the game's log from here. A court's own call kept here for it, as it
// was, was the last court's frames kept whole after it was gone - its
// scene, its card, its canvases, its men's heads - into the next game
// watched, until that one's court put its own in its place: Alex's iPhone,
// build 0030, the page gone the moment the night's recap came up after a
// game. Nothing of a page is kept here.)
const told = new Set<string>();
const failed = (error: unknown) => {
	const what = String(error);
	if (!told.has(what)) {
		told.add(what);
		console.error("3D work between frames failed", error);
		logLine(`work between frames failed: ${what}`);
	}
};

// A kind of work of its own (its pieces timed together): `ask(go)` runs
// `go` when its turn comes and there is time for it. (`fills`: work that
// goes on as long as there is time - see timeLeft - given its turn once
// there is this much, ms. `held`: whether something on the screen is held
// on it now - its turn first, every turn.) A piece asked for with `wanted` is
// let go of once that is false; one asked for `within` so many turns goes in
// one of them, whatever the time (`round`: a turn's share of those, all done
// inside it - what they have in common worked out once). How many turns there
// are only told as they go by - till a cut, the frames slower or the game
// faster by then - `within` is asked each turn: Infinity, whenever there is
// time.
export const betweenFrames = (
	fills?: number,
	held?: () => boolean,
	round?: (all: () => void) => void,
): ((
	go: () => void,
	wanted?: () => boolean,
	within?: number | (() => number),
) => void) => {
	const kind: Kind = {
		took: [],
		cost: fills ?? 1,
		fills: fills !== undefined,
		servedAt: -Infinity,
		...(held ? { held } : {}),
		...(round ? { round } : {}),
	};
	return (go, wanted, within) => {
		queue.push({
			go,
			kind,
			from: performance.now(),
			...(wanted && { wanted }),
			...(typeof within === "function"
				? { left: within }
				: within !== undefined && { by: turns + Math.max(1, within) }),
		});
		soon();
	};
};
