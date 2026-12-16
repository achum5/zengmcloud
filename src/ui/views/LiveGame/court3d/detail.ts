import { coarseHere } from "./here.ts";
import { pageRoom, workersUpAs } from "./held.ts";
import { memoryShort, onMemoryShort } from "./memory.ts";
import { logLine } from "./runLog.ts";

// HOW MUCH DETAIL THE 3D GAME IS DRAWN WITH, ONE STEP FOR ALL OF IT. A
// phone's browser counts what the card keeps against what the page may
// have - the pictures on it, the frame it draws - and past that the page is
// let go of whole (Ben's iPhone 15, 2026-12-16: 174 MB on the card, 104 of
// it pictures, as the game was being staged, and the page gone 20 s later).
// Most of those pictures are what is hardly looked at: the people in the
// seats round the floor, the light baked on the baskets and the table, the
// building's light, the boards and screens round the court. So a phone
// begins every game with those coarse - and the frame a little smaller,
// and the men's lettering read whole only for a man nearer - and is given
// more of them a step at a time, as it shows it has room: only once
// nothing is being staged and the browser hasn't been short of memory for
// a while, and only at a quiet moment (a dead ball, a break, black), each
// step's pictures sent the card again then. At the first sign of the
// browser short of memory (see memory.ts), a step back down at once.
// The top step is how a phone drew it before (2026-12-16); a computer is
// always at its own top, as it was.
//
// Every holder of something drawn reads its share of the step from here
// (see gpu/cardSize.ts for the pictures, resolution.ts for the frame,
// gpu/men.ts for the lettering) - none of them keeps its own.

export type DetailStep = {
	// The most pixels across a picture of what is around the game is sent
	// the card with (see gpu/cardSize.ts; the court itself is always sent
	// at the top step's).
	pictures: number;
	// The most pixels a frame is drawn with (see resolution.ts cardTop).
	frame: number;
	// A man's lettering kept on the card whole for a man read fewer than
	// this many times shrunk (see gpu/men.ts SHEET_COARSE: 2, a quarter of
	// the size he would fill the screen at, at the top step) - the rest
	// read from its smaller copy only.
	lettering: number;
};
// (A picture as wide as a frame at a broadcast's shape: no finer than the
// frame could ever show it - see gpu/cardSize.ts.)
const WIDEST = 16 / 9;
const acrossFor = (frame: number) => Math.ceil(Math.sqrt(frame * WIDEST));
const PHONE_FRAME = 0.8e6;
const COMPUTER_FRAME = 2.6e6;
export const PHONE_STEPS: readonly DetailStep[] = [
	{ pictures: 640, frame: 0.6e6, lettering: 1 },
	{ pictures: 896, frame: 0.7e6, lettering: 1 },
	{ pictures: acrossFor(PHONE_FRAME), frame: PHONE_FRAME, lettering: 2 },
];
const COMPUTER_STEPS: readonly DetailStep[] = [
	{
		pictures: acrossFor(COMPUTER_FRAME),
		frame: COMPUTER_FRAME,
		lettering: 2,
	},
];

// A step up only once the browser has not been short of memory for this
// long, nothing has been staged for it as long (no game's builder, no heads
// being made - see held.ts workersUp), and the last step was this long ago.
export const CALM_MS = 20_000;

type Ladder = {
	steps: readonly DetailStep[];
	at: number;
	// When it last stepped, when the browser was last short of memory, and
	// when something was last being staged for it.
	changedAt: number;
	shortAt: number;
	stagedAt: number;
	// Steps taken since the pictures were last sent again (see
	// detailFrame), and how many times it has stepped at all.
	moved: boolean;
	changes: number;
};
let ladder: Ladder | undefined;
let listening = false;
const ladderHere = (): Ladder => {
	if (!listening) {
		listening = true;
		onMemoryShort(() => stepDown());
	}
	if (!ladder) {
		const steps = coarseHere() ? PHONE_STEPS : COMPUTER_STEPS;
		ladder = {
			steps,
			at: 0,
			changedAt: performance.now(),
			shortAt: -Infinity,
			stagedAt: -Infinity,
			moved: false,
			changes: 0,
		};
	}
	return ladder;
};

// The step now.
export const detailNow = (): DetailStep => {
	const l = ladderHere();
	return l.steps[l.at]!;
};
// The top step, here (what is made once and kept, whatever the step: the
// crowd's baked picture, say - see bowlGl.ts BAKE_SCALE).
export const detailTop = (): DetailStep => {
	const l = ladderHere();
	return l.steps.at(-1)!;
};
// (Which step, of how many: for the log and the meter.)
export const detailAt = (): { at: number; of: number } => {
	const l = ladderHere();
	return { at: l.at, of: l.steps.length };
};
// How many times it has stepped, up or down (a scene keeps the count it
// last saw, to send its own again - see gpu/scene.ts).
export const detailChanges = (): number => ladderHere().changes;

const describe = (s: DetailStep) =>
	`pictures ${s.pictures} px across, frames ${(s.frame / 1e6).toFixed(2)} million pixels, lettering whole from ${s.lettering === 2 ? "a quarter" : "half"} size`;
const moveTo = (l: Ladder, at: number, now: number, why: string) => {
	l.at = at;
	l.changedAt = now;
	l.moved = true;
	l.changes += 1;
	logLine(
		`detail step ${at + 1} of ${l.steps.length} (${describe(l.steps[at]!)}): ${why}`,
	);
};
// (Short of memory, or the page over its budget: a step down, at once -
// its pictures sent again smaller at the next frame.)
const stepDown = (why = "the browser short of memory") => {
	const l = ladderHere();
	const now = performance.now();
	l.shortAt = now;
	if (l.at > 0) {
		moveTo(l, l.at - 1, now, why);
	}
};
// THE PAGE'S BUDGET (see phoneBudget.ts, held.ts pageRoom), read every so
// often: over it, a step down as for a browser short of memory; a step up
// only with room left for what a step adds (its pictures sent bigger, its
// frame) - so the steps a phone climbs are the ones its budget has room
// for, not only the ones its browser has not yet complained of.
const ROOM_MS = 2000;
const STEP_ROOM = 40 * 2 ** 20;
let roomAt = -Infinity;
let room = Infinity;
const roomNow = (now: number) => {
	if (now - roomAt >= ROOM_MS) {
		roomAt = now;
		room = pageRoom();
		if (room < 0) {
			stepDown(`the page over its budget by ${Math.round(-room / 2 ** 20)} MB`);
		}
	}
	return room;
};

// A GAME BEGUN ON THIS PAGE: from the bottom step again - a game's start,
// its staging, is when a phone is shortest of memory.
export const detailFromBottom = () => {
	const l = ladderHere();
	const now = performance.now();
	l.changedAt = now;
	if (l.at > 0) {
		moveTo(l, 0, now, "a game begun");
	}
};

// EACH FRAME: a step up if there is room for it and the moment is quiet
// (`quiet`: a dead ball, a break, black). True if the pictures already on
// the card are to be sent again now, at the step it is on (see
// gpu/cardSize.ts picturesAgain) - and the step after a step down, too.
export const detailFrame = (now: number, quiet: boolean): boolean => {
	const l = ladderHere();
	if (workersUpAs("builder") > 0 || workersUpAs("heads") > 0) {
		l.stagedAt = now;
	}
	const roomLeft = roomNow(now);
	if (
		quiet &&
		l.at < l.steps.length - 1 &&
		!memoryShort() &&
		roomLeft >= STEP_ROOM &&
		now - l.shortAt >= CALM_MS &&
		now - l.changedAt >= CALM_MS &&
		now - l.stagedAt >= CALM_MS
	) {
		moveTo(
			l,
			l.at + 1,
			now,
			`not short of memory for ${Math.round(Math.min(now - l.shortAt, now - l.changedAt) / 1000)} s, nothing staged for ${Math.round((now - l.stagedAt) / 1000)} s`,
		);
	}
	if (!l.moved) {
		return false;
	}
	l.moved = false;
	return true;
};

// (For tests: the ladder as it is on a phone - or a computer - from its
// bottom step.)
export const detailTest = {
	phone: (phone: boolean) => {
		ladder = undefined;
		roomAt = -Infinity;
		room = Infinity;
		const l = ladderHere();
		l.steps = phone ? PHONE_STEPS : COMPUTER_STEPS;
		l.at = 0;
	},
	reset: () => {
		ladder = undefined;
		roomAt = -Infinity;
		room = Infinity;
	},
};
