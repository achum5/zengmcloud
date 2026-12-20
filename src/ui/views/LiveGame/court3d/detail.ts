import { coarseHere } from "./here.ts";
import { buildingNow, pageRoom, workersUpAs } from "./held.ts";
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
// AND BELOW ALL OF THAT, ON A PHONE THAT NEEDS THE ROOM: THE LEAN STEP.
// A game built beside the page (its builder up, or about to be: a few
// hundred MB of the tab while it works) or the browser short of memory:
// the phone goes straight to it, and draws the game plainly - every man's
// head as it was drawn before heads had depth (none made meanwhile: no
// worker making them, none of their pictures on the page or the card), his
// lettering from its small copy only, the pictures round the game coarser
// still. Out of it as from any step: once nothing has been built and the
// browser not short for a while (Alex, 2026-12-17: "cut and drastically
// simplify all of the big costers like heads, but only if the phone needs
// the room"). The page and a builder together did not fit on an iPhone
// even with one builder (Alex's log, build 1400: memory short 0.3 s after
// it began, the page gone 11 s later).
//
// AND THE CARD'S TIME ON A FRAME. A step up is more for the graphics card
// to do on every frame too - the pictures round the game finer, more of the
// men's lettering whole - and a phone whose card can't do it all in a
// sixtieth of a second at a step draws every frame from then to the final
// late. (Alex's iPhone 16 Pro Max, 2026-12-19, build 1106: the top step 134 s
// in, the card 18.5 ms a frame there, its frames 20 ms apart; a picture of
// fewer pixels no faster - "not its pixels" - so it stayed that way for the
// rest of the game; and in his game before it, 17.5 ms, the same. The frame's
// pixels were the same a step below: what the step added was its pictures
// and lettering.) Where the picture's own governor finds the card what keeps
// frames apart and fewer pixels no help (see resolution.ts notPixels), a step
// down - on trial: kept, and the step not climbed to again on this device for
// a few days, only if the card's time on a frame came down for it; if not,
// what the card is slow on is not its detail - back up at the next quiet
// moment, and no step down for the card again this game.
//
// AND THE PHONE'S MEMORY, AS FOUND. A step up that leaves the browser short
// of memory, or a step the page was let go of on, is more than this phone
// has room for (Ben's iPhone 15, 2026-12-20, build 0501: the game built
// whole first, nothing beside the page, and the page gone 6 s into its 3D
// at the step a game begins on, every man's head with depth made at once
// as the pregame show gave way to the game; at the step above the lean one
// short of memory 1 s after each climb to it in the games before). So the
// highest step the memory held is kept on the device a few days, as the
// card's is: a game there begins no higher (the lean step, if that is all
// it held) and climbs no higher - not a death or a run of the browser short
// to find it again each game. (Short with a game being built beside the
// page: the builder's, not the step's.)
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
	// Heads with depth made and drawn (see faces.ts deepNext): false, every
	// man's head as it was drawn before they had depth.
	deepHeads: boolean;
	// The crowd as the people rendered in Blender (see fanPictures.ts - the
	// stands' put together on the card, bowlGl.ts; the courtside seats',
	// arena.ts; the scorer's table's) and each with a face of his own (see
	// crowdFaces.ts) - or painted, a head of skin each: nothing of the
	// crowd's pictures fetched, put together, painted or waited for.
	crowd: boolean;
};
// (A picture as wide as a frame at a broadcast's shape: no finer than the
// frame could ever show it - see gpu/cardSize.ts.)
const WIDEST = 16 / 9;
const acrossFor = (frame: number) => Math.ceil(Math.sqrt(frame * WIDEST));
const PHONE_FRAME = 0.8e6;
const COMPUTER_FRAME = 2.6e6;
// (The lean step: see above.)
export const LEAN_STEP: DetailStep = {
	pictures: 512,
	frame: 0.6e6,
	lettering: 0,
	deepHeads: false,
	crowd: false,
};
export const PHONE_STEPS: readonly DetailStep[] = [
	LEAN_STEP,
	{ pictures: 640, frame: 0.6e6, lettering: 1, deepHeads: true, crowd: true },
	{ pictures: 896, frame: 0.7e6, lettering: 1, deepHeads: true, crowd: true },
	{
		pictures: acrossFor(PHONE_FRAME),
		frame: PHONE_FRAME,
		lettering: 2,
		deepHeads: true,
		crowd: true,
	},
];
// (The step a game begins on when nothing needs the room: the one above
// the lean step, where there is one.)
const begunAtOf = (steps: readonly DetailStep[]) =>
	steps[0]!.deepHeads ? 0 : 1;
const begunAt = (l: Ladder) => Math.min(begunAtOf(l.steps), l.memTop);
// (The highest step it may climb to: what its card and its memory hold.)
const topOf = (l: Ladder) => Math.min(l.cardTop, l.memTop);
// (A computer's: its lean step only ever a clip's - see CLIPS - and one
// top step, as it always drew.)
export const COMPUTER_STEPS: readonly DetailStep[] = [
	{ ...LEAN_STEP, frame: COMPUTER_FRAME },
	{
		pictures: acrossFor(COMPUTER_FRAME),
		frame: COMPUTER_FRAME,
		lettering: 2,
		deepHeads: true,
		crowd: true,
	},
];

// A step up only once the browser has not been short of memory for this
// long, nothing has been staged for it as long (no game's builder, no heads
// being made - see held.ts workersUp), and the last step was this long ago.
export const CALM_MS = 20_000;

type Ladder = {
	steps: readonly DetailStep[];
	// A phone's: to the lean step when it needs the room (a game built
	// beside the page) - a computer's only for a clip.
	needs: boolean;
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
	// THE CARD'S (see above): the highest step its card draws in time on
	// this device, as found; a step down made for it, on trial - when, from
	// which step, and the card's time on a frame there (ms, at so many
	// pixels), and its times since at the step below; and none again this
	// game, once one was no faster.
	cardTop: number;
	cardTrial?: {
		at: number;
		was: number;
		ms: number;
		px: number;
		after: number[];
	};
	cardStay: boolean;
	// THE MEMORY'S (see above): the highest step the phone's memory held,
	// as found.
	memTop: number;
};
// THE STEP FOUND TOO MUCH FOR THE CARD ON THIS DEVICE, kept a few days (as
// the picture's pixels are - see resolution.ts ceilKept): a phone's next
// game climbs no higher than the step below it, not a quarter of a game of
// late frames to find it again each time. (Kept with the steps' count: a
// ladder of other steps, a later build's, begins with none found.)
const CARD_KEY = "court3dDetailCard";
const CARD_KEEP_MS = 3 * 24 * 3600 * 1000;
const cardTopKept = (steps: readonly DetailStep[]): number => {
	const top = steps.length - 1;
	try {
		const kept = JSON.parse(localStorage.getItem(CARD_KEY) ?? "null") as {
			top?: unknown;
			of?: unknown;
			at?: unknown;
		} | null;
		if (
			kept &&
			typeof kept.top === "number" &&
			kept.of === steps.length &&
			typeof kept.at === "number" &&
			Date.now() - kept.at < CARD_KEEP_MS
		) {
			return Math.max(begunAtOf(steps), Math.min(top, kept.top));
		}
	} catch {
		// (No storage: none kept.)
	}
	return top;
};
const cardTopKeep = (l: Ladder) => {
	try {
		localStorage.setItem(
			CARD_KEY,
			JSON.stringify({ top: l.cardTop, of: l.steps.length, at: Date.now() }),
		);
	} catch {
		// (No storage: kept for this page only.)
	}
};
// THE STEP FOUND TOO MUCH FOR THE PHONE'S MEMORY (see above), kept as the
// card's is - with why, and when.
const MEM_KEY = "court3dDetailMemory";
const MEM_KEEP_MS = 7 * 24 * 3600 * 1000;
type MemKept = { top: number; of: number; at: number; why: string };
const memKept = (steps: readonly DetailStep[]): MemKept | undefined => {
	try {
		const kept = JSON.parse(
			localStorage.getItem(MEM_KEY) ?? "null",
		) as Partial<MemKept> | null;
		if (
			kept &&
			typeof kept.top === "number" &&
			kept.of === steps.length &&
			typeof kept.at === "number" &&
			Date.now() - kept.at < MEM_KEEP_MS
		) {
			return {
				top: Math.max(0, Math.min(steps.length - 1, kept.top)),
				of: kept.of,
				at: kept.at,
				why: typeof kept.why === "string" ? kept.why : "",
			};
		}
	} catch {
		// (No storage: none kept.)
	}
	return undefined;
};
const memTopKept = (steps: readonly DetailStep[]): number =>
	memKept(steps)?.top ?? steps.length - 1;
// A step found too much for the memory here (`at`: which; `why`: how it was
// found): kept, the ladder now on its way no higher. A phone's only, and
// never the lean step (nothing under it).
const memTooMuch = (at: number, why: string) => {
	if (at <= 0 || !(ladder ? ladder.needs : coarseHere())) {
		return;
	}
	const steps = ladder?.steps ?? PHONE_STEPS;
	const top = Math.min(memTopKept(steps), at - 1);
	if (ladder) {
		ladder.memTop = Math.min(ladder.memTop, top);
	}
	try {
		localStorage.setItem(
			MEM_KEY,
			JSON.stringify({ top, of: steps.length, at: Date.now(), why }),
		);
	} catch {
		// (No storage: kept for this page only.)
	}
	logLine(
		`detail step ${at + 1} of ${steps.length} too much for this phone's memory (${why}): a game here begins at step ${Math.min(begunAtOf(steps), top) + 1} and climbs no higher for a while`,
	);
};
// THE PAGE GONE WITH A GAME UP AT A STEP (`at`, as the note kept while it
// was up has it - see buildFirst.ts): the step too much for the memory.
// (undefined: a note kept by a build before the step was - the step a game
// begins on when nothing is built beside it, as every game there did.)
export const detailPageGone = (at: number | undefined) => {
	memTooMuch(
		at ?? begunAtOf(ladder?.steps ?? PHONE_STEPS),
		"the page went there",
	);
};

let ladder: Ladder | undefined;
let listening = false;
const ladderHere = (): Ladder => {
	if (!listening) {
		listening = true;
		onMemoryShort(() => stepDown());
	}
	if (!ladder) {
		const phone = coarseHere();
		const steps = phone ? PHONE_STEPS : COMPUTER_STEPS;
		const memTop = phone ? memTopKept(steps) : steps.length - 1;
		ladder = {
			steps,
			needs: phone,
			at: Math.min(begunAtOf(steps), memTop),
			changedAt: performance.now(),
			shortAt: -Infinity,
			stagedAt: -Infinity,
			moved: false,
			changes: 0,
			cardTop: phone ? cardTopKept(steps) : steps.length - 1,
			cardStay: false,
			memTop,
		};
	}
	return ladder;
};

// A CLIP ON THE PAGE - a highlight played on its own, a play picked from a
// list, a recap's game (a court to a line: see Court3D's `until`): drawn at
// the lean step from its first frame to its last, on every device. A clip is
// a few seconds of a game, tapped to be seen now, and most of what a game's
// start makes is what it is never on long enough to need: every man's head
// with depth (a worker making them for the length of a game), his lettering
// whole, the pictures round the court at their finest. All of it made and
// sent the card before its first frame, or meanwhile, in the clip's own
// frames. So a clip is drawn plainly, as a phone that needs the room draws
// a game (Alex, 2026-12-17: highlights and game recaps "the extremely
// coarsened versions so then they load incredibly quickly") - and never
// stepped up while it is on: a step up sends the card its pictures again,
// in the middle of the play. (Said by each clip's court as it comes up;
// the call that comes back, once it is gone.)
let clips = 0;
export const clipLean = (): (() => void) => {
	clips += 1;
	const l = ladderHere();
	if (l.at > 0 && !l.steps[0]!.deepHeads) {
		moveTo(l, 0, performance.now(), "a clip");
	}
	let done = false;
	return () => {
		if (!done) {
			done = true;
			clips -= 1;
		}
	};
};
// (Whether there is a lean step to go to, and a clip on it.)
const clipNow = (l: Ladder) => clips > 0 && !l.steps[0]!.deepHeads;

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
// WHETHER A PHONE IS LEAN NOW (see above): a game being built - from the
// moment it is asked for, before the court's first frame (the heads of a
// game's start asked for with its page) - or at its lean step while a game
// is drawn (its frames reading the ladder). Anything else on a page (a
// player's gear, a picture of a team) is drawn as it always is.
const LIVE_MS = 2000;
// (When a game's frame last read the ladder; and how many games' courts are
// up - from before their first frame, the heads of the pregame show asked
// for meanwhile: see detailFromBottom.)
let frameAt = -Infinity;
let gamesUp = 0;
export const leanNow = (): boolean => {
	const l = ladderHere();
	return (
		clipNow(l) ||
		(l.needs &&
			!l.steps[0]!.deepHeads &&
			(buildingNow() ||
				(!l.steps[l.at]!.deepHeads &&
					(gamesUp > 0 || performance.now() - frameAt < LIVE_MS))))
	);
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
	!s.deepHeads
		? `lean: heads as drawn, lettering from its small copy, the crowd painted, pictures ${s.pictures} px across`
		: `pictures ${s.pictures} px across, frames ${(s.frame / 1e6).toFixed(2)} million pixels, lettering whole from ${s.lettering === 2 ? "a quarter" : "half"} size`;
// (Told of each step taken: see faces.ts, its heads with depth held or
// made again.)
const onChange: (() => void)[] = [];
export const onDetailChange = (fn: () => void): (() => void) => {
	onChange.push(fn);
	return () => {
		const i = onChange.indexOf(fn);
		if (i >= 0) {
			onChange.splice(i, 1);
		}
	};
};
function moveTo(l: Ladder, at: number, now: number, why: string) {
	l.at = at;
	l.changedAt = now;
	l.moved = true;
	l.changes += 1;
	// (A step down for the card on trial is judged on the card's times at
	// the step it went to: a step for anything else meanwhile, and there is
	// nothing to judge it on.)
	l.cardTrial = undefined;
	logLine(
		`detail step ${at + 1} of ${l.steps.length} (${describe(l.steps[at]!)}): ${why}`,
	);
	for (const fn of onChange.slice()) {
		fn();
	}
}
// (Short of memory, or the page over its budget: a step down, at once -
// its pictures sent again smaller at the next frame. Short of memory: to
// the bottom, the lean step on a phone.)
const stepDown = (why = "the browser short of memory", bottom = true) => {
	const l = ladderHere();
	const now = performance.now();
	l.shortAt = now;
	// (The browser short at a step with no game being built beside it, a
	// game up: the step too much for this phone - see above.)
	if (bottom && l.needs && gamesUp > 0 && l.at > 0 && !buildingNow()) {
		memTooMuch(l.at, "the browser short of memory there");
	}
	// (A computer's lean step a clip's alone.)
	const floor = l.needs ? 0 : begunAt(l);
	if (l.at > floor) {
		moveTo(l, bottom ? floor : l.at - 1, now, why);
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
			stepDown(
				`the page over its budget by ${Math.round(-room / 2 ** 20)} MB`,
				false,
			);
		}
	}
	return room;
};

// A GAME BEGUN ON THIS PAGE: from the bottom step again - a game's start,
// its staging, is when a phone is shortest of memory (the lean step under
// it if it is being built: see detailFrame; and under it, too, where that is
// all this phone's memory held - see above). What this gives back: the
// game's court gone.
export const detailFromBottom = (): (() => void) => {
	const l = ladderHere();
	const now = performance.now();
	gamesUp += 1;
	let gone = false;
	const done = () => {
		if (!gone) {
			gone = true;
			gamesUp -= 1;
		}
	};
	if (l.needs && l.memTop < begunAtOf(l.steps)) {
		const kept = memKept(l.steps);
		logLine(
			`detail: this phone's memory held no more than step ${l.memTop + 1} of ${l.steps.length}${kept ? ` (found ${new Date(kept.at).toISOString().slice(0, 16)}Z: ${kept.why})` : ""}`,
		);
	}
	l.changedAt = now;
	// (The card judged again this game: see above.)
	l.cardTrial = undefined;
	l.cardStay = false;
	const at = clipNow(l) || (l.needs && buildingNow()) ? 0 : begunAt(l);
	if (l.at !== at) {
		moveTo(l, at, now, clipNow(l) ? "a clip begun" : "a game begun");
	}
	return done;
};

// EACH FRAME: a step up if there is room for it and the moment is quiet
// (`quiet`: a dead ball, a break, black). True if the pictures already on
// the card are to be sent again now, at the step it is on (see
// gpu/cardSize.ts picturesAgain) - and the step after a step down, too.
export const detailFrame = (now: number, quiet: boolean): boolean => {
	const l = ladderHere();
	frameAt = performance.now();
	if (workersUpAs("builder") > 0 || workersUpAs("heads") > 0) {
		l.stagedAt = now;
	}
	// A game being built beside the page: the lean step, at once.
	const building = buildingNow();
	if (building) {
		l.stagedAt = now;
		if (l.needs && l.at > 0 && !l.steps[0]!.deepHeads) {
			moveTo(l, 0, now, "a game being built beside the page");
		}
	}
	const roomLeft = roomNow(now);
	if (
		quiet &&
		!clipNow(l) &&
		l.at < topOf(l) &&
		!l.cardTrial &&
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

// THE CARD WHAT KEEPS FRAMES APART, and a picture of fewer pixels no help
// (see resolution.ts notPixels): `ms` its time on a whole frame then, at
// `px` pixels. A step down, at once - its pictures sent again at the next
// frame - on trial (see above). Not below where a game begins (the lean
// step is for a phone short of memory), not while one is on trial, and not
// again this game once one was no faster.
export const detailCardSlow = (now: number, ms: number, px: number) => {
	const l = ladderHere();
	if (l.cardStay || l.cardTrial || clipNow(l) || l.at <= begunAt(l)) {
		return;
	}
	const was = l.at;
	moveTo(
		l,
		was - 1,
		now,
		`the card ${ms.toFixed(1)} ms a frame at the step above, fewer pixels no faster`,
	);
	l.cardTrial = { at: now, was, ms, px, after: [] };
};
// A step down for the card judged on so many of its times on a whole frame
// at the step it went to (each looked at every few seconds - see
// gpu/scene.ts whole), from a while after it (its pictures sent again, the
// card settled), at the same pixels: kept if the card came down by this
// share of its time, or more. Judged by then on what there is.
const CARD_TRIAL_SETTLE_MS = 3000;
const CARD_TRIAL_READINGS = 3;
const CARD_TRIAL_MOST_MS = 30_000;
const CARD_FASTER = 0.08;
// The card's time on a whole frame just drawn (ms), at so many pixels -
// now and then, as gpu/scene.ts looks at it.
export const detailCardReading = (now: number, ms: number, px: number) => {
	const l = ladderHere();
	const tr = l.cardTrial;
	if (!tr || now - tr.at < CARD_TRIAL_SETTLE_MS) {
		return;
	}
	if (Math.abs(px - tr.px) <= tr.px * 0.03) {
		tr.after.push(ms);
	}
	if (
		tr.after.length < CARD_TRIAL_READINGS &&
		now - tr.at < CARD_TRIAL_MOST_MS
	) {
		return;
	}
	l.cardTrial = undefined;
	const after =
		tr.after.length > 0
			? tr.after.reduce((a, b) => a + b, 0) / tr.after.length
			: undefined;
	// (None at its pixels: the picture made finer meanwhile - the card had
	// the time for it - or coarser, and nothing to say.)
	const faster =
		after !== undefined ? tr.ms - after >= tr.ms * CARD_FASTER : px > tr.px;
	const said =
		after !== undefined
			? `the card ${after.toFixed(1)} ms a frame a step down, ${tr.ms.toFixed(1)} at it`
			: `the picture ${px > tr.px ? "finer" : "coarser"} since`;
	if (faster) {
		l.cardTop = Math.min(l.cardTop, tr.was - 1);
		cardTopKeep(l);
		logLine(
			`detail step ${tr.was + 1} of ${l.steps.length} too much for the card here, not climbed to again on this device for a while (${said})`,
		);
	} else {
		l.cardStay = true;
		logLine(
			`detail: the card no faster a step down (${said}) - not its detail, back up at a quiet moment`,
		);
	}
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
		l.needs = phone;
		l.cardTop = phone ? cardTopKept(l.steps) : l.steps.length - 1;
		l.memTop = phone ? memTopKept(l.steps) : l.steps.length - 1;
		l.at = begunAt(l);
	},
	reset: () => {
		clips = 0;
		gamesUp = 0;
		frameAt = -Infinity;
		ladder = undefined;
		roomAt = -Infinity;
		room = Infinity;
	},
	// (What the card's step found is kept as: see CARD_KEY.)
	cardKey: CARD_KEY,
	memKey: MEM_KEY,
};
