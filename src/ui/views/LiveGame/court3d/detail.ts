import { qualityHere, qualityLevel, type QualityLevel } from "./quality.ts";
import { besideHere, coarseHere } from "./here.ts";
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
// the phone goes straight to it, and draws the game plainly - his
// lettering from its small copy only, the pictures round the game coarser
// still. (Its heads as every step's - see faces.ts HeadSet: a phone's
// heads with depth made a step at a time and kept on the device, a game's
// all drawn one way; whole ones not made while a game is built beside the page -
// see headsHeldNow.) Out of it as from any step: once nothing has been built and the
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
// down - on trial: kept, and the step not climbed to again this game, only
// if the card's time on a frame came down for it; if not, what the card is
// slow on is not its detail - back up at the next quiet moment, and no step
// down for the card again this game.
//
// AND EVERY GAME ON A PHONE BEGINS LEAN, AND CLIMBS ONLY AS IT PROVES IT
// HAS THE ROOM - IN THAT GAME. A step above the lean one began a game once
// (2026-12-17 to 12-20), and on Ben's iPhone 15 (build 0501, 2026-12-20)
// the page went 6 s into a game built whole first, nothing beside it, at
// that step, every man's head with depth made as the pregame show gave way
// to the game; the climbs to it in his games before short of memory a
// second after each. A step the browser ran short at was then kept on the
// device a week - and one bad moment would have held a phone with room to
// spare to the lean step for a week (Alex, 2026-12-20: not that). So none
// of it is kept: what a phone has room for is read live, game by game. A
// game begins at the lean step on every phone; a step up only on room read
// then (above, and the page's budget - see held.ts pageRoom); short of
// memory at a step with nothing built beside it, back to the lean step and
// no higher than the step below it for the rest of that game (short at the
// lean step itself, no step up at all - see ALONE_MS). The next
// game begins lean again with all of it to prove again. (Short with a game
// being built beside the page: the builder's, not the step's.) And the
// card's top the same: found in a game, for that game.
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
	// The lean step (see above): what a phone draws a game at while it needs
	// the room, and every clip on every device.
	lean: boolean;
	// The crowd each with a face of his own (see crowdFaces.ts), made for it
	// and waited for. (Who they are and what they are drawn from is the same
	// at every step: the people rendered in Blender - see bowlGl.ts
	// sheetWanted, gpu/courtsidePeople.ts.)
	crowd: boolean;
	// A GAME DRAWN PLAINLY, a phone's at every step (Alex, 2026-12-22: "how
	// barren can we possibly make 3d on phones"): the men not reflected in
	// the floor; the photographers without their cameras. (A scene of its own
	// - a man at a podium, filling the picture - as it was.)
	plain: boolean;
	// HOW A MAN'S HEAD IS MADE IN A GAME FOR WHILE HE IS CLOSE: whole, as fine
	// as a picture full of him can show; or small, a phone's (see headGeo.ts
	// HEAD_SMALL). From any further off he is drawn as his cast, on every
	// device (see headCast.ts): from the broadcast's camera the two look the
	// same (a head there is under 16 px round, mostly under 9), and a cast is
	// a thousandth of the memory, half the work for the card, and in long
	// before a whole head. (Whole, all of them were 60 of the 175 MB a phone's
	// game held, 77 of a computer's - Alex, 2026-12-22, for phones and then
	// for computers: light heads, full ones up close. A scene of its own:
	// whole.)
	close: "whole" | "small";
	// How many times the court's own picture may be read along the slant it
	// is seen at, for one pixel (see gpu/gl.ts readAslant).
	aslant: number;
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
	lean: true,
	crowd: false,
	plain: true,
	close: "small",
	aslant: 4,
};
// AND THE BAREST, UNDER ALL OF THEM: a phone whose game had to be let go of
// for want of memory with nothing built beside it, at the lean step already
// (see buildFirst.ts A BREATHER) - or whose page went so (THE PAGE GONE). What is round the game a quarter of the lean
// step's pictures, the frame two thirds of its pixels; the court and the men
// as they were. For as long as the page is open: what it was short of the room
// for - the league it has open, mostly - is there till then.
export const BARE_STEP: DetailStep = {
	...LEAN_STEP,
	pictures: 256,
	frame: 0.4e6,
};
export const PHONE_STEPS: readonly DetailStep[] = [
	LEAN_STEP,
	{
		pictures: 640,
		frame: 0.6e6,
		lettering: 1,
		lean: false,
		crowd: true,
		plain: true,
		close: "small",
		aslant: 4,
	},
	{
		pictures: 896,
		frame: 0.7e6,
		lettering: 1,
		lean: false,
		crowd: true,
		plain: true,
		close: "small",
		aslant: 4,
	},
	{
		pictures: acrossFor(PHONE_FRAME),
		frame: PHONE_FRAME,
		lettering: 2,
		lean: false,
		crowd: true,
		plain: true,
		close: "small",
		aslant: 4,
	},
];
// THE QUALITY ITS OWNER HAS PICKED FOR THE DEVICE (Global Settings - see
// quality.ts). A level that climbs no steps: a phone's games at the lean step to
// their end, or at the barest (`barest`) - and a computer's at a step of its own,
// half its top's frame or a third of it.
const COMPUTER_LEAN: DetailStep = {
	...LEAN_STEP,
	pictures: acrossFor(1.3e6),
	frame: 1.3e6,
	crowd: true,
	aslant: 8,
};
const COMPUTER_BARE: DetailStep = {
	...COMPUTER_LEAN,
	pictures: acrossFor(0.9e6),
	frame: 0.9e6,
};
const stepsHere = (phone: boolean): readonly DetailStep[] => {
	const { detail } = qualityHere();
	return phone
		? PHONE_STEPS
		: detail === "lean"
			? [COMPUTER_LEAN]
			: detail === "bare"
				? [COMPUTER_BARE]
				: besideHere()
					? BESIDE_STEPS
					: COMPUTER_STEPS;
};
// (The step a game begins on: a phone's lean step - see above - and a
// computer's top, its lean step only ever a clip's.)
const begunAt = (l: Ladder) => (l.needs ? 0 : l.steps.length - 1);
// (The first step above the lean one, where there is one: the lowest a
// step down for the card goes - the lean step is for memory.)
const aboveLean = (l: Ladder) => (l.steps[0]!.lean ? 1 : 0);
// (The highest step it may climb to this game: what its card and its
// memory have held in it.)
// (Several games up at once on a phone: all of them at the step they begin
// on, the plainest - see poseBeat.ts.)
const topOf = (l: Ladder) =>
	l.needs && (gamesUp > 1 || bare || qualityHere().detail !== "climbs")
		? begunAt(l)
		: Math.min(l.cardTop, l.memTop);
// (A computer's: its lean step only ever a clip's - see CLIPS - and one
// top step, as it always drew.)
export const COMPUTER_STEPS: readonly DetailStep[] = [
	{
		...LEAN_STEP,
		frame: COMPUTER_FRAME,
		plain: false,
		close: "whole",
		aslant: 8,
	},
	{
		pictures: acrossFor(COMPUTER_FRAME),
		frame: COMPUTER_FRAME,
		lettering: 2,
		lean: false,
		crowd: true,
		plain: false,
		close: "whole",
		aslant: 8,
	},
];

// ONE OF SEVERAL GAMES UP AT ONCE on a computer, on a thread and a card of its
// own (see courtHost.ts): its picture a quarter of the page or less, and all
// of what it draws with held again for each - the pictures round the game no
// finer than that can show, a man's head up close made as a phone's (whose
// picture of him is as many pixels across).
export const BESIDE_STEPS: readonly DetailStep[] = COMPUTER_STEPS.map(
	(step) => ({
		...step,
		pictures: Math.min(step.pictures, 1280),
		close: "small",
	}),
);

// A step up only once the browser has not been short of memory for this
// long, nothing has been staged for it as long (no game's builder, no heads
// being made - see held.ts workersUp), and the last step was this long ago.
export const CALM_MS = 20_000;

type Ladder = {
	// (The quality it is for: another picked, another ladder for the next game.)
	quality: QualityLevel;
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
	// THE CARD'S (see above): the highest step its card draws in time in
	// this game, as found; a step down made for it, on trial - when, from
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
	// THE MEMORY'S (see above): the highest step the phone's memory has
	// held in this game, as found - none kept past it.
	memTop: number;
};
// (What a build before 2026-12-20 kept on the device of the steps found too
// much for its card, and its memory: read no more - nothing is carried from
// game to game - and taken off the device once.)
const KEPT_ONCE = ["court3dDetailCard", "court3dDetailMemory"];
const forgetKept = () => {
	try {
		for (const k of KEPT_ONCE) {
			localStorage.removeItem(k);
		}
	} catch {
		// (No storage: nothing kept.)
	}
};
// A STEP FOUND TOO MUCH FOR THE MEMORY IN THIS GAME (`at`): no higher than
// the one below it for the rest of it - or than the lean step, if it was
// that one (nothing under it). A phone's only.
const memTooMuch = (l: Ladder, at: number, why: string) => {
	const top = Math.max(0, at - 1);
	if (!l.needs || l.memTop <= top) {
		return;
	}
	l.memTop = top;
	logLine(
		`detail step ${at + 1} of ${l.steps.length} too much for the memory this game (${why}): no higher than step ${top + 1} till it ends`,
	);
};
// SHORT AT THE LEAN STEP ITSELF, nothing built beside the game and its start
// long over: the game alone, as plain as it gets, is all the phone has room
// for. A step up from there 21 s later, calm by then, was a second's freeze
// making its pictures, the browser short again within two seconds, and all
// of them thrown away (Ben's iPhone 15, 2026-12-22). (The game's own start,
// or a builder only just gone: those were what it was short for.)
const ALONE_MS = 10_000;

let ladder: Ladder | undefined;
let listening = false;
const ladderHere = (): Ladder => {
	if (!listening) {
		listening = true;
		onMemoryShort(() => stepDown());
	}
	const quality = qualityLevel();
	if (!ladder || (ladder.quality !== quality && gamesUp === 0)) {
		const phone = coarseHere();
		const steps = stepsHere(phone);
		forgetKept();
		ladder = {
			quality,
			steps,
			needs: phone,
			at: phone ? 0 : steps.length - 1,
			changedAt: performance.now(),
			shortAt: -Infinity,
			stagedAt: -Infinity,
			moved: false,
			changes: 0,
			cardTop: steps.length - 1,
			cardStay: false,
			memTop: steps.length - 1,
		};
	}
	return ladder;
};

// A CLIP ON THE PAGE - a highlight played on its own, a play picked from a
// list, a recap's game (a court to a line: see Court3D's `until`): drawn at
// the lean step from its first frame to its last, on every device. A clip is
// a few seconds of a game, tapped to be seen now, and most of what a game's
// start makes is what it is never on long enough to need: his lettering
// whole, the pictures round the court at their finest. All of it made and sent the
// card before its first frame, or meanwhile, in the clip's own frames. So a
// clip is drawn plainly, as a phone that needs the room draws a game (Alex,
// 2026-12-17: highlights and game recaps "the extremely coarsened versions
// so then they load incredibly quickly") - and never stepped up while it is
// on: a step up sends the card its pictures again, in the middle of the
// play. (Said by each clip's court as it comes up; the call that comes
// back, once it is gone.)
let clips = 0;
export const clipLean = (): (() => void) => {
	clips += 1;
	const l = ladderHere();
	if (l.at > 0 && l.steps[0]!.lean) {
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
// (For a court on a thread of its own to be told: see far/besides.ts.)
export const clipsUp = () => clips > 0;
// (Whether there is a lean step to go to, and a clip on it.)
const clipNow = (l: Ladder) => clips > 0 && l.steps[0]!.lean;

// (At the barest from now on, or not: see BARE_STEP.)
let bare = false;
export const detailBare = (on: boolean) => {
	if (on === bare) {
		return;
	}
	bare = on;
	const l = ladderHere();
	if (l.needs) {
		moveTo(l, 0, performance.now(), on ? "as bare as it gets" : "as it was");
	}
};
// (For a court on a thread of its own to be told: see far/besides.ts.)
export const detailBareNow = () => bare;
// (So for as long as its owner has it so: see THE QUALITY above.)
const barest = (l: Ladder) =>
	l.needs && (bare || qualityHere().detail === "bare");

// The step now.
export const detailNow = (): DetailStep => {
	const l = ladderHere();
	return barest(l) ? BARE_STEP : l.steps[l.at]!;
};
// The top step, here (what is made once and kept, whatever the step - see
// gpu/cardSize.ts pictureMostTop).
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
			l.steps[0]!.lean &&
			(buildingNow() ||
				(l.steps[l.at]!.lean &&
					(gamesUp > 0 || performance.now() - frameAt < LIVE_MS))))
	);
};

// WHETHER WHOLE HEADS STILL TO BE MADE WAIT NOW (see faces.ts deepNext), on a
// phone: a game being built beside the page (a builder up or about to be: a few
// hundred MB of the tab while it works). Not the casts everyone is drawn as
// (some 20 KB, a fortieth of a second's making or so), nor those kept on the
// device already (see faces.ts castFor), nor the one man the picture is about to
// be in close on. Not the lean step itself: a phone
// begins every game at it, and a game's heads waited for there were never made
// on a phone that stayed at it - every head drawn flat all game (Alex,
// 2026-12-21). Nor a clip: they waited there while a head was a few MB of the
// page and two seconds of a phone's making, and so no clip or recap on a phone
// ever had one (Alex, 2026-12-23: "3d heads on all 3d gameplay") - a small
// one is a few pieces between the clip's frames (see headGeo.ts HEAD_SMALL).
export const headsHeldNow = (): boolean => {
	const l = ladderHere();
	return l.needs && l.steps[0]!.lean && buildingNow();
};
// AND THOSE MADE AHEAD FOR ANOTHER GAME (see faces.ts headAhead), on a phone:
// while a game is on, its frames before them. (Not a clip: the next one's men
// are a few seconds off.)
export const headsAheadHeldNow = (): boolean =>
	ladderHere().needs && gamesUp > 0 && clips === 0;

// (Which step, of how many: for the log and the meter
// - the court's own thread's, while it is on one: see far/besides.ts.)
let there: { at: number; of: number } | undefined;
export const tellDetail = (d: { at: number; of: number } | undefined) => {
	const was = there?.at;
	there = d;
	if (d?.at !== was) {
		for (const fn of onChange.slice()) {
			fn();
		}
	}
};
export const detailAt = (): { at: number; of: number } => {
	if (there) {
		return there;
	}
	const l = ladderHere();
	return { at: l.at, of: l.steps.length };
};
// How many times it has stepped, up or down (a scene keeps the count it
// last saw, to send its own again - see gpu/scene.ts).
export const detailChanges = (): number => ladderHere().changes;

const describe = (s: DetailStep) =>
	s.lean
		? `lean: lettering from its small copy, pictures ${s.pictures} px across`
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
		`detail step ${at + 1} of ${l.steps.length} (${describe(barest(l) ? BARE_STEP : l.steps[at]!)}): ${why}`,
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
	// game up: the step too much for this game - see above.)
	if (
		bottom &&
		gamesUp > 0 &&
		!buildingNow() &&
		(l.at > 0 || now - Math.max(l.stagedAt, l.changedAt) >= ALONE_MS)
	) {
		memTooMuch(l, l.at, "the browser short of memory there");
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
// its staging, is when a phone is shortest of memory - with all it may
// climb to to be proven again in it (see above). What this gives back: the
// game's court gone.
// AND ONCE IT IS GONE, BACK AT THE STEP A GAME BEGINS ON: what is made for
// the next game before its first frame - its building, the people on the
// floor and at the table, its pregame show - made for the step it begins
// at, not the one the game before climbed to. Left at the step it was at,
// a game after one that had climbed asked for the courtside crowd's
// pictures as its arena went up (three of 2048 x 1125, 28 MB of the page)
// and held them through its plain start, never read (Alex's iPhone 16 Pro
// Max, build 1198: pictures 28-30 MB through the first 25 s of every game
// after a climbed one, 1-4 MB after the others).
export const detailFromBottom = (): (() => void) => {
	const l = ladderHere();
	const now = performance.now();
	gamesUp += 1;
	let gone = false;
	const done = () => {
		if (!gone) {
			gone = true;
			gamesUp -= 1;
			const at = begunAt(l);
			if (gamesUp === 0 && !clipNow(l) && l.at !== at) {
				moveTo(l, at, performance.now(), "its game gone");
			}
		}
	};
	l.changedAt = now;
	// (The card and the memory judged again this game: see above.)
	l.cardTrial = undefined;
	l.cardStay = false;
	l.cardTop = l.steps.length - 1;
	l.memTop = l.steps.length - 1;
	const at = clipNow(l) ? 0 : begunAt(l);
	if (l.at !== at) {
		moveTo(l, at, now, clipNow(l) ? "a clip begun" : "a game begun");
	}
	return done;
};

// HEADS WITH DEPTH STILL TO COME (see faces.ts): a phone's game climbs no
// step while any are - its heads before its finer pictures. A step up first
// and the page's budget had no room left for them (see faces.ts pacedOut):
// none made from then on, the game's heads drawn flat to its end.
let headsToCome = (): number => 0;
export const headsComingBy = (f: () => number) => {
	headsToCome = f;
};

// EACH FRAME: a step up if there is room for it and the moment is quiet
// (`quiet`: a dead ball, a break, black). True if the pictures already on
// the card are to be sent again now, at the step it is on (see
// gpu/cardSize.ts picturesAgain) - and the step after a step down, too.
export const detailFrame = (now: number, quiet: boolean): boolean => {
	const l = ladderHere();
	frameAt = performance.now();
	if (
		workersUpAs("builder") > 0 ||
		workersUpAs("heads") > 0 ||
		(l.needs && headsToCome() > 0)
	) {
		l.stagedAt = now;
	}
	// A game being built beside the page: the lean step, at once.
	const building = buildingNow();
	if (building) {
		l.stagedAt = now;
		if (l.needs && l.at > 0 && l.steps[0]!.lean) {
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
	if (
		!l.needs ||
		l.cardStay ||
		l.cardTrial ||
		clipNow(l) ||
		l.at <= aboveLean(l)
	) {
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
		logLine(
			`detail step ${tr.was + 1} of ${l.steps.length} too much for the card here, not climbed to again this game (${said})`,
		);
	} else {
		l.cardStay = true;
		logLine(
			`detail: the card no faster a step down (${said}) - not its detail, back up at a quiet moment`,
		);
	}
};

// (Whether the card's time is waited for by that trial: looked at soon - see
// gpu/scene.ts lookAfter.)
export const detailCardLooking = (now: number): boolean => {
	const tr = ladderHere().cardTrial;
	return !!tr && now - tr.at >= CARD_TRIAL_SETTLE_MS;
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
		l.cardTop = l.steps.length - 1;
		l.memTop = l.steps.length - 1;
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
	// (What builds before kept on the device: see KEPT_ONCE.)
	keptOnce: KEPT_ONCE,
};
