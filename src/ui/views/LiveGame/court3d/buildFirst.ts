import {
	detailAt,
	detailBare,
	detailBareNow,
	onDetailChange,
} from "./detail.ts";
import { pageLost } from "./quality.ts";
import { besideRoom } from "./builderRoom.ts";
import { workersUpAs } from "./held.ts";
import { coarseHere } from "./here.ts";
import {
	fullsLately,
	memoryShort,
	watchMemory,
	whenMemoryEases,
} from "./memory.ts";
import { makePageNote } from "./pageNote.ts";
import { logLine } from "./runLog.ts";
import { twoGames } from "./severalGames.ts";

// A PHONE BUILDS ENOUGH OF A GAME TO START ON BEFORE ITS 3D COMES UP. The
// two heaviest things a 3D game does are its picture made ready on the page
// and the builder staging the game (see stageCourt.ts), and at the same
// moment they were what an iPhone 15 let go of the page over, about a second
// after its builder began (Ben's logs, 12-18). So on a phone one follows the
// other: first the part the page is on, nothing of the 3D on the page (see
// Court3D's useBuiltFirst, stageCourt.ts stageFirst); then the picture made
// ready, no builder up; then the rest of the game, one builder beside the
// picture, several parts laid out and then played out in turns (stageCourt.ts
// inTurn), the men's heads with depth waiting till it is done (detail.ts
// headsHeldNow).
//
// The two at once hold less than the two builders a game was built whole with
// before its picture came up (2026-12-22, the phone's memory check on
// GitHub's machine: see tools/court3d-memory/budget.ts PLAIN_LINES) - and
// held on Alex's iPhone and on Ben's iPhone 15 before every phone had it. One
// whose page went with both up all the same (see THE PAGE GONE, below) never has
// both, from its very next game on, for a day: the two take turns (see NO ROOM
// FOR THE TWO). (Only the waits are different: nothing it draws is - Alex,
// 2026-12-20.)
//
// A computer plays at once, as ever.

// THE PAGE GONE IN A 3D GAME: a 3D picture up on it, the page visible, and
// the page not left, hidden or loaded again - iOS let go of it for its
// memory. Told by a note kept on the device while a picture is up (UP_KEY),
// found still there by the page that comes up after: said in the log, with
// the step of detail it was drawn at then - and whether a builder was up
// beside the picture: no room for the two at once (see above) - or several
// games' pictures: one at a time then, for a day (see severalGames.ts).
// ONE THING AT A TIME, THE BIGGEST FIRST: a builder is some 150-200 MB beside
// the picture, so with one up it was the builder.
//
// GONE WITH ONE PICTURE ALONE: as bare as it gets while this page is open
// (detail.ts BARE_STEP) - and its frames still worked out on a thread of their
// own, however often it goes. They went to the page's for a day once, and it was
// the worse of the two: a thread put down gives back all its game made, and what
// a game makes on the page stays there - its compiled code, its canvases. After
// one Key Plays game left, a college league open, WebKit's own memory was some
// 760 MB so, 500 to 580 with the thread. So the phone was over Safari's line from
// its second game on, the whole page stopped three or four times a second for its
// memory cleared through, and nothing worked out ahead to show meanwhile: 21-30
// frames a second (Alex's iPhone, log 6ZEEYZKP, 2026-12-29). What a page gone
// twice can still leave out is in quality.ts (AUTO).
//
// (GONE WITH NO PICTURE UP, a game still being built for one: builderRoom.ts.)
const UP_KEY = "court3dUp";
// (What builds before 2026-12-20 kept of a phone found to have run out:
// read no more, and taken off the device once.)
const RAN_OUT_KEY = "court3dBuildFirst";
// (Frames on the page's thread for a day, as builds before 2026-12-29 kept it
// after a page gone once: read no more. What a phone so found out about its
// room beside a builder was of a page holding every game before: found out
// again.)
const ON_PAGE_KEY = "court3dNoRoomAhead";
// (The same, kept later that day after a page gone twice: read no more.)
const ON_PAGE_AGAIN_KEY = "court3dNoRoomThread";
type UpNote = {
	what: string;
	step?: number;
	building?: boolean;
	games?: number;
	ahead?: boolean;
	bare?: boolean;
	// (How long it had been up, s, and how often the page's memory had been
	// cleared through in the 4 s before: an end that came on slowly, its memory
	// run out, or out of nowhere.)
	secs?: number;
	fulls?: number;
};
const upNoteOf = (kept: string): UpNote => {
	try {
		const v = JSON.parse(kept) as Partial<UpNote> | null;
		if (v && typeof v.what === "string") {
			return {
				what: v.what,
				step: typeof v.step === "number" ? v.step : undefined,
				building: v.building === true,
				games: typeof v.games === "number" ? v.games : undefined,
				ahead: v.ahead === true,
				bare: v.bare === true,
				secs: typeof v.secs === "number" ? v.secs : undefined,
				fulls: typeof v.fulls === "number" ? v.fulls : undefined,
			};
		}
	} catch {
		// (A note from before the step was kept: what it was, alone.)
	}
	return { what: kept };
};
let looked = false;
const lookForGone = () => {
	if (looked) {
		return;
	}
	looked = true;
	try {
		localStorage.removeItem(RAN_OUT_KEY);
		localStorage.removeItem(ON_PAGE_AGAIN_KEY);
		if (localStorage.getItem(ON_PAGE_KEY) !== null) {
			localStorage.removeItem(ON_PAGE_KEY);
			besideRoom.again();
		}
		const up = upNote.left();
		if (up !== undefined) {
			const note = upNoteOf(up);
			const several = (note.games ?? 1) > 1;
			if (several) {
				twoGames.noRoom();
			} else if (note.building) {
				pageLost();
				besideRoom.none();
			} else {
				pageLost();
				detailBare(true);
			}
			logLine(
				`the page before went with ${several ? `${note.games} 3D pictures` : "a 3D picture"} up (${note.what}${note.step !== undefined ? `, detail step ${note.step + 1}` : ""}${note.secs !== undefined ? `, ${note.secs} s after it came up, memory cleared through ${note.fulls ?? 0} times in the 4 s before` : ""}${several ? ": one at a time for a day" : note.building ? ", a builder beside it: games built a stretch at a time for a day" : `${note.bare ? ", as bare as it gets" : ""}${note.ahead ? ", its frames worked out ahead" : ""}: ${note.bare ? "still so" : "as bare as it gets"}`})`,
			);
		}
	} catch {
		// (Nowhere to keep it.)
	}
};

// Whether this device builds enough of a game first, and why - undefined:
// its 3D comes up at once.
export const buildFirstHere = (): string | undefined => {
	if (!coarseHere()) {
		return undefined;
	}
	lookForGone();
	return "every phone does";
};

// Whether this phone builds the rest of a game beside its picture: not for a
// while after its page went doing so.
export const buildsBesideHere = (): boolean => {
	lookForGone();
	return besideRoom.now();
};

// NO ROOM FOR THE TWO, SEEN WHILE THE PAGE IS STILL THERE. A phone's browser
// says it is short of memory (see memory.ts) well before iOS lets go of the
// page. For a few seconds that is a game's start, or a part come in - but a
// phone short of it this long with a builder up beside the picture is not
// going to ease while there is one: in the logs sent in 12-24 to 12-28, two
// games of some fifty were short for over half a minute so (65 s and 73 s), and
// both pages went. So it is taken for one whose page did: no builder beside a
// picture for a day - and, right now, none beside this one.
//
// THE TWO TAKE TURNS THEN. A stretch of the game built, to the end of a period;
// the builder put down, and the picture up on it; and at the end of that, in the
// break, the picture let go of, its doors shut across it, the next stretch built
// with nothing of the 3D on the page, and the picture back up where it was (see
// stageCourt.ts A STRETCH AT A TIME and besideNoMore, Court3D's useBuiltFirst).
// So nothing the page holds at once is any more than it was with all of the game
// built before there was a picture at all, as it was till 2027-01-01 - 25 to 49 s
// of an iPhone's with nothing to see - and the first of it is up in the time a
// quarter takes. What the picture held is had back within two seconds of it let
// go of (WebKit's own memory 1200 MB, 790 with the builder begun).
const TIGHT_MS = 10_000;
const TIGHT_LOOK_MS = 1000;
let tightFor = 0;
let tightAt = 0;
// (Said once for a picture, whether or not it was known before.)
let tightSaid = false;
const onNoRoom = new Set<() => void>();
export const whenNoRoomBeside = (fn: () => void): (() => void) => {
	onNoRoom.add(fn);
	return () => {
		onNoRoom.delete(fn);
	};
};
// A BREATHER: SHORT OF IT WITH NOTHING BEING BUILT. Nothing to stop then, and
// the picture as plain as a game's is drawn already (see detail.ts, back at the
// lean step the moment the browser is short): what is left to let go of is the
// picture itself, its thread and all it has compiled and made, and what is on
// the card - a quarter of a gigabyte. So all of it goes, at once, till the
// browser is no longer short, and it comes back where it was, its game kept on
// this device: barer than before (detail.ts BARE_STEP), its thread a fresh one.
// Only after so long short of it as no game of the logs was that went on: 24 s
// the longest with nothing built beside it, eased as the step came down. And
// not again till it has been back a while: with nothing more to let go of, a
// game stopped every half minute is no game.
const ALONE_MS = 30_000;
const BREATH_APART_MS = 120_000;
let aloneFor = 0;
let breathAt = -Infinity;
const onBreather = new Set<() => void>();
export const whenBreather = (fn: () => void): (() => void) => {
	onBreather.add(fn);
	return () => {
		onBreather.delete(fn);
	};
};
const lookAlone = (now: number, since: number) => {
	aloneFor += since;
	if (
		aloneFor < ALONE_MS ||
		now - breathAt < BREATH_APART_MS ||
		upNow !== 1 ||
		onBreather.size === 0
	) {
		return;
	}
	logLine(
		`short of memory for ${(aloneFor / 1000).toFixed(0)} s with nothing built beside the picture: all of it let go of till that eases`,
	);
	aloneFor = 0;
	breathAt = now;
	detailBare(true);
	for (const fn of onBreather) {
		fn();
	}
};
// (How long it is gone at least, and at most, ms.)
const BREATH_LEAST_MS = 3000;
const BREATH_MOST_MS = 20_000;
export const breathe = async (signal: AbortSignal) => {
	const stop = watchMemory();
	const wait = (ms: number) =>
		new Promise<void>((resolve) => {
			setTimeout(resolve, ms);
		});
	await wait(BREATH_LEAST_MS);
	if (!signal.aborted) {
		await Promise.race([
			new Promise<void>((resolve) => {
				whenMemoryEases(resolve);
			}),
			wait(BREATH_MOST_MS - BREATH_LEAST_MS),
		]);
	}
	stop();
	breathAt = Date.now();
};

const lookTight = () => {
	const now = Date.now();
	// (The page held a while itself: no more than a look's worth.)
	const since = Math.min(now - tightAt, 2 * TIGHT_LOOK_MS);
	tightAt = now;
	upNote.again();
	if (!memoryShort()) {
		tightFor = 0;
		aloneFor = 0;
		return;
	}
	// (Between two builders, one put down for a fresh one: as it was.)
	if (workersUpAs("builder") === 0) {
		lookAlone(now, since);
		return;
	}
	aloneFor = 0;
	tightFor += since;
	if (tightFor >= TIGHT_MS && !tightSaid) {
		tightSaid = true;
		besideRoom.none();
		logLine(
			`short of memory for ${(tightFor / 1000).toFixed(0)} s with a builder beside the picture: no room for both on this phone, games built a stretch at a time for a day`,
		);
		for (const fn of onNoRoom) {
			fn();
		}
	}
};

// SEVERAL GAMES ON A PHONE'S PAGE (see severalGames.ts): each built whole
// before its 3D comes up, one after another - and none up till all of them
// are, nor ever one built beside two pictures: the builder and one of them are
// as much as a phone has room for (see above; not even that for a day, one
// whose page went with them). (A game with nothing left to build, all of it
// saved on the device, is only read back: no builder, and no wait.)
type InLine = { built: boolean };
const line: InLine[] = [];
const waiting = new Set<() => void>();
const lineMoved = () => {
	for (const look of waiting) {
		look();
	}
};
const till = (ok: () => boolean, signal: AbortSignal, what: string) =>
	new Promise<void>((resolve) => {
		if (ok() || signal.aborted) {
			resolve();
			return;
		}
		logLine(what);
		const done = () => {
			waiting.delete(look);
			signal.removeEventListener("abort", done);
			resolve();
		};
		const look = () => {
			if (ok()) {
				done();
			}
		};
		waiting.add(look);
		signal.addEventListener("abort", done);
	});
export const joinBuildLine = (gid: number | undefined, signal: AbortSignal) => {
	const me: InLine = { built: false };
	line.push(me);
	const leave = () => {
		const i = line.indexOf(me);
		if (i >= 0) {
			line.splice(i, 1);
			lineMoved();
		}
	};
	signal.addEventListener("abort", leave, { once: true });
	return {
		// Its turn to be built (`left`: how much of it there is to build, 0 to
		// 1).
		turn: async (left: () => Promise<number>) => {
			const now = () =>
				line.find((x) => !x.built) === me &&
				(upNow === 0 || (upNow === 1 && buildsBesideHere()));
			if (now() || (await left()) === 0) {
				return;
			}
			await till(
				now,
				signal,
				`game ${gid}: not built till ${upNow > 0 ? "another game's 3D is gone from the page" : "the game before it is"}`,
			);
		},
		// (Others being built with it.)
		withOthers: () => line.length > 1 || upNow > 0,
		// Built: up, once all of them are.
		built: async () => {
			me.built = true;
			lineMoved();
			await till(
				() => line.every((x) => x.built),
				signal,
				`game ${gid} built: its 3D up with the others'`,
			);
			leave();
		},
	};
};

// WHILE A 3D PICTURE IS UP ON A PHONE: the note kept (only while the page
// is visible - a page iOS lets go of in the background is not the 3D's
// doing). `what`: which picture, for the note (kept again at each step of
// detail taken, and as a builder goes up or down beside it).
let upNow = 0;
let upWhat = "";
let upAt = 0;
let offs: (() => void)[] = [];
const upNote = makePageNote(UP_KEY, (): UpNote => ({
	what: upWhat,
	step: detailAt().at,
	...(workersUpAs("builder") > 0 ? { building: true } : {}),
	...(upNow > 1 ? { games: upNow } : {}),
	...(workersUpAs("court") > 0 ? { ahead: true } : {}),
	...(detailBareNow() ? { bare: true } : {}),
	secs: Math.round((Date.now() - upAt) / 1000),
	fulls: fullsLately(4000),
}));
export const watchPageGone = (what: string): (() => void) => {
	if (!coarseHere() || typeof document === "undefined") {
		return () => {};
	}
	lookForGone();
	upNow += 1;
	upWhat = what;
	upAt = Date.now();
	const unkept = upNote.keep();
	lineMoved();
	if (upNow === 1) {
		tightFor = 0;
		aloneFor = 0;
		tightSaid = false;
		tightAt = Date.now();
		const looks = setInterval(lookTight, TIGHT_LOOK_MS);
		offs = [
			onDetailChange(upNote.again),
			() => {
				clearInterval(looks);
			},
		];
	}
	let off = false;
	return () => {
		if (off) {
			return;
		}
		off = true;
		upNow -= 1;
		unkept();
		lineMoved();
		if (upNow === 0) {
			for (const stop of offs) {
				stop();
			}
			offs = [];
		}
	};
};
