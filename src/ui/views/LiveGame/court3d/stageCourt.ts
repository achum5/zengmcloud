import { coarseHere, workerScript } from "./here.ts";
import { PHONE_TAB_MB } from "./phoneBudget.ts";
import { haveOf } from "./clockJoin.ts";
import { buildersBeside } from "./codeRoom.ts";
import { noRoomForTwo, twoBuildHere } from "./builderRoom.ts";
import { courtsUp } from "./courtsUp.ts";
import type {
	CourtInput,
	CourtTimeline,
	HandOn,
	StageInput,
} from "./director.ts";
import {
	type CourtPart,
	mergeCourt,
	partsOf,
	periodFrom,
	type Staged,
	startsPeriod,
} from "./parts.ts";
import { IDLE_PHONE_MS, type LostMate, makeStagerPool } from "./stager.ts";
import { snapForCursor } from "./timeline.ts";
import { possessionSimHere } from "./possession/setting.ts";
import { stepHere } from "./switches.ts";
import { logLine } from "./runLog.ts";
import {
	memoryShort,
	onMemoryShort,
	watchMemory,
	whenMemoryEases,
} from "./memory.ts";
import { withSpots } from "./shotSpots.ts";
import { loadLibrary } from "./moves/load.ts";
import { loadFinishes } from "./moves/finish.ts";
import { floorHere, learnedHere } from "./floor/setting.ts";
import { filmIn, loadFilm, withFilmAsked } from "./film/load.ts";
import { filmHere } from "./film/setting.ts";
import { withNetsAsked } from "./learned/load.ts";
import { withMovesAsked } from "./moves/stage.ts";
import { withShotsAt } from "../../../../common/shotSpots.ts";
import {
	roomForStarts,
	type Starts,
	startsBy,
	startsOf,
	withStarts,
} from "./starts.ts";
import { runsPacked } from "./runs.ts";
import {
	buildWaits,
	holdSize,
	sizeCarried,
	sizedAs,
	sizeOf,
	workersUpAs,
} from "./held.ts";
import {
	allSaved,
	notSaved,
	openSaved,
	type SavedGame,
	savedGameOf,
	savedPart,
	savePart,
} from "./savedParts.ts";

// The game staged in a worker of its own (src/court) - see stager.ts - a
// part of it at a time (see parts.ts).

// Another instance of the worker (see farm.ts).
export const spawnCourtWorker = () =>
	new Worker(workerScript("court"), { type: "module" });

// HOW MANY PARTS STAGED AT ONCE (see makeStagerPool): a recap's game wants
// all its periods there as its plays come up. A computer with cores to
// spare, four, or two; one where the memory is short. A phone, as many
// builders as its budget has room for beside the page (see phoneBudget.ts):
// one - a builder at its most is 300-450 MB, and a second beside it took
// Ben's iPhone 15 past its line as his game came up (12-16 22:38Z: two of
// a recap's games staged ahead as the 3D page started). But two while
// enough of a game for its picture is built first, nothing of its 3D up yet
// (see SIDE BY SIDE) - and the page not short of memory meanwhile, nor known
// to have no room for them (builderRoom.ts).
const BUILDER_MOST_MB = 350;
const stagersHere = (): number => {
	if (typeof navigator === "undefined") {
		return 1;
	}
	if (coarseHere()) {
		return Math.max(
			1,
			Math.floor(
				((buildingFirst > 0 || gamesComing.size > 0) &&
				sideBySideNow() &&
				!memoryShort() &&
				twoBuildHere()
					? PHONE_TAB_MB.buildingFirst
					: PHONE_TAB_MB.builders) / BUILDER_MOST_MB,
			),
		);
	}
	const nav = navigator as Navigator & { deviceMemory?: number };
	if (nav.deviceMemory !== undefined && nav.deviceMemory < 4) {
		return 1;
	}
	return (nav.hardwareConcurrency ?? 2) >= 8 ? 4 : 2;
};
// (And beside the courts up, on a computer: no more than the tab has room for
// the compiled code of - see codeRoom.ts - and, with those on threads of their
// own - see courtHost.ts -, only on the processors those leave, and the page
// and the browser: a game built sooner is no use with the ones that are up held
// up by it.)
const buildersHere = (): number => {
	const most = stagersHere();
	if (coarseHere()) {
		return most;
	}
	const courts = workersUpAs("court");
	const room = Math.min(
		most,
		buildersBeside(Math.max(courts, courtsUp().length)),
	);
	if (courts === 0) {
		return room;
	}
	const cores = navigator.hardwareConcurrency ?? 2;
	return Math.max(1, Math.min(room, cores - 2 - courts));
};
// A PHONE'S TWO SHARE EACH PART OUT BETWEEN THEM (see stager.ts's HALVES):
// each with half the code to compile and hold, the two of them well under
// what two doing all of it took of the tab at its fullest - the game as it
// is built - and the game in no later.
const pairedHere = () => coarseHere() && stagersHere() >= 2;
// (What the second of them is told of a part, the game it is of with the
// first of its parts only: with every one, a phone copied the whole
// play-by-play over again for each.)
export type Told = Omit<StageInput, "events" | "players" | "goOn"> &
	Partial<Pick<StageInput, "events" | "players">>;
const toldOf = (
	{ events, players, goOn: _goOn, ...rest }: StageInput,
	had: StageInput | undefined,
): Told =>
	had?.events === events && had.players === players
		? rest
		: { ...rest, events, players };
const SECOND_WHY: Record<LostMate, string> = {
	late: "was not up in time",
	quiet: "went quiet",
	down: "was put down",
};

// THE PICTURE HARDLY KEEPS UP (see the wall's `low`): what is staged of its
// game has so much more to show, as last said by the court (`left`; ms, the
// picture's own time) - how much of that there still is. None: it keeps up.
const LOW_FOR_MS = 1500;
let lowSaid: { at: number; left: number } | undefined;
export const pictureLow = (left: number | undefined) => {
	lowSaid = left === undefined ? undefined : { at: performance.now(), left };
};
const pictureLeft = (): number => {
	const on = lowSaid ? performance.now() - lowSaid.at : Infinity;
	return on < LOW_FOR_MS ? lowSaid!.left - on : 0;
};
// So much of it, for its builder to give way to it (see stager.ts GIVES WAY):
// playing out what is laid out, a part is in every second or two - laying out,
// there is all the rest of that to do first, a fresh builder started, and as
// much again.
const GIVE_LEFT_MS = { played: 15_000, laid: 30_000 };
const GAVE_WAY_SAID_MS = 10_000;
let gaveWayAt = -Infinity;
const gaveWay = () => {
	const now = performance.now();
	if (now - gaveWayAt > GAVE_WAY_SAID_MS) {
		gaveWayAt = now;
		logLine(
			`staging: gives way to the picture, ${(pictureLeft() / 1000).toFixed(0)} s of it in hand`,
		);
	}
};

const SHORT_IDLE_MS = 50;
const staged = makeStagerPool<StageInput, Staged>(
	{
		// (Loaded only where no worker is to be had: see timelineBits.ts.)
		compile: async (input) => {
			const { compileStaged } = await import("./director.ts");
			return withNetsAsked(
				withFilmAsked(
					withMovesAsked((asked: StageInput) =>
						withSpots(compileStaged(asked)),
					),
				),
			)(input);
		},
		// (Each man's strides and the ball's print as each run and piece
		// begins, once a part is in - see starts.ts.)
		later: (tl, input) => (input.unstrided ? undefined : startsOf(tl)),
		spawn: spawnCourtWorker,
		what: "court",
		idled: () => {
			logLine("staging: a worker put down, nothing left to stage");
		},
		notUp: (ms) => {
			logLine(
				`staging: a worker not up after ${(ms / 1000).toFixed(0)} s, another started in its place`,
			);
		},
		// (A phone's put down sooner: see IDLE_PHONE_MS - and any, at once,
		// short of memory: see memory.ts. A moment, not none: a part waiting
		// for it is given to a fresh one - see makeStagerPool's `memory` -
		// not left to look like nothing left.)
		idleMs: () =>
			memoryShort()
				? SHORT_IDLE_MS
				: stagersHere() <= 2
					? IDLE_PHONE_MS
					: undefined,
		paired: pairedHere,
		shared: {
			needs: ({ learned, film }: Pick<StageInput, "learned" | "film">) => ({
				learned,
				film,
			}),
			told: toldOf,
			size: ({ part }) => (part ? part.to - part.from : 0),
			said: (what, ms) => {
				logLine(
					what === "ready"
						? `staging: the second builder up and ready ${(ms / 1000).toFixed(1)} s after it was asked for`
						: `staging: the second builder ${SECOND_WHY[what]}, ${(ms / 1000).toFixed(1)} s after it was asked for - its share done by the first, nothing staged again`,
				);
				if (what === "quiet" || what === "down") {
					noRoomForTwo(`the second builder ${SECOND_WHY[what]}`);
				}
			},
		},
		inTurns: () => coarseHere() && !pairedHere(),
		moreInTurn: () => partsToAsk(),
		givesWay: (which) => {
			const gives = pictureLeft() > GIVE_LEFT_MS[which];
			if (gives) {
				gaveWay();
			}
			return gives;
		},
		turned: (n, ms) => {
			logLine(
				`staging: ${n} part${n === 1 ? "" : "s"} laid out in ${(ms / 1000).toFixed(1)} s, played out by a fresh builder now`,
			);
		},
		// (Not between two parts of a game staged side by side: see
		// partsToCome. Short of memory, whatever is coming.)
		coming: () => !memoryShort() && (gamesComing.size > 0 || partsToCome()),
		rehearsed: (pieces, ms) => {
			logLine(
				`staging: a worker started before its game came, rehearsed ${pieces} piece${pieces === 1 ? "" : "s"} in ${(ms / 1000).toFixed(1)} s`,
			);
		},
	},
	buildersHere,
	(n) => {
		logLine(
			`staging: a worker was put down with ${n} at work, one at a time from now`,
		);
		noRoomForTwo("a builder put down with more than one at work");
	},
	{
		short: memoryShort,
		eased: whenMemoryEases,
		down: () => {
			logLine(
				"staging: a worker put down before its next part, memory short - a fresh one for it",
			);
		},
		nowAlone: () => stagersHere() <= 2,
		starting: () => startingNow.size > 0,
		playing: () => playingNow.size > 0,
		putOff: (why) => {
			logLine(
				why === "start"
					? "staging: put off till the page's own start is over"
					: why === "playing"
						? "staging: a game staged for later put off while the picture plays"
						: why === "now"
							? "staging: what was for later put off for what is wanted now"
							: "staging: two builders put down, memory short - its part by one on its own",
			);
		},
		held: (n) => {
			logLine(`staging: ${n} staged for later held, memory short`);
		},
	},
);

// (Looked at then and there: see makeStagerPool's SHORT AT TWO.)
onMemoryShort(() => {
	staged.again();
});

// Whoever is watching the game as it is staged: told of the game so far
// each time a part goes on the end of it, or that the rest would not stage
// - and, once `signal` goes, no longer. `wants`: what of the game it wants
// staged first (see Wants) - none said, all of it, from the start.
export type StagingWatch = {
	more: (tl: Staged) => void;
	// (Each part as it is in, on the end of the game so far yet or not - two
	// builders sharing them have the big ones in first, see stager.ts's
	// HALVES: all that are, from the game's start on. `through`: those gone
	// through by its director, in yet or not.)
	along?: (parts: readonly CourtPart[], through: readonly CourtPart[]) => void;
	fail?: (error: unknown) => void;
	signal?: AbortSignal;
	wants?: () => Wants | undefined;
};
// The part the game on the page is in (`at`, from 0) - staged first, ahead
// of anything else, the parts the page went on past not staged yet left
// out. A page following someone else's game too: the game goes on there
// whatever is staged here, so the part it is on now is the one to stage -
// staged from the tip instead, a phone sat on black behind the other
// device's game for good (Alex's iPhone, 12-11: part 1 staged while the
// other was in the third quarter, part 2 still staging when it went on to
// the fourth). What it staged is checked against the other court's part by
// part (see follow.ts's stagedFully), from whatever part each started at.
// `held`: its page's own start still under way - nothing of it staged yet
// (see START ORDER).
// `through`: no further than that part for now (see ENOUGH OF A GAME FIRST).
// `waits`: at the end of what is staged of it, stood still for the next part.
// `over`: in the break at the end of what is staged of it, on the league's clock.
// `hand`: how many parts' worth of time there is before it needs part `k` -
// for a game that goes by a clock, not by how long its parts take to watch
// (see clockJoin.ts).
// `soon`: not on the screen, only likely to be next (see stageSoon) - never so
// urgent as what the picture is about to run out of.
// `whole`: all it wants of it built before its picture is up, and nothing
// beside it (see stageFirst, STRIDES AHEAD).
// `seen`: whether anybody is to be seen in part `k` any closer than run through
// - if not, it is only laid out (see director.ts's ROUGH). Not known yet, which
// plays a reel is of: undefined - those only laid out stay so till it is.
export type Wants = {
	at: number;
	held?: boolean;
	through?: number;
	waits?: boolean;
	over?: boolean;
	hand?: (k: number) => number;
	soon?: boolean;
	whole?: boolean;
	seen?: (k: number) => boolean | undefined;
};
const SOON_HAND = 1;

// A GAME STAGED A PIECE AT A TIME, STRAIGHT ON. Its parts are pieces of a
// few minutes (see parts.ts), each the director's own going on from where
// the last left him (see the director's SAVE POINTS) - so what staging
// holds at most is a piece's, whenever it is staged, and nothing is gone
// through twice. Each staged straight after the one before, on the worker
// that staged that one (see makeStagerPool's `sticky`), till the game is
// all in: never waiting on the game to ask for the next. (Waiting on that -
// a phone's staging held its parts back till the game wanted them, 12-11 to
// 12-16, a part a period each staged from the tip - had the court and the
// staging each waiting on the other: the pregame show on for good.)
//
// The part the page is in is staged first, whatever came before it: a page
// that jumps past parts not staged yet leaves them out, and the game staged
// from the part it jumped to - the director going through the lines before
// it as the one that staged them did (see playsHere), so it is the very
// same game (see sameMath.ts).
//
// (A phone, all the same, stages nothing till its page's own start is
// over: see START ORDER.)
export const startFirstHere = (): boolean => stagersHere() <= 2;
// AND NOTHING ELSE BEGUN MEANWHILE, for any game: a recap's games staged
// ahead, a game staged ahead for later - a builder is a builder, whoever it
// stages for (see makeStagerPool's `starting`). Said by each page as its
// start begins (on a phone: see startFirstHere); the call that comes back,
// once it is over.
const startingNow = new Set<object>();
export const pageStarting = (): (() => void) => {
	if (!startFirstHere()) {
		return () => {};
	}
	const k = {};
	startingNow.add(k);
	// (What is under way put off now: see makeStagerPool's PAGE'S OWN
	// START - and a builder done with its work, a clip's play say, not kept
	// a while beside it.)
	staged.again();
	staged.putDown();
	return () => {
		if (startingNow.delete(k)) {
			staged.again();
		}
	};
};
// NO BUILDER BESIDE THIS PICTURE (see buildFirst.ts NO ROOM FOR THE TWO): the
// one there is put down, and no game built any further while its page has this -
// but with no picture up, for one that will be (`buildingFirst`). What is saved on
// this device is read back beside it all the same. The call that comes back lets
// go of it.
const noneBeside = new Set<object>();
const noRoomNow = (): boolean => noneBeside.size > 0 && buildingFirst === 0;
export const besideNoMore = (): (() => void) => {
	const k = {};
	noneBeside.add(k);
	stagingWantsMore();
	if (noRoomNow()) {
		staged.putDown();
	}
	return () => {
		if (noneBeside.delete(k)) {
			stagingWantsMore();
		}
	};
};
// OUT OF IT: a game on the screen at the end of what there is of it, and no
// builder to go on with it beside its picture. Told that, once - which of its
// parts it wanted seen (see Wants), and the part it is to go on with. The call
// that comes back: not told.
// (Stood still at the end of it - or, on the league's clock, which waits for
// nobody, in the break there or gone on past it: see clockJoin.ts.)
const outOf = (st: Staging): boolean => {
	const { at, waits } = wantsOf(st);
	const on = at === undefined ? undefined : st.saves?.[at];
	return (
		waits ||
		wantedBy(st).some((w) => w.over) ||
		!st.sofar ||
		(!!on &&
			(on.to >= (st.sofar.upTo ?? Infinity) ||
				on.to < (st.saves?.[st.from]?.from ?? 0)))
	);
};
const seenOf = (st: Staging | undefined): boolean[] =>
	(st?.saves ?? []).map((_, k) => toBeSeen(st!, k));
export const seenOfKept = (): boolean[] => seenOf(kept);
export const whenOutOfIt = (
	gid: number | undefined,
	told: (seen: readonly boolean[], next: number) => void,
): (() => void) => {
	const out = () => {
		const st = [kept, ...watchedNow].find(
			(st) => st && !st.off && st.saves && st.gid === gid,
		);
		const next = st?.lacks?.();
		return st && next !== undefined && outOf(st) ? { st, next } : undefined;
	};
	return whenever(
		() => out() !== undefined,
		() => {
			const { st, next } = out()!;
			told(seenOf(st), next);
		},
	);
};
// NOTHING FOR LATER STAGED BESIDE A PLAYING PICTURE, on a phone: a recap's
// next games, a game staged ahead - begun, and gone on with, only while no
// 3D picture plays (its cards, its open, paused), what was under way as one
// came on put off (see makeStagerPool's PUT OFF). The game on the screen's
// own staging goes on as ever. Said by each page as its picture plays (up
// out of black, not paused); the call that comes back, once it stops.
const playingNow = new Set<object>();
// (Nothing of a 3D picture on the page - none playing, no page's start under
// way: a game's parts staged side by side even where there are only two
// builders - see SIDE BY SIDE.)
const sideBySideNow = () => playingNow.size === 0 && startingNow.size === 0;
export const pagePlaying = (): (() => void) => {
	if (!startFirstHere()) {
		return () => {};
	}
	const k = {};
	playingNow.add(k);
	staged.again();
	return () => {
		if (playingNow.delete(k)) {
			staged.again();
		}
	};
};
// A GAME ON ITS WAY (see LiveGame): its page is up as it is asked for, and
// empty till it is simmed and read. The builders it will be staged by - two
// at most: a game's parts side by side - started now rather than then, and
// rehearsed meanwhile (see rehearsal.ts), so that they are well into their
// stride as it comes. The call that comes back, once it has come, or will
// not - the builders kept a moment longer (COME_MS), till it is asked for
// (see `coming`): the court's own code may be on its way too.
const COMING_BUILDERS = 2;
const COME_MS = 3000;
// (Given up on after this long: started for it as for any other then.)
const COMING_MOST_MS = 60_000;
const gamesComing = new Set<object>();
export const gameComing = (): (() => void) => {
	const k = {};
	gamesComing.add(k);
	// (How near the page is to the end of its memory meanwhile, on a phone:
	// see stagersHere.)
	const unwatch = coarseHere() ? watchMemory() : undefined;
	let over = false;
	const gone = () => {
		if (!over) {
			over = true;
			clearTimeout(most);
			gamesComing.delete(k);
			unwatch?.();
		}
	};
	const most = setTimeout(gone, COMING_MOST_MS);
	const { step, possession, floor, learned, moves, film } = fullOf({
		events: [],
		players: [],
		gid: undefined,
	});
	// (What is saved on this device opened now too: read before anything is
	// staged.)
	void openSaved();
	staged.getReady(
		{ step, possession, floor, learned, moves, film },
		COMING_BUILDERS,
	);
	return () => {
		setTimeout(gone, COME_MS);
	};
};
// THE PAGE'S OWN START FIRST (START ORDER). The page comes up for a game -
// its court built and sent to the card under black, the pregame show's
// heads made, their pictures painted, the code for all of it compiled - at
// the very moment the worker staging the game starts up beside it, its own
// code compiled and its memory climbing from the first line: the two
// heaviest things the game does, at once, on top of each other, each
// slower for the other on a phone's few cores. Ben's iPhone 15 let go of
// the page 4-10 s in, not a frame begun, game after game (12-15, 12-16) -
// where his games of 12-11, the page made ready in 3 s, lived through all
// of their first part's staging after it. So on a phone nothing is staged
// for a page till its own start is over (`held`, as Court3D says: its
// picture made ready, up out of black and settled - see courtFrames.ts
// SETTLED_ON_TIME) - then the part it is on, the worker with the phone to
// itself, and the page's start over all the sooner. Nor is anything staged
// on beside it that was under way as it began - a game staged ahead that
// is the very game the page comes up for, say: put off till it is over
// (see makeStagerPool's PAGE'S OWN START).
//
// A CLIP FIRST. A clip (a highlight, a recap's plays) is one short part,
// and nothing of it can be seen till it is built: on a phone it goes the
// other way round - as a phone's game does (see buildFirst.ts) - its builder
// at once, the page meanwhile at what is light (its men's bodies and heads
// made a little at a time), nothing on the card till its play is in; the
// page's start from then. So the builder never stands beside a whole
// picture, and the picture is made ready once, on the play itself. (After
// the page's start, as a game's was: made ready on warm-ups nobody saw,
// then the builder run beside all of it - a highlight's picture up 6.5 s
// after the tap where it is 3.5 now, phone size, 2026-12-22.)
//
// READ BACK AT ONCE. All of that is about a builder beside the page's start.
// The part the page is on, saved on this device already (a game staged ahead),
// needs none: it is read back then and there, a moment's work, and the picture
// made ready on the game itself. (Held with the rest, a phone's picture was
// made ready on warm-ups, shown for a tenth of a second, then cut to the game
// with all the game's own pictures still to send to the card: a third of a
// second stood still, and the start a second or two longer. Alex's iPhone,
// 2026-12-23.) The parts after it, once the start is over - but for those the
// league's clock is in before long.
//
// What the game's watchers want staged now: the part the first of them is
// in - and whether any of their pages' own start is still under way. With
// no watcher at all (a game staged ahead, or kept once its page is gone),
// all of it, on from what there is.
// (Its page up, only what that wants counts: not the piece that was to be in
// hand for it - see stageSoon.)
const wantedBy = (st: Staging): Wants[] => {
	const all = [...st.watching].map(
		(one): Wants => one.w?.wants?.() ?? { at: 0 },
	);
	const pages = all.filter((w) => !w.soon);
	return pages.length > 0 ? pages : all;
};
const wantsOf = (
	st: Staging,
): {
	at: number | undefined;
	held: boolean;
	through: number;
	waits: boolean;
	whole: boolean;
} => {
	let at: number | undefined;
	let held = false;
	let through = 0;
	let waits = false;
	let whole = false;
	for (const w of wantedBy(st)) {
		at = Math.min(at ?? Infinity, w.at);
		held ||= w.held === true;
		waits ||= w.waits === true;
		whole ||= w.whole === true;
		through = Math.max(through, w.through ?? Infinity);
	}
	return {
		at,
		held,
		// (Nobody watching it, nor a builder for it with no room for one: no
		// further - see NO BUILDER BESIDE THIS PICTURE.)
		through:
			st.watching.size > 0 ? through : noneBeside.size > 0 ? -1 : Infinity,
		waits,
		whole,
	};
};
// Whether part `k` is to be staged to be seen: by any who want it, or nobody
// having said.
const toBeSeen = (st: Staging, k: number): boolean => {
	const all = wantedBy(st);
	return (
		k === 0 ||
		all.length === 0 ||
		all.some((w) => (w.seen ? (w.seen(k) ?? !st.rough.has(k)) : true))
	);
};
// The part to stage next, of `n`, the game so far parts `first` to `last`
// (none staged: `last` < `first`) - `fresh`, a game staged afresh from it,
// what was staged let go of. Undefined: none wanted yet. Null: all staged.
const nextPart = (
	st: Staging,
	first: number,
	last: number,
	n: number,
): { k: number; fresh: boolean } | undefined | null => {
	const { at, held, through, waits } = wantsOf(st);
	const want = at === undefined ? undefined : Math.min(at, n - 1);
	if (last < first) {
		// (Not till its page's own start is over: see START ORDER.)
		return held ? undefined : { k: want ?? st.start ?? 0, fresh: true };
	}
	if (want !== undefined && (want < first || want > last + 1)) {
		return { k: want, fresh: true };
	}
	// (One only laid out wanted to be seen after all, from here on - the reel
	// off, or another one: from the part it is in, those staged whole read back
	// from this device.)
	if (want !== undefined) {
		for (const k of st.rough) {
			if (k >= want && k <= last && toBeSeen(st, k)) {
				return { k: want, fresh: true };
			}
		}
	}
	if (last + 1 >= n) {
		return first === 0 && st.rough.size === 0 ? null : undefined;
	}
	// (Nor on from its first while that is under way - but for a picture stood
	// still for it.)
	return last + 1 > through || (held && !waits)
		? undefined
		: { k: last + 1, fresh: false };
};
// Part `k` staging: of no use any more - the page went on past it (see
// nextPart).
const passedBy = (st: Staging, k: number): boolean => {
	const { at } = wantsOf(st);
	return at !== undefined && at > k;
};
// (Looked at again whenever a page says it wants more - see
// stagingWantsMore - and every PACE_CHECK_MS meanwhile.)
const PACE_CHECK_MS = 1000;
const paceChecks = new Set<() => void>();
export const stagingWantsMore = () => {
	for (const check of paceChecks) {
		check();
	}
};
// `then` once `ok`: looked at on every word from a page, and now and
// then - till then, or till it is stopped.
const whenever = (ok: () => boolean, then: () => void): (() => void) => {
	const stop = () => {
		paceChecks.delete(check);
		clearInterval(poll);
	};
	const check = () => {
		if (ok()) {
			stop();
			then();
		}
	};
	const poll = setInterval(check, PACE_CHECK_MS);
	paceChecks.add(check);
	return stop;
};
// Once `ok` (or the staging is let go of) - now, if it is already.
const once = async (st: Staging, ok: () => boolean): Promise<void> => {
	const done = () => st.off || ok();
	if (!done()) {
		await new Promise<void>((resolve) => {
			whenever(done, resolve);
		});
	}
};
// (A part put down: the page gone on past it, or no room left for its builder.)
const jumpedPast = new Error("3D court: the game went on past the part");

// A PAGE WATCHING A STAGING, HELD ONLY WHILE IT WATCHES. A staging outlives
// the page that asked for it - kept for the same game asked for again (see
// KEEP_MS), staged on to its end meanwhile - and whatever it holds of the
// page holds the whole page: its watch's calls are the page's own, and they
// hold everything it ever made (each man's head with depth, its pictures,
// the game so far). Held that way, a game left before it was all staged was
// kept whole into the next one watched - ~150 MB on a phone, the next game's
// own on top: an iPhone's page reloaded on the third game watched. So the
// staging holds a page's watch only through this, let go of the moment its
// signal goes: told nothing more, its answer never given (see answerOf) -
// nothing of the page left in it.
type Watcher = {
	w: StagingWatch | undefined;
	// (The page's answer, the first part of the game, while it waits on it.)
	first?: { resolve: (tl: Staged) => void; reject: (error: unknown) => void };
};
// (Told by these, outside anything that waits - see run: a function that
// waits holds on to whatever it last had in hand, a watcher too, as long as
// it waits.)
const tellMore = (st: Staging, sofar: Staged) => {
	for (const one of st.watching) {
		one.w?.more(sofar);
	}
};
const tellAlong = (st: Staging, part: CourtPart, how: "in" | "through") => {
	const parts = how === "in" ? st.partsIn : st.partsThrough;
	if (!parts.includes(part)) {
		parts.push(part);
	}
	for (const one of st.watching) {
		one.w?.along?.(st.partsIn, st.partsThrough);
	}
};
const tellFail = (st: Staging, error: unknown) => {
	for (const one of st.watching) {
		one.w?.fail?.(error);
	}
};

// A GAME BEING STAGED, A PART AT A TIME (see parts.ts): the first part asked
// for, then each after it as the one before is in - and the game so far,
// each part put on the end of it as it comes.
type Staging = {
	key: string | undefined;
	gid: number | undefined;
	sofar: Staged | undefined;
	// (The parts staged, as they came in: see StagingWatch's `along`.)
	partsIn: CourtPart[];
	partsThrough: CourtPart[];
	// Which of the game's parts the game so far starts at: past the first, a
	// game staged from where its page jumped to (see A GAME STAGED A PIECE
	// AT A TIME).
	from: number;
	// A game staged ahead: the part it is staged from, if not the first (see
	// ahead.ts).
	start?: number;
	// The first part in (or not to be had).
	first: Promise<Staged>;
	watching: Set<Watcher>;
	// The parts asked for and not all in yet - staging, or in and their
	// strides being worked out (see starts.ts) - to put down if it is let
	// go (see dropStagedCourt).
	asked: Set<Promise<Staged>>;
	// Not wanted any more: nothing more asked for.
	off: boolean;
	timer: ReturnType<typeof setTimeout> | undefined;
	// How soon it is wanted, while no page is watching it (see
	// makeStagerPool's rank): a recap's games staged ahead, 1 the next - and
	// a whole game staged ahead.
	rank: number;
	// Watched from the page at some point (not only staged ahead), and all
	// of it in.
	watched: boolean;
	done: boolean;
	// A clip's: where its first part takes over, if not at the start of the
	// game - and whether the part before it is staged too (see
	// CLIP_LEAD_IN).
	leadFrom: number | undefined;
	leadIn: boolean;
	// (Told the first time it waits for its next part to be wanted - see
	// nextPart, and `running`.)
	quiet?: () => void;
	// Whether it has parts still to ask for, and is not waiting for them to
	// be wanted (see partsToCome).
	toCome?: () => boolean;
	// The part it is to go on with, there being no builder for it beside its
	// picture (see NO BUILDER BESIDE THIS PICTURE), nor that one saved here.
	lacks?: () => number | undefined;
	// Its parts in without their strides, the page's to work out: see STRIDES
	// AHEAD.
	ahead: StridesAhead[];
	// What the game so far holds, as its builder sized each part and its
	// strides (see countStaged).
	bytes: number;
	// The director as he stood at the end of the last part in, for a
	// builder with none of its own to go on from (see director.ts's HANDED
	// ON).
	goOn?: HandOn;
	// A whole game's: its parts, each saved on this device as it comes in
	// (see letGoOnceSaved).
	saves?: readonly CourtPart[];
	// Which of its parts are only laid out (see Wants' `seen`).
	rough: Set<number>;
	// (What was let go of of it being read back: see readBack.)
	readingBack?: Promise<void>;
};

// THE STAGED GAME, COUNTED for the log (see held.ts): the game so far, as
// big as its builder sized each part of it and their strides - `more` on
// top of what was counted (or in place of it: `afresh`).
const countStaged = (st: Staging, more: number, afresh = false) => {
	st.bytes = (afresh ? 0 : st.bytes) + more;
	if (st.sofar) {
		holdSize("staged", st.sofar, st.bytes, st);
	}
};

// STRIDES AHEAD. A part in without its men's strides, which the page works
// out itself as the game is shown (see starts.ts's startsBy): a moment at a
// time between its frames (see courtFrames.ts's stridesSoon), the part the
// picture is in first, then the ones it comes to - in long before it gets
// there. (Saved with the part once done, for the next time.)
//
// Only of a game built with no builder beside its picture (see A STRETCH AT A
// TIME) - or a part whose builder went before it had them all. Every other part's come
// from its builder, and it is no part of the game till they are in (see run):
// a man's steps are chosen from film, a whole stretch of him at a time and
// whoever is beside him with it - seconds, in the picture's own time. (Alex's
// iPhone, 2026-12-26: a part put on the game half a second before its strides
// were in, gone on into there and then, and the picture stood still for 4.9
// seconds.)
export type StridesAhead = {
	tl: Staged;
	// (More of it, for about `ms` - put in once all of it is done.)
	on: (ms: number) => void;
};
const aheadOf = new WeakMap<CourtTimeline, StridesAhead[]>();
// (`list`: the game's, this part's put on it. `done`: once all of it is.)
export const strideAhead = (
	list: () => StridesAhead[],
	tl: Staged,
	done: (s: Starts) => void,
) => {
	const by = startsBy(tl);
	const one: StridesAhead = {
		tl,
		on: (ms) => {
			// (By the film, as a builder works them out: once it is in.)
			if (tl.film && !filmIn()) {
				loadFilm().catch(() => undefined);
				return;
			}
			const until = performance.now() + ms;
			const s = by(() => performance.now() < until);
			const ahead = list();
			if (!s || !ahead.includes(one)) {
				return;
			}
			ahead.splice(ahead.indexOf(one), 1);
			done(s);
			withStarts(tl, s);
			if (ahead.length === 0) {
				logLine("strides: all worked out");
			}
		},
	};
	const ahead = list();
	ahead.push(one);
	ahead.sort((a, b) => (a.tl.from ?? 0) - (b.tl.from ?? 0));
};
const leftAhead = (
	st: Staging,
	tl: Staged,
	keep: SavedGame | undefined,
	part: CourtPart,
) => {
	strideAhead(
		() => st.ahead,
		tl,
		(s) => {
			leftUnstrided.delete(tl);
			if (keep) {
				void savePart(keep, part, "starts", s, sizeOf(s));
			}
			countStaged(st, sizeOf(s));
		},
	);
	leftUnstrided.add(tl);
};
const partAt = (ahead: readonly StridesAhead[], t0: number, t1 = t0) =>
	ahead.find((x) => (x.tl.from ?? 0) <= t1 && x.tl.end > t0);
// The next of them to work out, the picture at `t` - only `plan` of the game
// shown from there on, if there is one (its key plays).
export const stridesAhead = (
	sofar: CourtTimeline,
	t: number,
	plan?: readonly { t0: number; t1: number }[],
): StridesAhead | undefined => {
	const ahead = aheadOf.get(sofar);
	if (!ahead || ahead.length === 0) {
		return;
	}
	const now = partAt(ahead, t);
	if (now) {
		return now;
	}
	for (const { t0, t1 } of plan ?? []) {
		const next = t1 > t ? partAt(ahead, t0, t1) : undefined;
		if (next) {
			return next;
		}
	}
	return ahead.find((x) => x.tl.end > t) ?? ahead[0];
};
// Whether the strides of the part `t` is in are in.
export const stridesIn = (sofar: CourtTimeline, t: number): boolean =>
	partAt(aheadOf.get(sofar) ?? [], t) === undefined;

// (The game so far there: see threadParts.ts.)
export const leftIn = (sofar: Staged, left: StridesAhead[]) => {
	aheadOf.set(sofar, left);
};

// THE PARTS A GAME SO FAR IS MADE OF, first to last, each as it came, kept
// with it while there is a court on a thread of its own to be said them (see
// threadParts.ts) - and those left to the court to work out the strides of.
//
// (`when`: whether there is to be one, here - asked as the parts come in, for
// the first of them are in before any court is up: see courtHost.ts. Kept only
// from when the first court had been up, the first game watched on a page was
// said to its court's thread whole again with every part of it that came in -
// Alex's iPhone, 2026-12-26: thirty-eight times, thirteen MB of it by the end.)
let partsKept = () => false;
export const keepParts = (when: () => boolean) => {
	partsKept = when;
};
const madeOf = new WeakMap<CourtTimeline, readonly Staged[]>();
export const partsIn = (sofar: Staged): readonly Staged[] =>
	madeOf.get(sofar) ?? [sofar];
const madeWith = (sofar: Staged, was: Staged | undefined, tl: Staged) => {
	if (partsKept()) {
		madeOf.set(sofar, [...(was ? partsIn(was) : []), tl]);
	}
};
const leftUnstrided = new WeakSet<Staged>();
export const stridesLeft = (part: Staged): boolean => leftUnstrided.has(part);

// SAID TO A COURT ON A THREAD OF ITS OWN, AND LET GO OF HERE. That court has
// the game then, and all this page goes by itself is which lines are in, where
// they start and its shots. Kept here too, a whole game was held twice, some 19
// MB more of a phone's memory by its end (2026-12-27) - and every part put on
// the end of it went through all of it again for nobody. So once each of its
// parts is saved on this device, what of them the page has no use for goes -
// and is read back from there, the very same, if a court asks for the game
// again: another one on the page, its thread gone wrong. (Of a whole game, the
// one page watching it told by its thread: see courtHost.ts.)
const savedAs = new WeakMap<
	Staged,
	{ game: SavedGame; part: CourtPart; ok: Promise<boolean> }
>();
const stagingOf = new WeakMap<CourtTimeline, Staging>();
const lightened = new WeakSet<Staged>();
export const isLight = (tl: Staged): boolean => lightened.has(tl);
const lighten = (tl: Staged) => {
	lightened.add(tl);
	tl.tracks = new Map();
	tl.ball = [];
	tl.tights = [];
	delete tl.moves;
	delete tl.keptSteps;
	delete tl.dribbleLow;
	delete tl.passEyes;
	delete tl.tires;
	delete tl.gaits;
};
const roughOf = (game: SavedGame): SavedGame => ({ ...game, rough: true });
const oneThreadHasIt = (st: Staging, sofar: Staged) =>
	!st.off && st.sofar === sofar && st.watching.size === 1;
export const handedOver = async (sofar: Staged): Promise<void> => {
	const st = stagingOf.get(sofar);
	if (!st?.saves || !sofar.spots || !oneThreadHasIt(st, sofar)) {
		return;
	}
	const parts = partsIn(sofar);
	const oks = await Promise.all(
		parts.map((part) => savedAs.get(part)?.ok ?? false),
	);
	if (!oks.every(Boolean) || !oneThreadHasIt(st, sofar)) {
		return;
	}
	if (!parts.some((part) => lightened.has(part))) {
		logLine("staging: the game is the court's own thread's, let go of here");
	}
	for (const tl of [sofar, ...parts]) {
		if (!lightened.has(tl)) {
			lighten(tl);
		}
	}
	st.ahead.length = 0;
};
// All of it here again, as it was: its parts read back, and the game so far
// put together of them. (Not to be had: it rejects.)
const readBack = async (st: Staging) => {
	const from = performance.now();
	let n = 0;
	for (;;) {
		const part = partsIn(st.sofar!).find((tl) => lightened.has(tl));
		if (!part) {
			break;
		}
		const as = savedAs.get(part)!;
		const had = await savedPart(as.game, as.part);
		if (!had || st.off) {
			throw abandoned();
		}
		Object.assign(part, had.tl as Staged);
		delete part.handOn;
		delete part.goneOn;
		roomForStarts(part);
		if (had.starts) {
			withStarts(part, had.starts as Starts);
		} else if (!part.rough) {
			leftAhead(st, part, as.game, as.part);
		}
		lightened.delete(part);
		n += 1;
	}
	const was = st.sofar!;
	if (lightened.has(was)) {
		const parts = partsIn(was);
		const sofar = parts.reduce(mergeCourt);
		sofar.staging = was.staging;
		aheadOf.set(sofar, st.ahead);
		madeOf.set(sofar, parts);
		stagingOf.set(sofar, st);
		st.sofar = sofar;
		st.first = Promise.resolve(sofar);
		countStaged(st, 0);
	}
	logLine(
		`staging: ${n} parts read back from this device in ${((performance.now() - from) / 1000).toFixed(1)} s, let go of when a court's own thread had them`,
	);
};
const wholeAgain = (st: Staging): Promise<void> =>
	(st.readingBack ??= readBack(st).finally(() => {
		st.readingBack = undefined;
	}));
// (The game so far `sofar` is of, whole.)
export const wholeOf = async (sofar: Staged): Promise<Staged | undefined> => {
	const st = stagingOf.get(sofar);
	if (!st) {
		return undefined;
	}
	await wholeAgain(st);
	return st.sofar;
};

// THE LAST GAME STAGED, KEPT A WHILE. A whole game takes a phone the better
// part of a minute to stage, and it was thrown away whenever the page let go
// of it: off to another page and straight back, and the court started over
// from nothing - a league-mate watching someone's live game sat on the
// warm-ups for minutes while the game went on without them. And a game can
// now be staged before its page is there at all (see prestage.ts), while
// this device is still asked whether to watch it. So the last one is kept -
// staging or staged - and the same game asked for again gets it.
//
// One game, not more: a staged game is tens of megabytes. Let go a while
// after it was last asked for, or the moment it is not wanted (see
// dropStagedCourt) - or, once no page watches it and all of it is saved on
// this device, then (see letGoOnceSaved). (Still staged on while a page
// watches it, kept or not - and asked for again while one does, it is that
// one, kept from then on: a page with several games on it.)
const KEEP_MS = 5 * 60_000;
let kept: Staging | undefined;
const watchedNow = new Set<Staging>();
let stagings = 0;

// Everything it is staged from. The events go in by how many there are and
// the last of them - a game's play-by-play is the game's, and this is read
// on every staging, so it stays cheap.
const keyOf = (input: CourtInput) =>
	JSON.stringify([
		input.gid ?? null,
		input.gender ?? null,
		input.intro ?? null,
		input.stakes ?? null,
		input.step ?? null,
		input.possession ?? null,
		input.floor ? 1 : 0,
		input.learned ? 1 : 0,
		// (Not how it is paced: the same game kept, paced either way.)
		input.moves ? 1 : 0,
		input.players,
		input.events.length,
		input.events.at(-1) ?? null,
		...(input.homeLeft ? ["homeLeft"] : []),
		...(input.film ? ["film"] : []),
		...(input.oneEnd ? ["oneEnd"] : []),
		...(input.era === undefined ? [] : [`era${input.era}`]),
		...(input.season === undefined ? [] : [`season${input.season}`]),
	]);

const abandoned = () => new Error("3D court staging abandoned");

// Not wanted: the part the worker is on put down (see stager.ts's abandon),
// nothing more asked for.
const giveUp = (st: Staging) => {
	st.off = true;
	clearTimeout(st.timer);
	st.watching.clear();
	watchedNow.delete(st);
	st.ahead.length = 0;
	for (const [id, c] of clips) {
		if (c === st) {
			clips.delete(id);
		}
	}
	for (const p of st.asked) {
		staged.abandon(p);
	}
	st.asked.clear();
};
// (A clip kept is wanted as long as it is kept - part way too, let go of by
// the page that watched it: a recap started over, or its page made again,
// asks for the same game a moment later. Given up, it was staged again from
// nothing, behind the recap's next games: the GAME RECAP card held a minute
// and more on a phone. It goes on behind everything else (LET_GO_RANK), and
// goes once it is no longer kept - see CLIPS_KEPT.)
const unwanted = (st: Staging) =>
	kept !== st && st.watching.size === 0 && !keptClip(st);
// (How soon a clip let go of part way is wanted: after the recap's games
// staged ahead - see Staging.rank.)
const LET_GO_RANK = 100;

// A WHOLE GAME NO PAGE WATCHES ANY MORE, ALL OF IT SAVED ON THIS DEVICE
// (see savedParts.ts): let go of here once the last of it is in and saved,
// not kept KEEP_MS - asked for again, it is read back from there in a
// moment, with no worker. Kept, it was the page's own copy of what is
// saved: tens of megabytes held into whatever 3D came up next, on a phone
// under that one's own start (Alex's iPhone, build 0030: the night's recap
// up a minute after a game watched to its end, and the page gone).
const letGoOnceSaved = (st: Staging) => {
	const parts = st.saves;
	const key = st.key;
	if (!parts || key === undefined) {
		return;
	}
	const unwatched = () => !st.off && kept === st && st.watching.size === 0;
	void once(st, () => !unwatched() || (st.done && st.asked.size === 0)).then(
		async () => {
			const game = savedGameOf(key, st.gid);
			const isRough = (_: CourtPart, k: number) => st.rough.has(k);
			if (
				!unwatched() ||
				!(await allSaved(
					game,
					parts.filter((part, k) => !isRough(part, k)),
				)) ||
				!(await allSaved(roughOf(game), parts.filter(isRough)))
			) {
				return;
			}
			if (unwatched()) {
				kept = undefined;
				giveUp(st);
				logLine(
					`staging: game ${st.gid ?? "?"} let go of, all of it saved on this device`,
				);
			}
		},
	);
};

const keepFor = (st: Staging) => {
	clearTimeout(st.timer);
	st.timer = setTimeout(() => {
		if (kept === st) {
			kept = undefined;
		}
		if (unwanted(st)) {
			giveUp(st);
		}
	}, KEEP_MS);
};

const watch = (
	st: Staging,
	w: StagingWatch | undefined,
): Watcher | undefined => {
	if (!w || st.off) {
		return undefined;
	}
	if (w.signal?.aborted) {
		return undefined;
	}
	st.watched = true;
	const one: Watcher = { w };
	st.watching.add(one);
	watchedNow.add(st);
	w.signal?.addEventListener(
		"abort",
		() => {
			one.w = undefined;
			one.first = undefined;
			st.watching.delete(one);
			if (st.watching.size === 0) {
				watchedNow.delete(st);
			}
			if (unwanted(st)) {
				giveUp(st);
			} else if (st.watching.size === 0 && !st.done && kept !== st) {
				st.rank = Math.max(st.rank, LET_GO_RANK);
			} else if (st.watching.size === 0 && kept === st) {
				letGoOnceSaved(st);
			}
			// (Whatever it was holding back for this one: see nextPart.)
			stagingWantsMore();
		},
		{ once: true },
	);
	// (One more watching may want another part first: see nextPart.)
	stagingWantsMore();
	return one;
};
// What the asker is answered: the game as far as it is staged - or, none of
// it in yet, its first part when it comes. A page's through its watcher
// (see Watcher): the staging's own first part never holds the page's wait
// on it.
const answerOf = (st: Staging, one: Watcher | undefined): Promise<Staged> => {
	if (st.sofar) {
		return Promise.resolve(st.sofar);
	}
	if (!one) {
		return st.first;
	}
	const answer = new Promise<Staged>((resolve, reject) => {
		one.first = { resolve, reject };
	});
	st.first.then(
		(tl) => {
			const f = one.first;
			one.first = undefined;
			f?.resolve(tl);
		},
		(error: unknown) => {
			const f = one.first;
			one.first = undefined;
			f?.reject(error);
		},
	);
	return answer;
};

// Each part asked for once the one before is in - a period each, however
// it is staged: staged in one piece the game comes out another game (each
// man some 9 ft off from the first possession on), and every device has to
// stage the very same game (see sameMath.ts).
//
// A phone can put the worker down part way through one, for the memory it
// takes (see stager.ts's QUIET_MS): that part staged again then, the same
// way, in a fresh worker - the same staging twice comes out the same. Only
// put down again is it staged, and the rest, without every man stepped (see
// stepper.ts) - much the lighter work, but another game - so the game is
// still there to watch.
//
// No worker to be had, and staged on the page itself: a part at a time all
// the same, the page let draw a frame between them, and the game played once
// all of it is in - not stopped dead mid-play for each part.
//
// `parts`: only these of the game's, one after another (a clip's - see
// stageLines) - from its line `clipFrom` on.
const run = async (
	st: Staging,
	full: CourtInput,
	firstIn: (tl: Staged) => void,
	only?: CourtPart[],
	clipFrom?: number,
) => {
	const all = partsOf(full.events);
	const parts = only ?? all;
	let id = ++stagings;
	const end = all.at(-1)!.to;
	let step = full.step;
	const began = performance.now();
	const onPage = staged.onPage();
	// The game as saved on this device (see savedParts.ts): its parts read
	// back from there, any that are - and, a whole game's, each staged here
	// saved there. (A clip's only read: a night's recap would push out the
	// games that matter, the next to be watched.)
	let saved: SavedGame | undefined;
	try {
		saved = savedGameOf(keyOf(full), full.gid);
		await openSaved();
	} catch {
		saved = undefined;
	}
	const save = !only;
	// (A game's, staged from the part its page is in - see nextPart.)
	const paced = !only && !onPage;
	logLine(
		`staging game ${full.gid ?? "?"}: ${parts.length} part${parts.length === 1 ? "" : "s"}${only ? ` of ${all.length}` : ""}, ${full.events.length} lines${onPage ? ", on the page" : ""}${pairedHere() ? ", each part shared by two builders" : paced && coarseHere() ? ", by one builder in turn" : ""}${step ? "" : ", not stepped"}${full.possession ? "" : ", old sim"}`,
	);
	// A PHONE'S ONE BUILDER, where there is no room for two of them - beside a
	// picture, for a game likely to be next, or on a phone that never has (see
	// builderRoom.ts) - does a kind of the work at a time: a good many parts laid out, then a fresh one plays them out (see stager.ts's
	// TURN_PER) - so each is asked for as soon as the director is told, however
	// many are. (One that does both, a part at a time, holds the code of both.
	// Measured 2026-12-29 on GitHub's machine, a game built whole, WebKit's own
	// memory over what the page held before: two of them 500 MB, one doing both
	// 400, one in turn 240 - and the game in after 69, 91 and 101 s.)
	const inTurn = () =>
		paced && coarseHere() && (buildingFirst === 0 || !pairedHere());
	// The game so far: parts `first` to `last` of it (none yet: `last` below
	// `first`) - and whether its first part is told yet.
	let first = 0;
	let last = -1;
	let told = false;
	// (How many parts the page has to go on with before it needs part `k`, the
	// one it is on counted: none, that one not in yet - or stood still for the
	// next, wherever it is itself: the key plays of a part over, and none in the
	// few after it either, a phone's builder had four in hand by the page's
	// count, and laid out sixteen more with the reel held on black.)
	// (Nothing of it built beside its picture: needed once all that is built
	// before it is in, and none of it sooner.)
	const inHand = (k: number): number => {
		const { at = 0, waits, whole } = wantsOf(st);
		if (whole && buildingFirst > 0) {
			return Infinity;
		}
		const parts = Math.max(0, k - (waits ? Math.max(at, last + 1) : at));
		return Math.min(
			...wantedBy(st).map((w) => {
				const hand = w.hand?.(k) ?? parts;
				return w.soon ? Math.max(SOON_HAND, hand) : Math.min(parts, hand);
			}),
		);
	};
	// (Parts being looked for on this device: about to be asked for.)
	let reading = 0;
	// A part staged (`n`: which, for the log) - and its strides, once they
	// are in: how big they are.
	// (`k`, a game's part: put down if the page jumps past it - see nextPart.)
	const one = async (part: CourtPart, n: string, k?: number) => {
		const last = part.to === end;
		// (Nothing of it built beside its picture, on a phone: only the part that
		// starts on has its strides worked out with it - see STRIDES
		// AHEAD.)
		const unstrided =
			k !== undefined &&
			k > (wantsOf(st).at ?? Infinity) &&
			wantsOf(st).whole &&
			coarseHere();
		// (Nobody to be seen in it: see Wants' `seen`.)
		const rough = paced && k !== undefined && !toBeSeen(st, k);
		const savedRough = saved && roughOf(saved);
		// SAVED ON THIS DEVICE (see savedParts.ts): read back, no worker.
		if (saved && step === full.step) {
			const from = performance.now();
			reading += 1;
			let as = saved;
			let had = await savedPart(as, part);
			if (!had && rough) {
				as = savedRough!;
				had = await savedPart(as, part);
			}
			reading -= 1;
			// (A clip waits for its strides: not without them.)
			if (had && !st.off && (had.starts || !only)) {
				const tl = had.tl as Staged;
				savedAs.set(tl, { game: as, part, ok: Promise.resolve(true) });
				sizedAs(tl, had.bytes);
				roomForStarts(tl);
				const s = had.starts as Starts | undefined;
				if (s) {
					sizedAs(s, had.startsBytes);
					withStarts(tl, s);
				} else if (!tl.rough) {
					leftAhead(st, tl, saved, part);
				}
				if (had.goOn && !only) {
					goneOnTo(had.goOn as HandOn);
				}
				tellAlong(st, part, "in");
				logLine(
					`part ${n} (lines ${part.from}-${part.to}) read back from this device in ${((performance.now() - from) / 1000).toFixed(1)} s, ${((performance.now() - began) / 1000).toFixed(1)} s in all, ${(had.bytes / 2 ** 20).toFixed(1)} MB`,
				);
				return {
					tl,
					strides: Promise.resolve(s ? had.startsBytes : 0),
				};
			}
		}
		// (Each man's strides and the ball's print through it, after it - see
		// starts.ts.)
		let starts: Promise<Starts | undefined> = Promise.resolve(undefined);
		// (A game's part off the page: the director it is to be gone on from,
		// where its builder has none of its own - the last one's, as he was
		// told at the end of it. See director.ts's HANDED ON.)
		let goOn: HandOn | undefined;
		// (And its own, told the moment its lines are gone through.)
		let handOn: HandOn | undefined;
		const ask = (stepped: boolean | undefined) => {
			let told!: (s: Starts | undefined) => void;
			starts = new Promise((resolve) => {
				told = resolve;
			});
			// (Asked for again, the game gone on past it meanwhile: the same.)
			if (
				!only &&
				st.goOn &&
				st.goOn.next <= part.from &&
				st.goOn.next > periodFrom(full.events, part.from)
			) {
				goOn = st.goOn;
			}
			return staged(
				{
					...full,
					step: stepped,
					part,
					last,
					...(only || onPage ? {} : { handOn: true }),
					...(goOn ? { goOn } : {}),
					...(unstrided || rough ? { unstrided: true } : {}),
					...(rough ? { rough: true } : {}),
				},
				(s) => {
					told(s as Starts | undefined);
				},
				() => (st.watching.size > 0 ? 0 : st.rank),
				// (A game's, one part after another: on the one worker where
				// there are only two - a phone's - see makeStagerPool. Not
				// while no picture plays: see SIDE BY SIDE.)
				!only && staged.most() <= 2 && !sideBySideNow(),
				// (Each on the worker that staged the one before it: see
				// makeStagerPool's `had`.)
				only ? undefined : `${full.gid ?? "?"}`,
				// (The director to go on from, the moment its part is gone
				// through - see SIDE BY SIDE.)
				only
					? undefined
					: (value) => {
							const h = (value as { goOn?: HandOn } | undefined)?.goOn;
							if (h) {
								handOn = h;
								goneOnTo(h);
								tellAlong(st, part, "through");
								sideBySide();
							}
						},
				k === undefined ? undefined : () => (inTurn() ? inHand(k) : undefined),
			);
		};
		let tl: Staged | undefined;
		let asked = performance.now();
		let again = "";
		let staging: Promise<Staged> | undefined;
		let passed = false;
		for (let tries = 0; !tl; tries++) {
			let stop: (() => void) | undefined;
			try {
				const asking = ask(step);
				staging = asking;
				st.asked.add(asking);
				if (k !== undefined) {
					stop = whenever(
						() => passedBy(st, k) || noRoomNow(),
						() => {
							passed = true;
							staged.abandon(asking);
						},
					);
				}
				tl = await asking;
			} catch (error) {
				if (staging) {
					st.asked.delete(staging);
				}
				if (passed && !st.off) {
					throw jumpedPast;
				}
				if (st.off || !step || !String(error).includes("worker died")) {
					// (Given up on - no one wants the game any more - it did not
					// fail: see giveUp.)
					logLine(
						st.off
							? `staging part ${n} let go of: the game no longer wanted`
							: `staging part ${n} failed: ${String(error).slice(0, 120)}`,
					);
					throw error;
				}
				const took = ((performance.now() - asked) / 1000).toFixed(1);
				if (tries === 0) {
					logLine(
						`staging part ${n}: worker died after ${took} s, staged again the same way`,
					);
					again = ", again";
				} else {
					logLine(
						`staging part ${n}: worker died again after ${took} s, again not stepped (another game from here)`,
					);
					step = false;
					again = ", again not stepped";
				}
				asked = performance.now();
			} finally {
				stop?.();
			}
		}
		// (Its director as he stands at its end, taken off it if it came with
		// it - see HANDED ON - and how its own came to it.)
		handOn = tl.handOn ?? handOn;
		const goneOn = tl.goneOn;
		delete tl.handOn;
		delete tl.goneOn;
		if (handOn && !only) {
			goneOnTo(handOn);
		}
		// (Saved as the worker sent it, before anything here touches it: see
		// savedParts.ts. Staged the plain way, after a worker died twice, it
		// is another game: not saved.)
		const keep =
			save && step === full.step ? (rough ? savedRough : saved) : undefined;
		if (keep) {
			savedAs.set(tl, {
				game: keep,
				part,
				ok: savePart(keep, part, "tl", tl, sizeCarried(tl)),
			});
			if (handOn) {
				void savePart(keep, part, "goOn", handOn, handOn.bytes.byteLength);
			}
		}
		const done = performance.now();
		const packed = runsPacked(tl);
		const how =
			part.from === periodFrom(full.events, part.from)
				? ""
				: goneOn === "handed"
					? ", gone on from where the part before left off"
					: goneOn === "tip"
						? ", its period gone through from the start to get to it"
						: "";
		logLine(
			`${rough ? "laid out only" : "staged"} part ${n} (lines ${part.from}-${part.to}${again}) in ${((done - asked) / 1000).toFixed(1)} s, ${((done - began) / 1000).toFixed(1)} s in all${how}${packed > 0 ? `, ${packed} runs packed` : ""}${sizeCarried(tl) > 0 ? `, ${(sizeCarried(tl) / 2 ** 20).toFixed(1)} MB as sent` : ""}`,
		);
		tellAlong(st, part, "in");
		// Its strides, once they are in - or not to be had from its builder,
		// left to the page.
		const got = tl;
		roomForStarts(got);
		const strides = starts.then((s) => {
			st.asked.delete(staging!);
			if (s) {
				if (keep) {
					const as = savedAs.get(got)!;
					const both = [
						as.ok,
						savePart(keep, part, "starts", s, sizeCarried(s)),
					];
					as.ok = Promise.all(both).then((oks) => oks.every(Boolean));
				}
				withStarts(got, s);
			} else if (!rough) {
				leftAhead(st, got, keep, part);
			}
			if (!unstrided && !rough) {
				logLine(
					`part ${n}: strides ${s ? "in" : "not to be had"} ${((performance.now() - done) / 1000).toFixed(1)} s on`,
				);
			}
			// (Its builder free again: see SIDE BY SIDE.)
			sideBySide();
			return s ? sizeCarried(s) : 0;
		});
		return { tl, strides };
	};
	// The director as he stands at the end of a part, kept - the furthest
	// on, whichever comes in first (see SIDE BY SIDE: a part's director is
	// told before the part before it is in) - but not one past the part asked
	// for next, the page gone back to before it.
	function goneOnTo(h: HandOn) {
		const next = parts[askedUpTo + 1]?.from ?? Infinity;
		if (!st.goOn || st.goOn.next < h.next || st.goOn.next > next) {
			st.goOn = h;
		}
	}
	// SIDE BY SIDE. A part is staged in two goes: its lines gone through by
	// the director, from where the part before left him - a tenth of the
	// work - then its finish (each man's moves played out, kept off each
	// other, his strides): the rest, worked on what he staged, and nothing
	// the next part goes on from (see director.ts's SAVE POINTS). So the
	// director is told the moment his part is gone through (see HANDED ON),
	// and the next part is begun from him on another builder, where one is
	// free, while this one finishes - each part the very same part (see
	// sameGame.test.ts), the game in as soon as its slowest builder is done
	// rather than all its parts' finishes one after another. Not where a
	// game's parts go one at a time (a phone's builder beside a picture
	// playing: see makeStagerPool's `alone`). A phone's two builders, each a
	// share of every part (see pairedHere), are asked for the next the same
	// way: its lines gone through while this one is played out. Parts begun
	// so, by number; taken up by the loop below as it comes to each.
	const early = new Map<number, ReturnType<typeof one>>();
	// (The last part asked for, whichever way: none yet.)
	let askedUpTo = -1;
	// (Whether it waits for its page to want more of it: see nextPart.)
	let waiting = false;
	// (The one waited for with no builder to be had for it: see `lacks`.)
	let lacking: number | undefined;
	if (paced) {
		st.toCome = () =>
			!waiting &&
			(reading > 0 ||
				askedUpTo < Math.min(parts.length - 1, wantsOf(st).through));
		st.lacks = () =>
			waiting &&
			noRoomNow() &&
			nextPart(st, first, last, parts.length)?.k === lacking
				? lacking
				: undefined;
	}
	// (Whether part `k` is saved here, as it is wanted.)
	const savedHere = async (k: number) =>
		saved !== undefined &&
		step === full.step &&
		((await allSaved(saved, [parts[k]!])) ||
			(!toBeSeen(st, k) && (await allSaved(roughOf(saved), [parts[k]!]))));
	function sideBySide() {
		if (!paced || st.off || noRoomNow()) {
			return;
		}
		const k = askedUpTo + 1;
		const part = parts[k];
		if (
			!part ||
			early.has(k) ||
			(st.goOn?.next !== part.from && !startsPeriod(full.events, part.from)) ||
			(!inTurn() &&
				(staged.busy() >= staged.most() ||
					(staged.most() <= 2 && !sideBySideNow()))) ||
			passedBy(st, k) ||
			k > wantsOf(st).through
		) {
			return;
		}
		askedUpTo = k;
		const p = one(part, `${k + 1}/${parts.length}`, k);
		p.catch(() => {
			if (early.get(k) === p) {
				early.delete(k);
			}
		});
		early.set(k, p);
		// (And the one after it, if that waits on nothing: a period's first.)
		sideBySide();
	}
	// A clip's parts all asked for at once: staged side by side, as many as
	// there are workers for (see makeStagerPool), each put on the end of the
	// clip so far in turn as it comes. (A game's, one after another: the
	// first part in first, the game on the screen while the rest stage.)
	const ahead =
		only && !onPage
			? parts.map((part, k) => {
					const p = one(part, `${k + 1}/${parts.length}`);
					p.catch(() => undefined);
					return p;
				})
			: undefined;
	if (ahead && parts.length > 1) {
		logLine(
			`staging ${parts.length} parts at once, ${staged.most()} at a time`,
		);
	}
	// (Whether the clock is in the next part within a part's time, its page's own
	// start still under way: looked for on this device, once.)
	let lookedFor = -1;
	const clockSoon = () =>
		last >= first &&
		last + 1 < parts.length &&
		last + 1 !== lookedFor &&
		wantsOf(st).held &&
		last + 1 <= wantsOf(st).through &&
		wantedBy(st).some((w) => (w.hand?.(last + 1) ?? Infinity) < 1);
	for (;;) {
		if (st.off) {
			throw abandoned();
		}
		let k = last + 1;
		let fresh = false;
		if (paced) {
			let next = nextPart(st, first, last, parts.length);
			if (next === null) {
				return;
			}
			// (Only what is saved here, no builder for it beside the picture.)
			lacking = undefined;
			if (next && noRoomNow()) {
				const { k } = next;
				if (!(await savedHere(k))) {
					lacking = k;
					next = undefined;
				}
				if (st.off) {
					throw abandoned();
				}
			}
			// (Its page's own start under way, and the part it is on saved here:
			// see START ORDER's READ BACK AT ONCE.)
			if (next === undefined && last < first && saved) {
				const at = Math.min(wantsOf(st).at ?? 0, parts.length - 1);
				if (await allSaved(saved, [parts[at]!])) {
					next = { k: at, fresh: true };
				}
				if (st.off) {
					throw abandoned();
				}
			}
			// (Nor its next, on the league's clock and soon in it: the clock goes
			// on meanwhile, and the picture is made ready on what will be on as it
			// comes up. Alex's iPhone, 2026-12-28: read back only once the start was
			// over, it was made ready on nothing, then cut to a play it had never
			// seen.)
			if (next === undefined && clockSoon() && saved) {
				lookedFor = last + 1;
				if (await allSaved(saved, [parts[last + 1]!])) {
					next = { k: last + 1, fresh: false };
				}
				if (st.off) {
					throw abandoned();
				}
			}
			if (next === undefined) {
				const from = performance.now();
				// (None of it in yet: its page's own start first - see START
				// ORDER - and nothing else staged meanwhile either.)
				const starting = last < first;
				logLine(
					starting
						? "staging: held till the page's own start is over"
						: `staging: parts ${first + 1}-${last + 1} of ${parts.length} in, ${lacking === undefined ? "waits till the game wants more" : "no more of it built beside the picture"}`,
				);
				if (!starting) {
					st.quiet?.();
				}
				// (Its builder as good as up meanwhile, as far as the page's
				// room goes: see held.ts buildWaits. Not where the page has all
				// of it that it wants for now.)
				const about = () =>
					!noRoomNow() &&
					(starting ||
						buildingFirst > 0 ||
						(last + 1 < parts.length && wantsOf(st).held));
				const was = about();
				const waits = was ? buildWaits() : undefined;
				waiting = true;
				try {
					await once(st, () => {
						const next = nextPart(st, first, last, parts.length);
						return (
							(next !== undefined &&
								!(next && noRoomNow() && next.k === lacking)) ||
							clockSoon() ||
							about() !== was
						);
					});
				} finally {
					waiting = false;
					waits?.();
				}
				if (st.off) {
					throw abandoned();
				}
				logLine(
					starting
						? `staging: the page's start over after ${((performance.now() - from) / 1000).toFixed(1)} s, staged from now`
						: `staging: wanted again after ${((performance.now() - from) / 1000).toFixed(0)} s`,
				);
				continue;
			}
			({ k, fresh } = next);
			if (fresh && last >= first) {
				logLine(
					`staging part ${k + 1}/${parts.length} first: the game went on to it from part ${last + 1}`,
				);
			}
		}
		const part = parts[k]!;
		let got: Awaited<ReturnType<typeof one>>;
		// (A game staged afresh from where the page jumped to: the parts begun
		// already that it comes to - see SIDE BY SIDE - are its own all the same,
		// not staged again.)
		const begun = early.get(k);
		early.delete(k);
		askedUpTo = fresh ? k : Math.max(askedUpTo, k);
		while (early.has(askedUpTo + 1)) {
			askedUpTo += 1;
		}
		sideBySide();
		// (A builder as good as up for as long as a page watches it built: held
		// till the page's own start is over, say - see held.ts buildWaits. Not
		// counted, a phone climbed to a richer step of detail in between, only to
		// come down again as the builder came up.)
		const waits = paced && st.watching.size > 0 ? buildWaits() : undefined;
		try {
			got = await (ahead?.[k] ??
				begun ??
				one(part, `${k + 1}/${parts.length}`, paced ? k : undefined));
		} catch (error) {
			if (error !== jumpedPast) {
				throw error;
			}
			const passed = passedBy(st, k);
			logLine(
				`staging part ${k + 1}/${parts.length}: put down, ${passed ? "the game went on past it" : "no room for it beside the picture"}`,
			);
			if (!passed) {
				askedUpTo = last;
			}
			continue;
		} finally {
			waits?.();
		}
		// (No part of the game till its strides are in: see STRIDES AHEAD.)
		const { tl } = got;
		const strideBytes = await got.strides;
		if (st.off) {
			throw abandoned();
		}
		// (Somebody to be seen in it, since it was asked for: again, whole.)
		if (tl.rough && toBeSeen(st, k)) {
			continue;
		}
		// A clip from a period's first moments: the period before it staged
		// too, and the clip's on the end of it - the game played on into it,
		// as it was (see CLIP_LEAD_IN).
		const i = all.findIndex((p) => p.from === part.from);
		if (k === 0 && only && i > 0) {
			st.leadFrom = tl.from;
			if (clipFrom !== undefined && leadsIn(st, tl, clipFrom)) {
				const before = await one(all[i - 1]!, "before it");
				const bytes = await before.strides;
				if (st.off) {
					throw abandoned();
				}
				st.sofar = before.tl;
				madeWith(before.tl, undefined, before.tl);
				st.leadIn = true;
				countStaged(st, sizeCarried(before.tl) + bytes, true);
			}
		}
		// (A game staged afresh from a part the page jumped to: a picture of
		// the game of its own - see Court3D's going on into the next part -
		// what was staged before let go of.)
		const again = fresh && last >= first;
		if (fresh) {
			first = k;
			st.rough.clear();
			if (again) {
				st.sofar = undefined;
				st.ahead = st.ahead.filter((x) => x.tl === tl);
				id = ++stagings;
			}
		}
		if (tl.rough) {
			st.rough.add(k);
		}
		last = k;
		st.from = first;
		const sofar = st.sofar ? mergeCourt(st.sofar, tl) : tl;
		sofar.staging = id;
		aheadOf.set(sofar, st.ahead);
		stagingOf.set(sofar, st);
		madeWith(sofar, st.sofar, tl);
		// (The first part in, told already, let go of once there is more: a
		// quarter of a game's moves kept for nothing - and on a phone gone
		// through again at every clear-up of the page's memory, all game.)
		if (st.sofar || again) {
			st.first = Promise.resolve(sofar);
		}
		const afresh = !st.sofar;
		st.sofar = sofar;
		countStaged(st, sizeCarried(tl) + strideBytes, afresh);
		const final = first === 0 && last === parts.length - 1;
		if (final) {
			st.done = true;
		}
		if (onPage) {
			if (final) {
				firstIn(sofar);
				return;
			}
			// (A frame drawn between parts: the warm-ups go on.)
			await new Promise((resolve) => setTimeout(resolve, 0));
			continue;
		}
		if (told) {
			tellMore(st, sofar);
		} else {
			told = true;
			firstIn(sofar);
		}
		// (Any of it only laid out: gone on with if that is wanted whole.)
		if (final && st.rough.size === 0) {
			return;
		}
	}
};

// HOW SOON INTO A PERIOD A CLIP OF IT IS NOT STAGED ON ITS OWN (ms). Each
// part is staged by itself, and what goes on as it takes over is worked
// out from what came before it - the game so far, played straight on into
// it; staged on its own, only what the part has of that: who stood where.
// A moment on they are the same (see evaluate.ts's tookOver), but in the
// first few seconds a man can be turned some other way, an inch off. A clip
// from then: the part before it staged too, and the clip's on the end of
// it - the game as it was played.
export const CLIP_LEAD_IN = 6000;
// (A clip from line `from` of a staging, as far as it is in: one that wants
// the part before it, and has not got it.)
const leadsIn = (st: Staging, tl: Staged, from: number): boolean =>
	!st.leadIn &&
	st.leadFrom !== undefined &&
	snapForCursor(tl, from) < st.leadFrom + CLIP_LEAD_IN;

// The stagings under way (each till it is all in, or given up) - whether
// each is a clip's (see stageLines), and when it is done or waits for its
// next part to be wanted (see nextPart): no longer in the way of a clip staged
// ahead.
const running = new Map<
	Promise<unknown>,
	{ st: Staging; clip: boolean; quiet: Promise<unknown> }
>();
// Whether a game staged side by side has parts still to be asked for: the
// next waits only for the director to be told from the one before it (see
// SIDE BY SIDE), and a builder done with its own meanwhile is the one it
// goes to. (Alex's iPhone, 2026-12-21: a builder free 2.4 s before a game's
// fifth part of twelve was put down as done with, and that part took a fresh
// one 13.7 s: twice the time a line of the parts round it.)
const partsToAsk = (): boolean =>
	[...running.values()].some(({ st }) => !st.off && st.toCome?.() === true);
const partsToCome = (): boolean => sideBySideNow() && partsToAsk();

// (`after`: not begun till then.)
const begin = (
	full: CourtInput,
	key: string | undefined,
	only?: CourtPart[],
	after?: Promise<unknown>,
	clipFrom?: number,
	start?: number,
): Staging => {
	let resolve!: (tl: Staged) => void;
	let reject!: (error: unknown) => void;
	const first = new Promise<Staged>((res, rej) => {
		resolve = res;
		reject = rej;
	});
	// (Let go before any of it was in - staged on the page, it is all in at
	// once - nobody may be waiting on it any more.)
	first.catch(() => undefined);
	const st: Staging = {
		key,
		gid: full.gid,
		sofar: undefined,
		partsIn: [],
		partsThrough: [],
		from: 0,
		first,
		watching: new Set(),
		asked: new Set(),
		rank: 0,
		off: false,
		timer: undefined,
		watched: false,
		done: false,
		leadFrom: undefined,
		leadIn: false,
		ahead: [],
		bytes: 0,
		rough: new Set(),
		...(start ? { start } : {}),
	};
	let settled = false;
	const go = () =>
		st.off
			? Promise.reject(abandoned())
			: run(
					st,
					full,
					(tl) => {
						settled = true;
						resolve(tl);
					},
					only,
					clipFrom,
				);
	const going = after ? after.then(go) : go();
	const quiet = new Promise<void>((resolve) => {
		st.quiet = resolve;
	});
	running.set(going, {
		st,
		clip: !!only,
		quiet: Promise.race([going.catch(() => undefined), quiet]),
	});
	going.then(
		() => running.delete(going),
		() => running.delete(going),
	);
	going.catch((error: unknown) => {
		// (One that failed is not kept: the next ask tries again.)
		watchedNow.delete(st);
		if (kept === st) {
			clearTimeout(st.timer);
			kept = undefined;
		}
		for (const [id, c] of clips) {
			if (c === st) {
				clips.delete(id);
			}
		}
		if (!settled) {
			reject(error);
			return;
		}
		if (!st.off) {
			console.error("3D court failed to stage the rest of the game", error);
			tellFail(st, error);
		}
		st.watching.clear();
	});
	return st;
};

// A CLIP OF THE GAME (see HighlightClip) - or a recap's plays of it (see
// the Nightly Recap): the parts its lines are in (the period a play is in,
// or the periods from a recap's first play to its last), staged just as the
// game is staged - each part's director goes through the play-by-play from
// the start, so a part on its own is that part of the game - not the game
// from the start up to them, a minute and more on a phone for a play in the
// last period. The first of them as soon as it is in, each after it to `w`
// as it comes, as a game's. (The last few such kept: the next play of the
// same period is there at once - and a recap's next game, staged ahead,
// there when it is on: see prestage.ts.)
const CLIPS_KEPT = 3;
// (And each let go once it has not been asked for this long, nor watched:
// a recap's last periods kept for good were tens of megabytes held through
// the next game watched, its own staging on top - a phone counts it all as
// the page's memory, see stager.ts IDLE_MS.)
const CLIP_KEEP_MS = 10 * 60_000;

// A clip's lines, first to last - and a recap's, each of its plays (see
// recapPlays.ts): only the periods they are in staged, not the ones between
// them (staged, they were a minute and more on a phone for nothing: see
// sameGame.test.ts for the later period put on the end of the earlier).
export type ClipLines = CourtPart & {
	picks?: readonly CourtPart[];
	// (Staged ahead of its turn: how soon it is wanted - see Staging.rank.)
	rank?: number;
};

// A play from a period's first seconds (see CLIP_LEAD_IN): the period before
// it staged too. Told before anything is staged by the game clock - the
// court's time from the period's start is never less than the clock's - and
// one it can't tell for, taken for one.
const LEAD_IN_CLOCK_S = CLIP_LEAD_IN / 1000 + 1;
const clockAt = (events: readonly any[], from: number, to: number) => {
	for (let i = from; i <= to; i++) {
		const c = events[i]?.clock;
		if (typeof c === "number" && Number.isFinite(c)) {
			return c;
		}
	}
	return undefined;
};
export const partsWanted = (
	events: readonly any[],
	lines: ClipLines,
): CourtPart[] => {
	const all = partsOf(events);
	if (!lines.picks || lines.picks.length === 0) {
		return all.filter(
			(part) => !(part.to < lines.from || part.from > lines.to),
		);
	}
	const want = new Set<number>();
	for (const pick of lines.picks) {
		all.forEach((part, k) => {
			if (part.to < pick.from || part.from > pick.to) {
				return;
			}
			want.add(k);
			if (k === 0 || pick.from > part.to || want.has(k - 1)) {
				return;
			}
			const start = clockAt(events, part.from, part.to);
			const at = clockAt(events, Math.max(pick.from, part.from), part.to);
			if (
				start === undefined ||
				at === undefined ||
				start - at < LEAD_IN_CLOCK_S
			) {
				want.add(k - 1);
			}
		});
	}
	return [...want].sort((a, b) => a - b).map((k) => all[k]!);
};
const clips = new Map<string, Staging>();
const keptClip = (st: Staging) => [...clips.values()].includes(st);
const keepClipFor = (id: string, st: Staging) => {
	clearTimeout(st.timer);
	st.timer = setTimeout(() => {
		if (clips.get(id) !== st) {
			return;
		}
		if (st.watching.size > 0) {
			keepClipFor(id, st);
			return;
		}
		clips.delete(id);
		if (unwanted(st)) {
			giveUp(st);
		}
	}, CLIP_KEEP_MS);
};
const stageLines = (
	full: CourtInput,
	key: string | undefined,
	lines: ClipLines,
	w?: StagingWatch,
): Promise<Staged> => {
	const want = partsWanted(full.events, lines);
	if (want.length === 0) {
		return Promise.reject(
			new Error("3D court: no part of the game holds the clip"),
		);
	}
	let id =
		key === undefined
			? undefined
			: `${key}|${want.map((p) => `${p.from}-${p.to}`).join(",")}`;
	let had = id === undefined ? undefined : clips.get(id);
	// (Staged for a clip from later on in its period, without the period
	// before it: staged again, with it - see CLIP_LEAD_IN.)
	if (had?.sofar && leadsIn(had, had.sofar, lines.from)) {
		id = `${id}|before`;
		had = clips.get(id);
	}
	if (!had && !w && staged.onPage()) {
		// (No worker: staged ahead on the page's own thread, it would stop the
		// picture now on the screen dead - staged when it is wanted instead.)
		return Promise.reject(new Error("3D court: not staged ahead on the page"));
	}
	if (had && id !== undefined) {
		// (The most lately asked for kept last.)
		clips.delete(id);
		clips.set(id, had);
		if (lines.rank !== undefined) {
			had.rank = lines.rank;
		}
		keepClipFor(id, had);
		return answerOf(had, watch(had, w));
	}
	// (Staged ahead of its turn - no page watching it yet: not before a
	// game under way is all in, not slowing the game on the screen; behind
	// any clip's under way - see Staging.rank.)
	const st = begin(
		full,
		id,
		want,
		w
			? undefined
			: Promise.allSettled(
					[...running.values()].filter((r) => !r.clip).map((r) => r.quiet),
				),
		lines.from,
	);
	st.rank = lines.rank ?? (w ? 0 : 1);
	if (id !== undefined) {
		clips.set(id, st);
		keepClipFor(id, st);
		while (clips.size > CLIPS_KEPT) {
			// (One a page is done with goes first - then the recap's game
			// staged ahead that is wanted last.)
			// (Never the one just asked for.)
			const all = [...clips].filter(([, c]) => c !== st);
			const pick =
				all.find(([, c]) => c.watched && c.watching.size === 0) ??
				all
					.filter(([, c]) => c.watching.size === 0)
					.sort(([, a], [, b]) => b.rank - a.rank)[0] ??
				all[0];
			if (!pick) {
				break;
			}
			const [oldest, was] = pick;
			clips.delete(oldest);
			if (unwanted(was)) {
				giveUp(was);
			}
		}
	}
	return answerOf(st, watch(st, w));
};

// The game: the first part of it once it is in - or, already staged on, as
// far as it is staged - and the rest to `w` as each part comes. `lines`: a
// clip's, from its first line to its last - only the part of the game they
// are in, unless the whole game is staged (or staging) here already.
const fullOf = (input: CourtInput): CourtInput => ({
	...input,
	// (Each shot taken where the sim had it taken - see common/shotSpots.ts.)
	events: withShotsAt(input.events),
	step: input.step ?? stepHere(),
	possession: input.possession ?? possessionSimHere(),
	floor: input.floor ?? floorHere(),
	learned: input.learned ?? learnedHere(),
	film: input.film ?? filmHere(),
	// (The lab-captured bodies are gone from the game: only a test asks
	// for them.)
	moves: input.moves ?? false,
});
export const stageCourt = (
	input: CourtInput,
	w?: StagingWatch,
	lines?: ClipLines,
	start?: number,
): Promise<Staged> => {
	const full = fullOf(input);
	// (Read back on the page by it: see moves/read.ts.)
	if (full.moves) {
		loadLibrary().catch(() => undefined);
	}
	// (The finishes at the rim from film, drawn on the page: see
	// moves/finish.ts.)
	loadFinishes().catch(() => undefined);
	// (And the film its men go by, if they do: see film/load.ts.)
	if (full.film) {
		loadFilm().catch(() => undefined);
	}
	let key: string | undefined;
	try {
		key = keyOf(full);
	} catch {
		key = undefined;
	}
	const watched =
		key !== undefined &&
		kept?.key !== key &&
		[...watchedNow].find((st) => st.key === key && st.saves && !st.off);
	if (watched) {
		keep(watched);
	}
	// (A clip: not of one staged from part way - it may be before that.)
	if (key !== undefined && kept?.key === key && !(lines && kept.from > 0)) {
		logLine(
			`staging game ${full.gid ?? "?"}: ${kept.sofar ? `kept, staged to line ${kept.sofar.upTo ?? "end"}` : "already under way"}`,
		);
		keepFor(kept);
		const had = kept;
		if (had.sofar && isLight(had.sofar)) {
			return wholeAgain(had).then(
				() => answerOf(had, watch(had, w)),
				() => {
					if (kept === had) {
						kept = undefined;
					}
					giveUp(had);
					return stageCourt(input, w, lines, start);
				},
			);
		}
		return answerOf(had, watch(had, w));
	}
	if (lines) {
		logLine(
			`staging game ${full.gid ?? "?"}: a clip, lines ${lines.from}-${lines.to}`,
		);
		return stageLines(full, key, lines, w);
	}
	// (Begun once its page watches it - a moment on, after `watch` below: what
	// that page wants of it asked from its very first part, which waits for
	// the page's own start - see START ORDER.)
	const st = begin(
		full,
		key,
		undefined,
		w ? Promise.resolve() : undefined,
		undefined,
		start,
	);
	// (No page's yet - staged ahead of being watched: for later, till one
	// watches it - see Staging.rank. Nothing of it staged beside a playing
	// picture then, whoever asked for it and whenever.)
	st.rank = w ? 0 : 1;
	st.saves = partsOf(full.events);
	if (key !== undefined) {
		keep(st);
	}
	return answerOf(st, watch(st, w));
};
// (The one kept from now on, in place of the one that was.)
const keep = (st: Staging) => {
	const was = kept;
	kept = st;
	keepFor(st);
	if (was) {
		clearTimeout(was.timer);
		if (unwanted(was)) {
			giveUp(was);
		}
	}
};

// ENOUGH OF A GAME FIRST, THEN ITS PICTURE (see buildFirst.ts): from the part
// the page is on (`at`) through the one its picture can start on (`through`),
// nothing of the 3D on the page meanwhile - and nothing past that part begun
// (a phone's two builders, sharing out all there is, had five parts under way
// and the first of them in twice as late). The rest goes on once `signal`
// lets go of this, or the page's court asks for the game: held while the
// picture starts (see START ORDER), then by one builder beside it, each part
// in long before the game gets to it - a phone builds a game some fifty times
// as fast as it plays. (`through` looked at again at every word that more is
// wanted: a lead-in still up over no court at all, it goes on meanwhile.)
// (`whole`: nothing of it beside the picture at all - see A STRETCH AT A TIME.)
// All of it, or
// already saved on this device: no builder left at all. `told`: how far it
// is, 0 to 1, as each part comes in. Undefined: let go of first (`signal`),
// or failed.
export const stageFirst = async (
	input: CourtInput,
	at: number,
	told: (done: number) => void,
	signal: AbortSignal,
	through: () => number = () => Infinity,
	// (Nothing of it to be built beside its picture: see Wants, A STRETCH AT A
	// TIME.)
	whole = false,
	// (Which of its parts are to be seen, if not all: see Wants.)
	seen?: readonly boolean[],
	// ITS PICTURE BEGUN MEANWHILE: told it is there as soon as those parts are
	// in, their men's strides a moment behind them (a second of an iPhone's, of
	// the three and more its first part took: every log of 2026-12-25 to 29).
	// The court has a second of its own to do by then that asks nothing of the
	// game - its men made - and waits for the game so far with that done, which
	// no part is of till its strides are in, as ever (see STRIDES AHEAD).
	stridesAfter = false,
): Promise<"saved" | "staged" | undefined> => {
	const full = fullOf(input);
	const key = keyOf(full);
	const parts = partsOf(full.events);
	if (
		await allSaved(
			savedGameOf(key, full.gid),
			parts.slice(at, whole ? through() + 1 : undefined),
		)
	) {
		// (Any started for it before it came not wanted - its picture is next.)
		staged.putDown();
		return "saved";
	}
	const from = parts[at]?.from ?? 0;
	const to = (parts[through()] ?? parts.at(-1)!).to + 1;
	const lines = Math.max(1, to - from);
	// (Every builder there is to it, now: the others that might have been next
	// put aside, as far as they are.)
	for (const [soonKey, putAside] of soonNow) {
		if (soonKey !== key) {
			putAside();
		}
	}
	buildingFirst += 1;
	// (Under way already, by one builder in turn beside the picture before
	// this: by two from now - see stager.ts's `share`.)
	staged.again();
	try {
		return await builtFirst(
			full,
			key,
			at,
			through,
			from,
			to,
			lines,
			told,
			signal,
			input,
			whole,
			seen,
			stridesAfter,
		);
	} finally {
		buildingFirst -= 1;
	}
};
// (Gone through by the director and laid out, a part is so much of the way:
// by one builder in turn a good many are, one after another, before any of them
// is in.)
const THROUGH_SHARE = 0.4;
// (How many games are building first now: see PHONE_TAB_MB's buildingFirst.)
let buildingFirst = 0;
// ... and on till the court itself is on the page, though enough of it is in:
// its lead-in up over nothing of the 3D meanwhile. The call that comes back,
// once it is.
export const nothingUpYet = (): (() => void) => {
	let up = false;
	buildingFirst += 1;
	return () => {
		if (!up) {
			up = true;
			buildingFirst -= 1;
		}
	};
};
const builtFirst = async (
	full: CourtInput,
	key: string,
	at: number,
	through: () => number,
	from: number,
	to: number,
	lines: number,
	told: (done: number) => void,
	signal: AbortSignal,
	input: CourtInput,
	whole: boolean,
	seen: readonly boolean[] | undefined,
	stridesAfter: boolean,
): Promise<"staged" | undefined> => {
	let far = 0;
	const inSoFar = (n: number) => {
		const now = Math.min(1, n / lines);
		if (now > far) {
			far = now;
			told(now);
		}
	};
	// (Let go of, the page's answer is never given: see answerOf.)
	const letGo = new Promise<undefined>((resolve) => {
		signal.addEventListener("abort", () => resolve(undefined), {
			once: true,
		});
	});
	// (Each of them in, as its builder has staged it.)
	const wanted = partsOf(full.events).filter(
		(part) => part.from >= from && part.to < to,
	);
	let allIn!: (is: "in") => void;
	const inHere = new Promise<"in">((resolve) => {
		allIn = resolve;
	});
	try {
		const first = await Promise.race([
			stageCourt(input, {
				// (Looked at right away, below: enough of it in.)
				more: stagingWantsMore,
				along: (parts, through) => {
					const linesOf = (some: readonly CourtPart[]) =>
						some
							.filter((part) => part.from >= from)
							.reduce((n, part) => n + part.to + 1 - part.from, 0);
					inSoFar(
						linesOf(parts) +
							THROUGH_SHARE *
								linesOf(through.filter((part) => !parts.includes(part))),
					);
					if (
						stridesAfter &&
						wanted.every(({ from }) => parts.some((p) => p.from === from))
					) {
						allIn("in");
					}
				},
				signal,
				wants: () => ({
					at,
					through: through(),
					whole,
					seen: seen && ((k) => seen[k] !== false),
				}),
			}),
			letGo,
			inHere,
		]);
		if (!first) {
			return undefined;
		}
		if (first === "in") {
			return signal.aborted || kept?.key !== key ? undefined : "staged";
		}
		inSoFar((first.upTo ?? full.events.length) - from);
	} catch {
		return undefined;
	}
	const st = kept;
	if (signal.aborted || !st || st.key !== key) {
		return undefined;
	}
	// (Enough of it in - or all of it, from the part it began at, and each
	// part's strides. From its page's part on: one likely to be next may have
	// begun further on - see stageSoon.)
	const lastOfIt =
		partsOf(full.events).find((part) => part.from >= from)?.to ?? Infinity;
	const isIn = () =>
		(st.sofar?.upTo ?? Infinity) >= to &&
		(haveOf(st.sofar)?.line ?? 0) <= lastOfIt;
	const all = whole || to >= full.events.length;
	await once(
		st,
		() =>
			signal.aborted ||
			kept !== st ||
			(st.sofar !== undefined && isIn() && (!all || st.asked.size === 0)),
	);
	if (signal.aborted || st.off || kept !== st || !isIn()) {
		return undefined;
	}
	if (all) {
		staged.putDown();
	}
	return "staged";
};

// A STRETCH AT A TIME, with no room for a builder beside the picture (see
// buildFirst.ts): through which part to build a game before its picture comes up
// - the period part `at` is in, to its end. There the picture is let go of, in
// the break, the next stretch built with nothing of the 3D on the page, and the
// picture back up on it. (All of a game first, it was before: 25 to 49 s of an
// iPhone's before there was anything to see, a quarter of it some 13.)
//
// As many more periods as it takes for `least` of the game (a share of its
// lines) to be watched before the next stop, and what is left after it, if that
// is less - and on through what there is of it already, built here or saved: with
// nothing to build of the period `at` is in, up at once. `seen`: see Wants.
export const stretchThrough = async (
	input: CourtInput,
	at: number,
	least = 0,
	seen?: readonly boolean[],
): Promise<number> => {
	const full = fullOf(input);
	const key = keyOf(full);
	const parts = partsOf(full.events);
	const end = parts.length - 1;
	const saved = savedGameOf(key, full.gid);
	const notWhole = new Set(await notSaved(saved, parts));
	const notRough = seen
		? new Set(await notSaved(roughOf(saved), parts))
		: notWhole;
	const st = kept?.key === key && !kept.off ? kept : undefined;
	const toSee = (k: number) => seen?.[k] !== false;
	const isIn = (part: CourtPart, k: number) =>
		st?.sofar !== undefined &&
		k >= st.from &&
		part.to < (st.sofar.upTo ?? Infinity) &&
		!(toSee(k) && st.rough.has(k));
	const toBuild = parts.map(
		(part, k) =>
			!isIn(part, k) && notWhole.has(part) && (toSee(k) || notRough.has(part)),
	);
	const linesOf = (from: number, to: number) =>
		parts[to]!.to + 1 - parts[from]!.from;
	const all = linesOf(0, end);
	let through = at - 1;
	let building = false;
	while (through < end) {
		let to = through + 1;
		while (to < end && !startsPeriod(full.events, parts[to + 1]!.from)) {
			to += 1;
		}
		const more = toBuild.slice(through + 1, to + 1).includes(true);
		const has = through >= at ? linesOf(at, through) : 0;
		if (
			has > 0 &&
			more &&
			(!building ||
				(has >= least * all &&
					linesOf(through + 1, end) >= least * all &&
					parts.some((_, k) => k >= at && k <= through && toSee(k))))
		) {
			break;
		}
		building ||= more;
		through = to;
	}
	return through;
};

// How much of a game, from this part on (`through` that one), is still to be
// built: 1, all of it; 0, it is all saved here (see ahead.ts). (By its lines:
// what a part takes to build goes by them.)
export const leftToBuild = async (
	input: CourtInput,
	at: number,
	through = Infinity,
): Promise<number> => {
	const full = fullOf(input);
	const parts = partsOf(full.events).slice(at, through + 1);
	const left = await notSaved(savedGameOf(keyOf(full), full.gid), parts);
	const linesOf = (some: readonly CourtPart[]) =>
		some.reduce((sum, { from, to }) => sum + to - from + 1, 0);
	return left.length === 0 ? 0 : linesOf(left) / linesOf(parts);
};

// Not wanted after all (a league-mate's game, turned down): let it go now -
// and if it is still being staged, stop that (see stager.ts's abandon).
export const dropStagedCourt = (gid: number) => {
	if (kept?.gid === gid) {
		const st = kept;
		kept = undefined;
		giveUp(st);
	}
};

// A GAME STAGED AHEAD, ITS PARTS SAVED ON THIS DEVICE (see ahead.ts): the
// whole of it, nothing on the screen, then let go of here - read back from
// where it is saved once its page comes up, no worker beside the picture
// (see savedParts.ts) - and the worker put down. Already saved here, it is
// not staged at all. (Watched meanwhile, it is that page's from then on: let
// go of as any other.) Whether it was staged (false: saved already).
// (`at`: from that part on, a game going on already.)
// `wanted`: whether it still is, as it is about to begin.
export const stageAhead = async (
	input: CourtInput,
	at = 0,
	wanted: () => boolean = () => true,
): Promise<boolean> => {
	const full = fullOf(input);
	const key = keyOf(full);
	if ((await leftToBuild(input, at)) === 0) {
		return false;
	}
	if (kept?.key === key && kept.watched) {
		return false;
	}
	// (A picture come up while what is saved of it was looked for: not begun.)
	if (!wanted()) {
		throw abandoned();
	}
	await stageCourt(input, undefined, undefined, at);
	const st = kept;
	if (!st || st.key !== key) {
		throw abandoned();
	}
	// (All of it, and each part's strides - saved as they come. Or failed,
	// or put aside for another game: no longer the one kept.)
	const allIn = () => st.sofar !== undefined && st.sofar.upTo === undefined;
	await once(st, () => (allIn() && st.asked.size === 0) || kept !== st);
	if (st.off || !allIn()) {
		throw abandoned();
	}
	if (kept === st && !st.watched) {
		kept = undefined;
		giveUp(st);
		staged.putDown();
	}
	return true;
};

// THE GAMES LIKELY TO BE NEXT, A PIECE OF EACH IN HAND (see nextUp.ts): parts
// `at` through `through` of a game not on the screen - as they are by now, the
// league's clock going on meanwhile, with this much of it staged - built beside
// the picture of the one that is and saved on this device, by the one builder
// there is for that, in turn with that game's own parts, those going first
// whenever they are needed sooner (`hand`: see Wants). Then let go of here: read back once its
// page comes up (see savedParts.ts) - or, its page up meanwhile, the page's from
// then on. (Another game's page up, building what its picture comes up on: put
// aside, the parts in kept.) Whether they are all here.
const soonNow = new Map<string, () => void>();
export const quietPicture = () =>
	playingNow.size > 0 && startingNow.size === 0 && buildingFirst === 0;
// (Nothing of the 3D on the page yet, a game being built for it.)
export const nothingOfItUp = () => buildingFirst > 0 && sideBySideNow();
export const stageSoon = async (
	input: CourtInput,
	wants: (sofar: Staged | undefined) => { at: number; through: number },
	hand: (k: number) => number,
	signal: AbortSignal,
): Promise<boolean> => {
	const now = wants(undefined);
	if ((await leftToBuild(input, now.at, now.through)) === 0) {
		return true;
	}
	const full = fullOf(input);
	const key = keyOf(full);
	if (
		signal.aborted ||
		!quietPicture() ||
		kept?.key === key ||
		[...watchedNow].some((st) => st.key === key)
	) {
		return false;
	}
	const parts = partsOf(full.events);
	const st = begin(full, key, undefined, Promise.resolve());
	st.rank = 1;
	st.saves = parts;
	const mine = new AbortController();
	const stop = () => mine.abort();
	signal.addEventListener("abort", stop, { once: true });
	soonNow.set(key, stop);
	let failed = false;
	const fail = () => {
		failed = true;
		stagingWantsMore();
	};
	st.first.catch(fail);
	watch(st, {
		more: stagingWantsMore,
		fail,
		signal: mine.signal,
		wants: () => ({ ...wants(st.sofar), hand, soon: true }),
	});
	const allIn = () =>
		st.sofar !== undefined &&
		(st.sofar.upTo ?? Infinity) >
			(parts[wants(st.sofar).through] ?? parts.at(-1)!).to &&
		st.asked.size === 0;
	// (Its page up: the page's from here on.)
	const taken = () => st.watching.size > 1;
	await once(st, () => failed || mine.signal.aborted || taken() || allIn());
	const done = !failed && !st.off && allIn();
	signal.removeEventListener("abort", stop);
	soonNow.delete(key);
	// (No page watching it, it goes with this: see watch.)
	stop();
	return done;
};
