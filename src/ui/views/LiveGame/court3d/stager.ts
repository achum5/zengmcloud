import { setStagedEarly, setStagingTick } from "./stagingTick.ts";
import {
	sizedAs,
	sizeOf,
	workerAtWork,
	workerDown,
	workerReport,
	workerSaid,
	workerUp,
	type WorkerHeld,
} from "./held.ts";

// STAGING A GAME OFF THE PAGE, for any sport. A whole game takes a director
// seconds to stage - longer on a phone - and staged on the page's own
// thread, nothing on the page moves while it is: a black picture, a page
// that will not answer. So it is staged in a worker of its own (src/court
// for basketball, src/field for football), and only here if that worker
// cannot be had.

// A worker on a game says it is still at it every second or so (see
// stagingTick.ts). Silent this long, it is taken for put down - a phone
// puts a worker down for the memory a whole game takes, and says nothing -
// and the game goes back to whoever asked (see stageCourt.ts), not left
// waiting on an answer that will never come: the page sat on the warm-ups
// for good. (Till the first word on a game, longer: a worker that never
// says anything - not every sport's does - is given a whole game's time.)
const QUIET_MS = 40_000;
const QUIET_FIRST_MS = 240_000;

// NOT UP. A worker says it is up as soon as its code has run, before any of
// what it is asked for. Not up this long, another is started in its place
// and asked for all of it - the first of all with its code still to fetch,
// one after it with the code here already, up in a second or two. (A phone's
// can say nothing at all from the moment it is started - Alex's iPhone,
// 2026-12-22 - and waited on as one at its game is, the picture stood at the
// end of what was staged for minutes.) And after so many of them: the game
// staged here, as where no worker is to be had.
const UP_FIRST_MS = 60_000;
const UP_AGAIN_MS = 10_000;
const UP_TRIES = 3;
const cameUp = new Set<string>();

// NOTHING LEFT TO STAGE: the worker put down after this long, and a fresh
// one started for the next game. Kept on, a worker holds on to what staging
// left it (a game's quarters staged, about 110 MB each under JavaScriptCore,
// most of it never given back while it sits idle), and a phone counts that
// as the page's own memory: past a share of the phone's, every other time
// the browser clears up the page's memory it goes through all of it (see
// gpu/meter.ts) - frames late for as long as the game goes on.
const IDLE_MS = 20_000;
// ... and on a phone (see makeStager's `idleMs`), sooner: under Safari's
// JavaScriptCore, a worker that has just staged a part holds 200-300 MB
// that it gives back only when it is put down - kept the 20 s, all of it
// over the first seconds of the game on the screen (a game's key plays,
// say, shown once every part is in), as a phone that was near the end of
// its memory as the game came up let go of the page altogether. A game's
// next part, or the next game staged ahead, is asked for straight away -
// not left for a fresh worker.
export const IDLE_PHONE_MS = 2000;

// THE PAGE AWAY (another app, the phone locked): a phone holds the page and
// its workers meanwhile, so a worker's silence over it says nothing - and a
// timer due meanwhile fires as the page comes back, before the worker has
// had a moment to say anything. (A game staging fine was taken for put down
// after the page was away two minutes, and its last quarter staged again
// the plain way.) So silence over a time the page was away, or a timer that
// fired well after it was due (the page held without being hidden), is not
// taken for put down: the worker is given its time again from now.
const LATE_MS = 5000;

// ONE OF TWO SAYING NOTHING (see serveStaging's HALVES). Each says it is at
// it every second, whatever it is on, so silence shows soon (measured
// 2026-12-22, WebKit, two games at once on four cores: never more than 1.8 s
// between two words). The second of them up within UP_MS of its start - as
// the first is, started with it - by the time there is any of its share to
// do (UP_LEAST_MS more, if that is later), and never quiet for PAIR_QUIET_MS
// on it: or the first does its share too, from where it was asked for -
// nothing gone through again. (Alex's iPhone, 2026-12-22: the second of the two
// never said a word, and the game stood still for the whole of QUIET_MS.)
const UP_MS = 5000;
const UP_LEAST_MS = 1000;
const PAIR_QUIET_MS = 12_000;

// ONE BUILDER, THE TWO SHARES OF EACH PIECE IN TURN (see serveStaging's
// HALVES): beside a picture playing there is room for one builder on a phone,
// and one doing both kinds of work holds the code of both. So it lays out a
// good many pieces first, each kept here as laid out - a few hundred kB -
// then is put down, all it holds with it, and a fresh one plays them out, in
// turn. How many at a time goes by how many the game on the screen has to go
// on with before the first of them is needed (each says so: `inTurn`):
// TURN_PER for each of those, for each turn costs a fresh worker its code to
// compile. With none left it is that one next, whatever else there is and
// whichever the turn - a game gone on past what is staged of it, say, stands
// still till it is in: all of it by one fresh worker, not two of them one
// after the other. (WHOLE_MOST such and no more: 207 MB at its most for one
// piece, 245 for two, where a turn of twelve laid out is 272 - bun, one game.)
const TURN_PER = 4;
// (However many it has in hand: what is laid out is held here till it is
// played out, half a MB and more a piece. A fast phone laid out all the rest of
// a game in the one turn, 37 of them, with the picture up: 2026-12-27.)
const TURN_MOST = 12;
const WHOLE_MOST = 2;
// (SHORT OF MEMORY, this many and no more to one builder, whichever the turn:
// all it has gone through is held on to till it is put down, and nothing else
// ever puts one down in the middle of its turn. A whole game's rest went
// through three of them, the phone short the whole time - Ben's iPhone 15,
// 2026-12-28, the page gone a minute and a half in. Bun, short of memory all
// along, one game's parts: 254 MB at its most for four laid out and 258 for
// four played out, where twelve were 315 and 279.)
const TURN_SHORT = 4;
// (The next on its way as the last is laid out - being looked for on this
// device first, say: waited for this long before they are played out.)
const TURN_WAIT_MS = 1000;
// GIVES WAY. A phone that hardly keeps up with the picture has the builder of
// the rest of the game to thank for much of it: a processor of its few, and its
// memory cleared up over and over (Alex's iPhone, 2026-12-28: a game at 60
// frames a second beside one, another at 30, the phone itself at a third of its
// speed; over all his logs 14 pictures in a hundred lost while a game is built
// beside them, 5 once it is). So while the picture is short of frames and there
// is time to spare (`givesWay`), it stands still between two pieces as long as
// the last took it, this long at the most: up, its code compiled, half as much
// asked of the phone, and the game in twice as late at worst.
const GIVE_MOST_MS = 3000;
const GIVE_LOOK_MS = 100;
type Turn = "laid" | "played";
type Doing = Turn | "whole";
let backAt = -Infinity;
let watching = false;
const watchAway = () => {
	if (watching || typeof document === "undefined") {
		return;
	}
	watching = true;
	document.addEventListener("visibilitychange", () => {
		if (document.visibilityState === "visible") {
			backAt = Date.now();
		}
	});
};
const heldSince = (from: number, ms: number): boolean =>
	(typeof document !== "undefined" && document.visibilityState === "hidden") ||
	backAt >= from ||
	Date.now() - from > ms + LATE_MS;

type Waiting<I, T> = {
	input: I;
	resolve: (tl: T | Promise<T>) => void;
	reject: (error: Error) => void;
	// What the caller holds (see abandon).
	promise?: Promise<T>;
	// What comes after it (see `later`), once it is in - or undefined, not
	// to be had - and whether that is told yet.
	after?: (more: unknown) => void;
	told?: true;
	// In, and the worker on to what comes after it.
	sent?: true;
	// (Told what the worker can tell of it before it is in - see
	// stagingTick.ts's stagedEarly.)
	early?: (value: unknown) => void;
	// Laid out, not played out yet: here, given to the second of two or about
	// to be (see HALVES).
	laid?: unknown;
	// (One worker's, its two shares in turn: how many more the page has to go
	// on with before it needs this one - see TURN_PER.)
	inTurn?: () => number | undefined;
};
// (Told once, whatever becomes of it.)
const tell = <I, T>(w: Waiting<I, T>, more: unknown) => {
	if (!w.told) {
		w.told = true;
		w.after?.(more);
	}
};

// What either says of one it was asked for.
type Said<T> = {
	id?: number;
	alive?: true;
	timeline?: T;
	error?: string;
	// (The timeline, and what comes after it still to come.)
	later?: true;
	after?: unknown;
	// (What it says it holds; and what it sent, as it sized it.)
	held?: WorkerHeld;
	bytes?: number;
	// (What it can tell before it is in.)
	early?: unknown;
};

// (A worker that died while it was one of two: see `paired`.)
const ONE_OF_TWO = ", one of two";

// WHAT THE SECOND OF TWO IS GIVEN (see serveStaging's HALVES), the page's
// side of it.
export type Shared<I> = {
	// What it is to have in before it can do its share of `as`: a game to
	// stage, or a rehearsal.
	needs: (as: any) => unknown;
	// What of the game goes to it with each, `had` the last it was given.
	told: (input: I, had: I | undefined) => unknown;
	size: (input: I) => number;
	// (Told as it is up and has what it needs, after so long (ms) - or that it
	// is done without: not up in time, gone quiet, or put down.)
	said?: (what: "ready" | LostMate, ms: number) => void;
};
export type LostMate = "late" | "quiet" | "down";

// `what` names it in errors ("court", "field").
// WHAT COMES AFTER IT: worked out from what was staged, once that is sent -
// not waited on before the game is (see court3d/starts.ts). The worker's
// side does it (see serveStaging); `later` here is the same, for a game
// staged on the page.
export const makeStager = <I, T>({
	compile,
	later,
	spawn,
	what,
	idled,
	notUp,
	idleMs,
	coming,
	rehearsed,
	paired,
	shared,
	inTurns,
	moreInTurn,
	turned,
	givesWay,
	short,
	putDownShort,
}: {
	compile: (input: I) => T | Promise<T>;
	later?: (out: T, input: I) => unknown;
	spawn: () => Worker;
	what: string;
	// (Told each time a worker is put down with nothing to do - see IDLE_MS.)
	idled?: () => void;
	// (... and each time another is started for one that never came up: after
	// how long - see NOT UP.)
	notUp?: (ms: number) => void;
	// (How long a worker is kept with nothing to do, if not IDLE_MS - read
	// each time.)
	idleMs?: () => number | undefined;
	// (Whether there is more on its way that is not asked for yet: with
	// nothing to do for now, not with nothing left. Not put down while there
	// is - a fresh worker works at half the pace of one well into its job,
	// all its code to compile again.)
	coming?: () => boolean;
	// (Told as a worker that has been rehearsing is given its first game:
	// how many pieces of it it got through, over how long - see REHEARSED.)
	rehearsed?: (pieces: number, ms: number) => void;
	// (Whether two workers share each game out between them rather than one
	// doing all of it, where there is a second to be had: see serveStaging's
	// HALVES. Read as each is sent.)
	paired?: () => boolean;
	shared?: Shared<I>;
	// (Whether a game on its way is to be done by one of them, its two shares in
	// turn: only the first of them rehearsed then - see TURN_PER.)
	inTurns?: () => boolean;
	// (Whether more are about to be asked for to do in turn.)
	moreInTurn?: () => boolean;
	// (Told as pieces laid out by one worker are given to a fresh one to play
	// out: how many, after how long - see TURN_PER.)
	turned?: (n: number, ms: number) => void;
	// (Whether the next of those done in turn - to be laid out, or played out -
	// can wait, for the picture beside it: see GIVES WAY.)
	givesWay?: (which: Turn) => boolean;
	// (Whether the device is short of memory: see TURN_SHORT - and told each
	// time one is put down in the middle of its turn for it.)
	short?: () => boolean;
	putDownShort?: () => void;
}): Stager<I, T> => {
	let worker: Worker | undefined;
	// The second of the two, if it is one: started for it, put down with it.
	// (Up; with what it needs in; the one it is on, the last game it was given
	// any of; and how long it has to say something, if it is to.)
	type Mate = {
		w: Worker;
		from: number;
		up?: true;
		fit?: true;
		on?: number;
		had?: I;
		quiet?: ReturnType<typeof setTimeout>;
	};
	let mate: Mate | undefined;
	const mateDown = () => {
		if (mate) {
			clearTimeout(mate.quiet);
			workerDown(mate.w);
			mate.w.terminate();
			mate = undefined;
		}
	};
	const down = () => {
		if (worker) {
			workerDown(worker);
			worker.terminate();
			worker = undefined;
		}
		mateDown();
		strays.clear();
		on = undefined;
		at = undefined;
		had = undefined;
	};
	// THE TWO SHARES IN TURN (see TURN_PER): which it is the turn of, and since
	// when. And of the worker there is: which it is at, the one it is on, and
	// the last game it was given any of.
	let turn: Turn = "laid";
	let turnFrom = 0;
	// (Waiting for the next: see TURN_WAIT_MS - or waited for already.)
	let turnWait: ReturnType<typeof setTimeout> | true | undefined;
	// (When the last piece was begun, and till when there is to be nothing after
	// it if there is to be a pause: see GIVES WAY.)
	let pieceFrom = 0;
	let giveTill = 0;
	let giving: ReturnType<typeof setTimeout> | undefined;
	const pieceOver = () => {
		const now = Date.now();
		giveTill = now + Math.min(GIVE_MOST_MS, now - pieceFrom);
	};
	let at: Doing | undefined;
	let on: number | undefined;
	let had: I | undefined;
	const nextInTurn = () => {
		if (on !== undefined || waiting.size === 0) {
			return;
		}
		clearTimeout(giving);
		const waited = turnWait === true;
		clearTimeout(turnWait === true ? undefined : turnWait);
		turnWait = undefined;
		// (Of each kind, the one needed soonest: how soon, and how many.)
		const next = {
			laid: { id: -1, soon: Infinity, many: 0 },
			played: { id: -1, soon: Infinity, many: 0 },
		};
		for (const [id, w] of waiting) {
			if (!w.inTurn) {
				continue;
			}
			const of = next[w.laid === undefined ? "laid" : "played"];
			const soon = w.inTurn() ?? Infinity;
			if (of.many === 0 || soon < of.soon) {
				of.id = id;
				of.soon = soon;
			}
			of.many += 1;
		}
		const soonest = Math.min(next.laid.soon, next.played.soon);
		const { many } = next.played;
		if (many === 0 && next.laid.many === 0) {
			turn = "laid";
			return;
		}
		const tight = short?.() ?? false;
		const most = Math.max(
			1,
			Math.min(tight ? TURN_SHORT : TURN_MOST, TURN_PER * soonest),
		);
		if (
			turn === "laid" &&
			next.laid.many === 0 &&
			many < most &&
			soonest > 0 &&
			!waited &&
			moreInTurn?.()
		) {
			turnWait = setTimeout(() => {
				turnWait = true;
				nextInTurn();
			}, TURN_WAIT_MS);
			return;
		}
		let to = turn;
		if (soonest <= 0) {
			to = next.played.soon <= 0 ? "played" : "laid";
		} else if (
			turn === "played" ? many === 0 : next.laid.many === 0 || many >= most
		) {
			to = turn === "played" ? "laid" : "played";
		}
		if (to !== turn) {
			turn = to;
			if (turn === "played") {
				turned?.(many, at === undefined ? 0 : Date.now() - turnFrom);
			}
			turnFrom = Date.now();
		}
		const doing: Doing =
			turn === "laid" && soonest <= 0 && at !== "laid" ? "whole" : turn;
		if (
			worker &&
			at === doing &&
			soonest > 0 &&
			Date.now() < giveTill &&
			givesWay?.(turn)
		) {
			giving = setTimeout(
				nextInTurn,
				Math.min(GIVE_LOOK_MS, giveTill - Date.now()),
			);
			return;
		}
		const spent = tight && doing !== "whole" && served >= TURN_SHORT;
		if (
			worker &&
			(at !== doing || spent || (doing === "whole" && served >= WHOLE_MOST))
		) {
			if (spent && at === doing) {
				putDownShort?.();
			}
			hush();
			clearTimeout(idle);
			idle = undefined;
			practice = undefined;
			down();
		}
		// (A second, from when there was room for two: rehearsed with it, say.)
		mateDown();
		const w = workerFor();
		if (!w) {
			for (const [id, entry] of waiting) {
				if (entry.inTurn) {
					waiting.delete(id);
					here(entry);
				}
			}
			return;
		}
		if (at === undefined || served === 0) {
			at = doing;
			turnFrom = Date.now();
		}
		practiceOver();
		on = next[turn].id;
		pieceFrom = Date.now();
		const { input, laid: piece } = waiting.get(on)!;
		workerAtWork(w);
		w.postMessage(
			doing === "played"
				? { id: on, input: shared!.told(input, had), laid: piece }
				: { id: on, input, ...(doing === "laid" ? { share: true } : {}) },
		);
		had = input;
		listen(QUIET_FIRST_MS);
	};
	// (Let go of, and still to be gone through by the two of them: see
	// abandon.)
	const strays = new Set<number>();
	// Whether it got going at all - and how many before it never did.
	let ready = false;
	let tries = 0;
	// (Games it has staged since it was started: see putDown.)
	let served = 0;
	// (Its rehearsal, so far: see REHEARSED.)
	let practice: { pieces: number; ms: number } | undefined;
	let unavailable = false;
	let nextId = 0;
	const waiting = new Map<number, Waiting<I, T>>();
	// The game the worker is on, and how long it has to say it is still at
	// it before it is taken for put down (see QUIET_MS).
	let quiet: ReturnType<typeof setTimeout> | undefined;
	const hush = () => {
		clearTimeout(quiet);
		quiet = undefined;
	};
	// (Nothing left for it to do: put down a while from now, if nothing
	// comes meanwhile - see IDLE_MS.)
	let idle: ReturnType<typeof setTimeout> | undefined;
	const restIdle = () => {
		clearTimeout(idle);
		idle = undefined;
		if (worker && waiting.size === 0) {
			idle = setTimeout(() => {
				idle = undefined;
				if (worker && waiting.size === 0) {
					if (coming?.()) {
						restIdle();
						return;
					}
					down();
					idled?.();
				}
			}, idleMs?.() ?? IDLE_MS);
		}
	};
	// (Whether there is any it is to be at: not one the other's to play out.)
	const onAny = () =>
		waiting.size > 0 &&
		(!mate || [...waiting.values()].some((w) => w.laid === undefined));
	const listen = (longest: number) => {
		hush();
		if (onAny()) {
			// (One of those sharing says it is at it whatever it is on: the
			// first word on a game soon as well.)
			const ms = !ready
				? cameUp.has(what)
					? UP_AGAIN_MS
					: UP_FIRST_MS
				: mate
					? Math.min(longest, PAIR_QUIET_MS)
					: shared
						? Math.min(longest, QUIET_MS)
						: longest;
			watchAway();
			const from = Date.now();
			quiet = setTimeout(() => {
				quiet = undefined;
				if (heldSince(from, ms)) {
					listen(QUIET_MS);
					return;
				}
				if (!ready && tries + 1 < UP_TRIES) {
					another(ms);
					return;
				}
				lost();
			}, ms);
		}
	};
	// (Not up in time: see NOT UP.)
	const another = (ms: number) => {
		tries += 1;
		down();
		const left = [...waiting].filter(([, w]) => !w.inTurn);
		notUp?.(ms);
		for (const [id, w] of left) {
			waiting.delete(id);
			send(w);
		}
		nextInTurn();
	};

	const here = (w: Waiting<I, T>) => {
		if (w.sent) {
			tell(w, undefined);
			return;
		}
		try {
			const out = compile(w.input);
			w.resolve(out);
			if (w.after) {
				Promise.resolve(out)
					.then((tl) => (later ? later(tl, w.input) : undefined))
					.then(
						(more) => tell(w, more),
						() => tell(w, undefined),
					);
			}
		} catch (error) {
			w.reject(error instanceof Error ? error : new Error(String(error)));
			tell(w, undefined);
		}
	};

	// The worker would not start: whatever it had is staged here, as is all
	// to come. Or it died on the job (out of memory, say): that game is not
	// to be had - better not try it again here - but the next may be, in a
	// fresh worker.
	const lost = () => {
		hush();
		clearTimeout(idle);
		idle = undefined;
		const died = `3D ${what} worker died${mate ? ONE_OF_TWO : ""}`;
		const was = on;
		down();
		// (In turn: only the one it was on handed back, the rest gone on with.)
		if (ready && was !== undefined) {
			const w = waiting.get(was);
			waiting.delete(was);
			w?.reject(new Error(died));
			if (w) {
				tell(w, undefined);
			}
			nextInTurn();
			return;
		}
		const left = [...waiting.values()];
		waiting.clear();
		if (!ready) {
			unavailable = true;
			for (const w of left) {
				here(w);
			}
			return;
		}
		for (const w of left) {
			w.reject(new Error(died));
			tell(w, undefined);
		}
	};

	const workerFor = (): Worker | undefined => {
		if (worker || unavailable || typeof Worker === "undefined") {
			return worker;
		}
		try {
			worker = spawn();
		} catch {
			unavailable = true;
			return undefined;
		}
		// (Counted while it is up, with what it says it holds: see held.ts.)
		workerUp(worker, "builder");
		ready = false;
		served = 0;
		practice = undefined;
		worker.onmessage = saidBy(worker);
		worker.onerror = (event) => {
			event.preventDefault();
			lost();
		};
		return worker;
	};
	// Two of them, or one, as it is to be now (see `paired`) - not while it
	// has any the two of them share.
	const pairUp = (as: unknown) => {
		const two = (shared && paired?.()) ?? false;
		if (!worker || two === (mate !== undefined)) {
			return;
		}
		if (!two) {
			if (waiting.size === 0) {
				mateDown();
			}
			return;
		}
		let w: Worker;
		try {
			w = spawn();
		} catch {
			return;
		}
		mate = { w, from: Date.now() };
		workerUp(w, "builder");
		w.onmessage = mateSaid(w);
		w.onerror = (event) => {
			event.preventDefault();
			if (mate?.w === w) {
				withoutMate("down");
			}
		};
		w.postMessage({ fit: shared!.needs(as) });
	};
	// THE SECOND OF THE TWO DONE WITHOUT: put down, and all of its share left
	// done by the first, from what it laid out itself. (Each of them kept here
	// till it is in: nothing is asked for again.)
	const withoutMate = (why: LostMate) => {
		const ms = Date.now() - mate!.from;
		mateDown();
		for (const [id, w] of waiting) {
			if (w.laid === undefined) {
				continue;
			}
			if (w.sent) {
				// (All but what comes after it.)
				waiting.delete(id);
				tell(w, undefined);
			} else {
				allBy(id, w);
			}
		}
		restIdle();
		listen(QUIET_FIRST_MS);
		shared!.said?.(why, ms);
	};
	const allBy = (id: number, w: Waiting<I, T>) => {
		const { laid } = w;
		w.laid = undefined;
		workerAtWork(worker!);
		worker!.postMessage({
			id,
			input: shared!.told(w.input, undefined),
			laid,
		});
	};
	// (How long the second has to say something, from now: none, if there is
	// nothing for it to do.)
	const listenToMate = () => {
		if (!mate) {
			return;
		}
		clearTimeout(mate.quiet);
		mate.quiet = undefined;
		if (![...waiting.values()].some((w) => w.laid !== undefined)) {
			return;
		}
		watchAway();
		const from = Date.now();
		const ms = mate.up
			? PAIR_QUIET_MS
			: Math.max(UP_LEAST_MS, mate.from + UP_MS - from);
		mate.quiet = setTimeout(() => {
			if (heldSince(from, ms)) {
				listenToMate();
			} else {
				withoutMate(mate?.fit ? "quiet" : "late");
			}
		}, ms);
	};
	// The next of its share given to it, once it is done with the last: the
	// biggest there is (see HALVES).
	const toMate = () => {
		if (!mate?.fit || mate.on !== undefined) {
			return;
		}
		let next: [number, Waiting<I, T>] | undefined;
		for (const one of waiting) {
			if (
				one[1].laid !== undefined &&
				(!next || shared!.size(one[1].input) > shared!.size(next[1].input))
			) {
				next = one;
			}
		}
		if (next) {
			const [id, w] = next;
			// (Copied, not handed over: it is still to be had here, if the
			// second is never heard from again.)
			workerAtWork(mate.w);
			mate.w.postMessage({
				id,
				input: shared!.told(w.input, mate.had),
				laid: w.laid,
			});
			mate.on = id;
			mate.had = w.input;
		}
	};
	const mateSaid =
		(up: Worker) =>
		(
			event: MessageEvent<
				Said<T> & {
					ready?: true;
					fit?: boolean;
					practice?: number;
				}
			>,
		) => {
			workerSaid(up, event.data.held);
			if (mate?.w !== up) {
				return;
			}
			const { id, practice: which } = event.data;
			if (event.data.ready) {
				cameUp.add(what);
				mate.up = true;
			} else if (event.data.fit !== undefined) {
				// (What it needs not to be had, there: the first has it to try for
				// itself.)
				if (!event.data.fit) {
					withoutMate("late");
					return;
				}
				mate.fit = true;
				shared!.said?.("ready", Date.now() - mate.from);
				toMate();
			} else if (which !== undefined) {
				worker?.postMessage({ practice: which });
			} else if (id !== undefined && !event.data.alive && cameIn(event.data)) {
				if (mate) {
					mate.on = undefined;
					toMate();
				}
			}
			listenToMate();
		};

	// ONE OF THEM IN, or some of it, from whichever of them had it to the end.
	// (Said back: whether that is all there is to come of it.)
	const cameIn = (said: Said<T>): boolean => {
		const { id, timeline, error, later: more } = said;
		if (said.bytes !== undefined) {
			sizedAs(timeline ?? said.after, said.bytes);
		}
		const w = waiting.get(id!);
		if (said.early !== undefined) {
			w?.early?.(said.early);
			return false;
		}
		// (Staged, and the worker on to what comes after it: still on this one,
		// as far as anything waiting behind it goes.)
		if (timeline && more) {
			if (w) {
				w.sent = true;
				w.resolve(timeline);
			}
			return false;
		}
		if (!w) {
			strays.delete(id!);
			return true;
		}
		waiting.delete(id!);
		served += 1;
		// (Nothing left but what nobody wants any more: put down, not left to
		// go through it.)
		if (waiting.size === 0 && strays.size > 0) {
			hush();
			down();
		}
		restIdle();
		if (w.sent) {
			tell(w, said.after);
		} else if (timeline) {
			w.resolve(timeline);
			tell(w, undefined);
		} else {
			w.reject(new Error(error ?? `3D ${what} failed to stage`));
			tell(w, undefined);
		}
		return true;
	};
	const saidBy =
		(up: Worker) =>
		(
			event: MessageEvent<
				Said<T> & {
					ready?: true;
					// (A piece of its rehearsal over, after so long (ms) in all.)
					rehearsed?: number;
					// (Laid out, for the second of the two to play out - a game's, or a
					// rehearsal's piece: see HALVES.)
					practice?: number;
					input?: unknown;
					laid?: unknown;
					handed?: ArrayBuffer[];
				}
			>,
		) => {
			const { id } = event.data;
			workerSaid(up, event.data.held);
			if (event.data.rehearsed !== undefined) {
				if (practice) {
					practice.pieces += 1;
					practice.ms = event.data.rehearsed;
				}
				return;
			}
			if (event.data.ready) {
				cameUp.add(what);
				if (up === worker && !ready) {
					ready = true;
					tries = 0;
					listen(QUIET_FIRST_MS);
				}
				return;
			}
			if (event.data.practice !== undefined) {
				const { practice: which, input, laid, handed = [] } = event.data;
				workerAtWork(up);
				if (mate) {
					workerAtWork(mate.w);
					mate.w.postMessage({ practice: which, input, laid }, handed);
				} else {
					// (Nobody's to play out: on to the next - see `inTurns`.)
					up.postMessage({ practice: which });
				}
				return;
			}
			if (event.data.alive) {
				// (Shared out, not in turn: whichever.)
				if (shared || waiting.keys().next().value === id) {
					listen(QUIET_MS);
				}
				return;
			}
			if (event.data.laid !== undefined) {
				const w = waiting.get(id!);
				if (!w) {
					strays.delete(id!);
					// (Let go of as it was laid out: see abandon.)
					if (on === id) {
						on = undefined;
						nextInTurn();
					}
					return;
				}
				w.laid = event.data.laid;
				if (w.inTurn) {
					on = undefined;
					pieceOver();
					served += 1;
					nextInTurn();
					return;
				}
				if (!mate) {
					allBy(id!, w);
				}
				listen(QUIET_FIRST_MS);
				toMate();
				if (mate && !mate.quiet) {
					listenToMate();
				}
				return;
			}
			const wanted = waiting.has(id!);
			if (cameIn(event.data) && on === id) {
				on = undefined;
				pieceOver();
				nextInTurn();
			}
			// (On to the next, if any - or to what comes after this one.)
			if (wanted && event.data.early === undefined) {
				listen(QUIET_FIRST_MS);
			}
		};

	// (The game it was started for here.)
	const practiceOver = () => {
		if (practice) {
			rehearsed?.(practice.pieces, practice.ms);
			practice = undefined;
		}
	};

	// Which staging each promise is, to abandon it by.
	const ids = new WeakMap<Promise<T>, number>();
	const send = (entry: Waiting<I, T>) => {
		if (entry.inTurn && !stage.onPage()) {
			const id = nextId++;
			waiting.set(id, entry);
			ids.set(entry.promise!, id);
			restIdle();
			// (Any more given with it first.)
			queueMicrotask(nextInTurn);
			return;
		}
		const w = workerFor();
		if (!w) {
			here(entry);
			return;
		}
		pairUp(entry.input);
		practiceOver();
		const id = nextId++;
		waiting.set(id, entry);
		restIdle();
		if (waiting.size === 1) {
			listen(QUIET_FIRST_MS);
		}
		if (entry.promise) {
			ids.set(entry.promise, id);
		}
		// (Laid out already: only to be played out.)
		if (entry.laid !== undefined) {
			if (mate) {
				toMate();
				if (mate && !mate.quiet) {
					listenToMate();
				}
			} else {
				allBy(id, entry);
			}
			return;
		}
		try {
			workerAtWork(w);
			w.postMessage({
				id,
				input: entry.input,
				...(mate ? { share: true } : {}),
			});
		} catch {
			waiting.delete(id);
			here(entry);
		}
	};

	const stage = ((
		input: I,
		after?: (more: unknown) => void,
		early?: (value: unknown) => void,
		inTurn?: () => number | undefined,
		laid?: unknown,
	): Promise<T> => {
		let entry: Waiting<I, T> | undefined;
		const promise = new Promise<T>((resolve, reject) => {
			entry = {
				input,
				resolve,
				reject,
				...(after ? { after } : {}),
				...(early ? { early } : {}),
				...(inTurn && shared ? { inTurn } : {}),
				...(laid !== undefined ? { laid } : {}),
			};
		});
		entry!.promise = promise;
		send(entry!);
		return promise;
	}) as Stager<I, T>;

	// Not wanted after all. The worker stages one game at a time and cannot
	// be told to stop part way, so it is put down - and whatever else was
	// waiting goes to a fresh one. (Otherwise a game nobody is going to watch
	// kept a phone's worker busy for a minute, and the next game - this
	// device's own, say - waited behind it.)
	stage.abandon = (promise: Promise<T>) => {
		const id = ids.get(promise);
		const entry = id === undefined ? undefined : waiting.get(id);
		if (id === undefined || !entry) {
			return undefined;
		}
		const { laid } = entry;
		// (One still queued behind another is just not answered: putting the
		// worker down would lose the one it is on.)
		const onIt = waiting.keys().next().value === id;
		// (In neither's hands: nothing of it to go through.)
		const between = laid !== undefined && mate?.on !== id;
		waiting.delete(id);
		entry.reject(new Error(`3D ${what} staging abandoned`));
		tell(entry, undefined);
		// (In turn: the rest gone on with, a moment from now - they may be let go
		// of too. One being laid out is soon over, and what comes in its place is
		// laid out first: gone through to its end, its answer dropped, not a
		// fresh worker started and its code compiled anew. Nothing in its place,
		// put down as ever: see IDLE_MS.)
		if (entry.inTurn) {
			if (on === id && at !== "laid") {
				hush();
				down();
				setTimeout(nextInTurn, 0);
			}
			restIdle();
			return laid;
		}
		// (Two sharing them, those behind it well under way too: gone on with,
		// and the two put down once there is none but those let go of.)
		if (mate) {
			if (!between) {
				strays.add(id);
			}
			if (waiting.size === 0) {
				hush();
				down();
			}
		} else if (worker && onIt) {
			hush();
			down();
			const left = [...waiting.values()];
			waiting.clear();
			for (const w of left) {
				send(w);
			}
		}
		restIdle();
		return laid;
	};

	// No worker to be had: staged here, on the page's own thread.
	stage.onPage = () => unavailable || typeof Worker === "undefined";

	// REHEARSED. A game is on its way, not there to stage yet: a worker
	// started for it now, and gone through its work on something of its own
	// meanwhile (see serveStaging's `rehearse`) - a fresh worker's first
	// piece is mostly its code being compiled (see court3d/rehearsal.ts).
	// Only one started for it: one up already has been at work. (`wait`: not
	// begun for so long (ms), up and ready for the game meanwhile.)
	stage.rehearse = (as: unknown, wait = 0) => {
		if (worker || unavailable) {
			return;
		}
		const w = workerFor();
		if (w) {
			pairUp(as);
			practice = { pieces: 0, ms: 0 };
			// (One alone, to do its shares in turn: well into the first of them.)
			if (!mate && inTurns?.()) {
				at = "laid";
			}
			w.postMessage({
				rehearse: as,
				wait,
				...(mate || at === "laid" ? { share: true } : {}),
			});
			restIdle();
		}
	};
	// ... and no more of it: something else has the device for now.
	stage.rest = () => {
		if (practice && worker) {
			worker.postMessage({ rehearse: undefined });
		}
	};

	// TWO OF THEM AGAIN (see TURN_PER, the other way round): the picture they were
	// done in turn beside is gone, and there is room for both. The one at it stays
	// at it, its code compiled and its piece half done: as the first of the two if
	// it is laying out, as the second if it is playing out - and one more started
	// for the other share. What is laid out already is the second's to play.
	// (Whether there were any.)
	stage.share = () => {
		const turns = [...waiting].filter(([, w]) => w.inTurn);
		if (
			turns.length === 0 ||
			mate ||
			!shared ||
			!paired?.() ||
			stage.onPage()
		) {
			return false;
		}
		clearTimeout(turnWait === true ? undefined : turnWait);
		turnWait = undefined;
		turn = "laid";
		for (const [, w] of turns) {
			w.inTurn = undefined;
		}
		const under = on;
		if (worker && at === "played") {
			const second = worker;
			mate = {
				w: second,
				from: Date.now(),
				fit: true,
				...(ready ? { up: true as const } : {}),
				on,
				had,
			};
			second.onmessage = mateSaid(second);
			second.onerror = (event) => {
				event.preventDefault();
				if (mate?.w === second) {
					withoutMate("down");
				}
			};
			worker = undefined;
		}
		on = undefined;
		at = undefined;
		had = undefined;
		const w = workerFor();
		if (!w) {
			mateDown();
			for (const [id, entry] of turns) {
				waiting.delete(id);
				here(entry);
			}
			return true;
		}
		pairUp(turns[0]![1].input);
		for (const [id, entry] of turns) {
			if (id === under) {
				continue;
			}
			if (entry.laid === undefined) {
				workerAtWork(w);
				w.postMessage({
					id,
					input: entry.input,
					...(mate ? { share: true } : {}),
				});
			} else if (!mate) {
				allBy(id, entry);
			}
		}
		listen(QUIET_FIRST_MS);
		toMate();
		listenToMate();
		return true;
	};

	// PUT DOWN NOW, between one game and the next, if it has staged any (or
	// rehearsed) and is on none: what staging left it let go of with it, the next game to a
	// fresh one (see makeStagerPool's `memory`). (Whether it was.)
	stage.putDown = () => {
		if (!worker || waiting.size > 0 || (served === 0 && !practice)) {
			return false;
		}
		hush();
		clearTimeout(idle);
		idle = undefined;
		practice = undefined;
		down();
		return true;
	};

	return stage;
};

// (`after`: told what comes after it, once that is in - see `later` - or
// undefined, not to be had.)
// (`early`: told what the worker can tell of it before it is in - see
// stagingTick.ts's stagedEarly.)
// (`inTurn`: one worker does its two shares, in turn - see TURN_PER.)
// (`laid`: laid out already, before it was let go of - which is what
// `abandon` gives back of it, if it was.)
export type Stager<I, T> = ((
	input: I,
	after?: (more: unknown) => void,
	early?: (value: unknown) => void,
	inTurn?: () => number | undefined,
	laid?: unknown,
) => Promise<T>) & {
	abandon: (promise: Promise<T>) => unknown;
	onPage: () => boolean;
	putDown: () => boolean;
	// (Those done in turn by the one, by two from now on: see TURN_PER.)
	share: () => boolean;
	rehearse: (as: unknown, wait?: number) => void;
	rest: () => void;
};

// THE WORKER'S SIDE: up and running, then each game it is asked for staged
// and sent back - then what comes after it (`later`, see makeStager) - and
// the farm's jobs (see farm.ts) handed to `hand`. `forPage`: each as it is
// sent - a game's runs packed, say (see court3d/runs.ts), and what of it is
// handed over rather than copied (`transfer`: the worker is done with it).
//
// REHEARSED (`rehearse`, see makeStager's): something of its own to stage,
// piece by piece, till the first game is asked for - each piece gone
// through just as a game is, and thrown away. A game asked for meanwhile is
// begun at the end of the piece it is on: between two, what the page has
// sent is heard first. (A promise of it: once what a game waits on to be
// staged is in - not a piece of it, too, waiting on that.)
//
// HALVES (`halves`; whether it is one of two, the page's say: see
// makeStager's `paired`). Two workers staging one game share each piece of
// it out between them by the kind of work, not a whole piece each: every
// kind of it runs code of its own, and a browser compiles what a worker
// runs for that worker alone - each doing all of it, two builders hold all
// of it twice, more than half of what a builder holds (measured 2026-12-22,
// WebKit, a phone's clean-ups: the two of them 669 MB at most, sharing it
// out 542 - see court3d/director.ts THE TWO HALVES OF A STAGING). The first
// lays a piece out (`laid`); the second plays it out from there (`played`),
// what comes after it too - each about as much to do as the other, the
// first on the next piece meanwhile. Of those laid out there, the second is
// given the biggest first: so they come in as they are done, not in turn.
//
// ALL OF IT BY WAY OF THE PAGE, each asked for its share and sending it back
// as any worker does - never one to the other by a line of their own. They
// had one at first, and on Alex's iPhone (2026-12-22) the second was never
// heard from, where it always was in WebKit here: not known why, but what is
// said between threads has gone missing on that phone before with no word
// of it (12-14: see court3d/courtHost.ts), and a page asking a builder and
// being answered never has. So the page has each
// piece as laid out in hand till it is in, sees at once which of the two
// has gone quiet, and gives the first the second's share if it must (see
// makeStager's withoutMate). What they make goes through it as blocks of
// bytes, handed on unread: nothing of it is the page's to unpack.
export type ForPage = (out: any) => { value: unknown; transfer: ArrayBuffer[] };
export type Halves<I, L> = {
	// All that is needed first to play `as` out, if anything is still to come
	// (see Shared's `needs`; or a game, whole).
	ready: (as: any) => Promise<unknown> | undefined;
	// The first half of it. (Undefined: not one to share out - all of it done
	// here.)
	laid: (input: I) => L | undefined;
	// (The game, as the page told it: see Shared's `told`.)
	heard: (told: any) => I;
	// The second.
	played: (input: I, laid: L) => unknown;
	// (What of the first is handed over, not copied.)
	handed: (l: L) => ArrayBuffer[];
};
const SHARED = Symbol("shared");
export const serveStaging = <I, H, R = never, L = never>(
	compile: (input: I) => unknown,
	hand: (job: H) => void,
	later?: (out: any, input: I) => unknown,
	forPage?: { timeline?: ForPage; after?: ForPage },
	// (`shared`: with another worker, see HALVES.)
	rehearse?: (as: R, shared: boolean) => Promise<I[]>,
	halves?: Halves<I, L>,
) => {
	const here = self;
	// (Laid out here, the rest the second's: whether it is one to share.
	// `as`: which it is, for the page - a game's, or a rehearsal's piece, and
	// all there is to it.)
	const sharedOut = (
		input: I,
		as: { id: number } | { practice: number; input: I },
	): boolean => {
		const laid = halves?.laid(input);
		if (laid === undefined) {
			return false;
		}
		const handed = halves!.handed(laid);
		here.postMessage({ ...as, laid, handed }, { transfer: handed });
		return true;
	};
	let practice: I[] = [];
	// (Which rehearsal is on, if one is: 0, none, or no more of it.)
	let practising = 0;
	let practisingShared = false;
	let nextPractice = 1;
	let from = 0;
	// (A piece of it gone through to its end: what comes after it too - and
	// none of it sent.)
	const gone = (out: any, input: I) => {
		const after = later?.(out, input);
		forPage?.timeline?.(out);
		if (after !== undefined) {
			forPage?.after?.(after);
		}
	};
	const practised = () => {
		here.postMessage({ rehearsed: performance.now() - from });
	};
	const goThrough = async (which: number) => {
		const input = practising === which ? practice.shift() : undefined;
		if (input === undefined) {
			return;
		}
		try {
			// (Shared: on to the next as this one is through.)
			if (practisingShared && sharedOut(input, { practice: which, input })) {
				return;
			}
			gone(await compile(input), input);
			practised();
		} catch (error) {
			// (Only a rehearsal: the game itself is staged as ever.)
			console.error(error);
			return;
		}
		setTimeout(goThrough, 0, which);
	};
	// ONE OF THE GAMES ASKED FOR, as it is worked on here: still at it (see
	// stagingTick.ts, and the page's side's QUIET_MS - and what it holds of
	// its own, for the log: see held.ts), what it can tell of it early, what
	// comes of it sent, or that nothing does.
	const at = (id: number) => {
		setStagingTick(() =>
			here.postMessage({ id, alive: true, held: workerReport() }),
		);
		setStagedEarly((early) => {
			here.postMessage({ id, early });
		});
		const over = () => {
			setStagingTick(undefined);
			setStagedEarly(undefined);
		};
		const fail = (error: unknown) => {
			here.postMessage({
				id,
				error:
					error instanceof Error
						? (error.stack ?? error.message)
						: String(error),
			});
		};
		const post = (
			msg: Record<string, unknown>,
			key: "timeline" | "after",
			value: unknown,
		) => {
			const pack = value === undefined ? undefined : forPage?.[key];
			let packed: ReturnType<ForPage> | undefined;
			try {
				packed = pack?.(value);
			} catch (error) {
				// (Sent as it is, then: copied.)
				console.error(error);
			}
			const sent = packed ? packed.value : value;
			// (Sized as it goes, for the page's count of what it holds: see
			// held.ts. Read only - nothing in it changed.)
			here.postMessage(
				{
					...msg,
					[key]: sent,
					...(sent === undefined
						? {}
						: { bytes: sizeOf(sent), held: workerReport() }),
				},
				{ transfer: packed?.transfer ?? [] },
			);
		};
		const send = (input: I, timeline: unknown) => {
			if (!later) {
				post({ id }, "timeline", timeline);
				return;
			}
			post({ id, later: true }, "timeline", timeline);
			let after: unknown;
			try {
				after = later(timeline, input);
			} catch (error) {
				console.error(error);
			}
			post({ id }, "after", after);
		};
		// (`what`: worked out here, now or once something it needs is in -
		// see moves/stage.ts - and `then`, what becomes of it. A promise of its
		// being over, if it is not already.)
		const doing = <T>(
			what: () => T | Promise<T>,
			then: (out: T) => void,
		): Promise<void> | undefined => {
			let out: T | Promise<T>;
			try {
				out = what();
			} catch (error) {
				over();
				fail(error);
				return undefined;
			}
			if (out instanceof Promise) {
				return out.then(then, fail).finally(over);
			}
			then(out);
			over();
			return undefined;
		};
		return { doing, send };
	};
	// THE SECOND'S SHARE OF ONE (see HALVES) - the first's, doing without a
	// second.
	const play = async (id: number, told: unknown, laid: L) => {
		let input: I;
		let failed: { error: unknown } | undefined;
		try {
			input = halves!.heard(told);
			await halves!.ready(input);
		} catch (error) {
			failed = { error };
		}
		const { doing, send } = at(id);
		void doing<unknown>(
			() => {
				if (failed) {
					throw failed.error;
				}
				return halves!.played(input, laid);
			},
			(out) => {
				send(input, out);
			},
		);
	};
	const playPractice = async (which: number, told: unknown, laid: L) => {
		try {
			const input = halves!.heard(told);
			await halves!.ready(input);
			setStagingTick(() => here.postMessage({ alive: true }));
			gone(halves!.played(input, laid), input);
			here.postMessage({ practice: which });
		} catch (error) {
			console.error(error);
		} finally {
			setStagingTick(undefined);
		}
	};
	here.postMessage({ ready: true });
	here.onmessage = (
		event: MessageEvent<
			| { id: number; input: I; share?: true }
			| { id: number; input: unknown; laid: L }
			| { practice: number; input: unknown; laid: L }
			| { practice: number }
			| { fit: unknown }
			| { farm?: H }
			| { rehearse?: R; wait?: number; share?: true }
		>,
	) => {
		if ("fit" in event.data) {
			Promise.resolve(halves?.ready(event.data.fit)).then(
				() => here.postMessage({ fit: true }),
				(error) => {
					console.error(error);
					here.postMessage({ fit: false });
				},
			);
			return;
		}
		if ("practice" in event.data) {
			const { practice: which } = event.data;
			if ("laid" in event.data) {
				void playPractice(which, event.data.input, event.data.laid);
			} else if (which === practising) {
				practised();
				setTimeout(goThrough, 0, which);
			}
			return;
		}
		if ("laid" in event.data) {
			const { id, input, laid } = event.data;
			void play(id, input, laid);
			return;
		}
		if ("rehearse" in event.data) {
			const { rehearse: as, wait, share = false } = event.data;
			practising = 0;
			practice = [];
			if (as !== undefined && rehearse) {
				const which = nextPractice++;
				practising = which;
				practisingShared = share;
				from = performance.now();
				rehearse(as, share).then(
					(pieces) => {
						if (practising === which) {
							practice = pieces;
							setTimeout(goThrough, wait ?? 0, which);
							// (Shared, two on the way at once: the one played out while
							// the other is laid out.)
							if (share) {
								setTimeout(goThrough, wait ?? 0, which);
							}
						}
					},
					() => undefined,
				);
			}
			return;
		}
		if ("farm" in event.data) {
			if (event.data.farm) {
				hand(event.data.farm);
			}
			return;
		}
		if (!("input" in event.data)) {
			return;
		}
		practising = 0;
		practice = [];
		const { id, input, share } = event.data;
		const { doing, send } = at(id);
		void doing<unknown>(
			() => (share && sharedOut(input, { id }) ? SHARED : compile(input)),
			(out) => {
				if (out !== SHARED) {
					send(input, out);
				}
			},
		);
	};
};

// SEVERAL STAGINGS AT ONCE, each in a worker of its own: a recap's game
// wants every period its plays are in, and a phone took the better part of
// a minute over each - one after another, the recap sat on black between
// its plays (see stageCourt.ts's stageLines). Each part of a game stages
// the same wherever it is staged (see sameMath.ts), so they can go side by
// side. Asked for in turn, each goes to the first worker free - the first
// asked, the first staged - and a worker is free once what comes after a
// staging (`later`) is in too. `size`: how many at once, read each time one
// is sent on (one, staged on the page: the page has only the one thread).
//
// What is wanted soonest goes first, though (`rank`, read as each is sent
// on: the lowest first, and of those the first asked) - a recap's game on
// the screen before the ones staged ahead of it, whichever was asked first.
//
// A worker put down while others were at work too: the phone short of the
// memory for them all, so one at a time from then on (`lost`, told how many
// were at it).
//
// One `alone` goes to the first worker only: a game watched from the tip,
// a part after the one before (see stageCourt.ts), with what comes after
// each (its strides) worked out meanwhile - on the next worker, that was
// two of a phone's few cores flat out for the game's first minute and more
// beside the picture's own (frames late), and two workers' memory (see
// IDLE_MS).
const AHEAD_MS = 150;
const PAIR_ROOM = 5;
// GOT READY FOR A GAME ON ITS WAY (getReady - see makeStager's REHEARSED),
// the first of them - the one the game goes to first - is up, but does not
// rehearse till the game has been this long coming: a game there within a
// second or two would wait on the piece it was in the middle of, more lost
// than won (measured 2026-12-22, WebKit: asked for 1-2 s later). The next
// has time in hand whenever it comes: its first part waits on the first's.
const FIRST_WAITS_MS = 1500;
// THE DEVICE SHORT OF MEMORY (`memory` - see court3d/memory.ts): while it
// is, a game staged only for later (rank above 0: one not on the screen) is
// not begun - begun once it is not; and a worker that has staged a game is
// put down before the next is given it, the next to a fresh one. A worker
// that has just staged a part holds what staging left it (200-300 MB under
// Safari's JavaScriptCore) till it is put down, and the next part piled on
// top of it - the moment a phone near its end let go of the page (Ben's
// iPhone 15: gone as part 1 came in and part 2 began).
export type StagingMemory = {
	short: () => boolean;
	eased: (fn: () => void) => void;
	// (Told each time a worker is put down for it.)
	down?: () => void;
	held?: (n: number) => void;
	// Whether what is wanted now is staged alone - nothing for later begun
	// on another worker while it is (see makeStagerPool's pump).
	nowAlone?: () => boolean;
	// Whether a page's own start is under way: nothing begun at all till it
	// is over (gone through again then: see the pool's `again`).
	starting?: () => boolean;
	// Whether a 3D picture is playing on the page (a phone's: see
	// stageCourt.ts pagePlaying): nothing for later staged beside it - not
	// begun, and one under way put off (see makeStagerPool's PUT OFF).
	playing?: () => boolean;
	// (Told each time any under way are put off, and what for: that, a page's
	// start, or the memory short with two workers at it.)
	putOff?: (why: PutOff) => void;
};
export type PutOff = "playing" | "start" | "short" | "now";
export type PoolStager<I, T> = Stager<I, T> & {
	(
		input: I,
		after?: (more: unknown) => void,
		rank?: () => number,
		alone?: boolean,
		sticky?: string,
		early?: (value: unknown) => void,
		inTurn?: () => number | undefined,
	): Promise<T>;
	// (`many` workers got ready for a game on its way: see REHEARSED.)
	getReady: (as: unknown, many: number) => void;
	busy: () => number;
	most: () => number;
	// (The queue gone through again: something it was held for is over.)
	again: () => void;
};
export const makeStagerPool = <I, T>(
	opts: Parameters<typeof makeStager<I, T>>[0],
	size: () => number,
	lost?: (busy: number) => void,
	memory?: StagingMemory,
): PoolStager<I, T> => {
	type Entry = {
		// (Which was asked for first.)
		n: number;
		input: I;
		rank?: () => number;
		alone?: true;
		sticky?: string;
		// (Whether its two shares are done in turn by the one worker, as it is
		// given to one - `turns`, it was: any number of them at once, and nothing
		// else with them - see TURN_PER.)
		inTurn?: () => number | undefined;
		turns?: true;
		// (Laid out already, before it was put off.)
		laid?: unknown;
		after?: (more: unknown) => void;
		early?: (value: unknown) => void;
		resolve: (tl: T) => void;
		reject: (error: Error) => void;
		promise?: Promise<T>;
		// The worker it went to, and what that one handed back.
		on?: number;
		inner?: Promise<T>;
		// Staged, and the worker on to what comes after it (see `later`).
		in?: true;
		// Put off (see PUT OFF): its worker put down, it back in the queue.
		off?: true;
		// (Let go of by whoever asked meanwhile: not put back.)
		dropped?: true;
	};
	// TWO SHARING EACH GAME OUT BETWEEN THEM (`paired`, see serveStaging's
	// HALVES), of those there are (`size`): the two of them one place here,
	// given PAIR_ROOM at a time - what each of them is on, and a few to pick
	// from next.
	let one = false;
	// (Short of memory as they were at it: one doing all of it, till what is
	// asked for is in - see SHORT AT TWO.)
	let single = false;
	const paired = () => !one && !single && (opts.paired?.() ?? false);
	const room = () => (paired() ? PAIR_ROOM : 1);
	const stager = () =>
		makeStager({
			...opts,
			paired,
			short: memory?.short,
			putDownShort: memory?.down,
			...(opts.shared
				? {
						shared: {
							...opts.shared,
							// (The second done without: not up in time, just till what is
							// asked for is in; quiet at its work or put down - a phone's
							// way of saying it has no more memory - for good.)
							said: (what, ms) => {
								opts.shared!.said?.(what, ms);
								if (what === "late") {
									single = true;
								} else if (what !== "ready") {
									one = true;
								}
							},
						},
					}
				: {}),
		});
	const subs: Stager<I, T>[] = [stager()];
	// (What each is on, the first asked first.)
	const busy: Entry[][] = [[]];
	const free = (k: number, entry: Entry) => {
		const those = (busy[k] ??= []);
		const turns = entry.inTurn?.() !== undefined;
		return those.some((b) => b.turns)
			? turns
			: those.length < (turns ? 1 : room());
	};
	// SENT BACK TO THE WORKER THAT HAD IT LAST (`sticky`): a game's next
	// piece goes to the worker whose director staged the one before it - it
	// goes on from where that one stands (see the director's SAVE POINTS);
	// any other would go through the game from the tip to get there.
	const had: (string | undefined)[] = [];
	const queue: Entry[] = [];
	let asked = 0;
	const entries = new WeakMap<Promise<T>, Entry>();
	let soon: ReturnType<typeof setTimeout> | undefined;
	let soonNow = false;
	// The queue gone through again shortly (`now`: straight after this).
	const pumpSoon = (now: boolean) => {
		if (!soon || (now && !soonNow)) {
			clearTimeout(soon);
			soonNow = now;
			soon = setTimeout(
				() => {
					soon = undefined;
					pump();
				},
				now ? 0 : AHEAD_MS,
			);
		}
	};
	const places = () =>
		one || single || subs[0]!.onPage()
			? 1
			: Math.max(1, paired() ? Math.floor(size() / 2) : size());
	const most = () => places() * (subs[0]!.onPage() ? 1 : room());
	// (Held for the memory: gone through again once it eases.)
	let heldFor = false;
	// PUT OFF WHILE A PICTURE PLAYS (a phone's - see StagingMemory's
	// `playing`): a game staged for later (rank above 0) that is under way
	// as the picture comes on is let go of - its worker put down, what it
	// holds with it - and goes back in the queue, staged from the start at
	// the next still moment (a card, a pause). A worker staging beside a
	// phone's picture is hundreds of megabytes the browser counts against
	// the page - every clean-up of the page's memory then a full one, the
	// picture frozen half a second at a time (Alex's iPhone, 2026-12-18: a
	// recap's plays at 10-18 new frames a second, the next game's clip
	// staging all through them) - and the phone can't be told to pause it
	// part way. (Not once it is in, its strides being worked out: a moment.)
	// (`start`, `short`: whatever it is staged for - a page's own start under
	// way, see StagingMemory's `starting`, or SHORT AT TWO, below.)
	const putOff = (why: PutOff) => {
		let any = false;
		for (const b of busy.flat()) {
			if (
				!b.in &&
				!b.off &&
				((why !== "playing" && why !== "now") || (b.rank?.() ?? 0) > 0) &&
				b.on !== undefined &&
				b.inner
			) {
				b.off = true;
				any = true;
				b.laid = subs[b.on]!.abandon(b.inner);
			}
		}
		if (any) {
			memory?.putOff?.(why);
		}
	};
	// (Nor any rehearsing on beside either: see REHEARSED.)
	const rest = () => {
		for (const sub of subs) {
			sub.rest();
		}
	};
	const pump = () => {
		const short = memory?.short() ?? false;
		// SHORT AT TWO: the device short of memory while two share several out
		// between them (see HALVES). Not left to go through them all: put down
		// now, what they hold with them, and those not in yet staged one at a
		// time by one on its own.
		if (queue.length === 0 && busy.every((b) => b.length === 0)) {
			single = false;
		} else if (
			short &&
			!single &&
			busy.some((b) => b.length > 1 && !b[0]!.turns)
		) {
			single = true;
			putOff("short");
		}
		// WHAT IS WANTED NOW, STAGED BY ITSELF where asked (a phone's: see
		// stageCourt.ts): nothing for later begun beside it - a second worker
		// is a second page's worth of memory (its own copy of the engine,
		// what it holds, what it throws away), and a phone's browser counts
		// it all against the page, as the game comes on. (Alex's friend's
		// iPhone 15, 2026-12-10: the page closed by the phone in the game's
		// first half minute, game after game.)
		const alone = memory?.nowAlone?.() ?? false;
		// A PAGE'S OWN START UNDER WAY: nothing begun - and nothing gone on
		// with either, whoever it was begun for (a game staged ahead that
		// is the very game the page is of, say): put off, as below, and
		// staged from where it was asked once the start is over - a part of
		// a game from the director handed on to it (see director.ts's
		// HANDED ON), not from the tip. A worker staging beside a page's
		// start is what a phone let go of the page for (see stageCourt.ts
		// START ORDER) - and one begun before the start is the same worker.
		if (memory?.starting?.()) {
			putOff("start");
			rest();
			return;
		}
		const playing = memory?.playing?.() ?? false;
		if (playing) {
			putOff("playing");
			rest();
		}
		// (Those given to one to do in turn, the picture beside it gone since:
		// two of them from here on, what is under way gone on with.)
		if (paired()) {
			for (const [k, those] of busy.entries()) {
				if (
					those.some((b) => b.turns) &&
					those.every((b) => b.inTurn?.() === undefined) &&
					subs[k]!.share()
				) {
					for (const b of those) {
						b.turns = undefined;
					}
				}
			}
		}
		// (Nor the many given to one to do in turn waited for, no longer wanted
		// now themselves - the page they were for gone - by one that is.)
		// (Nor, where what is wanted now is staged by itself, any for later under
		// way as it is asked for: a recap's plays gone through first, a game's
		// picture came up twice as late.)
		if (
			busy.flat().some((b) => (b.turns || alone) && (b.rank?.() ?? 0) > 0) &&
			queue.some((b) => (b.rank?.() ?? 0) <= 0)
		) {
			putOff("now");
		}
		// (More of them up than there are places for now - another game's
		// picture up since, say: each put down as it is done, not kept for the
		// next.)
		for (let k = places(); k < subs.length; k++) {
			if (busy[k]?.length === 0) {
				subs[k]!.putDown();
			}
		}
		while (queue.length > 0) {
			const nowOn = alone && busy.flat().some((b) => (b.rank?.() ?? 0) <= 0);
			// (The first worker free, and the one wanted soonest of those it
			// can have - one `alone`, only the first. Short of memory, only
			// one wanted now.)
			let i = -1;
			let at = -1;
			let held = false;
			for (let k = 0; k < places() && at < 0; k++) {
				for (let q = 0; q < queue.length; q++) {
					if (!free(k, queue[q]!) || (k !== 0 && queue[q]!.alone)) {
						continue;
					}
					const rank = queue[q]!.rank?.() ?? 0;
					if (short && rank > 0) {
						held = true;
					} else if (playing && rank > 0) {
						// (Begun once nothing plays: see `again`.)
					} else if (nowOn && rank > 0) {
						// (Begun once it is staged: see over.)
					} else if (at < 0 || rank < (queue[at]!.rank?.() ?? 0)) {
						at = q;
					}
				}
				i = k;
			}
			if (at < 0) {
				if (held && !heldFor) {
					heldFor = true;
					memory!.held?.(queue.length);
					memory!.eased(() => {
						heldFor = false;
						pumpSoon(true);
					});
				}
				return;
			}
			const entry = queue.splice(at, 1)[0]!;
			if (entry.sticky !== undefined && !entry.alone) {
				for (let k = 0; k < places(); k++) {
					if (free(k, entry) && had[k] === entry.sticky) {
						i = k;
						break;
					}
				}
			}
			// (Short of memory, put down even between two pieces of one game,
			// though the fresh one goes through the game from the tip to get
			// to its piece: a worker kept on holds more than a fresh one ever
			// does - bun, a whole game a piece at a time, 400-440 MB held on
			// with 80 live, a late piece fresh 310-380 at its most. Ben's
			// iPhone, 2026-12-16, the worker kept: gone half way through the
			// first quarter.)
			had[i] = entry.sticky;
			subs[i] ??= stager();
			if (short && subs[i]!.putDown()) {
				memory!.down?.();
			}
			const turns = entry.inTurn?.() !== undefined;
			entry.turns = turns || undefined;
			busy[i]!.push(entry);
			entry.on = i;
			let freed = false;
			// (How many more were at it as it was let go.)
			let others = 0;
			const over = () => {
				if (!freed) {
					freed = true;
					busy[i] = busy[i]!.filter((b) => b !== entry);
					others = busy.flat().filter((b) => !b.turns).length;
					// (Not this moment: a worker put down for the one it was on
					// is told before it is put down.)
					pumpSoon(true);
				}
			};
			const inner = subs[i]!(
				entry.input,
				(more) => {
					over();
					if (!entry.off) {
						entry.after?.(more);
					}
				},
				entry.early
					? (value) => {
							if (!entry.off && !entry.dropped) {
								entry.early?.(value);
							}
						}
					: undefined,
				turns ? entry.inTurn : undefined,
				entry.laid,
			);
			entry.inner = inner;
			inner.then(
				(tl) => {
					entry.in = true;
					entry.resolve(tl);
				},
				(error: Error) => {
					// (Put off: back in the queue, as it was asked for.)
					if (entry.off) {
						entry.off = undefined;
						entry.on = undefined;
						entry.inner = undefined;
						if (!entry.dropped) {
							queue.push(entry);
							queue.sort((a, b) => a.n - b.n);
							pumpSoon(false);
							return;
						}
						entry.after?.(undefined);
					}
					if (
						!one &&
						String(error).includes("worker died") &&
						(others > 0 || String(error).includes(ONE_OF_TWO))
					) {
						one = true;
						lost?.(others + 1);
					}
					entry.reject(error);
				},
			);
		}
	};
	const stage = ((
		input: I,
		after?: (more: unknown) => void,
		rank?: () => number,
		alone?: boolean,
		sticky?: string,
		early?: (value: unknown) => void,
		inTurn?: () => number | undefined,
	): Promise<T> => {
		let entry!: Entry;
		const promise = new Promise<T>((resolve, reject) => {
			entry = {
				n: asked++,
				input,
				resolve,
				reject,
				...(after ? { after } : {}),
				...(early ? { early } : {}),
				...(rank ? { rank } : {}),
				...(alone ? { alone: true as const } : {}),
				...(sticky !== undefined ? { sticky } : {}),
				...(inTurn ? { inTurn } : {}),
			};
		});
		entry.promise = promise;
		entries.set(promise, entry);
		queue.push(entry);
		// (Sent on a moment later: what else is asked for meanwhile - the
		// games a recap stages ahead, each asked for as its plays come in -
		// goes by its rank with it, not by which got asked first. Wanted
		// now, straight after this.)
		pumpSoon((rank?.() ?? 0) <= 0);
		return promise;
	}) as PoolStager<I, T>;
	stage.abandon = (promise: Promise<T>) => {
		const entry = entries.get(promise);
		if (!entry) {
			return;
		}
		const k = queue.indexOf(entry);
		if (k >= 0) {
			queue.splice(k, 1);
			entry.reject(new Error(`3D ${opts.what} staging abandoned`));
			entry.after?.(undefined);
			return;
		}
		entry.dropped = true;
		if (entry.on !== undefined && entry.inner) {
			subs[entry.on]!.abandon(entry.inner);
		}
	};
	stage.onPage = () => subs[0]!.onPage();
	stage.putDown = () => subs.map((sub) => sub.putDown()).some(Boolean);
	stage.rehearse = (as: unknown) => {
		stage.getReady(as, 1);
	};
	stage.share = () => subs.map((sub) => sub.share()).some(Boolean);
	stage.rest = rest;
	stage.getReady = (as: unknown, many: number) => {
		if (memory?.short() || memory?.starting?.() || memory?.playing?.()) {
			return;
		}
		for (let k = 0; k < Math.min(many, places()); k++) {
			subs[k] ??= stager();
			if (!busy[k]?.length) {
				subs[k]!.rehearse(as, k === 0 ? FIRST_WAITS_MS : 0);
			}
		}
	};
	stage.busy = () => busy.flat().length + queue.length;
	stage.most = most;
	stage.again = () => {
		pumpSoon(true);
	};
	return stage;
};
