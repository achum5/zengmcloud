import { setStagedEarly, setStagingTick } from "./stagingTick.ts";
import {
	sizedAs,
	sizeOf,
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
};
// (Told once, whatever becomes of it.)
const tell = <I, T>(w: Waiting<I, T>, more: unknown) => {
	if (!w.told) {
		w.told = true;
		w.after?.(more);
	}
};

// (A worker that died while it was one of two: see `paired`.)
const ONE_OF_TWO = ", one of two";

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
	idleMs,
	coming,
	rehearsed,
	paired,
}: {
	compile: (input: I) => T | Promise<T>;
	later?: (out: T) => unknown;
	spawn: () => Worker;
	what: string;
	// (Told each time a worker is put down with nothing to do - see IDLE_MS.)
	idled?: () => void;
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
}): Stager<I, T> => {
	let worker: Worker | undefined;
	// The other of the two, if it is one: started for it, put down with it.
	let mate: Worker | undefined;
	const down = () => {
		for (const w of [worker, mate]) {
			if (w) {
				workerDown(w);
				w.terminate();
			}
		}
		worker = undefined;
		mate = undefined;
		strays.clear();
	};
	// (Let go of, and still to be gone through by the two of them: see
	// abandon.)
	const strays = new Set<number>();
	// Whether it got going at all.
	let ready = false;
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
	const listen = (ms: number) => {
		hush();
		if (waiting.size > 0) {
			watchAway();
			const from = Date.now();
			quiet = setTimeout(() => {
				quiet = undefined;
				if (heldSince(from, ms)) {
					listen(QUIET_MS);
					return;
				}
				lost();
			}, ms);
		}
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
					.then((tl) => (later ? later(tl) : undefined))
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
	const lost = (ofMate = false) => {
		hush();
		clearTimeout(idle);
		idle = undefined;
		const died = `3D ${what} worker died${mate ? ONE_OF_TWO : ""}`;
		down();
		const left = [...waiting.values()];
		waiting.clear();
		if (!ready && !ofMate) {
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
	const pairUp = () => {
		const two = paired?.() ?? false;
		if (!worker || two === (mate !== undefined)) {
			return;
		}
		if (!two) {
			if (waiting.size === 0) {
				worker.postMessage({ mate: undefined });
				workerDown(mate!);
				mate!.terminate();
				mate = undefined;
			}
			return;
		}
		let other: Worker;
		try {
			other = spawn();
		} catch {
			return;
		}
		mate = other;
		workerUp(other, "builder");
		other.onmessage = saidBy(other);
		other.onerror = (event) => {
			event.preventDefault();
			lost(true);
		};
		const { port1, port2 } = new MessageChannel();
		worker.postMessage({ mate: port1 }, [port1]);
		other.postMessage({ mate: port2 }, [port2]);
	};

	const saidBy =
		(up: Worker) =>
		(
			event: MessageEvent<{
				ready?: true;
				alive?: true;
				id: number;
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
				// (A piece of its rehearsal over, after so long (ms) in all.)
				rehearsed?: number;
			}>,
		) => {
			const { id, timeline, error, later: more } = event.data;
			workerSaid(up, event.data.held);
			if (event.data.rehearsed !== undefined) {
				if (practice) {
					practice.pieces += 1;
					practice.ms = event.data.rehearsed;
				}
				return;
			}
			if (event.data.bytes !== undefined) {
				sizedAs(timeline ?? event.data.after, event.data.bytes);
			}
			if (event.data.ready) {
				ready ||= up === worker;
				return;
			}
			if (event.data.alive) {
				// (Two at it, not in turn: whichever.)
				if (mate || waiting.keys().next().value === id) {
					listen(QUIET_MS);
				}
				return;
			}
			const w = waiting.get(id);
			if (!w) {
				if (event.data.early === undefined && !more) {
					strays.delete(id);
				}
				return;
			}
			if (event.data.early !== undefined) {
				w.early?.(event.data.early);
				return;
			}
			// (Staged, and the worker on to what comes after it: still on this
			// one, as far as anything waiting behind it goes.)
			if (timeline && more) {
				w.sent = true;
				w.resolve(timeline);
				listen(QUIET_FIRST_MS);
				return;
			}
			waiting.delete(id);
			served += 1;
			// (Nothing left but what nobody wants any more: put down, not left
			// to go through it.)
			if (waiting.size === 0 && strays.size > 0) {
				down();
			}
			// (On to the next, if any - or nothing left for it.)
			listen(QUIET_FIRST_MS);
			restIdle();
			if (w.sent) {
				tell(w, event.data.after);
			} else if (timeline) {
				w.resolve(timeline);
				tell(w, undefined);
			} else {
				w.reject(new Error(error ?? `3D ${what} failed to stage`));
				tell(w, undefined);
			}
		};

	// Which staging each promise is, to abandon it by.
	const ids = new WeakMap<Promise<T>, number>();
	const send = (entry: Waiting<I, T>) => {
		const w = workerFor();
		if (!w) {
			here(entry);
			return;
		}
		pairUp();
		if (practice) {
			rehearsed?.(practice.pieces, practice.ms);
			practice = undefined;
		}
		const id = nextId++;
		waiting.set(id, entry);
		restIdle();
		if (waiting.size === 1) {
			listen(QUIET_FIRST_MS);
		}
		if (entry.promise) {
			ids.set(entry.promise, id);
		}
		try {
			w.postMessage({ id, input: entry.input });
		} catch {
			waiting.delete(id);
			here(entry);
		}
	};

	const stage = ((
		input: I,
		after?: (more: unknown) => void,
		early?: (value: unknown) => void,
	): Promise<T> => {
		let entry: Waiting<I, T> | undefined;
		const promise = new Promise<T>((resolve, reject) => {
			entry = {
				input,
				resolve,
				reject,
				...(after ? { after } : {}),
				...(early ? { early } : {}),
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
			return;
		}
		// (One still queued behind another is just not answered: putting the
		// worker down would lose the one it is on.)
		const onIt = waiting.keys().next().value === id;
		waiting.delete(id);
		entry.reject(new Error(`3D ${what} staging abandoned`));
		tell(entry, undefined);
		// (Two sharing them, those behind it well under way too: gone on with,
		// and the two put down once there is none but those let go of.)
		if (mate) {
			strays.add(id);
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
			pairUp();
			practice = { pieces: 0, ms: 0 };
			w.postMessage({ rehearse: as, wait });
			restIdle();
		}
	};
	// ... and no more of it: something else has the device for now.
	stage.rest = () => {
		if (practice && worker) {
			worker.postMessage({ rehearse: undefined });
		}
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
export type Stager<I, T> = ((
	input: I,
	after?: (more: unknown) => void,
	early?: (value: unknown) => void,
) => Promise<T>) & {
	abandon: (promise: Promise<T>) => void;
	onPage: () => boolean;
	putDown: () => boolean;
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
// out 542 - see court3d/director.ts THE TWO HALVES OF A STAGING). The one
// the page talks to does a piece's `lines`, and its `bodies`, and what comes
// after it; the other its `plays`, between the two. What each makes for the
// other goes straight to it (`mate`), the page none the wiser: it asks this
// one for a piece and is sent it, as from any worker - only, a few of them
// asked for at a time, the next ones' lines gone through while the other is
// on the plays. Of those it has the lines of, the other plays the biggest
// first (`size`): the last of all, once it is played, is waited on for its
// bodies with nothing left to go on beside them, so that is to be a small
// one (measured 2026-12-22: a game with its longest piece last a tenth
// slower to stage in turn). So they come in as they are done, not in turn.
export type ForPage = (out: any) => { value: unknown; transfer: ArrayBuffer[] };
export type Halves<I, L, P> = {
	// What the plays are worked out from. (`first`: the first for this other
	// one, nothing told to it yet. Undefined: not one to share out - all of
	// it done here.)
	lines: (input: I, first: boolean) => L | undefined;
	// (As they come to the other, in the order they were gone through.)
	got: (lines: L) => L;
	size: (lines: L) => number;
	// (Handed over by `send`, before anything they were worked out from goes
	// on.)
	plays: (lines: L, send: (plays: P) => void) => void | Promise<void>;
	bodies: (plays: P) => unknown;
	// (What of each is handed over, not copied.)
	handed: { lines: (l: L) => ArrayBuffer[]; plays: (p: P) => ArrayBuffer[] };
};
// (Between the two. `id`: one the page asked for; `practice`, a piece of a
// rehearsal, which.)
type Shared = { id?: number; practice?: number };
const SHARED = Symbol("shared");
export const serveStaging = <I, H, R = never, L = never, P = never>(
	compile: (input: I) => unknown,
	hand: (job: H) => void,
	later?: (out: any) => unknown,
	forPage?: { timeline?: ForPage; after?: ForPage },
	// (`shared`: with another worker, see HALVES.)
	rehearse?: (as: R, shared: boolean) => Promise<I[]>,
	halves?: Halves<I, L, P>,
) => {
	// (The other of the two, if it is one: see HALVES - and whether it has
	// had anything from here yet.)
	let mate: MessagePort | undefined;
	let mateHad = false;
	// (Its lines gone through here, the rest the other's: whether it is one
	// to share.)
	const sharedOut = (input: I, as: Shared): boolean => {
		const lines = mate && halves?.lines(input, !mateHad);
		if (!lines) {
			return false;
		}
		mateHad = true;
		mate!.postMessage({ ...as, lines }, halves!.handed.lines(lines));
		return true;
	};
	let practice: I[] = [];
	// (Which rehearsal is on, if one is: 0, none, or no more of it.)
	let practising = 0;
	let nextPractice = 1;
	let from = 0;
	// (A piece of it gone through, all of it that is this worker's: what
	// comes after it too - and none of it sent.)
	const practised = (out: any) => {
		const after = later?.(out);
		forPage?.timeline?.(out);
		if (after !== undefined) {
			forPage?.after?.(after);
		}
		self.postMessage({ rehearsed: performance.now() - from });
	};
	const goThrough = async (which: number) => {
		const input = practising === which ? practice.shift() : undefined;
		if (input === undefined) {
			return;
		}
		try {
			// (Shared: on to the next as this one's plays come back.)
			if (sharedOut(input, { practice: which })) {
				return;
			}
			practised(await compile(input));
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
			self.postMessage({ id, alive: true, held: workerReport() }),
		);
		setStagedEarly((early) => {
			self.postMessage({ id, early });
		});
		const over = () => {
			setStagingTick(undefined);
			setStagedEarly(undefined);
		};
		const fail = (error: unknown) => {
			self.postMessage({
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
			self.postMessage(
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
		const send = (timeline: unknown) => {
			if (!later) {
				post({ id }, "timeline", timeline);
				return;
			}
			post({ id, later: true }, "timeline", timeline);
			let after: unknown;
			try {
				after = later(timeline);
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
	// WHAT COMES FROM THE OTHER OF THE TWO (see HALVES): lines to play out
	// here, the biggest first of those here - a rehearsal's only till there
	// is any the page asked for - or the plays to finish here.
	let todo: (Shared & { lines: L })[] = [];
	let playing = false;
	const playOn = async () => {
		if (playing || !halves) {
			return;
		}
		playing = true;
		// (All that has come over meanwhile heard first.)
		const heard = () => new Promise((resolve) => setTimeout(resolve, 0));
		for (await heard(); todo.length > 0; await heard()) {
			if (todo.some(({ id }) => id !== undefined)) {
				todo = todo.filter(({ id }) => id !== undefined);
			}
			const {
				id,
				practice: which,
				lines,
			} = todo.reduce((a, b) =>
				halves.size(b.lines) > halves.size(a.lines) ? b : a,
			);
			todo = todo.filter((t) => t.lines !== lines);
			const back = (plays: P) => {
				mate!.postMessage(
					{ id, practice: which, plays },
					halves.handed.plays(plays),
				);
			};
			if (id === undefined) {
				try {
					await halves.plays(lines, back);
				} catch (error) {
					console.error(error);
				}
			} else {
				await at(id).doing(
					() => halves.plays(lines, back),
					() => undefined,
				);
			}
		}
		playing = false;
	};
	const fromMate = (event: MessageEvent<Shared & { lines?: L; plays?: P }>) => {
		const { id, practice: which, lines, plays } = event.data;
		if (!halves) {
			return;
		}
		if (lines !== undefined) {
			todo.push({ id, practice: which, lines: halves.got(lines) });
			void playOn();
			return;
		}
		if (plays === undefined) {
			return;
		}
		if (id !== undefined) {
			const { doing, send } = at(id);
			void doing(() => halves.bodies(plays), send);
			return;
		}
		if (which === practising) {
			try {
				practised(halves.bodies(plays));
			} catch (error) {
				console.error(error);
				return;
			}
			setTimeout(goThrough, 0, which);
		}
	};
	self.postMessage({ ready: true });
	self.onmessage = (
		event: MessageEvent<
			| { id: number; input: I }
			| { farm?: H }
			| { rehearse?: R; wait?: number }
			| { mate?: MessagePort }
		>,
	) => {
		if ("mate" in event.data) {
			mate?.close();
			mate = event.data.mate;
			mateHad = false;
			if (mate) {
				mate.onmessage = fromMate;
			}
			return;
		}
		if ("rehearse" in event.data) {
			const { rehearse: as, wait } = event.data;
			practising = 0;
			practice = [];
			if (as !== undefined && rehearse) {
				const which = nextPractice++;
				practising = which;
				from = performance.now();
				rehearse(as, mate !== undefined).then(
					(pieces) => {
						if (practising === which) {
							practice = pieces;
							setTimeout(goThrough, wait ?? 0, which);
							// (Shared, two on the way at once: the one's plays while
							// the other's bodies.)
							if (mate) {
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
		const { id, input } = event.data;
		const { doing, send } = at(id);
		void doing<unknown>(
			() => (sharedOut(input, { id }) ? SHARED : compile(input)),
			(out) => {
				if (out !== SHARED) {
					send(out);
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
	// (Told each time one under way is put off, and what for: that, a page's
	// start, or the memory short with two workers at it.)
	putOff?: (why: PutOff) => void;
};
export type PutOff = "playing" | "start" | "short";
export type PoolStager<I, T> = Stager<I, T> & {
	(
		input: I,
		after?: (more: unknown) => void,
		rank?: () => number,
		alone?: boolean,
		sticky?: string,
		early?: (value: unknown) => void,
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
		input: I;
		rank?: () => number;
		alone?: true;
		sticky?: string;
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
	const stager = () => makeStager({ ...opts, paired });
	const subs: Stager<I, T>[] = [stager()];
	// (What each is on, the first asked first.)
	const busy: Entry[][] = [[]];
	const free = (k: number) => (busy[k] ??= []).length < room();
	// SENT BACK TO THE WORKER THAT HAD IT LAST (`sticky`): a game's next
	// piece goes to the worker whose director staged the one before it - it
	// goes on from where that one stands (see the director's SAVE POINTS);
	// any other would go through the game from the tip to get there.
	const had: (string | undefined)[] = [];
	const queue: Entry[] = [];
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
		for (const b of busy.flat()) {
			if (
				!b.in &&
				!b.off &&
				(why !== "playing" || (b.rank?.() ?? 0) > 0) &&
				b.on !== undefined &&
				b.inner
			) {
				b.off = true;
				memory?.putOff?.(why);
				subs[b.on]!.abandon(b.inner);
			}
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
		} else if (short && !single && busy.some((b) => b.length > 1)) {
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
		while (queue.length > 0) {
			const nowOn = alone && busy.flat().some((b) => (b.rank?.() ?? 0) <= 0);
			// (The first worker free, and the one wanted soonest of those it
			// can have - one `alone`, only the first. Short of memory, only
			// one wanted now.)
			let i = -1;
			let at = -1;
			let held = false;
			for (let k = 0; k < places() && at < 0; k++) {
				if (!free(k)) {
					continue;
				}
				for (let q = 0; q < queue.length; q++) {
					if (k !== 0 && queue[q]!.alone) {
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
					if (free(k) && had[k] === entry.sticky) {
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
			busy[i]!.push(entry);
			entry.on = i;
			let freed = false;
			// (How many more were at it as it was let go.)
			let others = 0;
			const over = () => {
				if (!freed) {
					freed = true;
					busy[i] = busy[i]!.filter((b) => b !== entry);
					others = busy.flat().length;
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
	): Promise<T> => {
		let entry!: Entry;
		const promise = new Promise<T>((resolve, reject) => {
			entry = {
				input,
				resolve,
				reject,
				...(after ? { after } : {}),
				...(early ? { early } : {}),
				...(rank ? { rank } : {}),
				...(alone ? { alone: true as const } : {}),
				...(sticky !== undefined ? { sticky } : {}),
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
