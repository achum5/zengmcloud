import { compileStaged, type CourtInput, type StageInput } from "./director.ts";
import { type CourtPart, mergeCourt, partsOf, type Staged } from "./parts.ts";
import { IDLE_PHONE_MS, makeStagerPool } from "./stager.ts";
import { snapForCursor } from "./timeline.ts";
import { possessionSimHere } from "./possession/setting.ts";
import { stepHere } from "./switches.ts";
import { logLine } from "./runLog.ts";
import { memoryShort, whenMemoryEases } from "./memory.ts";
import { withSpots } from "./shotSpots.ts";
import { loadLibrary } from "./moves/load.ts";
import { floorHere, learnedHere } from "./floor/setting.ts";
import { withNetsAsked } from "./learned/load.ts";
import { withMovesAsked } from "./moves/stage.ts";
import { withShotsAt } from "../../../../common/shotSpots.ts";
import { roomForStarts, type Starts, startsOf, withStarts } from "./starts.ts";

// The game staged in a worker of its own (src/court) - see stager.ts - a
// part of it at a time (see parts.ts).

// Another instance of the worker (see farm.ts).
export const spawnCourtWorker = () =>
	new Worker(
		__NODE_ENV === "production"
			? `/gen/court-${window.bbgmVersion}.js`
			: "/gen/court.js",
		{ type: "module" },
	);

// HOW MANY PARTS STAGED AT ONCE (see makeStagerPool): a recap's game wants
// all its periods there as its plays come up. A computer with cores to
// spare, four; a phone, two (an iPhone's Safari says it has 2 cores
// whatever it has - six, lately); one where the memory is short.
const stagersHere = (): number => {
	if (typeof navigator === "undefined") {
		return 1;
	}
	const nav = navigator as Navigator & { deviceMemory?: number };
	if (nav.deviceMemory !== undefined && nav.deviceMemory < 4) {
		return 1;
	}
	return (nav.hardwareConcurrency ?? 2) >= 8 ? 4 : 2;
};

const SHORT_IDLE_MS = 50;
const staged = makeStagerPool<StageInput, Staged>(
	{
		compile: withNetsAsked(
			withMovesAsked((input) => withSpots(compileStaged(input))),
		),
		// (Each man's strides and the ball's print as each run and piece
		// begins, once a part is in - see starts.ts.)
		later: startsOf,
		spawn: spawnCourtWorker,
		what: "court",
		idled: () => {
			logLine("staging: a worker put down, nothing left to stage");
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
	},
	stagersHere,
	(n) => {
		logLine(
			`staging: a worker was put down with ${n} at work, one at a time from now`,
		);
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
		held: (n) => {
			logLine(`staging: ${n} staged for later held, memory short`);
		},
	},
);

// Whoever is watching the game as it is staged: told of the game so far
// each time a part goes on the end of it, or that the rest would not stage
// - and, once `signal` goes, no longer.
export type StagingWatch = {
	more: (tl: Staged) => void;
	fail?: (error: unknown) => void;
	signal?: AbortSignal;
};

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
	// makeStagerPool's rank): a recap's games staged ahead, 1 the next.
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
// dropStagedCourt). (Still staged on while a page watches it, kept or not.)
const KEEP_MS = 5 * 60_000;
let kept: Staging | undefined;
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
		...(input.oneEnd ? ["oneEnd"] : []),
	]);

const abandoned = () => new Error("3D court staging abandoned");

// Not wanted: the part the worker is on put down (see stager.ts's abandon),
// nothing more asked for.
const giveUp = (st: Staging) => {
	st.off = true;
	clearTimeout(st.timer);
	st.watching.clear();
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
	w.signal?.addEventListener(
		"abort",
		() => {
			one.w = undefined;
			one.first = undefined;
			st.watching.delete(one);
			if (unwanted(st)) {
				giveUp(st);
			} else if (st.watching.size === 0 && !st.done && kept !== st) {
				st.rank = Math.max(st.rank, LET_GO_RANK);
			}
		},
		{ once: true },
	);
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
	const id = ++stagings;
	const end = all.at(-1)!.to;
	let step = full.step;
	const began = performance.now();
	const onPage = staged.onPage();
	logLine(
		`staging game ${full.gid ?? "?"}: ${parts.length} part${parts.length === 1 ? "" : "s"}${only ? ` of ${all.length}` : ""}, ${full.events.length} lines${onPage ? ", on the page" : ""}${step ? "" : ", not stepped"}${full.possession ? "" : ", old sim"}`,
	);
	// A part staged (`n`: which, for the log) - and its strides, once they
	// are in.
	const one = async (part: CourtPart, n: string) => {
		const last = part.to === end;
		// (Each man's strides and the ball's print through it, after it - see
		// starts.ts.)
		let starts: Promise<Starts | undefined> = Promise.resolve(undefined);
		const ask = (stepped: boolean | undefined) => {
			let told!: (s: Starts | undefined) => void;
			starts = new Promise((resolve) => {
				told = resolve;
			});
			return staged(
				{ ...full, step: stepped, part, last },
				(s) => {
					told(s as Starts | undefined);
				},
				() => (st.watching.size > 0 ? 0 : st.rank),
				// (A game's, one part after another: on the one worker where
				// there are only two - a phone's - see makeStagerPool.)
				!only && staged.most() <= 2,
			);
		};
		let tl: Staged | undefined;
		let asked = performance.now();
		let again = "";
		let staging: Promise<Staged> | undefined;
		for (let tries = 0; !tl; tries++) {
			try {
				staging = ask(step);
				st.asked.add(staging);
				tl = await staging;
			} catch (error) {
				if (staging) {
					st.asked.delete(staging);
				}
				if (st.off || !step || !String(error).includes("worker died")) {
					logLine(`staging part ${n} failed: ${String(error).slice(0, 120)}`);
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
			}
		}
		const done = performance.now();
		logLine(
			`staged part ${n} (lines ${part.from}-${part.to}${again}) in ${((done - asked) / 1000).toFixed(1)} s, ${((done - began) / 1000).toFixed(1)} s in all`,
		);
		// Its strides, once they are in. A game's part played meanwhile - the
		// game from the tip - comes out the same without them (see starts.ts);
		// a clip, cut into its game, waits for them.
		const got = tl;
		roomForStarts(got);
		const strides = starts.then((s) => {
			st.asked.delete(staging!);
			if (s) {
				withStarts(got, s);
			}
			logLine(
				`part ${n}: strides ${s ? "in" : "not to be had"} ${((performance.now() - done) / 1000).toFixed(1)} s on`,
			);
		});
		return { tl, strides };
	};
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
	for (let k = 0; k < parts.length; k++) {
		if (st.off) {
			throw abandoned();
		}
		const part = parts[k]!;
		const final = k === parts.length - 1;
		const { tl, strides } = await (ahead?.[k] ??
			one(part, `${k + 1}/${parts.length}`));
		if (only || onPage) {
			await strides;
			if (st.off) {
				throw abandoned();
			}
		}
		// A clip from a period's first moments: the period before it staged
		// too, and the clip's on the end of it - the game played on into it,
		// as it was (see CLIP_LEAD_IN).
		const i = all.findIndex((p) => p.from === part.from);
		if (k === 0 && only && i > 0) {
			st.leadFrom = tl.from;
			if (clipFrom !== undefined && leadsIn(st, tl, clipFrom)) {
				const before = await one(all[i - 1]!, "before it");
				await before.strides;
				if (st.off) {
					throw abandoned();
				}
				st.sofar = before.tl;
				st.leadIn = true;
			}
		}
		const sofar = st.sofar ? mergeCourt(st.sofar, tl) : tl;
		sofar.staging = id;
		// (The first part in, told already, let go of once there is more: a
		// quarter of a game's moves kept for nothing - and on a phone gone
		// through again at every clear-up of the page's memory, all game.)
		if (st.sofar) {
			st.first = Promise.resolve(sofar);
		}
		st.sofar = sofar;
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
		if (k === 0) {
			firstIn(sofar);
		} else {
			tellMore(st, sofar);
		}
		if (final) {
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

// The stagings under way (each till it is all in, or given up).
// (And whether each is a clip's: see stageLines.)
const running = new Map<Promise<unknown>, boolean>();

// (`after`: not begun till then.)
const begin = (
	full: CourtInput,
	key: string | undefined,
	only?: CourtPart[],
	after?: Promise<unknown>,
	clipFrom?: number,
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
	running.set(going, !!only);
	going.then(
		() => running.delete(going),
		() => running.delete(going),
	);
	going.catch((error: unknown) => {
		// (One that failed is not kept: the next ask tries again.)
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
					[...running].filter(([, clip]) => !clip).map(([p]) => p),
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
export const stageCourt = (
	input: CourtInput,
	w?: StagingWatch,
	lines?: ClipLines,
): Promise<Staged> => {
	const full = {
		...input,
		// (Each shot taken where the sim had it taken - see common/shotSpots.ts.)
		events: withShotsAt(input.events),
		step: input.step ?? stepHere(),
		possession: input.possession ?? possessionSimHere(),
		floor: input.floor ?? floorHere(),
		learned: input.learned ?? learnedHere(),
		// (The lab-captured bodies are gone from the game: only a test asks
		// for them.)
		moves: input.moves ?? false,
	};
	// (Read back on the page by it: see moves/read.ts.)
	if (full.moves) {
		loadLibrary().catch(() => undefined);
	}
	let key: string | undefined;
	try {
		key = keyOf(full);
	} catch {
		key = undefined;
	}
	if (key !== undefined && kept?.key === key) {
		logLine(
			`staging game ${full.gid ?? "?"}: ${kept.sofar ? `kept, staged to line ${kept.sofar.upTo ?? "end"}` : "already under way"}`,
		);
		keepFor(kept);
		return answerOf(kept, watch(kept, w));
	}
	if (lines) {
		logLine(
			`staging game ${full.gid ?? "?"}: a clip, lines ${lines.from}-${lines.to}`,
		);
		return stageLines(full, key, lines, w);
	}
	const st = begin(full, key);
	if (key !== undefined) {
		const was = kept;
		kept = st;
		keepFor(st);
		if (was) {
			clearTimeout(was.timer);
			if (unwanted(was)) {
				giveUp(was);
			}
		}
	}
	return answerOf(st, watch(st, w));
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
