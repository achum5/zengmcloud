import { compileStaged, type CourtInput, type StageInput } from "./director.ts";
import { type CourtPart, mergeCourt, partsOf, type Staged } from "./parts.ts";
import { makeStager, type Stager } from "./stager.ts";
import { possessionSimHere } from "./possession/setting.ts";
import { stepHere } from "./switches.ts";
import { logLine } from "./runLog.ts";
import { withSpots } from "./shotSpots.ts";
import { loadLibrary } from "./moves/load.ts";
import { floorHere, learnedHere } from "./floor/setting.ts";
import { withNetsAsked } from "./learned/load.ts";
import { withMovesAsked } from "./moves/stage.ts";
import { withShotsAt } from "../../../../common/shotSpots.ts";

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

const staged: Stager<StageInput, Staged> = makeStager({
	compile: withNetsAsked(
		withMovesAsked((input) => withSpots(compileStaged(input))),
	),
	spawn: spawnCourtWorker,
	what: "court",
});


// Whoever is watching the game as it is staged: told of the game so far
// each time a part goes on the end of it, or that the rest would not stage
// - and, once `signal` goes, no longer.
export type StagingWatch = {
	more: (tl: Staged) => void;
	fail?: (error: unknown) => void;
	signal?: AbortSignal;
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
	watching: Set<StagingWatch>;
	// The part the worker is on (see dropStagedCourt).
	now: Promise<Staged> | undefined;
	// Not wanted any more: nothing more asked for.
	off: boolean;
	timer: ReturnType<typeof setTimeout> | undefined;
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
	]);

const abandoned = () => new Error("3D court staging abandoned");

// Not wanted: the part the worker is on put down (see stager.ts's abandon),
// nothing more asked for.
const giveUp = (st: Staging) => {
	st.off = true;
	clearTimeout(st.timer);
	st.watching.clear();
	if (st.now) {
		staged.abandon(st.now);
	}
};
const unwanted = (st: Staging) => kept !== st && st.watching.size === 0;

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

const watch = (st: Staging, w: StagingWatch | undefined) => {
	if (!w || st.off) {
		return;
	}
	if (w.signal?.aborted) {
		return;
	}
	st.watching.add(w);
	w.signal?.addEventListener(
		"abort",
		() => {
			st.watching.delete(w);
			if (unwanted(st)) {
				giveUp(st);
			}
		},
		{ once: true },
	);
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
const run = async (
	st: Staging,
	full: CourtInput,
	firstIn: (tl: Staged) => void,
) => {
	const parts = partsOf(full.events);
	const id = ++stagings;
	const end = parts.at(-1)!.to;
	let step = full.step;
	const began = performance.now();
	const onPage = staged.onPage();
	logLine(
		`staging game ${full.gid ?? "?"}: ${parts.length} part${parts.length === 1 ? "" : "s"}, ${full.events.length} lines${onPage ? ", on the page" : ""}${step ? "" : ", not stepped"}${full.possession ? "" : ", old sim"}`,
	);
	for (let k = 0; k < parts.length; k++) {
		if (st.off) {
			throw abandoned();
		}
		const part = parts[k]!;
		const last = part.to === end;
		const ask = (stepped: boolean | undefined) =>
			staged({ ...full, step: stepped, part, last });
		let tl: Staged | undefined;
		let asked = performance.now();
		let again = "";
		for (let tries = 0; !tl; tries++) {
			try {
				st.now = ask(step);
				tl = await st.now;
			} catch (error) {
				if (st.off || !step || !String(error).includes("worker died")) {
					logLine(
						`staging part ${k + 1} failed: ${String(error).slice(0, 120)}`,
					);
					throw error;
				}
				const took = ((performance.now() - asked) / 1000).toFixed(1);
				if (tries === 0) {
					logLine(
						`staging part ${k + 1}: worker died after ${took} s, staged again the same way`,
					);
					again = ", again";
				} else {
					logLine(
						`staging part ${k + 1}: worker died again after ${took} s, again not stepped (another game from here)`,
					);
					step = false;
					again = ", again not stepped";
				}
				asked = performance.now();
			}
		}
		const done = performance.now();
		logLine(
			`staged part ${k + 1}/${parts.length} (lines ${part.from}-${part.to}${again}) in ${((done - asked) / 1000).toFixed(1)} s, ${((done - began) / 1000).toFixed(1)} s in all`,
		);
		st.now = undefined;
		const sofar = st.sofar ? mergeCourt(st.sofar, tl) : tl;
		sofar.staging = id;
		st.sofar = sofar;
		if (onPage) {
			if (last) {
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
			for (const w of st.watching) {
				w.more(sofar);
			}
		}
		if (last) {
			return;
		}
	}
};

const begin = (full: CourtInput, key: string | undefined): Staging => {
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
		now: undefined,
		off: false,
		timer: undefined,
	};
	let settled = false;
	run(st, full, (tl) => {
		settled = true;
		resolve(tl);
	}).catch((error: unknown) => {
		// (One that failed is not kept: the next ask tries again.)
		if (kept === st) {
			clearTimeout(st.timer);
			kept = undefined;
		}
		if (!settled) {
			reject(error);
			return;
		}
		if (!st.off) {
			console.error("3D court failed to stage the rest of the game", error);
			for (const w of st.watching) {
				w.fail?.(error);
			}
		}
		st.watching.clear();
	});
	return st;
};

// A CLIP OF THE GAME (see HighlightClip): the period its play is in, staged
// just as the game is staged - each part's director goes through the
// play-by-play from the start, so a part on its own is that part of the game
// - not the game from the start up to it, a minute and more on a phone for a
// play in the last period. (The last few such parts kept: the next play of
// the same period is there at once.)
const CLIP_PARTS_KEPT = 2;
const clipParts = new Map<string, Promise<Staged>>();
const stagePart = (
	full: CourtInput,
	key: string | undefined,
	part: CourtPart,
	last: boolean,
): Promise<Staged> => {
	const id = key === undefined ? undefined : `${key}|${part.from}|${part.to}`;
	const had = id === undefined ? undefined : clipParts.get(id);
	if (had) {
		return had;
	}
	const ask = () => staged({ ...full, part, last });
	// (Put down by the phone: staged again the same way, once - see run.)
	const got = ask().catch((error: unknown) => {
		if (!full.step || !String(error).includes("worker died")) {
			throw error;
		}
		logLine(`staging a clip's part: worker died, staged again the same way`);
		return ask();
	});
	if (id !== undefined) {
		clipParts.set(id, got);
		got.catch(() => {
			clipParts.delete(id);
		});
		while (clipParts.size > CLIP_PARTS_KEPT) {
			clipParts.delete(clipParts.keys().next().value!);
		}
	}
	return got;
};
const stageLines = async (
	full: CourtInput,
	key: string | undefined,
	lines: CourtPart,
): Promise<Staged> => {
	const parts = partsOf(full.events);
	const end = parts.at(-1)!.to;
	let sofar: Staged | undefined;
	for (const part of parts) {
		if (part.to < lines.from || part.from > lines.to) {
			continue;
		}
		const tl = await stagePart(full, key, part, part.to === end);
		sofar = sofar ? mergeCourt(sofar, tl) : tl;
	}
	if (!sofar) {
		throw new Error("3D court: no part of the game holds the clip");
	}
	return sofar;
};

// The game: the first part of it once it is in - or, already staged on, as
// far as it is staged - and the rest to `w` as each part comes. `lines`: a
// clip's, from its first line to its last - only the part of the game they
// are in, unless the whole game is staged (or staging) here already.
export const stageCourt = (
	input: CourtInput,
	w?: StagingWatch,
	lines?: CourtPart,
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
		watch(kept, w);
		return kept.sofar ? Promise.resolve(kept.sofar) : kept.first;
	}
	if (lines) {
		logLine(
			`staging game ${full.gid ?? "?"}: a clip, lines ${lines.from}-${lines.to}`,
		);
		return stageLines(full, key, lines);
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
	watch(st, w);
	return st.first;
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
