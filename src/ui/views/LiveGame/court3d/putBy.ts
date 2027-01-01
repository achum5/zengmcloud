import type { KeptSteps, Track } from "./director.ts";
import { logFailed, logLine } from "./runLog.ts";
import { piecesSeen, runsRound } from "./runs.ts";
import {
	isAway,
	onHisOwn,
	putAway,
	type Shelf,
	shelve,
	shelvesHere,
	takeDownSoon,
	waited,
} from "./shelf.ts";

// THE PARTS OF A GAME FAR FROM THE PLAY, PUT BY. The court's own thread has the
// whole game, and has to: it is cut about in, played back, gone on through. But
// it looks at a few seconds of it at a time, and all the rest was held open for
// those: every run of every man, his strides and his steps, 300 KB a part, 14 MB
// of a phone's memory by the end of a game (2027-01-01). So a part the play is
// far from has its numbers put by, in a Blob - which the browser keeps, outside
// what the page holds - and has them back before the play gets there. Asked for
// any sooner (a skip, a key play cut to, something that looks back), they are
// taken down then and there: see shelf.ts.
//
// WHAT IS FAR IS EACH MAN'S OWN. A man sat down since the second quarter is
// where his last run then left him, and all through it on steps worked out for
// him part by part: those stay, however far off, and so does the run he comes
// back in on (`roundOf`).
//
// Only the long lists: what of a part is small, or looked through from end to
// end, stays.

// (How far behind the play a part is still at hand, and how far ahead of it, ms
// of the game.)
const BEHIND_MS = 20_000;
const AHEAD_MS = 45_000;
// (Just in, or taken down, they are let be this long; and a man's asked for so
// many times from far off let be for good.)
const LET_BE_MS = 8_000;
const ASKED_MOST = 4;
// (Looked at no more often than this.)
const EVERY_MS = 500;

type Game = { tracks: Map<number, Track> };
type Staged = Game & { from?: number; keptSteps?: KeptSteps[] };
// (From when till when of the game something of a man's is looked at.)
type Stretch = readonly [number, number];
type Part = {
	from: number;
	since: number;
	// (Till it is put by for the first time: none, its strides still to come.)
	part: Staged | undefined;
	// Whose each is, and whether his runs (or his steps).
	shelves: { pid: number; runs: boolean; s: Shelf }[];
	coming?: boolean;
};
type PartsKept = {
	parts: Part[];
	// (Where it is about to be cut to: see cutComing.)
	next?: number;
	looked: number;
	said: number;
};
const keptOf = new WeakMap<Game, PartsKept>();

// A part in, and put on the end of the game so far (`was`, none: the first of
// it), which is `sofar` now. Says when its strides are in with it (`whole`: they
// are): nothing of it is put by before.
export const partIn = (
	sofar: Game,
	was: Game | undefined,
	part: Staged,
	whole: boolean,
): (() => void) => {
	if (!shelvesHere()) {
		return () => {};
	}
	const kept = (was && keptOf.get(was)) ?? { parts: [], looked: 0, said: -1 };
	// (Asked of every part each time another is put on the end.)
	for (const tr of sofar.tracks.values()) {
		piecesSeen(tr);
	}
	const one: Part = {
		from: part.from ?? -Infinity,
		since: performance.now(),
		part: whole ? part : undefined,
		shelves: [],
	};
	kept.parts.push(one);
	keptOf.set(sofar, kept);
	return () => {
		one.part = part;
		one.since = performance.now();
	};
};
// About to be cut to there (none: to nowhere that soon).
export const cutComing = (sofar: Game, t: number | undefined) => {
	const kept = keptOf.get(sofar);
	if (kept && kept.next !== t) {
		kept.next = t;
		kept.looked = -Infinity;
	}
};
const shelvesOf = ({ tracks, keptSteps }: Staged, now: number) => {
	const whose: Omit<Part["shelves"][number], "s">[] = [];
	const of: Shelf["of"][] = [];
	for (const [pid, { runs }] of tracks) {
		for (const { cols } of runs?.pieces ?? []) {
			whose.push({ pid, runs: true });
			of.push(cols);
		}
	}
	for (const [pid, his] of keptSteps?.[0] ?? []) {
		whose.push({ pid, runs: false });
		of.push(his);
	}
	const shelves = shelve(of, now);
	return whose.map((w, k) => ({ ...w, s: shelves[k]! }));
};
const soon = (part: Part, shelves: Shelf[]) => {
	part.coming = true;
	takeDownSoon(shelves[0]!.part.store, shelves)
		.catch((error: unknown) => {
			logFailed("a part of the game taken down ahead", error);
		})
		.finally(() => {
			part.coming = false;
		});
};

// ONCE A FRAME, BETWEEN FRAMES (see courtFrames.ts): the play at `t`. One part
// put by at a time. (`stepsRound`: the stretch a man's steps are looked at over,
// shown over this one - see evaluate.ts.)
export const putByFar = <G extends Game>(
	sofar: G,
	t: number,
	stepsRound: (sofar: G, tr: Track, from: number, to: number) => Stretch,
) => {
	const kept = keptOf.get(sofar);
	const now = performance.now();
	if (!kept || now - kept.looked < EVERY_MS) {
		return;
	}
	kept.looked = now;
	const { parts, next } = kept;
	const looks: Stretch[] = [[t - BEHIND_MS, t + AHEAD_MS]];
	if (next !== undefined) {
		looks.push([next, next + AHEAD_MS]);
	}
	const over = (k: number, stretches: readonly Stretch[]) => {
		const { from } = parts[k]!;
		const to = parts[k + 1]!.from;
		return stretches.some(([a, b]) => from <= b && to >= a);
	};
	const rounds = new Map<number, { runs: Stretch[]; steps: Stretch[] }>();
	const roundOf = (pid: number) => {
		let r = rounds.get(pid);
		if (!r) {
			const tr = sofar.tracks.get(pid);
			r = {
				runs: tr ? looks.map(([a, b]) => runsRound(tr, a, b)) : [],
				steps: tr ? looks.map(([a, b]) => stepsRound(sofar, tr, a, b)) : [],
			};
			rounds.set(pid, r);
		}
		return r;
	};
	let put = false;
	// (Never the last of them: the next goes on the end of it.)
	for (let k = 0; k < parts.length - 1; k++) {
		const part = parts[k]!;
		if (part.coming) {
			continue;
		}
		if (over(k, looks)) {
			const away = part.shelves.filter(({ s }) => isAway(s));
			if (away.length > 0) {
				soon(
					part,
					away.map(({ s }) => s),
				);
			}
			part.since = now;
			continue;
		}
		if (now - part.since < LET_BE_MS) {
			continue;
		}
		if (part.part) {
			if (put) {
				continue;
			}
			put = true;
			part.shelves = shelvesOf(part.part, now - LET_BE_MS);
			part.part = undefined;
		}
		for (const { pid, runs, s } of part.shelves) {
			const his = roundOf(pid)[runs ? "runs" : "steps"];
			if (over(k, his)) {
				if (!isAway(s)) {
					onHisOwn(s);
				} else if (!part.coming) {
					soon(part, [s]);
				}
			} else if (
				!isAway(s) &&
				s.asked < ASKED_MOST &&
				now - s.since >= LET_BE_MS
			) {
				putAway(s);
			}
		}
	}
	// (Said as the first is put by, and as any is asked for.)
	const asked = askedOf(kept);
	if (asked > kept.said && (put || asked > 0)) {
		kept.said = asked;
		logLine(
			`parts of the game put by: ${awayOf(kept)} of ${parts.length}, ${asked} times one's numbers were read there${asked > 0 ? ` (${waited.most.toFixed(1)} ms at most)` : ""}`,
		);
	}
};
const askedOf = ({ parts }: PartsKept): number =>
	parts.reduce((n, p) => n + p.shelves.reduce((m, { s }) => m + s.asked, 0), 0);
const awayOf = ({ parts }: PartsKept): number =>
	parts.filter((p) => p.shelves.some(({ s }) => isAway(s))).length;
// (How many of a game's parts are in, how many of them put by, and how often
// anything was read there: for the tests.)
export const partsPutBy = (sofar: Game): [number, number, number] => {
	const kept = keptOf.get(sofar);
	return kept ? [kept.parts.length, awayOf(kept), askedOf(kept)] : [0, 0, 0];
};
