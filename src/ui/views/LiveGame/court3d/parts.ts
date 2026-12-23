import type {
	BallSeg,
	CheckIn,
	CourtTimeline,
	HandOn,
	Move,
	Track,
} from "./director.ts";
import type { ChairAt } from "./benchChairs.ts";
import { COURT_H, COURT_W, type Pt } from "./geometry.ts";
import { BREAK_BEAT, type Beat } from "./timeline.ts";
import type { ShotSpot } from "../gamecast/shots.ts";
import { joinedMoves, type Moves } from "./moves/read.ts";
import { SEP_MS } from "./evaluate.ts";
import {
	bothPacked,
	joinedRuns,
	movesOf,
	runCount,
	runFrom,
	runFromX,
	runFromY,
	runMove,
	runT0,
	runT1,
	runToX,
	runToY,
} from "./runs.ts";

// THE GAME A PIECE AT A TIME. A whole game took a phone minutes to stage -
// the new possession sim three and more - with the pregame show up all that
// while, and the work held hundreds of megabytes at once: enough, with the
// page's own, for a phone to put the whole tab down. So a live game is
// staged in pieces of a few minutes each (see partsOf): the first is played
// as soon as it is there, the rest staged one after another while it plays,
// each put on the end of the game so far (mergeCourt) - and what staging
// holds at most, a piece's, not a quarter's or the whole game's.
//
// One director goes through the play-by-play from the tip, a piece at a
// time, and goes on from where the last piece left him (the director's
// SAVE POINTS, see playsHere) - never back to the start for the next one.
// At each piece's start what he put down before it is cut away (trimBefore)
// - all but where each man is, the ball, who has it - and only the piece's
// own is finished (staged a step at a time, kept apart, and the rest - the
// director's `finish`, the most of the work by far). A device that joins a
// game part way through goes through the lines before the piece it joins at
// the same way, cut back at each piece's start just as the director that
// staged them was, and stands exactly where he did: the very same game.
//
// A piece starts where nothing on the floor is in the middle of anything:
// once a break between periods is over - everyone stood in the huddles or
// on the bench, the ball with whoever took it there, the next line the
// period's first - or between the free throws of one trip to the line: the
// shooter at the line, everyone on the lane, the next line his next (see
// sameCut).

// The lines a part stages: events `from` to `to` (inclusive).
export type CourtPart = { from: number; to: number };

type Ev = { type?: unknown; clipGap?: unknown; clipStart?: unknown };

// A PIECE NO SHORTER than this on the game clock (s): two trips to the line
// a few trips apart are one piece, not two of a trip each. Nor does one
// start with less than PIECE_LEFT on the period's clock: the last seconds
// of a period go with what comes before them.
const PIECE_MIN = 48;
const PIECE_LEFT = 30;

// A LIVE JOIN. A game can go minutes without a trip to the line - a first
// quarter six and more, and nothing of it to see till all of that was
// staged. So a part can end too with the game going on: after any line
// whose next is this long (s) or more after it on the game clock - a trip
// up the floor with time in it, nothing but the ball brought up and the set
// got going for the first of it. The part before goes on past its last line
// into that trip (see throughLine), the part after starts at the line as
// any does, and the two change over a few seconds into the trip (see the
// director's joinAfter), every man where the play itself has him then:
// both are brought there (see stepper.ts's Join), whatever each has done
// with him before or does after - neither with anything of the other's to
// go by, so each part is still the same part whatever was staged before it.
export const LIVE_GAP = 13;
// (The lines the part before goes on through: the trip, and what comes of
// it - which the trip is laid out by.)
const LIVE_LINES = 3;
const BREAK_LINE = /^(endOfPeriod|period|overtime|gameOver)$/;
const NO_LINE = new Set<unknown>([undefined, "stat", "timeouts", "init"]);
const nextLine = (events: readonly (Ev | undefined)[], i: number): number => {
	let j = i + 1;
	while (
		j < events.length &&
		(NO_LINE.has(events[j]?.type) ||
			(events[j] as { silent?: boolean } | undefined)?.silent)
	) {
		j += 1;
	}
	return j;
};
export const joinsLive = (
	events: readonly (Ev | undefined)[],
	i: number,
): boolean => {
	const e = events[i];
	const n = events[nextLine(events, i)];
	const a = clockOf(e);
	const b = clockOf(n);
	return (
		a !== undefined &&
		b !== undefined &&
		a - b >= LIVE_GAP &&
		!NO_LINE.has(e?.type) &&
		e?.type !== "jumpBall" &&
		!BREAK_LINE.test(String(e?.type)) &&
		!BREAK_LINE.test(String(n?.type)) &&
		!freeThrow(n)
	);
};
// The last line a part's director goes through: its own last - or, joined
// live by the next, on into the trip they change over in.
export const throughLine = (
	events: readonly (Ev | undefined)[],
	part: CourtPart,
): number => {
	let to = part.to;
	if (to < events.length - 1 && joinsLive(events, to)) {
		for (let n = 0; n < LIVE_LINES; n++) {
			const j = nextLine(events, to);
			if (j >= events.length || BREAK_LINE.test(String(events[j]?.type))) {
				break;
			}
			to = j;
		}
	}
	return to;
};

// The game's pieces: each period through the break that ends it - the line
// that starts the next period, the huddles - the next from the line after
// that; and each period cut between two free throws wherever a piece has
// gone on long enough (see PIECE_MIN). (A reel of highlights is staged
// whole: its clips are cut together.)
export const partsOf = (events: readonly (Ev | undefined)[]): CourtPart[] => {
	const last = events.length - 1;
	if (events.some((e) => e?.clipStart === true)) {
		return [{ from: 0, to: last }];
	}
	const parts: CourtPart[] = [];
	let from = 0;
	// (The game clock where the piece going now started - none yet said.)
	let began: number | undefined;
	events.forEach((e, i) => {
		if (i >= last) {
			return;
		}
		if (
			(e?.type === "period" || e?.type === "overtime") &&
			e.clipGap !== true
		) {
			parts.push({ from, to: i });
			from = i + 1;
			began = undefined;
			return;
		}
		const c = clockOf(e);
		if (c === undefined) {
			return;
		}
		began ??= c;
		if (
			began - c >= PIECE_MIN &&
			c >= PIECE_LEFT &&
			(sameCut(events, i) || joinsLive(events, i))
		) {
			parts.push({ from, to: i });
			from = i + 1;
			began = c;
		}
	});
	parts.push({ from, to: last });
	return parts;
};

// THE LINE A COURT WAITS FOR. How far a game must be staged before the
// court goes on to it from the warm-ups or the pregame show (one past the
// last line it needs; undefined: its first part, whatever that is): a clip
// to its line - a recap's plays once the first of them is in. (Key plays on
// its first part, as a whole game is: which they are is known before any of
// it is staged - see keyPlays.ts pickKeyPlays.)
export const readyLineOf = ({
	until,
	picks,
}: {
	until?: number;
	picks?: readonly { to: number }[];
}): number | undefined =>
	until !== undefined && picks?.[0] ? Math.min(until, picks[0].to) : until;
// (A line's game clock, and whether a piece can start after it.)
const freeThrow = (e: Ev | undefined) =>
	e?.type === "ft" || e?.type === "missFt";
const clockOf = (e: Ev | undefined): number | undefined => {
	const c = (e as { clock?: unknown } | undefined)?.clock;
	return typeof c === "number" && Number.isFinite(c) ? c : undefined;
};
// Line i a free throw, and the next line but the box score's own the same
// shooter's next.
const sameCut = (events: readonly (Ev | undefined)[], i: number): boolean => {
	const e = events[i] as (Ev & { pid?: unknown }) | undefined;
	if (!freeThrow(e)) {
		return false;
	}
	for (let j = i + 1; j < events.length; j++) {
		const n = events[j] as (Ev & { pid?: unknown }) | undefined;
		if (n?.type === "stat") {
			continue;
		}
		return freeThrow(n) && n?.pid === e?.pid;
	}
	return false;
};
// Whether line i is the first of a period after the first: the line before
// it the start of the period, or of overtime (not a gap between a reel's
// clips cut together).
export const startsPeriod = (
	events: readonly (Ev | undefined)[],
	i: number,
): boolean => {
	const e = events[i - 1];
	return (
		i > 0 &&
		(e?.type === "period" || e?.type === "overtime") &&
		e.clipGap !== true
	);
};

// EACH PERIOD BEGINS AFRESH. A device that joins a game part way through had
// every line from the tip to gone through before the first of what it came
// for: seconds of it, late in a game, on a phone. But a period starts the same
// way whatever came before it - both teams up out of their huddles, the ball
// with an official by the table - and how things stand by then, the lines
// say: the score, who is on the floor and who sat where, the fouls and the
// minutes. So the director never goes on through a break: a period's first
// part starts with one of its own, who has only read the lines before it (see
// the director's beginsPeriod) - the same one whoever stages it, from the tip
// or from there - and nobody has more to go through than the period they come
// in on.
//
// Nor does he know how long the periods before it took to play: each begins at
// a moment of its own (periodAt), a while after the one before it can be over,
// and the picture goes straight on from the end of the one to the start of the
// other - as it cuts back from its look round the building in the break - as
// if there were nothing in between (see show.ts's gaps).
//
// (Where the period of the line at i started: its first line.)
export const periodFrom = (
	events: readonly (Ev | undefined)[],
	i: number,
): number => {
	let k = i;
	while (k > 0 && !startsPeriod(events, k)) {
		k -= 1;
	}
	return k;
};
// (At the most, however it is played: the clock's time, and so long a line
// for all it is stopped - 2 to 3 s of it is what they take - and, whatever
// else goes on in one, the lineups called before the first, say, this much
// more. ms.)
const LINE_MOST = 6000;
const PERIOD_MORE = 240_000;
const PERIOD_STEP = 10_000;
// When the period that starts at line `from` does (see periodFrom), ms.
export const periodAt = (
	events: readonly (Ev | undefined)[],
	from: number,
): number => {
	let at = 0;
	let clock = 0;
	let lines = 0;
	for (let i = 0; i < from; i++) {
		const e = events[i];
		if (startsPeriod(events, i + 1)) {
			const most = clock * 1000 + lines * LINE_MOST + PERIOD_MORE;
			at += Math.ceil(most / PERIOD_STEP) * PERIOD_STEP;
			clock = 0;
			lines = 0;
		}
		clock = Math.max(clock, clockOf(e) ?? 0);
		lines += NO_LINE.has(e?.type) ? 0 : 1;
	}
	return at;
};
// (The moments before it the players are already sat in their huddles, not
// seen: whatever starts then - a man going on up out of his chair and down to
// the table - under way as the picture comes back to them.)
export const PERIOD_LEAD = 8000;

// Whether the part starting at line i is in the second half - or overtime,
// which is more of it (NBA rule 4, section I): the line before it the start
// of the period after halftime, or of one later (see geometry.ts's
// basketsSwitched). A game of one period has no halftime; a reel of clips
// cut together is staged as one part, as it was.
export const inSecondHalf = (
	events: readonly (Ev | undefined)[],
	i: number,
): boolean => {
	const e = events[i - 1] as (Ev & { period?: unknown }) | undefined;
	if (!e || !startsPeriod(events, i)) {
		return false;
	}
	let periods = 1;
	let at = 1;
	events.forEach((x, k) => {
		if (x?.type === "period" && x.clipGap !== true) {
			periods += 1;
			if (k < i) {
				at += 1;
			}
		}
	});
	if (periods < 2) {
		return false;
	}
	if (e.type === "overtime") {
		return true;
	}
	const period = typeof e.period === "number" ? e.period : at;
	return period > periods / 2;
};

// WHAT A PART'S DIRECTOR KEEPS FROM BEFORE IT STARTS, AND WHAT IT CUTS. What
// stands as of now - who is where, the score, the clock, whose ball, the
// lines to come - is kept as it is; everything put down along the way is cut
// back to what goes on from `at` on (and, for what says how something stands
// from a moment on, what stood at `at`). A field nobody has said which it is
// is taken for a list of what happened when, and cut by its times (see
// keeps) - see parts.test.ts, which says when one turns up.
export const KEPT = new Set([
	"T",
	"rng",
	"pos",
	"face",
	"free",
	"team",
	"out",
	"rank",
	"skills",
	"rated",
	"dunkTurns",
	"deepTurns",
	"seat",
	"chair",
	"home",
	"lineup",
	"replaced",
	"periodNo",
	"gameSecs",
	"clockSeen",
	"stint",
	"overtime",
	"introKind",
	"stakes",
	"introOrder",
	"lineupsFrom",
	"holder",
	"ballHand",
	"ballHandOf",
	"ballAt",
	"official",
	"backFrom",
	"offense",
	"phase",
	"inboundAt",
	"motion",
	"motionTeam",
	"spotFit",
	"lastClock",
	"postUps",
	"quickIn",
	"pending",
	"score",
	"guarding",
	"pairs",
	"had",
	"sizes",
	"marking",
	"spacing",
	"detours",
	"directed",
	"backingDown",
	"jostles",
	"flyBy",
	"events",
	"breaksAt",
	"gid",
	"gender",
	"step",
	"possession",
	"made",
	"lastFtShooter",
	"outOffMiss",
	"interview",
	"titleStage",
	// (A college game's chairs kept for its assistant coaches, and its
	// handshake line - see handshake.ts.)
	"kept",
	"line",
	// (The sim's own time for the trip in hand - see director's onTime.)
	"shownClock",
	"tempo",
	"inAt",
	"upAt",
	"runTo",
	"paceK",
	"pacedMs",
	"simGap",
	"goOn",
	// (How a side's lineup goes into slots, worked out for the lineup on;
	// each man's build; who brings it up the trip in hand, and that draw
	// as asked and drawn again - see drawUp, onTime.)
	"slotsKept",
	"builds",
	"upWith",
	"upAsked",
	"upFixed",
	// (The last shot's first touch of the rim, the men up top for the last
	// free throw, whether the trip just staged was a break or must not be.)
	"rimFirst",
	"upTop",
	"noBreak",
	"broke",
	// (The ball won live, for the trip in hand: see runOut.ts.)
	"runOut",
	// (The game's shot clock and lines.)
	"shotClockFull",
	"season",
	"era",
	"floorLines",
	// (Who was sent back after the last basket.)
	"backAfter",
	// (When the trip in hand is over by the sim's clock, who ends it with a
	// foul on purpose, who shoots at the end of it and gets the board.)
	"simTill",
	"after",
	"boardOff",
	// (A title's winners all over each other, from when to when.)
	"pile",
]);
// Stretches, from [0] to [1].
const SPANS = new Set([
	"fast",
	"liveFast",
	"jumps",
	"planned",
	"meets",
	"meeting",
]);
// Cut away whole.
const DROPPED = new Set(["intro"]);
// Known lists of what happened when (as against something new: see
// parts.test.ts).
export const CUT = new Set([
	"tracks",
	"ball",
	"poss",
	"tension",
	"seats",
	"feet",
	"board",
	...SPANS,
	...DROPPED,
	"fx",
	"beats",
	"cuts",
	"clips",
	"breaks",
	"checkIns",
	"sitDowns",
	"chairLog",
	// (Each trip to the line's walk to the spots - see laneSet.ts.)
	"laneSets",
	"huddles",
	"clears",
	"shots",
	"officialStands",
	"turns",
	"conceded",
	"fakes",
	"missed",
	"closeMissed",
	"walls",
	"closeUps",
	"chases",
	"hurts",
	"reviews",
	"words",
	"screens",
	"guards",
	// (What each fake's man did with it, by the fake.)
	"bitOn",
]);

type Timed = Record<string, unknown>;
const num = (v: unknown): number | undefined =>
	typeof v === "number" ? v : undefined;
// When something starts, and when it is over (its start, if it is a moment).
const startOf = (x: unknown): number | undefined => {
	if (typeof x === "number") {
		return x;
	}
	if (Array.isArray(x)) {
		return num(x[0]);
	}
	if (x && typeof x === "object") {
		const o = x as Timed;
		return (
			num(o.t0) ??
			num(o.t) ??
			num(o.preStart) ??
			num(o.release) ??
			num(o.called)
		);
	}
	return undefined;
};
const endOf = (x: unknown, span: boolean): number | undefined => {
	if (Array.isArray(x)) {
		return span ? (num(x[1]) ?? num(x[0])) : num(x[0]);
	}
	if (x && typeof x === "object") {
		const o = x as Timed;
		return num(o.t1) ?? num(o.end) ?? num(o.off) ?? num(o.landed) ?? startOf(x);
	}
	return startOf(x);
};
// WHAT WAS CUT AWAY PUT BACK, in its place in the list it was cut from - with
// all that has been put down, or taken off, since (see trimBefore's `undo`).
export type Undo = (() => void)[];
const backIn = <T>(old: readonly T[], left: readonly T[], now: T[]): T[] => {
	const kept = new Set(left);
	const place = new Map(old.map((x, i): [T, number] => [x, i]));
	const out: T[] = [];
	let i = 0;
	for (const x of now) {
		const at = place.get(x) ?? old.length;
		for (; i < at; i++) {
			if (!kept.has(old[i]!)) {
				out.push(old[i]!);
			}
		}
		out.push(x);
	}
	for (; i < old.length; i++) {
		if (!kept.has(old[i]!)) {
			out.push(old[i]!);
		}
	}
	return out;
};
// Still going on at `at`, or after it - or the last put down before it
// (`last`): what the director looks back at as it goes on (the beat before,
// a man's last run, who has the ball) is there as it was. (Nothing to go
// by: kept.)
const keeps = (
	x: unknown,
	at: number,
	span: boolean,
	last: boolean,
): boolean => {
	if (last) {
		return true;
	}
	const s = startOf(x);
	if (s === undefined) {
		return true;
	}
	return s >= at || (endOf(x, span) ?? s) >= at;
};
const cutList = <T>(list: T[], at: number, span = false): T[] =>
	list.filter((x, i) => keeps(x, at, span, i === list.length - 1));

// How things stood man by man, put down in one list (who sits in which
// chair): the last before `at` of each of them - not only of the last of
// them it was put down for.
const EACH_MAN = new Set(["chairLog"]);
const cutEachMan = <T>(list: T[], at: number): T[] => {
	const last = new Map<unknown, T>();
	for (const x of list) {
		if ((startOf(x) ?? at) < at) {
			last.set((x as { pid?: unknown }).pid, x);
		}
	}
	return list.filter(
		(x) =>
			(startOf(x) ?? at) >= at || last.get((x as { pid?: unknown }).pid) === x,
	);
};

const cutTrack = (
	tr: Track,
	at: number,
	where: unknown,
	undo: Undo | undefined,
): void => {
	const { start } = tr;
	undo?.push(() => {
		tr.start = start;
	});
	const cut = <K extends (typeof HIS_LISTS)[number]>(key: K) => {
		const list = tr[key] as unknown[] | undefined;
		if (!list) {
			return;
		}
		const left = cutList(list, at);
		undo?.push(() => {
			tr[key] = backIn(
				list,
				left,
				(tr[key] as unknown[] | undefined) ?? [],
			) as Track[K];
		});
		tr[key] = left.slice() as Track[K];
	};
	for (const key of HIS_LISTS) {
		cut(key);
	}
	// (Before the first of his runs kept, where it starts from.)
	const first = tr.moves[0]?.from;
	const p = (first ?? where) as { x: number; y: number } | undefined;
	if (p && typeof p.x === "number" && typeof p.y === "number") {
		tr.start = { x: p.x, y: p.y };
	}
};
const HIS_LISTS = [
	"moves",
	"acts",
	"arms",
	"felt",
	"faces",
	"looks",
	"shown",
	"nudges",
	"sep",
] as const;

// The fields met that neither list names (see parts.test.ts).
export const unsorted = new Set<string>();

// A director that went through the lines up to a part's start (at `at`, the
// moment it stood at then) cut back to what the part takes up. Said back,
// for each man: when what it kept of his runs is over (at `at` at the
// latest) - from when on his are the part's own (see mergeCourt).
// (`undo`: how to put all of it back, the lines gone through since on the
// end of it - for the part before, gone on past its end: see A LIVE JOIN.)
export const trimBefore = (
	director: object,
	at: number,
	undo?: Undo,
): Map<number, number> => {
	const own = new Map<number, number>();
	const d = director as Record<string, unknown>;
	// (No further back than the break the part starts out of: from the end
	// of the last play before it.)
	let brk = at;
	const beats = Array.isArray(d.beats) ? (d.beats as Beat[]) : [];
	for (let k = beats.length - 1; k >= 0; k--) {
		const b = beats[k]!;
		if (!BREAK_BEAT.test(b.type)) {
			brk = Math.min(at, b.end);
			break;
		}
	}
	for (const key of Object.keys(d)) {
		if (KEPT.has(key)) {
			continue;
		}
		if (!CUT.has(key)) {
			unsorted.add(key);
		}
		const v = d[key];
		if (DROPPED.has(key)) {
			undo?.push(() => {
				d[key] ??= v;
			});
			d[key] = undefined;
		} else if (key === "tracks" && v instanceof Map) {
			const pos = d.pos instanceof Map ? d.pos : undefined;
			for (const [pid, tr] of v as Map<number, Track>) {
				cutTrack(tr, at, pos?.get(pid), undo);
				let over = -Infinity;
				for (const m of tr.moves) {
					over = Math.max(over, m.t1);
				}
				own.set(pid, Math.max(brk, Math.min(at, over)));
			}
		} else if (Array.isArray(v)) {
			const left = EACH_MAN.has(key)
				? cutEachMan(v, at)
				: cutList(v, at, SPANS.has(key));
			undo?.push(() => {
				d[key] = backIn(v, left, d[key] as unknown[]);
			});
			d[key] = left.slice();
		} else if (v instanceof Map) {
			for (const [k, list] of v) {
				if (Array.isArray(list)) {
					const left = cutList(list, at, SPANS.has(key));
					undo?.push(() => {
						v.set(k, backIn(list, left, (v.get(k) as unknown[]) ?? []));
					});
					v.set(k, left.slice());
				}
			}
		}
	}
	return own;
};

// THE GAME SO FAR, AND THE NEXT PART ON THE END OF IT (`next` staged from
// `next.from` on). Whatever either has the other side of the join is left
// out: up to the join the game so far, from it on the part.
export type Staged = CourtTimeline & {
	// The moment this part takes over (none: from the start).
	from?: number;
	// How many of the game's events it is staged through (none: all).
	upTo?: number;
	// Where the first of a game's parts ends (none: staged whole) - all two
	// courts staging the same game have both had, however far on either is
	// (see follow.ts's stagedAs).
	opening?: number;
	// Which staging it is (see stageCourt.ts): the same, each part on, for
	// the game so far.
	staging?: number;
	// A part joined live (see joinsLive): `from` a few seconds into the trip
	// its first line starts, every man there where the play has him.
	live?: true;
	// A part: from when on each man's is its own (see trimBefore) - what it
	// lays for its own first lines can go back into the break before it (a
	// sub's walk to the table, the men up out of the huddles), what came
	// before then the game so far's.
	ownFrom?: Map<number, number>;
	// A period's first part (see EACH PERIOD BEGINS AFRESH): when the picture
	// comes in on it, `from` its players already sat in their huddles.
	enters?: number;
	// The game so far: where each part went on (`at`), and from when what
	// it brought differs from what was there before it (see Court3D's
	// going on into the next part).
	seams?: { at: number; since: number }[];
	// Where each part put on the end of it took over (see mergeCourt): a
	// moment on from each, the same game whether it was played straight on
	// into it or the part was staged on its own - a clip of it (see
	// evaluate.ts's tookOver).
	took?: number[];
	// A clip's first part's own `from`, once another is put on its end:
	// there is nothing before it.
	fresh?: number;
	// Its shots and where each was let go from (see shotSpots.ts), worked
	// out where it was staged - off the page.
	spots?: ShotSpot[];
	// Each man's real movement (see moves/stage.ts), worked out there too.
	moves?: Moves;
	// A piece but the last, staged off the page: its director as he stands
	// at its end, for whoever stages the next with none of its own (see
	// director.ts's HANDED ON) - taken off it as it comes in. And how its
	// own director came to it, for the log.
	handOn?: HandOn;
	goneOn?: "kept" | "handed" | "tip";
};

// The same game staged, further on - or as far (see stageCourt.ts).
export const goesOn = (a: Staged, b: Staged): boolean =>
	a === b || (a.staging !== undefined && a.staging === b.staging);

// The stretch of the game a picture has (ms): from where it takes over - the
// tip, or the part the page went on to (see stageCourt.ts PACED) - to the
// end of what is in, and on for good once its last part is.
export const stagedSpan = (tl: Staged): { from: number; to: number } => ({
	from: tl.from ?? tl.fresh ?? 0,
	to: tl.upTo === undefined ? Infinity : tl.end,
});

const before = <T>(list: T[] | undefined, at: number): T[] =>
	(list ?? []).filter((x) => (startOf(x) ?? -Infinity) < at);
const from = <T>(list: T[] | undefined, at: number): T[] =>
	(list ?? []).filter((x) => (startOf(x) ?? Infinity) >= at);
const joined = <T>(a: T[] | undefined, b: T[] | undefined, at: number): T[] => [
	...before(a, at),
	...from(b, at),
];
// The ball, from the join on, as the part has it: in the hands it is in
// (or down where it lies) as the part takes over - not still where the game
// so far left it till it next changes hands, when the part is put on the
// end of one from a period or more before it (a recap's plays, see
// stageCourt.ts's stageLines): whose ball it is, how each man turns (see
// evaluate.ts's calm). Where the two have it in the same hands, the game so
// far's goes on as it was.
const joinedBall = (
	a: BallSeg[] | undefined,
	b: BallSeg[] | undefined,
	at: number,
): BallSeg[] => {
	const out = before(a, at);
	const stood = before(b, at).at(-1);
	const was = out.at(-1);
	if (
		(stood?.kind === "hold" &&
			!(was?.kind === "hold" && was.pid === stood.pid)) ||
		(stood?.kind === "rest" &&
			!(
				was?.kind === "rest" &&
				was.at.x === stood.at.x &&
				was.at.y === stood.at.y
			))
	) {
		out.push({ ...stood, t0: at });
	}
	return [...out, ...from(b, at)];
};
// (A stretch either side of the join: cut at it.)
const joinedSpans = (
	a: [number, number][] | undefined,
	b: [number, number][] | undefined,
	at: number,
): [number, number][] => [
	...(a ?? [])
		.filter(([s]) => s < at)
		.map(([s, e]): [number, number] => [s, Math.min(e, at)]),
	...(b ?? [])
		.filter(([, e]) => e > at)
		.map(([s, e]): [number, number] => [Math.max(s, at), e]),
];
// How things stood, on from the join: what stood as the part began, as of
// the join.
const joinedStanding = <T>(
	a: [number, T][] | undefined,
	b: [number, T][] | undefined,
	at: number,
): [number, T][] => {
	const rest = b ?? [];
	const k = firstFrom(rest, at);
	const first = rest[k - 1];
	return [
		...before(a, at),
		...(first ? [[at, first[1]] as [number, T]] : []),
		...rest.slice(k),
	];
};
const firstFrom = (list: [number, unknown][], at: number): number => {
	const k = list.findIndex(([t]) => t >= at);
	return k < 0 ? list.length : k;
};
// WHERE HE WAS TOLD TO LOOK, on from the join. That holds till he next sets
// off (see evaluate.ts's watchYaw), so what stood as the part began goes
// with when it was said: as the part has it, staged on its own, or - his
// last run put together (`ran`) begun later than the part's - as that run
// began, for it to hold still. And told nothing that holds still by the
// part (`setOff`: when he set off last in it), nor is he by the game so
// far: a man sat looking at a huddle as one period ended, stood up at the
// table two periods on, watches the ball.
const joinedLooks = (
	a: Track["looks"],
	b: Track["looks"],
	at: number,
	setOff: number,
	ran: number,
): Track["looks"] => {
	const out = before(a, at);
	const k = firstFrom(b, at);
	const first = b[k - 1];
	const last = out.at(-1)?.[0] ?? -Infinity;
	if (first && first[0] >= setOff) {
		out.push([Math.max(first[0], last, Math.min(ran, at)), first[1]]);
	} else if (out.at(-1)?.[1] && last >= ran) {
		out.push([at, undefined]);
	}
	return [...out, ...b.slice(k)];
};

// The scoreboard (see the director's `board`): as it stood at the join, the
// part's from then on.
type BoardRow = [number, number, number, number, number];
const joinedBoard = (
	a: BoardRow[] | undefined,
	b: BoardRow[] | undefined,
	at: number,
): BoardRow[] => {
	const out = before(a, at);
	const rest = b ?? [];
	const k = rest.findIndex(([t]) => t >= at);
	const first = k < 0 ? rest.at(-1) : k > 0 ? rest[k - 1] : undefined;
	if (first) {
		out.push([at, first[1], first[2], first[3], first[4]]);
	}
	return [...out, ...(k < 0 ? [] : rest.slice(k))];
};

// WHERE A MAN'S RUNS GO OVER FROM THE GAME SO FAR'S TO THE PART'S. At `c`,
// as long as the run of the game so far's he is on before it ends by when,
// and where, the part's next begins. A part that starts as a period does,
// everybody stood in the break, has him so. One cut between two free throws
// (see sameCut) can have him on his way somewhere still, and each part
// lays that walk its own way - the part's director looks on to the lines
// after it, the game so far's only to the last of its own: his on the game
// so far's walk, then on from the part's next run from where the part has
// him, a foot over between two frames. So, where they don't meet there, back
// to the start of the part's own run of those it kept going on into its
// start (see trimBefore) that the game so far's before it does meet: the
// part's walk, the whole of it. Or, where none does, on: the game so far's
// walk, the whole of it, to where the part next has him set off from where
// it left him. (Each lays the stretch before the cut its own way - the part
// gone through it without the floor's plays, see withFloor - but both have
// every man in his spot on the lane before the next shot: see
// setOnTheLane. A man still on his way there at the cut, the part has his
// walk from a spot the game so far never had him in.) Not past the game so
// far's last run: where it has nothing more of him, the part's next run is
// where it is to. And where the two never quite meet - each walk to the
// lane ends a few inches from the other's - on to where the part next has
// him nearest where the game so far left him, its own walk done (a lane man
// on his way back from a low five at the cut went the first leg of the game
// so far's walk, stood, and was over the other four feet in a frame: none
// of the part's runs met it, and the join fell back on the cut itself).
const MEET_FT = 0.05;
const MEET_MS = 1;
// (Where the first k of his runs leave him: none, where he is to begin with.)
const leftX = (tr: Track, k: number): number =>
	k > 0 ? runToX(tr, k - 1) : tr.start.x;
const leftY = (tr: Track, k: number): number =>
	k > 0 ? runToY(tr, k - 1) : tr.start.y;
const runsJoinAt = (a: Track, b: Track, c: number): number => {
	// (Squared: put together on the page, where a browser's own hypot is
	// not every browser's - see sameMath.ts.)
	// (How far apart the two are there, squared - none: the game so far's
	// run he is on there not through by the time the part's next begins.)
	const apart = (x: number): number | undefined => {
		const i = runFrom(a, x) - 1;
		const j = runFrom(b, x);
		if (j >= runCount(b)) {
			return 0;
		}
		if (i >= 0 && runT1(a, i) > runT0(b, j) + MEET_MS) {
			return undefined;
		}
		const dx = leftX(a, i + 1) - runFromX(b, j);
		const dy = leftY(a, i + 1) - runFromY(b, j);
		return dx * dx + dy * dy;
	};
	const meets = (x: number): boolean => {
		const d = apart(x);
		return d !== undefined && d <= MEET_FT * MEET_FT;
	};
	if (meets(c)) {
		return c;
	}
	for (let j = runFrom(b, c) - 1; j >= 0; j--) {
		const x = runT0(b, j);
		if (meets(x)) {
			return x;
		}
	}
	const laid = runCount(a) > 0 ? runT1(a, runCount(a) - 1) : -Infinity;
	let best = c;
	let near = apart(c) ?? Infinity;
	for (let j = runFrom(b, c); j < runCount(b); j++) {
		const x = runT0(b, j);
		if (meets(x)) {
			return x;
		}
		const d = apart(x);
		if (d !== undefined && d < near) {
			best = x;
			near = d;
		}
		if (x >= laid) {
			break;
		}
	}
	return best;
};

// STOOD SOMEWHERE ELSE. The two brought together at `c` (see runsJoinAt), and
// the game so far leaves him stood in one spot where the part has him stood
// in another - the part's walk there laid before it begins, from where the
// game so far never had him: a man not in the game till now, sat down out of
// sight, or a sub the periods left out between the two moved to another
// chair. The part's next run sets off from its own spot, so that is where he
// is: put there, a run that goes nowhere (as stepper.ts's `place`), as soon
// as the game so far's last run is through. (Left where he was till the
// part's next run, a man was still down the tunnel, up to a minute of it, as
// the ball was thrown to him - and all who look at him turned that way.)
//
// Only a step off it, in view of everybody - what the game so far has had
// him go round, the part on its own never did - he steps over there; and the
// part's run he would be on by then, he is on from where he is, there when it
// is. (Put there, or left where he was till his next run set off without him,
// he hopped a foot or two.)
const STEP_OVER_FT = 4;
const STEP_OVER_PACE = 3;
const ON_FROM_PACE = 16;
const GOING_PACE = 1;
// (Squared, and its root: the same in every browser.)
const far = (p: Pt, q: Pt): number => {
	const dx = p.x - q.x;
	const dy = p.y - q.y;
	return Math.sqrt(dx * dx + dy * dy);
};
// (Not sat on the bench: over to another chair, he is put.)
const onFloor = (p: Pt): boolean =>
	p.x >= 0 && p.x <= COURT_W && p.y >= 0 && p.y <= COURT_H;
const shownBy = (tr: Track, t: number): boolean =>
	tr.shown.findLast(([since]) => since <= t)?.[1] ?? false;
const putAt = (a: Track, b: Track, c: number): Move | undefined => {
	const i = runFrom(a, c);
	const j = runFrom(b, c);
	const t0 = i > 0 ? Math.max(c, runT1(a, i - 1)) : c;
	const next = j < runCount(b) ? runT0(b, j) : Infinity;
	const on = j > 0 && runT1(b, j - 1) > t0 + MEET_MS;
	if (next <= t0 + MEET_MS) {
		return undefined;
	}
	const from = { x: leftX(a, i), y: leftY(a, i) };
	const at = { x: leftX(b, j), y: leftY(b, j) };
	const off = far(from, at);
	if (off <= MEET_FT) {
		return undefined;
	}
	const go = { t0, from, to: at, v0: 0, v1: 0 };
	const seen = shownBy(a, t0) && shownBy(b, t0);
	if (seen && on) {
		const run = runMove(b, j - 1);
		const ms = run.t1 - run.t0;
		if (
			far(run.from, run.to) * 1000 > GOING_PACE * ms &&
			off * 1000 <= ON_FROM_PACE * (run.t1 - t0)
		) {
			return { ...go, t1: run.t1, anim: run.anim, v1: run.v1 };
		}
	}
	const over = t0 + (off / STEP_OVER_PACE) * 1000;
	if (
		seen &&
		off <= STEP_OVER_FT &&
		over <= next &&
		onFloor(from) &&
		onFloor(at)
	) {
		return { ...go, t1: over, anim: "walk" };
	}
	return on ? undefined : { ...go, t1: t0 + 1, from: at, anim: "walk" };
};

// A man's runs and the rest: up to `own` (his own in the part from then on:
// see trimBefore - the join at the latest) the game so far's, the part's
// from then on. Said back with it: the first moment that differs from the
// game so far (none: Infinity).
const joinTrack = (
	a: Track | undefined,
	b: Track | undefined,
	own: number,
	at: number,
	// (Changed over there and nowhere else: joined live, or in the break
	// between two periods.)
	live: boolean,
): { tr: Track; since: number } => {
	if (!a || !b) {
		const t = (a ?? b)!;
		return {
			tr: {
				...t,
				moves: [...t.moves],
				acts: [...t.acts],
				arms: [...t.arms],
				...(t.felt ? { felt: [...t.felt] } : {}),
				faces: [...t.faces],
				looks: [...t.looks],
				shown: [...t.shown],
			},
			since: Infinity,
		};
	}
	const c = Math.min(own, at);
	// (His runs from where they meet - see runsJoinAt.)
	const cr = live ? c : runsJoinAt(a, b, c);
	// (His runs packed, as a staged game's are - or as either side has them,
	// laid on the page: see runs.ts's bothPacked.)
	const both = bothPacked(a, b);
	const put = live ? undefined : putAt(a, b, cr);
	const runs = both && joinedRuns(both[0], both[1], cr, put);
	// (When he set off last by the join: in the part, and put together.)
	const bc = runFrom(b, c);
	const ac = runFrom(a, Math.min(c, cr));
	const setOff = bc > 0 ? runT0(b, bc - 1) : -Infinity;
	const ran =
		runFrom(b, cr) < bc
			? setOff
			: (put?.t0 ?? (ac > 0 ? runT0(a, ac - 1) : -Infinity));
	const tr: Track = {
		pid: a.pid,
		team: a.team,
		start: a.start,
		moves: runs
			? []
			: [
					...before(movesOf(a), cr),
					...(put ? [put] : []),
					...from(movesOf(b), cr),
				],
		...(runs ? { runs } : {}),
		acts: joined(a.acts, b.acts, c),
		arms: joined(a.arms, b.arms, c),
		felt: a.felt || b.felt ? joined(a.felt, b.felt, c) : undefined,
		faces: joinedStanding(a.faces, b.faces, c),
		looks: joinedLooks(a.looks, b.looks, c, setOff, ran),
		shown: joinedStanding(a.shown, b.shown, c),
		nudges: undefined,
		sep: undefined,
	};
	// (Eased aside off a man, kept off him: going on from before the join,
	// and for a while - so from the first either side has still going on
	// then, the part's. From the join on he is as the part has him, the
	// part staged on its own (a clip of it - see stageCourt's lines) or on
	// the end of the game so far. Joined live, each ends and begins there:
	// see stepper.ts's meetAtJoins.)
	const aside = live
		? c
		: Math.min(
				c,
				...[a.nudges, b.nudges].flatMap((list) =>
					(list ?? []).filter((n) => n.t1 > c).map((n) => n.t0),
				),
				...[a.sep, b.sep].flatMap((list) =>
					(list ?? [])
						.filter((x) => x.t0 + (x.dx.length - 1) * SEP_MS > c)
						.map((x) => x.t0),
				),
			);
	if (a.nudges || b.nudges) {
		tr.nudges = joined(a.nudges, b.nudges, aside);
	}
	if (a.sep || b.sep) {
		tr.sep = joined(a.sep, b.sep, aside);
	}
	// (Between the two, what is the part's - or was the game so far's, and
	// is not now.)
	let since = Math.min(aside < c ? aside : Infinity, put?.t0 ?? Infinity);
	if (cr < at) {
		// (His runs: begun in order, the first begun from where they meet
		// on.)
		for (const side of [a, b]) {
			const k = runFrom(side, cr);
			if (k < runCount(side) && runT0(side, k) < at) {
				since = Math.min(since, runT0(side, k));
			}
		}
	}
	if (c < at) {
		const lists: (keyof Track)[] = [
			"acts",
			"arms",
			"felt",
			"faces",
			"looks",
			"shown",
			"nudges",
			"sep",
		];
		for (const key of lists) {
			for (const side of [a, b]) {
				for (const x of (side[key] as unknown[] | undefined) ?? []) {
					const t = startOf(x);
					if (t !== undefined && t >= c && t < at) {
						since = Math.min(since, t);
					}
				}
			}
		}
	}
	return { tr, since };
};

// The lines: the game so far's own, then the part's - a line's lead-in
// before the join it is the first of (see A LIVE JOIN) with the rest of it.
// (The line that starts a period is both's: the walk off to the huddles, and
// up out of them again - see EACH PERIOD BEGINS AFRESH.)
const joinedBeats = (a: Beat[], b: Beat[], at: number): Beat[] => {
	const out = before(a, at);
	const last = out.at(-1)?.i ?? -Infinity;
	return [...out, ...b.filter((x) => x.i > last || x.preStart >= at)];
};

// Who checks in in the break before it, the part has (see ownFrom): the game
// so far's, and any of the part's it hasn't.
const joinedCheckIns = (
	a: CheckIn[],
	b: CheckIn[],
	at: number,
): { list: CheckIn[]; since: number } => {
	const had = new Set(a.map((c) => `${c.pid}|${Math.round(c.t0)}`));
	const early = b.filter(
		(c) => c.t0 < at && !had.has(`${c.pid}|${Math.round(c.t0)}`),
	);
	return {
		list: [...before(a, at), ...early, ...from(b, at)],
		since: Math.min(Infinity, ...early.map((c) => c.t0)),
	};
};

// Who sits in which chair: the game so far's to the join, the part's from it
// on - and at it, any man the part has sat somewhere else by then.
const joinedChairs = (
	a: ChairAt[] | undefined,
	b: ChairAt[] | undefined,
	at: number,
): ChairAt[] => {
	const out = before(a, at);
	const stood = (list: ChairAt[]) =>
		new Map(list.map((c): [number, number | undefined] => [c.pid, c.chair]));
	const was = stood(out);
	for (const [pid, chair] of stood(before(b, at))) {
		if (!was.has(pid) || was.get(pid) !== chair) {
			out.push({ pid, t: at, chair });
		}
	}
	return [...out, ...from(b, at)];
};

// (Joined live, this long (ms) before it: a foot already on its way then to
// where the part after has it down - see evaluate.ts's onOver.)
const LIVE_STEP = 600;
export const mergeCourt = (a: Staged, b: Staged): Staged => {
	const at = b.from ?? a.end;
	const tracks = new Map<number, Track>();
	let since = Infinity;
	for (const pid of new Set([...a.tracks.keys(), ...b.tracks.keys()])) {
		const j = joinTrack(
			a.tracks.get(pid),
			b.tracks.get(pid),
			b.ownFrom?.get(pid) ?? at,
			at,
			b.live === true || b.enters !== undefined,
		);
		tracks.set(pid, j.tr);
		since = Math.min(since, j.since);
	}
	const checkIns = joinedCheckIns(a.checkIns ?? [], b.checkIns ?? [], at);
	since = Math.min(
		since,
		checkIns.since,
		b.live ? at - LIVE_STEP : b.enters === undefined ? at : a.end,
	);
	const out: Staged = {
		...a,
		tracks,
		...(a.dribbleLow || b.dribbleLow
			? {
					dribbleLow: new Map([
						...(b.dribbleLow ?? []),
						...(a.dribbleLow ?? []),
					]),
				}
			: {}),
		...(a.passEyes || b.passEyes
			? { passEyes: new Map([...(b.passEyes ?? []), ...(a.passEyes ?? [])]) }
			: {}),
		...(a.gaits || b.gaits
			? { gaits: new Map([...(b.gaits ?? []), ...(a.gaits ?? [])]) }
			: {}),
		// (Each part's own steps, kept - the part's, as they come in after
		// it: see starts.ts.)
		...(a.keptSteps || b.keptSteps
			? { keptSteps: [...(a.keptSteps ?? []), ...(b.keptSteps ?? [])] }
			: {}),
		ball: joinedBall(a.ball, b.ball, at),
		fx: joined(a.fx, b.fx, at),
		beats: joinedBeats(a.beats, b.beats, at),
		poss: joined(a.poss, b.poss, at),
		cuts: joined(a.cuts, b.cuts, at),
		clips: joined(a.clips, b.clips, at),
		jumps: joinedSpans(a.jumps, b.jumps, at),
		shots: joined(a.shots, b.shots, at),
		tension: joinedStanding(a.tension, b.tension, at),
		seats: joinedStanding(a.seats, b.seats, at),
		...(a.feet || b.feet ? { feet: joinedStanding(a.feet, b.feet, at) } : {}),
		...(a.board || b.board ? { board: joinedBoard(a.board, b.board, at) } : {}),
		fast: joinedSpans(a.fast, b.fast, at),
		calm: joinedSpans(a.calm, b.calm, at),
		checkIns: checkIns.list,
		sitDowns: joined(a.sitDowns, b.sitDowns, at),
		...(a.chairs || b.chairs
			? { chairs: joinedChairs(a.chairs, b.chairs, at) }
			: {}),
		huddles: joined(a.huddles, b.huddles, at),
		closeUps: joined(a.closeUps, b.closeUps, at),
		chases: joined(a.chases, b.chases, at),
		hurts: joined(a.hurts, b.hurts, at),
		reviews: joined(a.reviews, b.reviews, at),
		words: joined(a.words, b.words, at),
		screens: joined(a.screens, b.screens, at),
		end: Math.max(at, b.end),
	};
	if (a.liveJoins || b.liveJoins) {
		out.liveJoins = {
			from: a.liveJoins?.from,
			to: b.liveJoins?.to,
			at: [
				...(a.liveJoins?.at ?? []),
				...(b.live ? [at] : []),
				...(b.liveJoins?.at ?? []),
			],
		};
	}
	if (b.enters !== undefined && a.end < b.enters) {
		out.gaps = [...(a.gaps ?? []), [a.end, b.enters]];
	}
	if (b.interview) {
		out.interview = b.interview;
	}
	if (b.title) {
		out.title = b.title;
	}
	if (b.line) {
		out.line = b.line;
	}
	if (out.switchedFrom === undefined && b.switchedFrom !== undefined) {
		out.switchedFrom = b.switchedFrom;
	}
	// (The part's own shots: those whose line is past the game so far's.)
	if (a.spots && b.spots) {
		const upTo = a.upTo ?? Infinity;
		out.spots = [...a.spots, ...b.spots.filter((x) => x.cursor > upTo)];
	} else {
		delete out.spots;
	}
	// (Each man's real movement: the game so far's, then the part's from when
	// his is its own - as his track is joined.)
	const moves = joinedMoves(a.moves, b.moves, (pid) =>
		Math.min(b.ownFrom?.get(pid) ?? at, at),
	);
	if (moves) {
		out.moves = moves;
	} else {
		delete out.moves;
	}
	out.seams = [...(a.seams ?? []), { at, since }];
	out.took = [...(a.took ?? []), at];
	if (a.from !== undefined) {
		out.fresh = a.from;
	}
	delete out.ownFrom;
	if (b.upTo === undefined) {
		delete out.upTo;
	} else {
		out.upTo = b.upTo;
	}
	delete out.from;
	return out;
};
