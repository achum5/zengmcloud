import { attackDir, COURT_W, type Side } from "./geometry.ts";
import { hash01 } from "./stepper.ts";

// WHAT THE OFFICIALS GO AND LOOK AT AGAIN, and when they stop for a word with
// somebody. The sim has decided every call before any of this: a review is
// only ever of something that could have gone to the monitor, and comes back
// with what the sim has. Which ones do is by the rules of the season, the
// clock and the score - about as many a game as the NBA has - and a draw of
// the line's own, the same on every device.

export type ReviewKind =
	// Out of bounds in the last two minutes of a close one, their own idea; or
	// any time, a coach's challenge.
	| "out"
	| "challenge"
	// A hard foul: more than a common one?
	| "flagrant"
	// A shot at the end of a period: gone in time? - and one from near the
	// line: a two or a three? Looked at over the break, nobody waiting on it.
	| "horn"
	| "three";
export type Review = {
	kind: ReviewKind;
	// The whistle; at the monitor over [t0, t1]; and what they came to, told
	// from t1 (the signal for it at `told`) till `over`.
	call: number;
	t0: number;
	t1: number;
	told: number;
	over: number;
	// Whose way it goes - and whose it was called to begin with; and whose
	// coach asked.
	team?: Side;
	first?: Side;
	by?: Side;
};
// Over a break: no picture of its own, the game no longer for it.
export const inBreak = (r: Pick<Review, "kind">) =>
	r.kind === "horn" || r.kind === "three";

// A WORD: a man called for one who has something to say about it, his coach
// come up to the line for it too, and the official telling them what he saw:
// where, and over [t0, t1].
export type Word = {
	t0: number;
	t1: number;
	pid: number;
	team: Side;
	at: { x: number; y: number };
	// (The whistle it is about.)
	call: number;
};

// What each is allowed from: the season (its ending year) the rule came in.
// (No season said: today's.)
const SINCE = {
	pro: { horn: 2003, flagrant: 2008, three: 2009, out: 2014, challenge: 2020 },
	college: {
		horn: 2003,
		flagrant: 2010,
		three: 2003,
		out: 2014,
		challenge: 2026,
	},
} as const;
// How often one that could be is.
const SHARE = {
	out: 0.55,
	challenge: 0.022,
	flagrant: 0.16,
	three: 0.1,
	horn: 1,
} as const;
// (How many of those their own idea come back the other way; and the most a
// side can be up by for it to be worth anybody's while.)
const OTHER_WAY = 0.24;
const CLOSE_LATE = 9;
const CLOSE_ANY = 18;
const LATE = 120;
const LAST = 0.6;

export type Asked = {
	season: number | undefined;
	college: boolean;
	gid: number | undefined;
	// The line; the period it is in, of how many; the clock and how far apart
	// the two sides are.
	line: number;
	period: number;
	periods: number;
	overtime: boolean;
	clock: number | undefined;
	margin: number;
};
const allowed = (g: Asked, kind: ReviewKind) =>
	g.season === undefined ||
	g.season >= SINCE[g.college ? "college" : "pro"][kind];
const drawn = (g: Asked, salt: number) =>
	hash01((g.gid ?? 0) * 31 + g.line * 7919, salt);

// Out of bounds, `team`'s ball: whether it is looked at, why, and whose it
// was called at first.
export const outReview = (
	g: Asked,
	team: Side,
): Pick<Review, "kind" | "first" | "by"> | undefined => {
	const other: Side = team === 0 ? 1 : 0;
	const { clock } = g;
	if (clock === undefined) {
		return undefined;
	}
	const late = (g.overtime || g.period >= g.periods) && clock <= LATE;
	if (late) {
		return allowed(g, "out") &&
			g.margin <= CLOSE_LATE &&
			drawn(g, 71) < SHARE.out
			? { kind: "out", first: drawn(g, 73) < OTHER_WAY ? other : team }
			: undefined;
	}
	return allowed(g, "challenge") &&
		g.margin <= CLOSE_ANY &&
		clock > 5 &&
		drawn(g, 79) < SHARE.challenge
		? { kind: "challenge", first: other, by: team }
		: undefined;
};
// A man put on the floor going up.
export const flagrantReview = (g: Asked): boolean =>
	allowed(g, "flagrant") && drawn(g, 83) < SHARE.flagrant;
// A period over, its last shot in with `left` on the clock.
export const hornReview = (g: Asked, left: number | undefined): boolean =>
	allowed(g, "horn") && left !== undefined && left <= LAST;
// A timeout, a three just before it.
export const threeReview = (g: Asked): boolean =>
	allowed(g, "three") && drawn(g, 89) < SHARE.three;

// A WORD, after a foul: seldom with it out of reach. (`tell`: how much a man
// has to say - see outburst.ts.)
const WORD = 0.13;
export const hasWord = (g: Asked, pid: number): boolean =>
	g.margin <= CLOSE_ANY + 6 &&
	hash01(pid * 13 + (g.gid ?? 0), g.line * 31 + 5) < WORD;

const spanAt = <T extends { t0: number }>(
	list: readonly T[] | undefined,
	from: (x: T) => number,
	to: (x: T) => number,
	t: number,
): T | undefined => {
	if (list) {
		for (let i = list.length - 1; i >= 0; i--) {
			const x = list[i]!;
			if (t >= from(x)) {
				return t < to(x) ? x : undefined;
			}
		}
	}
	return undefined;
};
// So long after the whistle they are off to look at it (ms).
export const OFF_TO = 1900;
// (And, done asking for it - the coach, or the one of them who wants to look
// again himself, a finger round in the air -, off to it: from then the
// picture hurries on.)
const ASKS_MS = { challenge: 1900, other: 1300 } as const;
export const asksUntil = (r: Pick<Review, "kind" | "call">): number =>
	r.call +
	OFF_TO +
	(r.kind === "challenge" ? ASKS_MS.challenge : ASKS_MS.other);
// The one on at t: from when they are off to it till it is over.
export const reviewAt = (
	tl: { reviews?: readonly Review[] },
	t: number,
): Review | undefined =>
	spanAt(
		tl.reviews,
		(r) => (inBreak(r) ? r.t0 : r.call + OFF_TO),
		(r) => r.over,
		t,
	);
// (His side of it first, so long of it, the official hearing him out - ms.)
export const WORD_HIS = 1500;
// The whistle of the one whose ruling is told at t, if one is.
export const whistledAt = (
	reviews: readonly Review[] | undefined,
	t: number,
): number | undefined =>
	reviews?.find((r) => !inBreak(r) && t > r.call && Math.abs(r.told - t) < 1)
		?.call;
// What the score bug says of it: that it is being looked at - whose
// challenge, if it is one - and, as they tell everybody, how it came out.
// (`team`'s name first, if it is anybody's.)
const SAID_AFTER = 350;
const SAID_FOR = 2600;
export const reviewSays = (
	tl: { reviews?: readonly Review[] },
	t: number,
): { team?: Side; says: string } | undefined => {
	const r = spanAt(
		tl.reviews,
		(x) => (x.kind === "challenge" ? x.call + OFF_TO : asksUntil(x)),
		(x) => x.told + SAID_AFTER + SAID_FOR,
		t,
	);
	if (!r || inBreak(r)) {
		return undefined;
	}
	const known = t >= r.told + SAID_AFTER;
	if (r.kind === "challenge") {
		return {
			team: r.by,
			says: !known
				? "challenge"
				: r.team === r.by
					? "challenge successful"
					: "challenge unsuccessful",
		};
	}
	return {
		says: !known
			? "under review"
			: r.kind === "flagrant"
				? "common foul"
				: r.first !== undefined && r.first !== r.team
					? "call overturned"
					: "call stands",
	};
};
// (A man over to have a word sets off before it: from so long, ms.)
export const WORD_LEAD = 2500;
export const wordAt = (
	tl: { words?: readonly Word[] },
	t: number,
	lead = 0,
): Word | undefined =>
	spanAt(
		tl.words,
		(w) => w.t0 - lead,
		(w) => w.t1,
		t,
	);

// A QUIET WORD: while the other end shoots its free throws, the coach whose
// bench is by the official on the table's side comes up to the line beside him
// - the two of them turned to the floor, as they are on film, and talking.
export type Aside = { t0: number; t1: number; team: Side; at: Spot };
type Spot = { x: number; y: number };
const ASIDE = 0.4;
const ASIDE_AFTER = 900;
const ASIDE_LEAST = 3200;
// (Done with it so long before the last of them goes up; and how far from
// the end line it is, how far apart they stand, feet.)
const ASIDE_SPARE = 2200;
const ASIDE_DEEP = 26;
export const ASIDE_COACH = { x: 2.6, y: -2.6 } as const;
const asides = new WeakMap<object, Aside[]>();
export const asidesOf = (tl: {
	beats: readonly {
		type: string;
		preStart: number;
		actionStart: number;
	}[];
	poss: readonly (readonly [number, Side])[];
	words?: readonly Word[];
}): Aside[] => {
	let list = asides.get(tl);
	if (!list) {
		list = [];
		const isFt = (i: number) => /^(ft|missFt)$/.test(tl.beats[i]?.type ?? "");
		for (let i = 0; i < tl.beats.length; i++) {
			if (!isFt(i) || isFt(i - 1)) {
				continue;
			}
			let last = i;
			while (isFt(last + 1)) {
				last++;
			}
			const first = tl.beats[i]!;
			const t0 = first.preStart + ASIDE_AFTER;
			const t1 = tl.beats[last]!.actionStart - ASIDE_SPARE;
			if (
				t1 - t0 < ASIDE_LEAST ||
				tl.words?.some((w) => w.t0 < t1 && w.t1 > first.preStart) ||
				hash01(Math.round(first.preStart / 100), 83) > ASIDE
			) {
				continue;
			}
			const shoots = tl.poss.findLast((p) => p[0] <= first.actionStart)?.[1];
			if (shoots === undefined) {
				continue;
			}
			const right = attackDir(shoots) > 0;
			list.push({
				t0,
				t1,
				team: right ? 1 : 0,
				at: { x: right ? COURT_W - ASIDE_DEEP : ASIDE_DEEP, y: 1.4 },
			});
		}
		asides.set(tl, list);
	}
	return list;
};

// ---- where ---------------------------------------------------------------------

// The monitor, in the middle of the scorer's table, its screen to the floor
// (see extras.py's REVIEW_SEAT); the two of them at it, their hands on the
// table; and where the one who tells everybody stands for
// it, out in front of the table, turned to the cameras.
export const MONITOR = { x: 46.9, y: -5.5 } as const;
export const AT_MONITOR = [
	{ x: 45.5, y: -3.3 },
	{ x: 48.9, y: -3.2 },
] as const;
export const TELLS = { x: 41.2, y: 3.4 } as const;
export const TELLS_TO = { x: 43.3, y: 26 } as const;
// (And the other one, behind him by the table.)
export const LISTENS = { x: 38, y: 1.1 } as const;
