import type { PlayerState } from "./evaluate.ts";
import type { LeadInBars, LeadInBarStyle } from "../../../../common/types.ts";
import type { Side } from "./geometry.ts";

// THE BROADCAST'S LEAD-IN IN THE ARENA, in place of the matchup board while
// the game is staged (see pregameShow.ts), laid out off real ones (every
// team's own broadcast and the national nights', watched from their first
// second, 2026-12-28): on from the teams' doors opening on it (see
// leadInFront.ts, all that comes before) - from high in a corner, the whole
// building, the matchup bar under it; down on the floor among the warm-ups,
// what there is most to say about the game up over them (see
// common/leadInCards.ts); each side's star warming up, chest up on a long
// lens, off to a side of the picture and three-quarters on, the building
// behind him out of focus, his name under him and what he has done lately;
// each star's own card, his season on it, all over the picture, wiped to and
// from in his team's colors (see LeadInFeature.tsx), the next thing to say
// over the warm-ups between them; then each side's starters. Nobody talking:
// it has no sound of anybody. Then the game - or, still staging, more looks
// round the building, the matchup bar back up over the wide one and the rest
// of the cards over the others, till it is.
// The graphics themselves: LeadIn.tsx; the cameras: leadIn.ts. Its own clock:
// the show's.
//
// What it shows when is here, of a file of its own: the page puts its graphics
// up by it, and has nothing of the men its cameras look at.

export type LeadInKind =
	| "wide"
	| "floor"
	| "corner"
	| "close0"
	| "close1"
	| "feat0"
	| "feat1"
	| "starters0"
	| "starters1";

export type LeadInSeg = { kind: LeadInKind; t0: number; t1: number };

// HOW A BROADCAST PUTS UP ITS STARTERS (see LeadInBars): `joined`, both
// sides' fives on one graphic; `calls`, each man called out in turn, as the
// building's announcer does - his own look on its graphic while he is (see
// LeadInBarPiece's `called`), a side's turn long enough for all five. And
// how many story cards it has to put up (see common/leadInCards.ts).
// `brief`: a long time coming, on a device slow to build the game - straight
// from the building to the stars and the starters. `upYet`: how many of the
// cards were up already before the arena (see leadInFront.ts): not again; nor
// `matchupUp`, the matchup bar, till its looks go round again.
export type LeadInPace = LeadInOrder & {
	joined?: boolean;
	cards?: number;
	upYet?: number;
	matchupUp?: boolean;
};
export type LeadInOrder = { calls?: boolean; brief?: boolean };

// Whether its starters are called out one by one (see leadIn.ts
// LeadInPace): any of its starters' graphics giving the man called a look of
// his own.
export const leadInCalls = (bars: LeadInBars | null | undefined): boolean =>
	!!bars &&
	[bars.starters, bars.startersAway, bars.startersHome, bars.lineups].some(
		(bar) => bar?.pieces.some((p) => p.called !== undefined),
	);

// WHERE A SIDE'S STARTERS' GRAPHIC LEAVES THE PICTURE CLEAR, across it (a
// share of its width): the middle of the widest stretch nothing of the
// graphic stands up in - a card down one side of the picture, the man it
// calls beside it, not behind it. The middle of the picture, for a bar along
// the foot of it, or a graphic over all of it.
const FOOT = 0.32;
const CLEAR_LEAST = 0.4;
const clearOf = (bar: LeadInBarStyle | undefined): number => {
	if (!bar) {
		return 0.5;
	}
	// (Its units across the whole picture, and where the foot of a broadcast's
	// picture begins, down it.)
	const across = bar.width / (bar.span ?? 1);
	const foot = bar.height - FOOT * ((across * 9) / 16);
	const left =
		bar.place === "left"
			? 0
			: bar.place === "right"
				? across - bar.width
				: (across - bar.width) / 2;
	const taken = bar.pieces
		.filter((p) => p.y < foot)
		.map((p) => [left + p.x, left + p.x + p.w] as const)
		.sort((a, b) => a[0] - b[0]);
	let best = [0, 0] as readonly [number, number];
	let from = 0;
	for (const [x0, x1] of [...taken, [across, across] as const]) {
		if (x0 - from > best[1] - best[0]) {
			best = [from, x0];
		}
		from = Math.max(from, x1);
	}
	return best[1] - best[0] >= CLEAR_LEAST * across
		? (best[0] + best[1]) / 2 / across
		: 0.5;
};
export const startersClear = (
	bars: LeadInBars | null | undefined,
): [number, number] => [
	clearOf(bars?.lineups ?? bars?.startersAway ?? bars?.starters),
	clearOf(bars?.lineups ?? bars?.startersHome ?? bars?.starters),
];

// (ms) Each man's call, and its graphic up this long into its side's turn
// before the first and down this long before its end after the last.
export const CALL_MS = 2200;
export const CALL_IN = 500;
export const CALL_OUT = 300;
const CALLS_MS = CALL_IN + 5 * CALL_MS + CALL_OUT;

// (ms)
// (Long enough on a star for his name and all that's under it to be read.)
const CLOSE_MS = 5200;
const coreOf = ({ calls, brief }: LeadInOrder): [LeadInKind, number][] => [
	["wide", 5200],
	...(brief ? [] : ([["floor", 6300]] as [LeadInKind, number][])),
	["close0", CLOSE_MS],
	["close1", CLOSE_MS],
	...(brief
		? []
		: ([
				["feat0", 5400],
				["corner", 6000],
				["feat1", 5400],
			] as [LeadInKind, number][])),
	["starters0", calls ? CALLS_MS : 5600],
	["starters1", calls ? CALLS_MS : 5600],
];
const CORES = [false, true].map((calls) =>
	[false, true].map((brief) => coreOf({ calls, brief })),
);
export const coreFor = ({ calls = false, brief = false }: LeadInOrder = {}) =>
	CORES[Number(calls)]![Number(brief)]!;
const LOOP: [LeadInKind, number][] = [
	["wide", 5500],
	["floor", 5000],
	["close0", CLOSE_MS],
	["corner", 5500],
	["close1", CLOSE_MS],
];
const sum = (parts: readonly (readonly [unknown, number])[]) =>
	parts.reduce((n, [, ms]) => n + ms, 0);
export const coreMs = (order?: LeadInOrder) => sum(coreFor(order));
export const CORE_MS = coreMs();
// When a shot is first cut to (the end of it all, one it hasn't).
export const cutTo = (kind: LeadInKind, order?: LeadInOrder) => {
	const core = coreFor(order);
	const at = core.findIndex(([k]) => k === kind);
	return sum(at < 0 ? core : core.slice(0, at));
};
// When the first of the starters' bars comes on.
export const startersAt = (order?: LeadInOrder) => cutTo("starters0", order);
export const LOOP_MS = sum(LOOP);

// WHO IS IN CLOSE AT t, OR SOON: all their heads' close-up parts wanted on
// the card before they are cut to, and no longer than they are - never all
// of them at once.
const SOON_MS = 4000;
export const closeSoon = (cast: LeadInCast, t: number): number[] => {
	const { order } = cast;
	const near = new Set<LeadInKind>();
	for (let at = t; at <= t + SOON_MS; at += SOON_MS / 4) {
		near.add(segAt(at, order).kind);
	}
	return cast.closeOn.filter(
		(pid, side) =>
			pid !== undefined && near.has(side === 0 ? "close0" : "close1"),
	) as number[];
};

// The shot on at t (its own time).
export const segAt = (t: number, order?: LeadInOrder): LeadInSeg => {
	let t0 = 0;
	const core = coreFor(order);
	const end = sum(core);
	if (t < end) {
		for (const [kind, ms] of core) {
			if (t < t0 + ms) {
				return { kind, t0, t1: t0 + ms };
			}
			t0 += ms;
		}
	}
	const n = Math.floor((Math.max(t, end) - end) / LOOP_MS);
	t0 = end + n * LOOP_MS;
	for (const [kind, ms] of LOOP) {
		if (t < t0 + ms) {
			return { kind, t0, t1: t0 + ms };
		}
		t0 += ms;
	}
	// (Not reached.)
	return { kind: "wide", t0, t1: t0 + LOOP_MS };
};

// When it is over: never, till the game is staged - `readyAt`, the show's
// time when it was - and never before the whole of it has been on.
export const leadInEndsAt = (
	readyAt: number | undefined,
	order?: LeadInOrder,
): number =>
	readyAt === undefined ? Infinity : Math.max(coreMs(order), readyAt);

// What is up over the picture at t: the matchup bar, a side's star's name
// (over the look in close on him), his card, a side's starters. (Each up a
// moment after its shot comes on, and down a moment before it goes - a
// star's card, all of the picture, there from cut to cut: see wipeAt.)
export type LeadInGraphic =
	| "matchup"
	| "key0"
	| "key1"
	| "feat0"
	| "feat1"
	| "starters0"
	| "starters1"
	| LeadInCardUp;
// A story card (see common/leadInCards.ts): which, in the order they go up.
export type LeadInCardUp = `card${number}`;
export const cardUp = (k: number): LeadInCardUp => `card${k}`;
export const cardOf = (g: LeadInGraphic | undefined): number | undefined =>
	g?.startsWith("card") ? Number(g.slice(4)) : undefined;
// (`joined`: both sides' starters on one graphic - see LeadInBars'
// lineups - up from the first side's coming in to the second's going, not
// down and back up between them.)
export const graphicAt = (
	t: number,
	pace: LeadInPace = {},
): LeadInGraphic | undefined => {
	const joined = !!pace.joined;
	const seg = segAt(t, pace);
	const core = coreMs(pace);
	if (
		seg.kind === "wide" &&
		!(pace.matchupUp && t < core) &&
		t >= seg.t0 + 700 &&
		t < seg.t1 - 400
	) {
		return "matchup";
	}
	if (
		(seg.kind === "starters0" || seg.kind === "starters1") &&
		(t >= seg.t0 + CALL_IN || (joined && seg.kind === "starters1")) &&
		(t < seg.t1 - CALL_OUT || (joined && seg.kind === "starters0"))
	) {
		return seg.kind;
	}
	if (
		t < core &&
		(seg.kind === "close0" || seg.kind === "close1") &&
		t >= seg.t0 + 700 &&
		t < seg.t1 - 300
	) {
		return seg.kind === "close0" ? "key0" : "key1";
	}
	if (seg.kind === "feat0" || seg.kind === "feat1") {
		return seg.kind;
	}
	// The story cards, the one with most to say first, on from those up
	// already: one over each look down on the floor and from the corner, each
	// of them once - and the game still staging after them all, round and round.
	const cards = pace.cards ?? 0;
	if (
		cards > 0 &&
		(seg.kind === "corner" || seg.kind === "floor") &&
		t >= seg.t0 + 700 &&
		t < seg.t1 - 400
	) {
		const here = (pace.upYet ?? 0) + (seg.kind === "corner" ? 1 : 0);
		if (t < core) {
			return here < cards ? cardUp(here) : undefined;
		}
		const n = Math.floor((seg.t0 - core) / LOOP_MS) + (pace.brief ? 0 : 1);
		return cardUp((here + 2 * n) % cards);
	}
	return undefined;
};

// WIPED TO AND FROM A STAR'S CARD: his team's colors across the picture, all
// of it covered at the cut under them. The one on at t - its side, and the
// cut it is over (which is it, too).
export const WIPE_MS = 1100;
export type LeadInWipe = { side: Side; at: number };
const isFeat = (kind: LeadInKind) => kind === "feat0" || kind === "feat1";
export const wipeAt = (
	t: number,
	order?: LeadInOrder,
): LeadInWipe | undefined => {
	const next = segAt(t + WIPE_MS / 2, order);
	if (next.t0 === 0 || t >= next.t0 + WIPE_MS / 2) {
		return undefined;
	}
	const was = segAt(next.t0 - 1, order);
	const feat = isFeat(next.kind) ? next : isFeat(was.kind) ? was : undefined;
	return feat
		? { side: feat.kind === "feat0" ? 0 : 1, at: next.t0 }
		: undefined;
};

// Whether a star's card is coming up, from the looks in close on them on.
export const featSoon = (t: number, order?: LeadInOrder): boolean =>
	t >= cutTo("close0", order) && t < cutTo("feat1", order);

// Who is being called out at t (see LeadInPace's `calls`): his side and
// where he is in its five - from his side's turn's start, each in turn, the
// last of them till its end.
export type LeadInCall = { side: Side; slot: number };
export const callIn = (side: Side, at: number, ms: number): LeadInCall => {
	const each = (ms - CALL_IN - CALL_OUT) / 5;
	return {
		side,
		slot: Math.min(4, Math.max(0, Math.floor((at - CALL_IN) / each))),
	};
};
export const calledAt = (
	t: number,
	pace: LeadInPace = {},
): LeadInCall | undefined => {
	if (!pace.calls) {
		return undefined;
	}
	const seg = segAt(t, pace);
	return seg.kind === "starters0" || seg.kind === "starters1"
		? callIn(seg.kind === "starters0" ? 0 : 1, t - seg.t0, seg.t1 - seg.t0)
		: undefined;
};

// Who the lead-in is on: each side's key man, in close (see
// pregameShow.ts).
export type LeadInCast = {
	closeOn: [number | undefined, number | undefined];
	// Its running order (see LeadInPace): its starters called out one by one,
	// their turns as long as that takes; a brief one.
	order?: LeadInOrder;
	// Each side's starters, as they are called - and where across the picture
	// their graphic leaves it clear (see startersClear).
	starters?: [readonly number[], readonly number[]];
	clear?: [number, number];
	// How high a man's face is, as he is (feet): his own height's.
	faceZ?: (st: PlayerState) => number;
};
