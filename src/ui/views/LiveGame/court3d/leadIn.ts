import type { LeadInBars, LeadInBarStyle } from "../../../../common/types.ts";
import type { Rig, Shot } from "./camera.ts";
import { evalPlayer } from "./evaluate.ts";
import { COURT_H, COURT_W, rimX, type Pt3, type Side } from "./geometry.ts";
import type { Warmup } from "./pregame.ts";
import {
	type Take,
	type TakeAsk,
	takeAhead,
	takeOf,
	type View,
	type Way,
} from "./leadInTakes.ts";
import type { Moment } from "./scene.ts";

// THE BROADCAST'S LEAD-IN, in place of the matchup board while the game is
// staged (see pregameShow.ts), laid out off a real network's lead-in to a
// college game (Alex's clips, 2026-12-06) - a pro game's too: the network's
// open over black, the two teams' logos up; then from high in a corner, the
// whole building, the matchup bar coming up under it; down on the floor
// among the warm-ups, panning along them up to the stands; each side's key
// man warming up, waist up on a long lens, the building behind him out of
// focus, his line under him - and between the two, the fans behind a
// basket, from up over the photographers; then each side's starters across
// the bottom of the picture, from up behind its bench. Then the game - or, still staging, more looks round
// the building, the matchup bar back up over the wide one, till it is.
// The graphics themselves: LeadIn.tsx. Its own clock: the show's.

export type LeadInKind =
	| "open"
	| "wide"
	| "floor"
	| "corner"
	| "close0"
	| "close1"
	| "starters0"
	| "starters1";

export type LeadInSeg = { kind: LeadInKind; t0: number; t1: number };

// HOW A BROADCAST PUTS UP ITS STARTERS (see LeadInBars): `joined`, both
// sides' fives on one graphic; `calls`, each man called out in turn, as the
// building's announcer does - his own look on its graphic while he is (see
// LeadInBarPiece's `called`), a side's turn long enough for all five. And
// how many story cards it has to put up (see common/leadInCards.ts).
export type LeadInPace = { joined?: boolean; calls?: boolean; cards?: number };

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
const CALL_IN = 500;
const CALL_OUT = 300;
const CALLS_MS = CALL_IN + 5 * CALL_MS + CALL_OUT;

// (ms)
const coreOf = (calls: boolean): [LeadInKind, number][] => [
	["open", 5600],
	["wide", 4800],
	["floor", 5000],
	["close0", 4200],
	// (Long enough to read the first story card over.)
	["corner", 6500],
	["close1", 4200],
	["starters0", calls ? CALLS_MS : 5600],
	["starters1", calls ? CALLS_MS : 5600],
];
const CORE = coreOf(false);
const CORE_CALLS = coreOf(true);
const coreFor = (calls = false) => (calls ? CORE_CALLS : CORE);
const LOOP: [LeadInKind, number][] = [
	["wide", 5500],
	["floor", 5000],
	["close0", 4200],
	["corner", 4000],
	["close1", 4200],
];
// The open held this far in (its logos up) while the picture is still
// coming up out of black (see pregameShow.ts leadInTime).
export const OPEN_HOLD = 3400;
const sum = (parts: readonly (readonly [unknown, number])[]) =>
	parts.reduce((n, [, ms]) => n + ms, 0);
export const coreMs = (calls = false) => sum(coreFor(calls));
export const CORE_MS = coreMs();
// When the first of the starters' bars comes on.
export const STARTERS_AT = sum(
	CORE.slice(
		0,
		CORE.findIndex(([kind]) => kind === "starters0"),
	),
);
export const LOOP_MS = sum(LOOP);

// The shot on at t (its own time).
export const segAt = (t: number, calls = false): LeadInSeg => {
	let t0 = 0;
	const core = coreFor(calls);
	const end = coreMs(calls);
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
// time when it was - and never before the whole of it has been on. (Its
// graphics already up while the game was built - see BuildShow.tsx,
// `seen`: from the look over the building, the matchup bar up over it,
// begun at seenFrom, and over after that one look.)
export const seenFrom = (calls = false) => coreMs(calls);
export const SEEN_FROM = seenFrom();
export const leadInEndsAt = (
	readyAt: number | undefined,
	seen = false,
	calls = false,
): number =>
	readyAt === undefined
		? Infinity
		: Math.max(seen ? seenFrom(calls) + LOOP[0]![1] : coreMs(calls), readyAt);

// What is up over the picture at t: the open, the matchup bar, a side's key
// man's line (over the look in close on him), a side's starters. (Each up a
// moment after its shot comes on, and down a moment before it goes.)
export type LeadInGraphic =
	| "open"
	| "matchup"
	| "key0"
	| "key1"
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
const MATCHUP_FROM = CORE[0]![1] + 700;
const MATCHUP_TO = sum(CORE.slice(0, 3)) - 400;
export const graphicAt = (
	t: number,
	pace: LeadInPace = {},
): LeadInGraphic | undefined => {
	const joined = !!pace.joined;
	const seg = segAt(t, pace.calls);
	const core = coreMs(pace.calls);
	if (seg.kind === "open") {
		return "open";
	}
	if (t < core) {
		if (t >= MATCHUP_FROM && t < MATCHUP_TO) {
			return "matchup";
		}
	} else if (seg.kind === "wide" && t >= seg.t0 + 700 && t < seg.t1 - 400) {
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
	// The story cards: the first over the look from the corner, then - the
	// game still staging - one over each look down on the floor and from the
	// corner, each in turn.
	const cards = pace.cards ?? 0;
	if (
		cards > 0 &&
		(seg.kind === "corner" || (t >= core && seg.kind === "floor")) &&
		t >= seg.t0 + 700 &&
		t < seg.t1 - 400
	) {
		if (t < core) {
			return cardUp(0);
		}
		const n = Math.floor((seg.t0 - core) / LOOP_MS);
		return cardUp((1 + 2 * n + (seg.kind === "corner" ? 1 : 0)) % cards);
	}
	return undefined;
};

// Who is being called out at t (see LeadInPace's `calls`): his side and
// where he is in its five - from his side's turn's start, each in turn, the
// last of them till its end.
export type LeadInCall = { side: Side; slot: number };
const callIn = (side: Side, at: number, ms: number): LeadInCall => {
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
	const seg = segAt(t, true);
	return seg.kind === "starters0" || seg.kind === "starters1"
		? callIn(seg.kind === "starters0" ? 0 : 1, t - seg.t0, seg.t1 - seg.t0)
		: undefined;
};

// THE SAME GRAPHICS WITH NO PICTURE UNDER THEM, while a phone builds the
// game before its 3D comes up (see BuildShow.tsx): the open, then each of
// them up in turn, round and round till the game is built - the matchup,
// each side's key man's line, each side's starters (`has`: whether there
// is one to put up - a side with no key man going in skipped).
// ("card": the next story card - see common/leadInCards.ts - in turn, one
// round after another.)
type WaitTurn = LeadInGraphic | "card";
const CARD_MS = 8500;
const waitOf = (calls: boolean): [WaitTurn, number][] => [
	["matchup", 9000],
	["card", CARD_MS],
	["key0", 6000],
	["key1", 6000],
	["card", CARD_MS],
	["starters0", calls ? CALLS_MS : 6500],
	["starters1", calls ? CALLS_MS : 6500],
	["card", CARD_MS],
];
const WAIT = waitOf(false);
const WAIT_CALLS = waitOf(true);
// (Each up this long after its turn begins, and down this long before it
// ends.)
const WAIT_IN = 450;
const WAIT_OUT = 350;
export const OPEN_MS = CORE[0]![1];
// Whose turn it is at t, how far into it, and how long it is.
const waitTurnAt = (
	t: number,
	has: (g: LeadInGraphic) => boolean,
	calls: boolean,
	cards: number,
):
	| {
			g: LeadInGraphic;
			at: number;
			ms: number;
			last?: WaitTurn;
			next?: WaitTurn;
	  }
	| undefined => {
	// (No more card turns than cards: none shown twice in a round.)
	let slots = 0;
	const turns = (calls ? WAIT_CALLS : WAIT).filter(([g]) =>
		g === "card" ? slots++ < cards : has(g),
	);
	const round = sum(turns);
	if (round <= 0 || t < OPEN_MS) {
		return undefined;
	}
	const n = Math.floor((t - OPEN_MS) / round);
	const perRound = turns.filter(([g]) => g === "card").length;
	let at = (t - OPEN_MS) % round;
	let k = 0;
	for (const [i, [g, ms]] of turns.entries()) {
		if (at < ms) {
			return {
				g: g === "card" ? cardUp((n * perRound + k) % cards) : g,
				at,
				ms,
				last: turns[i - 1]?.[0],
				next: turns[i + 1]?.[0],
			};
		}
		if (g === "card") {
			k += 1;
		}
		at -= ms;
	}
	return undefined;
};
export const waitGraphicAt = (
	t: number,
	has: (g: LeadInGraphic) => boolean,
	pace: LeadInPace = {},
): LeadInGraphic | undefined => {
	if (t < OPEN_MS) {
		return "open";
	}
	const turn = waitTurnAt(t, has, !!pace.calls, pace.cards ?? 0);
	if (!turn) {
		return undefined;
	}
	const { g, at, ms } = turn;
	const joined = !!pace.joined;
	const fromLast = joined && g === "starters1" && turn.last === "starters0";
	const toNext = joined && g === "starters0" && turn.next === "starters1";
	// (A side's starters called out in turn: up and down as over the 3D.)
	const inMs = pace.calls && g.startsWith("starters") ? CALL_IN : WAIT_IN;
	const outMs = pace.calls && g.startsWith("starters") ? CALL_OUT : WAIT_OUT;
	return (at >= inMs || fromLast) && (at < ms - outMs || toNext)
		? g
		: undefined;
};
export const waitCalledAt = (
	t: number,
	has: (g: LeadInGraphic) => boolean,
	pace: LeadInPace = {},
): LeadInCall | undefined => {
	if (!pace.calls) {
		return undefined;
	}
	const turn = waitTurnAt(t, has, true, pace.cards ?? 0);
	return turn && (turn.g === "starters0" || turn.g === "starters1")
		? callIn(turn.g === "starters0" ? 0 : 1, turn.at, turn.ms)
		: undefined;
};

// THE CAMERAS. Each of the shots of the warm-ups a take picked from all of
// them - the moment and the camera's place that look best (see
// leadInTakes.ts) - and every one framed for what goes up over it: whoever
// it is on in the clear part of the picture, over the broadcast's bar or
// card along the foot of it, not behind it.
const ease = (u: number) => {
	const c = Math.min(1, Math.max(0, u));
	return c * c * (3 - 2 * c);
};
const lerp = (a: number, b: number, u: number) => a + (b - a) * u;
const MID = COURT_W / 2;

// `focus`: in close on him on a long lens - everything else out of focus
// (see Court3D.tsx: on the graphics card, the picture drawn without him,
// small and soft, and him over it).
export type LeadInAim = {
	shot: Shot;
	rig: Rig;
	close?: boolean;
	focus?: number;
};
// (`sit`: how far down the picture what it looks at is - see camera.ts
// Shot.)
const from = (view: View, sit: number, focus?: number): LeadInAim => ({
	shot: {
		x: view.look.x,
		y: view.look.y,
		z: view.look.z,
		width: view.width,
		sit,
	},
	rig: { back: 0, high: 0, slide: 0, upright: false, at: view.at },
	...(focus !== undefined ? { close: true, focus } : {}),
});

// A camera on a man's shoulder or a steadicam: never quite still - a slow
// drift, a little breathing in it (feet, at most about `amp` each way). The
// same at the same t on every device.
const handheld = (t: number, amp: number, k: number): Pt3 => {
	const s = t / 1000;
	const w = (f: number, ph: number) => Math.sin(s * f * 2 * Math.PI + ph + k);
	return {
		x: amp * (0.6 * w(0.23, 0.4) + 0.4 * w(0.61, 2.1)),
		y: amp * (0.6 * w(0.19, 1.3) + 0.4 * w(0.53, 4.2)),
		z: amp * 0.7 * (0.6 * w(0.29, 3.1) + 0.4 * w(0.71, 0.7)),
	};
};
const plus = (a: Pt3, b: Pt3): Pt3 => ({
	x: a.x + b.x,
	y: a.y + b.y,
	z: a.z + b.z,
});

// Where a man is, steadied: the camera following him a beat behind, as one
// on a long lens does, not jerked about with each step.
const steadied = (warm: Warmup, pid: number, t: number): Pt3 | undefined => {
	const part = warm.parts.find((p) => p.tracks.has(pid));
	if (!part) {
		return undefined;
	}
	const at = { x: 0, y: 0, z: 0 };
	const BACK = 6;
	for (let k = 0; k < BACK; k++) {
		const st = evalPlayer(part, pid, Math.max(0, t - k * 120));
		at.x += st.x / BACK;
		at.y += st.y / BACK;
		at.z += st.z / BACK;
	}
	return at;
};

// Who the lead-in is on: each side's key man, in close (see
// pregameShow.ts).
export type LeadInCast = {
	closeOn: [number | undefined, number | undefined];
	// Its starters called out one by one (see LeadInPace): their turns as
	// long as that takes.
	calls?: boolean;
	// Each side's starters, as they are called - and where across the picture
	// their graphic leaves it clear (see startersClear).
	starters?: [readonly number[], readonly number[]];
	clear?: [number, number];
	// How high a man's face is, stood (feet): his own height's.
	faceZ?: (pid: number) => number;
};
// (A typical man's.)
const FACE_Z = 5.9;

// THE WAYS EACH SHOT CAN GO (see leadInTakes.ts Way) - whichever of them
// has the most to see, at whichever moment.

// Down on the floor behind the home side's baseline, just in from the
// photographers, a steadicam at a man's waist drifting along it: out at its
// men shooting at that basket, their faces to it, the whole building going
// up behind them.
const floorWays = (): Way[] => {
	const end = rimX(1);
	const dir = end > MID ? 1 : -1;
	const base = dir > 0 ? COURT_W : 0;
	const ways: Way[] = [];
	for (const side of [1, -1]) {
		for (const off of [11, 15, 19]) {
			for (const drift of [3, -3]) {
				for (const over of [2, 8]) {
					ways.push((u) => ({
						at: {
							x: base - dir * 0.8,
							y: COURT_H / 2 + side * (off + drift * (u - 0.5)),
							z: 3.6,
						},
						look: {
							x: base - dir * 21,
							y: COURT_H / 2 + side * (off - over - 3),
							z: 4.4,
						},
						width: 27,
					}));
				}
			}
		}
	}
	return ways;
};

// Up on a riser in a corner by the road side's basket, over the
// photographers, on a long lens across its men shooting at it - the rim, the
// glass, the stands behind.
const cornerWays = (): Way[] => {
	const end = rimX(0);
	const dir = end > MID ? 1 : -1;
	return [
		[2.5, COURT_H + 4],
		[2.5, -4],
		[2.5, COURT_H + 9],
		[2.5, -9],
		[-4, COURT_H + 5],
		[-4, -5],
	].map(([x, y]) => {
		const sy = y! > COURT_H / 2 ? 1 : -1;
		return (u) => ({
			at: { x: end + dir * x!, y: y!, z: 13 },
			look: {
				x: end - dir * lerp(5, 8, u),
				y: COURT_H / 2 - sy * lerp(-1, 3, u),
				z: 5,
			},
			width: 36,
		});
	});
};

// In close on a man, on a long lens on the floor off his front, held there,
// panning with him and easing in: waist up, the building behind him soft.
// (`over`: where across the picture he stands, a share of it - off the
// middle, beside a graphic. `widths`: how much of him, in and out.)
const closeWays =
	(over = 0.5, widths: readonly [number, number] = [9.2, 8.2]) =>
	(c: { x: number; y: number }, facing: number): Way[] => {
		const ways: Way[] = [];
		for (const off of [22, 27]) {
			for (const deg of [-18, 18, -30, 30, -8, 8, -44, 44]) {
				const a = facing + (deg * Math.PI) / 180;
				const at = {
					x: c.x + Math.cos(a) * off,
					y: c.y + Math.sin(a) * off,
					z: 4.2,
				};
				// (On the floor or just off it: not in among the photographers,
				// nor up in the seats.)
				if (at.x > -1 && at.x < COURT_W + 1 && at.y > 0 && at.y < COURT_H + 2) {
					ways.push((u, on) => {
						const width = lerp(widths[0], widths[1], u);
						// (Aimed off him to the side, square across the picture:
						// the lens's right is its way out turned a quarter round.)
						const d = Math.hypot(on.x - at.x, on.y - at.y) || 1;
						const aside = (0.5 - over) * width;
						return {
							at,
							look: {
								x: on.x - ((on.y - at.y) / d) * aside,
								y: on.y + ((on.x - at.x) / d) * aside,
								z: 0,
							},
							width,
						};
					});
				}
			}
		}
		return ways;
	};

// A side's starters, a few of them at a time as they shoot: a long lens low
// behind the basket they are shooting at, off to a side of it, or from the
// corner of the floor by it - their faces to it - sliding along past them.
const STARTERS_W = 20;
const startersWays = (side: Side): Way[] => {
	const end = rimX(side);
	const dir = end > MID ? 1 : -1;
	const base = dir > 0 ? COURT_W : 0;
	const ways: Way[] = [];
	for (const s of [1, -1]) {
		for (const [back, off] of [
			[3, 13],
			[3, 20],
			[-3, 26.5],
		] as const) {
			for (const [depth, over] of [
				[17, 14],
				[22, 7],
				[24, 1],
				[15, 19],
			] as const) {
				for (const drift of [2.5, -2.5]) {
					ways.push((u) => ({
						at: {
							x: base + dir * back,
							y: COURT_H / 2 + s * (off + drift * (u - 0.5)),
							z: 6,
						},
						look: {
							x: base - dir * depth,
							y: COURT_H / 2 + s * (over - drift * 0.6 * (u - 0.5)),
							z: 4.6,
						},
						width: STARTERS_W,
					}));
				}
			}
		}
	}
	return ways;
};

const FLOOR_WAYS = floorWays();
const CORNER_WAYS = cornerWays();
const STARTERS_WAYS = [startersWays(0), startersWays(1)] as const;
const KEY_WAYS = closeWays();
// (A man called: in a little less close, his name up only so long.)
const CALLED_WIDTHS = [9.6, 9] as const;

// THE SHOT THAT IS ON AT t: the segment's own - or, its starters called out
// one by one, each man's while he is: cut to as his name comes up, in close
// on him.
type LeadInShot = LeadInSeg & {
	side: Side;
	// The man it is in close on, if one - and which of his five, called.
	on?: number;
	slot?: number;
};
const outIn = (warm: Warmup, pid: number | undefined): pid is number =>
	pid !== undefined && warm.tl.tracks.has(pid);
const shotAt = (warm: Warmup, cast: LeadInCast, t: number): LeadInShot => {
	const seg = segAt(t, cast.calls);
	const { kind, t0, t1 } = seg;
	const side: Side = kind === "close1" || kind === "starters1" ? 1 : 0;
	if (kind === "close0" || kind === "close1") {
		const on = cast.closeOn[side];
		return outIn(warm, on) ? { ...seg, side, on } : { ...seg, side };
	}
	if (cast.calls && (kind === "starters0" || kind === "starters1")) {
		const { slot } = callIn(side, t - t0, t1 - t0);
		const on = cast.starters?.[side][slot];
		if (outIn(warm, on)) {
			const each = (t1 - t0 - CALL_IN - CALL_OUT) / 5;
			return {
				kind,
				side,
				on,
				slot,
				t0: slot === 0 ? t0 : t0 + CALL_IN + slot * each,
				t1: slot === 4 ? t1 : t0 + CALL_IN + (slot + 1) * each,
			};
		}
	}
	return { ...seg, side };
};

// (How long each cut to a shot was, up to and with this one: see
// leadInTakes.ts TakeAsk. A man's: as his side's key man, then called.)
const callMsOf = (slot: number) =>
	CALL_MS + (slot === 0 ? CALL_IN : 0) + (slot === 4 ? CALL_OUT : 0);
const cutsTo = (cast: LeadInCast, shot: LeadInShot): number[] => {
	const { on } = shot;
	const core = coreMs(cast.calls);
	const ms = shot.t1 - shot.t0;
	const before: number[] = [];
	if (on !== undefined) {
		const keyed = cast.closeOn.indexOf(on);
		const called = cast.calls
			? (cast.starters?.[shot.side].indexOf(on) ?? -1)
			: -1;
		if (keyed >= 0 && (shot.slot !== undefined || shot.t0 >= core)) {
			before.push(coreFor(cast.calls).find(([k]) => k === "close0")![1]);
		}
		if (called >= 0 && shot.t0 >= core) {
			before.push(callMsOf(called));
		}
	} else if (shot.t0 >= core) {
		const first = coreFor(cast.calls).find(([k]) => k === shot.kind);
		if (first) {
			before.push(first[1]);
		}
	}
	const rounds =
		shot.t0 < core ? 1 : Math.floor((shot.t0 - core) / LOOP_MS) + 1;
	return [...before, ...Array.from({ length: rounds }, () => ms)];
};
// The take that is on: its moment, and its camera's way - none over the
// open and the looks over the whole building, nor in close on a man not out
// warming up.
const askAt = (
	cast: LeadInCast,
	shot: LeadInShot,
): { key: string; ask: TakeAsk } | undefined => {
	const { kind, side, on } = shot;
	if (on !== undefined) {
		return {
			key: `man${on}`,
			ask: {
				cuts: cutsTo(cast, shot),
				on,
				ways:
					shot.slot === undefined
						? KEY_WAYS
						: closeWays(cast.clear?.[side], CALLED_WIDTHS),
			},
		};
	}
	switch (kind) {
		case "floor":
			return {
				key: kind,
				ask: { cuts: cutsTo(cast, shot), on: { side: 1 }, ways: FLOOR_WAYS },
			};
		case "corner":
			return {
				key: kind,
				ask: { cuts: cutsTo(cast, shot), on: { side: 0 }, ways: CORNER_WAYS },
			};
		case "starters0":
		case "starters1": {
			const men = cast.starters?.[side];
			return {
				key: kind,
				ask: {
					cuts: cutsTo(cast, shot),
					on: men && men.length > 0 ? { pids: men } : { side },
					ways: STARTERS_WAYS[side],
				},
			};
		}
		default:
			return undefined;
	}
};
const takeAt = (
	warm: Warmup,
	cast: LeadInCast,
	shot: LeadInShot,
): Take | undefined => {
	const asked = askAt(cast, shot);
	return asked && takeOf(warm, asked.key, asked.ask);
};
// The next shots', worked on over this one a little a frame (see
// leadInTakes.ts takeAhead) - the next, then those after it, a quick run of
// them (the starters called out) begun on long before: the lead-in at t,
// over by `end`.
const AHEAD_MS = 1;
const AHEAD_SHOTS = 7;
export const leadInAhead = (
	warm: Warmup,
	cast: LeadInCast,
	t: number,
	end: number,
) => {
	let { t1 } = shotAt(warm, cast, t);
	for (let n = 0; n < AHEAD_SHOTS && t1 < end; n++) {
		const next = shotAt(warm, cast, t1);
		const asked = askAt(cast, next);
		if (asked && !takeAhead(warm, asked.key, asked.ask, AHEAD_MS)) {
			return;
		}
		t1 = next.t1;
	}
};

// The warm-ups' time shown at the lead-in's t: its take's own - or
// `otherwise`, as they go.
export const leadInWarmAt = (
	warm: Warmup,
	cast: LeadInCast,
	t: number,
	otherwise: number,
): number => {
	const shot = shotAt(warm, cast, t);
	const take = takeAt(warm, cast, shot);
	return take ? take.from + (t - shot.t0) : otherwise;
};

export const leadInAim = (
	warm: Warmup,
	cast: LeadInCast,
	t: number,
	narrow: boolean,
	m: Moment,
): LeadInAim => {
	const shot = shotAt(warm, cast, t);
	const take = takeAt(warm, cast, shot);
	// (Straight along: a camera on a dolly, a pan - or, `u`, eased.)
	const v = Math.min(1, Math.max(0, (t - shot.t0) / (shot.t1 - shot.t0)));
	const u = ease(v);
	const MIDDLE = { x: MID, y: COURT_H / 2 };
	const { on: pid, side } = shot;
	if (take && pid !== undefined) {
		// (Where he is on the show's own clock: the moment's.)
		const st = m.players.find((p) => p.pid === pid);
		const him = steadied(warm, pid, m.t);
		if (st && him) {
			const view = take.way(v, st);
			// (Tilting up with him when he goes up for a shot, and easing out
			// a touch - his head kept in the picture.)
			const up = Math.max(0, st.z);
			return from(
				{
					at: plus(view.at, handheld(t, 0.12, 4 + side + (shot.slot ?? 0) * 2)),
					look: {
						x: view.look.x,
						y: view.look.y,
						z: up * 0.8 + him.z * 0.2 + (cast.faceZ?.(pid) ?? FACE_Z),
					},
					width: (narrow ? view.width * 0.8 : view.width) + up * 1.5,
				},
				0.3,
				pid,
			);
		}
	} else if (take) {
		switch (shot.kind) {
			case "floor": {
				const view = take.way(v, MIDDLE);
				return from(
					{
						...view,
						at: plus(view.at, handheld(t, 0.35, 1)),
						width: narrow ? view.width * 0.9 : view.width,
					},
					0.45,
				);
			}
			case "corner": {
				const view = take.way(u, MIDDLE);
				return from(
					{
						...view,
						at: plus(view.at, handheld(t, 0.15, 2)),
						width: narrow ? view.width * 0.83 : view.width,
					},
					0.4,
				);
			}
			case "starters0":
			case "starters1": {
				const view = take.way(v, MIDDLE);
				return from(
					{
						...view,
						at: plus(view.at, handheld(t, 0.2, 6 + side)),
						width: narrow ? view.width * 0.85 : view.width,
					},
					0.4,
				);
			}
		}
	}
	// From high in the corner behind the home end, craning down and in: the
	// whole building - the scoreboard, the ribbons, the floor lit in the
	// middle of it, clear over the bar along the foot. (On a phone, higher
	// and looking further down: less of the building to draw.)
	const [z0, z1] = narrow ? [51, 44] : [38, 31];
	return from(
		{
			at: {
				x: lerp(COURT_W + 32, COURT_W + 28, u),
				y: lerp(-24, -14, u),
				z: lerp(z0!, z1!, u),
			},
			look: { x: lerp(MID + 4, MID, u), y: COURT_H / 2 + 2, z: 3 },
			width: narrow ? lerp(155, 146, u) : lerp(220, 206, u),
		},
		narrow ? 0.47 : 0.42,
	);
};
