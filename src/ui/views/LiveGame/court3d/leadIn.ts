import type { LeadInBars } from "../../../../common/types.ts";
import type { Rig, Shot } from "./camera.ts";
import { evalPlayer } from "./evaluate.ts";
import {
	benchX,
	COURT_H,
	COURT_W,
	rimX,
	type Pt3,
	type Side,
} from "./geometry.ts";
import type { Warmup } from "./pregame.ts";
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
const LOOP_MS = sum(LOOP);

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

// THE CAMERAS.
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
const from = (
	at: Pt3,
	look: Pt3,
	width: number,
	focus?: number,
): LeadInAim => ({
	shot: { x: look.x, y: look.y, z: look.z, width },
	rig: { back: 0, high: 0, slide: 0, upright: false, at },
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
const plus = (a: Pt3, b: Pt3, k = 1): Pt3 => ({
	x: a.x + b.x * k,
	y: a.y + b.y * k,
	z: a.z + b.z * k,
});

// Where a man is and which way he faces, steadied: the camera following
// him a beat behind, as one on a long lens does, not jerked about with
// each step or turn.
const steadied = (
	warm: Warmup,
	pid: number,
	t: number,
): { x: number; y: number; z: number; fx: number; fy: number } | undefined => {
	const part = warm.parts.find((p) => p.tracks.has(pid));
	if (!part) {
		return undefined;
	}
	let x = 0;
	let y = 0;
	let z = 0;
	let fx = 0;
	let fy = 0;
	const BACK = 6;
	for (let k = 0; k < BACK; k++) {
		const st = evalPlayer(part, pid, Math.max(0, t - k * 120));
		x += st.x / BACK;
		y += st.y / BACK;
		z += st.z / BACK;
		fx += Math.cos(st.yaw);
		fy += Math.sin(st.yaw);
	}
	const n = Math.hypot(fx, fy) || 1;
	return { x, y, z, fx: fx / n, fy: fy / n };
};

// IN CLOSE ON A MAN, on a long lens: where the camera stands for the whole
// of the shot (`t0` the warm-ups' time it begins, `ms` how long it is on)
// - off his front (where he mostly faces over it), on the floor or just
// off it, and where nobody comes between him and it, nor too near it. The
// same on every device; worked out once a shot.
// (Feet: how far off, the height of the lens, the height on him it looks
// at.)
const CLOSE_OFF = [21, 26];
const CLOSE_LENS_Z = 5.3;
const CLOSE_LOOK_Z = 4.9;
const closeKept = new WeakMap<Warmup, Map<string, Pt3>>();
const closeCamera = (
	warm: Warmup,
	pid: number,
	t0: number,
	ms: number,
	m: Moment,
): Pt3 => {
	let kept = closeKept.get(warm);
	if (!kept) {
		kept = new Map();
		closeKept.set(warm, kept);
	}
	// (Its start to the nearest half second: steady over the shot, however
	// the frames fall.)
	const key = `${pid}:${Math.round(t0 / 500)}`;
	const was = kept.get(key);
	if (was) {
		return was;
	}
	const N = 8;
	const at: { x: number; y: number; fx: number; fy: number }[] = [];
	const others: { x: number; y: number }[][] = [];
	for (let k = 0; k < N; k++) {
		const tk = Math.max(0, t0 + (k * ms) / (N - 1));
		const him = steadied(warm, pid, tk);
		if (!him) {
			continue;
		}
		at.push(him);
		others.push(
			warm.parts.flatMap((part) =>
				[...part.tracks.keys()]
					.filter((o) => o !== pid)
					.map((o) => {
						const st = evalPlayer(part, o, tk);
						return { x: st.x, y: st.y };
					}),
			),
		);
	}
	const fallback = m.players.find((p) => p.pid === pid);
	if (at.length === 0) {
		return { x: (fallback?.x ?? MID) + 20, y: COURT_H + 4, z: CLOSE_LENS_Z };
	}
	const cx = at.reduce((n, p) => n + p.x, 0) / at.length;
	const cy = at.reduce((n, p) => n + p.y, 0) / at.length;
	const face = Math.atan2(
		at.reduce((n, p) => n + p.fy, 0),
		at.reduce((n, p) => n + p.fx, 0),
	);
	let best: Pt3 | undefined;
	let bestScore = Infinity;
	for (const off of CLOSE_OFF) {
		for (const deg of [-60, -42, -25, -10, 10, 25, 42, 60]) {
			const a = face + (deg * Math.PI) / 180;
			const c = { x: cx + Math.cos(a) * off, y: cy + Math.sin(a) * off };
			// (On the floor or just off it: not up in the seats.)
			const outX = Math.max(0, -2 - c.x, c.x - (COURT_W + 2));
			const outY = Math.max(0, -1 - c.y, c.y - (COURT_H + 3));
			let score = (outX + outY) * 40 + Math.abs(deg) * 0.05 + off * 0.1;
			at.forEach((him, k) => {
				// (His face to it, or not.)
				const to = Math.atan2(c.y - him.y, c.x - him.x);
				const turn = Math.abs(
					Math.atan2(
						Math.sin(to - Math.atan2(him.fy, him.fx)),
						Math.cos(to - Math.atan2(him.fy, him.fx)),
					),
				);
				score += turn * turn * 3 + (turn > 1.6 ? 8 : 0);
				const dx = him.x - c.x;
				const dy = him.y - c.y;
				const len = Math.hypot(dx, dy) || 1;
				for (const o of others[k]!) {
					// Nobody in the way (along the line to him, short of him),
					// nor stood at the lens.
					const along = ((o.x - c.x) * dx + (o.y - c.y) * dy) / len;
					const across = Math.abs((o.x - c.x) * dy - (o.y - c.y) * dx) / len;
					if (along > -1 && along < len - 1.5 && across < 2.2) {
						score += 10;
					}
					if (Math.hypot(o.x - c.x, o.y - c.y) < 4) {
						score += 10;
					}
				}
			});
			if (score < bestScore) {
				bestScore = score;
				best = { x: c.x, y: c.y, z: CLOSE_LENS_Z };
			}
		}
	}
	const chosen = best!;
	if (kept.size > 40) {
		kept.clear();
	}
	kept.set(key, chosen);
	return chosen;
};

// Who the lead-in is on: each side's key man, in close (see
// pregameShow.ts).
export type LeadInCast = {
	closeOn: [number | undefined, number | undefined];
	// Its starters called out one by one (see LeadInPace): their turns as
	// long as that takes.
	calls?: boolean;
};

// A CAMERA WITH NOBODY IN FRONT OF IT. Of the ways a shot can go (`ways`:
// where the lens is and what it looks at, `u` along the shot), the one
// with the fewest men passing close in front of the lens over it - nobody's
// head filling a corner of the picture, nobody walking through it. Worked
// out once a shot (from the warm-ups' time it begins, `t0`, and how long it
// is on), the same on every device. (The first of the ways, all else even.)
type Way = (u: number) => { at: Pt3; look: Pt3; width: number };
const clearKept = new WeakMap<Warmup, Map<string, number>>();
const clearWay = (
	warm: Warmup,
	key: string,
	ways: Way[],
	t0: number,
	ms: number,
): number => {
	let kept = clearKept.get(warm);
	if (!kept) {
		kept = new Map();
		clearKept.set(warm, kept);
	}
	const k = `${key}:${Math.round(t0 / 500)}`;
	const was = kept.get(k);
	if (was !== undefined) {
		return was;
	}
	const N = 10;
	const men: { x: number; y: number }[][] = [];
	for (let i = 0; i < N; i++) {
		const ti = Math.max(0, t0 + (i * ms) / (N - 1));
		men.push(
			warm.parts.flatMap((part) =>
				[...part.tracks.keys()].map((o) => {
					const st = evalPlayer(part, o, ti);
					return { x: st.x, y: st.y };
				}),
			),
		);
	}
	// (Feet: how near in front of the lens a man is in the way - farther
	// off, he is small in the picture, one of the warm-ups.)
	const NEAR = 20;
	let best = 0;
	let bestScore = Infinity;
	ways.forEach((way, w) => {
		let score = w * 0.5;
		for (let i = 0; i < N; i++) {
			const { at, look, width } = way(i / (N - 1));
			const dx = look.x - at.x;
			const dy = look.y - at.y;
			const len = Math.hypot(dx, dy) || 1;
			// (Half the picture's width, a share of the way out.)
			const half = width / 2 / len;
			for (const o of men[i]!) {
				const along = ((o.x - at.x) * dx + (o.y - at.y) * dy) / len;
				const across = Math.abs((o.x - at.x) * dy - (o.y - at.y) * dx) / len;
				if (along > -1 && along < NEAR && across < along * half + 2) {
					score += NEAR - Math.max(0, along);
				}
			}
		}
		if (score < bestScore) {
			bestScore = score;
			best = w;
		}
	});
	if (kept.size > 40) {
		kept.clear();
	}
	kept.set(k, best);
	return best;
};

export const leadInAim = (
	warm: Warmup,
	cast: LeadInCast,
	t: number,
	narrow: boolean,
	m: Moment,
): LeadInAim => {
	const seg = segAt(t, cast.calls);
	const u = ease((t - seg.t0) / (seg.t1 - seg.t0));
	// (Straight along: a camera on a dolly, a pan.)
	const v = Math.min(1, Math.max(0, (t - seg.t0) / (seg.t1 - seg.t0)));
	switch (seg.kind) {
		case "open":
		case "wide":
			// Up in the corner behind the home end, the whole building in
			// front of it, drifting round - under the scoreboard, not into it.
			return from(
				{ x: COURT_W + 28, y: lerp(-20, -10, u), z: 32 },
				{ x: lerp(MID + 6, MID - 2, u), y: COURT_H / 2 + 2, z: 3 },
				narrow ? 120 : 150,
			);
		case "floor": {
			// Down on the floor at a sideline, a steadicam at a man's chest,
			// moving along, on the home side warming up at its basket - the
			// whole of each man in the picture, the stands behind them. From
			// wherever along the sideline nobody walks across in front of it.
			const end = rimX(1);
			const dir = end > MID ? 1 : -1;
			const ways: Way[] = [];
			for (const [y, sy] of [
				[COURT_H - 1.5, 1],
				[COURT_H - 5, 1],
				[1.5, -1],
				[5, -1],
			] as const) {
				for (const x0 of [4, 0, 8, 12, -4]) {
					ways.push((w) => {
						const wu = ease(w);
						return {
							at: { x: MID + dir * (x0 + 6 * w), y, z: 4.4 },
							look: {
								x: end - dir * lerp(9, 4, wu),
								y: COURT_H / 2 + sy * lerp(4, -2, wu),
								z: 6,
							},
							width: narrow ? lerp(46, 40, wu) : lerp(56, 48, wu),
						};
					});
				}
			}
			const way =
				ways[
					clearWay(warm, "floor", ways, m.t - (t - seg.t0), seg.t1 - seg.t0)
				]!(v);
			return from(plus(way.at, handheld(t, 0.35, 1)), way.look, way.width);
		}
		case "corner": {
			// Up on a riser in a corner by the road side's basket, over the
			// photographers, on a long lens across its men shooting at it -
			// the rim, the glass, the stands behind. (From whichever corner
			// nobody is stood in front of.)
			const end = rimX(0);
			const dir = end > MID ? 1 : -1;
			const ways: Way[] = [
				[2.5, COURT_H + 4],
				[2.5, -4],
				[2.5, COURT_H + 9],
				[2.5, -9],
				[-4, COURT_H + 5],
				[-4, -5],
			].map(([x, y]) => (w) => {
				const sy = y! > COURT_H / 2 ? 1 : -1;
				return {
					at: { x: end + dir * x!, y: y!, z: 13 },
					look: {
						x: end - dir * lerp(5, 8, w),
						y: COURT_H / 2 - sy * lerp(-1, 3, w),
						z: 6.5,
					},
					width: narrow ? 30 : 36,
				};
			});
			const way =
				ways[
					clearWay(warm, "corner", ways, m.t - (t - seg.t0), seg.t1 - seg.t0)
				]!(u);
			return from(plus(way.at, handheld(t, 0.15, 2)), way.look, way.width);
		}
		case "close0":
		case "close1": {
			const side: Side = seg.kind === "close0" ? 0 : 1;
			const pid = cast.closeOn[side];
			const st =
				pid === undefined ? undefined : m.players.find((p) => p.pid === pid);
			// (Where he is on the show's own clock: the moment's.)
			const him =
				st && pid !== undefined ? steadied(warm, pid, m.t) : undefined;
			if (!st || !him || pid === undefined) {
				return leadInAim(warm, cast, seg.t0 - 1, narrow, m);
			}
			// From where nobody comes between him and the lens (see
			// closeCamera), held there, panning with him: waist up, his head
			// high in the picture, the building behind him soft. (Not his
			// head alone.)
			const at = plus(
				closeCamera(warm, pid, m.t - (t - seg.t0), seg.t1 - seg.t0, m),
				handheld(t, 0.12, 4 + side),
			);
			// (Tilting up with him when he goes up for a shot, and easing out
			// a touch - his head kept in the picture.)
			const up = Math.max(0, st.z);
			return from(
				at,
				{ x: st.x, y: st.y, z: up * 0.8 + him.z * 0.2 + CLOSE_LOOK_Z },
				(narrow ? 7.6 : 9.5) + up * 1.5,
				pid,
			);
		}
		case "starters0":
		case "starters1": {
			// From up in the stands behind its bench, over it, down onto its
			// end of the floor - its men warming up under the bar.
			const side: Side = seg.kind === "starters0" ? 0 : 1;
			const bx = benchX(side);
			const toMid = bx < MID ? 1 : -1;
			return from(
				{ x: bx - toMid * lerp(8, 4, u), y: -36, z: 27 },
				{ x: bx + toMid * lerp(2, 5, u), y: 15, z: 2 },
				narrow ? 56 : 66,
			);
		}
	}
};
