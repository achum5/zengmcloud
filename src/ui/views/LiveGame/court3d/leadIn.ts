import type { LeadInBars, LeadInBarStyle } from "../../../../common/types.ts";
import { ON_AIR, onAirSpots, talkingAt } from "./broadcasters.ts";
import type { Rig, Shot } from "./camera.ts";
import { handheld } from "./camerawork.ts";
import { evalPlayer, type PlayerState } from "./evaluate.ts";
import { COURT_H, COURT_W, rimX, type Pt3, type Side } from "./geometry.ts";
import { bodyOf } from "./poses.ts";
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

// THE BROADCAST'S LEAD-IN IN THE ARENA, in place of the matchup board while
// the game is staged (see pregameShow.ts), laid out off real networks'
// lead-ins (Alex's clips, 2026-12-06 and 12-21): on from the teams' doors
// opening on it (see leadInFront.ts, all that comes before) - from high in a
// corner, the whole building, the matchup bar under it; down on the floor
// among the warm-ups, panning along them up to the stands, the first of the
// story cards over them; each side's star warming up, chest up on a long lens, off to a
// side of the picture and three-quarters on, the building behind him out of
// focus, his name under him; the two on the air, out on the floor with
// their microphones (see broadcasters.ts); each star's own card, all over the
// picture, wiped to and from in his team's colors (see LeadInFeature.tsx),
// back to one of the two between them; then each side's starters. Then the
// game - or, still staging, more looks round the building, the matchup bar
// back up over the wide one, till it is.
// The graphics themselves: LeadIn.tsx. Its own clock: the show's.

export type LeadInKind =
	| "wide"
	| "floor"
	| "corner"
	| "close0"
	| "close1"
	| "desk0"
	| "desk1"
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
const CALL_IN = 500;
const CALL_OUT = 300;
const CALLS_MS = CALL_IN + 5 * CALL_MS + CALL_OUT;

// (ms)
const CLOSE_MS = 4800;
const coreOf = ({ calls, brief }: LeadInOrder): [LeadInKind, number][] => [
	["wide", 5200],
	...(brief ? [] : ([["floor", 6300]] as [LeadInKind, number][])),
	["close0", CLOSE_MS],
	["close1", CLOSE_MS],
	...(brief
		? []
		: ([
				["desk0", 5200],
				["feat0", 5400],
				["desk1", 3600],
				["feat1", 5400],
			] as [LeadInKind, number][])),
	["starters0", calls ? CALLS_MS : 5600],
	["starters1", calls ? CALLS_MS : 5600],
];
const CORES = [false, true].map((calls) =>
	[false, true].map((brief) => coreOf({ calls, brief })),
);
const coreFor = ({ calls = false, brief = false }: LeadInOrder = {}) =>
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
	const stars = cast.closeOn.filter(
		(pid, side) =>
			pid !== undefined && near.has(side === 0 ? "close0" : "close1"),
	) as number[];
	return near.has("desk0") || near.has("desk1") ? [...stars, ...ON_AIR] : stars;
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
const MATCHUP_FROM = 700;
export const graphicAt = (
	t: number,
	pace: LeadInPace = {},
): LeadInGraphic | undefined => {
	const joined = !!pace.joined;
	const seg = segAt(t, pace);
	const core = coreMs(pace);
	// The story cards, on from those up already: the first over the first look
	// down on the floor; then, the game still staging, one over each look down
	// there and from the corner, round and round.
	const cards = pace.cards ?? 0;
	const yet = pace.upYet ?? 0;
	const first = !pace.brief && yet < cards;
	if (t < core) {
		// (Up over the first look, and on over the one down on the floor with no
		// card for that.)
		const last =
			seg.kind === "floor" || (seg.kind === "wide" && (pace.brief || first));
		if (first && seg.kind === "floor") {
			return t >= seg.t0 + 500 && t < seg.t1 - 400 ? cardUp(yet) : undefined;
		}
		if (
			(seg.kind === "wide" || seg.kind === "floor") &&
			!pace.matchupUp &&
			t >= MATCHUP_FROM &&
			(!last || t < seg.t1 - 400)
		) {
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
	if (seg.kind === "feat0" || seg.kind === "feat1") {
		return seg.kind;
	}
	if (
		cards > 0 &&
		t >= core &&
		(seg.kind === "corner" || seg.kind === "floor") &&
		t >= seg.t0 + 700 &&
		t < seg.t1 - 400
	) {
		const n = Math.floor((seg.t0 - core) / LOOP_MS);
		const from = yet + (first ? 1 : 0);
		return cardUp((from + 2 * n + (seg.kind === "corner" ? 1 : 0)) % cards);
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
	const seg = segAt(t, pace);
	return seg.kind === "starters0" || seg.kind === "starters1"
		? callIn(seg.kind === "starters0" ? 0 : 1, t - seg.t0, seg.t1 - seg.t0)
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

// `focus`: in close on him (or them) on a long lens - everything else out of
// focus, all of it with none of them
// (see Court3D.tsx: on the graphics card, the picture drawn without him,
// small and soft, and him over it).
export type LeadInAim = {
	shot: Shot;
	rig: Rig;
	close?: boolean;
	focus?: number | readonly number[];
};
// (`sit`: how far down the picture what it looks at is - see camera.ts
// Shot.)
const from = (
	view: View,
	sit: number,
	focus?: LeadInAim["focus"],
): LeadInAim => ({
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

const plus = (a: Pt3, b: Pt3): Pt3 => ({
	x: a.x + b.x,
	y: a.y + b.y,
	z: a.z + b.z,
});

// Where a man is, steadied: the camera following him a beat behind, as one
// on a long lens does, not jerked about with each step.
// (`z`: his face - down with him as he bends to a dribble, up as he goes up.)
const steadied = (
	warm: Warmup,
	pid: number,
	t: number,
	faceZ: (st: PlayerState) => number,
): Pt3 | undefined => {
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
		at.z += faceZ(st) / BACK;
	}
	return at;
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
// (A typical man's, stood.)
const FACE_Z = 0.905 * bodyOf().H;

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
// (Its men high in the picture: a story card over the foot of it - see
// graphicAt - its top so far down.)
const CORNER_SIT = 0.28;
const CARD_TOP = 0.5;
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
// panning with him and easing in: chest up, the building behind him soft -
// three-quarters on, his face with some shape to it, before square on.
// (`over`: where across the picture he stands, a share of it - beside a
// graphic; else off the middle, the room on the side he is looking to.
// `widths`: how much of him, in and out.)
const LEAD_ROOM = 0.1;
const closeWays =
	(over?: number, widths: readonly [number, number] = [7.8, 6.9]) =>
	(c: { x: number; y: number }, facing: number): Way[] => {
		const ways: Way[] = [];
		for (const off of [22, 27]) {
			for (const deg of [-32, 32, -24, 24, -42, 42, -14, 14]) {
				const a = facing + (deg * Math.PI) / 180;
				const at = {
					x: c.x + Math.cos(a) * off,
					y: c.y + Math.sin(a) * off,
					z: 4.2,
				};
				// (On the floor or just off it: not in among the photographers,
				// nor up in the seats.)
				if (at.x > -1 && at.x < COURT_W + 1 && at.y > 0 && at.y < COURT_H + 2) {
					// (Off to his right, he is looking to the picture's right.)
					const across = over ?? 0.5 - Math.sign(deg) * LEAD_ROOM;
					ways.push((u, on) => {
						const width = lerp(widths[0], widths[1], u);
						// (Aimed off him to the side, square across the picture:
						// the lens's right is its way out turned a quarter round.)
						const d = Math.hypot(on.x - at.x, on.y - at.y) || 1;
						const aside = (0.5 - across) * width;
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

// The two on the air, on their own camera on its legs: both of them, easing
// in - or, back to them, whichever of them is talking.
const DESK_WIDTHS = [8.4, 7.6] as const;
const ONE_WIDTHS = [5.1, 4.8] as const;
const ASIDE = 0.45;
const deskWays = (): Way[] => {
	const { lens, mid } = onAirSpots();
	return [
		(u) => ({
			at: lens,
			look: mid,
			width: lerp(DESK_WIDTHS[0], DESK_WIDTHS[1], u),
		}),
	];
};
// Under a star's card, from up over the near stands: the floor and the far
// ones, all of it soft, drifting along.
const underCard = (side: Side, u: number): View => {
	const dir = side === 0 ? 1 : -1;
	return {
		at: { x: MID - dir * lerp(20, 12, u), y: COURT_H + 34, z: 30 },
		look: { x: MID + dir * lerp(2, 8, u), y: 14, z: 5 },
		width: 74,
	};
};

const DESK_WAYS = deskWays();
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
	const seg = segAt(t, cast.order);
	const { kind, t0, t1 } = seg;
	const side: Side =
		kind === "close1" || kind === "feat1" || kind === "starters1" ? 1 : 0;
	if (kind === "close0" || kind === "close1") {
		const on = cast.closeOn[side];
		return outIn(warm, on) ? { ...seg, side, on } : { ...seg, side };
	}
	if (cast.order?.calls && (kind === "starters0" || kind === "starters1")) {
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
	const core = coreMs(cast.order);
	const ms = shot.t1 - shot.t0;
	const before: number[] = [];
	if (shot.kind === "desk1") {
		before.push(coreFor(cast.order).find(([k]) => k === "desk0")![1]);
	}
	if (on !== undefined) {
		const keyed = cast.closeOn.indexOf(on);
		const called = cast.order?.calls
			? (cast.starters?.[shot.side].indexOf(on) ?? -1)
			: -1;
		if (keyed >= 0 && (shot.slot !== undefined || shot.t0 >= core)) {
			before.push(coreFor(cast.order).find(([k]) => k === "close0")![1]);
		}
		if (called >= 0 && shot.t0 >= core) {
			before.push(callMsOf(called));
		}
	} else if (shot.t0 >= core) {
		const first = coreFor(cast.order).find(([k]) => k === shot.kind);
		if (first) {
			before.push(first[1]);
		}
	}
	const rounds =
		shot.t0 < core ? 1 : Math.floor((shot.t0 - core) / LOOP_MS) + 1;
	return [...before, ...Array.from({ length: rounds }, () => ms)];
};
// The take that is on: its moment, and its camera's way - none over the
// looks over the whole building, nor in close on a man not out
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
						: // (A graphic along the foot of it leaves all of it clear.)
							closeWays(
								cast.clear?.[side] === 0.5 ? undefined : cast.clear?.[side],
								CALLED_WIDTHS,
							),
			},
		};
	}
	switch (kind) {
		case "desk0":
		case "desk1":
			return {
				key: "desk",
				ask: { cuts: cutsTo(cast, shot), on: { side: 1 }, ways: DESK_WAYS },
			};
		case "floor":
			return {
				key: kind,
				ask: { cuts: cutsTo(cast, shot), on: { side: 1 }, ways: FLOOR_WAYS },
			};
		case "corner":
			return {
				key: kind,
				ask: {
					cuts: cutsTo(cast, shot),
					on: { side: 0 },
					ways: CORNER_WAYS,
					clear: { to: CARD_TOP, sit: CORNER_SIT },
				},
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
	const { on: pid, side, kind } = shot;
	if (kind === "feat0" || kind === "feat1") {
		return from(underCard(side, v), 0.5, []);
	}
	if (take && (kind === "desk0" || kind === "desk1")) {
		const view = take.way(v, MIDDLE);
		const at = plus(view.at, handheld(t, 0.05, 9));
		if (kind === "desk0") {
			return from({ ...view, at }, 0.33, ON_AIR);
		}
		const { host, analyst } = onAirSpots();
		const { who } = talkingAt(take.from + (shot.t1 - shot.t0) / 2);
		const [him, other] = who === 0 ? [host, analyst] : [analyst, host];
		// (On him, a little over to the far side of him from the other one:
		// no more of him than a shoulder in it.)
		const over = -ASIDE / Math.hypot(other.x - him.x, other.y - him.y);
		return from(
			{
				at,
				look: {
					x: him.x + (other.x - him.x) * over,
					y: him.y + (other.y - him.y) * over,
					z: view.look.z,
				},
				width: lerp(ONE_WIDTHS[0], ONE_WIDTHS[1], v),
			},
			0.33,
			ON_AIR,
		);
	}
	if (take && pid !== undefined) {
		// (Where he is on the show's own clock: the moment's.)
		const st = m.players.find((p) => p.pid === pid);
		const faceZ = cast.faceZ ?? ((p) => p.z + FACE_Z);
		const him = steadied(warm, pid, m.t, faceZ);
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
						z: lerp(him.z, faceZ(st), 0.5),
					},
					width: (narrow ? view.width * 0.86 : view.width) + up * 1.5,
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
					CORNER_SIT,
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
