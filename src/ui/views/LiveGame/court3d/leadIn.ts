import { clearWay } from "./arenaTakes.ts";
import type { Bowl } from "./bowlData.ts";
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
import {
	type LeadInSeg,
	CALL_MS,
	CALL_IN,
	CALL_OUT,
	coreFor,
	coreMs,
	LOOP_MS,
	segAt,
	callIn,
	type LeadInCast,
} from "./leadInTimes.ts";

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

// (The middle of a typical man's face, him stood.)
const FACE_Z = (() => {
	const b = bodyOf();
	return b.hipH + b.torso + b.neck + b.headR * 1.15;
})();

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
	// The building it is in, if it is one built in Blender.
	bowl?: Bowl,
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
	// (And clear of what stands in this one's corner: see clearWay.)
	const [z0, z1] = narrow ? [51, 44] : [38, 31];
	const at0 = { x: COURT_W + 32, y: -24, z: z0! };
	const at1 = { x: COURT_W + 28, y: -14, z: z1! };
	const over = { x: MID, y: COURT_H / 2 + 2, z: 3 };
	const by = bowl
		? clearWay(bowl, at0, at1, over, narrow ? 155 : 220)
		: { y: 0, z: 0 };
	return from(
		{
			at: {
				x: lerp(at0.x, at1.x, u),
				y: lerp(at0.y, at1.y, u) + by.y,
				z: lerp(at0.z, at1.z, u) + by.z,
			},
			look: { ...over, x: lerp(MID + 4, MID, u) },
			width: narrow ? lerp(155, 146, u) : lerp(220, 206, u),
		},
		narrow ? 0.47 : 0.42,
	);
};
