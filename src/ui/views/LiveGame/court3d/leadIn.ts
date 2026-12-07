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
// among the warm-ups, panning along them up to the stands; in tight on the
// fans behind a basket; each side's key man warming up, in close on a long
// lens, the building behind him out of focus, his line under him - and
// between the two, down on the floor at a man's shoes as he works on his
// handle; then each side's starters across the bottom of the picture, from
// up behind its bench. Then the game - or, still staging, more looks round
// the building, the matchup bar back up over the wide one, till it is.
// The graphics themselves: LeadIn.tsx. Its own clock: the show's.

export type LeadInKind =
	| "open"
	| "wide"
	| "floor"
	| "crowd"
	| "close0"
	| "feet"
	| "close1"
	| "starters0"
	| "starters1";

export type LeadInSeg = { kind: LeadInKind; t0: number; t1: number };

// (ms)
const CORE: [LeadInKind, number][] = [
	["open", 5600],
	["wide", 4800],
	["floor", 5000],
	["crowd", 3600],
	["close0", 4200],
	["feet", 3000],
	["close1", 4200],
	["starters0", 5600],
	["starters1", 5600],
];
const LOOP: [LeadInKind, number][] = [
	["wide", 5500],
	["floor", 5000],
	["close0", 4200],
	["crowd", 3600],
	["feet", 3000],
	["close1", 4200],
];
// The open held this far in (its logos up) while the picture is still
// coming up out of black (see pregameShow.ts leadInTime).
export const OPEN_HOLD = 3400;
export const CORE_MS = CORE.reduce((n, [, ms]) => n + ms, 0);
// When the first of the starters' bars comes on.
export const STARTERS_AT = CORE.slice(
	0,
	CORE.findIndex(([kind]) => kind === "starters0"),
).reduce((n, [, ms]) => n + ms, 0);
const LOOP_MS = LOOP.reduce((n, [, ms]) => n + ms, 0);

// The shot on at t (its own time).
export const segAt = (t: number): LeadInSeg => {
	let t0 = 0;
	if (t < CORE_MS) {
		for (const [kind, ms] of CORE) {
			if (t < t0 + ms) {
				return { kind, t0, t1: t0 + ms };
			}
			t0 += ms;
		}
	}
	const n = Math.floor((Math.max(t, CORE_MS) - CORE_MS) / LOOP_MS);
	t0 = CORE_MS + n * LOOP_MS;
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
export const leadInEndsAt = (readyAt: number | undefined): number =>
	readyAt === undefined ? Infinity : Math.max(CORE_MS, readyAt);

// What is up over the picture at t: the open, the matchup bar, a side's key
// man's line (over the look in close on him), a side's starters. (Each up a
// moment after its shot comes on, and down a moment before it goes.)
export type LeadInGraphic =
	| "open"
	| "matchup"
	| "key0"
	| "key1"
	| "starters0"
	| "starters1";
const MATCHUP_FROM = CORE[0]![1] + 700;
const MATCHUP_TO = CORE.slice(0, 3).reduce((n, [, ms]) => n + ms, 0) - 400;
export const graphicAt = (t: number): LeadInGraphic | undefined => {
	const seg = segAt(t);
	if (seg.kind === "open") {
		return "open";
	}
	if (t < CORE_MS) {
		if (t >= MATCHUP_FROM && t < MATCHUP_TO) {
			return "matchup";
		}
	} else if (seg.kind === "wide" && t >= seg.t0 + 700 && t < seg.t1 - 400) {
		return "matchup";
	}
	if (
		(seg.kind === "starters0" || seg.kind === "starters1") &&
		t >= seg.t0 + 500 &&
		t < seg.t1 - 300
	) {
		return seg.kind;
	}
	if (
		t < CORE_MS &&
		(seg.kind === "close0" || seg.kind === "close1") &&
		t >= seg.t0 + 700 &&
		t < seg.t1 - 300
	) {
		return seg.kind === "close0" ? "key0" : "key1";
	}
	return undefined;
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
const CLOSE_LOOK_Z = 5.3;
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

// Who the lead-in is on: each side's key man (in close), and a man out on
// his handle for his shoes (see pregameShow.ts).
export type LeadInCast = {
	closeOn: [number | undefined, number | undefined];
	feetOn?: number;
};

export const leadInAim = (
	warm: Warmup,
	cast: LeadInCast,
	t: number,
	narrow: boolean,
	m: Moment,
): LeadInAim => {
	const seg = segAt(t);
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
			// Down on the floor at the near sideline, a steadicam at a man's
			// chest, looking past the home side warming up at its basket and
			// panning up along the stands behind it - the lights, the
			// boards.
			const end = rimX(1);
			const dir = end > MID ? 1 : -1;
			const at = plus(
				{ x: MID + dir * lerp(4, 10, v), y: COURT_H - 1.5, z: 4.4 },
				handheld(t, 0.35, 1),
			);
			return from(
				at,
				{
					x: lerp(end - dir * 6, end + dir * 18, u),
					y: lerp(COURT_H / 2 + 4, -14, u),
					z: lerp(7, 15, u),
				},
				narrow ? 44 : 52,
			);
		}
		case "crowd": {
			// In tight on the fans behind the road end, from down on the
			// floor by the baseline - panning along them, held by hand.
			const end = rimX(0);
			const dir = end > MID ? 1 : -1;
			const at = plus(
				{ x: end + dir * 1, y: COURT_H + 2, z: 4.8 },
				handheld(t, 0.45, 2),
			);
			return from(
				at,
				plus(
					{ x: end + dir * 34, y: lerp(30, 12, v), z: 9.5 },
					handheld(t + 700, 0.5, 3),
				),
				narrow ? 16 : 19,
			);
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
			// closeCamera), held there, panning with him: his face, the
			// building behind him soft - waist up, his head high in the
			// picture.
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
				(narrow ? 5 : 6.2) + up * 1.5,
				pid,
			);
		}
		case "feet": {
			// Down on the floor in close on a man's shoes as he works on his
			// handle - the ball coming down between them.
			const pid = cast.feetOn ?? cast.closeOn[1] ?? cast.closeOn[0];
			const him = pid === undefined ? undefined : steadied(warm, pid, m.t);
			if (!him || pid === undefined) {
				return leadInAim(warm, cast, seg.t0 - 1, narrow, m);
			}
			// Off his front, a little to his side, at the height of a shoe.
			const a = Math.atan2(him.fy, him.fx) + lerp(0.75, 0.55, u);
			const at = plus(
				{
					x: him.x + Math.cos(a) * 11,
					y: him.y + Math.sin(a) * 11,
					z: 0.75,
				},
				handheld(t, 0.06, 6),
			);
			return from(at, { x: him.x, y: him.y, z: 1 }, narrow ? 4.6 : 5.4, pid);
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
