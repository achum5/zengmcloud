import type { Rig, Shot } from "./camera.ts";
import { evalPlayer } from "./evaluate.ts";
import { COURT_H, COURT_W, endX, type Pt3, type Side } from "./geometry.ts";
import type { Warmup } from "./pregame.ts";
import type { Moment } from "./scene.ts";

// THE BROADCAST'S LEAD-IN, in place of the matchup board while the game is
// staged (see pregameShow.ts), laid out off a real network's lead-in to a
// college game (Alex's clips, 2026-12-06) - a pro game's too: the network's
// open over black, the two teams' logos up; then a look over the whole
// building with the matchup bar up under it; the crowd; each side's key man
// warming up, in close, his line under him; each side's starters across the
// bottom of the picture in turn. Then the game - or, still staging, more
// looks round the building, the matchup bar back up over the wide one, till
// it is.
// The graphics themselves: LeadIn.tsx. Its own clock: the show's.

export type LeadInKind =
	| "open"
	| "wide"
	| "crowd"
	| "close0"
	| "close1"
	| "starters0"
	| "starters1";

export type LeadInSeg = { kind: LeadInKind; t0: number; t1: number };

// (ms)
const CORE: [LeadInKind, number][] = [
	["open", 5600],
	["wide", 7000],
	["crowd", 4300],
	["close0", 4500],
	["close1", 4500],
	["starters0", 6000],
	["starters1", 6000],
];
const LOOP: [LeadInKind, number][] = [
	["wide", 6500],
	["close0", 4500],
	["crowd", 4300],
	["close1", 4500],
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

type Aim = { shot: Shot; rig: Rig; close?: boolean };
const from = (at: Pt3, look: Pt3, width: number, close?: boolean): Aim => ({
	shot: { x: look.x, y: look.y, z: look.z, width },
	rig: { back: 0, high: 0, slide: 0, upright: false, at },
	...(close ? { close } : {}),
});

// Where a man is and which way he faces, steadied: the camera following
// him a beat behind, as a handheld one does, not jerked about with each
// step or turn.
const steadied = (
	warm: Warmup,
	pid: number,
	t: number,
): { x: number; y: number; fx: number; fy: number } | undefined => {
	const part = warm.parts.find((p) => p.tracks.has(pid));
	if (!part) {
		return undefined;
	}
	let x = 0;
	let y = 0;
	let fx = 0;
	let fy = 0;
	const BACK = 6;
	for (let k = 0; k < BACK; k++) {
		const st = evalPlayer(part, pid, Math.max(0, t - k * 300));
		if (k < 3) {
			x += st.x / 3;
			y += st.y / 3;
		}
		fx += Math.cos(st.yaw);
		fy += Math.sin(st.yaw);
	}
	const n = Math.hypot(fx, fy) || 1;
	return { x, y, fx: fx / n, fy: fy / n };
};

export const leadInAim = (
	warm: Warmup,
	// Each side's man for its close-up, if it has one warming up.
	closeOn: [number | undefined, number | undefined],
	t: number,
	narrow: boolean,
	m: Moment,
): Aim => {
	const seg = segAt(t);
	const u = ease((t - seg.t0) / (seg.t1 - seg.t0));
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
		case "crowd":
			// Down on the floor across from the benches, up at the stands
			// behind them.
			return from(
				{ x: lerp(MID - 14, MID - 6, u), y: COURT_H + 5, z: 5 },
				{ x: lerp(MID - 10, MID - 2, u), y: -14, z: 8 },
				narrow ? 34 : 46,
			);
		case "close0":
		case "close1": {
			const side: Side = seg.kind === "close0" ? 0 : 1;
			const pid = closeOn[side];
			const st =
				pid === undefined ? undefined : m.players.find((p) => p.pid === pid);
			// (Where he is on the show's own clock: the moment's.)
			const cam =
				st && pid !== undefined ? steadied(warm, pid, m.t) : undefined;
			if (!st || !cam) {
				return leadInAim(warm, closeOn, seg.t0 - 1, narrow, m);
			}
			// In front of him, off to the side a little: his face as he goes
			// up at the rim, the building behind him out of focus. (The
			// camera steadied, the picture kept on him.)
			const a = Math.atan2(cam.fy, cam.fx) + (side === 0 ? 0.55 : -0.55);
			return from(
				{ x: cam.x + Math.cos(a) * 8, y: cam.y + Math.sin(a) * 8, z: 5.4 },
				{ x: st.x, y: st.y, z: 5.2 },
				narrow ? 8.5 : 10,
				true,
			);
		}
		case "starters0":
		case "starters1": {
			// Its end of the floor from the near sideline, its men warming up
			// under the bar.
			const side: Side = seg.kind === "starters0" ? 0 : 1;
			const x = endX(side);
			const toMid = x < MID ? 1 : -1;
			return from(
				{ x: x + toMid * lerp(30, 26, u), y: COURT_H + 14, z: 13 },
				{ x: x + toMid * 12, y: COURT_H / 2, z: 6.5 },
				narrow ? 44 : 58,
			);
		}
	}
};
