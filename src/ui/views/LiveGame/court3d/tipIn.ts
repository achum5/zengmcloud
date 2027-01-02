// TIPPED BACK IN OFF THE RIM. A miss a man has his hand to again before anybody has
// it is never come down with: he is up there as it comes off the iron, his arm all the
// way up, and it is at the rim or over it as he gets to it - still right beside it, out
// of the cylinder - and on his fingers a tenth of a second. (NBA film and SportVU
// tracking, 60 tips: a foot and a half from the middle of the rim, the middle one.)
//
// The play at the rim (see physics.ts) goes on till the ball is a foot under the iron
// and away, where a man who comes down with it gets to it. So of one that is to be
// tipped it is played only as far as the last thing it touches, and it is in the air,
// anybody's, from there.

import {
	attackDir,
	COURT_H,
	type Pt,
	RIM_R,
	RIM_Z,
	rimX,
	type Side,
} from "./geometry.ts";
import { hash01 } from "./hash01.ts";
import {
	BALL_R,
	BOARD_BACK,
	type FoundShot,
	GRAVITY,
	intoRim,
	picked,
	SAMPLE_MS,
	type ShotPlay,
} from "./physics.ts";

type Pt3 = { x: number; y: number; z: number };
type End = ShotPlay["end"];

// (So long after it last touches the iron: clear of it.)
const CLEAR_MS = 15;
// Where it is then, and how it goes, off where the play at the rim leaves it: under
// gravity alone from the one to the other. (None: it touched nothing.)
export const clearOfIt = (play: ShotPlay): End => {
	const { end, last } = play;
	if (play.made || last === undefined) {
		return end;
	}
	const t = Math.ceil((last + CLEAR_MS) / SAMPLE_MS) * SAMPLE_MS;
	const s = (end.t - t) / 1000;
	if (s <= 0) {
		return end;
	}
	const { p, v } = end;
	return {
		t,
		p: {
			x: p.x - v.x * s,
			y: p.y - v.y * s,
			z: p.z - v.z * s - 0.5 * GRAVITY * s * s,
		},
		v: { x: v.x, y: v.y, z: v.z + GRAVITY * s },
		w: end.w,
	};
};
// The one found, played only that far.
export const upForGrabs = (side: Side, f: FoundShot): FoundShot => {
	const { play } = picked(side, f);
	const end = clearOfIt(play);
	if (end === play.end) {
		return f;
	}
	const n = 3 * (Math.round(end.t / SAMPLE_MS) + 1);
	return {
		...f,
		play: {
			...play,
			pts: play.pts.slice(0, n),
			ws: play.ws.slice(0, n),
			decided: Math.min(play.decided, end.t),
			end,
		},
	};
};

// HIS HAND AT IT: a man this tall (inches, or a typical one), his arm straight up, has
// the middle of the ball on his fingers this high over the floor he stands on, and so
// far out in front of him, feet.
const TALL = 79;
const REACH_OF = 1.335;
const ON_FINGERS = 0.3;
export const TIP_OUT = 0.75;
export const tipReach = (inches = TALL): number =>
	(inches / 12) * REACH_OF + ON_FINGERS;
// And he goes up as high for it as that takes, and no less than this, up to so high:
// from one time to the next, and as he jumps.
const TIP_LEAST = 0.3;
const TIP_LEAP = [1.5, 2.3] as const;
const TIP_JMP = [0.75, 0.5] as const;
export const tipLeap = (pid: number, key: number, jmp?: number): number =>
	(TIP_LEAP[0] +
		(TIP_LEAP[1] - TIP_LEAP[0]) * hash01(pid * 29 + 7, Math.round(key / 3))) *
	(jmp === undefined ? 1 : TIP_JMP[0] + TIP_JMP[1] * jmp);

// (Nobody has a hand to it over the rim; nor as it is still going up this fast, ft/s,
// nor round behind the glass.)
const CYLINDER = RIM_R + BALL_R;
const TIP_RISING = 5;
const OFF_GLASS = 0.45;
// (And room to put it back up from there: so far off the iron, ft, and he is coming
// down with it, this much, before it goes.)
const OFF_IRON = 0.2;
const DOWN_BY = 0.2;
// Whether it is there to be tipped where it is `p`, going up at `vz`, by a man who
// reaches `reach` and goes up `leap` for it: how high he goes.
export const tipsAt = (
	side: Side,
	p: Pt3,
	vz: number,
	reach: number,
	leap: number,
): number | undefined => {
	const up = p.z - reach;
	const x = rimX(side);
	const dir = attackDir(side);
	return up >= TIP_LEAST &&
		up <= leap &&
		vz <= TIP_RISING &&
		intoRim({ ...p, z: p.z - DOWN_BY }) <= -OFF_IRON &&
		(p.x - (x + dir * BOARD_BACK)) * -dir >= OFF_GLASS &&
		(p.z < RIM_Z - BALL_R || Math.hypot(p.x - x, p.y - COURT_H / 2) >= CYLINDER)
		? up
		: undefined;
};
// The soonest it is there for him, off the iron as it is at `e`, `after` that long at the
// least (s): where, and how long after that. (None: never, before it is down past him.
// `late`: gone by then - how long before, s.)
const LOOKED = 0.02;
export const tipsOff = (
	side: Side,
	e: End,
	reach: number,
	leap: number,
	after = 0,
): { p: Pt3; s: number; late: number } | undefined => {
	let last: { p: Pt3; s: number; late: number } | undefined;
	for (let s = 0; s < 1.5; s += LOOKED) {
		const vz = e.v.z - GRAVITY * s;
		const p = {
			x: e.p.x + e.v.x * s,
			y: e.p.y + e.v.y * s,
			z: e.p.z + e.v.z * s - 0.5 * GRAVITY * s * s,
		};
		if (vz < 0 && p.z < reach + TIP_LEAST) {
			break;
		}
		if (tipsAt(side, p, vz, reach, leap) !== undefined) {
			last = { p, s, late: Math.max(0, after - s) };
			if (s >= after) {
				break;
			}
		}
	}
	return last;
};
// Where he is under it then, at arm's length on his side of it, the rim past it.
export const tipsFrom = (side: Side, p: Pt): Pt => {
	const dx = p.x - rimX(side);
	const dy = p.y - COURT_H / 2;
	const d = Math.hypot(dx, dy) || 1;
	return { x: p.x + (dx / d) * TIP_OUT, y: p.y + (dy / d) * TIP_OUT };
};
