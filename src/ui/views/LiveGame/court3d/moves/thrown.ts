// HIS WEIGHT GOES WITH THE BALL. A man takes the ball across to his other
// hand with all of him, not with his arms: he goes toward the side it is on,
// comes down on that foot out past his hip, sits into it as he swings the ball
// under him, and is pushed back off it the way the ball goes. His feet and his
// path were laid with none of that - he glided along a smooth way, the ball
// going over and back in front of him - and no arms, however real, made it a
// move.
//
// 54 crossovers of NBA men read off game film, each looked at beside it (12-27),
// say how. However much he changes the way he goes at one, he does it all at
// once, off the one foot: next to his way smoothed out over most of a second he
// is off it, there, just as far as a man would be who went straight in and
// straight out (0.081 s of the change to that side, against 0.08 by the sums).
// And he is over toward the ball's side by a fifth of a foot even with
// no change in the way he goes at all: a sell. The hard ones - half of them,
// more with a man on him - change it by 5 feet a second across him, that foot
// down 0.17 s before the ball is, 1.4 ft out from under his hips; his hips
// half a foot lower than going on his way, his chest 15 degrees further over.
//
// How hard, NBA tracking says (1-1, 2,096 crossovers out front, ours measured
// the very same way): the pushes round one peak at 10.5 feet a second each
// second in the middle, past 17 in an eighth of them, past 25 in one of a
// hundred. His weight goes over to that side and back over a good third of a
// second, no jolt: what he sells is how far he goes, not how hard.
//
// So nothing here is a move somebody made, played back. It is worked out for
// each time he takes it across: from how he goes into it and out of it, how
// near his man is, how good his hands are, which side it is on. His path gets
// the turn it was missing; his steps, planned from his path (see
// possession/footsteps.ts), come down where that needs them; he sits into it
// as far as it is hard.

import type { CourtTimeline, Nudge, Track } from "../director.ts";
import {
	bounceOf,
	crossMs,
	liveDribble,
	otherHand,
	rateOf,
} from "../dribbleClock.ts";
import { DOWN } from "../bounce.ts";
import { floorSpotTo } from "../evaluate.ts";
import { COURT_H, rimX, type Pt } from "../geometry.ts";
import { facingOf } from "../learned/dribbleMoves.ts";
import type { Hand } from "../poses.ts";

type Staged = Pick<CourtTimeline, "tracks" | "ball" | "end"> & {
	joins?: { from?: { t: number }; to?: { t: number } };
};

// (How far off his way smoothed over WAY ms either side he is as he comes down
// on that foot, feet: for each foot a second he changes it by, seconds; and to
// the ball's side whatever he does; and as hard as he can, more.)
const WAY = 800;
const WAY_STEP = 80;
const TURNS = 0.1;
const LEANS = 0.3;
const SELLS = 0.42;
// (Behind his back, half as far as he gets in front: he slides the way the ball is, his body
// between it and his man, and sells nothing. NBA tracking, a quarter of a
// second before it is down: .09 to .11 ft over to the ball's side in front of
// him and between his legs, .03 to .06 behind his back.)
const BACK_LEANS = 0.3;
// (A push over and back of a foot is that much of a foot off it.)
const SHOWS = 0.58;
const MOST = 1.35;
const LEAST = 0.12;
// (The foot down before the ball is, his weight on it: his furthest over, ms.
// And over to it and back in so long each, longer the further: pushed no harder
// than men push off one foot, feet a second each second. No longer than from
// one of them to the next, though, one after another - as far as that lets him.
// Fitted to those: a quarter of a second over it, and as hard as film's hardest,
// a third of ours went past 17 and one in eight past 25.)
export const PLANTED = 110;
const OVER = [350, 750] as const;
const PUSHES = 8;
// (As hard as they come, that much further off his way than he always is, feet.)
const HARD = 0.7;
// Whether he works a man: one this near, less the further (feet) - and less
// the quicker he goes (feet a second).
const MAN = [5, 11] as const;
const PACE = [9, 17] as const;
// (None of it flat out, feet a second: nobody on film takes it across so, and
// no push of his has him going any faster than he can.)
const FLAT_OUT = [14, 20] as const;

const falls = (x: number, [a, b]: readonly [number, number]): number => {
	const u = Math.max(0, Math.min(1, (b - x) / (b - a)));
	return u * u * (3 - 2 * u);
};
// A number from 0 to 1 from two others, the same every time.
const luck = (a: number, b: number): number => {
	let h = (Math.imul(a | 0, 0x9e3779b1) ^ Math.imul(b | 0, 0x85ebca6b)) >>> 0;
	h = Math.imul(h ^ (h >>> 15), 0x2c1b3c6d) >>> 0;
	h = Math.imul(h ^ (h >>> 13), 0x297a2d39) >>> 0;
	return ((h ^ (h >>> 16)) >>> 0) / 4294967296;
};

// Each time he takes it across: whose, when it is on the floor, which hand it
// is out of - and whether it is behind his back.
export type Across = {
	pid: number;
	at: number;
	from: Hand;
	beat: number;
	back?: true;
};
export const takenAcross = (tl: Pick<Staged, "tracks" | "ball" | "end">) => {
	// (Its beats read off it as it is now, not kept for it as it will be.)
	const now = { tracks: tl.tracks, ball: tl.ball.slice(), end: tl.end };
	const out: Across[] = [];
	const { ball } = now;
	for (let i = 0; i < ball.length; i++) {
		const s = ball[i]!;
		if (!liveDribble(s)) {
			continue;
		}
		const end = ball[i + 1]?.t0 ?? tl.end;
		if (s.style === "cross") {
			const ms = crossMs(s);
			let from = s.hand ?? "R";
			for (let t = s.t0; t + ms * DOWN < end - 1; t += ms) {
				out.push({
					pid: s.pid,
					at: t + ms * DOWN,
					from,
					beat: ms,
					...(s.move === "back" ? { back: true as const } : {}),
				});
				from = otherHand(from);
			}
			continue;
		}
		const ms = 1000 / rateOf(s);
		for (let t = s.t0 + 1; t < end;) {
			const b = bounceOf(now, i, t);
			if (b.from !== b.to && b.floor >= s.t0 && b.floor < end) {
				out.push({ pid: s.pid, at: b.floor, from: b.from, beat: ms });
			}
			t = Math.max(b.next + 1, t + 50);
		}
	}
	return out.sort((a, b) => a.at - b.at);
};

const spot: Pt = { x: 0, y: 0 };
export const throwsHisWeight = (
	tl: Staged,
	handle: (pid: number) => number | undefined,
	from = -Infinity,
) => {
	const start = Math.max(from, tl.joins?.from?.t ?? -Infinity);
	const till = Math.min(tl.end, tl.joins?.to?.t ?? Infinity);
	const put = new Map<Track, Nudge[]>();
	const all = takenAcross(tl);
	for (const [k, { pid, at, from: hand, back }] of all.entries()) {
		const tr = tl.tracks.get(pid);
		const top = at - PLANTED;
		if (!tr || top - WAY < start || top + WAY > till) {
			continue;
		}
		// (Up off the floor, or doing something else with all of him: that has
		// his weight.)
		if (tr.acts.some((a) => a.t0 < at + OVER[0] && a.t1 > at - OVER[1])) {
			continue;
		}
		const way = wayAt(tr, top);
		if (!way) {
			continue;
		}
		const { x, y, offX, offY, before, after } = way;
		const vx = (before.x + after.x) / 2;
		const vy = (before.y + after.y) / 2;
		const L = Math.hypot(rimX(tr.team) - x, COURT_H / 2 - y);
		const f = facingOf(
			L < 0.5
				? { x: 1, y: 0 }
				: { x: (rimX(tr.team) - x) / L, y: (COURT_H / 2 - y) / L },
			{ x: vx, y: vy },
		);
		// (To the side the ball is on.)
		const side = hand === "R" ? 1 : -1;
		const sx = -f.y * side;
		const sy = f.x * side;
		let near = Infinity;
		for (const o of tl.tracks.values()) {
			if (o.team !== tr.team && o.pid >= 0 && floorSpotTo(o, top, spot)) {
				near = Math.min(near, Math.hypot(spot.x - x, spot.y - y));
			}
		}
		const able = Math.max(0, Math.min(1, ((handle(pid) ?? 0.5) - 0.3) / 0.5));
		const works =
			falls(near, MAN) *
			falls(Math.hypot(vx, vy), PACE) *
			(0.55 + 0.45 * able) *
			(0.45 + 0.75 * luck(pid * 31 + 7, Math.round(at)));
		const sells = (LEANS + SELLS * works) * (back ? BACK_LEANS : 1);
		// (How far off his way he should be there, and how far he is.)
		const wantX = -TURNS * (after.x - before.x) + sx * sells;
		const wantY = -TURNS * (after.y - before.y) + sy * sells;
		let dx = (wantX - offX) / SHOWS;
		let dy = (wantY - offY) / SHOWS;
		const far = Math.hypot(dx, dy);
		if (far < LEAST) {
			continue;
		}
		let gap = Infinity;
		for (const o of [all[k - 1], all[k + 1]]) {
			if (o?.pid === pid) {
				gap = Math.min(gap, Math.abs(o.at - at));
			}
		}
		const goes = Math.min(MOST, far) * falls(Math.hypot(vx, vy), FLAT_OUT);
		if (goes < LEAST) {
			continue;
		}
		const over = Math.min(
			OVER[1],
			Math.max(OVER[0], Math.min(gap, 1000 * Math.sqrt((6 * goes) / PUSHES))),
		);
		const kept = Math.min(goes, (PUSHES * (over / 1000) ** 2) / 6) / far;
		dx *= kept;
		dy *= kept;
		const hard = wantX * sx + wantY * sy - LEANS;
		let list = put.get(tr);
		if (!list) {
			list = [];
			put.set(tr, list);
		}
		list.push({
			t0: top - over,
			t1: top + over,
			dx,
			dy,
			ramp: over,
			// (Flat out he never sits down into it.)
			thrown:
				Math.max(0, Math.min(1, hard / HARD)) * falls(Math.hypot(vx, vy), PACE),
		});
	}
	for (const [tr, list] of put) {
		tr.nudges = [...(tr.nudges ?? []), ...list].sort((a, b) => a.t0 - b.t0);
	}
};
// Where he is at t, how far off his way smoothed over WAY either side, and how
// he goes into it and out of it (feet a second).
const wayAt = (tr: Track, t: number) => {
	const n = Math.round(WAY / WAY_STEP);
	let sx = 0;
	let sy = 0;
	let all = 0;
	let x = 0;
	let y = 0;
	const at: Pt[] = [];
	for (let k = -n; k <= n; k++) {
		if (!floorSpotTo(tr, t + k * WAY_STEP, spot)) {
			return undefined;
		}
		at.push({ x: spot.x, y: spot.y });
		const w = 1 - Math.abs(k) / n;
		sx += w * spot.x;
		sy += w * spot.y;
		all += w;
		if (k === 0) {
			({ x, y } = spot);
		}
	}
	const going = (a: number, b: number): Pt => {
		const s = ((b - a) * WAY_STEP) / 1000;
		return {
			x: (at[b + n]!.x - at[a + n]!.x) / s,
			y: (at[b + n]!.y - at[a + n]!.y) / s,
		};
	};
	return {
		x,
		y,
		offX: x - sx / all,
		offY: y - sy / all,
		before: going(-7, -3),
		after: going(3, 7),
	};
};

// How far into it he is at t (0 to 1), for how low he sits and how far over
// his chest is: down into it before he is all the way over, down in it till he
// is pushed off and away, up out of it as he goes.
const SITS = [560, 280, 640] as const;
export const thrownAt = (list: Track["nudges"], t: number): number => {
	let most = 0;
	if (!list) {
		return 0;
	}
	for (const n of list) {
		if (n.t0 > t + SITS[0]) {
			break;
		}
		if (n.thrown === undefined || n.t1 < t - SITS[2]) {
			continue;
		}
		const since = t - (n.t0 + n.t1) / 2;
		const u = Math.max(
			0,
			Math.min(
				1,
				since < 0 ? 1 + since / SITS[0] : 1 - (since - SITS[1]) / SITS[2],
			),
		);
		most = Math.max(most, n.thrown * u * u * (3 - 2 * u));
	}
	return most;
};
