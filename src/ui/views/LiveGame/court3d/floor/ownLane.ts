// UP HIS OWN SIDE OF IT. The lanes the director sends the men up the floor in,
// off a ball won live, go by where he had them - and the shot played on the
// floor leaves each of them up to 15 ft from there. So one in four ran across
// the others to a lane on the far side, and the rest were late out to theirs: a
// second after a board or a steal four of the five in one strip 15 ft across
// 73% of the time (NBA 46), and two after it 55 (21).
//
// NBA men go up the side they are on: of those 9 ft and more off the middle as
// it is won, 19 in 20 are on that side still 3 s on, seven in eight of those 4
// to 9 ft off - and they are on their way out to it as they set off (81
// SportVU games of 2015-16, 4,658 defensive boards). So his lane is as wide as
// the director has it, on his own side of the floor, from where he really is as
// he is off - and over to where the director has him once over half court.
// Tools: /mnt/project-files/threads/faster-breaks/ (bunch.py, side.py, latv.py).
import { COURT_H, COURT_W, type Pt } from "../geometry.ts";

// (On a side of it from this far off the middle, ft: less, the director's.)
const LANE_OWN = 4;
// Out in it this far (ft) on up the floor.
const LANE_OUT = 18;
// Over to where the director has him in the last so many feet up it to there,
// or to this far from the rim - by the time the ball is next his at the latest:
// so long over it, and there so long before it (ms).
const LANE_OVER = 16;
const LANE_DEEP = 20;
const LANE_BALL = 1600;
const LANE_READY = 300;
// Not beside another: of two no farther than this (ft) apart up it, one out
// wide, the other inside him.
const LANE_NEXT = 9;
const LANE_WIDE = 19;
const LANE_INSIDE = 10;
const LANE_APART = 5;
// (The director's way looked along so far on, so often, ms.)
const LANE_LOOK = 7000;
const STEP = 50;

const ease = (u: number) => u * u * (3 - 2 * u);

export type Lane = { side: number; x: number; wide: number };

// His way up the floor from `from` on, off at `P` then, where the director has
// him going `at` - his lane put with the rest's (`laned`) - and when he is back
// on the director's (`till`).
export const laneOn = (
	at: (t: number) => Pt,
	from: number,
	P: Pt,
	// (The rim of the end the ball was won at.)
	rimX: number,
	// (When the ball is next his - or he has to be where the director has him.)
	ball: number,
	laned: Lane[],
): { at: (t: number) => Pt; till: number } => {
	const mid = COURT_H / 2;
	const out = (q: Pt) => Math.abs(COURT_W - rimX - q.x);
	const x0 = at(from).x;
	// (The director's: how wide, and on which side, up to half court - and how
	// far up it he goes.)
	let wide = 0;
	let his = 1;
	let deep = Infinity;
	for (let t = from; t < from + LANE_LOOK; t += STEP) {
		const q = at(t);
		if (out(q) >= COURT_W / 2 - 5 && Math.abs(q.y - mid) > wide) {
			wide = Math.abs(q.y - mid);
			his = Math.sign(q.y - mid);
		}
		deep = Math.min(deep, out(q));
	}
	const there = Math.max(LANE_DEEP, deep + 0.5);
	const off = P.y - mid;
	const side = Math.abs(off) > LANE_OWN ? Math.sign(off) : his;
	wide = Math.max(wide, Math.min(LANE_WIDE, side * off));
	if (
		laned.some(
			(l) =>
				l.side === side &&
				Math.abs(l.wide - wide) < LANE_APART &&
				Math.abs(l.x - P.x) < LANE_NEXT,
		)
	) {
		wide = wide > (LANE_WIDE + LANE_INSIDE) / 2 ? LANE_INSIDE : LANE_WIDE;
	}
	laned.push({ side, x: P.x, wide });
	const lane = mid + side * wide;
	const over = (t: number, q: Pt) =>
		Math.max(
			1 - (out(q) - there) / LANE_OVER,
			1 - (ball - LANE_READY - t) / LANE_BALL,
		);
	let till = from;
	while (over(till, at(till)) < 1) {
		till += STEP;
	}
	return {
		at: (t) => {
			const q = at(t);
			if (t < from || t >= till) {
				return q;
			}
			// (Out as he sets off, and in it by the end of that.)
			const yet = Math.max(0, 1 - Math.abs(q.x - x0) / LANE_OUT);
			const y = lane + (P.y - lane) * yet * yet;
			const w = ease(Math.max(0, Math.min(1, over(t, q))));
			return { x: q.x, y: y + (q.y - y) * w };
		},
		till,
	};
};
