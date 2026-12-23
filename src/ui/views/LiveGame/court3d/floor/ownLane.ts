// UP HIS OWN LANE. The lanes the director sends the men up the floor in, off a
// ball won live, go by where he had them - and the shot played on the floor
// leaves each of them up to 15 ft from there, going some way of his own. So
// each takes his lane as he sets off, from where he really is and how he is
// going then, the way NBA men do:
//
// - WHICH LANE (LANE): where across the floor he is as he crosses half court
//   goes by where he was as he set off and how he was going across it - where
//   that would have him 1.3 s on (LANE_LEAD) says half of it, twice what where
//   he stood does - and by how many are ahead of him: the first two up it out
//   wide, the last up the middle. The man with it the same, 1.8 s on, a
//   little less wide (12 ft off the middle at the median).
// - AND ONE THE OTHERS LEFT (LANE_SHARE): each of them on his own that way,
//   and four of the five would go over half in a strip 15 ft wide on 24 trips
//   in 100. They do on 8, and are 36 ft side to side, not 32: whoever goes
//   later goes where there is room, of the lanes a man set off so might take.
// - THE WAY THERE: on a line to it, more of it early (LANE_BOW).
// - AND ON UP IT: over half court he stays in it - 22 ft off the middle at
//   half court is 22 a second and two seconds on, 17 is 17, 11 is 11. Ours
//   came in off it for where the director had them, across each other.
//
// (81 SportVU games of 2015-16, 20,531 men and 5,362 with the ball, off a
// board or a steal. Tools: /mnt/project-files/threads/fast-break-lanes/.)
import { COURT_H, COURT_W, type Pt } from "../geometry.ts";
import { readAt } from "../runOut.ts";

const LANE_LEAD = 1.3;
const LANE_LEAD_BALL = 1.8;
// (NBA men are on their way out to it before the ball is had; ours come to it
// off the glass or off their men, going this much less across the floor, out
// from the middle, as they set off - ft/s, the rest and the man with it.)
const LANE_YET = 2;
const LANE_YET_BALL = 2.3;
const LANE_Z = [0, 3, 6, 10, 14, 18, 24] as const;
const LANE_AT = [0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95] as const;
// [who][where he is headed, feet off the middle: LANE_Z][percentile: LANE_AT]
// (feet off the middle at half court on that side, less than nothing: over on
// the other)
// prettier-ignore
const LANE = [
	// first two
	[
		[-16.1, -13.2, -5.5, 0, 5.5, 13.2, 16.1],
		[-14.1, -8.7, -0.9, 3.8, 11.4, 17, 18.9],
		[-7.3, -2, 3.6, 9.2, 15.5, 18.6, 20.1],
		[-1.2, 4.1, 9.3, 14.8, 18.5, 20.5, 21.4],
		[6.1, 10.2, 14.4, 18.1, 20.4, 21.6, 22.2],
		[9.9, 13.2, 17, 19.9, 21.4, 22.5, 23],
		[14.7, 16.7, 19.3, 21.3, 22.6, 23.3, 23.6],
	],
	// third
	[
		[-13.1, -9, -3.7, 0, 3.7, 9, 13.1],
		[-10.7, -6.8, -0.7, 2.9, 8, 14.2, 17.5],
		[-7.3, -2.5, 1.8, 6.4, 13.6, 18, 19.7],
		[-5.3, 1.2, 7.1, 13.2, 18.1, 20.2, 21.2],
		[0.3, 4.1, 10.3, 16.7, 20, 21.5, 22.1],
		[4.2, 9, 14.8, 18.7, 21.1, 22.3, 22.7],
		[9.3, 13.2, 17.2, 20.5, 22.2, 23.1, 23.6],
	],
	// last
	[
		[-12.4, -7.8, -3.1, 0, 3.1, 7.8, 12.4],
		[-8.3, -5.1, -1, 1.8, 5.3, 10.2, 13.5],
		[-7.6, -3.1, 0.8, 4.1, 9.3, 15.3, 17.8],
		[-5.7, -0.5, 4.1, 9.9, 16.2, 19.5, 20.9],
		[-2.2, 2.2, 7.8, 15, 19.3, 21.1, 22],
		[2.8, 5.6, 11.4, 18.1, 20.8, 22.1, 22.7],
		[2.4, 7.4, 13.2, 18.7, 21.8, 22.9, 23.5],
	],
	// holder
	[
		[-16.2, -12.3, -5.8, 0, 5.8, 12.3, 16.2],
		[-12.1, -9, -1.4, 2.4, 9.3, 15.4, 18.1],
		[-9.5, -4, 1.2, 6.7, 12.5, 17.1, 18.8],
		[-9.9, -1.9, 4.8, 10.6, 15.6, 18.4, 19.8],
		[-2.2, 2.7, 8.1, 13.3, 16.9, 19.2, 20.4],
		[2.8, 6.7, 11.2, 15.6, 18.3, 20.3, 21.1],
		[7.7, 10.8, 14.9, 17.7, 19.9, 21.3, 22],
	],
] as const;
// (How much more of the way out to it is early: 0, none.)
const LANE_BOW = 1;
// (Out in it over this far (ft) at the least, set off however near half court.)
const LANE_OUT = 18;
// The lanes he picks from, so many of even odds for a man set off so. One that
// goes over half court as one gone already does is this much less likely, less
// and less so to this far (ft) from it - and one that takes him this close (ft)
// by him on the way, looked along so often (ms).
const LANE_PICKS = 10;
const LANE_SHARE = 0.85;
const LANE_ROOM = 18;
const LANE_BUMP = 0.95;
const LANE_CLEAR = 9;
const LANE_SEE = 200;
// What he is off where the director has him up it by, and off how he has him
// going, as he sets off, made up over this long at the least and the most
// (ms): as long as it takes at this much more or less pace on the way
// (ft/s), picked up this fast (ft/s2) - a way up it he can run, so he is not
// after a spot he is a second behind all the way, cutting off his lane to it.
const LANE_CATCH_UP = 1500;
const LANE_CATCH_MOST = 4000;
const LANE_CATCH_PACE = 5;
const LANE_GO = 35;
// No floor to play it on from there, the director's to the end: over to where
// he has him in the last so many feet up it to there, or to this far from the
// rim - by the time the ball is next his at the latest: so long over it, and
// there so long before it (ms). Longer if it is farther over than he runs in
// that: so many feet up it, so many ms, a foot of it. And a lane that far (ft)
// over from there is one he does not take.
const LANE_OVER = 16;
const LANE_DEEP = 20;
const LANE_BALL = 1600;
const LANE_READY = 300;
const LANE_OVER_FT = 1.4;
const LANE_BALL_FT = 90;
const LANE_FAR_OVER = 48;
// (The floor's from then on: back over to where the director has him, if it
// is not after all, no quicker than this, ms a foot.)
const LANE_BACK = 90;
// (The director's way looked along so far on, so often, ms.)
const LANE_LOOK = 7000;
const STEP = 50;

const ease = (u: number) => u * u * (3 - 2 * u);
// (1 at nothing to 0 at `far` and on.)
const near = (d: number, far: number) => {
	const left = d < far ? 1 - (d / far) * (d / far) : 0;
	return left * left;
};

// A man gone up his lane: where he is on the way, and where across it (y) his lane is.
export type Lane = { at: (t: number) => Pt; y: number };

// Where across the floor (feet off the middle, on the side he is on) an NBA
// man `off` it as he sets off, going across it `v` ft/s (out: more than
// nothing), crosses half court: with `ahead` of the other three farther up it,
// or with the ball - `u` of the way from the one farthest over the other way
// to the widest.
export const laneOff = (
	off: number,
	v: number,
	ahead: number | "ball",
	u: number,
): number => {
	const out = (off || v) < 0 ? -1 : 1;
	const z =
		off +
		(ahead === "ball"
			? (v + out * LANE_YET_BALL) * LANE_LEAD_BALL
			: (v + out * LANE_YET) * LANE_LEAD);
	const side = z < 0 ? -1 : 1;
	const rows =
		LANE[ahead === "ball" ? 3 : ahead <= 1 ? 0 : ahead === 2 ? 1 : 2]!;
	return (
		side *
		readAt(
			rows.map((row) => readAt(row, (i) => LANE_AT[i]!, side < 0 ? 1 - u : u)),
			(i) => LANE_Z[i]!,
			side * z,
		)
	);
};

// His way up the floor from `from` on, off at `P` then going `V`, where the
// director has him going `at` - his lane put with the rest's (`laned`) - and
// when he is back on the director's (`till`).
export const laneOn = (
	at: (t: number) => Pt,
	from: number,
	P: Pt,
	V: Pt,
	// (The rim of the end the ball was won at.)
	rimX: number,
	who: {
		ahead: number | "ball";
		// (Which of his lanes, 0 to 1 by their odds.)
		u: number;
		// (When the ball is next his over half court - or he has to be where
		// the director has him - and when the floor next plays, from wherever
		// they all are.)
		ball: number;
		next: number;
	},
	laned: Lane[],
): { at: (t: number) => Pt; till: number } => {
	const mid = COURT_H / 2;
	const out = (q: Pt) => Math.abs(COURT_W - rimX - q.x);
	const half = COURT_W / 2 - 5.25;
	const p0 = at(from);
	const dir = rimX < COURT_W / 2 ? 1 : -1;
	const far = Math.max(LANE_OUT, out(P) - half);
	const side = P.y < mid ? -1 : 1;
	// (Up it as the director has him, from where he really is and how he is
	// going.)
	const e0 = P.x - p0.x;
	const v0 = V.x - ((at(from + STEP).x - p0.x) / STEP) * 1000;
	const make = Math.min(
		LANE_CATCH_MOST,
		Math.max(
			LANE_CATCH_UP,
			((4 * Math.abs(v0)) / LANE_GO) * 1000,
			((1.5 * Math.abs(e0)) / LANE_CATCH_PACE) * 1000,
		),
	);
	const upAt = (t: number): number => {
		const x = at(t).x;
		const u = (t - from) / make;
		return u >= 1
			? x
			: x + e0 * (1 - ease(u)) + ((v0 * make) / 1000) * u * (1 - u) * (1 - u);
	};
	const inLane = (lane: number, x: number): number => {
		const f = Math.max(0, Math.min(1, ((x - P.x) * dir) / far));
		return P.y + (lane - P.y) * f * (1 + LANE_BOW * (1 - f));
	};
	const played = who.next < Infinity;
	const seen = played ? who.next : from + LANE_LOOK / 2;
	const ways: { x: number; gone: Pt[] }[] = [];
	for (let t = from + LANE_SEE; t <= seen && laned.length > 0; t += LANE_SEE) {
		ways.push({ x: upAt(t), gone: laned.map((l) => l.at(t)) });
	}
	// (How far up it the director has him go, and where he is across it there.)
	let deep = Infinity;
	let to = 0;
	for (
		let t = from;
		!played && t < from + LANE_LOOK && t < who.ball;
		t += STEP
	) {
		const q = at(t);
		if (out(q) < deep - 0.5) {
			deep = out(q);
			to = q.y;
		}
	}
	const there = Math.max(LANE_DEEP, deep + 0.5);
	const picks: { y: number; odds: number }[] = [];
	let all = 0;
	for (let i = 0; i < LANE_PICKS; i++) {
		const y =
			mid +
			side *
				laneOff(
					side * (P.y - mid),
					side * V.y,
					who.ahead,
					(i + 0.5) / LANE_PICKS,
				);
		let odds = played ? 1 : 0.02 + near(Math.abs(y - to), LANE_FAR_OVER);
		for (const [k, l] of laned.entries()) {
			let clear = Infinity;
			for (const w of ways) {
				const o = w.gone[k]!;
				clear = Math.min(clear, Math.hypot(o.x - w.x, o.y - inLane(y, w.x)));
			}
			odds *=
				(1 - LANE_SHARE * near(Math.abs(y - l.y), LANE_ROOM)) *
				(1 - LANE_BUMP * near(clear, LANE_CLEAR));
		}
		picks.push({ y, odds });
		all += odds;
	}
	let left = who.u * all;
	let lane = picks.at(-1)!.y;
	for (const { y, odds } of picks) {
		left -= odds;
		if (left < 0) {
			lane = y;
			break;
		}
	}
	const own = (t: number): Pt => {
		const x = upAt(t);
		return { x, y: inLane(lane, x) };
	};
	laned.push({ at: own, y: lane });
	if (played) {
		const q = at(who.next);
		const back = Math.max(
			STEP,
			Math.abs(inLane(lane, upAt(who.next)) - q.y) * LANE_BACK,
		);
		return {
			at: (t) => {
				const q = at(t);
				if (t < from || t >= who.next + back) {
					return q;
				}
				const x = upAt(t);
				const y = inLane(lane, x);
				const w = ease(Math.max(0, (t - who.next) / back));
				return { x: x + (q.x - x) * w, y: y + (q.y - y) * w };
			},
			till: who.next + back,
		};
	}
	const gap = Math.abs(lane - to);
	const over = (t: number, q: Pt) =>
		Math.max(
			1 - (out(q) - there) / Math.max(LANE_OVER, gap * LANE_OVER_FT),
			1 - (who.ball - LANE_READY - t) / Math.max(LANE_BALL, gap * LANE_BALL_FT),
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
			const x = upAt(t);
			const y = inLane(lane, x);
			const w = ease(Math.max(0, Math.min(1, over(t, q))));
			return { x: x + (q.x - x) * w, y: y + (q.y - y) * w };
		},
		till,
	};
};
