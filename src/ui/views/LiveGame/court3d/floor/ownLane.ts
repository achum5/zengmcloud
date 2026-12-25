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
import { BRING_FROM, bringWay } from "../bringWay.ts";
import { readAt } from "../runOut.ts";
import { overPace } from "../upFloor.ts";

const LANE_LEAD = 1.3;
const LANE_LEAD_BALL = 1.8;
// (NBA men are on their way out to it before the ball is had; ours come to it
// off the glass or off their men, 1 to 2 ft/s less of it, and 2 ft closer
// together. So he sets off as if going this much more out from the middle,
// ft/s, the rest and the man with it: as wide at half court as they are.)
const LANE_YET = 3.8;
const LANE_YET_BALL = 3.5;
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
// UP TO A PLACE OF HIS OWN off a live ball on his side of the floor, how much of
// the way across to it he has come by how much of the way up (ACROSS_AT): out to
// it, most of it at once; in to it, only as he gets there. 11,366 NBA men from
// the board till the ball was at 38 ft, 65 in 100 of them going out and 16 in.
// (Ours went both the one way, LANE_BOW: out late, and in from the sideline at
// once.)
const ACROSS_AT = [0, 0.05, 0.15, 0.25, 0.35, 0.45, 0.55, 0.65, 0.75, 0.85, 1];
const ACROSS_OUT = [0, 0.2, 0.4, 0.54, 0.66, 0.75, 0.83, 0.89, 0.94, 0.97, 1];
const ACROSS_IN = [0, 0, 0.01, 0.06, 0.12, 0.19, 0.28, 0.38, 0.51, 0.66, 1];
// (Going after it he is this long (ms) behind it all the way across: so it goes
// across that much sooner than he is to.)
const ACROSS_SOON = 400;
// (Out in it over this far (ft) at the least, set off however near half court.)
const LANE_OUT = 18;
// The lanes he picks from, so many of even odds for a man set off so. One that
// goes over half court as one gone already does is this much less likely, less
// and less so to this far (ft) from it - so is one that takes him this close
// (ft) by him on the way, looked along so often (ms). And for each man past the
// first gone up that side of the floor, one on that side is this much as
// likely: ours come off a shot four or five to a side 33 times in 100, NBA men
// 21, and 14 as they cross half court.
const LANE_PICKS = 10;
const LANE_SHARE = 0.92;
const LANE_ROOM = 22;
const LANE_BUMP = 0.95;
const LANE_SIDE = 0.6;
const LANE_CLEAR = 9;
// WHERE HE IS TO BE as the ball comes to 38 ft, all five of them as one NBA
// five was (../runFives.ts): there as it is, going as fast through it as NBA men
// did - so much more for each foot he is from the baseline yet, and for each
// ft/s he has gone on the way, no more than PLACE_MOST - and on, slowing, up to
// a foot in so many of what is left (PLACE_LEFT); no more than PLACE_RUN on the
// way, and once the floor plays - no later than PLACE_PAST on (ms) - over to
// where the director has him in this long, or this long a foot (ms).
// Across it that spot or one as near it as this (ft), each this many feet off
// it e times less likely, that is clear of the others on the way and the ball
// can be got to. (They all pulled up at it: at 9 ft/s at the most, NBA men 25
// ft from the baseline 8 to 13, 45 ft from it 12 to 17, and a second later
// ours were 3 ft behind.)
const PLACE_ON = { least: -9.4, foot: 0.22, pace: 1.2 };
const PLACE_MOST = 16;
// (Off up it with a push - `push` - he is at that pace in this long, s.)
const PUSH_OVER = 0.5;
const PLACE_LEFT = 11;
const PLACE_RUN = 17;
const PLACE_OVER = 2600;
const PLACE_PAST = 1500;
// (With the whole floor to go up, off a basket: no more than this on the way,
// and on there longer. The floor played it 1 to 4 s after a third of the time,
// and they had gone clear across it to the director's spots by then.)
const EARLY_RUN = 13;
const EARLY_PAST = 4000;
const PLACE_BACK = 170;
const PLACE_BY = 5;
const PLACE_NEAR = 0.5;
const LANE_SEE = 200;
// (And one the ball would have to get to him in, or from him, faster than this
// (ft/s): the time it is in the air is the director's. NBA passes off a change
// of ball, 5% over 45.)
const LANE_PASS = 38;
// What he is off where the director has him up it by, and off how he has him
// going, as he sets off, made up over this long at the least and the most
// (ms): as long as it takes at this much more or less pace on the way
// (ft/s), picked up this fast (ft/s2) - a way up it he can run, so he is not
// after a spot he is a second behind all the way, cutting off his lane to it.
const LANE_CATCH_UP = 1500;
const LANE_CATCH_MOST = 4000;
const LANE_CATCH_PACE = 5;
const LANE_GO = 35;
// (No more than this off how he has him going, ft/s: over a cut in it.)
const LANE_OFF_MOST = 25;
// No floor to play it on from there, the director's to the end: over to his way
// of getting there in the last so many feet up it, or to this far from the rim -
// by the time the ball is next his at the latest: so long over it, and there so
// long before it (ms).
const LANE_OVER = 16;
const LANE_DEEP = 20;
const LANE_BALL = 1600;
const LANE_READY = 300;
// (The floor's from then on: back over to where the director has him, if it
// is not after all, no quicker than this, ms a foot.)
const LANE_BACK = 90;
// (On up his lane this long past it, ms.)
const LANE_PAST = 700;
// (The director's way looked along so far on, so often, ms.)
const LANE_LOOK = 7000;
const STEP = 50;
// (The rim, from the baseline, ft.)
const RIM_IN = 5.25;

const ease = (u: number) => u * u * (3 - 2 * u);
// (1 at nothing to 0 at `far` and on.)
const near = (d: number, far: number) => {
	const left = d < far ? 1 - (d / far) * (d / far) : 0;
	return left * left;
};

// A man gone up his lane: where he is on the way, and where across it (y) his lane is.
export type Lane = { at: (t: number) => Pt; y: number };

// A pass with him at one end of it: when, where the other end is, how long it is
// in the air (ms), and how much sooner than that it could be let go (`sooner`).
export type LanePass = { t: number; other: Pt; ms: number; sooner: number };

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
		// (With the ball, which way up it - ../bringWay.ts - and how fast he goes
		// on over half court with it - ../upFloor.ts - each 0 to 1.)
		brings?: { way: number; pace: number };
		// (When the ball is next his over half court - or he has to be where
		// the director has him - and when the floor next plays, from wherever
		// they all are; or, if it never does, when he is at his place.)
		ball: number;
		next: number;
		passes: LanePass[];
		// (Where he is to be as the ball comes, and when that is.)
		place?: { P: Pt; t: number };
		// (Out in it by this much of the way there, not by half court.)
		early?: number;
		// (Off up it with a push, ft/s: he is going at that in PUSH_OVER.)
		push?: number;
	},
	laned: Lane[],
): { at: (t: number) => Pt; till: number } => {
	const mid = COURT_H / 2;
	const out = (q: Pt) => Math.abs(COURT_W - rimX - q.x);
	const half = COURT_W / 2 - RIM_IN;
	const p0 = at(from);
	const dir = rimX < COURT_W / 2 ? 1 : -1;
	const far = Math.max(
		LANE_OUT,
		who.place && who.early !== undefined
			? who.early * Math.abs(who.place.P.x - P.x)
			: Math.min(
					out(P) - half,
					who.place ? Math.abs(who.place.P.x - P.x) : Infinity,
				),
	);
	const side = P.y < mid ? -1 : 1;
	// (Up it as the director has him, from where he really is and how he is
	// going.)
	const e0 = P.x - p0.x;
	const v0 = Math.max(
		-LANE_OFF_MOST,
		Math.min(LANE_OFF_MOST, V.x - ((at(from + STEP).x - p0.x) / STEP) * 1000),
	);
	const make = Math.min(
		LANE_CATCH_MOST,
		Math.max(
			LANE_CATCH_UP,
			((4 * Math.abs(v0)) / LANE_GO) * 1000,
			((1.5 * Math.abs(e0)) / LANE_CATCH_PACE) * 1000,
		),
	);
	const { place } = who;
	const comes = place ? Math.max(0.3, (place.t - from) / 1000) : 0;
	// (Never back to it: level with where he is, if it is behind him.)
	const go = place
		? Math.min(
				(who.early === undefined ? PLACE_RUN : EARLY_RUN) * comes,
				Math.max(0, (place.P.x - P.x) * dir),
			)
		: 0;
	const pace = go / Math.max(1, comes);
	const left = place ? Math.abs((dir > 0 ? COURT_W : 0) - P.x - dir * go) : 0;
	const on = Math.max(
		0,
		Math.min(
			PLACE_MOST,
			2.5 * pace,
			place && who.brings
				? overPace(pace, who.brings.pace, Math.abs(place.P.y - mid))
				: PLACE_ON.least + PLACE_ON.foot * left + PLACE_ON.pace * pace,
		),
	);
	const going = Math.max(0, V.x * dir);
	const pushed = Math.max(0, (who.push ?? 0) - going);
	const v1 = Math.min((3 * go) / Math.max(1, comes), going + pushed);
	// (What he is behind it by, coming to that.)
	const comingTo = (s: number): number => {
		const u = Math.min(1, s / PUSH_OVER);
		return pushed * PUSH_OVER * (u - (u * u) / 2) * (1 - ease(s / comes));
	};
	const past = (s: number) =>
		P.x + dir * (go + (on * s) / (1 + (s * PLACE_LEFT) / (left + 1)));
	// (On past it at his own pace till the floor plays, if that is soon; then
	// over to where the director has him, no quicker than he can run it.)
	const off = place
		? Math.max(
				place.t,
				Math.min(
					who.next,
					place.t + (who.early === undefined ? PLACE_PAST : EARLY_PAST),
				),
			)
		: who.next;
	// (Not back toward it while he can see it coming: see LANE_PAST.)
	const turns = Math.max(
		off,
		Math.min(off + LANE_PAST, who.ball - LANE_READY - PLACE_OVER),
	);
	const over = place
		? Math.max(
				STEP,
				Math.min(
					Math.max(
						PLACE_OVER,
						...[0, PLACE_OVER].map(
							(ms) =>
								Math.abs(
									at(turns + ms).x - past((turns + ms - place.t) / 1000),
								) * PLACE_BACK,
						),
					),
					who.ball - LANE_READY - turns,
				),
			)
		: 0;
	const upAt = (t: number): number => {
		const x = at(t).x;
		if (place) {
			const s = (t - from) / 1000;
			if (s < comes) {
				const u = Math.max(0, s / comes);
				return (
					P.x +
					dir *
						(go * ease(u) +
							comes * (v1 * u * (1 - u) * (1 - u) - on * u * u * (1 - u)) -
							comingTo(Math.max(0, s)))
				);
			}
			const by = past(s - comes);
			return by + (x - by) * ease(Math.max(0, Math.min(1, (t - turns) / over)));
		}
		const u = (t - from) / make;
		return u >= 1
			? x
			: x + e0 * (1 - ease(u)) + ((v0 * make) / 1000) * u * (1 - u) * (1 - u);
	};
	const soon = place && who.early === undefined ? ACROSS_SOON : 0;
	const inLane = (lane: number, x: number): number => {
		if (place && who.early === undefined && (lane - mid) * (P.y - mid) > 0) {
			return (
				P.y +
				(lane - P.y) *
					readAt(
						(lane - P.y) * side > 0 ? ACROSS_OUT : ACROSS_IN,
						(i) => ACROSS_AT[i]!,
						((x - P.x) * dir) / Math.max(LANE_OUT, go),
					)
			);
		}
		const f = Math.max(0, Math.min(1, ((x - P.x) * dir) / far));
		return P.y + (lane - P.y) * f * (1 + LANE_BOW * (1 - f));
	};
	// (Up a lane of his own then, or to a place of his own - what is next his from
	// there the floor's or not.)
	const played = who.next < Infinity || place !== undefined;
	const seeTo = who.next < Infinity ? who.next : off;
	// (Nothing to play from there: the lane that has him where the director has
	// him by then - in at the rim, as he gets that near it. How far up it.)
	let deep = Infinity;
	let lane = P.y;
	if (played) {
		const ways: { x: number; y: (lane: number) => number; gone: Pt[] }[] = [];
		for (
			let t = from + LANE_SEE;
			t <= seeTo && laned.length > 0;
			t += LANE_SEE
		) {
			const ahead = upAt(t + soon);
			ways.push({
				x: upAt(t),
				y: (y) => inLane(y, ahead),
				gone: laned.map((l) => l.at(t)),
			});
		}
		const picks: { y: number; odds: number }[] = [];
		let all = 0;
		for (let i = 0; i < LANE_PICKS; i++) {
			const u = (i + 0.5) / LANE_PICKS;
			const by = PLACE_BY * (2 * u - 1);
			const y = place
				? Math.max(1.5, Math.min(COURT_H - 1.5, place.P.y + by))
				: mid + side * laneOff(side * (P.y - mid), side * V.y, who.ahead, u);
			let odds = place ? Math.exp(-Math.abs(by) / PLACE_NEAR) : 1;
			let same = 0;
			for (const [k, l] of laned.entries()) {
				if (!place && (l.y - mid) * (y - mid) > 0) {
					same += 1;
					odds *= same > 1 ? LANE_SIDE : 1;
				}
				let clear = Infinity;
				for (const w of ways) {
					const o = w.gone[k]!;
					clear = Math.min(clear, Math.hypot(o.x - w.x, o.y - w.y(y)));
				}
				odds *=
					(place ? 1 : 1 - LANE_SHARE * near(Math.abs(y - l.y), LANE_ROOM)) *
					(1 - LANE_BUMP * near(clear, LANE_CLEAR));
			}
			for (const b of who.passes) {
				const x = upAt(b.t);
				const far = Math.hypot(
					b.other.x - x,
					b.other.y - inLane(y, upAt(b.t + soon)),
				);
				const pace = (far / Math.max(1, b.ms)) * 1000;
				if (pace > LANE_PASS) {
					const slow = (LANE_PASS / pace) * (LANE_PASS / pace);
					odds *= slow * slow * slow * slow;
				}
			}
			picks.push({ y, odds });
			all += odds;
		}
		let left = who.u * all;
		for (const { y, odds } of picks) {
			lane = y;
			left -= odds;
			if (left < 0) {
				break;
			}
		}
	} else {
		for (let t = from; t < from + LANE_LOOK && t < who.ball; t += STEP) {
			const q = at(t);
			if (out(q) < deep - 0.5) {
				if (deep > LANE_DEEP) {
					lane = q.y;
				}
				deep = out(q);
			}
		}
	}
	// (Bringing it, not dead straight up it: the way one of theirs did, through
	// his place - see ../bringWay.ts.)
	const depthOf = (x: number) => (dir > 0 ? COURT_W - x : x) - RIM_IN;
	const way =
		place && who.brings
			? bringWay(lane, depthOf(place.P.x), on, who.brings.way)
			: undefined;
	// (Into it from here.)
	const into = Math.max(LANE_OUT, depthOf(P.x) - BRING_FROM);
	const own = (t: number): Pt => {
		const x = upAt(t + soon);
		let y = inLane(lane, x);
		if (way) {
			const f = Math.max(0, Math.min(1, ((x - P.x) * dir) / into));
			y += (way(depthOf(x)) - lane) * ease(f);
		}
		return { x: upAt(t), y };
	};
	laned.push({ at: own, y: lane });
	if (played) {
		// (On up his lane a while past it: he sees that far ahead, and one off
		// back to where the director has him then was cutting the corner to it
		// already.)
		const last = off + LANE_PAST;
		const back = Math.max(
			STEP,
			Math.abs(inLane(lane, upAt(last)) - at(last).y) * LANE_BACK,
		);
		// (There for the ball, if it is his before that.)
		const ends = Math.max(from, Math.min(last, who.ball - LANE_READY - back));
		return {
			at: (t) => {
				const q = at(t);
				if (t < from || t >= ends + back) {
					return q;
				}
				const { x, y } = own(t);
				const w = ease(Math.max(0, (t - ends) / back));
				return { x: x + (q.x - x) * w, y: y + (q.y - y) * w };
			},
			till: ends + back,
		};
	}
	const there = Math.max(LANE_DEEP, deep + 0.5);
	const across = (t: number, q: Pt) =>
		Math.max(
			1 - (out(q) - there) / LANE_OVER,
			1 - (who.ball - LANE_READY - t) / LANE_BALL,
		);
	let till = from;
	while (across(till, at(till)) < 1) {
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
			const w = ease(Math.max(0, Math.min(1, across(t, q))));
			return { x: x + (q.x - x) * w, y: y + (q.y - y) * w };
		},
		till,
	};
};
