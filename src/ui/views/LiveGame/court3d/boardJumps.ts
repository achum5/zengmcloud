import {
	ARM_LONG,
	handOnto,
	lowerBy,
	PALM,
	type RunUp,
	runsUpTo,
	startsFor,
	standsAt,
	UP_MOST,
} from "./blocks.ts";
import { GRAVITY } from "./bounce.ts";
import { carriesOn } from "./chaseDown.ts";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { runSpotOf, shownAt } from "./evaluate.ts";
import { handsFor, standing, type Taking } from "./fight.ts";
import { upAgain } from "./floor/inGame.ts";
import { COURT_H, COURT_W, type Pt, type Pt3 } from "./geometry.ts";
import {
	type AnimName,
	type Body,
	bodyOf,
	releaseAt,
	standingReach,
} from "./poses.ts";
import { along, ballTo, goingAt, layRuns } from "./poster.ts";
import type { RatingKey } from "./ratings.ts";
import {
	beatOf,
	goesUp,
	handUp,
	heldOff,
	howHigh,
	type Near,
} from "./upForIt.ts";

// UP FOR A BALL HE CAN GET TO. Off the rim a miss is anybody's who can have a hand
// on it, and nobody else leaves his feet for it: on film (the NBA Cup final, every
// man up at a ball off the rim) each of them has his hand within a foot and a half
// of it, in a fight for it with the man who gets it, and the rest hold their man
// off, watch it, or are gone.
//
// Who goes up is settled here, once everybody is where he ends up (as contests are:
// see rimWall.ts, and blocks: blocks.ts). Laid out before that, from where he was
// only meant to be by then, a man went up three to ten feet from the ball every
// other time; and the man whose fingertips it went off was as far from it.
//
// So for each man: where he would have to be, and how high, for his hand to be at
// the ball as it comes down; and what it asks of him to get there from the way he
// is on. No more than men run, and it is his to go up for.

type Level = (pid: number, keys: RatingKey[]) => number | undefined;

// Off another man's feet no nearer than this as he goes up at it (ft).
const APART = 1.5;
// (And better with this much room all round him, than with a man in his way.)
const ROOM = 2;
// His hand at it, by how far short of it it may still be (ft).
const SHORT_MOST = 1;
// (What a man will do for it: no faster, no harder than this, ft/s and ft/s2; and
// what costs him nothing.)
const RUNS = [9, 15] as const;
const PUSHES = [12, 26] as const;
// (One it goes off the hand of is under it, no farther from it than this, ft.)
const UNDER = 0.9;
// Up at it this much before the first hand gets there, or after (ms).
const BEATS = [-150, -80, -20, 30, 80, 140] as const;
// What he keeps through the air of the way he was going; no faster than this, ft/s.
const KEEPS = [1, 0.6, 0.3, 0.05];
const AIR_MOST = 8;
// (He sees where it is coming down this long before it is off the rim, ms.)
const READS = 400;
// A ball lower than this as it gets to somebody (ft), nobody jumps for.
const LOW = 6.5;
// His, with his middle this near it (ft).
const HIS = 2.5;
// Nobody thinks of it from farther off than this by then, on the way he is on (ft).
const FAR = 7;
// What he is at that he drops for it.
const DROPS = new Set<AnimName>([
	"boxOut",
	"fight",
	"bump",
	"getOver",
	"reach",
	"contest",
	"contestTwo",
	"contestFace",
]);

const len = (x: number, y: number): number => Math.sqrt(x * x + y * y);

// (One of the ten, not on his way off or sat down.)
export const onTheFloor = (tl: CourtTimeline, tr: Track, t: number): boolean =>
	tr.pid >= 0 && shownAt(tl, tr.pid, t);

// A ball off the rim, each time a hand gets to it out of the air, till it is
// somebody's or down on the floor.
type Fly = Extract<BallSeg, { kind: "fly" }>;
type Hand = { t: number; at: Pt3; taken: boolean; out: boolean; seg: Fly };
type Loose = {
	side: Pt;
	hands: Hand[];
	by?: number;
	had: number;
	// (Where it is at t, off the rim and till so long after somebody has it.)
	ball: (t: number) => Pt3 | undefined;
};
// (Played at the rim - see physics.ts - or straight off it.)
const offTheRim = (s: BallSeg): boolean =>
	s.kind === "path" ||
	(s.kind === "fly" &&
		"pid" in s.from &&
		!("pid" in s.to) &&
		s.to.z > 9 &&
		len(Math.min(s.to.x, COURT_W - s.to.x) - 5.25, s.to.y - COURT_H / 2) < 3);
// (In his hands as he takes it up in the air, or nothing: off the floor, or over by
// somebody, nobody else jumps for it.)
const takenAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	side: Pt,
	bodyFor: (pid: number) => Body,
): Pt3 | undefined => {
	const tr = tl.tracks.get(pid);
	const a = tr?.acts.find((x) => x.anim === "board" && x.t0 <= t && x.t1 >= t);
	if (!tr || !a) {
		return undefined;
	}
	const P = runSpotOf(tr, t);
	const hands = releaseAt("board", (t - a.t0) / (a.t1 - a.t0), bodyFor(pid));
	const air = offAndDown(a);
	const w = air ? (t - air[0]) / (air[1] - air[0]) : 0;
	const off = Math.max(0.1, len(side.x - P.x, side.y - P.y));
	return {
		x: P.x + ((side.x - P.x) / off) * hands.f,
		y: P.y + ((side.y - P.y) / off) * hands.f,
		z: hands.u + 4 * (a.jump?.[2] ?? 0) * Math.max(0, w * (1 - w)),
	};
};
const looseIn = (
	tl: CourtTimeline,
	k: number,
	bodyFor: (pid: number) => Body,
): Loose | undefined => {
	const hands: Hand[] = [];
	const flies: { t0: number; from: Pt3 }[] = [];
	let by: number | undefined;
	let had = 0;
	const off = tl.ball[k + 1];
	if (off?.kind !== "fly" || "pid" in off.from) {
		return undefined;
	}
	const side: Pt = {
		x: off.from.x > COURT_W / 2 ? COURT_W - 5.25 : 5.25,
		y: COURT_H / 2,
	};
	for (let i = k + 1; i < tl.ball.length; i++) {
		const s: BallSeg = tl.ball[i]!;
		had = s.t0;
		if (s.kind !== "fly" || "pid" in s.from) {
			by = s.kind === "hold" ? s.pid : undefined;
			break;
		}
		const his = "pid" in s.to;
		const to =
			"pid" in s.to ? takenAt(tl, s.to.pid, s.t1, side, bodyFor) : s.to;
		if (!to || to.z < LOW) {
			break;
		}
		const at = { x: to.x, y: to.y, z: to.z };
		const next = tl.ball[i + 1];
		flies.push({ t0: s.t0, from: s.from });
		hands.push({
			t: s.t1,
			at,
			taken: his || next?.kind === "hold",
			out:
				s.by !== undefined &&
				next?.kind === "bounce" &&
				next.last !== undefined &&
				tl.tracks.get(s.by)?.team === next.last,
			seg: s,
		});
		if ("pid" in s.to) {
			by = s.to.pid;
			had = s.t1;
			break;
		}
	}
	const first = flies[0];
	if (!first) {
		return undefined;
	}
	return {
		side,
		hands,
		by,
		had,
		ball: (t) => {
			if (t < first.t0) {
				return undefined;
			}
			const i = hands.findIndex((h) => t <= h.t);
			if (i < 0) {
				return hands.at(-1)!.at;
			}
			const { t0, from } = flies[i]!;
			const { t: t1, at } = hands[i]!;
			const s = (t1 - t0) / 1000;
			const u = (t - t0) / 1000;
			const w = s > 0 ? u / s : 1;
			return {
				x: from.x + (at.x - from.x) * w,
				y: from.y + (at.y - from.y) * w,
				z: from.z + (at.z - from.z) * w + (GRAVITY / 2) * u * (s - u),
			};
		},
	};
};

const offAndDown = (a: Act): [number, number] | undefined =>
	a.jump && [
		a.t0 + a.jump[0] * (a.t1 - a.t0),
		a.t0 + a.jump[1] * (a.t1 - a.t0),
	];

export type Chance = {
	tr: Track;
	cost: number;
	// The ball as his hand is at it, and how high he goes for it.
	at: Pt3;
	t: number;
	high: number;
	M: Pt;
	V: Pt;
	U: Pt;
	up: number;
	down: number;
	run: RunUp;
	on: { till: number; at: Pt[] };
};

const over = (v: number, [easy, most]: readonly [number, number]): number =>
	Math.max(0, v - easy) / (most - easy);

// How high he has to go for a hand on it, so far from over him, as tall as he is; and
// how high he goes, no higher than `most`, and how long that takes him (ms).
const needsOf = (ball: Pt3, off: number, tall: number): number =>
	ball.z - tall + lowerBy(off, tall * ARM_LONG);
const howFar = (ball: Pt3, off: number, tall: number, most: number): number =>
	Math.min(most, Math.max(Math.min(0.3, most), needsOf(ball, off, tall)));
const halfUp = (high: number): number => Math.sqrt((2 * high) / GRAVITY) * 1000;
const mostOf = (jmp: number): number => UP_MOST[0] + UP_MOST[1] * jmp;

// Still up with something else by then, or at what he does not drop for it.
const busy = (tr: Track, up: number, down: number): boolean =>
	tr.acts.some((a) => {
		if (a.t1 <= up - 120 || a.t0 >= down + 120 || a.flash || a.quiet) {
			return false;
		}
		const air = offAndDown(a);
		return !DROPS.has(a.anim) || (air !== undefined && air[1] > up - 120);
	});

// The least it asks of him to have his hand at the ball at t: `sure`, on it,
// whatever it asks.
export const chanceOf = (
	tl: CourtTimeline,
	tr: Track,
	ball: Pt3,
	t: number,
	side: Pt,
	men: readonly Track[],
	tall: number,
	jmp: number,
	high: number,
	from: number,
	needed: number,
	sure: boolean,
	S?: Pt,
): Chance | undefined => {
	const here = runSpotOf(tr, t);
	// (Too low to jump for: on his feet, his hands out in front of him to it.)
	const feet = sure && ball.z < LOW;
	const M = standsAt(
		here,
		ball,
		S ?? { x: -99, y: -99 },
		side,
		APART,
		feet ? handsFor(onFeet(ball.z)).f * FEET_IN : sure ? UNDER : undefined,
	);
	const off = len(M.x - ball.x, M.y - ball.y);
	const most = sure ? mostOf(jmp) : high;
	const peak = feet ? 0 : howFar(ball, off, tall, most);
	const short = Math.max(0, needsOf(ball, off, tall) - peak);
	if (!sure && short > SHORT_MOST) {
		return undefined;
	}
	const half = halfUp(peak);
	const up = t - half;
	const down = t + half;
	if (busy(tr, up, down)) {
		return undefined;
	}
	const going = goingAt(tr, up);
	const pace = len(going.x, going.y);
	const dir = side.x > COURT_W / 2 ? 1 : -1;
	const line = dir === 1 ? COURT_W : 0;
	const starts = startsFor(tr, up, from);
	const rest: Pt[][] = [];
	for (const o of men) {
		if (o !== tr) {
			const C = runSpotOf(o, t);
			if (len(C.x - M.x, C.y - M.y) < APART + 5) {
				rest.push([runSpotOf(o, up), C, runSpotOf(o, down)]);
			}
		}
	}
	let best: Chance | undefined;
	for (const keep of KEEPS) {
		const k = pace > 0 ? Math.min(AIR_MOST, pace * keep) / pace : 0;
		const V = { x: going.x * k, y: going.y * k };
		const spot = (at: number): Pt => ({
			x: M.x + (V.x * (at - t)) / 1000,
			y: M.y + (V.y * (at - t)) / 1000,
		});
		let crowd = 0;
		const mine = [spot(up), M, spot(down)];
		for (const O of rest) {
			for (const [i, P] of mine.entries()) {
				crowd += Math.max(0, ROOM - len(P.x - O[i]!.x, P.y - O[i]!.y)) * 0.25;
			}
		}
		const U = spot(up);
		const run = runsUpTo(starts, U, V, up);
		if (!run) {
			continue;
		}
		const fast = over(run.way.fast, RUNS);
		const hard = over(run.way.hard, PUSHES);
		if (!sure && (fast > 1 || hard > 1)) {
			continue;
		}
		const cost = fast + hard + crowd + short * 0.6 + (1 - keep) * 0.2;
		if (best && cost >= best.cost) {
			continue;
		}
		const on = carriesOn(tr, down, spot(down), V, line, dir);
		if (!on || on.till > needed) {
			continue;
		}
		best = { tr, cost, at: ball, t, high: peak, M, V, U, up, down, run, on };
	}
	return best;
};

// A hand to it on his feet, as high as it is: how he goes about it, and how long that
// takes him, his hands on it so much of the way through (ms).
const onFeet = (z: number): Taking =>
	standing(z) ??
	(offHands("catch", z) < offHands("snatch", z) ? "catch" : "snatch");
const offHands = (how: Taking, z: number): number =>
	Math.abs(z - handsFor(how).u);
// (How far up or down from there the ball is.)
export const fromHands = (z: number): number => offHands(onFeet(z), z);
const FEET_MS = 550;
const FEET_AT = 0.36;
// (In over it, not at the end of his arms.)
const FEET_IN = 0.7;

// Him, near enough for a hand on it then.
const handsOn = (tr: Track, h: Hand): boolean => {
	const P = runSpotOf(tr, h.t);
	return len(P.x - h.at.x, P.y - h.at.y) < HIS;
};

// His hand up at it (`sure`, on it), from M, off the floor from `up` till `down`.
const reaches = (
	tr: Track,
	M: Pt,
	at: Pt3,
	t: number,
	up: number,
	down: number,
	high: number,
	sure: boolean,
	side: Pt,
) => {
	if (high <= 0) {
		const t0 = t - FEET_AT * FEET_MS;
		const act: Act = {
			t0,
			t1: t0 + FEET_MS,
			anim: onFeet(at.z),
			look: { x: at.x, y: at.y },
		};
		tr.acts = upAgain(tr.acts, act).sort((a, b) => a.t0 - b.t0);
		return;
	}
	// (The hand on the side of him it is on, his face to the rim.)
	const across = (side.x - M.x) * (at.y - M.y) - (side.y - M.y) * (at.x - M.x);
	const act = handUp(up, down, high, across < 0, { at, t });
	if (sure) {
		act.reach = true;
		act.tap = handOnto(at, t, act.t0, act.t1);
	}
	tr.acts = upAgain(tr.acts, act).sort((a, b) => a.t0 - b.t0);
};

// Up he goes.
export const goes = (tl: CourtTimeline, c: Chance, sure: boolean, side: Pt) => {
	const { tr, t, at, high, M, V, U, up, down, run, on } = c;
	layRuns(
		tr,
		run.t0,
		on.till,
		(q) =>
			q <= up
				? run.way.at((q - run.t0) / 1000)
				: q <= down
					? {
							x: U.x + (V.x * (q - up)) / 1000,
							y: U.y + (V.y * (q - up)) / 1000,
						}
					: along(on.at, down, q),
		(v) => (v < 6 ? "walk" : "run"),
		tl.cuts,
	);
	reaches(tr, M, at, t, up, down, high, sure, side);
};

// (Who went up at which ball, and whether it goes off his hand.)
export type UpAt = {
	pid: number;
	t: number;
	at: Pt3;
	tips: boolean;
	by: number | undefined;
};

export const upAtTheBoard = (
	tl: CourtTimeline,
	level: Level,
	from = -Infinity,
	upTo = Infinity,
): UpAt[] => {
	const out: UpAt[] = [];
	const bodies = new Map<number, Body>();
	const bodyFor = (pid: number): Body => {
		let b = bodies.get(pid);
		if (!b) {
			b = bodyOf(tl.gaits?.get(pid)?.inches);
			bodies.set(pid, b);
		}
		return b;
	};
	const tallOf = (pid: number) => standingReach(bodyFor(pid)) - PALM;
	for (const [k, s] of tl.ball.entries()) {
		if (!offTheRim(s) || s.t0 < from || tl.ball[k + 1]?.kind !== "fly") {
			continue;
		}
		const loose = looseIn(tl, k, bodyFor);
		if (!loose) {
			continue;
		}
		const began = s.kind === "fly" ? s.t1 : s.t0;
		const shot = s.kind === "fly" ? s : tl.ball[k - 1];
		const shooter =
			shot?.kind === "fly" && "pid" in shot.from ? shot.from.pid : undefined;
		const { hands, by, side, had, ball: ballAt } = loose;
		const first = hands[0]!;
		// WHOEVER WAS TO GO UP AT IT, as it was laid out.
		const laid = new Map<Track, Act>();
		const men: Track[] = [];
		for (const tr of tl.tracks.values()) {
			if (!onTheFloor(tl, tr, first.t)) {
				continue;
			}
			const P = runSpotOf(tr, first.t);
			if (len(P.x - first.at.x, P.y - first.at.y) < FAR + 5) {
				men.push(tr);
			}
			tr.acts = tr.acts.filter((a) => {
				const air = a.anim === "rebound" && !a.tap && offAndDown(a);
				if (!air || air[1] < began || air[0] > had + 400) {
					return true;
				}
				// (The man who gets it, up at it before that: where he has a hand on
				// it, and not otherwise.)
				if (tr.pid === by) {
					return hands.some(
						(h) => air[0] < h.t && air[1] > h.t && handsOn(tr, h),
					);
				}
				laid.set(tr, a);
				return false;
			});
		}
		const up = new Set<number>();
		const chance = (
			tr: Track,
			ball: Pt3,
			t: number,
			high: number,
			sure: boolean,
			S?: Pt,
		) =>
			chanceOf(
				tl,
				tr,
				ball,
				t,
				side,
				men,
				tallOf(tr.pid),
				level(tr.pid, ["jmp"]) ?? 0.5,
				high,
				Math.max(from, began - (sure ? 500 : READS)),
				Math.min(ballTo(tl, tr.pid, t + 1) - 60, upTo),
				sure,
				S,
			);
		const can = (tr: Track) =>
			tr.pid !== by && tr.pid !== shooter && !up.has(tr.pid);
		// WHOSE HAND IT GOES OFF on the way to the man who gets it (see fight.ts):
		// the man who was to, if he can be there, or whoever can the easiest. (His
		// own, bobbled: he is up for it already.)
		for (const h of hands) {
			if (h.taken) {
				continue;
			}
			// (Out of bounds off it: who that is has been seen to, see lastTouch.ts.)
			if (h.out) {
				up.add(h.seg.by!);
				out.push({ pid: h.seg.by!, t: h.t, at: h.at, tips: true, by });
				continue;
			}
			const r = by === undefined ? undefined : tl.tracks.get(by);
			const his = r?.acts.some((a) => {
				const air = offAndDown(a);
				return air && air[0] < h.t && air[1] > h.t;
			});
			if (r && his && handsOn(r, h)) {
				continue;
			}
			let best: Chance | undefined;
			for (const tr of men) {
				if (!can(tr)) {
					continue;
				}
				const c = chance(tr, h.at, h.t, 0, true);
				const a = laid.get(tr);
				const was = a?.handTo && Math.abs(a.handTo.t - h.t) < 50;
				if (c) {
					c.cost -= was ? 0.4 : 0;
					if (!best || c.cost < best.cost) {
						best = c;
					}
				}
			}
			// (Nobody, in time to go on from it as he does: whoever is right there as
			// it is, the man who gets it too.)
			if (!best) {
				for (const tr of men) {
					if (up.has(tr.pid) || !handsOn(tr, h)) {
						continue;
					}
					const M = runSpotOf(tr, h.t);
					const high = howFar(
						h.at,
						len(M.x - h.at.x, M.y - h.at.y),
						tallOf(tr.pid),
						mostOf(level(tr.pid, ["jmp"]) ?? 0.5),
					);
					const half = halfUp(high);
					if (!busy(tr, h.t - half, h.t + half)) {
						reaches(tr, M, h.at, h.t, h.t - half, h.t + half, high, true, side);
						h.seg.by = tr.pid;
						up.add(tr.pid);
						out.push({ pid: tr.pid, t: h.t, at: h.at, tips: true, by });
						break;
					}
				}
			}
			if (best) {
				goes(tl, best, true, side);
				h.seg.by = best.tr.pid;
				up.add(best.tr.pid);
				out.push({ pid: best.tr.pid, t: h.t, at: h.at, tips: true, by });
			}
		}
		// AND WHO ELSE, each by himself, at it as the first hand gets there - and as
		// it is taken, if that is another time.
		const last = hands.at(-1)!;
		for (const h of last !== first && last.t - first.t > 500
			? [first, last]
			: [first]) {
			const taker = h.taken
				? by
				: out.findLast((u) => u.tips && u.t === h.t)?.pid;
			const at = taker === undefined ? undefined : tl.tracks.get(taker);
			const near: (Near & { c: Chance })[] = [];
			const spots = men.map((o) => runSpotOf(o, h.t));
			for (const [i, tr] of men.entries()) {
				const P = spots[i]!;
				if (!can(tr) || len(P.x - h.at.x, P.y - h.at.y) > FAR) {
					continue;
				}
				const him: Near = {
					pid: tr.pid,
					cost: 0,
					reb: level(tr.pid, ["reb"]),
					held: heldOff(
						P,
						h.at,
						spots.filter((_, j) => men[j]!.team !== tr.team),
					),
				};
				// (Not worth working out, if he would not for one that comes to him.)
				if (!goesUp(him, h.t, 0)) {
					continue;
				}
				const high = howHigh(tr.pid, h.t, him.reb, level(tr.pid, ["jmp"]));
				// (In his own time, if he can; else as near it as he can.)
				const his = beatOf(tr.pid, h.t) * (BEATS.length - 1);
				for (const beat of BEATS.toSorted(
					(a, b) =>
						Math.abs(BEATS.indexOf(a) - his) - Math.abs(BEATS.indexOf(b) - his),
				)) {
					const t = h.t + beat;
					const ball = ballAt(t);
					const c =
						ball && chance(tr, ball, t, high, false, at && runSpotOf(at, t));
					if (c) {
						near.push({ ...him, cost: c.cost, c });
						break;
					}
				}
			}
			near.sort((a, b) => a.cost - b.cost);
			for (const n of near) {
				if (goesUp(n, h.t, up.size)) {
					goes(tl, n.c, false, side);
					up.add(n.pid);
					out.push({ pid: n.pid, t: n.c.t, at: n.c.at, tips: false, by });
				}
			}
		}
	}
	return out;
};
