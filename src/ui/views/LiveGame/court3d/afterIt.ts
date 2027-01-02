// A LOOSE BALL ON THE FLOOR IS SOMEBODY'S, and who gets it is the game's. But
// he isn't the only one who sees it. Whoever was not sent for it went on with
// what he was at as if it were not there: a miss down on the floor in NBA
// tracking (21 games) has a man and a half besides at a run for it, and ours had
// eight tenths of one; four times in ten nobody was.
//
// So here, once everybody is where he ends up, each man near one: how soon he
// could be there the way he is going, beside when it is somebody's or over the
// line. The sooner, and the fewer of his own side are nearer, the likelier he
// goes, as often and as hard as NBA men went from there. One he has no chance at
// is let go: nobody runs for that, here or there - nor do real men run after
// every ball on its way out (nobody does at four in ten).
//
// He runs at it, pulls up as it is had, clear of the man who has it, and is off
// on his own way again. Where the ball goes, who has it and when is never touched.
//
// (A man who leaves his feet for it is hustle.ts's, after this.)

import { NO_MATTER, onHisOwn } from "./balance.ts";
import { carriesOn } from "./chaseDown.ts";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { runSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt, type Pt3 } from "./geometry.ts";
import { hash01 } from "./hash01.ts";
import { goesBy, hustles, loose, onCourt, scored } from "./hustle.ts";
import { onTheFloor } from "./boardJumps.ts";
import { along, ballTo, goingAt, layRuns, TICK } from "./poster.ts";
import type { AnimName } from "./poses.ts";
import { roundOf } from "./possession/defense.ts";
import type { RatingKey } from "./ratings.ts";
import { sameExp } from "./sameMath.ts";

type Level = (pid: number, keys: RatingKey[]) => number | undefined;

// A BALL DOWN ON THE FLOOR: when it came loose (off the iron, off a hand) and was
// down, and when and where it is somebody's (`to`) or over the line.
type Down = {
	shot: boolean;
	off: number;
	down: number;
	gone: number;
	at: Pt;
	to?: number;
};
const LOOK = 50;
// Down, this low (ft).
const LOW = 1.3;
// (Over the line about when it is blown, ms.)
const BLOWN = 700;
// (The clock gone, it is nobody's to go after.)
const OVER = new Set(["endOfPeriod", "period", "overtime", "gameOver"]);

const pidOf = (e: { pid: number } | Pt3): number | undefined =>
	"pid" in e ? e.pid : undefined;
const downsOf = (tl: CourtTimeline, from: number): Down[] => {
	const { ball } = tl;
	const out: Down[] = [];
	for (let i = 1; i < ball.length; i++) {
		if (!loose(ball[i]!) || loose(ball[i - 1]!)) {
			continue;
		}
		const first = i;
		let off = ball[i]!.t0;
		let shot = false;
		let floor = false;
		// (Tossed over to an official: in his hands in between.)
		let idle = false;
		while (ball[i] && loose(ball[i]!)) {
			const s = ball[i]!;
			floor ||=
				s.kind === "bounce" ||
				(s.kind === "fly" && !("pid" in s.to) && s.to.z < LOW);
			idle ||=
				s.kind === "fly" &&
				(s.dead === true || (ball[i + 1]?.t0 ?? 0) > s.t1 + 1);
			shot ||= s.kind === "path";
			if (s.kind === "path" || (s.kind === "fly" && s.by !== undefined)) {
				off = s.t1;
			}
			i += 1;
		}
		const last = i;
		const next: BallSeg | undefined = ball[i];
		i -= 1;
		const free = ball[first]!.t0;
		if (!floor || idle || off < from || !next) {
			continue;
		}
		const to =
			next.kind === "hold"
				? next.pid
				: next.kind === "fly"
					? pidOf(next.to)
					: undefined;
		const till = next.kind === "fly" ? next.t1 : next.t0;
		const dead = tl.fx.find(
			(f) => f.kind === "whistle" && f.t > free - 300 && f.t < till,
		);
		if (
			(dead && dead.call !== "out") ||
			scored(tl, free, till) ||
			tl.beats.some(
				(b) =>
					OVER.has(b.type) &&
					b.actionStart > free - 300 &&
					b.actionStart < till,
			)
		) {
			continue;
		}
		const at = goesBy(tl, first, last);
		let down: number | undefined;
		let gone: number | undefined;
		for (let t = off; t < next.t0 && gone === undefined; t += LOOK) {
			const p = at(t);
			if (down === undefined && p.z < LOW) {
				down = t;
			}
			if (dead && t > dead.t - BLOWN && !onCourt(p)) {
				gone = t;
			}
		}
		if (down === undefined) {
			continue;
		}
		if (gone !== undefined) {
			out.push({ shot, off, down, gone, at: at(gone) });
		} else if (!dead && to !== undefined && till > down) {
			const r = tl.tracks.get(to);
			if (r) {
				out.push({ shot, off, down, gone: till, at: runSpotOf(r, till), to });
			}
		}
	}
	return out;
};

const len = (x: number, y: number): number => Math.sqrt(x * x + y * y);

// HOW SOON HE COULD BE THERE, so far off it and going that fast at it already
// (s): flat out from now, as hard as a man pushes off (ft/s2) up to his top pace
// (ft/s), and a stride short of it with a hand out.
const PUSH = 20;
const TOP = 19;
const REACH = 2;
const soonest = (far: number, going: number): number => {
	const d = Math.max(0, far - REACH);
	const v = Math.max(-10, Math.min(TOP, going));
	const s = (TOP - v) / PUSH;
	const on = v * s + (PUSH * s * s) / 2;
	return d < on
		? (Math.sqrt(v * v + 2 * PUSH * d) - v) / PUSH
		: s + (d - on) / TOP;
};

// WHETHER HE GOES, by how late he would be (s), how many of his own side are
// nearer it, and whether it is on its way out: fitted to the 3,300 men within
// reach of one in the 21 games (closing on it at over 6 ft/s). And by who he is,
// so much either way of most men.
// (Of the men who aren't at it by themselves already.)
const WILL = {
	most: -0.2,
	late: -2.11,
	early: -1.36,
	eachNearer: -0.36,
	out: -0.43,
	outNotFirst: -0.95,
	hustle: 1.4,
} as const;
const HUSTLE_MID = 0.47;
// No chance at it, this late (s).
const LATE_MOST = 0.9;
const goesAt = (
	late: number,
	nearer: number,
	out: boolean,
	hustle: number,
): number => {
	const x =
		WILL.most +
		WILL.late * Math.max(0, late) +
		WILL.early * Math.min(0.5, Math.max(0, -late)) +
		WILL.eachNearer * Math.min(3, nearer) +
		(out ? WILL.out + (nearer > 0 ? WILL.outNotFirst : 0) : 0) +
		WILL.hustle * (hustle - HUSTLE_MID);
	return 1 / (1 + sameExp(-x));
};
// Already at it on his own, closing at this (ft/s).
const AT_IT = 6;
// How hard, the same men: a tenth of them, a quarter, half ... no faster (ft/s).
// (Over .4 s at their quickest: a tenth more than that at the top of it.)
const PACES = [
	[0, 7],
	[0.1, 7.3],
	[0.25, 8.2],
	[0.5, 10],
	[0.75, 12.4],
	[0.9, 15],
	[1, 18],
] as const;
const paceOf = (u: number): number => {
	const i = Math.max(
		1,
		PACES.findIndex(([q]) => q >= u),
	);
	const [q0, v0] = PACES[i - 1]!;
	const [q1, v1] = PACES[i]!;
	return v0 + ((v1 - v0) * (u - q0)) / (q1 - q0);
};
// He sees it is loose, and goes (ms, a sharp man and a slow one): one off the iron
// he has been watching all the way, and reads that much sooner.
const SEES = [90, 250] as const;
const READS = 200;
// What he is at then that he drops for it; whatever else it is, he goes once he is
// done with it, or down off the floor.
const DROPS = new Set<AnimName>([
	"boxOut",
	"boxOutHigh",
	"boxOutWide",
	"fight",
	"guard",
]);
const freeFrom = (tr: Track, t0: number): number => {
	let t = t0;
	for (const a of tr.acts) {
		if (
			a.t0 <= t &&
			a.t1 > t &&
			!a.flash &&
			!a.quiet &&
			!DROPS.has(a.anim) &&
			(a.jump !== undefined || !NO_MATTER.has(a.anim))
		) {
			t = a.jump ? a.t0 + a.jump[1] * (a.t1 - a.t0) + LANDS : a.t1;
		}
	}
	return t;
};
const LANDS = 80;
// (A hand out at it keeps nobody from running.)
const handsOnly = (tr: Track): Track =>
	tr.acts.some((a) => a.anim === "reach")
		? { ...tr, acts: tr.acts.filter((a) => a.anim !== "reach") }
		: tr;
// Near enough to it already, there is nowhere to run (ft).
const NEAR = 3.5;
// Farther off than this (ft), it is nothing to do with him.
const FAR = 30;
// How hard he speeds up and pulls up (ft/s2).
const UP = 24;
const BRAKES = 17;
// Pulled up this far from whoever has it or from one more after it, and short of
// the line by this much as it goes out (ft).
const CLEAR = [1.9, 3.2] as const;
const SHORT = 1.2;
// It is had, or out: he sees that, too (ms).
const LETS_GO = 120;

// HIS WAY TO IT from `t0` till `t1`, a tick at a time: as he is going then, round
// toward `to` and up to `pace`, and slowing in time to pull up there.
const runAt = (
	tr: Track,
	t0: number,
	t1: number,
	to: Pt,
	pace: number,
	round: Round,
) => {
	let p: Pt = runSpotOf(tr, t0);
	let v = goingAt(tr, t0);
	const way = [p];
	const dt = TICK / 1000;
	for (let t = t0; t < t1 - 1; t += TICK) {
		const far = len(to.x - p.x, to.y - p.y);
		const h = round(p, v, to, t);
		const dx = h.x - p.x;
		const dy = h.y - p.y;
		const w =
			Math.min(pace, Math.sqrt(2 * BRAKES * 0.7 * far)) / (len(dx, dy) || 1);
		const cx = dx * w - v.x;
		const cy = dy * w - v.y;
		const k = Math.min(1, (UP * dt) / (len(cx, cy) || 1));
		v = { x: v.x + cx * k, y: v.y + cy * k };
		p = { x: p.x + v.x * dt, y: p.y + v.y * dt };
		way.push(p);
	}
	return { way, p, v };
};

// (Round whoever is in his way, there and back, as he goes round a man on
// defense.)
type Round = (p: Pt, v: Pt, to: Pt, t: number) => Pt;
const roundMen =
	(men: readonly Track[]): Round =>
	(p, v, to, t) =>
		roundOf(
			{ x: p.x, y: p.y, vx: v.x, vy: v.y },
			to,
			men.map((o) => {
				const g = goingAt(o, t);
				return { ...runSpotOf(o, t), vx: g.x, vy: g.y };
			}),
		);

// (Who went after which, and when.)
export type After = { pid: number; from: number; gone: number; late: number };

export const afterTheBall = (
	tl: CourtTimeline,
	level: Level,
	from = -Infinity,
	upTo = Infinity,
): After[] => {
	const out: After[] = [];
	for (const d of downsOf(tl, from)) {
		const { shot, off, down, gone, at, to } = d;
		const key = Math.round(off / 7);
		const men = [...tl.tracks.values()].filter((tr) =>
			onTheFloor(tl, tr, down),
		);
		const near = men
			.filter((tr) => tr.pid !== to)
			.map((tr) => {
				const P = runSpotOf(tr, down);
				const far = len(at.x - P.x, at.y - P.y);
				const v = goingAt(tr, down);
				const going =
					((at.x - P.x) * v.x + (at.y - P.y) * v.y) / Math.max(0.1, far);
				return { tr, far, late: soonest(far, going) - (gone - down) / 1000 };
			})
			.sort((a, b) => a.late - b.late);
		const nearer = [0, 0];
		// (Where each who goes pulls up: nobody else there.)
		const spots: Pt[] = [];
		for (const { tr, far, late } of near) {
			const first = nearer[tr.team]!;
			nearer[tr.team] = first + 1;
			if (late > LATE_MOST || far > FAR || far < NEAR) {
				continue;
			}
			const { pid } = tr;
			if (
				hash01(pid * 5 + 2, key) >=
				goesAt(late, first, to === undefined, hustles(pid, level))
			) {
				continue;
			}
			const sharp = level(pid, ["diq", "oiq"]) ?? 0.5;
			const sees =
				off + SEES[1] + (SEES[0] - SEES[1]) * sharp - (shot ? READS : 0);
			const t0 = Math.max(from, Math.ceil(freeFrom(tr, sees) / TICK) * TICK);
			const P = runSpotOf(tr, t0);
			const d0 = len(at.x - P.x, at.y - P.y);
			if (t0 > gone - 2 * TICK || d0 < NEAR) {
				continue;
			}
			// (Going at it by himself already.)
			let on = false;
			for (let t = t0; t + 400 <= gone + 200 && !on; t += 100) {
				const a = runSpotOf(tr, t);
				const b = runSpotOf(tr, t + 400);
				on =
					len(at.x - a.x, at.y - a.y) - len(at.x - b.x, at.y - b.y) >
					AT_IT * 0.4;
			}
			if (on) {
				continue;
			}
			const u = { x: (at.x - P.x) / d0, y: (at.y - P.y) / d0 };
			const clear =
				to === undefined
					? SHORT
					: CLEAR[0] + (CLEAR[1] - CLEAR[0]) * hash01(pid * 11 + 4, key);
			let stop = {
				x: Math.min(COURT_W - 1, Math.max(1, at.x - u.x * clear)),
				y: Math.min(COURT_H - 1, Math.max(1, at.y - u.y * clear)),
			};
			for (const s of spots) {
				const o = len(stop.x - s.x, stop.y - s.y);
				if (o < CLEAR[0]) {
					stop = {
						x: stop.x - u.x * (CLEAR[0] - o + 0.5),
						y: stop.y - u.y * (CLEAR[0] - o + 0.5),
					};
				}
			}
			const t1 = t0 + Math.ceil((gone + LETS_GO - t0) / TICK) * TICK;
			const round = roundMen(men.filter((o) => o !== tr));
			const { way, p, v } = runAt(
				tr,
				t0,
				t1,
				stop,
				paceOf(hash01(pid * 7 + 3, key)),
				round,
			);
			const dir = at.x > COURT_W / 2 ? 1 : -1;
			const back = carriesOn(tr, t1, p, v, dir === 1 ? COURT_W : 0, dir, round);
			if (
				!back ||
				back.till > Math.min(ballTo(tl, pid, t0) - 60, upTo, tl.end) ||
				!onHisOwn(tl, handsOnly(tr), t0, back.till)
			) {
				continue;
			}
			const all = [...way, ...back.at.slice(1)];
			tr.acts = tr.acts.filter(
				(a: Act) => !DROPS.has(a.anim) || a.t1 <= t0 || a.t0 >= back.till,
			);
			layRuns(
				tr,
				t0,
				back.till,
				(q) => along(all, t0, q),
				(w) => (w < 6 ? "walk" : "run"),
				tl.cuts,
			);
			spots.push(stop);
			out.push({ pid, from: t0, gone, late });
		}
	}
	return out;
};
