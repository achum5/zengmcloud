import {
	type Chance,
	chanceOf,
	fromHands,
	goes,
	onTheFloor,
} from "./boardJumps.ts";
import { PALM } from "./blocks.ts";
import { GRAVITY } from "./bounce.ts";
import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { runSpotOf } from "./evaluate.ts";
import { FLOOR_ON, FLOOR_UP } from "./fight.ts";
import { hopsDown, hopsWhen } from "./floorRoll.ts";
import { BALL_R, COURT_H, COURT_W, type Pt, type Pt3 } from "./geometry.ts";
import { SAMPLE_MS } from "./physics.ts";
import { bodyOf, standingReach } from "./poses.ts";
import { ballTo } from "./poster.ts";
import type { RatingKey } from "./ratings.ts";

// WHO SENDS IT OUT. A miss goes out of bounds off somebody, and the game says off which
// side: but who of them, where and when is a matter of where they all are, and that is
// only known once everybody is where he ends up (as who goes up at it is: boardJumps.ts).
// Laid out before that, the man sent to knock it out was five feet from it as often as
// not by then, and the ball turned in the air by itself, or off one of the others who was
// right there - and was theirs all the same.
//
// So here is the ball, loose, the way it goes by itself: off the rim, down on the floor
// and up again. Everywhere along that way, each of them: what it asks of him to be there
// with a hand to it, in the air or on his feet. Whoever it asks the least of, there and
// then, gets it - a hand no more than that, and off it goes out, where and when it was
// to.

type Level = (pid: number, keys: RatingKey[]) => number | undefined;
type Fly = Extract<BallSeg, { kind: "fly" }>;
type Bounce = Extract<BallSeg, { kind: "bounce" }>;

// He sees where it is going this long before it is off the rim (ms).
const READS = 500;
// Looked at so often along its way (ms), from this soon after the rim on.
const EVERY = 40;
const SOONEST = 40;
// A hand to it no lower than this (ft), nor nearer a line than this.
const LOWEST = 1.1;
const IN = 1;
// As it was meant to be, if it costs no more: each second sooner or later than that,
// another man than the one meant.
const OTHER_TIME = 0.5;
const OTHER_MAN = 0.3;
// A MAN OF THEIRS AS NEAR IT would have it, or a hand on it himself: so near (ft), on its
// way there, as it is touched, and on its way out from there over so long (ms).
const THEIRS = 2.6;
const THEIRS_COST = 0.5;
const ROUND_IT = 3;
const ROUND_COST = 0.6;
const PAST = 1.8;
const PAST_COST = 0.9;
const PAST_MS = 900;
const TALL = 7;
// A hand sends it out no faster than this, nor turns it any harder, at his ease; and so
// much faster is as dear as a sprint (ft/s).
const SENDS = [17, 9] as const;
const TURNS = [24, 16] as const;
// UP FOR IT WITH THE REST OF THEM, it goes off his fingertips. On his feet with it
// coming to him he would mostly have it: that only if nobody can be up at it.
const FUMBLES = 0.9;
// (And each foot up or down from where he has his hands for it.)
const REACHES = 0.4;

// Lying no later than this after it is over the line (ms).
const LIES_MOST = 4000;

const len = (x: number, y: number): number => Math.sqrt(x * x + y * y);
const inside = (p: Pt, by: number): boolean =>
	p.x > by && p.x < COURT_W - by && p.y > by && p.y < COURT_H - by;

// THE WAY IT GOES BY ITSELF from t0 on: down to the floor at `land` and up off it.
type Way = {
	t0: number;
	at: (t: number) => { p: Pt3; v: Pt3 };
	land: number;
	F: Pt3;
	till: number;
};
const thrown = (p: Pt3, v: Pt3, s: number) => ({
	p: {
		x: p.x + v.x * s,
		y: p.y + v.y * s,
		z: p.z + v.z * s - (GRAVITY / 2) * s * s,
	},
	v: { x: v.x, y: v.y, z: v.z - GRAVITY * s },
});
const fallOf = (p: Pt3, v: Pt3): number =>
	(v.z + Math.sqrt(v.z * v.z + 2 * GRAVITY * Math.max(0, p.z - BALL_R))) /
	GRAVITY;
const wayFrom = (tl: CourtTimeline, k: number): Way | undefined => {
	const was = tl.ball[k];
	const fly = tl.ball[k + 1];
	if (fly?.kind !== "fly" || "pid" in fly.from || "pid" in fly.to) {
		return undefined;
	}
	const { from, to, t0 } = fly;
	let v: Pt3;
	const n = was?.kind === "path" ? was.pts.length : 0;
	if (was?.kind === "path" && n >= 6) {
		const h = SAMPLE_MS / 1000;
		const d = (i: number) => (was.pts[n - 3 + i]! - was.pts[n - 6 + i]!) / h;
		v = { x: d(0), y: d(1), z: d(2) - (GRAVITY * h) / 2 };
	} else {
		const s = Math.max(1, fly.t1 - t0) / 1000;
		v = {
			x: (to.x - from.x) / s,
			y: (to.y - from.y) / s,
			z: (to.z - from.z) / s + (GRAVITY / 2) * s,
		};
	}
	const down = fallOf(from, v);
	const hit = thrown(from, v, down);
	const F = { x: hit.p.x, y: hit.p.y, z: BALL_R };
	const up = {
		x: v.x * FLOOR_ON,
		y: v.y * FLOOR_ON,
		z: -hit.v.z * FLOOR_UP,
	};
	const land = t0 + down * 1000;
	return {
		t0,
		land,
		F,
		till: land + ((2 * up.z) / GRAVITY) * 1000,
		at: (t) =>
			t <= land
				? thrown(from, v, (t - t0) / 1000)
				: thrown(F, up, (t - land) / 1000),
	};
};

// (Going from `a` to `b`, how much of the way is this side of the line.)
const toLine = (a: Pt, b: Pt): number => {
	let w = 1;
	for (const [p, q, hi] of [
		[a.x, b.x, COURT_W],
		[a.y, b.y, COURT_H],
	] as const) {
		if (q > hi) {
			w = Math.min(w, (hi - p) / (q - p));
		} else if (q < 0) {
			w = Math.min(w, p / (p - q));
		}
	}
	return Math.max(0, w);
};
// (When a bounce is over it, on its way to lie past it: see floorRoll.ts.)
const overAt = (b: Bounce): number =>
	b.t0 +
	hopsWhen(
		hopsDown(b, b.from.z).downs,
		b.t1 - b.t0,
		true,
		toLine(b.from, b.to),
	);

type Touch = { c: Chance; way: Way; at: Pt3; t: number; out: Bounce };

export const lastTouches = (
	tl: CourtTimeline,
	level: Level,
	from = -Infinity,
	upTo = Infinity,
): void => {
	const reaches = new Map<number, number>();
	const tallOf = (pid: number): number => {
		let r = reaches.get(pid);
		if (r === undefined) {
			r = standingReach(bodyOf(tl.gaits?.get(pid)?.inches));
			reaches.set(pid, r);
		}
		return r;
	};
	for (let i = 2; i < tl.ball.length; i++) {
		const out = tl.ball[i]!;
		if (out.kind !== "bounce" || out.last === undefined || out.t0 < from) {
			continue;
		}
		let k = i - 1;
		while (
			k > 0 &&
			(tl.ball[k]!.kind === "bounce" ||
				(tl.ball[k]!.kind === "fly" &&
					!("pid" in (tl.ball[k] as Fly).from) &&
					!(tl.ball[k] as Fly).off))
		) {
			k--;
		}
		// (Loose off the rim, or off a hand: not off his body, see knockedOff.ts.)
		if (k === i - 1 || tl.ball[k]!.t0 < from) {
			continue;
		}
		const got = touchOf(tl, k, i, out, level, tallOf, from, upTo);
		if (got) {
			i += lay(tl, k, i, got);
		}
	}
};

const touchOf = (
	tl: CourtTimeline,
	k: number,
	i: number,
	out: Bounce,
	level: Level,
	tallOf: (pid: number) => number,
	from: number,
	upTo: number,
): Touch | undefined => {
	const way = wayFrom(tl, k);
	if (!way) {
		return undefined;
	}
	const before = tl.ball[i - 1]!;
	const meant = before.kind === "fly" ? before.by : undefined;
	const gone = overAt(out);
	const began = tl.ball[k]!.t0;
	const side: Pt = {
		x: way.at(way.t0).p.x > COURT_W / 2 ? COURT_W - 5.25 : 5.25,
		y: COURT_H / 2,
	};
	const men: Track[] = [];
	for (const tr of tl.tracks.values()) {
		if (onTheFloor(tl, tr, way.land)) {
			const P = runSpotOf(tr, way.land);
			if (len(P.x - way.F.x, P.y - way.F.y) < 32) {
				men.push(tr);
			}
		}
	}
	let best: (Touch & { cost: number }) | undefined;
	// (Theirs in its way till then, added up as it goes.)
	let passed = 0;
	for (
		let t = way.t0 + SOONEST;
		t < Math.min(way.till, gone - 250);
		t += EVERY
	) {
		const { p, v } = way.at(t);
		if (!inside(p, IN)) {
			break;
		}
		const near = men.map((tr) => {
			const P = runSpotOf(tr, t);
			return len(P.x - p.x, P.y - p.y);
		});
		const theirs = (most: number): number => {
			let d = Infinity;
			for (const [j, tr] of men.entries()) {
				if (tr.team !== out.last) {
					d = Math.min(d, near[j]!);
				}
			}
			return Math.max(0, 1 - d / most);
		};
		if (p.z < LOWEST) {
			continue;
		}
		// ON OUT FROM THERE.
		const far = len(out.to.x - p.x, out.to.y - p.y) * toLine(p, out.to);
		const s = (gone - t) / 1000;
		const pace = far / s;
		const u = { x: out.to.x - p.x, y: out.to.y - p.y };
		const d = len(u.x, u.y) || 1;
		const turned = len((u.x / d) * pace - v.x, (u.y / d) * pace - v.y);
		let cost =
			passed +
			theirs(ROUND_IT) * ROUND_COST +
			Math.max(0, pace - SENDS[0]) / SENDS[1] +
			Math.max(0, turned - TURNS[0]) / TURNS[1] +
			(Math.abs(t - out.t0) / 1000) * OTHER_TIME;
		for (let q = 80; q < Math.min(PAST_MS, gone - t); q += 80) {
			const b = {
				x: p.x + (u.x / d) * pace * (q / 1000),
				y: p.y + (u.y / d) * pace * (q / 1000),
			};
			for (const tr of men) {
				const P = runSpotOf(tr, t + q);
				cost +=
					Math.max(0, 1 - len(P.x - b.x, P.y - b.y) / PAST) *
					PAST_COST *
					(tr.team === out.last ? 0.3 : 1);
			}
		}
		if (p.z < TALL + 1.5) {
			passed += theirs(THEIRS) * THEIRS_COST;
		}
		if (best && cost >= best.cost) {
			continue;
		}
		for (const tr of men) {
			if (tr.team !== out.last) {
				continue;
			}
			const c = chanceOf(
				tl,
				tr,
				p,
				t,
				side,
				men,
				tallOf(tr.pid) - PALM,
				level(tr.pid, ["jmp"]) ?? 0.5,
				0,
				Math.max(from, began - READS),
				Math.min(ballTo(tl, tr.pid, t + 1) - 60, upTo),
				true,
			);
			if (!c) {
				continue;
			}
			const asks =
				cost +
				(c.high > 0 ? 0 : FUMBLES + fromHands(p.z) * REACHES) +
				c.cost +
				(tr.pid === meant ? 0 : OTHER_MAN);
			if (!best || asks < best.cost) {
				best = { cost: asks, c, way, at: p, t, out };
			}
		}
	}
	return best;
};

// THE BALL AND THE MAN laid as that has them. (How many pieces more there are.)
const lay = (
	tl: CourtTimeline,
	k: number,
	i: number,
	{ c, way, at, t, out }: Touch,
): number => {
	const first = tl.ball[k + 1] as Fly;
	const before = tl.ball[i - 1]!;
	const was =
		before.kind === "fly" ? tl.tracks.get(before.by ?? -1) : undefined;
	if (was) {
		// (Whoever was to, no longer at it.)
		was.acts = was.acts.filter(
			(a) =>
				!(
					(a.anim === "snatch" ||
						a.anim === "pickup" ||
						a.anim === "rebound") &&
					a.t0 < out.t0 &&
					a.t1 > out.t0
				),
		);
	}
	const gone = overAt(out);
	const next = tl.ball[i + 1];
	const after = tl.ball[i + 2]?.t0 ?? Infinity;
	const sent: Bounce = {
		...out,
		t0: t,
		t1: gone,
		from: at,
		h0: Math.max(0.8, Math.min(3, at.z * 0.35)),
	};
	// (As long on its way as has it over the line when it was to be.)
	let late = Math.max(gone, Math.min(gone + LIES_MOST, after - 1));
	while (late - sent.t1 > 1) {
		const mid = (late + sent.t1) / 2;
		if (overAt({ ...sent, t1: mid }) < gone) {
			sent.t1 = mid;
		} else {
			late = mid;
		}
	}
	const by = c.tr.pid;
	const pieces: BallSeg[] =
		t <= way.land
			? [{ ...first, t1: t, to: at, by }]
			: [
					(({ by: _, ...rest }) => ({ ...rest, t1: way.land, to: way.F }))(
						first,
					),
					{ kind: "fly", t0: way.land, t1: t, from: way.F, to: at, by },
				];
	pieces.push(sent);
	const on = next?.kind === "rest" && Math.abs(next.t0 - out.t1) < 1;
	if (on) {
		pieces.push({ ...next, t0: sent.t1 });
	}
	const had = i - k + (on ? 1 : 0);
	tl.ball = [
		...tl.ball.slice(0, k + 1),
		...pieces,
		...tl.ball.slice(k + 1 + had),
	];
	goes(tl, c, true, {
		x: at.x > COURT_W / 2 ? COURT_W - 5.25 : 5.25,
		y: COURT_H / 2,
	});
	return pieces.length - had;
};
