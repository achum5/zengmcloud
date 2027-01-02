// THERE FOR HIS SHOT. A shot the floor does not play itself - a break off a
// steal, two seconds long, nobody can get to it from where they are - is the
// director's: the run in, the gather, the ball off his hand at the rim. But
// where the man who takes it is by then is the floor's doing: after the shot
// before he went back up the floor his own way, 20 feet from where the director
// had him, and came after it from there. So he was still 12 to 17 feet out as he
// threw it down (2 dunks in 12), the ball gone from his hand to the rim in a
// frame.
//
// So he makes it up on his way: over his run to it, as much sooner as he has to
// be off for it, at no more than a man running anyway can add - and from his
// gather on he is where the director has him, up and down again and a moment
// after. Whatever he does with the ball on the way he does from where he is.

import type { BallSeg, CourtTimeline, Move } from "../director.ts";
import { forgetTurns, runSpotOf } from "../evaluate.ts";
import {
	BALL_R,
	COURT_H,
	COURT_W,
	type Pt,
	type Pt3,
	RIM_R,
	RIM_Z,
	rimX,
} from "../geometry.ts";
import { NET_DEPTH } from "../physics.ts";
import { STEP_MS, type Sample, toMoves } from "../stepper.ts";
import { shotSince } from "../withinShot.ts";

// (Nothing to make up, no farther off it than this as it goes, ft.)
const NEAR = 1;
// (Nor than this for one he bends down for: he stands as far off it as he can reach.)
const NEAR_IT = 0.3;
// His run as the director has it, kept from this long before he lets it go to
// this long after (ms) - his gather this long before it at the least.
const FROM = 1500;
const TILL = 800;
const GATHER = 600;
// Made up at this much quicker than he was going, ft/s, evenly - on and off it
// eased, half as much again at the middle - over this long at the least and at
// the most, ms; and off it again after over this long a foot.
const ADDS = 5;
const LEAST = 900;
const MOST = 7000;
const OFF_FT = 130;
const OFF_LEAST = 600;
// NO FASTER THAN HE CAN RUN. The floor's own till half a second before he had to be there,
// a man 15 feet off a miss was over there at 50 ft/s, two feet and more a step. Up for a
// miss he need not be where the director has him till it comes to him: as much later as
// keeps him under this, ft/s - and with that too short still, as far on his way there as
// it lets him get, in steps of so much of it: it comes off to him where he is.
const SPRINTS = 24;
// (A ball he runs down, he is still on the run as he bends to it: to the pace he has
// with it over this long, ms, not in a step.)
const SLOWS = 700;
const LESS = 0.05;

export type HisRun = { t0: number; gather: number; at: Pt[] };

// (Asked before the floor has laid anything.)
export const hisRunTo = (
	tl: CourtTimeline,
	pid: number,
	R: number,
	gathers = GATHER,
): HisRun | undefined => {
	const tr = tl.tracks.get(pid);
	if (!tr) {
		return undefined;
	}
	const act = tr.acts.find((a) => a.t0 < R && a.t1 > R && !a.flash && !a.quiet);
	const t0 = R - FROM;
	const at: Pt[] = [];
	for (let t = t0; t <= R + TILL; t += STEP_MS) {
		const p = runSpotOf(tr, t);
		at.push({ x: p.x, y: p.y });
	}
	return {
		t0,
		gather: Math.max(t0, Math.min(R - gathers, act?.t0 ?? R)),
		at,
	};
};

const ease = (u: number): number => {
	const x = Math.min(1, Math.max(0, u));
	return x * x * (3 - 2 * x);
};

// (`since`: the floor's own till then, ms. `latest`: he need not be there before this.
// `loose`: a ball he runs down - lying there, or one that comes to him as far as he
// can't get to it: how far short of it he is as he has it, given back.)
export const thereForIt = (
	tl: CourtTimeline,
	pid: number,
	R: number,
	run: HisRun,
	since: number,
	latest = run.gather,
	loose?: "comes" | "lies",
): Pt | undefined => {
	const tr = tl.tracks.get(pid);
	if (!tr) {
		return undefined;
	}
	const his = (t: number): Pt => {
		const f = Math.min(run.at.length - 1, Math.max(0, (t - run.t0) / STEP_MS));
		const a = run.at[Math.floor(f)]!;
		const b = run.at[Math.min(run.at.length - 1, Math.floor(f) + 1)]!;
		return {
			x: a.x + (b.x - a.x) * (f % 1),
			y: a.y + (b.y - a.y) * (f % 1),
		};
	};
	const off = (t: number): Pt => {
		const p = runSpotOf(tr, t);
		const q = his(t);
		return { x: q.x - p.x, y: q.y - p.y };
	};
	// (How far he runs on from there before he is at that pace, and what of it is
	// still to go at `t`.)
	const runsOn = (g: number): Pt => {
		if (!loose) {
			return { x: 0, y: 0 };
		}
		const p0 = runSpotOf(tr, g - STEP_MS);
		const [x0, y0] = [p0.x, p0.y];
		const p1 = runSpotOf(tr, g);
		const q0 = his(g);
		const q1 = his(g + STEP_MS);
		const k = SLOWS / 2 / STEP_MS;
		return {
			x: (p1.x - x0 - (q1.x - q0.x)) * k,
			y: (p1.y - y0 - (q1.y - q0.y)) * k,
		};
	};
	const toGo = (t: number, g: number): number =>
		(1 - Math.min(1, Math.max(0, (t - g) / SLOWS))) ** 2;
	let on = runsOn(run.gather);
	const offAt = (g: number): Pt => {
		const o = off(g);
		return { x: o.x - on.x, y: o.y - on.y };
	};
	let G = offAt(run.gather);
	const E = off(R);
	const gap = Math.max(Math.hypot(G.x, G.y), Math.hypot(E.x, E.y));
	if (gap <= (loose ? NEAR_IT : NEAR)) {
		return undefined;
	}
	// (Not before he has it off the floor or the glass, there where it is.)
	let had = since;
	for (const [i, s] of tl.ball.entries()) {
		if (s.t0 >= run.gather) {
			break;
		}
		const was = tl.ball[i - 1];
		if (
			s.kind === "hold" &&
			s.pid === pid &&
			was !== undefined &&
			was.kind !== "hold" &&
			!(was.kind === "fly" && "pid" in was.to)
		) {
			had = Math.max(had, s.t0);
		}
	}
	const easedTo = (g: number) =>
		Math.max(had, g - Math.min(MOST, Math.max(LEAST, (gap / ADDS) * 1000)));
	// (Nor before the picture cut to it: cut to later than that, he is on his
	// way there as it does.)
	const cutTo = shotSince(tl.cuts, run.gather);
	// (How fast at his quickest, all but `short` of it made up by `g`.)
	const fastest = (g: number, { x, y }: Pt, short: number): number => {
		const t0 = easedTo(g);
		let most = 0;
		let was: Pt | undefined;
		for (let t = t0; t < g + STEP_MS; t += STEP_MS) {
			const w = ease((t - t0) / Math.max(1, g - t0)) * (1 - short);
			const p = runSpotOf(tr, Math.min(t, g));
			const at = { x: p.x + x * w, y: p.y + y * w };
			if (was) {
				most = Math.max(most, Math.hypot(at.x - was.x, at.y - was.y));
			}
			was = at;
		}
		return (most * 1000) / STEP_MS;
	};
	let { gather } = run;
	let short = 0;
	if (easedTo(gather) > cutTo) {
		while (gather < latest && fastest(gather, G, 0) > SPRINTS) {
			gather = Math.min(latest, gather + STEP_MS);
			on = runsOn(gather);
			G = offAt(gather);
		}
		if (loose === "comes" || (!loose && latest > run.gather)) {
			const most = Math.max(SPRINTS, fastest(gather, G, 1));
			while (short < 1 && fastest(gather, G, short) > most) {
				short = Math.min(1, short + LESS);
			}
		}
	}
	// (What he is short of it, kept till he is off on his own way again.)
	const lacks = { x: G.x * short, y: G.y * short };
	const from = Math.max(easedTo(gather), cutTo);
	const last = run.t0 + (run.at.length - 1) * STEP_MS;
	const end = off(last);
	const after = { x: end.x - lacks.x, y: end.y - lacks.y };
	const till = Math.min(
		tl.cuts.find((c) => c > run.gather) ?? Infinity,
		last + Math.max(OFF_LEAST, Math.hypot(after.x, after.y) * OFF_FT),
	);
	const old = tr.moves;
	const i = old.findIndex((m) => m.t1 > from);
	if (i < 0) {
		return undefined;
	}
	let j = i;
	while (j + 1 < old.length && old[j + 1]!.t0 < till) {
		j++;
	}
	const spot = (t: number): Pt => {
		if (t >= gather && t <= last) {
			const q = his(t);
			const go = toGo(t, gather);
			return {
				x: q.x - lacks.x - on.x * go,
				y: q.y - lacks.y - on.y * go,
			};
		}
		const p = runSpotOf(tr, t);
		const w =
			t < gather
				? from === cutTo
					? 1
					: ease((t - from) / Math.max(1, gather - from)) * (1 - short)
				: 1 - ease((t - last) / (till - last));
		const d = t < gather ? G : after;
		return { x: p.x + d.x * w, y: p.y + d.y * w };
	};
	const a = Math.min(from, old[i]!.t0);
	const b = Math.max(till, old[j]!.t1);
	const samples: Sample[] = [];
	for (let t = a; t <= b + 1e-6; t += STEP_MS) {
		const p = spot(t);
		samples.push({ t, x: p.x, y: p.y, vx: 0, vy: 0 });
	}
	const n = samples.length;
	for (const [k, q] of samples.entries()) {
		const q0 = samples[Math.max(0, k - 1)]!;
		const q1 = samples[Math.min(n - 1, k + 1)]!;
		const dt = (q1.t - q0.t) / 1000;
		q.vx = dt > 0 ? (q1.x - q0.x) / dt : 0;
		q.vy = dt > 0 ? (q1.y - q0.y) / dt : 0;
	}
	const animAt = (t: number): Pick<Move, "anim" | "face"> | undefined => {
		const m = old.findLast((x) => x.t0 <= t && x.t1 + STEP_MS >= t);
		return m && { anim: m.anim, ...(m.face ? { face: m.face } : {}) };
	};
	tr.moves = [
		...old.slice(0, i),
		...toMoves(samples, animAt, undefined, true),
		...old.slice(j + 1),
	];
	forgetTurns([tr]);
	const go = toGo(R, gather);
	return { x: lacks.x + on.x * go, y: lacks.y + on.y * go };
};

// AND FOR A BALL HE PICKS UP. Loose on the floor, it is the director's: who
// goes to get it, and when he has it. But he can be anywhere the floor has
// left him by then - 13 and 23 feet from it, the ball gone from the floor into
// his hands across the court - so he makes that up on his way to it the same.
// (As the director has him, this near it at the most, ft - or it is not the
// ball he had him go to: the floor moved it.)
const PICKS_FROM = 4;
// AND IT WAITS FOR HIM. Lying there, out of bounds, it was in his hands when the
// director had him there with it, however far off he was: 41 ft in 1.4 s, one
// time in some games. As late as he has to be to get there no faster than this at his
// quickest, ft/s (half as much again as all the way, eased) - with this long left
// after to do with it what he does next, ms.
const FETCHES = 19;
const FETCHED = 700;
// (One down out of the net, off the floor to him: it bounces up for him, and is no
// longer in the air for it than one that fell that far is - had on its way down, ms.
// He has less to do with it then: he takes it out, and the throw waits for him there.)
const BOUNCES_UP = 800;
const TAKEN_OUT = 250;
// OR IT COMES TO HIM. Loose in play, he has it on the tick, and nobody makes up 30 ft in
// a second: a blocked shot is knocked toward the man who comes up with it, and that is
// where he really is (see ballTo) - bending to it as he gets there, this long before he
// has it, ms.
const PICK_GATHER = 250;
// AND FOR A MISS HE GETS. Off a shot the floor does not play, it comes off the rim
// where the director has it, to the man he has up for it there. The floor had left that
// one 14 feet out: it went from the rim out to his hands there and back to the rim, tipped
// in, in a tenth of a second each. So he is up for it where the director has him, the same
// - unless the floor has played it off the rim again to where he is (see THE BOARD in
// inGame.ts): then it is not that ball any more. (`off`: the last of it in the air to him.)
const BOARD_GATHER = 300;
type PickUp = { pid: number; t: number; run: HisRun; off?: BallSeg };
const offRim = (ball: readonly BallSeg[], i: number): BallSeg | undefined => {
	const last = ball[i];
	if (last?.kind !== "fly" || !("pid" in last.to) || "pid" in last.from) {
		return undefined;
	}
	let k = i - 1;
	for (;;) {
		const s = ball[k];
		if (s?.kind !== "fly" || "pid" in s.from || "pid" in s.to) {
			break;
		}
		k--;
	}
	return ball[k]?.kind === "path" && !wentIn(ball[k]) ? last : undefined;
};
// (Where it is loose, last before he has it: lying there, or off the floor or out
// of the net to him - not off the rim, that is a rebound's: see board.ts.)
const looseAt = (ball: readonly BallSeg[], i: number): Pt | undefined => {
	const s = ball[i];
	return s?.kind === "rest"
		? s.at
		: s?.kind === "bounce"
			? s.to
			: s?.kind === "fly" &&
				  "pid" in s.to &&
				  !("pid" in s.from) &&
				  wentIn(ball[i - 1])
				? s.from
				: undefined;
};
const wentIn = (s: BallSeg | undefined): boolean => {
	if (s?.kind !== "path") {
		return false;
	}
	const { pts } = s;
	const under = RIM_Z - NET_DEPTH / 2;
	for (let j = 3; j < pts.length; j += 3) {
		const x = pts[j]!;
		if (
			pts[j + 2]! < under &&
			pts[j - 1]! >= under &&
			Math.hypot(
				Math.min(Math.abs(x - rimX(0)), Math.abs(x - rimX(1))),
				pts[j + 1]! - COURT_H / 2,
			) < RIM_R
		) {
			return true;
		}
	}
	return false;
};
// (Asked before the floor has laid anything.)
export const pickUpsOf = (tl: CourtTimeline & { from?: number }): PickUp[] => {
	const picks: PickUp[] = [];
	for (const [i, s] of tl.ball.entries()) {
		if (s.kind !== "hold" || s.t0 <= (tl.from ?? -Infinity)) {
			continue;
		}
		const off = offRim(tl.ball, i - 1);
		if (!off && !looseAt(tl.ball, i - 1)) {
			continue;
		}
		const run = hisRunTo(tl, s.pid, s.t0, off && BOARD_GATHER);
		if (run) {
			picks.push({ pid: s.pid, t: s.t0, run, ...(off ? { off } : {}) });
		}
	}
	return picks;
};
// (How long the ball lying there before `i` waits for him, ms: his hold of it, and
// him bending down for it, as much later.)
const waitsFor = (
	tl: CourtTimeline,
	i: number,
	run: HisRun,
	since: number,
): number => {
	const s = tl.ball[i]!;
	const tr = s.kind === "hold" ? tl.tracks.get(s.pid) : undefined;
	const was = tl.ball[i - 1];
	// (Bouncing away past the line, he picked it up as it stopped there: it stops
	// there all the same, and lies there.)
	const out = was?.kind === "bounce" && !was.free && past(was.to);
	const up =
		was?.kind === "fly" &&
		!("pid" in was.from) &&
		was.from.z < 2 * BALL_R &&
		wentIn(tl.ball[i - 2]);
	if (s.kind !== "hold" || !tr || (was?.kind !== "rest" && !out && !up)) {
		return 0;
	}
	const from = Math.max(
		since,
		shotSince(tl.cuts, run.gather),
		run.gather - MOST,
	);
	const p = runSpotOf(tr, from);
	const q = run.at[Math.round((run.gather - run.t0) / STEP_MS)]!;
	const takes = (Math.hypot(q.x - p.x, q.y - p.y) / FETCHES) * 1500;
	const bends = tr.acts.find((a) => a.t0 < s.t0 && a.t1 > s.t0);
	const next = tr.acts.find((a) => a !== bends && a.t0 >= s.t0);
	const late = Math.min(
		from + takes - run.gather,
		(tl.ball[i + 1]?.t0 ?? Infinity) - (up ? TAKEN_OUT : FETCHED) - s.t0,
		(tl.cuts.find((c) => c > s.t0) ?? Infinity) - FETCHED - s.t0,
		(next?.t0 ?? Infinity) - (up ? s.t0 : (bends?.t1 ?? s.t0)),
		up ? BOUNCES_UP - (was.t1 - was.t0) : Infinity,
	);
	if (!(late >= STEP_MS)) {
		return 0;
	}
	const ball = tl.ball.slice();
	ball[i] = { ...s, t0: s.t0 + late };
	if (up) {
		ball[i - 1] = { ...was, t1: was.t1 + late };
	}
	if (out && was.t1 < s.t0 + late) {
		ball.splice(i, 0, {
			kind: "rest",
			t0: was.t1,
			at: { ...was.to, z: BALL_R },
		});
	}
	tl.ball = ball;
	if (bends) {
		tr.acts = tr.acts.map((a) =>
			a === bends
				? {
						...a,
						t0: a.t0 + late,
						// (Up with it by the time he does the next.)
						t1: Math.min(a.t1 + late, Math.max(a.t1, next?.t0 ?? Infinity)),
					}
				: a,
		);
	}
	return late;
};
const past = (p: Pt): boolean =>
	p.x < 0 || p.x > COURT_W || p.y < 0 || p.y > COURT_H;
// (Whether the loose ball he has at `i` can come down somewhere else.)
const canGive = (ball: readonly BallSeg[], i: number): boolean => {
	const s = ball[i - 1];
	return s?.kind === "bounce" && !s.free && !past(s.to);
};
// THE LOOSE BALL TO WHERE HE IS: where he has it at `i`, `by` feet over from where it
// was - off the hand it was knocked from that way, down on the floor as far along.
const ballTo = (tl: CourtTimeline, i: number, by: Pt): void => {
	const ball = tl.ball.slice();
	const last = ball[i - 1];
	if (last?.kind !== "bounce") {
		return;
	}
	const over = (p: Pt3, w: number): Pt3 => ({
		x: p.x + by.x * w,
		y: p.y + by.y * w,
		z: p.z,
	});
	let { from } = last;
	const fell = ball[i - 2];
	if (fell?.kind === "fly" && !("pid" in fell.to)) {
		const off =
			"pid" in fell.from
				? runSpotOf(tl.tracks.get(fell.from.pid)!, fell.t0)
				: fell.from;
		const down = Math.hypot(from.x - off.x, from.y - off.y);
		const on = Math.hypot(last.to.x - from.x, last.to.y - from.y);
		const w = down / Math.max(0.1, down + on);
		from = over(from, w);
		ball[i - 2] = { ...fell, to: over(fell.to, w) };
	}
	ball[i - 1] = {
		...last,
		from,
		to: { x: last.to.x + by.x, y: last.to.y + by.y },
	};
	tl.ball = ball;
};
// (Those of them before `till`, what the floor lays next; `since` as above.)
export const thereToPickUp = (
	tl: CourtTimeline,
	picks: PickUp[],
	till: number,
	since: number,
): void => {
	while (picks[0] && picks[0].t < till) {
		const { pid, t, run, off } = picks.shift()!;
		const i = tl.ball.findIndex(
			(s) => s.kind === "hold" && s.pid === pid && s.t0 === t,
		);
		if (off) {
			if (t > since && tl.ball[i - 1] === off) {
				thereForIt(tl, pid, t, run, since, t);
			}
			continue;
		}
		const at = looseAt(tl.ball, i - 1);
		if (t <= since || !at) {
			continue;
		}
		const his = run.at[Math.round(FROM / STEP_MS)]!;
		if (Math.hypot(his.x - at.x, his.y - at.y) < PICKS_FROM) {
			const gives = canGive(tl.ball, i);
			const late = waitsFor(tl, i, run, since);
			const gather = run.gather + late;
			const lacks = thereForIt(
				tl,
				pid,
				t + late,
				{ ...run, t0: run.t0 + late, gather },
				since,
				// (There as he bends for it - or, too far off for that at a run, by
				// when he has it.)
				gives ? Math.max(gather, t - PICK_GATHER) : t + late,
				gives ? "comes" : "lies",
			);
			if (gives && lacks) {
				ballTo(tl, i, { x: -lacks.x, y: -lacks.y });
			}
		}
	}
};
