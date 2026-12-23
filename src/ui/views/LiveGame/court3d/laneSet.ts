// SET ON THE LANE BEFORE HE HAS THE BALL.
//
// At a trip to the line the director walks everybody to his spot - the lane
// spaces, the line, out past the arc - and has the official hand the shooter
// the ball once the last of them is there (see beatFreeThrow). What is done
// to the men after that can leave one of them short of it as the official
// bounces it in: stepped, kept off the others (see stepper.ts), or brought
// back onto the director's way from wherever the play before left him (the
// shot that was fouled, played by the floor or the learned engine - see
// floor/inGame.ts), the last of the gap eased away over seconds. Then he
// walks the last few feet up the lane line while the shooter is bouncing it
// (Alex 2026-12-09, an and-one: "players weirdly walking to the free throw
// spot along the paint while the shooter is about to shoot").
//
// In the NBA they are all in their spaces, set, before the shooter has it.
// So, once everything else is done: anybody still on his way after the walk
// there was to be over has the whole of his way there - from where it began
// - gone through quicker, to be there by then. Walked a little briskly in
// the dead time the picture runs through fast anyway (see hurry), and
// stood still through the routine.

import type { CourtTimeline, Move, Nudge, Sep, Track } from "./director.ts";
import { forgetTurns, NUDGE_RAMP, SEP_MS } from "./evaluate.ts";

// One trip to the line: from when they set off for their spots (`t0`), by
// when all of them are to be there (`by`, the official about to bounce it
// in), held till they are let go to play the shot (`until`) - for these
// men, each to his own spot (`at`, in the same order).
export type LaneSet = {
	t0: number;
	by: number;
	until: number;
	men: number[];
	at: { x: number; y: number }[];
	// One of them with something else on first (a word with an official), till
	// `t`: what he does up to then is not his way there.
	busy?: { pid: number; t: number };
};

// A run that goes no further than this (ft) takes him nowhere.
const STILL = 0.15;
// Slower than this (ft/s), a creep: the last inches of a gap eased away -
// unless more than this (ft) of it is still to go once the official has
// the ball: then it is seen, a man inching over through the routine.
const CREEP = 0.6;
const CREEP_LEFT = 0.3;
// No less time than this (ms) to get there in: too little to go through it
// in, and it is left as it was.
const SET_LEAST = 600;
// A run begun more than this long (ms) before they set off is not his way
// there.
const LONG_BEFORE = 2000;
// An ease aside shorter than twice this (ms) is a jolt: none.
const RAMP_LEAST = 100;
// No man on his way there goes faster than this (ft/s), start to end of a
// run: a jog (as the director has a man go a long way to his spot) - its
// quickest stride well short of flat out. (One going faster already is
// left so.)
const TOP = 13;
// Runs at a run already - quickest in the middle, slower at either end -
// are left as quick as they were. (Going at a run, that is: not one only
// called one, gone at a walk's pace - brought back onto the director's run
// over seconds from where the play before left him, say. That one is gone
// through quicker, as any walk.)
const FLAT_OUT = new Set<string>(["run", "sprint"]);
// Walked quicker than this (ft/s), it is a jog.
const WALK_MOST = 7.5;

const dist = (a: { x: number; y: number }, b: { x: number; y: number }) =>
	Math.hypot(a.x - b.x, a.y - b.y);

// Where each moment goes.
type Sooner = (t: number) => number;
const AS_IT_WAS: Sooner = (t) => t;

// His runs from `first` to `last` (and his turns and looks over the same
// time) gone through between the first's start and `by` instead of the end
// of the last: every stretch of it - each run, each pause between - the
// same share quicker, but none run faster than a man runs (TOP) or than it
// was already; what that leaves over taken off the rest. (Short of time
// even so, as quick as he can go.)
const sooner = (tr: Track, first: number, last: number, by: number): Sooner => {
	const moves = tr.moves;
	const s = moves[first]!.t0;
	// The stretches: a run, or the pause before the next.
	const from: number[] = [];
	const len: number[] = [];
	const flat: boolean[] = [];
	for (let j = first; j <= last; j++) {
		const m = moves[j]!;
		const prev = moves[j - 1];
		if (j > first && prev && m.t0 > prev.t1) {
			from.push(prev.t1);
			len.push(0);
			flat.push(false);
		}
		from.push(m.t0);
		len.push(dist(m.from, m.to));
		flat.push(
			FLAT_OUT.has(m.anim) &&
				m.t1 > m.t0 &&
				(dist(m.from, m.to) / (m.t1 - m.t0)) * 1000 > WALK_MOST,
		);
	}
	const e = moves[last]!.t1;
	const was = from.map((t, i) => (from[i + 1] ?? e) - t);
	// The least each can take.
	const least = was.map((d, i) =>
		flat[i] ? d : Math.min(d, (len[i]! / TOP) * 1000),
	);
	const now = [...was];
	const fixed = new Set<number>();
	for (;;) {
		const room = by - s - [...fixed].reduce((sum, i) => sum + now[i]!, 0);
		const free = was.reduce((sum, d, i) => sum + (fixed.has(i) ? 0 : d), 0);
		const k = free > 0 ? Math.max(0, room / free) : 0;
		let more = false;
		was.forEach((d, i) => {
			if (fixed.has(i)) {
				return;
			}
			if (d * k < least[i]!) {
				now[i] = least[i]!;
				fixed.add(i);
				more = true;
			} else {
				now[i] = d * k;
			}
		});
		if (!more) {
			break;
		}
	}
	const starts = [s];
	for (const d of now) {
		starts.push(starts.at(-1)! + d);
	}
	const at: Sooner = (t) => {
		if (t <= s || t > e) {
			return t;
		}
		let i = from.length - 1;
		while (i > 0 && from[i]! > t) {
			i -= 1;
		}
		return was[i]! > 0
			? starts[i]! + ((t - from[i]!) * now[i]!) / was[i]!
			: starts[i]!;
	};
	// How many times quicker each run now goes (1 for one left as it was).
	const factor = moves.slice(first, last + 1).map((m) => {
		const d = at(m.t1) - at(m.t0);
		return d > 0 ? (m.t1 - m.t0) / d : 1;
	});
	const quicker = (j: number) => factor[j - first] ?? 1;
	const was0 = moves.slice(first, last + 1);
	was0.forEach((m, i) => {
		const j = first + i;
		const t0 = at(m.t0);
		const t1 = at(m.t1);
		const pace = t1 > t0 ? (dist(m.from, m.to) / (t1 - t0)) * 1000 : 0;
		const out: Move = {
			...m,
			t0,
			t1,
			...(m.anim === "walk" && pace > WALK_MOST ? { anim: "jog" } : {}),
		};
		// (Going from one run straight into the next as fast as the slower
		// of the two has it now: the two agreeing on it, as they did.)
		const prev = was0[i - 1] ?? moves[j - 1];
		const next = was0[i + 1] ?? moves[j + 1];
		const k = quicker(j);
		if (m.v0 !== undefined) {
			out.v0 =
				m.v0 * (prev && prev.t1 >= m.t0 - 1 ? Math.min(k, quicker(j - 1)) : k);
		}
		if (m.v1 !== undefined) {
			out.v1 =
				m.v1 * (next && next.t0 <= m.t1 + 1 ? Math.min(k, quicker(j + 1)) : k);
		}
		moves[j] = out;
	});
	tr.faces = tr.faces.map(([t, f]) => [at(t), f]);
	tr.looks = tr.looks.map(([t, p]) => [at(t), p]);
	return at;
};

// An ease aside gone through as `at` has it: each of its samples where that
// moment goes now, and it read off again every SEP_MS (or none left of it).
const spedUp = (q: Sep, at: Sooner): Sep | undefined => {
	const when = q.dx.map((_, i) => at(q.t0 + i * SEP_MS));
	const t0 = when[0]!;
	const steps = Math.round((when.at(-1)! - t0) / SEP_MS);
	if (steps < 2) {
		return undefined;
	}
	const read = (list: number[]) => {
		let j = 0;
		return Array.from({ length: steps + 1 }, (_, i) => {
			if (i === steps) {
				return list.at(-1)!;
			}
			const t = t0 + i * SEP_MS;
			while (j < when.length - 2 && when[j + 1]! <= t) {
				j += 1;
			}
			const span = when[j + 1]! - when[j]!;
			const f = span > 0 ? Math.min(1, (t - when[j]!) / span) : 1;
			return list[j]! + (list[j + 1]! - list[j]!) * f;
		});
	};
	return { t0, dx: read(q.dx), dy: read(q.dy), dl: read(q.dl) };
};

// Eased aside off a man on the way (see keepApart, keepOff) - worked out
// before all that, on the way he was going then - over by `by` too: gone
// through with his runs if it was on them, the whole of it as they are (left
// at its old times, the next one, gone through sooner, would begin before it
// was over: him two feet over in a frame), and any still going on past `by`
// over by then. (One that would only begin after it - off a man still on his
// way then, there by then now - is not needed.) Whether any was.
const asideBy = (tr: Track, by: number, until: number, at: Sooner): boolean => {
	let changed = false;
	if (
		tr.nudges?.some((n) => at(n.t1) !== n.t1 || (n.t1 > by && n.t0 < until))
	) {
		const kept: Nudge[] = [];
		for (const n of tr.nudges) {
			if (n.t0 >= until) {
				kept.push(n);
				continue;
			}
			const t0 = at(n.t0);
			const t1 = Math.min(by, at(n.t1));
			if (t1 - t0 >= 2 * RAMP_LEAST) {
				kept.push({
					...n,
					t0,
					t1,
					ramp: Math.min(n.ramp ?? NUDGE_RAMP, (t1 - t0) / 2),
				});
			}
		}
		tr.nudges = kept.sort((a, b) => a.t0 - b.t0);
		changed = true;
	}
	const over = (q: Sep) => q.t0 + (q.dx.length - 1) * SEP_MS;
	if (
		tr.sep?.some(
			(q) => at(over(q)) !== over(q) || (over(q) > by && q.t0 < until),
		)
	) {
		const kept: Sep[] = [];
		for (const q of tr.sep) {
			if (q.t0 >= until || (over(q) <= by && at(over(q)) === over(q))) {
				kept.push(q);
				continue;
			}
			if (over(q) <= by) {
				const sped = spedUp(q, at);
				if (sped) {
					kept.push(sped);
				}
				continue;
			}
			const n = q.dx.length;
			const t0 = at(q.t0);
			const steps = Math.round((by - t0) / SEP_MS);
			if (steps < 2) {
				continue;
			}
			// (Its samples where they now fall, as many as fit.)
			const resample = (list: number[]) =>
				Array.from({ length: steps + 1 }, (_, i) => {
					const f = (i * (n - 1)) / steps;
					const j = Math.min(n - 2, Math.floor(f));
					return list[j]! + (list[j + 1]! - list[j]!) * (f - j);
				});
			kept.push({
				t0,
				dx: resample(q.dx),
				dy: resample(q.dy),
				dl: resample(q.dl),
			});
		}
		tr.sep = kept.sort((a, b) => a.t0 - b.t0);
		changed = true;
	}
	return changed;
};

// His way there, if he is still on it after `by`: his runs from when they
// set off up to the last that still takes him anywhere after then - not
// counting a creep (see floor/inGame.ts settle) with only its last inches
// left by then - and no further than where he gets to his spot (`at`): the
// last time he is as near it as he comes. Whatever he does from there on is
// not his way there. (The stepped floor has a man setting off into the play
// a beat before it is his to - steering at where it will want him, see
// stepper.ts - so on the last free throw the men up top were on their way
// in to the glass before the shot was away. Gone through quicker with his
// way there, that run was over before the official bounced the ball in:
// they ran in and stood at the elbows, inside the arc beside the shooter,
// all through his routine - Alex 2026-12-17.) The first and last of them,
// or nothing to go through quicker.
const wayThere = (
	tr: Track,
	t0: number,
	by: number,
	until: number,
	at: { x: number; y: number },
): [number, number] | undefined => {
	const on = (m: Move) => m.t0 < until && m.t1 > t0;
	// (Where he comes nearest his spot - the last time, to within a run
	// that takes him nowhere.)
	let nearest = Infinity;
	for (const m of tr.moves) {
		if (on(m)) {
			nearest = Math.min(nearest, dist(m.to, at));
		}
	}
	let there = -1;
	tr.moves.forEach((m, k) => {
		if (on(m) && dist(m.to, at) <= nearest + STILL) {
			there = k;
		}
	});
	let first = -1;
	let last = -1;
	tr.moves.forEach((m, k) => {
		if (!on(m) || k > there) {
			return;
		}
		if (first < 0) {
			first = k;
		}
		const d = dist(m.from, m.to);
		// (How much of it is still to go once the official has it.)
		const left = (d * (m.t1 - Math.max(by, m.t0))) / (m.t1 - m.t0);
		if (
			m.t1 > by &&
			d > STILL &&
			((d / (m.t1 - m.t0)) * 1000 > CREEP || left > CREEP_LEFT)
		) {
			last = k;
		}
	});
	if (last < 0) {
		return undefined;
	}
	// (A run long under way before they set off - a creep he was stepped
	// into back in the play - left as it was.)
	if (first < last && tr.moves[first]!.t0 < t0 - LONG_BEFORE) {
		first += 1;
	}
	const s = tr.moves[first]!.t0;
	if (by - s < SET_LEAST) {
		return undefined;
	}
	return [first, last];
};

// Every man there by `by`, each trip (those from `from` on: the part of the
// game being staged - see parts.ts).
export const setOnTheLane = (
	tl: CourtTimeline,
	sets: readonly LaneSet[],
	from = -Infinity,
) => {
	const touched = new Set<Track>();
	for (const { t0, by, until, men, at: spots, busy } of sets) {
		if (t0 < from || by - t0 < SET_LEAST || until <= by) {
			continue;
		}
		for (const [j, pid] of men.entries()) {
			const tr = tl.tracks.get(pid);
			const spot = spots[j];
			if (!tr || !spot) {
				continue;
			}
			const off = busy?.pid === pid ? Math.max(t0, busy.t) : t0;
			const way = wayThere(tr, off, by, until, spot);
			const at = way ? sooner(tr, way[0], way[1], by) : AS_IT_WAS;
			if (asideBy(tr, by, until, at) || way) {
				touched.add(tr);
			}
		}
	}
	if (touched.size > 0) {
		forgetTurns(touched);
	}
};
