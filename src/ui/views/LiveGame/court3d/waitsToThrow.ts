import type { Act, BallSeg, CourtTimeline } from "./director.ts";
import { rateOf } from "./dribbleClock.ts";
import { floorSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt } from "./geometry.ts";
import { LOB_WIND } from "./learned/lobs.ts";
import { isPassed, liveBall } from "./liveBall.ts";

// IT GOES IN ONCE HE IS OUT THERE. The man who takes it out of the net runs out
// over the line with it on his own legs, from wherever the shot left him, and
// the ball goes from his hands when he is there: both his feet over the line, not
// on his way over it (Rule 8 III). The director has a moment for the throw; his
// run gets him there about then. When it is a stride later, so is the throw - the
// man it is for gets it as much further on up his own way - and nobody is hurried.
//
// His hips this far out, feet - and the more the faster he is going, his back
// foot the farther behind him: so much for each ft/s - for so long (ms) as he
// throws it, and never put off longer than this.
const OUT_BY = 1.9;
const OUT_STRIDE = 0.07;
const SET_BEFORE = 150;
const MOST = 1500;
const LOOK = 25;
// (The man it is for has it in his hands this long at least before he is off
// with it or throws it on: as long as after any other catch - see AIR_AFTER in
// floor/inGame.ts.)
const IN_HAND = 150;
// (Thrown a little harder, or run down a little sooner, to make some of it up:
// down to this share of its time in the air. And given up on past this many
// stretches of what the ball does.)
export const QUICKER = 0.75;
const DEEP = 6;

const outBy = (P: Pt): number =>
	Math.max(-P.x, P.x - COURT_W, -P.y, P.y - COURT_H);

// The throw a stretch in the air goes from, as his arms have it.
export const throwOf = (
	tl: CourtTimeline,
	s: BallSeg | undefined,
): Act | undefined =>
	s?.kind === "fly" && "pid" in s.from
		? tl.tracks
				.get(s.from.pid)
				?.acts.find(
					(a) => a.anim.startsWith("pass") && a.t0 <= s.t0 && a.t1 >= s.t0,
				)
		: undefined;

// (His dribble begun later, whatever he does out of it still comes at the top of
// a bounce: as many of them as there were, each that much quicker.)
const onBeat = (s: BallSeg, next: BallSeg | undefined, t0: number) => {
	if (
		s.kind !== "hold" ||
		s.style !== "dribble" ||
		next?.kind !== "hold" ||
		next.pid !== s.pid
	) {
		return {};
	}
	const n = ((next.t0 - s.t0) / 1000) * rateOf(s);
	const whole = Math.round(n);
	return whole >= 1 && Math.abs(n - whole) < 0.01 && next.t0 > t0
		? { rate: (whole * 1000) / (next.t0 - t0) }
		: {};
};
// When he begins what he does with it while it is his - his move off the
// dribble, his shot, whether he had it yet or not: he has to have it by then.
// (Not a throw: that goes off later with it. Nor how he took it.)
const doesBy = (
	tl: CourtTimeline,
	s: BallSeg & { kind: "hold" },
	ends: number,
): number => {
	let by = Infinity;
	for (const a of tl.tracks.get(s.pid)?.acts ?? []) {
		if (
			!a.quiet &&
			!a.flash &&
			!a.anim.startsWith("pass") &&
			a.t0 < ends &&
			(a.t0 > s.t0 || (a.t1 > ends && a.anim !== "catch"))
		) {
			by = Math.min(by, Math.max(a.t0, s.t0));
		}
	}
	return by;
};
// What the ball does from its `j`th stretch on, that one put off by `by`: each
// one after it only as much later as the one before makes it, that one as short
// as it can be, till one is on time again. Nothing if none is, or a man would
// be at what he does with it before he has it, or a shot go up late. (In his hands
// before he throws it over the top as long as his arms take to go up with it.)
const putOff = (
	tl: CourtTimeline,
	ball: readonly BallSeg[],
	j: number,
	by: number,
	end: number,
): BallSeg[] | undefined => {
	const out: BallSeg[] = [];
	let t0 = ball[j]!.t0 + by;
	for (let k = j; k < Math.min(ball.length, j + DEEP); k++) {
		const s = ball[k]!;
		const ends = ball[k + 1]?.t0 ?? end;
		const own = ends - s.t0;
		if (t0 <= s.t0 + 1) {
			return out;
		}
		if (
			s.kind === "hold"
				? t0 > doesBy(tl, s, ends)
				: s.kind === "fly" && "pid" in s.from && !isPassed(ball, k)
		) {
			return undefined;
		}
		const t1 = Math.max(
			ends,
			t0 +
				// (Across into the other hand in a bounce as long as it was: no
				// bounce left to it, it is there in no time.)
				(s.kind === "hold" && s.style !== "cross"
					? Math.min(
							own,
							throwOf(tl, ball[k + 1])?.anim === "passOverhead"
								? LOB_WIND
								: IN_HAND,
						)
					: s.kind === "fly" || s.kind === "bounce"
						? own * QUICKER
						: own),
		);
		const d = t0 - s.t0;
		if (s.kind === "hold") {
			out.push({
				...s,
				t0,
				...onBeat(s, ball[k + 1], t0),
				...(s.set === undefined ? {} : { set: s.set + d }),
			});
		} else if (s.kind === "fly" || s.kind === "bounce") {
			out.push({ ...s, t0, t1 });
		} else {
			return undefined;
		}
		t0 = t1;
	}
	return undefined;
};

// THE THROW HE MAKES at `j` put off by `by` (ms), or as much of that as there is to
// spare: the ball, and the arms of everybody it goes to or from. How long it waits.
export const throwWaits = (
	tl: CourtTimeline,
	j: number,
	by: number,
): number => {
	const { ball } = tl;
	const s = ball[j];
	if (s?.kind !== "fly" || !("pid" in s.from) || !isPassed(ball, j)) {
		return 0;
	}
	const thrower = s.from.pid;
	// (Straight to him, or off the floor to him.)
	const last = "pid" in s.to ? j : j + 1;
	const got = ball[last + 1];
	if (got?.kind !== "hold") {
		return 0;
	}
	let put: BallSeg[] | undefined;
	while (by > 0 && !(put = putOff(tl, ball, j, by, tl.end))) {
		by -= LOOK;
	}
	if (!put) {
		return 0;
	}
	// (And whoever throws it on after that, his arms with it.)
	const later: [Act, number, number][] = [];
	for (let k = last - j + 1; k < put.length; k++) {
		const was = ball[j + k]!;
		const a = throwOf(tl, was);
		if (a && was.kind === "fly" && "pid" in was.from) {
			later.push([a, put[k]!.t0 - was.t0, was.from.pid]);
		}
	}
	// (The hands of the two of them go with it. Each a new one: a play gone back on
	// has the old ones still.)
	const waits = new Map(later.map(([a, d]) => [a, d]));
	for (const [pid, t, d] of [
		[thrower, s.t0, by],
		[got.pid, got.t0, (put[last + 1 - j]?.t0 ?? got.t0) - got.t0],
	] as const) {
		for (const a of tl.tracks.get(pid)?.acts ?? []) {
			if (a.t0 <= t && a.t1 >= t && !waits.has(a)) {
				waits.set(a, d);
			}
		}
	}
	for (const pid of new Set([
		thrower,
		got.pid,
		...later.map(([, , who]) => who),
	])) {
		const tr = tl.tracks.get(pid);
		if (tr) {
			tr.acts = tr.acts
				.map((a) => {
					const d = waits.get(a);
					return d ? { ...a, t0: a.t0 + d, t1: a.t1 + d } : a;
				})
				.sort((a, b) => a.t0 - b.t0);
		}
	}
	tl.ball = [...ball.slice(0, j), ...put, ...ball.slice(j + put.length)];
	return by;
};

// Every throw-in from `from` on (the part just staged). How many wait.
export const waitsToThrow = (tl: CourtTimeline, from = -Infinity): number => {
	const live = liveBall(tl);
	let n = 0;
	for (let j = 1; j < tl.ball.length; j++) {
		const { ball } = tl;
		const s = ball[j]!;
		if (
			s.kind !== "fly" ||
			s.t0 < from ||
			!("pid" in s.from) ||
			!isPassed(ball, j) ||
			!live.deadAt(s.t0 - 1)
		) {
			continue;
		}
		const tr = tl.tracks.get(s.from.pid);
		if (!tr) {
			continue;
		}
		const outAt = (t: number) => {
			const P = floorSpotOf(tr, t);
			return P ? outBy(P) : -Infinity;
		};
		let by = 0;
		let most = outAt(s.t0 - SET_BEFORE);
		for (let d = 0; d <= MOST; d += LOOK) {
			const t = s.t0 + d - SET_BEFORE;
			const out = outAt(t);
			const pace = ((out - outAt(t - LOOK)) * 1000) / LOOK;
			if (out > most + 0.05) {
				most = out;
				by = d;
			}
			if (out >= OUT_BY + OUT_STRIDE * Math.max(0, pace)) {
				break;
			}
		}
		// (Never over the line in all that time, it is no throw-in of his: the
		// pass up the floor to begin a break, say. Held on to, it went off the
		// floor at a spot his man had long run on from.)
		if (most <= 0) {
			continue;
		}
		// (Not all of that to spare: as much of it as there is.)
		if (throwWaits(tl, j, by) > 0) {
			n += 1;
		}
	}
	return n;
};
