import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { BALL_R, floorSpotOf, runSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt } from "./geometry.ts";
import { LOB_WIND } from "./learned/lobs.ts";
import { passReach } from "./learned/passAir.ts";
import { QUICKER, throwOf } from "./waitsToThrow.ts";

// THE BALL GOES TO WHERE HE IS. The director puts the ball into a man's
// hands where it has him - off the rim to the rebounder, a pass to the man
// it is for, a loose ball to the man who picks it up - and what comes after
// it can have put him somewhere else: the floor's seconds before the shot
// (see floor/inGame.ts) playing all ten from where they really are, the
// lane set. Then the ball went where it was told,
// when it was told: off the rim and 13 ft to a rebounder still on his way
// in, in a twentieth of a second; a fumbled pass bouncing away from where
// he was meant to be, not from his hands; a loose ball picked up from 6 ft
// away. Whatever put him where he is, the ball keeps to what a ball can do:
// thrown, it goes no faster than a ball is thrown, and gets to him when it
// can - his catch then; off his hands, it goes on from them; lying loose,
// it bounces and rolls on to where he picks it up. Only the ball is changed,
// nobody's run - and the game's clock is not: a catch comes a beat later.
// (Before the bodies are kept apart - see solid.ts - so who has it, or has
// it coming, as they are sorted out is who ends up with it.)

// No faster than these across the floor (feet a second): a pass out of a
// man's hands - NBA's hardest pushes and outlets - and a ball off the rim,
// a hand or the floor.
const THROWN_MOST = 60;
const LOOSE_MOST = 32;
// (His hands are this far out from where he stands, give or take - feet:
// near enough to his catch is near enough.)
const HANDS_OFF = 1.6;
// Picked up off the floor, it is no further from his feet than this (ft).
const PICK_REACH = 2.4;
// (On the move faster than this, ft/s, over this long before it, ms, he takes
// it in stride: it comes to be out ahead of him, not behind his heels.)
const IN_STRIDE = 4;
const STRIDE_MS = 100;
// Looked for every this often (ms), no later than this before the ball's
// next move (ms).
const STEP = 20;
const SPARE = 60;
// (Lost off his hands, it has this long at least to bounce away, ms.)
const BOUNCE_LEAST = 400;
// (Where he was to bend for it is right by it, this near, ft.)
const NEAR_ENOUGH = 0.3;
// Gone out of bounds, it lies at least this far past the line (feet).
const PAST_LINE = 0.4;

const where = (tr: Track, t: number): Pt =>
	floorSpotOf(tr, t) ?? runSpotOf(tr, t);
const flat = (a: Pt, b: Pt) => Math.hypot(a.x - b.x, a.y - b.y);
const out = (p: Pt) => p.x < 0 || p.x > COURT_W || p.y < 0 || p.y > COURT_H;
// The nearest spot to P past the nearest line.
const pastLine = (P: Pt): Pt => {
	const to = [
		{ d: P.x, x: -PAST_LINE, y: P.y },
		{ d: COURT_W - P.x, x: COURT_W + PAST_LINE, y: P.y },
		{ d: P.y, x: P.x, y: -PAST_LINE },
		{ d: COURT_H - P.y, x: P.x, y: COURT_H + PAST_LINE },
	].sort((a, b) => a.d - b.d)[0]!;
	return { x: to.x, y: to.y };
};

// Where the ball is as piece i begins, if it begins at a set spot.
const startOf = (s: BallSeg): Pt | undefined =>
	s.kind === "bounce"
		? s.from
		: s.kind === "rest"
			? s.at
			: s.kind === "fly" && !("pid" in s.from)
				? s.from
				: undefined;

// A loose ball (or one on its way between two spots): moved over by d - the
// whole of the piece.
const moved = (s: BallSeg, d: Pt): void => {
	if (s.kind === "bounce") {
		s.from = { ...s.from, x: s.from.x + d.x, y: s.from.y + d.y };
		s.to = { x: s.to.x + d.x, y: s.to.y + d.y };
	} else if (s.kind === "rest") {
		s.at = { ...s.at, x: s.at.x + d.x, y: s.at.y + d.y };
	} else if (s.kind === "fly") {
		if (!("pid" in s.from)) {
			s.from = { ...s.from, x: s.from.x + d.x, y: s.from.y + d.y };
		}
		if (!("pid" in s.to)) {
			s.to = { ...s.to, x: s.to.x + d.x, y: s.to.y + d.y };
		}
	}
};
const loose = (s: BallSeg | undefined): boolean =>
	s !== undefined &&
	(s.kind === "bounce" ||
		s.kind === "rest" ||
		(s.kind === "fly" && !("pid" in s.from) && !("pid" in s.to)));

// Piece i a mate's pass coming up to him off the floor: thrown, not loose, for
// all that it does not begin in a man's hands.
export const offTheFloor = (
	ball: readonly BallSeg[],
	i: number,
	team: (pid: number) => number | undefined,
): boolean => {
	const s = ball[i]!;
	const down = ball[i - 1];
	return (
		s.kind === "fly" &&
		"pid" in s.to &&
		down?.kind === "fly" &&
		"pid" in down.from &&
		!("pid" in down.to) &&
		down.to.z <= BALL_R + 0.01 &&
		down.t1 === s.t0 &&
		team(down.from.pid) === team(s.to.pid)
	);
};

// The loose ball he picks up at `t0`, the piece at i, brought on to him.
const rollsTo = (
	ball: BallSeg[],
	i: number,
	tr: Track,
	t0: number,
): boolean => {
	// (Where it lies as he takes it: the last bounce's end, and the rest
	// after it.)
	let j = i - 1;
	while (j > 0 && ball[j]!.kind === "rest") {
		j--;
	}
	const b = ball[j]!;
	if (b.kind !== "bounce" || b.free) {
		return false;
	}
	const Q = where(tr, t0);
	const d = flat(b.to, Q);
	if (d <= PICK_REACH) {
		return false;
	}
	const k = (d - HANDS_OFF) / d;
	let to = { x: b.to.x + (Q.x - b.to.x) * k, y: b.to.y + (Q.y - b.to.y) * k };
	const P = where(tr, t0 - STRIDE_MS);
	const step = flat(P, Q);
	if (
		(step * 1000) / STRIDE_MS > IN_STRIDE &&
		(to.x - Q.x) * (Q.x - P.x) + (to.y - Q.y) * (Q.y - P.y) < 0
	) {
		to = {
			x: Q.x + ((Q.x - P.x) / step) * HANDS_OFF,
			y: Q.y + ((Q.y - P.y) / step) * HANDS_OFF,
		};
	}
	// (Gone out of bounds, it stays out - rolled on to him as far as just
	// past the line, and he reaches over it for it: not back in to lie on
	// the floor as the whistle goes.)
	if (out(b.to) && !out(to)) {
		to = pastLine(to);
	}
	const off = { x: to.x - b.to.x, y: to.y - b.to.y };
	b.to = to;
	for (let r = j + 1; r < i; r++) {
		moved(ball[r]!, off);
	}
	return true;
};

// Caught later than it was to be, the piece at i in his hands, and on up over the top
// from there: thrown that much later too - his arms go up over his head with it
// from when he has it, not before - if it still gets there in time.
const upFirst = (tl: CourtTimeline, i: number, had: number): void => {
	const own = tl.ball[i]!;
	const on = tl.ball[i + 1];
	const act = throwOf(tl, on);
	if (on?.kind !== "fly" || act?.anim !== "passOverhead") {
		return;
	}
	const late = Math.min(had, LOB_WIND) - (on.t0 - own.t0);
	if (late > 0 && late <= (on.t1 - on.t0) * (1 - QUICKER)) {
		on.t0 += late;
		act.t0 += late;
		act.t1 += late;
	}
};

export const ballMeetsHands = (tl: CourtTimeline, from = -Infinity): number => {
	const ball = tl.ball;
	let changed = 0;
	const man = (pid: number) => tl.tracks.get(pid);
	for (let i = 0; i < ball.length; i++) {
		const s = ball[i]!;
		if (s.t0 < from || s.kind !== "fly" || !("pid" in s.to)) {
			continue;
		}
		const tr = man(s.to.pid);
		if (!tr) {
			continue;
		}
		// Thrown to him: no faster than a ball goes, from where it leaves -
		// to where he is when it gets there, his catch then.
		const next = ball[i + 1];
		const A =
			"pid" in s.from
				? (() => {
						const p = man(s.from.pid);
						return p ? where(p, s.t0) : undefined;
					})()
				: s.from;
		const most =
			"pid" in s.from || offTheFloor(ball, i, (pid) => man(pid)?.team)
				? THROWN_MOST
				: LOOSE_MOST;
		// (As far as it has to go: thrown by a man, out in front of the one
		// and taken out in front of the other - as its time in the air was
		// worked out, see passAir.ts.)
		const less = (d: number) => ("pid" in s.from ? passReach(d) : HANDS_OFF);
		const pace = (t: number) => {
			const d = flat(A!, where(tr, t));
			return Math.max(0, d - less(d)) / Math.max(1e-3, (t - s.t0) / 1000);
		};
		// (Caught - or got a hand to and lost: then on from his hands with
		// time left for it to bounce away.)
		const held =
			next?.kind === "hold" && next.pid === s.to.pid && next.t0 === s.t1;
		const lost =
			next?.kind === "bounce" && Math.abs(next.t0 - s.t1) < 1 && !next.free;
		if (A && (held || lost) && pace(s.t1) > most) {
			const by = lost
				? next.t1 - BOUNCE_LEAST
				: (ball[i + 2]?.t0 ?? s.t1 + 1500) - SPARE;
			let t1 = s.t1;
			for (let t = s.t1 + STEP; t <= by; t += STEP) {
				t1 = t;
				if (pace(t) <= most) {
					break;
				}
			}
			if (t1 > s.t1) {
				const had = (ball[i + 2]?.t0 ?? Infinity) - s.t1;
				s.t1 = t1;
				next!.t0 = t1;
				if (held) {
					upFirst(tl, i + 1, had);
				}
				changed++;
			}
		}
		// Off his hands - a pass he cannot hold on to, knocked loose as it
		// gets to him: on from his hands, not from where he was to be.
		const after = ball[i + 1];
		const P = loose(after) ? startOf(after!) : undefined;
		if (after && P && Math.abs(after.t0 - s.t1) < 1) {
			const Q = where(tr, s.t1);
			const d = flat(P, Q);
			if (d > HANDS_OFF) {
				const k = (d - HANDS_OFF) / d;
				const off = { x: (Q.x - P.x) * k, y: (Q.y - P.y) * k };
				for (let j = i + 1; j < ball.length && loose(ball[j]); j++) {
					moved(ball[j]!, off);
				}
				changed++;
			}
		}
	}
	// Loose, and picked up: it bounces and rolls on to where he takes it.
	for (let i = 1; i < ball.length; i++) {
		const h = ball[i]!;
		if (h.t0 < from || h.kind !== "hold" || !loose(ball[i - 1])) {
			continue;
		}
		const tr = man(h.pid);
		if (!tr) {
			continue;
		}
		if (rollsTo(ball, i, tr, h.t0)) {
			changed++;
		}
		// (And he bends to it where it is by then, not to where it was to be:
		// with his back to it, he picked it up off the floor behind him.)
		const s = ball[i - 1]!;
		const lies =
			s.kind === "rest" ? s.at : s.kind === "bounce" ? s.to : undefined;
		const down = tr.acts.find(
			(a) => a.anim === "pickup" && a.t0 <= h.t0 && a.t1 >= h.t0,
		);
		if (lies && down?.look && flat(down.look, lies) > NEAR_ENOUGH) {
			down.look = { x: lies.x, y: lies.y };
		}
	}
	return changed;
};
