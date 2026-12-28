// ON THROUGH THE CATCH AND THE THROW (see README.md, step 8a).
//
// Real men catch a pass on the move - 5.6 ft/s at the catch, median, over
// 17 NBA games of tracking - and gather after it into whatever they do with
// it: about 4 ft/s as a catch-and-shoot comes into their hands, still 2 or
// 3 a few tenths later as they go up; passed straight on or dribbled off,
// hardly slowing at all. They throw it on the move too (3.9 ft/s as it
// leaves their hands). The play lays a man's run to the spot it has him
// catch at - or throw from - as a run that ends there, stood, before the
// ball gets to him: braked from a run to a stand, sometimes in a few tenths
// of a second, and stood when it comes (0.5 ft/s at the catch, median; 0.2
// at the throw). That is the jolt, and the staged look.
//
// So the catch is a window, not a point, and the throw the same. Each such
// run is laid on through it instead:
// - on into the run he goes off on straight after it (a dribble up the
//   floor off an outlet, a drive off the catch), handed on to it at the
//   pace both runs - and the turn between them - allow;
// - or still going as the ball gets to him (about as fast as he can stop in
//   the time before he has to be stood: up into a shot, a move with his feet
//   set, his next run), and stopped on the play's spot by then. A pass on
//   from him, or anything else his legs go on under (see evaluate.ts), he
//   does on the way.
// He catches it a step short of the play's spot, along his own way in; the
// ball flies to his hands wherever they are, and whatever he does after it
// is from the play's spot, as it was.
//
// (The new sim only: called on the play's runs before they are stepped.)

import type { Act, BallSeg, Move, Track } from "../director.ts";
import { COURT_H, COURT_W, depthOf, inPlay, rimX } from "../geometry.ts";
import { RIM_INSET } from "../../courtSpots.ts";
import { alongShape, evenShape, keepThrough, paceAfter, paceAlong, pullUpFrom, pushFrom, runMs, runShape } from "../motion.ts";
import type { AnimName } from "../poses.ts";

// A run into the catch: at least this far (feet), ended no more than this
// long (ms) before the ball gets to him - or this long after.
const RUN_LEAST = 2;
const ARRIVED_WITHIN = 900;
const ARRIVING_WITHIN = 450;
// Under this far (feet), a move is him stood where he is.
const STOOD = 0.05;
// After the catch, a stride or two to stop in (ms) at the most - no more
// than he can stop in braking this hard (feet a second, a second) - and at
// the catch going no faster than this (feet a second). Too short a stride
// or two (ms) to be worth it: the run as it was.
const GATHER_MOST = 450;
const GATHER_BRAKE = 11;
const CATCH_MOST = 7;
const GATHER_LEAST = 120;
// A pass caught and held on to: his gather this long at the most (ms) - and,
// given the time, eased to a stop about this hard (feet a second, a second),
// not pulled up as hard as he can. (Real: 4.4 ft/s at the catch, 3.5 a fifth
// of a second on, 2.7 at 0.4 s, 2.1 at 0.6 - medians, 17 games; ours had
// stopped by 0.4 s.)
const HELD_GATHER_MOST = 1200;
const GATHER_EASE = 4.5;
// Going slower than this (feet a second) at the catch, it is not worth it.
const CATCH_LEAST = 1.5;
// At most this much of the run (its length) is left for after the catch.
const AFTER_MOST = 0.4;
// Off on another run this soon (ms) after the catch, he goes on into it -
// as fast through the catch as the slower of the two, no faster than this
// much over the run in's own pace (its length over its time), and no more
// of a change in the way he is going, turning into the other, than this
// (feet a second).
const ON_WITHIN = 450;
const ON_OVER = 1.5;
const TURN_MOST = 4;
// Going up off the floor, he is stood this long (ms) before it - unless
// the play has him on a run as he goes up (starting no more than this long,
// ms, before then, and no more than this long after the catch or the pick-
// up): on into it.
const UP_SET = 60;
const UP_ON = 150;
// (Going on this much the way he was (its cosine), a step of a hop is one
// run with the one into it.)
const HOP_ON = 0.7;
const UP_ON_WITHIN = 1000;
// A pass that meets the floor on its way (feet up, at most): bounced.
const BOUNCED = 0.5;
// Stood waiting on a pass he goes a long way with straight after it (this
// far, feet, at the least: the ball brought up the floor off an inbound or
// an outlet), he is off on that run already as it comes - set off up to
// this long (ms) before it gets to him, if he has been stood that long (at
// the least this long, or it is not worth it), and caught going no faster
// than this (feet a second). Not stood for it and off from a stand a beat
// after, flat out. (NBA, 6 games: men catching the inbound in their own
// backcourt were going 4.1 ft/s up the floor as it came, median, and had
// been going up it for the second before; ours were stood for it, and off
// from a stand 0.4 s later at 12 ft/s and more a second on.)
const SET_OFF_RUN = 20;
const SET_OFF_LEAD = 1200;
const SET_OFF_LEAST = 400;
const SET_OFF_PACE = 5;
// ... and off on it with the ball, he gets up to the pace he goes on at the
// way real men do in the run of play: as long as this (s) from a stand,
// whatever the pace, and as much of it as he still has to find from a
// moving start (NBA, 21 games: half of the pace he settles at in 0.95 s,
// nearly all of it by 1.8 s - a jog or a sprint alike). Not flat out, as
// the play's runs are (3 to 10 ft/s in 0.4 s off the catch); and none of
// it if the rest of the run cannot be got through in time going so.
const GO_S = 1.8;
// (No faster than this built up to, feet a second: a man flat out with it.)
const EASE_MOST = 20;

// What he can be gathering into as it starts: facing up, holding it.
const GATHER_INTO = new Set<AnimName>([
	"catch",
	"triple",
	"tripleHigh",
	"tripleSweep",
	"hold",
	"callPlay",
]);
// What he does on the go, his legs on under it (as evaluate.ts has them).
const ON_THE_GO = new Set<AnimName>([
	"catchHigh",
	"catchLow",
	"pass",
	"passSnap",
	"passBounce",
	"passBounceSnap",
	"passOverhead",
	"passOutlet",
	"passPush",
	"passBouncePush",
	"passBehind",
	"passNoLook",
	"callBall",
]);

const len = (m: Move) => Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y);

// Below both endpoint speeds evenShape rescales the entire stride.
const needsRunShape = (move: Move, distance: number, duration: number, exit: number) =>
	move.steady && distance / duration < Math.min(move.v0 ?? 0, exit);

// Recheck after changing either endpoint, the timing, or the carried speed.
const fitStride = (move: Move) => {
	if (needsRunShape(move, len(move), (move.t1 - move.t0) / 1000, move.v1 ?? 0)) {
		move.steady = false;
	}
};

// By when, after `t`, something of his wants him stood on his spot: as it
// starts (a move with his feet set), or - up into the air off it - a moment
// before he goes up.
const setAt = (a: Act): number =>
	a.jump
		? Math.max(a.t0, a.t0 + a.jump[0] * (a.t1 - a.t0) - UP_SET)
		: a.t0;

const standBy = (acts: readonly Act[], t: number): number => {
	let by = Infinity;
	for (const a of acts) {
		if (
			a.t0 <= t ||
			a.flash ||
			a.quiet ||
			GATHER_INTO.has(a.anim) ||
			ON_THE_GO.has(a.anim)
		) {
			continue;
		}
		by = Math.min(by, setAt(a));
	}
	return by;
};

// A number from 0 to 1 that depends only on a and b (rounded to whole
// numbers) - the same on every device.
const hash01 = (a: number, b: number): number => {
	let h =
		Math.imul(Math.round(a) | 0, 0x9e3779b1) ^
		Math.imul(Math.round(b) | 0, 0x85ebca77);
	h = Math.imul(h ^ (h >>> 16), 0x7feb352d);
	h = Math.imul(h ^ (h >>> 15), 0x846ca68b);
	return ((h ^ (h >>> 16)) >>> 0) / 4294967296;
};

// The value at `u` (0 to 1) of a spread with these quantiles (at SPREAD_Q:
// its tenth, quarter, half, three quarters and nine tenths) - straight
// between them, no further out than the outermost.
const SPREAD_Q = [0.1, 0.25, 0.5, 0.75, 0.9];
const quantileAt = (q: readonly number[], u: number): number => {
	if (u <= SPREAD_Q[0]!) {
		return q[0]!;
	}
	for (let k = 1; k < SPREAD_Q.length; k++) {
		if (u <= SPREAD_Q[k]!) {
			const f = (u - SPREAD_Q[k - 1]!) / (SPREAD_Q[k]! - SPREAD_Q[k - 1]!);
			return q[k - 1]! + (q[k]! - q[k - 1]!) * f;
		}
	}
	return q.at(-1)!;
};

// Quiet and flash actions release the feet at touchdown. Only their
// grounded recovery may be borrowed for another step.
const actionFreeAt = (act: Act) => {
	if (!act.flash && !act.quiet) {
		return act.t1;
	}
	return act.jump ? jumpLanding(act) : -Infinity;
};

const pinEnd = (a: Act, c: Act) => {
	if (a === c || GATHER_INTO.has(a.anim) || ON_THE_GO.has(a.anim)) {
		return -Infinity;
	}
	// A new contest needs grounded feet. Other passes can reshape an
	// existing run beneath a quiet overlay without launching a new step.
	if (CONTESTS.has(c.anim)) {
		return actionFreeAt(a);
	}
	return a.flash || a.quiet ? -Infinity : a.t1;
};

// Whether something of his other than `c` has him stood (or up in the air)
// somewhere from `t0` till `t1`.
const pinned = (
	acts: readonly Act[],
	c: Act,
	t0: number,
	t1: number,
): boolean => acts.some((a) => a.t0 < t1 && pinEnd(a, c) > t0);

// Off with the ball a long way on the run `moves[i]`: its first stretch a
// steady build from the pace he has as it starts to the pace he goes on
// at (see GO_S) - that pace no more than the rest of the run then asks of
// him. Whether it could be.
const easeOff = (moves: Move[], i: number): boolean => {
	const n = moves[i]!;
	const L = len(n);
	const T = (n.t1 - n.t0) / 1000;
	const p = n.v0 ?? 0;
	const v1 = n.v1 ?? 0;
	// (Built up to vc: how long that takes him, how far it takes him, and
	// the pace the rest of the run then has him cruise at.)
	const built = (vc: number) => {
		const R = (GO_S * Math.max(0, vc - p)) / Math.max(vc, 1e-6);
		const d1 = ((p + vc) / 2) * R;
		return {
			R,
			d1,
			cruise:
				d1 < L && R < T - 0.05
					? runShape(L - d1, T - R, vc, v1).vc
					: Number.POSITIVE_INFINITY,
		};
	};
	// (Nothing to build up to; or no pace he could build to gets him there
	// in time.)
	if (built(p).cruise <= p + 0.5 || built(EASE_MOST).cruise > EASE_MOST) {
		return false;
	}
	let lo = p;
	let hi = EASE_MOST;
	for (let k = 0; k < 30; k++) {
		const m = (lo + hi) / 2;
		if (built(m).cruise > m) {
			lo = m;
		} else {
			hi = m;
		}
	}
	const { R, d1 } = built(hi);
	if (R * 1000 < GATHER_LEAST) {
		return false;
	}
	const ux = (n.to.x - n.from.x) / L;
	const uy = (n.to.y - n.from.y) / L;
	const D = { x: n.from.x + ux * d1, y: n.from.y + uy * d1 };
	const up: Move = {
		t0: n.t0,
		t1: n.t0 + R * 1000,
		from: { ...n.from },
		to: D,
		anim: n.anim,
		...(n.face !== undefined ? { face: n.face } : {}),
		v0: p,
		v1: hi,
		steady: true,
	};
	n.from = { ...D };
	n.t0 = up.t1;
	n.v0 = hi;
	moves.splice(i, 0, up);
	return true;
};

// Stood for the pass he catches at `tc`, and off a long way straight after
// it (see SET_OFF_RUN): off on that run already, the catch a few steps
// along it, going. Whether he was.
const setOffInto = (tr: Track, tc: number): boolean => {
	const moves = tr.moves;
	// His run after it.
	let j = -1;
	for (let i = 0; i < moves.length; i++) {
		const m = moves[i]!;
		if (m.t0 >= tc - 1 && len(m) >= STOOD) {
			j = i;
			break;
		}
	}
	const n = moves[j];
	if (!n || n.t0 - tc > ON_WITHIN || len(n) < SET_OFF_RUN ||
		(n.v0 ?? 0) > 0 || (n.anim === "dribble" && n.v0 === 0)) {
		return false;
	}
	// Stood since his last run (or all along), long enough to be off first.
	let stood = 0;
	for (let i = 0; i < j; i++) {
		const m = moves[i]!;
		if (len(m) >= STOOD) {
			stood = Math.max(stood, m.t1);
		}
	}
	// Spend only the grounded part of the lead. An earlier plant can
	// shorten the run without costing the receiver the whole moving catch.
	for (const a of tr.acts) {
		if (a.t0 < n.t0 && !GATHER_INTO.has(a.anim) && !ON_THE_GO.has(a.anim)) {
			stood = Math.max(stood, actionFreeAt(a));
		}
	}
	const ts = Math.max(stood, tc - SET_OFF_LEAD);
	const lead = tc - ts;
	if (lead < SET_OFF_LEAST) {
		return false;
	}
	// Caught going as fast as he gets going in the time - a man easing
	// into it, as about as hard as real men get going (see SET_OFF_PACE) -
	// and no faster than the run has him going anyway.
	const Ln = len(n);
	const T = (n.t1 - n.t0) / 1000;
	const p = Math.min(
		SET_OFF_PACE,
		(EASE_MOST * lead) / (1000 * GO_S),
		runShape(Ln, T, 0, n.v1 ?? 0).vc,
		(2 * AFTER_MOST * Ln) / (lead / 1000),
	);
	if (p < CATCH_LEAST) {
		return false;
	}
	const g = (p * lead) / 1000 / 2;
	const ux = (n.to.x - n.from.x) / Ln;
	const uy = (n.to.y - n.from.y) / Ln;
	const C = { x: n.from.x + ux * g, y: n.from.y + uy * g };
	const into: Move = {
		t0: ts,
		t1: tc,
		from: { ...n.from },
		to: C,
		anim: "run",
		v0: 0,
		v1: p,
		// The distance above integrates a single acceleration ramp into the catch.
		steady: true,
	};
	// (Stood there no more from when he sets off.)
	const kept: Move[] = [];
	for (let i = 0; i < j; i++) {
		const m = moves[i]!;
		if (m.t1 <= ts) {
			kept.push(m);
		} else if (m.t0 < ts) {
			kept.push({ ...m, t1: ts });
		}
	}
	n.from = C;
	n.t0 = tc;
	n.v0 = p;
	moves.splice(0, j, ...kept, into);
	easeOff(moves, kept.length + 1);
	return true;
};

// The hop owns its landing spot and timing, even when the last
// dribble returns partway through a step-back or lateral hop.
const isStepBackMove = (tr: Track, m: Move) =>
	tr.acts.some(
		(a) => a.anim === "stepBack" && a.t0 <= m.t0 && a.t1 === m.t1,
	);

// Check both sides before changing either one. A catch join must
// preserve the outside speeds and stay within the available stride time.
const fitsCatchStride = (move: Move, v0: number, v1: number, end = move.t1) => {
	if (move.steady || move.face !== undefined) {
		return false;
	}
	const distance = len(move);
	const shape = runShape(distance, (end - move.t0) / 1000, v0, v1);
	return shape.v0 === v0 && shape.v1 === v1 &&
		shape.vc <= Math.max(TOP_RUN, moveShape(move, distance).vc);
};

// Lays the run that brings him to his catch at `tc` on through it, if the
// play has him stood there for it. Whether it did.
export const carryThrough = (
	tr: Track,
	tc: number,
	// The set's spacing: runs a man makes on his own, as the set has him go
	// (see loop.ts) - the stride or two after one of them, too.
	spacing?: Set<Move>,
	// A pass he catches: gathered as a man with it in his hands does (see
	// HELD_GATHER_MOST).
	caught = false,
	shot?: Act,
	receptionTime?: number,
	tracks?: ReadonlyMap<number, Track>,
): boolean => {
	// A quick catch can arrive after the shooting dip has started.
	// Use the same plant deadline as a live dribble pickup, and never
	// launch a new run through an active shot.
	// Overlapping actions need the earliest active plant regardless of
	// array order. Quiet and flash recoveries free the feet at touchdown.
	let activePlant = Infinity;
	for (const a of tr.acts) {
		if (!a.jump || !a.anim.startsWith("shoot") || tc < a.t0 || tc >= a.t1) {
			continue;
		}
		if ((a.quiet || a.flash) && tc >= a.t0 + a.jump[1] * (a.t1 - a.t0)) {
			continue;
		}
		activePlant = Math.min(activePlant, setAt(a));
	}
	if (caught && activePlant === Infinity && setOffInto(tr, tc)) {
		return true;
	}
	const moves = tr.moves;
	// The run in: the last of his that ends about the catch, nothing but
	// standing after it till then.
	let k = -1;
	for (let i = moves.length - 1; i >= 0; i--) {
		const m = moves[i]!;
		if (m.t0 >= tc) {
			continue;
		}
		const L = len(m);
		if (L < STOOD) {
			continue;
		}
		if (
			L >= RUN_LEAST &&
			(!(m.v1 ?? 0) || (caught && m.anim === "run" && m.t1 === tc)) &&
			m.t1 >= tc - ARRIVED_WITHIN &&
			m.t1 <= tc + ARRIVING_WITHIN
		) {
			k = i;
		}
		break;
	}
	if (k < 0) {
		return false;
	}
	const m = moves[k]!;
	// A pickup refits the entire incoming run. If it spans the pass,
	// leave it to throughJumpers to split at the original catch first.
	if (receptionTime !== undefined && m.t0 < receptionTime && receptionTime < m.t1) {
		return false;
	}
	if (isStepBackMove(tr, m)) {
		return false;
	}
	const L = len(m);
	const ux = (m.to.x - m.from.x) / L;
	const uy = (m.to.y - m.from.y) / L;
	// Stood by the next thing that wants him stood, or the next run of his.
	// standBy only sees upcoming acts. A pickup during the shooting dip
	// must still finish its ground gather before the scheduled takeoff.
	const stand = Math.min(
		standBy(tr.acts, tc),
		shot ? setAt(shot) : Infinity,
		activePlant,
	);
	if (stand <= tc) {
		return false;
	}
	let j = -1;
	for (let i = k + 1; i < moves.length; i++) {
		if (len(moves[i]!) >= STOOD) {
			j = i;
			break;
		}
	}
	const n = j >= 0 ? moves[j]! : undefined;

	const alignment = n
		? (ux * (n.to.x - n.from.x) + uy * (n.to.y - n.from.y)) / len(n)
		: 1;
	const reversal = caught && n?.anim === "dribble" && alignment < STAND_ON;
	let planted = false;
	// A scheduled stop on either stride also binds the other side.
	// Keep its timestamp instead of extending the gather into the wait.
	const markedPlant = caught && n?.anim === "dribble" && m.t1 === tc &&
		(m.v1 === 0 || n.v0 === 0);
	if ((reversal || markedPlant) && n && n.t0 >= tc && n.t0 - tc <= ON_WITHIN &&
		!isStepBackMove(tr, n) && m.to.x === n.from.x && m.to.y === n.from.y &&
		(m.v1 || n.v0) && len(n) >= RUN_LEAST) {
		if ((m.v1 && !fitsCatchStride(m, m.v0 ?? 0, 0)) ||
			(n.v0 && !fitsCatchStride(n, 0, n.v1 ?? 0))) {
			return false;
		}
		m.v1 = 0;
		n.v0 = 0;
		if (markedPlant) {
			return true;
		}
		planted = true;
	}
	// Equal speeds can still exceed the turn budget when the receiver
	// cuts across his approach. Use the same limit as a live drive.
	const turnLimit = driveTurnLimit(alignment);
	const reconcile = caught && m.v1 && n?.anim === "dribble" && n.v0 !== 0 &&
		!reversal && n.t0 >= tc && (n.t0 > tc || m.v1 !== n.v0 || m.v1 > turnLimit) &&
		n.t0 <= stand && n.t0 - tc <= ON_WITHIN &&
		len(n) >= RUN_LEAST && m.to.x === n.from.x && m.to.y === n.from.y;
	if (!planted && ((m.v1 && !reconcile) || (caught && n?.anim === "dribble" &&
		n.t0 - tc <= ON_WITHIN && (m.v1 === 0 || n.v0 === 0)))) {
		return false;
	}

	// A separation hop has its own entry velocity. Brake the drive
	// up to its plant below, without carrying speed across the cut.
	const stepBack = n && isStepBackMove(tr, n);

	// On into his next run, straight off the catch - or up into the air on
	// it: the play carrying him on through his jump (a drift, the last of a
	// hop into it), he goes up going, as a man must to go anywhere in the
	// air. (A run the play has him make going already - its pace up off the
	// floor - no faster than that.)
	// (The first of a hop into the air the play has him make, going on the
	// way he was: one run with the one in, carried on into the rest of it.)
	if (
		n &&
		!stepBack &&
		len(n) < RUN_LEAST &&
		(n.v1 ?? 0) > 0 &&
		n.t0 - m.t1 <= 1 &&
		n.t0 <= stand + UP_SET &&
		alignment >= HOP_ON
	) {
		m.to = { ...n.to };
		m.t1 = n.t1;
		m.v1 = n.v1;
		fitStride(m);
		moves.splice(k + 1, j - k);
		return true;
	}
	const upOn =
		n !== undefined &&
		stand < Infinity &&
		n.t0 >= stand - UP_ON &&
		n.t0 - tc <= UP_ON_WITHIN;
	if (
		n &&
		!stepBack &&
		(n.t0 - tc <= ON_WITHIN || upOn) &&
		n.t0 <= stand + UP_SET &&
		(len(n) >= RUN_LEAST || (n.v1 ?? 0) > 0)
	) {
		const Ln = len(n);
		const D = (n.t0 - m.t0) / 1000;
		const p = Math.min(
			m.v1 || Infinity,
			runShape(L, D, m.v0 ?? 0, 0).vc,
			(n.v0 ?? 0) ||
				runShape(Ln, (n.t1 - n.t0) / 1000, 0, n.v1 ?? 0).vc ||
				Infinity,
			(ON_OVER * L) / D,
			turnLimit,
		);
		// A scalar turn limit still permits nonzero speed through a
		// reversal. Use the drive planner's direction test before joining
		// a catch to a dribble, otherwise use the braking window below.
		if (!reversal && p >= CATCH_LEAST) {
			if (reconcile && (!fitsCatchStride(m, m.v0 ?? 0, p, n.t0) ||
				!fitsCatchStride(n, p, n.v1 ?? 0))) {
				return false;
			}
			m.t1 = n.t0;
			m.v1 = p;
			n.v0 = p;
			fitStride(m);
			fitStride(n);
			moves.splice(k + 1, j - k - 1);
			// (Off with the ball a long way: up to his pace as a man gets
			// there - see GO_S.)
			if (caught && Ln >= SET_OFF_RUN) {
				easeOff(moves, k + 1);
			}
			return true;
		}
	}

	if (reconcile) {
		return false;
	}

	// Or stopped on his spot a stride or two after it.
	const gatherMost = caught ? HELD_GATHER_MOST : GATHER_MOST;
	const cap = Math.min(tc + gatherMost, stand, n?.t0 ?? Infinity);
	const most = (cap - tc) / 1000;
	if (most * 1000 < GATHER_LEAST) {
		return planted;
	}
	const D = (m.t1 - m.t0) / 1000;
	// (As fast as he was running, at the most - and no faster than he can
	// stop from in the time: into whatever has him stood, still going till
	// it; nothing coming, eased to a stop over as long as that takes. Nor
	// so far it leaves too much of the run: in that, pulled up harder - as
	// hard as he can at the most, then slower at the catch.)
	let p = Math.min(
		runShape(L, D, m.v0 ?? 0, 0).vc,
		CATCH_MOST,
		GATHER_BRAKE * most,
	);
	let T2 =
		caught && cap >= tc + gatherMost ? Math.min(most, p / GATHER_EASE) : most;
	const room = AFTER_MOST * L;
	if ((p * T2) / 2 > room) {
		p = Math.min(p, Math.sqrt(2 * GATHER_BRAKE * room));
		T2 = (2 * room) / p;
	}
	if (p < CATCH_LEAST || T2 * 1000 < GATHER_LEAST) {
		return planted;
	}
	const g = (p * T2) / 2;
	const S = { ...m.to };
	const C = { x: S.x - ux * g, y: S.y - uy * g };
	const end = tc + T2 * 1000;
	const approach = { ...m, to: C, t1: tc, v1: p };
	fitStride(approach);
	const gather: Move = {
		// Match the integrated slowdown (g = p * T2 / 2) in staging and playback.
		steady: true,
		t0: tc,
		t1: end,
		from: { ...C },
		to: S,
		anim: m.anim,
		v0: p,
		v1: 0,
		...(m.face !== undefined ? { face: m.face } : {}),
	};
	// This provisional stop survives if the later moving jump cannot
	// fit. Check both sides of pickup before changing shared moves.
	if (tracks && (!driveStrideClear(tracks, tr, approach) ||
		!driveStrideClear(tracks, tr, gather))) {
		return planted;
	}
	Object.assign(m, approach);
	// (What had him stood on his spot meanwhile starts once he is.)
	const after: Move[] = [];
	for (let i = k + 1; i < moves.length; i++) {
		const o = moves[i]!;
		if (o.t0 >= end) {
			after.push(o);
		} else if (o.t1 > end) {
			const later = { ...o, t0: end };
			if (spacing?.has(o)) {
				spacing.add(later);
			}
			after.push(later);
		}
	}
	if (spacing?.has(m)) {
		spacing.add(gather);
	}
	moves.splice(k + 1, moves.length - k - 1, gather, ...after);
	return true;
};

// Every pass in play - thrown, and caught by a man of his own side or
// picked off - laid on through its throw and through its catch where the
// play has the man stood for it. (Its catches first: a pass thrown straight
// off one is thrown on the way out of it already.) How many it laid.
export const throughPasses = (
	tracks: ReadonlyMap<number, Track>,
	ball: readonly BallSeg[],
	spacing?: Set<Move>,
): number => {
	let n = 0;
	const thrown: [number, number][] = [];
	for (let k = 1; k < ball.length; k++) {
		const f = ball[k]!;
		if (f.kind !== "fly" || f.dead || !("pid" in f.from)) {
			continue;
		}
		// (To a man, or off the floor to one: not his shot.)
		const g = ball[k + 1];
		const to =
			"pid" in f.to
				? f.to.pid
				: f.to.z < BOUNCED &&
					  g?.kind === "fly" &&
					  !g.dead &&
					  "pid" in g.to &&
					  !("pid" in g.from)
					? g.to.pid
					: undefined;
		if (to === undefined) {
			continue;
		}
		thrown.push([f.from.pid, f.t0]);
		const s = ball["pid" in f.to ? k + 1 : k + 2];
		const tr = tracks.get(to);
		if (
			s?.kind === "hold" &&
			s.pid === to &&
			tr &&
			carryThrough(tr, s.t0, spacing, true)
		) {
			n++;
		}
	}
	for (const [pid, t] of thrown) {
		const tr = tracks.get(pid);
		if (tr && carryThrough(tr, t, spacing)) {
			n++;
		}
	}
	return n;
};

// Catch timing follows uninterrupted control, even if the player
// holds the ball before starting a dribble or changes dribble style.
const controlStartIndex = (ball: readonly BallSeg[], shot: number, pid: number) => {
	let i = shot;
	while (i > 0) {
		const segment = ball[i - 1]!;
		if (segment.kind !== "hold" || segment.pid !== pid) {
			break;
		}
		i--;
	}
	return i;
};

const receptionAt = (ball: readonly BallSeg[], shot: number, pid: number) => {
	const first = controlStartIndex(ball, shot, pid);
	const tc = ball[first]!.t0;
	const pass = ball[first - 1];
	return pass?.kind === "fly" && !pass.dead && pass.t1 === tc &&
		"pid" in pass.to && pass.to.pid === pid ? tc : undefined;
};

// The first hold after the final bounce is the pickup. Later hold
// markers leave it unchanged. Never look through a pass or another owner.
const lastDribbleBefore = (
	ball: readonly BallSeg[],
	shot: number,
	pid: number,
): number => {
	for (let i = shot - 1; i >= 0; i--) {
		const seg = ball[i]!;
		if (seg.kind !== "hold" || seg.pid !== pid) {
			break;
		}
		if (seg.style !== "hold") {
			return i;
		}
	}
	return -1;
};

// Pickup depends on the last bounce, but the drive can use the whole
// uninterrupted dribble. Repeated markers don't restart possession.
const dribbleStart = (ball: readonly BallSeg[], last: number) => {
	const final = ball[last]!;
	let start = final.t0;
	if (final.kind === "hold" && final.style === "dribble") {
		for (let i = last - 1; i >= 0; i--) {
			const seg = ball[i]!;
			if (seg.kind !== "hold" || seg.pid !== final.pid || seg.style !== final.style) {
				break;
			}
			start = seg.t0;
		}
	}
	return start;
};

const jumpLanding = (a: Act) => a.t0 + a.jump![1] * (a.t1 - a.t0);

// Recovery from an earlier shot can overlap the next release. Use
// the same airborne interval for the gather, drift and defender clearance.
const jumperAtRelease = (tr: Track, release: number) =>
	tr.acts.find((a) => {
		if (!a.jump || !a.anim.startsWith("shoot")) {
			return false;
		}
		const duration = a.t1 - a.t0;
		return a.t0 + a.jump[0] * duration <= release &&
			release <= jumpLanding(a);
	});

// Every jumper off the dribble - a pull-up - laid on through his pick-up:
// still going as he takes it into his hands, the stride or two of his
// gather under him, stopped on the play's spot a moment before he goes up.
// (Real pull-ups: 5.7 ft/s 0.6 s before it leaves his hands, 4.8 at 0.4 s,
// median, over the 17 games.) How many it laid.
export const throughPullUps = (
	tracks: ReadonlyMap<number, Track>,
	ball: readonly BallSeg[],
	spacing?: Set<Move>,
): number => {
	let n = 0;
	for (let k = 2; k < ball.length; k++) {
		const f = ball[k]!;
		if (f.kind !== "fly" || f.dead || !("pid" in f.from) || "pid" in f.to) {
			continue;
		}
		const pid = f.from.pid;
		const last = lastDribbleBefore(ball, k, pid);
		if (last < 0 || last === k - 1) {
			continue;
		}
		const up = ball[last + 1]!;
		// (His shot: up off the floor with it.)
		const tr = tracks.get(pid);
		// Early releases can precede lift, but a recovery after landing
		// cannot supply the plant deadline for a new shot.
		const shot = (tr && jumperAtRelease(tr, f.t0)) ?? tr?.acts.find(
			(a) => a.jump !== undefined && a.t0 <= f.t0 && f.t0 <= jumpLanding(a),
		);
		const jumper = shot?.anim.startsWith("shoot") ? shot : undefined;
		const reception = jumper && receptionAt(ball, k, pid);
		if (tr && shot && carryThrough(tr, up.t0, spacing, false, jumper, reception, tracks)) {
			n++;
		}
	}
	return n;
};

// CONTESTS. Real defenders are still coming as a jumper leaves the
// shooter's hands - 6.5 ft/s at 4.7 ft off him, median, over the 17 games;
// 7.9 at 5.1 ft off a quick catch - moving on 92 shots in 100, about 30
// degrees off straight at him, and carry on in after it, up into the air
// with it and down beyond, by him. The play laid his closeout as a run that
// ended on its spot (the room it gives the shooter), stood, and his hand
// up from there - or had him stood on that spot all along, or still on his
// way to it as he went up, stopping in the air. Laid on through it
// instead: on his spot as it leaves the shooter's hands, as before (how
// open the shot is, is the play's), but still coming - off the floor going
// (on at that pace in the air, as a man must), braking once he is down -
// and no nearer the shooter than a man gets. Stood there all along, he was
// stood a step or two further off it, and comes in through it; drifting in
// too near it to get going that fast, he pulls up first. Whatever the play
// has him do next waits till he is down (and, if it must, no longer: off
// on it once he is stood).

const CONTESTS = new Set<AnimName>(["contest", "contestTwo", "contestFace"]);
// How fast the nearest man is going as it leaves the shooter's hands, and
// how far off straight at him (degrees) - off a catch he shot within a
// second (QUICK, ms), and off one he held: 1,504 real jumpers from 10 to 30
// ft (see SPREAD_Q). Each man's own draw from it (not leaning made or
// missed: how open it is does that), no faster than his way in allows.
const QUICK = 1000;
const CLOSE_PACE_QUICK = [3, 5, 7.9, 10.8, 13];
const CLOSE_PACE_HELD = [2, 3.5, 5.6, 8.1, 10.4];
const CLOSE_ANGLE_QUICK = [0, 12.7, 24.6, 39.2, 62.8];
const CLOSE_ANGLE_HELD = [0, 16.6, 36.6, 64.4, 80];
// Stopped no nearer the shooter than this (feet, middle to middle) braking
// this hard once he is down (feet a second, a second).
const CLOSE_NEAR = 1.5;
const LAND_BRAKE = 15;
// Stood on his spot for it: from this far further off it at the least, and
// at the most (feet) - far enough to get going as fast as his draw (at this
// much a second, a second) - and no more than this long before he goes up
// (ms) on it.
const LUNGE_LEAST = 1.5;
const LUNGE_MOST = 4.5;
const LUNGE_ACC = 10;
const LUNGE_STOOD = 5000;
// (Coming onto it any faster than this, feet a second, he is on his way.)
const LUNGE_STILL = 1.5;
// (On it: both ends this near his spot, feet.)
const ON_SPOT = 1.2;
// A run in of at least this far (feet) - his choppy steps in, say - ended
// no more than ARRIVED_WITHIN before he goes up, or this long (ms) after;
// his way in from no more than CLOSE_BACK (ms) before he goes up; and a
// contest going up no later than UP_AFTER (ms) after the shot does (a late
// hand up, still coming as it goes).
const CLOSE_RUN_LEAST = 1;
const CLOSE_LATE = 50;
const CLOSE_BACK = 1600;
const UP_AFTER = 400;
// (On the one way: each step of it this near the way to the spot, its
// cosine.)
const CLOSE_ONE_WAY = 0.7;
// (Bent by him by no more than this (radians), tried this much at a time.)
const BEND_MOST = 0.6;
const BEND_STEP = 0.1;
// Where he stops (or goes on from): a step inside the lines (feet) - and
// the play's next run of his from there no more than this much (feet a
// second) harder than from where it had him.
const IN = 1;
const NEXT_HARDER = 1;
// (A closeout's, more: a real man flies on by the shooter and has further
// to come back.)
const CLOSE_NEXT_HARDER = 3;
// (Stood still at least this long, ms, after a run of his put off.)
const STOOD_LEAST = 50;
// (No run in faster than this on average, feet a second.)
const TOP_RUN = 18;

// Landing moves the next stride's origin and can shorten its duration.
// Refit only after both changes so playback carries the braking speed
// into that stride and preserves its planned exit.
const resumeAfterLanding = (move: Move, from: Move["from"], speed: number) => {
	move.from = { ...from };
	move.v0 = speed;
	fitStride(move);
};

const moveShape = (m: Move, distance: number) =>
	(m.steady ? evenShape : runShape)(
		distance,
		(m.t1 - m.t0) / 1000,
		m.v0 ?? 0,
		m.v1 ?? 0,
	);

// Evaluate the refitted playback stride, including any change in start
// time or pacing. Never worsen an already over-budget scripted run.
const fitRecovery = (
	move: Move,
	from: Move["from"],
	speed: number,
	t0 = move.t0,
	t1 = move.t1,
) => {
	const exit = { ...move, t0, t1 };
	resumeAfterLanding(exit, from, speed);
	const peak = moveShape(exit, len(exit)).vc;
	return peak <= TOP_RUN || peak <= moveShape(move, len(move)).vc ? exit : undefined;
};

// Sample movement independently of the defensive animation so
// contest planning preserves the gap through acceleration and braking.
export const spotAt = (tr: Track, t: number): { x: number; y: number } =>
	sampleSpot(tr, t, false);

const sampleSpot = (tr: Track, t: number, planningPickup: boolean) => {
	let at = tr.start;
	for (const m of tr.moves) {
		if (m.t0 > t) {
			break;
		}
		if (t < m.t1 && m.t1 > m.t0) {
			// Before pickup planning, an unpaced dribble still has a provisional stop.
			const provisional =
				planningPickup && m.anim === "dribble" && !m.steady && !m.v0 && !m.v1;
			// Constant-speed flight is already linear. Preserve exact release coordinates.
			const L = provisional ? 0 : len(m);
			const uniform =
				m.v0 !== undefined && m.v0 === m.v1 &&
				Math.abs(L - (m.v0 * (m.t1 - m.t0)) / 1000) < 1e-6;
			const u =
				L > 0 && !uniform
					? alongShape(moveShape(m, L), (t - m.t0) / 1000) / L
					: (t - m.t0) / (m.t1 - m.t0);
			return {
				x: m.from.x + (m.to.x - m.from.x) * u,
				y: m.from.y + (m.to.y - m.from.y) * u,
			};
		}
		at = m.to;
	}
	return { ...at };
};

// How near (feet) the way from A to B comes to Q.
const nearest = (
	A: { x: number; y: number },
	B: { x: number; y: number },
	Q: { x: number; y: number },
): number => {
	const dx = B.x - A.x;
	const dy = B.y - A.y;
	const L2 = dx * dx + dy * dy;
	const u =
		L2 < 1e-9
			? 0
			: Math.max(0, Math.min(1, ((Q.x - A.x) * dx + (Q.y - A.y) * dy) / L2));
	return Math.hypot(A.x + dx * u - Q.x, A.y + dy * u - Q.y);
};

// With constant braking the relative path is quadratic. Its greatest
// deviation from the chord occurs at the midpoint. Subdivide only when
// that deviation could change the clearance decision.
const clearBrake = (
	relative: (t: number) => { x: number; y: number },
	start: number,
	end: number,
	near: number,
): boolean => {
	const a = relative(start);
	const b = relative(end);
	const mid = (start + end) / 2;
	const m = relative(mid);
	const gap = nearest(a, b, { x: 0, y: 0 });
	const error = Math.hypot(m.x - (a.x + b.x) / 2, m.y - (a.y + b.y) / 2);
	if (gap >= near + error) {
		return true;
	}
	if (gap + error < near || error < 1e-6) {
		return false;
	}
	return clearBrake(relative, start, mid, near) && clearBrake(relative, mid, end, near);
};

// How a run is laid on up into a jump (see upThrough).
type FlightPoint = { t: number; x: number; y: number };

type UpThrough = {
	approachOpponent?: ReadonlyMap<number, Track>;
	followRelease?: boolean;
	lateFlight?: { shooter: Track; land: number };
	landingBrake?: Pick<Move, "from" | "to"> & { start: number; end: number; shooter: Track };
	riseStart?: FlightPoint;
	airBrake?: { shooter: Track; start: number; end: number };
	approachFlight?: FlightPoint;
	turnAtRelease?: boolean;
	retreatPaces?: readonly number[];
	flight?: [FlightPoint, FlightPoint];
	// Kept this far (feet) off each of these, at the least, where he goes
	// - and, `bend`, bent by the first of them as he goes up if he must.
	avoid: readonly { x: number; y: number }[];
	near: number;
	bend: boolean;
	// The fastest he goes through it (feet a second).
	most: number;
	// The run in may carry him on up off the floor, to `r` at the most.
	carried: boolean;
	// His way in from no longer than this (ms) before he goes up - and, from
	// stood, `wait`, set off on it as late as gets him there that fast (not
	// a walk all the way).
	back: number;
	wait: boolean;
	// The play's runs either side of it give way: his way in may be a run
	// still going as he goes up (cut where it has him at `r`), and his next
	// may wait till he is down and slowed for it - or, stood once he is,
	// set off from there.
	give: boolean;
	// How much harder (feet a second, at its cruise) the play's next run of
	// his may be made, from where he comes to.
	harder: number;
};

// Lays his run into the act `c` - up off the floor - on through it, if the
// play has him stood for it: on the play's spot at `r` (as the shot leaves
// the shooter's hands, or the ball comes to his own), still going. Whether
// it did.
const upThrough = (
	tr: Track,
	c: Act,
	r: number,
	o: UpThrough,
	originalSpot?: { x: number; y: number },
	checkWait = true,
): boolean => {
	if (!c.jump) {
		return false;
	}
	const D = c.t1 - c.t0;
	const off = c.t0 + c.jump[0] * D;
	const down = c.t0 + c.jump[1] * D;
	const moves = tr.moves;
	let k = -1;
	// (And the last move of the run he is on then - his way in, to the
	// play's spot at `r` on it.)
	let ke = -1;
	let C = { x: 0, y: 0 };
	for (let i = moves.length - 1; i >= 0; i--) {
		const m = moves[i]!;
		if (m.t0 >= off) {
			continue;
		}
		const L = len(m);
		if (L < STOOD) {
			continue;
		}
		if (o.give && m.t1 >= off - o.back) {
			let e = i;
			while (
				(moves[e]!.v1 ?? 0) &&
				e + 1 < moves.length &&
				(moves[e + 1]!.v0 ?? 0) &&
				Math.abs(moves[e + 1]!.t0 - moves[e]!.t1) <= 1
			) {
				e++;
			}
			const me = moves[e]!;
			if (
				!(me.v1 ?? 0) &&
				(e > i || m.t1 > off + CLOSE_LATE) &&
				me.t1 <= down + ON_WITHIN
			) {
				k = i;
				ke = e;
				C = spotAt(tr, Math.min(r, me.t1));
				break;
			}
		}
		if (
			!(m.v1 ?? 0) &&
			m.t1 >= off - (o.wait ? o.back : ARRIVED_WITHIN) &&
			m.t1 <= (o.carried ? Math.max(off + CLOSE_LATE, r) : off + CLOSE_LATE)
		) {
			k = i;
			ke = i;
			C = m.to;
		}
		break;
	}
	if (k < 0) {
		return false;
	}
	// A late contest must cross the original release spot before takeoff.
	// A staged lunge has already moved the approach, so use its saved spot.
	const late = o.bend && r < off;
	const reach = late ? r : off;
	// Even within CLOSE_LATE, the defender can still be approaching at
	// release. Anchor the contest to his live position on that step.
	if (late || (o.bend && r < moves[ke]!.t1)) {
		C = originalSpot ?? spotAt(tr, r);
	}
	// (His way in: the run - choppy steps and all, and the shuffle onto the
	// spot it ends with - that ends there, back as far as it goes on the one
	// way, at the most `back` before he goes up, and with nothing of his
	// that has him stood on the way.)
	if (pinned(tr.acts, c, moves[k]!.t0, off)) {
		return false;
	}
	const canTrimWait = (index: number) => {
		const wait = moves[index]!;
		const next = moves[index + 1]!;
		return !wait.steady && wait.face === undefined &&
			!wait.v0 && !wait.v1 && len(wait) === 0 &&
			wait.to.x === next.from.x && wait.to.y === next.from.y &&
			wait.t1 <= next.t0;
	};
	let k0 = k;
	while (k0 > 0) {
		const b = moves[k0]!;
		// A stationary stand can encode the same wait as a gap. Only
		// absorb it with a valid incoming step, subject to the same pins.
		let previous = k0 - 1;
		while (o.wait && previous > 0 && canTrimWait(previous)) {
			previous--;
		}
		const a = moves[previous]!;
		if (previous < k0 - 1 && (
			a.v1 || b.v0 || a.t1 > moves[previous + 1]!.t0 ||
			a.to.x !== b.from.x || a.to.y !== b.from.y
		)) {
			break;
		}
		const La = len(a);
		const Lc = Math.hypot(C.x - a.from.x, C.y - a.from.y);
		if (
			(o.wait ? a.t1 > b.t0 + 1 : Math.abs(a.t1 - b.t0) > 1) ||
			!(
				b.v0 ||
				(k0 === k && len(b) < CLOSE_RUN_LEAST) ||
				(o.wait && !(a.v1 ?? 0))
			) ||
			La < STOOD ||
			off - a.t0 > o.back ||
			pinned(tr.acts, c, a.t0, b.t0) ||
			Lc < 1e-6 ||
			((a.to.x - a.from.x) * (C.x - a.from.x) +
				(a.to.y - a.from.y) * (C.y - a.from.y)) /
				(La * Lc) <
				CLOSE_ONE_WAY
		) {
			break;
		}
		k0 = previous;
	}
	const m = moves[k0]!;
	const prior = moves[k0 - 1];
	// Phase boundaries at the same spot do not restart the minimum stand.
	let firstWait = k0;
	while (o.bend && o.wait && firstWait > 0 && canTrimWait(firstWait - 1)) {
		firstWait--;
	}
	const idle = firstWait < k0 ? moves[firstWait] : undefined;
	// Only the uninterrupted wait after the last planted action is
	// available. Resolve it once for every candidate angle and pace.
	let earliest = o.bend && o.wait && !m.v0 && !m.steady
		? Math.max(0, off - o.back, idle ? idle.t0 + STOOD_LEAST : prior?.t1 ?? 0)
		: m.t0;
	if (earliest < m.t0) {
		for (const action of tr.acts) {
			if (action.t0 < m.t0) {
				earliest = Math.max(earliest, pinEnd(action, c));
			}
		}
	}

	if (Math.hypot(C.x - m.from.x, C.y - m.from.y) < CLOSE_RUN_LEAST) {
		return false;
	}
	let j = -1;
	for (let i = ke + 1; i < moves.length; i++) {
		if (len(moves[i]!) >= STOOD) {
			j = i;
			break;
		}
	}
	const n = j >= 0 ? moves[j]! : undefined;
	if (n && n.t0 < down && !o.give) {
		return false;
	}
	const L = Math.hypot(C.x - m.from.x, C.y - m.from.y);
	const ux = (C.x - m.from.x) / L;
	const uy = (C.y - m.from.y) / L;
	const air = (down - off) / 1000;
	// He goes on the way he came - or, coming at the shooter, bends by
	// him as he goes up (no more of a change in the way he is going than
	// TURN_MOST, nor of a turn than this): by him on the side he is off to.
	const S0 = o.avoid[0];
	const side = S0 && ux * (S0.y - C.y) - uy * (S0.x - C.x) > 0 ? -1 : 1;
	// If the shooter crosses during flight or the landing brake, the side
	// clear at release may be occupied before the defender stops.
	const across = (point: Move["to"] | undefined) =>
		point && side * (ux * (point.y - C.y) - uy * (point.x - C.x)) > 0;
	const crosses = across(o.flight?.[1]) || across(o.landingBrake?.to);
	// Bending away at release puts takeoff on the opposite side.
	// Try both arcs if the rising shooter was closer to the approach
	// line there, before relaxing clearance on the way up.
	const rise = o.flight?.[0];
	const driftingAway = rise && S0 && rise.t < r &&
		side * (ux * (rise.y - S0.y) - uy * (rise.x - S0.x)) > 0;
	const wayAt = (th: number) => {
		const c = Math.cos(th * side);
		const sn = Math.sin(th * side);
		return { x: ux * c - uy * sn, y: uy * c + ux * sn };
	};
	// Where he goes up from, coming at `v` and going on `w`: on the play's
	// spot at `r`.
	const upAt = (v: number, w: { x: number; y: number }) => {
		const s = (v * (off - r)) / 1000;
		return s >= 0 && !o.turnAtRelease
			? { x: C.x + ux * s, y: C.y + uy * s }
			: { x: C.x + w.x * s, y: C.y + w.y * s };
	};
	// Down, he brakes to a stop - or, off on the play's next run of his soon
	// after (to the boards, say), on into it as fast as the turn allows.
	const Pt = (x: number, y: number) => ({ x, y });
	type Plan = {
		w: { x: number; y: number };
		X: { x: number; y: number };
		Y: { x: number; y: number };
		E: { x: number; y: number };
		end: number;
		p: number;
		go: number;
		at: number;
		till: number;
		halt?: { t: number; Q: { x: number; y: number } };
	};
	// At release or later, every bend approaches the same spot. The
	// pace search revisits the same durations from rest across bends
	// and exit speeds. Share only those samples within this approach.
	const peaks = reach === r && o.wait ? new Map<number, number>() : undefined;
	// (When he sets off to reach release or takeoff at speed `v`.)
	// (Or from `from`, going `v0` then.)
	const goFor = (
		v: number,
		Lin: number,
		from = m.t0,
		v0 = m.v0 ?? 0,
	): number | undefined => {
		const T = (reach - from) / 1000;
		const peak = (time: number) => {
			if (!peaks || Lin !== L || v0 !== 0) {
				return runShape(Lin, time, v0, 0).vc;
			}
			let speed = peaks.get(time);
			if (speed === undefined) {
				speed = runShape(Lin, time, v0, 0).vc;
				peaks.set(time, speed);
			}
			return speed;
		};
		if (v <= peak(T)) {
			return from;
		}
		if (!o.wait || v0 > 0) {
			return undefined;
		}
		let lo = 0;
		let hi = T;
		for (let i = 0; i < 16; i++) {
			const mid = (lo + hi) / 2;
			if (peak(mid) >= v) {
				lo = mid;
			} else {
				hi = mid;
			}
		}
		return lo > 0 && Lin / lo <= TOP_RUN ? reach - lo * 1000 : undefined;
	};
	let blockedWait = false;
	const plan = (v: number, reverse = false): Plan | undefined => {
		const T = (reach - m.t0) / 1000;
		const most = !o.bend
			? 0
			: Math.min(BEND_MOST, 2 * Math.asin(Math.min(1, TURN_MOST / (2 * v))));
		// Before a late jump the defender runs straight through release
		// at v, then bends at takeoff. Check this leg separately while
		// the shooter is drifting, since the two directions can differ.
		if (late && o.approachFlight && S0) {
			const q = o.approachFlight;
			const travel = (v * (q.t - r)) / 1000;
			if (nearest(
				Pt(C.x - S0.x, C.y - S0.y),
				Pt(C.x + ux * travel - q.x, C.y + uy * travel - q.y),
				Pt(0, 0),
			) < o.near) {
				return undefined;
			}
		}
		for (let th = reverse ? BEND_STEP : 0; th <= most + 1e-9; th += BEND_STEP) {
			const w = wayAt(reverse ? -th : th);
			const X = upAt(v, w);
			const target = late ? C : X;
			const Lin = Math.hypot(target.x - m.from.x, target.y - m.from.y);
			let go = T > 0 && Lin >= STOOD ? goFor(v, Lin) : undefined;
			// (Coming already - and too near to be going that fast at it
			// on from that: he pulls up first, and goes from there.)
			let halt: Plan["halt"];
			const v0 = m.v0 ?? 0;
			if (go === undefined && o.give && v0 > 0 && T > 0 && Lin >= STOOD) {
				const tb = v0 / LAND_BRAKE;
				const sb = (v0 * tb) / 2;
				if (Lin - sb >= STOOD) {
					const t = m.t0 + tb * 1000;
					go = goFor(v, Lin - sb, t, 0);
					halt = {
						t,
						Q: Pt(
							m.from.x + ((target.x - m.from.x) * sb) / Lin,
							m.from.y + ((target.y - m.from.y) * sb) / Lin,
						),
					};
				}
			}
			if (go === undefined) {
				return undefined;
			}
			// Reaching takeoff before release can compress a legal closeout
			// into a sprint. Use available idle time before testing clearance.
			if (!halt && go === m.t0 &&
				earliest < go && runShape(Lin, (reach - go) / 1000, 0, v).vc > TOP_RUN) {
				const earlier = Math.max(earliest, reach - runMs(Lin, TOP_RUN, 0, 1, v));
				if (earlier < go &&
					runShape(Lin, (reach - earlier) / 1000, 0, v).vc <= TOP_RUN) {
					go = earlier;
				}
			}
			// A later arrival can cut across the drive before the rise.
			// Test the actual paced approach, including a stop and restart.
			const opponent = o.approachOpponent;
			if (opponent) {
				const approach = {
					...m, t0: go, t1: reach, to: target, v1: v,
					from: halt?.Q ?? m.from, v0: halt ? undefined : m.v0,
				};
				// Delaying launch to reach a higher contest speed leaves the
				// defender stationary while the handler can cross his path.
				const wait = { t0: halt?.t ?? m.t0, from: approach.from };
				if (go > wait.t0 && !driveWaitClear(opponent, tr, wait, go)) {
					continue;
				}
				if ((halt && !driveStrideClear(opponent, tr, {
					t0: m.t0, t1: halt.t, from: m.from, to: halt.Q, anim: m.anim, v0,
				})) || !driveStrideClear(opponent, tr, approach)) {
					continue;
				}
			}
			const Y = Pt(X.x + w.x * v * air, X.y + w.y * v * air);
			// An early contest can cross the dribble or plant before the
			// shared flight begins. Use playback pace across those turns.
			if (opponent && !driveStrideClear(opponent, tr, {
				t0: off, t1: down, from: X, to: Y, anim: m.anim, v0: v, v1: v,
			})) {
				continue;
			}
			// Both airborne paths are linear. In relative coordinates the
			// nearest point to zero gives their minimum simultaneous gap.
			if (o.flight) {
				const relative = (q: FlightPoint) => {
					const distance = (v * (q.t - off)) / 1000;
					return Pt(X.x + w.x * distance - q.x, X.y + w.y * distance - q.y);
				};
				const [a, b] = o.flight;
				if (nearest(relative(a), relative(b), Pt(0, 0)) < o.near) {
					continue;
				}
			}
			// The shooter can already be drifting during the last ground
			// step. Evaluate the proposed run before committing its pace.
			const lift = o.riseStart;
			const q = reach === r ? S0 : o.flight?.[0];
			if (lift && q && (reach === r || o.flight?.[0].t === reach) && !halt) {
				const shape = moveShape({ ...m, t0: go, t1: reach, v1: v }, Lin);
				const relativeRun = (t: number) => {
					const u = alongShape(shape, (t - go) / 1000) / Lin;
					const f = (t - lift.t) / (reach - lift.t);
					return Pt(
						m.from.x + (target.x - m.from.x) * u - lift.x - (q.x - lift.x) * f,
						m.from.y + (target.y - m.from.y) * u - lift.y - (q.y - lift.y) * f,
					);
				};
				// A short closeout can start partway through the rise.
				const start = Math.max(lift.t, go);
				// A delayed departure leaves him at the starting spot while
				// the shooter drifts. Check that interval before the run.
				const wait = Math.max(lift.t, m.t0);
				if (checkWait && wait < go && !clearBrake(relativeRun, wait, go, o.near)) {
					blockedWait = true;
					// At or after release every bend shares the same ground
					// step to C. Only a different pace can change that step.
					if (reach === r) {
						return undefined;
					}
					continue;
				}
				const cruise = Math.max(start, go + shape.ta * 1000);
				const brake = Math.max(cruise, reach - shape.td * 1000);
				if (
					!clearBrake(relativeRun, start, cruise, o.near) ||
					!clearBrake(relativeRun, cruise, brake, o.near) ||
					!clearBrake(relativeRun, brake, reach, o.near - 1e-6)
				) {
					if (reach === r) {
						return undefined;
					}
					continue;
				}
			}
			// The shooter can land and brake while the defender is still
			// coming. Split at takeoff, where the defender may turn.
			const overlap = o.airBrake;
			if (overlap) {
				const relative = (t: number) => {
					const q = spotAt(overlap.shooter, t);
					const d = v * (t - off) / 1000;
					const straight = t < off && !o.turnAtRelease;
					return Pt(
						X.x + (straight ? ux : w.x) * d - q.x,
						X.y + (straight ? uy : w.y) * d - q.y,
					);
				};
				const { start, end } = overlap;
				if (
					(start < off && !clearBrake(relative, start, Math.min(off, end), o.near)) ||
					(end > off && !clearBrake(relative, Math.max(off, start), end, o.near))
				) {
					continue;
				}
			}
			let p = 0;
			let end = down + (1000 * v) / LAND_BRAKE;
			let s = (v * v) / (2 * LAND_BRAKE);
			// (When the next run sets off.)
			let at = n ? n.t0 : Infinity;
			let till = n ? n.t1 : Infinity;
			if (n && (n.t0 - down <= ON_WITHIN || (o.give && end > n.t0))) {
				// (Its way from about where he comes down.)
				const nx = n.to.x - Y.x;
				const ny = n.to.y - Y.y;
				const Ln = Math.hypot(nx, ny);
				const cos = Ln < 1e-6 ? 1 : (w.x * nx + w.y * ny) / Ln;
				let Tb = (n.t0 - down) / 1000;
				p = Math.min(
					v,
					cos > 0.999 ? Infinity : TURN_MOST / Math.sqrt(2 - 2 * cos),
					runShape(Ln, (n.t1 - Math.max(n.t0, down)) / 1000, 0, n.v1 ?? 0).vc ||
						Infinity,
				);
				// The turn starts after braking. Moving farther along w can
				// only sharpen it. Bound travel both for the scheduled exit
				// and for a delayed exit under full braking.
				const travel = Math.max(((v + p) / 2) * Tb, s);
				const dx = nx - w.x * travel;
				const dy = ny - w.y * travel;
				const distance = Math.hypot(dx, dy);
				const turn = distance < STOOD
					? 2
					: Math.hypot(w.x - dx / distance, w.y - dy / distance);
				if (p * turn > TURN_MOST) {
					p = TURN_MOST / turn;
				}
				if (v - p > LAND_BRAKE * Tb) {
					if (!o.give) {
						return undefined;
					}
					// (Off on it once he is down and slowed for it - all of it
					// that much later, if he is only stood after it.)
					Tb = (v - p) / LAND_BRAKE;
					at = down + Tb * 1000;
					const late = at - n.t0;
					const nn = moves[j + 1];
					if (
						(!nn ||
							(len(nn) < STOOD &&
								Math.abs(nn.t0 - n.t1) <= 1 &&
								nn.t1 - nn.t0 > late + STOOD_LEAST)) &&
						!pinned(tr.acts, c, n.t1, n.t1 + late)
					) {
						till = n.t1 + late;
					}
					if (at >= till) {
						return undefined;
					}
				}
				end = at;
				s = ((v + p) / 2) * Tb;
			} else if (n && end > n.t0) {
				return undefined;
			}
			// (And stopped, or off on it, by when something of his wants him
			// stood - a box-out, say.)
			if (end > standBy(tr.acts, down)) {
				return undefined;
			}
			const E = Pt(Y.x + w.x * s, Y.y + w.y * s);
			// A shooter drifting across the closeout can pass closest to
			// the defender's stopping point between touchdown and rest.
			const brake = o.landingBrake;
			if (
				brake && p === 0 && end < brake.end &&
				nearest(end <= brake.start ? brake.from : spotAt(brake.shooter, end), brake.to, E) < o.near
			) {
				continue;
			}
			// Split at touchdown so each interval has constant relative
			// acceleration, even when the defender lands first.
			const flight = o.lateFlight;
			const other = flight?.shooter ?? brake?.shooter;
			if (other && end > down) {
				const relative = (t: number) => {
					const q = spotAt(other, t);
					const u = (t - down) / (end - down);
					const distance = ((t - down) * (v + (p - v) * u / 2)) / 1000;
					return Pt(Y.x + w.x * distance - q.x, Y.y + w.y * distance - q.y);
				};
				if (
					flight &&
					!clearBrake(relative, down, Math.min(end, flight.land), o.near)
				) {
					continue;
				}
				if (
					flight &&
					p === 0 &&
					end < flight.land &&
					nearest(spotAt(other, end), spotAt(other, flight.land), E) < o.near
				) {
					continue;
				}
				if (
					brake &&
					end > brake.start &&
					!clearBrake(relative, brake.start, Math.min(end, brake.end), o.near)
				) {
					continue;
				}
			}
			// (On the floor still - and the play's next run of his, from
			// where he comes to, no harder than it had him make it: or,
			// `give`, set off on from there as soon as he is stood, if that
			// is not, and nothing of his has him stood there till then.)
			const harder = (t0: number, p: number) =>
				n !== undefined && (
					!fitRecovery(n, E, p, t0, till) ||
					runShape(
						Math.hypot(n.to.x - E.x, n.to.y - E.y),
						(till - t0) / 1000,
						p,
						n.v1 ?? 0,
					).vc >
						runShape(len(n), (n.t1 - n.t0) / 1000, n.v0 ?? 0, n.v1 ?? 0).vc +
							o.harder);
			if (
				n &&
				o.give &&
				p === 0 &&
				end < n.t0 &&
				harder(at, p) &&
				!harder(end, 0) &&
				!pinned(tr.acts, c, end, n.t0)
			) {
				at = end;
			}
			if (
				E.x < IN ||
				E.x > COURT_W - IN ||
				E.y < IN ||
				E.y > COURT_H - IN ||
				harder(at, p)
			) {
				continue;
			}
			// Reserve the release spot only when we lack a simultaneous
			// clearance check. For an early jump the check must cover
			// takeoff through release, including the rise. Keep the static
			// reservation if the fallback shortened that interval.
			const checkedRelease = late
				? o.approachFlight !== undefined || o.turnAtRelease === true
				: (o.followRelease || v === o.most || o.retreatPaces !== undefined) &&
					o.flight !== undefined &&
					o.flight[0].t === off && o.flight[1].t >= r &&
					// Only follow drift away along the approach line.
					(o.flight[1].x - o.flight[0].x) * ux +
						(o.flight[1].y - o.flight[0].y) * uy > 0;
			if (o.avoid.every((S, i) =>
				(i === 0 && checkedRelease) || nearest(X, E, S) >= o.near
			)) {
				return {
					w,
					X,
					Y,
					E,
					end,
					p,
					go,
					at,
					till,
					...(halt ? { halt } : {}),
				};
			}
		}
		// Try the other side at the same tracked pace before slowing.
		return (crosses || driftingAway || o.turnAtRelease) && !reverse && most > 0
			? plan(v, true)
			: undefined;
	};
	let lo = CATCH_LEAST;
	let hi = o.most;
	// At minimum release spacing even a small closing speed causes
	// overlap on one side of release. Match the shooter's velocity
	// along the separation vector, leaving lateral motion free.
	const paces = o.retreatPaces;
	if (paces && o.flight && S0) {
		const [a, b] = o.flight;
		const dx = S0.x - C.x;
		const dy = S0.y - C.y;
		const projected = 1000 * ((b.x - a.x) * dx + (b.y - a.y) * dy) / (b.t - a.t);
		if (projected > 0 && (b.x - a.x) * ux + (b.y - a.y) * uy > 0) {
			// A bend changes the velocity along the line of separation.
			// Try the straight approach first, then the preferred bend.
			for (let th = 0; th <= BEND_MOST + 1e-9; th += BEND_STEP) {
				const w = wayAt(th);
				const toward = w.x * dx + w.y * dy;
				if (toward <= 0) {
					continue;
				}
				const match = projected / toward;
				if (
					match >= paces[0]! && match <= paces.at(-1)! &&
					2 * match * Math.sin(th / 2) <= TURN_MOST &&
					plan(match)
				) {
					hi = match;
					break;
				}
			}
		}
	}
	if (plan(hi)) {
		lo = hi;
	} else {
		// At a lower speed he takes off closer to the release spot and
		// can cross a rising shooter's path. Try the full pace first.
		if (!plan(lo)) {
			// The moving shooter can block both extremes but leave a
			// middle pace clear. Bracket it before adding a stop and lunge.
			if (!o.approachFlight && !o.riseStart && (!rise || rise.t >= r)) {
				return blockedWait && upThrough(tr, c, r, o, originalSpot, false);
			}
			const step = (hi - lo) / 8;
			let found = false;
			for (let i = 7; i > 0; i--) {
				const pace = lo + i * step;
				if (plan(pace)) {
					lo = pace;
					found = true;
					break;
				}
				hi = pace;
			}
			if (!found) {
				// Preserve the moving approach before relaxing clearance
				// during the run itself. No moves have been committed yet.
				return blockedWait && upThrough(tr, c, r, o, originalSpot, false);
			}
		}
		for (let i = 0; i < 12; i++) {
			const v = (lo + hi) / 2;
			if (plan(v)) {
				lo = v;
			} else {
				hi = v;
			}
		}
	}
	const v = lo;
	const { X, Y, E, end, p, go, at, till, halt } = plan(v)!;
	const face = m.face !== undefined ? { face: m.face } : {};
	// (Pulling up first: on from where he has.)
	const brake: Move[] = halt
		? [
				{
					t0: m.t0,
					t1: halt.t,
					from: { ...m.from },
					to: { ...halt.Q },
					anim: m.anim,
					v0: m.v0 ?? 0,
					...face,
				},
			]
		: [];
	if (halt) {
		m.from = { ...halt.Q };
		m.v0 = undefined;
	}
	m.t0 = go;
	m.to = late ? C : X;
	m.t1 = reach;
	m.v1 = v;
	const on: Move[] = [
		{
			t0: off,
			t1: down,
			from: { ...X },
			to: Y,
			anim: m.anim,
			v0: v,
			v1: v,
			...face,
		},
		{
			t0: down,
			t1: end,
			steady: true,
			from: { ...Y },
			to: E,
			anim: m.anim,
			v0: v,
			v1: p,
			...face,
		},
	].filter((q) => !o.give || q.t1 > q.t0);
	if (late) {
		on.unshift({
			t0: r,
			t1: off,
			from: { ...C },
			to: X,
			anim: m.anim,
			v0: v,
			v1: v,
			...face,
		});
	}
	// (Stood from then where he stopped - and off from there on whatever
	// the play has him do next.)
	const after: Move[] = [];
	const pulled = n !== undefined && at < n.t0;
	for (let i = ke + 1; i < moves.length; i++) {
		const o = moves[i]!;
		if (o === n) {
			after.push(...moves.slice(i));
			break;
		}
		if (o.t1 > end && !pulled) {
			after.push({
				...o,
				t0: Math.max(o.t0, end),
				from: { ...E },
				to: { ...E },
			});
		}
	}
	if (n) {
		n.t0 = at;
		if (till !== n.t1) {
			const nn = moves[j + 1];
			if (nn) {
				nn.t0 += till - n.t1;
			}
			n.t1 = till;
		}
		resumeAfterLanding(n, E, p);
	}
	moves.splice(k0 + 1, moves.length - k0 - 1, ...on, ...after);
	moves.splice(k0, 0, ...brake);
	// Keep completed phases and shorten only the one crossing launch.
	let keep = k0;
	while (keep > firstWait && moves[keep - 1]!.t0 >= go) {
		keep--;
	}
	if (keep > firstWait) {
		const last = moves[keep - 1]!;
		last.t1 = Math.min(last.t1, go);
	}
	if (keep < k0) {
		moves.splice(keep, k0 - keep);
	}
	return true;
};

// Every jumper's contest laid on through it, where the play has the man
// stood for it. How many it laid.
export const throughContests = (
	tracks: ReadonlyMap<number, Track>,
	ball: readonly BallSeg[],
): number => {
	let n = 0;
	for (let k = 0; k < ball.length; k++) {
		const f = ball[k]!;
		if (f.kind !== "fly" || f.dead || !("pid" in f.from) || "pid" in f.to) {
			continue;
		}
		const shooter = tracks.get(f.from.pid);
		if (!shooter) {
			continue;
		}
		const r = f.t0;
		// A drifting jumper can still be coming toward the defender after
		// the contest lands. Reserve the end of the shooter's landing brake
		// laid by throughJumpers, without following him onto his next run.
		const shot = jumperAtRelease(shooter, r);
		const lift = shot?.jump && shot.t0 + shot.jump[0] * (shot.t1 - shot.t0);
		const land = shot?.jump && jumpLanding(shot);
		const brake =
			land !== undefined && land >= r
				? shooter.moves.find(
						// The brake ends at rest or at the speed carried into the
						// next run. Only reserve the actual braking interval.
						(m) =>
							Math.abs(m.t0 - land) < 1e-6 &&
							m.v0 !== undefined &&
							m.v1 !== undefined &&
							m.v1 < m.v0 &&
							m.t1 <= m.t0 + (1000 * m.v0) / LAND_BRAKE,
					)
				: undefined;
		// (How long he had it: off a quick catch, or held.)
		const j = controlStartIndex(ball, k, f.from.pid);
		const quick = r - (ball[j]?.t0 ?? r) < QUICK;
		// A receiver cutting into a catch-and-shoot can cross the closeout
		// before the pass arrives, just like a driver before pickup.
		const approachOpponent = lastDribbleBefore(ball, k, shooter.pid) >= 0 ||
			receptionAt(ball, k, shooter.pid) !== undefined ||
			// A clip can start with a hold. Check actual ground movement
			// before lift even when the incoming pass isn't in the clip.
			shooter.moves.some(m => m.t0 < (lift ?? r) &&
				m.t1 > (lift ?? r) - CLOSE_BACK && len(m) >= STOOD)
			? new Map([[shooter.pid, shooter]])
			: undefined;
		for (const tr of tracks.values()) {
			if (tr.team === shooter.team) {
				continue;
			}
			// Prefer the most recent jump still airborne at release. Only
			// fall back to the first late takeoff, regardless of action order.
			let c: Act | undefined;
			let takeoff = Infinity;
			let down = Infinity;
			for (const a of tr.acts) {
				if (!CONTESTS.has(a.anim) || !a.jump) {
					continue;
				}
				const duration = a.t1 - a.t0;
				const off = a.t0 + a.jump[0] * duration;
				const landAt = a.t0 + a.jump[1] * duration;
				if (off > r + UP_AFTER || landAt <= r) {
					continue;
				}
				if (takeoff > r ? off < takeoff : off <= r && off > takeoff) {
					c = a;
					takeoff = off;
					down = landAt;
				}
			}
			if (!c) {
				continue;
			}
			const atDown = spotAt(shooter, down);
			const S = [spotAt(shooter, r), atDown];
			const landingBrake =
				brake && brake.t1 > down
					? {
							from: brake.t0 < down ? atDown : brake.from,
							to: brake.to,
							start: Math.max(brake.t0, down),
							end: brake.t1,
							shooter,
						}
					: undefined;
			if (landingBrake) {
				S.push(landingBrake.to);
			}
			const approachEnd = Math.min(takeoff, land ?? r);
			const start = Math.max(lift ?? r, takeoff);
			const end = Math.min(land ?? r, down);
			const o: UpThrough = {
				approachOpponent,
				riseStart: lift !== undefined && lift < Math.min(takeoff, r) &&
					(takeoff <= r || approachEnd > r)
					? { ...spotAt(shooter, lift), t: lift }
					: undefined,
				airBrake: brake && brake.t0 < down
					? { shooter, start: brake.t0, end: Math.min(brake.t1, down) }
					: undefined,
				approachFlight: approachEnd > r && lift !== undefined && lift <= r
					? { ...spotAt(shooter, approachEnd), t: approachEnd }
					: undefined,
				lateFlight: land !== undefined && land > down && start < down
					? { shooter, land }
					: undefined,
				landingBrake,
				flight: start < end ? [
					{ ...spotAt(shooter, start), t: start },
					{ ...spotAt(shooter, end), t: end },
				] : undefined,
				avoid: S,
				near: CLOSE_NEAR,
				bend: true,
				most: Math.max(
					CATCH_LEAST,
					quantileAt(
						quick ? CLOSE_PACE_QUICK : CLOSE_PACE_HELD,
						hash01(tr.pid * 61 + 3, r),
					),
				),
				carried: false,
				back: CLOSE_BACK,
				wait: true,
				give: true,
				harder: CLOSE_NEXT_HARDER,
			};
			const angle =
				(quantileAt(
					quick ? CLOSE_ANGLE_QUICK : CLOSE_ANGLE_HELD,
					hash01(tr.pid * 61 + 4, r),
				) *
					Math.PI) /
				180;
			// At release itself a staged lunge can move the contest spot.
			// Try matching drift on the original approach first.
			if (takeoff === r && o.riseStart) {
				if (upThrough(tr, c, r, o)) {
					n++;
					continue;
				}
				o.retreatPaces = quick ? CLOSE_PACE_QUICK : CLOSE_PACE_HELD;
			}
			const close = () =>
				upThrough(tr, c, r, o) || lungeThrough(tr, c, r, angle, o);
			if (close()) {
				n++;
				continue;
			}
			// If the fixed release spot makes full clearance infeasible,
			// preserve the release-to-landing plan instead of freezing him
			// on that spot throughout the rise.
			if (o.approachFlight) {
				// If the straight final step is blocked, spend the same turn
				// at release instead of takeoff. The step and flight then
				// share one velocity, so check both as one relative path.
				const approach = o.approachFlight;
				const flight = o.flight;
				const turn = () => {
					o.approachFlight = undefined;
					o.turnAtRelease = true;
					o.flight = [{ ...S[0]!, t: r }, flight?.[1] ?? approach];
					return close();
				};
				if (o.riseStart) {
					// Match retreat before relaxing pre-release clearance.
					o.retreatPaces = quick ? CLOSE_PACE_QUICK : CLOSE_PACE_HELD;
					if (close() || turn()) {
						n++;
						continue;
					}
					o.riseStart = undefined;
					o.retreatPaces = undefined;
					o.turnAtRelease = false;
					o.approachFlight = approach;
					o.flight = flight;
					if (close()) {
						n++;
						continue;
					}
				}
				if (turn()) {
					n++;
					continue;
				}
				o.turnAtRelease = false;
				o.flight = flight;
				if (close()) {
					n++;
				}
			} else if (o.flight && (start < r || (start === r && o.riseStart)) && r < end) {
				// Before dropping the rise check, try following the shooter
				// within the measured range while checking the full rise.
				if (start === takeoff && !o.retreatPaces) {
					o.retreatPaces = quick ? CLOSE_PACE_QUICK : CLOSE_PACE_HELD;
					if (close()) {
						n++;
						continue;
					}
				}
				o.retreatPaces = undefined;
				o.riseStart = undefined;
				o.flight = [{ ...S[0]!, t: r }, o.flight[1]];
				if (!close()) {
					// At release-time takeoff only the grounded rise was
					// dropped. The full shared flight is still checked, so
					// slower approaches can follow a vacated release spot.
					if (takeoff !== r) {
						continue;
					}
					o.followRelease = true;
					if (!close()) {
						continue;
					}
				}
				n++;
			}
		}
	}
	return n;
};

// Stood on the play's spot for his contest `c` (a man holding it a while,
// his man in front of him): stood a step or two further off it, and in
// through it - `angle` off straight at the shooter, from the side he is on
// (or back along the way he came onto it, on the move) - laid on as any
// closeout is (see upThrough). Whether it did.
const lungeThrough = (
	tr: Track,
	c: Act,
	r: number,
	angle: number,
	o: UpThrough,
): boolean => {
	const D = c.t1 - c.t0;
	const off = c.t0 + c.jump![0] * D;
	const C = spotAt(tr, r);
	const S0 = o.avoid[0]!;
	const d0 = Math.hypot(S0.x - C.x, S0.y - C.y);
	if (d0 < 1e-3 || pinned(tr.acts, c, off - LUNGE_STOOD, off)) {
		return false;
	}
	// (Stood on it from his last run there - every move of his from then
	// till he goes up, near it.)
	const moves = tr.moves;
	const near = (P: { x: number; y: number }) =>
		Math.hypot(P.x - C.x, P.y - C.y) <= ON_SPOT;
	let a = -1;
	for (let i = moves.length - 1; i >= 0; i--) {
		const m = moves[i]!;
		if (m.t0 >= off) {
			continue;
		}
		// A stationary interval can straddle takeoff. Split it around
		// the contest, but never interrupt an actual move.
		if (!near(m.to) || (m.t1 > off && (len(m) !== 0 || m.v0 || m.v1))) {
			return false;
		}
		if (!near(m.from)) {
			a = i;
			break;
		}
	}
	if (a < 0 || moves[a]!.t1 < off - LUNGE_STOOD) {
		return false;
	}
	// The way he comes in: `angle` off straight at the shooter, from the side
	// of it he came from - or, on his way there still going, the way he
	// was (stood back along it no nearer than he pulls up in).
	const ux = (S0.x - C.x) / d0;
	const uy = (S0.y - C.y) / d0;
	const A = moves[a]!.from;
	const side = ux * (A.y - C.y) - uy * (A.x - C.x) > 0 ? -1 : 1;
	const cs = Math.cos(angle * side);
	const sn = Math.sin(angle * side);
	let wx = ux * cs - uy * sn;
	let wy = uy * cs + ux * sn;
	let L = Math.min(
		LUNGE_MOST,
		Math.max(LUNGE_LEAST, (o.most * o.most) / (2 * LUNGE_ACC) + 0.5),
	);
	const va = moves[a]!.v0 ?? 0;
	if (va > LUNGE_STILL) {
		const dA = Math.hypot(C.x - A.x, C.y - A.y);
		L = Math.min(L, dA - (va * va) / (2 * LAND_BRAKE));
		if (L < LUNGE_LEAST) {
			return false;
		}
		wx = (C.x - A.x) / dA;
		wy = (C.y - A.y) / dA;
	}
	const inside = (p: Move["from"]) =>
		p.x >= IN && p.x <= COURT_W - IN && p.y >= IN && p.y <= COURT_H - IN;
	const attempt = (P: Move["from"]) => {
		if (!inside(P)) {
			return false;
		}
		// Moving the setup spot can lengthen the arrival. Spend idle
		// time before the lunge rather than adding a burst into the stop.
		const arrive = moves[a]!;
		const distance = Math.hypot(P.x - A.x, P.y - A.y);
		// The setup finishes at rest. Check the same curve playback uses
		// both before and after budgeting the extra time.
		const peakAt = (t1: number) =>
			moveShape({ ...arrive, t1, v1: 0 }, distance).vc;
		let arrival = arrive.t1;
		if (distance > len(arrive) && peakAt(arrival) > TOP_RUN) {
			arrival = arrive.t0 + runMs(distance, TOP_RUN, va);
			if (arrival >= off || arrival <= arrive.t1 || peakAt(arrival) > TOP_RUN) {
				return false;
			}
		}
		const t0 = Math.max(arrival, off - 2 * (L / Math.max(o.most, 1)) * 1000);
		if (o.approachOpponent && t0 > arrival &&
			!driveWaitClear(o.approachOpponent, tr, { t0: arrival, from: P }, t0)) {
			return false;
		}
		if (o.approachOpponent && !driveStrideClear(o.approachOpponent, tr, {
			...arrive, to: P, t1: arrival, v1: undefined,
		})) {
			return false;
		}
		const was = moves.map((m) => ({ ...m }));
		arrive.to = { ...P };
		arrive.v1 = undefined;
		arrive.t1 = arrival;
		const stood: Move[] = [];
		for (let i = a + 1; i < moves.length && moves[i]!.t0 < off; i++) {
			stood.push({ ...moves[i]!, from: { ...P }, to: { ...P } });
		}
		const rest = moves.slice(a + 1 + stood.length);
		const lunge: Move = {
			t0,
			t1: Math.max(t0 + 1, off - 100),
			from: { ...P },
			to: { ...C },
			anim: "closeout",
			...(arrive.face !== undefined ? { face: arrive.face } : {}),
		};
		moves.splice(
			a + 1,
			moves.length - a - 1,
			...stood
				.filter((m) => Math.max(m.t0, arrival) < Math.min(m.t1, lunge.t0))
				.map((m) => ({
					...m, t0: Math.max(m.t0, arrival), t1: Math.min(m.t1, lunge.t0),
				})),
			lunge,
			// upThrough trims the remaining wait to the end of the brake
			// and relocates it to the defender's new stopping point.
			...stood.filter((m) => m.t1 > off).map((m) => ({ ...m, t0: off })),
			...rest,
		);
		if (upThrough(tr, c, r, o, C)) {
			return true;
		}
		moves.splice(0, moves.length, ...was);
		return false;
	};
	if (attempt({ x: C.x - wx * L, y: C.y - wy * L })) {
		return true;
	}
	// The measured angle is unsigned. Try the opposite side if the
	// whole path fails, including clearance through rise and landing.
	// A moving defender must keep his braking line.
	return va <= LUNGE_STILL && sn !== 0 && attempt({
		x: C.x - (ux * cs + uy * sn) * L,
		y: C.y - (uy * cs - ux * sn) * L,
	});
};

// REBOUNDS. A real man who comes down with a rebound is on the move through
// it - 4.5 to 5 ft/s in the second before he has it and as he does, median,
// over the 17 games; stood for half a second or more before it only one
// time in twelve. The play laid his run to the spot he takes it at as one
// that ended there - pulled up in the air - and his jump straight up from
// it. Laid on through it instead: on the play's spot as the ball comes to
// his hands (the top of his jump), still going, off the floor going and on
// at that pace in the air, braking once he is down, or on into what he
// does next. His way in is the play's run there with the shuffle onto the
// spot at the end of it, and any stop on the way; how fast he goes up is
// drawn from the real spread, and from stood he sets off as late as gets
// him there that fast - not a walk all the way.

const BOARDS = new Set<AnimName>(["board", "rebound"]);
// How fast real men are going as they come down with it (feet a second):
// its tenth, quarter, half, three quarters and nine tenths, at their own
// end and at the other - each man's drawn from it, going up for it no
// faster than his. His way in from no longer than this (ms) before he goes
// up.
const BOARD_DEF = [1.5, 2.5, 4.5, 6.7, 8.9];
const BOARD_OFF = [1.9, 3.1, 5.8, 9.5, 12.8];
const BOARD_BACK = 2500;

// Down with it, he does not stop dead where he lands and stand there with
// it till he gets rid of it: he comes off it still going, easing off a step
// at a time as he turns the way the play's next run of his takes him (up
// the floor, after his outlet), no slower than this (feet a second, braking
// this hard, a second) till it does - and throws it on the way. Come down
// stood, he takes the landing (ms) and then steps off that way, getting
// going this hard. (Real, a board held and passed on: 4.4 ft/s as it comes
// to his hands, 2.9 as it leaves them a second later, median, over 17
// games, stood 16% of it at his own end and 31% at the other; ours came
// down, stopped in a stride and stood 76% and 72% of it.)
const OUT_PACE = 2.5;
const OUT_EASE = 2;
const OUT_SETTLE = 150;
const OUT_GO = 4;
// (His next run no later than this (ms) after he is down; turned into its
// way no quicker than this (radians a second), in pieces this long, ms.)
const OUT_MOST = 2500;
const OUT_TURN = 3;
const OUT_STEP = 100;

// (Past where a man in play stands, along the lines: see inPlay.)
const offFloor = (q: { x: number; y: number }): boolean => {
	const p = inPlay(q);
	return Math.abs(p.x - q.x) > 1e-6 || Math.abs(p.y - q.y) > 1e-6;
};

// Down from his board `c` - going, as `upThrough` laid it, and stopped on
// the floor in a stride or two, or stood all along: on round into his next
// run instead, if it comes soon enough, nothing of his has him stood till
// then, and the ball is in his hands. Whether it did.
const offTheBoard = (tr: Track, c: Act, ball: readonly BallSeg[]): boolean => {
	if (!c.jump) {
		return false;
	}
	const down = c.t0 + c.jump[1] * (c.t1 - c.t0);
	// (His, as he comes down with it.)
	const seg = ball.findLast((b) => b.t0 <= down);
	if (seg?.kind !== "hold" || seg.pid !== tr.pid) {
		return false;
	}
	const moves = tr.moves;
	// (Come down going: his landing. Or stood: from the first of his after.)
	let i = moves.findIndex(
		(m) => Math.abs(m.t0 - down) <= 1 && (m.v0 ?? 0) > 0 && !(m.v1 ?? 0),
	);
	const land = i >= 0 ? moves[i] : undefined;
	if (!land) {
		i = moves.findIndex((m) => m.t1 > down);
		if (i < 0 || (moves[i]!.t0 < down - 1 && len(moves[i]!) >= STOOD)) {
			return false;
		}
	}
	let j = -1;
	for (let k = i + (land ? 1 : 0); k < moves.length; k++) {
		if (len(moves[k]!) >= STOOD) {
			j = k;
			break;
		}
	}
	const n = j >= 0 ? moves[j]! : undefined;
	const from = land ? down : down + OUT_SETTLE;
	if (
		!n ||
		n.t0 - down > OUT_MOST ||
		n.t0 - from < OUT_STEP ||
		pinned(tr.acts, c, down, n.t0) ||
		standBy(tr.acts, down) < n.t0 ||
		// (Nobody of theirs right up on him, that he turns his back on
		// first: see the outlet in director.ts.)
		tr.acts.some((a) => a.turnFrom && a.t1 > down && a.t0 < n.t0)
	) {
		return false;
	}
	let P = land ? { ...land.from } : spotAt(tr, down);
	let s = land ? land.v0! : 0;
	const L = land ? len(land) : 0;
	let wx = L > 1e-6 ? (land!.to.x - land!.from.x) / L : n.to.x - P.x;
	let wy = L > 1e-6 ? (land!.to.y - land!.from.y) / L : n.to.y - P.y;
	const W = Math.hypot(wx, wy);
	if (W < 1e-6) {
		return false;
	}
	wx /= W;
	wy /= W;
	const out: Move[] = [];
	if (!land && moves[i]!.t0 < from) {
		out.push({ ...moves[i]!, t1: from, from: { ...P }, to: { ...P } });
	}
	for (let t = from; t < n.t0 - 1;) {
		const t1 = Math.min(n.t0, t + OUT_STEP);
		const dt = (t1 - t) / 1000;
		const s1 =
			s > OUT_PACE
				? Math.max(OUT_PACE, s - OUT_EASE * dt)
				: Math.min(OUT_PACE, s + OUT_GO * dt);
		// (Turned toward where his next run goes, from where he is.)
		const nx = n.to.x - P.x;
		const ny = n.to.y - P.y;
		if (Math.hypot(nx, ny) > 1e-6) {
			let d = Math.atan2(ny, nx) - Math.atan2(wy, wx);
			d -= Math.round(d / (2 * Math.PI)) * 2 * Math.PI;
			const th =
				Math.atan2(wy, wx) +
				Math.max(-OUT_TURN * dt, Math.min(OUT_TURN * dt, d));
			wx = Math.cos(th);
			wy = Math.sin(th);
		}
		const go = ((s + s1) / 2) * dt;
		const Q = { x: P.x + wx * go, y: P.y + wy * go };
		if (offFloor(Q)) {
			return false;
		}
		out.push({
			t0: t,
			t1,
			from: { ...P },
			to: Q,
			anim: s1 < OUT_PACE + 1.5 || !land ? "walk" : land.anim,
			v0: s,
			v1: s1,
		});
		P = Q;
		s = s1;
		t = t1;
	}
	if (out.length === 0) {
		return false;
	}
	moves.splice(i, j - i, ...out);
	n.from = { ...P };
	n.v0 = Math.max(n.v0 ?? 0, s);
	return true;
};

// Every rebound laid on through it, where the play has the man stood for
// it. How many it laid.
export const throughBoards = (
	tracks: ReadonlyMap<number, Track>,
	ball: readonly BallSeg[],
): number => {
	let n = 0;
	for (const tr of tracks.values()) {
		for (const a of tr.acts) {
			if (!BOARDS.has(a.anim) || !a.jump) {
				continue;
			}
			const top = a.t0 + ((a.jump[0] + a.jump[1]) / 2) * (a.t1 - a.t0);
			// (At their own end: the shot he goes up for was theirs.)
			const shot = ball.findLast(
				(b) => b.kind === "fly" && "pid" in b.from && b.t0 < top - 300,
			);
			const shooter =
				shot?.kind === "fly" && "pid" in shot.from
					? tracks.get(shot.from.pid)
					: undefined;
			const most = quantileAt(
				shooter?.team === tr.team ? BOARD_OFF : BOARD_DEF,
				hash01(tr.pid * 53 + 1, top),
			);
			if (
				upThrough(tr, a, top, {
					avoid: [],
					near: 0,
					bend: false,
					most,
					carried: true,
					back: BOARD_BACK,
					wait: true,
					give: false,
					harder: NEXT_HARDER,
				})
			) {
				n++;
			}
			offTheBoard(tr, a, ball);
		}
	}
	return n;
};

// UP IN THE AIR, STILL GOING. Real shooters drift through a jumper, on the
// way they came into it (its cosine with the way they were going 0.4 s
// before it left their hands 0.9, median) at a pace - its tenth, quarter,
// half, three quarters and nine tenths (feet a second) over the 17 games -
// of these off a catch they held and these off the dribble, landing a foot
// or two on from where they went up. The play had him stood on its spot a
// moment before he went up, and straight up and down off it. Laid instead
// going up off the play's spot (where he goes up from is the shot: a 2 or
// a 3), on at his drift through the air, braking once he is down; stood
// there a while first, a step into it, toward the rim, as he dips. (Not one
// the play has him going somewhere through already - a fade, a step-back -
// nor one inside this far of the rim, feet.)
const DRIFT_HELD = [0.6, 1, 1.5, 2.4, 3.8];
const DRIFT_DRIB = [0.9, 1.5, 2.6, 3.8, 4.5];
// Try the requested pace first, then progressively slower measured
// drift speeds. Both the plant and the landing must fit.
function* driftSpeeds(fastest: number, speeds = DRIFT_DRIB) {
	yield fastest;
	for (let i = speeds.length - 1; i >= 0; i--) {
		const speed = speeds[i]!;
		if (speed < fastest) {
			yield speed;
		}
	}
}

const DRIFT_FROM = 10;
// Coming into it this soon (ms) before he goes up - from further back than
// this (feet) this long (ms) before - he goes up on the way he came (his
// last step's direction) and no faster than he came; stood
// longer, he steps into it over this long (ms).
const DRIFT_CAME = 300;
const DRIFT_CAME_LEAST = 0.5;
const DRIFT_BACK = 400;
const DRIFT_OWN = 0.2;
const DRIFT_STEP = 250;
// Going up this far (feet) at the least off the three-point line, on the
// side of it the play has him.
const ARC_CLEAR = 0.5;

// How far past the three-point line (feet) at the end `team` attacks.
const pastArc = (team: number, p: { x: number; y: number }): number => {
	const depth = depthOf(team === 1 ? 1 : 0, p);
	return depth < 14
		? Math.abs(p.y - COURT_H / 2) - 22
		: Math.hypot(depth - RIM_INSET, p.y - COURT_H / 2) - 23.75;
};

// carryThrough reserved the distance to brake to zero. Once a pull-up
// carries speed into the air, that same distance forces a stall and then
// a second acceleration. Work back from takeoff along the original drive.
// SportVU, 17 games (possession/README.md, 8a): median pull-up pace
// 5.7 ft/s at -600 ms and 4.8 at -400. Keep the individual drift draw.
const pullUpPlantTime = (release: number) => release - 400;

// A straight, uninterrupted dribble can cross an unpaced route marker.
// Use the drive planner's continuity rule. Both callers also check that
// the path is straight before merging, and explicit stops stay split.
const sharedPickupPace = (a: Move, b: Move) => {
	if (a.v1 !== undefined && b.v0 !== undefined) {
		return a.v1 > 0 && a.v1 === b.v0;
	}
	const speed = a.v1 ?? b.v0;
	return a.anim === "dribble" && b.anim === "dribble" &&
		!a.steady && !b.steady && a.face === undefined && b.face === undefined &&
		(speed === undefined ? driveTurn(a, b) !== undefined : speed > 0);
};

const planPullUp = (
	previous: Move | undefined,
	gather: Move,
	recentDrive: boolean,
	pickup: number,
	release: number,
	off: number,
	drift: number,
	originalStart?: number,
): ((preview?: boolean, start?: number) => Move[]) | undefined => {
	const sample = release - 600;
	const plant = pullUpPlantTime(release);
	// carryThrough can run out of braking time even before the plant.
	// A staged stop at or just before the sample can still be part
	// of the drive. Require motion in the existing approach window
	// before extending it. Ball segments still own the pickup time.
	const live =
		pickup >= sample &&
		gather.anim === "dribble" &&
		gather.t0 < sample &&
		(gather.t1 > sample || recentDrive);
	// A continuous dribble may cross the braking window in two moves.
	// A route waypoint can coincide with pickup or follow it.
	// Keep a steady pickup gather on its own path. The continuity and
	// straight-line checks below still reject a plant or change of lane.
	// With an early pickup the coast into the first sample is part of
	// the same stride. Include it when looking back across route splits.
	const start = Math.min(sample, pickup);
	const waypoint = recentDrive && gather.anim === "dribble" &&
		previous?.anim === "dribble" && previous.t0 < start &&
		gather.t0 >= start && gather.t1 <= off &&
		(gather.t0 < pickup || !previous.steady) &&
		!gather.steady && gather.face === undefined && previous.face === undefined;
	// Pickup at takeoff still leaves the entire live braking stride on
	// the floor. Only a later pickup would require gathering in flight.
	if (pickup > off || (pickup === off && !live && !waypoint)) {
		return;
	}
	const boundary = live ? sample : waypoint ? gather.t0 : pickup;
	const split = live || (
		gather.anim === "dribble" && gather.t0 < boundary && boundary < gather.t1
	);
	const run = split ? gather : previous;
	if (
		!run ||
		run.t0 >= boundary ||
		off <= plant ||
		(!split &&
			(gather.t0 !== boundary ||
				run.t1 !== boundary ||
				!sharedPickupPace(run, gather) ||
				run.to.x !== gather.from.x ||
				run.to.y !== gather.from.y))
	) {
		return;
	}
	const dx = gather.to.x - run.from.x;
	const dy = gather.to.y - run.from.y;
	const L = Math.hypot(dx, dy);
	if (L <= 0 || (!split && Math.abs(len(run) + len(gather) - L) > 1e-6)) {
		return;
	}
	// A provisional gather divides the same drive at pickup. Budget the
	// entire measured braking stride before choosing a drift speed, even
	// when only the last part of that stride is spent holding the ball.
	const joined = !split && run.anim === "dribble" &&
		run.t0 < sample && pickup > sample;
	// A provisional gather can start at or after the plant. Its incoming
	// dribble still owns the full braking window. The ball marks pickup
	// independently when it falls inside the last stride.
	if (!live && !joined && pickup >= plant) {
		return;
	}
	const anchor = waypoint ? start : joined ? sample : boundary;
	const early = (plant - anchor) / 1000;
	const late = (off - plant) / 1000;
	const duration = (anchor - run.t0) / 1000;
	const pace = runShape(L, duration, run.v0 ?? 0, 0).vc;
	// Interpolate if he picks up between the two measured samples.
	const target = Math.min(pace, 4.8 + (5.7 - 4.8) * Math.min(1, early / 0.2));
	const plantPace = Math.min(4.8, target);
	// A short drive may only have room for part of the slowdown. Preserve
	// airborne speed and scale the excess above it at both tracking samples.
	const coast = drift * (early + late);
	const limit = AFTER_MOST * L;
	if (plantPace < drift || limit <= coast) {
		return;
	}
	// An early pickup doesn't move the -600 ms sample. Coast to it,
	// then brake over the measured interval. Scale both stages together
	// when there is less room, skipping sub-step fragments.
	const lead = Math.max(0, (sample - anchor) / 1000);
	const scaleFor = (carry: number) => {
		const extra =
			((target - drift) * (early + carry) +
				(plantPace - drift) * (early - carry + late)) /
			2;
		return extra > 0 ? Math.min(1, (limit - coast) / extra) : 1;
	};
	// The coast is on the floor at entry pace. Check its actual length
	// after fitting the whole stride, then refit if it is too short.
	let carry = target > plantPace ? lead : 0;
	let scale = scaleFor(carry);
	if (carry > 0 && carry * (drift + (target - drift) * scale) < STOOD) {
		carry = 0;
		scale = scaleFor(0);
	}
	const entry = drift + (target - drift) * scale;
	const brake = drift + (plantPace - drift) * scale;
	const last = ((brake + drift) * late) / 2;
	const room = last + entry * carry + ((entry + brake) * (early - carry)) / 2;
	if (
		last < STOOD ||
		room - last < STOOD ||
		// A waypoint can shift along the same line in either direction.
		// Only a reserved gather needs its original braking distance.
		(!split && !waypoint && room < len(gather) - 1e-6)
	) {
		return;
	}
	// Moving the gather changes the distance left for the approach even
	// when pickup precedes the first tracking sample. Check every fit.
	const incoming = run.v0 ?? 0;
	const distance = L - room;
	const refit = needsRunShape(run, distance, duration, entry);
	const approach = (run.steady && !refit ? evenShape : runShape)(
		distance,
		duration,
		incoming,
		entry,
	);
	if (approach.v0 !== incoming || approach.v1 !== entry || approach.vc > TOP_RUN) {
		return;
	}
	// A retry reserves time for the entire drive from rest. Give back
	// the time already covered by the coast and brake, retaining the
	// entry speed and checking the exact shape used by playback.
	let launch = run.t0;
	if (originalStart !== undefined && originalStart > launch && !incoming && !run.steady) {
		const latest = Math.min(originalStart, anchor - runMs(distance, TOP_RUN, 0, 1, entry));
		if (latest > launch) {
			const fit = runShape(distance, (anchor - latest) / 1000, 0, entry);
			if (fit.v0 === 0 && fit.v1 === entry && fit.vc <= TOP_RUN) {
				launch = latest;
			}
		}
	}
	const back = (d: number) => ({
		x: gather.to.x - (dx * d) / L,
		y: gather.to.y - (dy * d) / L,
	});
	const at = back(last);
	const atSample = back(room - entry * carry);
	return (preview = false, startAt = launch) => {
		const approach = preview ? { ...run } : run;
		const first = split || preview ? { ...gather, t0: anchor } : gather;
		// Preview includes the slots updated in place on commit.
		const added = preview ? [approach, first] : split ? [first] : [];
		if (refit) {
			approach.steady = false;
		}
		approach.t0 = startAt;
		approach.to = back(room);
		approach.t1 = anchor;
		approach.v1 = entry;
		first.t0 = anchor;
		first.from = { ...approach.to };
		first.v0 = entry;
		first.steady = true;
		const stop = { ...first, t0: plant, t1: off, from: at, v0: brake, v1: drift };
		const shorter = Math.min(pickup - sample, plant - pickup);
		if (joined && (shorter * brake) / 1000 >= STOOD) {
			// Split the constant deceleration at pickup without changing
			// the curve. The existing gather slot becomes the last dribble.
			const elapsed = (pickup - sample) / 1000;
			const paceAtPickup = entry + (brake - entry) * (elapsed / early);
			first.t1 = pickup;
			first.to = back(room - ((entry + paceAtPickup) * elapsed) / 2);
			first.v1 = paceAtPickup;
			const held = {
				...first,
				t0: pickup,
				t1: plant,
				from: { ...first.to },
				to: at,
				v0: paceAtPickup,
				v1: brake,
			};
			return [...added, held, stop];
		}
		if (carry > 0) {
			first.to = atSample;
			first.t1 = release - 600;
			first.v1 = entry;
			added.push({
				...first,
				t0: first.t1,
				t1: plant,
				from: { ...first.to },
				to: { ...at },
				v1: brake,
			});
		} else {
			first.to = { ...at };
			first.t1 = plant;
			first.v1 = brake;
		}
		return [...added, stop];
	};
};

const straightDribble = (tr: Track, prior: Move, entry: Move) => {
	if (entry.anim !== "dribble" || prior.anim !== "dribble" ||
		entry.steady || prior.steady || entry.face !== undefined ||
		prior.face !== undefined || !sharedPickupPace(prior, entry) ||
		prior.t1 !== entry.t0 || prior.to.x !== entry.from.x ||
		prior.to.y !== entry.from.y || isStepBackMove(tr, prior) ||
		isStepBackMove(tr, entry)) {
		return;
	}
	const combined: Move = { ...prior, to: entry.to, t1: entry.t1, v1: entry.v1 };
	if (len(prior) + len(entry) - len(combined) > 1e-6) {
		return;
	}
	return combined;
};

// Every jumper laid on through the air, where the play has the man go up
// stood. How many it laid.
export const throughJumpers = (
	tracks: ReadonlyMap<number, Track>,
	ball: readonly BallSeg[],
): number => {
	let count = 0;
	for (let k = 1; k < ball.length; k++) {
		const f = ball[k]!;
		if (f.kind !== "fly" || f.dead || !("pid" in f.from) || "pid" in f.to) {
			continue;
		}
		const shooter = tracks.get(f.from.pid);
		const c = shooter && jumperAtRelease(shooter, f.t0);
		if (!shooter || !c?.jump) {
			continue;
		}
		// A pull-up can borrow time several strides upstream. Stage the
		// whole fit so a blocked approach leaves the original drive intact.
		const b = lastDribbleBefore(ball, k, shooter.pid);
		const drib = b >= 0;
		const originals = new Map<Move, Move>();
		const tr = drib ? {
			...shooter,
			moves: shooter.moves.map(m => {
				const copy = { ...m };
				originals.set(copy, m);
				return copy;
			}),
		} : shooter;
		const D = c.t1 - c.t0;
		const off = c.t0 + c.jump[0] * D;
		const down = c.t0 + c.jump[1] * D;
		const moves = tr.moves;
		const S = spotAt(tr, off);
		const rim = { x: rimX(tr.team), y: COURT_H / 2 };
		const toRim = Math.hypot(rim.x - S.x, rim.y - S.y);
		// (His run in, and his next.)
		let a = -1;
		let nx = -1;
		for (let i = 0; i < moves.length; i++) {
			const m = moves[i]!;
			if (len(m) < STOOD) {
				continue;
			}
			if (m.t0 < off) {
				a = i;
			} else if (nx < 0) {
				nx = i;
			}
		}
		let staged = a >= 0 ? moves[a]! : undefined;
		if (toRim < DRIFT_FROM || (staged && staged.t1 > off + 1)) {
			continue;
		}
		// A running reception can fall inside the final stride. Preserve
		// its position and pace while fitting only the part with the ball.
		let reception: Move | undefined;
		if (staged && (staged.anim === "run" || staged.anim === "dribble") &&
			!staged.steady && staged.face === undefined) {
			const tc = receptionAt(ball, k, tr.pid);
			if (tc !== undefined && staged.t0 < tc && tc < staged.t1) {
				const at = spotAt(tr, tc);
				const pace = paceAlong(moveShape(staged, len(staged)), (tc - staged.t0) / 1000);
				reception = { ...staged, t1: tc, to: at, v1: pace };
				staged = { ...staged, t0: tc, from: at, v0: pace };
				if (len(staged) < STOOD || len(reception) < STOOD ||
					isStepBackMove(tr, moves[a]!) || pinned(tr.acts, c, reception.t0, tc)) {
					continue;
				}
			}
		}
		let vd = quantileAt(
			drib ? DRIFT_DRIB : DRIFT_HELD,
			hash01(tr.pid * 61 + 5, off),
		);
		// A gather laid to stop at zero can end well before takeoff. Test
		// the moving fit first, committing only after the landing checks.
		const approachSpeed = (move: Move) =>
			Math.min(vd, Math.max(move.v0 ?? 0, (len(move) * 1000) / (move.t1 - move.t0)));
		let approach = staged ? approachSpeed(staged) : vd;
		// A completed hop owns its landing time even when it ends inside
		// the usual running approach window.
		const hop =
			drib &&
			staged &&
			off - staged.t1 <= DRIFT_BACK &&
			len(staged) >= DRIFT_OWN &&
			isStepBackMove(tr, staged);
		// Detect the approach before applying its planned stop. Otherwise the
		// provisional braking curve can hide a live drive from the gather.
		const B = sampleSpot(tr, off - DRIFT_BACK, true);
		const recentDrive =
			staged !== undefined &&
			staged.t1 > off - DRIFT_BACK &&
			Math.hypot(S.x - B.x, S.y - B.y) >= DRIFT_CAME_LEAST;
		let pullUp: ReturnType<typeof planPullUp>;
		// A joined plant reshapes the entire incoming stride. Do not
		// move an earlier reception or a planted action to fit the shot.
		const canRefitEntry = (move: Move, until: number) =>
			drib && move.t0 >= dribbleStart(ball, b) &&
			!pinned(tr.acts, c, move.t0, until);
		// A continuous dribble carries its exit speed into either playback
		// curve. An explicit zero still marks a plant.
		const withCutSpeed = (drive: Move, index: number) => {
			const prev = moves[index - 1];
			return drib && !reception && drive.anim === "dribble" &&
				drive.v0 === undefined && drive.face === undefined &&
				prev?.v1 && canJoinDrive(tr, dribbleStart(ball, b), prev, drive, prev.v1)
				? { ...drive, v0: prev.v1 } : drive;
		};
		let entryIndex = a - 1;
		let entry: Move | undefined = moves[entryIndex];
		// An over-speed approach can end before the lookback window.
		// Refit it with the final dribble before borrowing time upstream.
		let rushed: Move | undefined;
		if (!hop && drib && b < k - 1 && staged && !staged.v1) {
			const pickup = ball[b + 1]!.t0;
			// Walk back across redundant straight dribble segments to the
			// stride containing the first tracking sample. Keep the proposed
			// approach separate until the plant and landing both fit.
			const start = Math.min(f.t0 - 600, pickup);
			if (recentDrive && staged.anim === "dribble" &&
				staged.t0 >= start) {
				while (entry && entry.t0 >= start && entryIndex > 0) {
					const prior = moves[entryIndex - 1]!;
					const combined = straightDribble(tr, prior, entry);
					if (!combined) {
						break;
					}
					entry = combined;
					entryIndex--;
				}
				if (entry && entry.t0 >= start) {
					entryIndex = a - 1;
					entry = moves[entryIndex];
				}
			}
			if (reception || (entry && !canRefitEntry(entry, staged.t0))) {
				entry = undefined;
			}
			// Price the measured approach with the same entry speed as
			// the traffic search. These moves are staged until landing succeeds.
			if (recentDrive) {
				Object.assign(staged, withCutSpeed(staged, a));
				if (entry) {
					Object.assign(entry, withCutSpeed(entry, entryIndex));
				}
			}
			const prior = moves[entryIndex - 1];
			if (recentDrive && entry && entry.t0 < start && staged.t0 < start &&
				moveShape(entry, len(entry)).vc > TOP_RUN &&
				// Keep the timing of a real turn. Only a continuous straight
				// lead can share this stride's timing before the last marker.
				(!prior || !(entry.v0 ?? prior.v1) || !straightDribble(tr, prior, entry))) {
				rushed = straightDribble(tr, entry, staged);
			}
			if (!rushed) {
				// A drive average includes the launch from rest. Let the fitted
				// stride decide which measured exit fits, with or without a gather.
				for (const speed of driftSpeeds(vd)) {
					pullUp = planPullUp(entry, staged, recentDrive, pickup, f.t0, off, speed);
					if (pullUp) {
						approach = speed;
						break;
					}
				}
			}
		}
		const run = reception ? undefined : moves[a - 1];
		let merged: Move | undefined;
		let mergeFrom = a - 1;
		// Whether a route has waypoints or not, retry the same drive
		// when a late launch leaves no room to brake through pickup.
		if (!pullUp && !hop && !reception && drib && b < k - 1 && recentDrive &&
			staged && !staged.v1) {
			const pickup = ball[b + 1]!.t0;
			const start = Math.min(f.t0 - 600, pickup);
			// Preserve an aligned pre-plant stop. Otherwise retry the full
			// drive whether the last bounce returns before or after arrival.
			const aligned = pickup === staged.t1 && pickup < pullUpPlantTime(f.t0);
			const direct = !aligned && staged.anim === "dribble" && !staged.steady &&
				staged.face === undefined && !staged.v0 && staged.t0 < start &&
				!(entry && straightDribble(tr, entry, staged)) &&
				canRefitEntry(staged, pickup);
			let index = direct ? a : entryIndex;
			let full: Move | undefined;
			if (direct) {
				full = staged;
			} else if (rushed) {
				full = rushed;
			} else if (staged.t0 >= off - DRIFT_BACK && entry && entry.t0 < start &&
				(staged.t0 < f.t0 - 600 || staged.t1 <= off)) {
				full = straightDribble(tr, entry, staged);
			}
			if (full) {
				while (index > 0 && full.t0 >= off - DRIFT_BACK &&
					(moves[index]!.v0 ?? moves[index - 1]!.v1) ===
						(moves[index]!.v1 ?? moves[index + 1]?.v0)) {
					const prior = moves[index - 1]!;
					if (!canRefitEntry(prior, staged.t0)) {
						break;
					}
					const combined = straightDribble(tr, prior, full);
					if (!combined) {
						break;
					}
					full = combined;
					index--;
				}
				// Prefer the original launch at any feasible drift. If the
				// combined stride still cannot brake, use the same idle
				// dribble window as a direct drive before dropping the plant.
				const earliest = driveStart(tr, index, full, dribbleStart(ball, b));
				const retry = Math.max(earliest, f.t0 - 600 - runMs(len(full), TOP_RUN));
				const launches = direct ? [] : [full.t0];
				if (!aligned && retry < full.t0) {
					launches.push(retry);
				}
				fit: for (const t0 of launches) {
					const stride = { ...full, t0 };
					for (const speed of driftSpeeds(vd)) {
						pullUp = planPullUp(undefined, stride, recentDrive, pickup, f.t0, off, speed, full.t0);
						if (pullUp) {
							merged = stride;
							mergeFrom = index;
							approach = speed;
							break fit;
						}
					}
				}
				// An aligned stop or a moving entry pins the launch. Fit
				// the entire approach rather than braking on a short final leg.
				if (!pullUp && (aligned || full.v0)) {
					merged = full;
					mergeFrom = index;
					approach = approachSpeed(full);
				}
			}
		}
		// If the measured plant cannot fit, evaluate the same continuous
		// approach as a drive without a provisional stop. Keep the ball's
		// pickup marker and commit the merge only after landing checks.
		if (!pullUp && !hop && drib && b < k - 1 && recentDrive &&
			staged?.steady && staged.anim === "dribble" && staged.v0 && staged.v1 === 0 &&
			staged.t0 === ball[b + 1]!.t0 && staged.t0 >= f.t0 - 600 &&
			run?.anim === "dribble" && !run.steady && run.face === staged.face &&
			canRefitEntry(run, staged.t0) &&
			run.t1 === staged.t0 && run.v1 === staged.v0 && run.t0 < f.t0 - 600 &&
			run.to.x === staged.from.x && run.to.y === staged.from.y &&
			Math.abs(len(run) + len(staged) - Math.hypot(staged.to.x - run.from.x, staged.to.y - run.from.y)) < 1e-6
		) {
			const full = { ...run, to: staged.to, v1: 0 };
			const duration = (off - full.t0) / 1000;
			// A drive may already be moving out of a cut. Preserve that
			// entry and try slower measured exits before rejecting the stride.
			const incoming = full.v0 ?? 0;
			// If the staged stop already exceeds the cap, allow a full
			// stride only when it reduces that peak. The landing search
			// below compares the remaining exits at the same launch time.
			const stagedPeak = runShape(len(run), (run.t1 - run.t0) / 1000, incoming, run.v1).vc;
			for (const speed of driftSpeeds(approachSpeed(full))) {
				const stride = runShape(len(full), duration, incoming, speed);
				if (stride.v0 === incoming && stride.v1 === speed &&
					(stride.vc <= TOP_RUN || stride.vc < stagedPeak)) {
					merged = full;
					approach = speed;
					break;
				}
			}
		}
		const approachIndex = merged ? mergeFrom : a;
		const original = merged ?? staged;
		const A = original && !pullUp && !hop ? withCutSpeed(original, approachIndex) : original;
		const came =
			!hop &&
			A !== undefined &&
			(merged !== undefined || pullUp !== undefined ||
				(A.t1 >= off - DRIFT_CAME &&
					recentDrive &&
					!(A.v1 ?? 0)));
		let ux: number;
		let uy: number;
		if (A && (came || hop)) {
			// The approach window identifies motion. Once a stride is fitted
			// to takeoff, its exit direction carries into flight regardless of
			// the animation used after pickup. A completed hop keeps its line.
			const L = len(A);
			ux = (A.to.x - A.from.x) / L;
			uy = (A.to.y - A.from.y) / L;
			vd = approach;
		} else {
			ux = (rim.x - S.x) / toRim;
			uy = (rim.y - S.y) / toRim;
		}
		// A completed stop can leave less than a full dip. Keep the step
		// intact and let the landing solver check the available push.
		const dip = A && !came && (hop || !A.v1)
			? Math.min(DRIFT_STEP, off - A.t1)
			: DRIFT_STEP;
		const from = came ? A.t0 : off - dip;
		if (vd < CATCH_LEAST * 0.4 || (!came && A && A.t1 > from)) {
			continue;
		}
		const past = pastArc(tr.team, S);
		const air = (down - off) / 1000;
		const N = nx >= 0 ? moves[nx]! : undefined;
		const landing = (speed: number) => {
			// A shortened dip must reach the flight speed from rest.
			// Limit constant acceleration to the push available at its end.
			if (dip < DRIFT_STEP && speed > (pushFrom(speed) * dip) / 1000) {
				return;
			}
			// A slower dip also moves takeoff. Check the arc and landing
			// from the same candidate before changing any moves.
			const T = came
				? S
				: {
						x: S.x + (ux * speed * dip) / 2000,
						y: S.y + (uy * speed * dip) / 2000,
					};
			const pastT = pastArc(tr.team, T);
			if (!came && (past >= 0 ? pastT < ARC_CLEAR : pastT > -ARC_CLEAR)) {
				return;
			}
			const Y = { x: T.x + ux * speed * air, y: T.y + uy * speed * air };
			// Down, he brakes to a stop - or, off on his next run first, on into it.
			let end = down + (1000 * speed) / LAND_BRAKE;
			let p = 0;
			if (N && N.t0 < end) {
				if (N.t0 < down + 50) {
					return;
				}
				end = N.t0;
				p = speed - (LAND_BRAKE * (end - down)) / 1000;
			}
			if (pinned(tr.acts, c, from, end)) {
				return;
			}
			const s = ((speed + p) / 2) * ((end - down) / 1000);
			const E = { x: Y.x + ux * s, y: Y.y + uy * s };
			// Check the turn where the next stride actually starts. A short
			// exit can be behind him by the time he finishes braking.
			if (N && p > 0) {
				const nxx = N.to.x - E.x;
				const nyy = N.to.y - E.y;
				const Ln = Math.hypot(nxx, nyy);
				if (Ln < STOOD) {
					return;
				}
				const cos = (ux * nxx + uy * nyy) / Ln;
				if (p * Math.sqrt(Math.max(0, 2 - 2 * cos)) > TURN_MOST) {
					return;
				}
			}
			// Drift away from the next destination lengthens the recovery
			// run. Test the same stride playback will use before committing.
			const recovery = N && fitRecovery(N, E, p);
			if (N && (!recovery || !driveStrideClear(tracks, tr, recovery))) {
				return;
			}
			if ([Y, E].some((q) => offFloor(q))) {
				return;
			}
			// Check the exact flight and braking curves before choosing a
			// drift quantile. A clear takeoff can still lead into a defender.
			const drift: Move[] = [
				{
					t0: off,
					t1: down,
					from: { ...T },
					to: { ...Y },
					anim: "walk",
					v0: speed,
					v1: speed,
				},
				{
					t0: down,
					t1: end,
					steady: true,
					from: { ...Y },
					to: { ...E },
					anim: "walk",
					v0: speed,
					v1: p,
				},
			];
			if (drift.some(m => !driveStrideClear(tracks, tr, m))) {
				return;
			}
			// The landing also relocates the wait before the next run.
			// A late closeout can cross that spot after braking is over.
			const until = N?.t0 ?? moves.at(-1)?.t1 ?? end;
			if (until > end && !driveWaitClear(tracks, tr, { t0: end, from: E }, until)) {
				return;
			}
			return { T, E, end, drift, recovery };
		};
		const avoidHelp = (
			stride: Move, exit: number, first: number, pickup: number,
			lead: ReturnType<typeof driveLead>,
		) => {
			const distance = len(stride);
			const shape = stride.steady ? evenShape : runShape;
			// Below both endpoint speeds, evenShape scales the actual cut pace.
			// Reject that timing before checking traffic against the eased path.
			const clear = (t0: number) =>
				!needsRunShape(stride, distance, (stride.t1 - t0) / 1000, exit) &&
				driveStrideClear(tracks, tr, { ...stride, t0 }) &&
				(!lead || lead.fitClear(t0, tracks) !== undefined);
			let launch = first < stride.t0
				? findDriveLaunch(distance, stride.v0 ?? 0, exit, stride.t1,
					first, stride.t0, clear, shape)
				: undefined;
			// Let help pass by stretching the incoming dribble to the new
			// cut. Only a handler starting from rest can wait in place.
			if (launch === undefined && (lead || !stride.v0) && !pinned(tr.acts, c, stride.t0, stride.t1)) {
				const latest = Math.min(pickup, stride.t1 - 1000 * distance / TOP_RUN);
				if (latest > stride.t0) {
					launch = findDriveLaunch(distance, stride.v0 ?? 0, exit, stride.t1,
						latest, stride.t0, lead ? clear : t => clear(t) && driveStrideClear(tracks, tr, {
							...stride, t1: t, to: stride.from, v1: 0, anim: "stand",
						}), shape);
				}
				// The full ramp can miss a shorter, speed-checked cut before help arrives.
				if (launch === undefined && lead && stride.t0 <= pickup && lead.cutFloor < Math.min(first, stride.t0)) {
					launch = findDriveLaunch(distance, stride.v0 ?? 0, exit, stride.t1,
						lead.cutFloor, stride.t0, clear, shape);
				}
			}
			return launch;
		};
		// A provisional stop can cap the approach below the drift draw.
		// Try the draw, then lower SportVU quantiles when landing space
		// runs out. Replan the plant too so takeoff speed stays continuous.
		let finish;
		if (pullUp && A) {
			const pickup = ball[b + 1]!.t0;
			for (const speed of driftSpeeds(vd)) {
				const candidate = landing(speed);
				if (!candidate) {
					continue;
				}
				const moving = speed === vd
					? pullUp
					: planPullUp(entry, A, recentDrive, pickup, f.t0, off, speed,
							merged ? moves[mergeFrom]!.t0 : undefined);
				// Drift changes how much ground is reserved for braking.
				// Try the next measured speed if this approach is covered.
				if (!moving) {
					continue;
				}
				const [stride, ...braking] = moving(true);
				if (!stride || !braking.every(m => driveStrideClear(tracks, tr, m))) {
					continue;
				}
				if (!driveStrideClear(tracks, tr, stride)) {
					// Keep the measured braking samples fixed. Only the run
					// into them and its connected lead can shift.
					if (reception || stride.face !== undefined ||
						stride.anim !== "dribble" || stride.v1 === undefined) {
						continue;
					}
					const index = stride.from === A.from ? approachIndex : entryIndex;
					const start = dribbleStart(ball, b);
					const lead = stride.v0 ? driveLead(tr, index, stride, start) : undefined;
					const first = lead?.earliest ?? driveStart(tr, index, stride, start);
					const launch = avoidHelp(stride, stride.v1, first, pickup, lead);
					if (launch === undefined) {
						continue;
					}
					lead?.fitClear(launch, tracks)?.apply();
					pullUp = preview => moving(preview, launch);
				} else {
					pullUp = moving;
				}
				finish = candidate;
				vd = speed;
				break;
			}
		} else {
			// Check the drawn drift too. Even a slower exit can change the
			// acceleration needed to cover the same ground before takeoff.
			const clearApproach = (move: Move, launch: number, speed: number) => {
				const trial = { ...move, t0: launch, t1: off, v1: speed };
				fitStride(trial);
				return driveStrideClear(tracks, tr, trial);
			};
			// A catch can share the dribble clock but finish before the
			// first moving stride. Only actions overlapping the drive pin it.
			const uninterrupted = (cut: number) => {
				const start = dribbleStart(ball, b);
				const first = moves.find(m => m.anim === "dribble" &&
					m.t1 > start && m.t0 < cut && len(m) >= STOOD);
				const from = Math.max(start, first?.t0 ?? start);
				return !tr.acts.some(act => act !== c && act.t0 < cut && actionFreeAt(act) > from);
			};
			const retrySpeeds: number[] = [];
			let fallback: ReturnType<typeof landing>;
			let fallbackSpeed = vd;
			let lowestPeak = Infinity;
			for (const speed of driftSpeeds(vd, drib ? DRIFT_DRIB : DRIFT_HELD)) {
				if (came) {
					const duration = (off - A.t0) / 1000;
					const distance = len(A);
					const refit = needsRunShape(A, distance, duration, speed);
					const stride = (A.steady && !refit ? evenShape : runShape)(
						distance,
						duration,
						A.v0 ?? 0,
						speed,
					);
					if (stride.v1 !== speed || ((refit || merged || reception) && stride.v0 !== (A.v0 ?? 0))) {
						continue;
					}
					if (stride.vc > TOP_RUN) {
						// A shorter incoming ramp can buy a legal final stride
						// even when every exit is too fast at the original cut.
						if (drib && A.v0 && !A.steady && (
							!clearApproach(A, A.t0, speed) ||
							uninterrupted(A.t0)
						)) {
							retrySpeeds.push(speed);
						}
						// If the original stride can land, improve its peak even
						// when no measured drift can meet the limit. A slower
						// exit need not have a lower peak during the drive.
						if ((speed === vd || fallback) && stride.vc < lowestPeak) {
							const candidate = landing(speed);
							if (candidate) {
								fallback = candidate;
								fallbackSpeed = speed;
								lowestPeak = stride.vc;
							}
						}
						continue;
					}
					if (drib && !clearApproach(A, A.t0, speed)) {
						retrySpeeds.push(speed);
						continue;
					}
				}
				finish = landing(speed);
				if (finish) {
					vd = speed;
					break;
				}
			}
			// Exhaust exits at the original start before spending idle time.
			// A legal speed can still put the drive directly into a rotation.
			if (!finish && retrySpeeds.length && came && !reception &&
				A.anim === "dribble" && A.face === undefined) {
				// A moving start can only shift with a continuous incoming
				// dribble that reaches the same cut at the same speed.
				const start = dribbleStart(ball, b);
				const lead = A.v0 ? driveLead(tr, approachIndex, A, start) : undefined;
				const earliest = lead?.earliest ?? driveStart(tr, approachIndex, A, start);
				for (const speed of retrySpeeds) {
					const candidate = landing(speed);
					if (candidate) {
						const trial = { ...A, t1: off, v1: speed };
						const launch = avoidHelp(trial, speed, earliest, ball[b + 1]!.t0, lead);
						if (launch !== undefined) {
							lead?.fitClear(launch, tracks)?.apply();
							A.t0 = launch;
							finish = candidate;
							vd = speed;
							break;
						}
					}
				}
			}
			if (!finish && fallback) {
				finish = fallback;
				vd = fallbackSpeed;
				// Start sooner from rest, or move a continuous cut earlier
				// if the preceding dribble can still reach it at the same pace.
				const entry = A?.v0 ?? 0;
				const lead = !reception && drib && came && entry
					? driveLead(tr, approachIndex, A, dribbleStart(ball, b))
					: undefined;
				if (came && drib && A.anim === "dribble" && (!entry || lead) &&
					!A.steady && A.face === undefined) {
					const distance = len(A);
					const earliest = lead?.earliest ??
						driveStart(tr, approachIndex, A, dribbleStart(ball, b));
					if (earliest < A.t0 || (lead?.fromRest && lead.first < A.t0)) {
						// Changing the duration can change which exit fits the
						// acceleration ramps. Recheck each exit with its landing.
						// Keep the lowest peak if no launch fits the cap.
						let blockedLaunch = false;
						let bestLaunch = A.t0;
						let applyLead: (() => void) | undefined;
						exits: for (const speed of driftSpeeds(approach)) {
							const ms = runMs(distance, TOP_RUN, entry, 1, speed);
							// Try normal ramps first. If the clock is too short,
							// share the deficit in proportion to each stride's
							// run time, checking playback all the way from rest.
							let triedLater = false;
							const shares = [1];
							if (lead?.fromRest && off - ms < earliest) {
								const available = off - lead.first;
								const budget = earliest - lead.first;
								const shared = available / (budget + ms);
								shares.push(shared);
								// If equal compression still rushes the final stride,
								// try reserving half or all of its missing time.
								const full = Math.max(0, (available - ms) / budget);
								shares.push((shared + full) / 2, full);
							}
							for (const share of shares) {
								const launch = share < 1 && lead
									? lead.first + (earliest - lead.first) * share
									: Math.max(earliest, off - ms);
								if (share <= 0 || launch >= A.t0) {
									continue;
								}
								const stride = runShape(distance, (off - launch) / 1000, entry, speed);
								if (stride.v0 !== entry || stride.v1 !== speed || stride.vc >= lowestPeak) {
									continue;
								}
								const plan = lead?.fit(launch, share);
								// Only accept a partial improvement when we can check
								// the whole drive from rest. A cut with an unverified
								// incoming stride still requires a fully capped fit.
								if (lead && (!plan || (!lead.fromRest && stride.vc > TOP_RUN))) {
									continue;
								}
								const candidate = landing(speed);
								if (candidate) {
									if (!clearApproach(A, launch, speed) || (plan && !plan.resolveTraffic(tracks))) {
										if (stride.vc <= TOP_RUN) {
											// From rest, beat the rotation by using idle dribble
											// time. Keep the latest verified clear start.
											if (!lead && earliest < launch) {
												const earlier = findDriveLaunch(distance, entry, speed, off,
													earliest, launch, t => clearApproach(A, t, speed));
												if (earlier !== undefined) {
													bestLaunch = earlier;
													lowestPeak = runShape(distance, (off - bestLaunch) / 1000, entry, speed).vc;
													finish = candidate;
													vd = speed;
													break exits;
												}
											}
											blockedLaunch = true;
											// A later start can let the defender pass. Look for a
											// capped stride between this and the normal fit.
											if (lead && share < 1 && !triedLater) {
												triedLater = true;
												const later = findDriveLaunch(distance, entry, speed, off,
													launch, Math.min(earliest, A.t0));
												if (later !== undefined && later > launch) {
													shares.push((later - lead.first) / (earliest - lead.first));
												}
											}
										}
										continue;
									}
									applyLead = plan?.apply;
									bestLaunch = launch;
									lowestPeak = stride.vc;
									finish = candidate;
									vd = speed;
									if (lowestPeak <= TOP_RUN) {
										break exits;
									}
								}
							}
						}
						// A defender blocking a feasible launch cannot justify
						// accelerating past the cap to squeeze through.
						if (blockedLaunch && lowestPeak > TOP_RUN) {
							continue;
						}
						applyLead?.();
						A.t0 = bestLaunch;
					}
				}
			}
		}
		if (!finish) {
			continue;
		}
		// A legal final stride can still follow an over-speed cut. Borrow
		// time upstream without moving the fitted plant or pickup.
		if (came && drib && !reception) {
			// A joined gather starts at pickup or at a waypoint inside
			// the braking window. Its preceding drive owns the entry.
			const index = pullUp && (A.t0 === ball[b + 1]?.t0 || A.t0 >= f.t0 - 600)
				? entryIndex
				: approachIndex;
			const drive = index === approachIndex ? A : merged ?? moves[index];
			if (drive?.anim === "dribble") {
				const start = dribbleStart(ball, b);
				const approach = withCutSpeed(drive, index);
				const lead = driveLead(tr, index, approach, start);
				if (lead) {
					// A possession boundary or moving start can leave the incoming cut over
					// the cap even when the final run has time to spare.
					// Shift only the cut, checking both paths up to takeoff.
					const incoming = moves[index - 1]!;
					const blocked = !pullUp && !driveStrideClear(tracks, tr, incoming);
					if (!pullUp && drive.t0 <= ball[b + 1]!.t0 &&
						approach.v0 && !drive.steady && drive.face === undefined &&
						!pinned(tr.acts, c, drive.t0, off) && (
							// Even a legal cut can run into a rotating defender.
							blocked ||
							(lead.earliest > drive.t0 && !lead.fit(drive.t0, 1) &&
								(!lead.fromRest || !lead.fit(drive.t0, 1, "compress")))
						)) {
						const latest = Math.min(lead.earliest, ball[b + 1]!.t0,
							off - 1000 * len(drive) / TOP_RUN);
						// Beat late help before the crossing instead of waiting for it.
						const earliest = !blocked
							? drive.t0 : lead.cutFloor;
						if (latest > drive.t0 || earliest < drive.t0) {
							// Two compressed ramps can fit between traffic probes.
							// Retry at playback resolution only if coarse sampling fails.
							const entry = approach.v0;
							const search = (bound: number, step?: number) => findDriveLaunch(len(drive), entry, vd, off,
								bound, drive.t0, t0 =>
									lead.fitClear(t0, tracks) !== undefined &&
									driveStrideClear(tracks, tr, { ...approach, t0, t1: off, v1: vd }),
								runShape, step);
							const tryBoth = (step?: number) =>
								(latest > drive.t0 ? search(latest, step) : undefined) ??
								(earliest < drive.t0 ? search(earliest, step) : undefined);
							const launch = tryBoth() ?? tryBoth(1);
							if (launch !== undefined) {
								drive.t0 = launch;
							}
						}
					}
					const plan = lead.fit(drive.t0, 1) ??
						lead.fit(drive.t0, 1, "compress") ??
						lead.fit(drive.t0, 1, "redistribute");
					// A blocked upstream pace adjustment need not cancel the shot.
					if (plan?.resolveTraffic(tracks)) {
						plan.apply();
						if (approach !== drive) {
							drive.v0 = approach.v0;
						}
					}
				}
			}
		}
		const { T, E, end, recovery } = finish;
		const laid: Move[] = [];
		if (came) {
			if (pullUp) {
				laid.push(...pullUp());
			} else {
				A.t1 = off;
				A.v1 = vd;
				fitStride(A);
				if (original && A !== original) {
					Object.assign(original, A);
				}
			}
		} else {
			laid.push({
				t0: from,
				t1: off,
				from: { ...S },
				to: { ...T },
				steady: true,
				anim: "walk",
				v0: 0,
				v1: vd,
			});
		}
		laid.push(...finish.drift);
		// (Stood before it where he was, after it where he came to.)
		const kept: Move[] = [];
		for (let i = a + 1; i < (nx >= 0 ? nx : moves.length); i++) {
			const o = moves[i]!;
			if (o.t0 < from) {
				kept.push({ ...o, t1: Math.min(o.t1, from) });
			}
			if (o.t1 > end) {
				kept.push({
					...o,
					t0: Math.max(o.t0, end),
					from: { ...E },
					to: { ...E },
				});
			}
		}
		const before = kept.filter((o) => o.t0 < from);
		const after = kept.filter((o) => o.t0 >= from);
		if (merged) {
			Object.assign(moves[approachIndex]!, merged);
		}
		const replaceFrom = approachIndex + 1;
		moves.splice(
			replaceFrom,
			(nx >= 0 ? nx : moves.length) - replaceFrom,
			...before,
			...laid,
			...after,
		);
		if (pullUp && !merged && entry && entryIndex < a - 1) {
			Object.assign(moves[entryIndex]!, entry);
			moves.splice(entryIndex + 1, a - 1 - entryIndex);
		}
		if (N && recovery) {
			Object.assign(N, recovery);
		}
		if (reception && came && staged) {
			moves.splice(a, 1, reception, staged);
		}
		if (drib) {
			// Retiming can reach across earlier bounces in the same possession.
			const start = dribbleStart(ball, b);
			const blocked = moves.some(m => {
				if (m.t0 >= off || m.t1 <= start) {
					return false;
				}
				const old = originals.get(m);
				if (old && old.t0 === m.t0 && old.t1 === m.t1 &&
					old.from === m.from && old.to === m.to &&
					old.v0 === m.v0 && old.v1 === m.v1 && old.steady === m.steady) {
					return false;
				}
				return !driveStrideClear(tracks, tr, m);
			});
			if (blocked) {
				continue;
			}
			// Keep references held by other movement passes.
			shooter.moves.splice(0, shooter.moves.length, ...moves.map(m => {
				const old = originals.get(m);
				return old ? Object.assign(old, m) : m;
			}));
		}
		count++;
	}
	return count;
};

// IN TIME FOR IT. A man going at the ball, or at the man with it - a reach
// in at it, a foul, a steal, a block, a loose ball grabbed - is set off for
// it by the play as late as the old sim's legs (flat out, quicker than any
// man's) get him there: from stood at more of a run than a body has, or
// turning back the way he was going at the last. Moved by his own body (see
// follow.ts), he falls feet behind it and is yanked onto the spot as it
// comes. Laid instead as a man who knows he is going for it goes: set off
// as soon as getting there at a good run takes him - turning off whatever
// the play had him doing then, from where it had him (pulling up first, if
// that was the other way) - and a loose ball taken on the move, as a catch
// is (see carryThrough).

const AT_IT = new Set<AnimName>([
	"hack",
	"reach",
	"poke",
	"strip",
	"block",
	"snatch",
	"pickup",
]);
// (A loose ball: taken into his hands as he goes.)
const LOOSE_TAKE = new Set<AnimName>(["snatch", "pickup"]);
// Getting somewhere as a man does (feet a second; and a second): up to a
// good running pace - not flat out - pushing this hard, pulling up this
// hard, and what he has going across first taken out this quickly (see
// defense.ts reachMs).
const TIME_GO = 10.5;
const TIME_PACE = 15.7;
const TIME_BRAKE = 17.5;
const TIME_SIDE = 16;
// Set off no more than this much sooner (ms) than the play had him, tried
// this much at a time - and only for a run more than this (ms) too quick.
const TIME_BACK = 1500;
const TIME_STEP = 50;
const TIME_SLACK = 60;
// (A run he is on into it: along this much the same way, its cosine.)
const TIME_ONE_WAY = 0.7;

// How long (ms) he takes to go D feet, ending going v1 - going `along` the
// way there as he sets off, and `across` it.
const takesMs = (D: number, along: number, across: number, v1: number) => {
	let t = across / TIME_SIDE;
	let v0 = along;
	if (v0 < 0) {
		t += -v0 / TIME_BRAKE;
		D += (v0 * v0) / (2 * TIME_BRAKE);
		v0 = 0;
	}
	v0 = Math.min(v0, TIME_PACE);
	const e = Math.min(Math.max(0, v1), TIME_PACE);
	const up = (TIME_PACE * TIME_PACE - v0 * v0) / (2 * TIME_GO);
	const down = (TIME_PACE * TIME_PACE - e * e) / (2 * TIME_BRAKE);
	if (up + down <= D) {
		t +=
			(TIME_PACE - v0) / TIME_GO +
			(TIME_PACE - e) / TIME_BRAKE +
			(D - up - down) / TIME_PACE;
	} else {
		const a = 1 / (2 * TIME_GO);
		const b = 1 / (2 * TIME_BRAKE);
		const v = Math.sqrt(
			Math.max((D + v0 * v0 * a + e * e * b) / (a + b), Math.max(v0, e) ** 2),
		);
		t += (v - v0) / TIME_GO + (v - e) / TIME_BRAKE;
	}
	return t * 1000;
};

// Where the play has him at t, which way he is going then and how fast (by
// the shape of the run he is on: see runShape).
const goingAt = (
	moves: readonly Move[],
	t: number,
	start: { x: number; y: number },
): {
	P: { x: number; y: number };
	u: { x: number; y: number };
	v: number;
	i: number;
} => {
	let P = start;
	for (let i = 0; i < moves.length; i++) {
		const m = moves[i]!;
		if (m.t0 > t) {
			break;
		}
		const L = len(m);
		if (t < m.t1 && L >= STOOD) {
			const r = moveShape(m, L);
			const s = (t - m.t0) / 1000;
			const d = alongShape(r, s);
			const u = { x: (m.to.x - m.from.x) / L, y: (m.to.y - m.from.y) / L };
			return {
				P: { x: m.from.x + u.x * d, y: m.from.y + u.y * d },
				u,
				v: paceAlong(r, s),
				i,
			};
		}
		P = m.to;
	}
	return { P: { ...P }, u: { x: 0, y: 0 }, v: 0, i: -1 };
};

// Lays his run into `c` - at the ball, or at a man - set off as soon as a
// man's body needs to get there by when the play has him there, if the
// play has him set off later. Whether it did.
export const inTime = (tr: Track, c: Act, spacing?: Set<Move>): boolean => {
	const moves = tr.moves;
	// The run in: the last of his to set off before it does, ending no
	// sooner than ARRIVED_WITHIN before it - and back along it, the one
	// before on the same way, run straight into it.
	let k = -1;
	for (let i = moves.length - 1; i >= 0; i--) {
		const m = moves[i]!;
		if (m.t0 >= c.t0 || len(m) < STOOD) {
			continue;
		}
		if (m.t1 >= c.t0 - ARRIVED_WITHIN) {
			k = i;
		}
		break;
	}
	if (k < 0) {
		return false;
	}
	const C = moves[k]!.to;
	let k0 = k;
	while (k0 > 0) {
		const a = moves[k0 - 1]!;
		const b = moves[k0]!;
		const La = len(a);
		const Lc = Math.hypot(C.x - a.from.x, C.y - a.from.y);
		if (
			Math.abs(a.t1 - b.t0) > 1 ||
			!(a.v1 ?? 0) ||
			La < STOOD ||
			Lc < 1e-6 ||
			((a.to.x - a.from.x) * (C.x - a.from.x) +
				(a.to.y - a.from.y) * (C.y - a.from.y)) /
				(La * Lc) <
				TIME_ONE_WAY
		) {
			break;
		}
		k0--;
	}
	const m0 = moves[k0]!;
	const end = moves[k]!.t1;
	const v1 = moves[k]!.v1 ?? 0;
	// (How much too quick a run set off at `t` is, from where the play has
	// him then - and him then.)
	const short = (t: number) => {
		const g = goingAt(moves, t, tr.start);
		const dx = C.x - g.P.x;
		const dy = C.y - g.P.y;
		const D = Math.hypot(dx, dy);
		if (D < STOOD) {
			return { g, over: 0 };
		}
		const along = (g.v * (g.u.x * dx + g.u.y * dy)) / D;
		const across = Math.abs(g.v * (g.u.x * dy - g.u.y * dx)) / D;
		return { g, over: takesMs(D, along, across, v1) - (end - t) };
	};
	if (short(m0.t0).over <= TIME_SLACK) {
		return false;
	}
	// As soon as that takes, back to TIME_BACK sooner - not across anything
	// else of his that has him stood (or up off the floor), nor back before
	// his last stop.
	let ts = m0.t0;
	let best = short(ts);
	for (let t = m0.t0 - TIME_STEP; t >= m0.t0 - TIME_BACK; t -= TIME_STEP) {
		if (pinned(tr.acts, c, t, m0.t0)) {
			break;
		}
		const s = short(t);
		if (s.over < best.over) {
			ts = t;
			best = s;
		}
		if (s.over <= 0) {
			break;
		}
	}
	if (ts === m0.t0) {
		return false;
	}
	const { P, u, v } = best.g;
	const face = m0.face !== undefined ? { face: m0.face } : {};
	// (What he was on then, cut short there - and nothing else of his
	// before the run in.)
	let i = 0;
	while (i < k0 && moves[i]!.t1 <= ts) {
		i++;
	}
	// (Pulling up first, if what he was on took him the other way.)
	const dx = C.x - P.x;
	const dy = C.y - P.y;
	const D = Math.hypot(dx, dy);
	const back = D > 1e-6 && u.x * dx + u.y * dy < 0 && v > 0;
	const was = i < k0 && moves[i]!.t0 < ts ? moves[i]! : undefined;
	const lead: Move[] = [];
	let from = P;
	let t0 = ts;
	let v0 = 0;
	if (was) {
		const cut: Move = {
			...was,
			t1: ts,
			to: len(was) < STOOD ? { ...was.to } : { ...P },
			v1: v,
		};
		lead.push(cut);
		if (spacing?.has(was)) {
			spacing.add(cut);
		}
		if (back) {
			const tb = v / TIME_BRAKE;
			const sb = (v * tb) / 2;
			const Q = { x: P.x + u.x * sb, y: P.y + u.y * sb };
			if (
				Q.x >= IN &&
				Q.x <= COURT_W - IN &&
				Q.y >= IN &&
				Q.y <= COURT_H - IN &&
				ts + tb * 1000 < end - TIME_STEP
			) {
				lead.push({
					t0: ts,
					t1: ts + tb * 1000,
					from: { ...P },
					to: Q,
					anim: was.anim,
					v0: v,
					v1: 0,
					...(was.face !== undefined ? { face: was.face } : {}),
				});
				from = Q;
				t0 = ts + tb * 1000;
			} else {
				cut.v1 = 0;
			}
		} else if (D > 1e-6) {
			v0 = Math.max(0, (v * (u.x * dx + u.y * dy)) / D);
			if (v0 < CATCH_LEAST) {
				v0 = 0;
				cut.v1 = 0;
			}
		}
	}
	const run: Move = {
		t0,
		t1: end,
		from: { ...from },
		to: { ...C },
		anim: moves[k]!.anim,
		...(v0 > 0 ? { v0 } : {}),
		...(v1 > 0 ? { v1 } : {}),
		...face,
	};
	if (spacing && moves.slice(k0, k + 1).some((q) => spacing.has(q))) {
		spacing.add(run);
	}
	moves.splice(i, k + 1 - i, ...lead, run);
	return true;
};

// Every loose ball taken on the move, and every run at the ball - or at a
// man - set off in time for it. How many it laid.
export const throughReaches = (
	tracks: ReadonlyMap<number, Track>,
	ball: readonly BallSeg[],
	spacing?: Set<Move>,
): number => {
	let n = 0;
	for (const h of ball) {
		if (h.kind !== "hold") {
			continue;
		}
		const tr = tracks.get(h.pid);
		if (
			tr?.acts.some(
				(a) => LOOSE_TAKE.has(a.anim) && a.t0 <= h.t0 && h.t0 <= a.t1,
			) &&
			carryThrough(tr, h.t0, spacing)
		) {
			n++;
		}
	}
	for (const tr of tracks.values()) {
		for (const a of tr.acts) {
			if (AT_IT.has(a.anim) && !a.flash && !a.quiet && inTime(tr, a, spacing)) {
				n++;
			}
		}
	}
	return n;
};

// STOOD BETWEEN TWO RUNS. The play lays a man's runs to spots one after
// another, each from a stand and to one, timed on its own ticks: he runs
// there, stands a beat, and runs on - the dash and the stand. Real men
// time their way to where they are next sent: there as they are, not
// early and stood waiting. (Real men off the ball, stands of 0.2-0.5 s,
// 0.5-1 and 1-2 a live minute: 22, 13, 7 - over the 17 games; ours 40, 21,
// 11.) A stand between two runs of his no longer than this (ms), with
// nothing of his in it or in the run in, he takes the run in slower, to be
// there as he goes on - on into the next at a run going much the same way
// (at the least this cosine), or planted a moment (ms) before one going
// off the other way. No slower over the run in, though, than this (feet a
// second, its length over its time).
const STAND_MOST = 1200;
const STAND_ON = 0.5;
const STAND_PLANT = 200;
const STAND_PACE_LEAST = 3;

// Every such stand taken up by the run in. How many it took up.
export const throughStands = (tracks: ReadonlyMap<number, Track>): number => {
	let n = 0;
	for (const tr of tracks.values()) {
		if (tr.pid < 0) {
			continue;
		}
		const moves = tr.moves;
		for (let i = 0; i + 1 < moves.length; i++) {
			const A = moves[i]!;
			const LA = len(A);
			if (LA < RUN_LEAST || (A.v1 ?? 0) > 0) {
				continue;
			}
			let j = i + 1;
			while (j < moves.length && len(moves[j]!) < STOOD) {
				j++;
			}
			const B = moves[j];
			if (!B) {
				continue;
			}
			const LB = len(B);
			const gap = B.t0 - A.t1;
			if (
				LB < RUN_LEAST ||
				(B.v0 ?? 0) > 0 ||
				gap <= STAND_PLANT ||
				gap > STAND_MOST ||
				Math.hypot(A.to.x - B.from.x, A.to.y - B.from.y) > 0.3 ||
				tr.acts.some(
					(a) => !a.flash && !a.quiet && a.t1 > A.t0 && a.t0 < B.t0 + 100,
				)
			) {
				continue;
			}
			const cos =
				((A.to.x - A.from.x) * (B.to.x - B.from.x) +
					(A.to.y - A.from.y) * (B.to.y - B.from.y)) /
				(LA * LB);
			const on = cos >= STAND_ON;
			const t1 = Math.min(
				B.t0 - (on ? 0 : STAND_PLANT),
				A.t0 + (1000 * LA) / STAND_PACE_LEAST,
			);
			if (t1 <= A.t1 + 50) {
				continue;
			}
			if (on && t1 >= B.t0) {
				const p = Math.min(
					runShape(LA, (t1 - A.t0) / 1000, A.v0 ?? 0, 0).vc,
					runShape(LB, (B.t1 - B.t0) / 1000, 0, B.v1 ?? 0).vc,
					cos > 0.999 ? Infinity : TURN_MOST / Math.sqrt(2 - 2 * cos),
				);
				if (p >= CATCH_LEAST) {
					A.v1 = p;
					B.v0 = p;
				}
			}
			A.t1 = t1;
			// (Stood there from then, as long as he still is.)
			for (let k = j - 1; k > i; k--) {
				const o = moves[k]!;
				if (o.t1 <= t1) {
					moves.splice(k, 1);
					j--;
				} else if (o.t0 < t1) {
					o.t0 = t1;
				}
			}
			n++;
			i = j - 1;
		}
	}
	return n;
};

// A DRIVE GOES. A run of the play's with the ball at the rim, set off on
// from a stand, laid slower than he drives - eased down to fill the time
// till what comes after it: a pass he waits to throw, the turn into his
// next, the throw on the way - is a jog straight at the man in front of
// him, and real men don't drive like that: they size him up where they
// are, then go. So he sets off on it later, at a drive's pace, and is
// where it ends when it did. (Real, going at the rim with a man within 4
// ft: 2-6 ft/s 2.7% of the time he has it, ours 7.9%; 11 ft/s and over
// 3.9%, ours 1.1% - over 17 games of tracking.)
// At least this far (feet), ending this near the rim (feet), headed at it
// this squarely (cos) - and going for this pace (feet a second); set off
// on later only by more than this (ms).
const DRIVE_LEAST = 6;
const DRIVE_NEAR = 30;
const DRIVE_AT = 0.5;
const DRIVE_PACE = 18;
// Lower edge of the tracked fast-drive bin above, not a target average.
const FAST_DRIVE = 11;
const DRIVE_SLACK = 150;

// On a single ramp the cruise can be at the slower end. Count the
// fast endpoint too, but never qualify a dip between two bursts.
const fastDriveShape = ({ v0, vc, v1 }: ReturnType<typeof runShape>) =>
	vc >= FAST_DRIVE - 1e-6 ||
	((vc === v0 || vc === v1) && Math.max(v0, v1) >= FAST_DRIVE);

// A speed specified on either side belongs to the same continuous cut.
const driveTurn = (a: Move, b: Move) => {
	const da = len(a);
	const db = len(b);
	if (
		a.v1 === 0 || b.v0 === 0 ||
		a.t1 !== b.t0 ||
		a.to.x !== b.from.x || a.to.y !== b.from.y ||
		da < STOOD || db < STOOD
	) {
		return undefined;
	}
	const dot =
		((a.to.x - a.from.x) * (b.to.x - b.from.x) +
			(a.to.y - a.from.y) * (b.to.y - b.from.y)) / (da * db);
	return dot >= STAND_ON ? dot : undefined;
};

const driveTurnLimit = (dot: number) =>
	dot >= 1 ? Infinity : TURN_MOST / Math.sqrt(2 - 2 * dot);

// A drive starting from rest may use idle time on the same spot, but
// never time belonging to a prior move, another possession or an action.
const driveStart = (tr: Track, index: number, move: Move, start: number) => {
	const prev = tr.moves[index - 1];
	const origin = prev?.to ?? tr.start;
	if (move.v0 || origin.x !== move.from.x || origin.y !== move.from.y) {
		return move.t0;
	}
	let earliest = Math.max(start, prev?.t1 ?? 0);
	for (const act of tr.acts) {
		if (act.t0 < move.t0) {
			earliest = Math.max(earliest, actionFreeAt(act));
		}
	}
	return Math.min(earliest, move.t0);
};

const canJoinDrive = (tr: Track, start: number, move: Move, outgoing: Move, speed: number) => {
	const turn = driveTurn(move, outgoing);
	return turn !== undefined && move.anim === "dribble" &&
		move.face === undefined && (move.v1 === undefined || move.v1 === speed) &&
		speed <= driveTurnLimit(turn) && move.t0 >= start &&
		!tr.acts.some((act) => act.t0 < move.t1 && actionFreeAt(act) > move.t0);
};

// Bisect to playback's millisecond resolution. Compressed ramps can
// change discretely, so only return a time verified by the playback curve.
const findDriveLaunch = (
	distance: number, entry: number, exit: number, off: number,
	start: number, limit: number, clear?: (t: number) => boolean,
	shape = runShape,
	probeMs?: number,
) => {
	const fits = (t: number) => {
		const trial = shape(distance, (off - t) / 1000, entry, exit);
		return trial.v0 === entry && trial.v1 === exit && trial.vc <= TOP_RUN &&
			(!clear || clear(t));
	};
	let lo = start;
	let hi = limit;
	if (clear) {
		// Different defenders can cover both ends of the launch window.
		// Probe at the time two runners closing at the speed cap need to
		// cover half a clearance radius so a narrow split between
		// rotations is less likely to fall between probes.
		const step = probeMs ?? 1000 * CLOSE_NEAR / (4 * TOP_RUN);
		// Search away from the preferred time in either direction.
		const probe = (t: number) => start > limit ? Math.min(start, t + step) : Math.max(start, t - step);
		lo = probe(hi);
		while (!fits(lo)) {
			if (lo === start) {
				return;
			}
			hi = lo;
			lo = probe(hi);
		}
	} else if (!fits(start)) {
		return;
	}
	while (Math.abs(hi - lo) > 1) {
		const mid = (lo + hi) / 2;
		if (fits(mid)) {
			lo = mid;
		} else {
			hi = mid;
		}
	}
	return lo;
};

// Work back through uninterrupted dribbles, keeping the original path
// and velocity at each cut. Only shorten a step if the next one needs it.
const driveLead = (tr: Track, index: number, approach: Move, start: number) => {
	const steps: { move: Move; source: Move; duration: number }[] = [];
	let next = approach;
	for (let i = index - 1; i >= 0 && next.v0; i--) {
		const source = tr.moves[i]!;
		if (!canJoinDrive(tr, start, source, next, next.v0)) {
			break;
		}
		// Either side of an internal cut can supply its speed. Stage both
		// endpoints before budgeting time and commit only a successful fit.
		const prev = tr.moves[i - 1];
		const v0 = source.v0 === undefined && prev?.v1 && canJoinDrive(tr, start, prev, source, prev.v1)
			? prev.v1 : source.v0;
		const move = source.v1 === undefined || v0 !== source.v0
			? { ...source, v0, v1: next.v0 } : source;
		steps.push({ move, source, duration: runMs(len(move), TOP_RUN, v0, 1, next.v0) });
		next = move;
	}
	if (!steps.length) {
		return;
	}
	const first = driveStart(tr, index - steps.length, next, start);
	const earliest = steps.reduce((t, step) => t + step.duration, first);
	const fit = (
		launch: number,
		share: number,
		mode?: "compress" | "redistribute",
	) => {
		const compress = mode === "compress";
		let durations: number[] | undefined;
		let originalPeak = 0;
		// A rushed first step may need time from a later cut even when
		// the full ramps exceed the clock. Validate every step before applying.
		if (mode === "redistribute") {
			// A moving entry pins the start via driveStart. Its internal cuts
			// can still share time while retaining the incoming speed.
			if (earliest <= launch) {
				return;
			}
			// If no split fits the cap, discarding the whole plan can
			// leave a much faster burst. Only accept an over-cap fallback
			// when every step beats the original worst playback speed.
			for (const { source } of steps) {
				const original = moveShape(source, len(source));
				originalPeak = Math.max(originalPeak, original.vc);
			}
			const clock = launch - first;
			const legs = steps.map(step => step.move);
			const savings = steps.map(({ move, duration }) =>
				move.t1 - move.t0 - duration * clock / (earliest - first),
			);
			// Steps are ordered backwards. Each carries its own endpoint
			// speeds, so balance their playback costs before fitting the cut.
			balanceDrive(legs, [], savings, 0, legs.length - 1, clock);
			durations = legs.map((leg, k) => leg.t1 - leg.t0 - savings[k]!);
		}
		const edits: { move: Move; t0: number; t1: number; v0: number | undefined; v1: number }[] = [];
		let t1 = launch;
		let remaining = earliest - first;
		for (const [k, { move, source, duration }] of steps.entries()) {
			const budget = remaining;
			remaining -= duration;
			// Even after retiming, earlier cuts can still need a missing endpoint.
			// Preserve each untouched boundary until a step needs more time.
			if (!durations && t1 === move.t1) {
				const original = moveShape(move, len(move));
				// On retry, reserve enough time for earlier steps before
				// leaving a slow cut untouched. Possession may pin the start.
				if (!needsRunShape(move, len(move), original.T, original.v1) &&
					original.vc <= TOP_RUN && original.v1 === move.v1 && original.v0 === (move.v0 ?? 0) && !(compress && earliest <= launch &&
					move.t0 < first + remaining)) {
					if (source !== move) {
						edits.push({ move: source, t0: move.t0, t1, v0: move.v0, v1: original.v1 });
					}
					t1 = move.t0;
					continue;
				}
				// Share a short clock only across the remaining steps from rest.
				if (compress && !next.v0 && budget > t1 - first) {
					share = (t1 - first) / budget;
				} else {
					share = 1;
				}
			}
			const floor = compress && earliest <= launch && move !== next
				? first + remaining : first;
			const t0 = durations
				? (move === next ? first : t1 - durations[k]!)
				: Math.max(floor, Math.min(move.t0, t1 - duration * share));
			if (t0 >= t1) {
				return;
			}
			// Waiting for help can stretch an eased stride below both
			// endpoint speeds. Test the same braking curve we will play.
			const trial = { ...move, t0, t1 };
			fitStride(trial);
			const shape = moveShape(trial, len(move));
			if (shape.v0 !== (move.v0 ?? 0) || shape.v1 !== move.v1 || (
				shape.vc > TOP_RUN && shape.vc >= originalPeak
			)) {
				return;
			}
			edits.push({ move: source, t0, t1, v0: move.v0, v1: shape.v1 });
			t1 = t0;
		}
		const clear = (tracks: ReadonlyMap<number, Track>) =>
			edits.every(({ move, t0, t1, v0, v1 }) => {
				const trial = { ...move, t0, t1, v0, v1 };
				fitStride(trial);
				return driveStrideClear(tracks, tr, trial);
			});
		// The full acceleration ramp can put the first dribble in traffic.
		// Shorten only that ramp, keeping all moving cuts and the plant fixed.
		const delayStart = (tracks: ReadonlyMap<number, Track>) => {
			const firstEdit = edits.at(-1);
			if (!firstEdit || firstEdit.v0 || firstEdit.t0 >= firstEdit.move.t0) {
				return false;
			}
			const { move, t0, t1, v0, v1 } = firstEdit;
			const start = findDriveLaunch(len(move), 0, v1, t1, t0, Math.min(t1, move.t0),
				t => driveStrideClear(tracks, tr, { ...move, t0: t, t1, v0, v1 }),
				move.steady ? evenShape : runShape);
			if (start === undefined) {
				return false;
			}
			firstEdit.t0 = start;
			return clear(tracks);
		};
		const apply = () => {
			for (const edit of edits) {
				edit.move.t0 = edit.t0;
				edit.move.t1 = edit.t1;
				if (edit.v0 !== undefined) {
					edit.move.v0 = edit.v0;
				}
				edit.move.v1 = edit.v1;
				fitStride(edit.move);
			}
		};
		return {
			resolveTraffic: (tracks: ReadonlyMap<number, Track>) => clear(tracks) || delayStart(tracks),
			apply,
		};
	};
	const fitClear = (launch: number, tracks: ReadonlyMap<number, Track>) => {
		const plan = fit(launch, 1);
		return plan?.resolveTraffic(tracks) ? plan : undefined;
	};
	const incoming = steps[0]!.move;
	const cutFloor = incoming.t0 + 1000 * len(incoming) / TOP_RUN;
	return { first, earliest, cutFloor, fit, fitClear, fromRest: !next.v0 };
};

// A short clock can force one leg over the cap even after borrowing
// all available slack. Try equal average pace across the moving group,
// keeping the original entry, cut and pickup speeds in playback.
const balanceDrive = (
	legs: Move[],
	speeds: number[],
	savings: number[],
	start: number,
	end: number,
	budget = legs[end]!.t1 - legs[start]!.t0,
) => {
	const peak = (times?: number[], weights?: number[]) => {
		let max = 0;
		for (let k = start; k <= end; k++) {
			const leg = legs[k]!;
			const distance = len(leg);
			const ms = times?.[k] ?? (leg.t1 - leg.t0 - savings[k]!);
			const v0 = speeds[k] || (leg.v0 ?? 0);
			const v1 = speeds[k + 1] || (leg.v1 ?? 0);
			const shape = runShape(distance, ms / 1000, v0, v1);
			if (shape.v0 !== v0 || shape.v1 !== v1) {
				return Infinity;
			}
			if (weights) {
				weights[k] = ms * shape.vc;
			}
			max = Math.max(max, shape.vc);
		}
		return max;
	};
	const current = peak();
	if (current <= DRIVE_PACE) {
		return;
	}
	let distance = 0;
	for (let k = start; k <= end; k++) {
		distance += len(legs[k]!);
	}
	const times: number[] = [];
	const weights: number[] = [];
	for (let k = start; k <= end; k++) {
		times[k] = len(legs[k]!) * (budget / distance);
	}
	// Equal averages can hide a higher peak on the leg accelerating
	// from rest. Give that leg more time in proportion to playback pace.
	const even = peak(times, weights);
	let best = times;
	let bestPeak = even;
	if (even > DRIVE_PACE && Number.isFinite(even)) {
		const total = weights.reduce((sum, weight) => sum + weight, 0);
		const adjusted = weights.map(weight => budget * weight / total);
		const adjustedPeak = peak(adjusted);
		if (adjustedPeak < even) {
			best = adjusted;
			bestPeak = adjustedPeak;
		}
	}
	if (bestPeak < current) {
		for (let k = start; k <= end; k++) {
			const leg = legs[k]!;
			savings[k] = leg.t1 - leg.t0 - best[k]!;
		}
	}
};

// A fixed dribble supplies its own exit pace. A running catch can also
// recover a missing exit from the receiving stride.
// Preserve explicit plants and check the incoming run before committing.
const driveEntrySpeed = (tr: Track, prev: Move | undefined, drive: Move) => {
	if (drive.anim !== "dribble" || !prev) {
		return 0;
	}
	if (prev.anim === "run") {
		if (!tr.acts.some(a => a.anim === "catch" && a.t1 === drive.t0)) {
			return 0;
		}
	} else if (!stagedDribble(prev) || !prev.v1) {
		return 0;
	}
	const speed = prev.v1 ?? drive.v0;
	const turn = driveTurn(prev, drive);
	if (!speed || turn === undefined || speed > driveTurnLimit(turn)) {
		return 0;
	}
	const distance = len(prev);
	const original = moveShape(prev, distance);
	if (prev.v1 !== undefined) {
		// A stretched eased run scales its endpoint speeds during playback.
		if (original.even === "evenly") {
			const exit = paceAlong(original, original.T);
			// An authored entry can match either the mark or its scaled playback.
			return drive.v0 === undefined || drive.v0 === speed || drive.v0 === exit ? exit : 0;
		}
		return original.v1 === speed && (drive.v0 === undefined || drive.v0 === speed) ? speed : 0;
	}
	if (prev.steady || prev.face !== undefined) {
		return 0;
	}
	const fitted = moveShape({ ...prev, v1: speed }, distance);
	return fitted.v0 === original.v0 && fitted.v1 === speed && fitted.vc <= original.vc
		? speed : 0;
};

// During a size-up or a post-landing wait, each defender stride
// traces a line, so clip its endpoints to the wait using playback pace
// and check the entire segment, including crossings between frames.
const driveWaitClear = (
	tracks: ReadonlyMap<number, Track>,
	handler: Track,
	move: Pick<Move, "t0" | "from">,
	until: number,
) => {
	for (const defender of tracks.values()) {
		if (defender.team === handler.team || defender.pid < 0) {
			continue;
		}
		let at = spotAt(defender, move.t0);
		if (Math.hypot(at.x - move.from.x, at.y - move.from.y) < CLOSE_NEAR) {
			return false;
		}
		for (const step of defender.moves) {
			if (step.t0 >= until) {
				break;
			}
			if (step.t1 <= move.t0) {
				continue;
			}
			const end = step.t1 <= until ? step.to : spotAt(defender, until);
			if (nearest(at, end, move.from) < CLOSE_NEAR) {
				return false;
			}
			at = end;
		}
	}
	return true;
};

// Between turns each player stays inside the box spanned by his endpoints.
// Narrow overlapping boxes in time using playback pace, including steady
// strides. Decline unresolved contact within a millisecond.
const driveStrideClear = (
	tracks: ReadonlyMap<number, Track>,
	handler: Track,
	move: Move,
) => {
	const trial = { ...handler, start: move.from, moves: [move] };
	for (const defender of tracks.values()) {
		if (defender.team === handler.team || defender.pid < 0) {
			continue;
		}
		const clear = (start: number, end: number): boolean => {
			const a = spotAt(trial, start);
			const b = spotAt(trial, end);
			const c = spotAt(defender, start);
			const d = spotAt(defender, end);
			const gap = (k: "x" | "y") => Math.max(
				0,
				Math.min(a[k], b[k]) - Math.max(c[k], d[k]),
				Math.min(c[k], d[k]) - Math.max(a[k], b[k]),
			);
			if (Math.hypot(gap("x"), gap("y")) >= CLOSE_NEAR) {
				return true;
			}
			if (end - start <= 1 || Math.hypot(a.x - c.x, a.y - c.y) < CLOSE_NEAR) {
				return false;
			}
			const mid = (start + end) / 2;
			return clear(start, mid) && clear(mid, end);
		};
		let start = move.t0;
		for (const step of defender.moves) {
			if (step.t1 > start && step.t1 < move.t1) {
				if (!clear(start, step.t1)) {
					return false;
				}
				start = step.t1;
			}
		}
		if (!clear(start, move.t1)) {
			return false;
		}
	}
	return true;
};

const plantedJoin = (before: Move, after: Move) =>
	(before.v1 === 0 || after.v0 === 0) && !before.v1 && !after.v0 &&
	before.to.x === after.from.x && before.to.y === after.from.y;

const stagedDribble = (move: Move) =>
	move.anim === "dribble" && (move.steady || move.face !== undefined);

// Carry speed through connected drive legs. Delay the start only when
// the drive has time to spare. Return the number of drives changed.
export const throughDrives = (tracks: ReadonlyMap<number, Track>): number => {
	let n = 0;
	for (const tr of tracks.values()) {
		if (tr.pid < 0) {
			continue;
		}
		const rim = { x: rimX(tr.team), y: COURT_H / 2 };
		const downhill = (from: Move["from"], to: Move["to"]) => {
			const dx = to.x - from.x;
			const dy = to.y - from.y;
			const rx = rim.x - from.x;
			const ry = rim.y - from.y;
			const scale = Math.max(Math.hypot(dx, dy), 1e-6) * Math.max(Math.hypot(rx, ry), 1e-6);
			return (dx * rx + dy * ry) / scale >= DRIVE_AT;
		};
		// A moving entry or fixed setup owns its clock through a plant.
		// Unmarked reversals use the same turn geometry on either curve.
		const startsNewAttack = (first: Move, leg: Move, next: Move, fixed: boolean) => {
			if (leg.t1 !== next.t0 || leg.to.x !== next.from.x || leg.to.y !== next.from.y ||
				leg.v1 || next.v0) {
				return false;
			}
			const attacking = downhill(first.from, leg.to);
			const leavingLane = !downhill(next.from, next.to);
			if (plantedJoin(leg, next)) {
				return fixed || !attacking || leavingLane;
			}
			// A retreat reverses a downhill path, unlike a lateral entry.
			const escape = attacking && leavingLane;
			const counter = !attacking && !leavingLane && downhill(leg.to, leg.from);
			return (escape || counter) && len(leg) >= STOOD && len(next) >= STOOD &&
				driveTurn(leg, next) === undefined;
		};
		const moves = tr.moves;
		let restart = -1;
		for (let i = 0; i < moves.length; i++) {
			const m = moves[i]!;
			const prev = moves[i - 1];
			if (m.anim !== "dribble") {
				continue;
			}
			const staged = stagedDribble(m);
			const carry = staged ? 0 : driveEntrySpeed(tr, prev, m);
			// A matching entry fixes the launch, but the cuts after it can
			// still share time. Count only changes to the actual endpoints.
			const entryChanged = carry > 0 && (prev?.v1 === undefined || m.v0 !== carry);
			// Keep ambiguous arrivals and staged setups on their clock.
			// Either can end in a plant that frees the next attack.
			const pinnedEntry = i !== restart && prev && prev.t1 > m.t0 - 1 && len(prev) >= STOOD &&
				!(prev.t1 === m.t0 && (carry || (prev.anim === "run" && prev.v1 === (m.v0 ?? 0))) &&
					prev.to.x === m.from.x && prev.to.y === m.from.y);
			if (staged || pinnedEntry) {
				const next = moves[i + 1];
				if (next?.anim === "dribble" && startsNewAttack(m, m, next, true)) {
					restart = i + 1;
				}
				continue;
			}
			// (Its legs, one straight into the next, up to the one that goes
			// on into something at its end - the throw: that stays when it is.)
			let j = i;
			let L = len(m);
			for (let k = i; k + 1 < moves.length; k++) {
				const leg = moves[k]!;
				const o = moves[k + 1];
				if (
					!o ||
					o.anim !== "dribble" ||
					stagedDribble(o) ||
					o.t0 > leg.t1 + 1
				) {
					break;
				}
				if (startsNewAttack(m, leg, o, Boolean(m.v0 || carry))) {
					restart = k + 1;
					break;
				}
				// Matching speeds still need a shared clock. A slow setup
				// can leave the last step too little time before pickup.
				if (leg.v1 && driveTurn(leg, o) === undefined) {
					break;
				}
				L += len(o);
				j = k + 1;
			}
			// Find the next plant before checking the incoming stride. A
			// blocked catch adjustment only vetoes movement up to that stop.
			if (carry && prev && prev.v1 === undefined &&
				!driveStrideClear(tracks, tr, { ...prev, v1: carry })) {
				i = j;
				continue;
			}
			// The entry can still match on the original clock when a plant
			// splits off the downhill drive or a later cut prevents retiming.
			const matchEntry = () => {
				if (entryChanged && prev) {
					const distance = len(m);
					const original = moveShape(m, distance);
					const stride = runShape(distance, (m.t1 - m.t0) / 1000, carry, m.v1);
					if (stride.v0 === carry && stride.v1 === (m.v1 ?? 0) &&
						stride.vc <= original.vc &&
						(m.v0 === carry || driveStrideClear(tracks, tr, { ...m, v0: carry }))) {
						prev.v1 ??= carry;
						m.v0 = carry;
						n++;
					}
				}
			};
			const e = moves[j]!;
			const t1 = e.t1;
			// An action or defender can pin a sequence through its next
			// full stop. Reevaluate the remaining attack on its own clock.
			const resumeAfterPlant = (blocked: number) => {
				for (let k = blocked + 1; k <= j; k++) {
					const before = moves[k - 1]!;
					const after = moves[k]!;
					if (before.t1 === after.t0 && plantedJoin(before, after)) {
						restart = k;
						return k - 1;
					}
				}
				return j;
			};
			const occupied = tr.acts.some(a => a.t0 < t1 && actionFreeAt(a) > m.t0);
			if (
				L < DRIVE_LEAST ||
				Math.hypot(e.to.x - rim.x, e.to.y - rim.y) > DRIVE_NEAR ||
				!downhill(m.from, e.to) ||
				occupied
			) {
				if (!occupied && restart === j + 1) {
					matchEntry();
				}
				i = occupied ? resumeAfterPlant(i) : j;
				continue;
			}
			// An unmarked waypoint on a continuous drive is not a plant.
			// Carry only what he can build on the way in, turn with, and
			// brake away on the remaining legs. Keep explicit stops intact.
			const legs = moves.slice(i, j + 1);
			const speeds: number[] = [carry];
			for (let q = 1; q < legs.length; q++) {
				const a = legs[q - 1]!;
				const b = legs[q]!;
				const dot = driveTurn(a, b);
				speeds[q] = 0;
				if (dot !== undefined) {
					const approach = Math.min(
						DRIVE_PACE * keepThrough(Math.min(1, dot)),
						paceAfter(len(a), q === 1 ? (carry || m.v0 || 0) : speeds[q - 1]),
					);
					const turn = driveTurnLimit(dot);
					// Carry what the first step can build and the turn permits.
					// The backward pass checks room to reach the requested pace later.
					const requested = Math.min(b.v0 ?? approach, a.v1 ?? approach);
					speeds[q] = Math.min(requested, approach, turn);
				}
			}
			// A staged pickup owns its timing. Carry its playback entry
			// speed back through the last turn without moving the pickup.
			const pickup = moves[j + 1];
			// Matching marks can still disagree in playback when an eased
			// pickup stretches. Preserve distinct speeds and explicit plants.
			const turn = pickup?.v0 && stagedDribble(pickup) &&
				(e.v1 === undefined || e.v1 === pickup.v0)
				? driveTurn(e, pickup) : undefined;
			const entry = pickup && turn !== undefined
				? paceAlong(moveShape(pickup, len(pickup)), 0) : 0;
			const fitsPickup = turn !== undefined && entry > 0 &&
				entry <= driveTurnLimit(turn) && entry <= DRIVE_PACE;
			const pickupSpeed = fitsPickup && entry !== e.v1 ? entry : 0;
			speeds.push(pickupSpeed || (e.v1 ?? 0));
			for (let q = legs.length - 1; q > 0; q--) {
				speeds[q] = Math.min(
					speeds[q]!,
					Math.hypot(pullUpFrom(len(legs[q]!)), speeds[q + 1]!),
				);
				// Only move an authored pace past the turn when there is
				// room to regain it and then brake into the next waypoint.
				const leg = legs[q]!;
				const requested = leg.v0 ?? legs[q - 1]!.v1;
				if (requested && speeds[q]! > 0 && speeds[q]! < requested) {
					const exit = speeds[q + 1]!;
					const brake = (requested ** 2 - exit ** 2) / pullUpFrom(1) ** 2;
					const room = len(leg) - Math.max(0, brake);
					if (room <= 0 || paceAfter(room, speeds[q]) < requested) {
						speeds[q] = 0;
					}
				}
			}
			// Each leg has its own acceleration and braking budget. Treating
			// a cut as one straight sprint can compress the fastest leg most.
			// Only take unused time, keeping the final pickup and any gaps.
			const savings = legs.map((o, q) => {
				const duration = o.t1 - o.t0;
				const distance = len(o);
				if (distance < STOOD) {
					return 0;
				}
				const v0 = speeds[q] || (o.v0 ?? 0);
				const v1 = speeds[q + 1] || (o.v1 ?? 0);
				const need = runMs(distance, DRIVE_PACE, v0, 1, v1);
				return duration - need;
			});
			// Spend spare time on rushed legs before delaying the start.
			// Only share time through a moving join. A plant or gap ends
			// the budget. Cover deficits proportionally when time runs short.
			let delay = 0;
			let spare = 0;
			let needed = 0;
			let start = 0;
			const groups: { start: number; end: number; share: number }[] = [];
			for (let q = 0; q < legs.length; q++) {
				spare += Math.max(0, savings[q]!);
				needed += Math.max(0, -savings[q]!);
				if (q + 1 < legs.length && speeds[q + 1]! > 0) {
					continue;
				}
				if (spare < needed) {
					const fraction = spare / needed;
					for (let k = start; k <= q; k++) {
						if (savings[k]! < 0) {
							savings[k] = savings[k]! * fraction;
						}
					}
					if (q > start) {
						balanceDrive(legs, speeds, savings, start, q);
					}
				} else {
					delay += spare - needed;
					if (spare > 0) {
						groups.push({ start, end: q, share: needed / spare });
					}
				}
				start = q + 1;
				spare = 0;
				needed = 0;
			}
			// The slack threshold controls the first step only. With fixed
			// endpoints, borrow just enough from the longer legs to cover
			// each deficit, in proportion to their available time.
			// A running catch has no time to size up. Keep its launch fixed
			// and share only time already inside the drive.
			const delayStart = !m.v0 && !carry && delay > DRIVE_SLACK;
			let peakExceeded = false;
			if (!delayStart) {
				for (const group of groups) {
					for (let q = group.start; q <= group.end; q++) {
						if (savings[q]! > 0) {
							savings[q] = savings[q]! * group.share;
						}
					}
				}
				// Check continuity at the proposed durations before committing.
				let carries = false;
				let originalPeak = 0;
				let fittedPeak = 0;
				const fits = legs.every((o, q) => {
					const entering = speeds[q]! > 0;
					const leaving = (q + 1 < legs.length || pickupSpeed > 0) && speeds[q + 1]! > 0;
					if (!entering && !leaving) {
						return true;
					}
					carries = true;
					const v0 = speeds[q] || (o.v0 ?? 0);
					const v1 = speeds[q + 1] || (o.v1 ?? 0);
					const shape = runShape(len(o), (o.t1 - o.t0 - savings[q]!) / 1000, v0, v1);
					// A preset pickup constrains peak pace just like one we join here.
					if (m.v0 || carry || fitsPickup) {
						const original = runShape(len(o), (o.t1 - o.t0) / 1000, o.v0, o.v1);
						originalPeak = Math.max(originalPeak, original.vc);
						fittedPeak = Math.max(fittedPeak, shape.vc);
					}
					return shape.v0 === v0 && shape.v1 === v1;
				});
				const changed = entryChanged || pickupSpeed > 0 || legs.some((leg, q) =>
					Math.abs(savings[q]!) > 1e-6 ||
					(q > 0 && speeds[q]! > 0 &&
						(leg.v0 !== speeds[q] || legs[q - 1]!.v1 !== speeds[q])),
				);
				peakExceeded = fittedPeak > originalPeak;
				if (!carries || !fits || !changed || (peakExceeded && !pickupSpeed)) {
					matchEntry();
					i = j;
					continue;
				}
			}
			const starts: number[] = [];
			const ends: number[] = [];
			const waits = new Set<number>();
			let shift = 0;
			for (let q = j; q >= i; q--) {
				const o = moves[q]!;
				const saved = savings[q - i]!;
				const entry = q === i ? 0 : speeds[q - i]!;
				ends[q - i] = o.t1 + shift;
				shift = !delayStart && entry === 0 ? 0 : shift + saved;
				starts[q - i] = o.t0 + shift;
				// A restart can wait at an authored plant. Don't push that
				// wait back through the stop and change when he gets there.
				if (delayStart && q > i && entry === 0) {
					const before = moves[q - 1]!;
					if (plantedJoin(before, o)) {
						if (shift > 0) {
							waits.add(q - i);
						}
						shift = 0;
					}
				}
			}
			if (shift > 0) {
				waits.add(0);
			}
			// Each plant owns its wait. Spend only that time to beat a trap
			// or rotating help, keeping turn speeds and pickup time fixed.
			const strideClear = (leg: Move, q: number) => {
				const t1 = ends[q]!;
				const v0 = speeds[q] || leg.v0;
				const v1 = speeds[q + 1] || leg.v1;
				if (pickupSpeed && leg === e) {
					const fitted = runShape(len(leg), (t1 - starts[q]!) / 1000, v0, v1);
					if (fitted.v1 !== pickupSpeed || fitted.v0 !== (v0 ?? 0)) {
						return false;
					}
				}
				const waiting = waits.has(q);
				const launchClear = (t0: number) => {
					if (waiting && !driveWaitClear(tracks, tr, leg, t0)) {
						return false;
					}
					if (t0 === leg.t0 && t1 === leg.t1 && v0 === leg.v0 && v1 === leg.v1) {
						return true;
					}
					return driveStrideClear(tracks, tr, { ...leg, t0, t1, v0, v1 });
				};
				if (launchClear(starts[q]!)) {
					return true;
				}
				// Help can close the lane after a moving cut. Spend time from
				// the last size-up, then accelerate a slowed first stride up
				// to drive pace. Keep intermediate strides and pickup fixed.
				if (delayStart && !waiting && v0 && speeds[q]) {
					let base = q;
					while (base > 0 && speeds[base] && !waits.has(base)) {
						base--;
					}
					if (!waits.has(base)) {
						return false;
					}
					const origin = legs[base]!.t0;
					const room = starts[base]! - origin;
					const approach = legs[base]!;
					const reserve = Math.max(0, ends[base]! - starts[base]! -
						runMs(len(approach), DRIVE_PACE, 0, 1, speeds[base + 1]));
					// Spend the whole wait if a short remainder cannot support
					// a size-up. Check the longer first stride on that clock.
					const launchAt = (delta: number) =>
						room + delta > DRIVE_SLACK ? starts[base]! + delta : origin;
					const distance = len(leg);
					const exit = v1 ?? 0;
					// A fast entry can brake gradually into pickup. Use the
					// tracked bin edge to bound the search, then verify each
					// candidate with its actual (unclamped) endpoint speeds.
					const duration = runMs(distance, FAST_DRIVE, v0, 1, exit);
					const lower = Math.max(starts[q]! - room - reserve, t1 - duration);
					if (lower >= starts[q]!) {
						return false;
					}
					const cut = findDriveLaunch(distance, v0, exit, t1, lower, starts[q]!, t => {
						const delta = t - starts[q]!;
						if (!fastDriveShape(runShape(distance, (t1 - t) / 1000, v0, exit)) ||
							!launchClear(t) || !driveWaitClear(tracks, tr, legs[base]!, launchAt(delta))) {
							return false;
						}
						for (let k = base; k < q; k++) {
							const step = legs[k]!;
							const start = k === base ? launchAt(delta) : starts[k]! + delta;
							if (k === base && start === origin) {
								const fit = runShape(len(step), (ends[k]! + delta - start) / 1000, 0, speeds[k + 1]);
								if (fit.v0 !== 0 || fit.v1 !== speeds[k + 1] || fit.vc > TOP_RUN || !fastDriveShape(fit)) {
									return false;
								}
							}
							if (!driveStrideClear(tracks, tr, {
								...step, t0: start, t1: ends[k]! + delta,
								v0: speeds[k] || step.v0, v1: speeds[k + 1] || step.v1,
							})) {
								return false;
							}
						}
						return true;
					});
					if (cut === undefined) {
						return false;
					}
					const delta = cut - starts[q]!;
					for (let k = base; k < q; k++) {
						starts[k] = k === base ? launchAt(delta) : starts[k]! + delta;
						ends[k] = ends[k]! + delta;
					}
					starts[q] = cut;
					return true;
				}
				if (!delayStart || !waiting || v0) {
					return false;
				}
				const exit = v1 ?? 0;
				// The cut speed is an endpoint, not a minimum cruising speed.
				// Search for the latest clear acceleration into a fast cut.
				const duration = runMs(len(leg), FAST_DRIVE, 0, 1, exit);
				// A late possession or plant can rule out the slowest fast
				// drive while still leaving a faster path between rotations.
				const earliest = leg.t0 + DRIVE_SLACK;
				const fastStart = t1 - duration;
				// Preserve a previously selected launch at the fast-drive boundary.
				if (Math.abs(fastStart - leg.t0) < 1e-6) {
					return false;
				}
				// Search from an admissible endpoint. The delay threshold is
				// exclusive and the launch solver resolves to one millisecond.
				const lower = fastStart > earliest ? fastStart : earliest + 1;
				// If no size-up fits, a moving cut can still be reached
				// directly from the catch. Validate the longer acceleration.
				const launchNow = () => {
					if (t1 === leg.t1 || !speeds[q + 1]) {
						return false;
					}
					const shape = runShape(len(leg), (t1 - leg.t0) / 1000, 0, exit);
					if (shape.v0 !== 0 || shape.v1 !== exit || shape.vc > TOP_RUN ||
						!fastDriveShape(shape) || !launchClear(leg.t0)) {
						return false;
					}
					starts[q] = leg.t0;
					return true;
				};
				if (lower >= starts[q]!) {
					return launchNow();
				}
				const fit = runShape(len(leg), duration / 1000, 0, exit);
				const launch = exit <= FAST_DRIVE && fastStart > earliest &&
					fit.v1 === exit && fit.vc >= FAST_DRIVE - 1e-6 && launchClear(fastStart)
					? fastStart
					: findDriveLaunch(len(leg), 0, exit, t1, lower, starts[q]!,
						t =>
							fastDriveShape(runShape(len(leg), (t1 - t) / 1000, 0, exit)) &&
							launchClear(t));
				if (launch === undefined) {
					return launchNow();
				}
				starts[q] = launch;
				return true;
			};
			// A faster peak vetoes the whole retiming. Recheck pickup on
			// the original clock just as for a defender blocking the launch.
			const blocked = peakExceeded ? 0 : legs.findIndex((leg, q) => !strideClear(leg, q));
			if (blocked >= 0) {
				const beforeFallback = n;
				// A rotation can veto the new cut clock while leaving the
				// running catch clear on its original first stride.
				if (entryChanged) {
					matchEntry();
				}
				// Rejecting the faster route discards its earlier strides too.
				// Recheck the original route from the start of the connected
				// cut so a rotation cannot strand a missing arrival speed.
				let first = blocked;
				while (fitsPickup && first > 0 && speeds[first]! > 0) {
					first--;
				}
				if (fitsPickup && (pickupSpeed || legs.some((leg, q) =>
					q >= first && q + 1 < legs.length && speeds[q + 1]! > 0 &&
					(leg.v1 === undefined || legs[q + 1]!.v0 === undefined),
				))) {
					// The proposed cut assumes a faster launch. On the original
					// clock an unmarked join must fit both strides' peak speeds,
					// including when playback puts the peak at the join itself.
					for (let q = first + 1; q < legs.length; q++) {
						const a = legs[q - 1]!;
						const b = legs[q]!;
						if (a.v1 === undefined && b.v0 === undefined) {
							// A neighboring pace belongs to both strides, even when
							// marked only on the far side of the join.
							const entry = q - 1 > first ? legs[q - 2]!.v1 : undefined;
							const exit = q === legs.length - 1 ? pickupSpeed : legs[q + 1]!.v0;
							const entryPeak = entry && a.v0 === undefined
								? runShape(len(a), (a.t1 - a.t0) / 1000, entry, 0).vc
								: Infinity;
							const exitPeak = exit && b.v1 !== exit
								? runShape(len(b), (b.t1 - b.t0) / 1000, 0, exit).vc
								: Infinity;
							speeds[q] = Math.min(
								speeds[q]!, moveShape(a, len(a)).vc, moveShape(b, len(b)).vc,
								entryPeak, exitPeak,
							);
						}
					}
					const clear = legs.slice(first).every((leg, offset) => {
						const q = first + offset;
						const next = legs[q + 1];
						const v0 = offset === 0 ? leg.v0 : speeds[q]!;
						const v1 = speeds[q + 1]!;
						if (next && (!v1 || (leg.v1 !== undefined && leg.v1 !== v1) ||
							(next.v0 !== undefined && next.v0 !== v1))) {
							return false;
						}
						const distance = len(leg);
						const fitted = runShape(distance, (leg.t1 - leg.t0) / 1000, v0, v1);
						return fitted.v0 === (v0 ?? 0) && fitted.v1 === v1 &&
							fitted.vc <= moveShape(leg, distance).vc &&
							driveStrideClear(tracks, tr, { ...leg, v0, v1 });
					});
					// Commit together so a late rotation cannot leave half a cut.
					if (clear) {
						for (let q = first; q < legs.length; q++) {
							if (q > first) {
								legs[q]!.v0 = speeds[q]!;
							}
							legs[q]!.v1 = speeds[q + 1]!;
						}
						n = beforeFallback + 1;
					}
				}
				i = resumeAfterPlant(i + blocked);
				continue;
			}
			// An immediate launch can reproduce the existing route exactly.
			if (delayStart && !pickupSpeed && legs.every((leg, q) =>
				Math.abs(starts[q]! - leg.t0) < 1e-6 && Math.abs(ends[q]! - leg.t1) < 1e-6 &&
				(q === 0 || !speeds[q] || (leg.v0 === speeds[q] && legs[q - 1]!.v1 === speeds[q])),
			)) {
				i = j;
				continue;
			}
			if (pickupSpeed > 0) {
				e.v1 = pickupSpeed;
			}
			if (carry && prev) {
				prev.v1 ??= carry;
				m.v0 = carry;
			}
			for (let q = 0; q < legs.length; q++) {
				const leg = legs[q]!;
				if (q > 0 && speeds[q]! > 0) {
					legs[q - 1]!.v1 = speeds[q];
					leg.v0 = speeds[q];
				}
				leg.t0 = starts[q]!;
				leg.t1 = ends[q]!;
			}
			n++;
			i = j;
		}
	}
	return n;
};
