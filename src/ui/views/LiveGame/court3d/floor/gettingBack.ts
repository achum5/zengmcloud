// GETTING BACK FROM WHERE HE REALLY IS. The ball theirs now, each of the five
// who just had it is off back down the floor and onto his man - and decides
// for himself how, a step at a time, from where the play left him: his man
// and the ball as he sees them, his own lane, and where his four teammates
// are (possession/defense.ts's `decide`, the same head that guards everywhere
// else).
//
// The director has that head for him too, from where it had him - a median 3
// ft, one in ten 18 ft, from where the learned floor's shot left him. Run after
// that way back, from wherever he was, each of them caught it up in his own
// time and at his own place along it, and none knew where the others were: the
// five spread down the floor as the director had them came back in twos and
// threes on one line. SportVU 2015-16, 81 games, off a board: two of the five
// within 5 ft of each other 13% of the time 1.5 s after it is had, 15% at 2 s;
// the director's own way back 9 and 7%; ours as played, 28 and 28%.

import { COURT_H, COURT_W, type Pt } from "../geometry.ts";
import {
	BACK_PUSH,
	BACK_PUSH_MS,
	BALL_OVER,
	ballOn,
	COMMIT_MOST,
	commitLead,
	type Defender,
	decide,
	driving,
	type Guarding,
	HELP_REACH,
	helpCost,
	helpSpotOf,
	inFront,
	moveOn,
	type Seen,
	seenOf,
	SOON_MS,
	type Threat,
} from "../possession/defense.ts";
import { type Mover, STEP_S, stood } from "../possession/movement.ts";
import type { AnimName } from "../poses.ts";

const STEP = STEP_S * 1000;

// One of the ten, as the play goes on after the shot: where he is so many
// STEPs from it - or, later than it has got to, the last he was.
export type OnFloor = { readonly at: (k: number) => Pt };

// One of the five getting back.
export type Backer = {
	pid: number;
	me: Defender;
	// The man he picks up, and what that man is like.
	man: number;
	threat: Threat;
	// Off back from this step on (from the shot).
	from: number;
	// What the play has him do on the way, soonest first: by which step, where
	// (and going how, if not stood there).
	due: readonly { k: number; at: Pt; v?: Pt }[];
	// (Set off for the one due then.)
	sure?: number;
	m?: Mover;
	mk?: number;
	// Which side of his place he comes back on (see defense.ts's ownSide).
	side?: number;
	// (Where he was as it changed hands: see Guarding.set.)
	set?: Guarding["set"];
	// How he goes, a step each from `from`.
	how: Map<number, AnimName>;
};

export type Trip = {
	// The step (from the shot) the ball is theirs from.
	won: number;
	// Play stopped from this one on, the whistle gone: nobody gets back then.
	till: number;
	// How quick a trip it is, off a ball won live (see runOut.ts).
	quick?: number;
	// The rim they come at, and who they are.
	rim: Pt;
	theirs: readonly OnFloor[];
	manAt: (pid: number) => OnFloor | undefined;
	// Where a man will have got to `n` steps after step k, going on as the play
	// has him going.
	later: (pid: number, k: number, n: number) => Pt | undefined;
	// Who has the ball at a step, and where it is.
	holder: (k: number) => number | undefined;
	ball: (k: number) => Pt | undefined;
	// Who it is on its way to, in the air at that step.
	to: (k: number) => number | undefined;
};

// (A man as he is seen at step k: where he was, and how he was going.)
const seenAt = (o: OnFloor, k: number): Seen => {
	const i = Math.max(0, Math.round(k));
	const P = o.at(i);
	const Q = o.at(Math.max(0, i - 1));
	return {
		x: P.x,
		y: P.y,
		vx: (P.x - Q.x) / STEP_S,
		vy: (P.y - Q.y) / STEP_S,
	};
};
// (How late the five read it as one, steps: see loop.ts TEAM_READ.)
const TEAM_READ = 4;
const SOON = SOON_MS / STEP;

// The five as one: the ball on its way to the rim and nobody in its way, who
// steps up into it - `was` still, if he was already.
export const helpBack = (
	five: readonly { b: Backer; o: { at: readonly Pt[] } }[],
	x: Trip,
	k: number,
	was: number | undefined,
): { drive?: Seen; helper?: number; at?: Pt } => {
	const see = k - TEAM_READ;
	const h = x.holder(see);
	const H = h === undefined ? undefined : x.manAt(h);
	const D = H && seenAt(H, see);
	if (!D || !driving(D, x.rim)) {
		return {};
	}
	const at = helpSpotOf(D, x.rim);
	const free = five.filter(({ b }) => b.from <= k && b.man !== h);
	if (was !== undefined && free.some(({ b }) => b.pid === was)) {
		return { drive: D, helper: was, at };
	}
	if (five.some(({ o }) => inFront(D, o.at.at(-1)!, x.rim))) {
		return { drive: D };
	}
	let helper: number | undefined;
	let best = HELP_REACH;
	for (const { b, o } of free) {
		const M = x.manAt(b.man);
		const c = helpCost(o.at.at(-1)!, at, M && seenAt(M, k), D);
		if (c < best) {
			best = c;
			helper = b.pid;
		}
	}
	return { drive: D, ...(helper === undefined ? {} : { helper, at }) };
};

// One step for him, to step k: from `p`, going `v`.
export const backStep = (
	b: Backer,
	x: Trip,
	k: number,
	p: Pt,
	v: Pt,
	mates: readonly Seen[],
	others: readonly Seen[],
	help: { drive?: Seen; helper?: number; at?: Pt },
): Mover | undefined => {
	const M = x.manAt(b.man);
	if (!M) {
		return undefined;
	}
	const see = k - b.me.react / STEP;
	const man = seenOf(seenAt(M, see), b.me, 1);
	const { ball, ballV } = ballOn(
		x.ball(see),
		x.ball(see - BALL_OVER / STEP),
		b.me,
	);
	const m: Mover =
		b.m && b.mk === k - 1
			? { ...b.m, x: p.x, y: p.y, vx: v.x, vy: v.y }
			: {
					...stood(p, Math.atan2(v.y, v.x)),
					vx: v.x,
					vy: v.y,
				};
	// (Something the play has him do coming: there for it.)
	let handTo: Guarding["handTo"];
	const due = b.due.find((d) => d.k >= k);
	if (due) {
		const until = (due.k - k) * STEP;
		const lead =
			b.sure === due.k
				? Infinity
				: // (However far off it is: he is not to fly there late.)
					commitLead(m, due.at, b.me, Infinity);
		if (until <= lead) {
			b.sure = due.k;
			handTo = {
				at: due.at,
				v: due.v ?? { x: 0, y: 0 },
				until,
				lead: Math.min(lead, COMMIT_MOST),
				commit: true,
			};
		}
	}
	// (What he reads coming: his man where he will be, the ball where the man
	// with it - or it is on its way to - will.)
	const has = x.holder(see) ?? x.to(see);
	const soonMan = x.later(b.man, k, SOON);
	const soon = soonMan && {
		man: soonMan,
		ball: (has === undefined ? undefined : x.later(has, k, SOON)) ?? ball,
		on: has === b.man,
		ms: SOON_MS,
	};
	const outOf = (q: Pt) => Math.hypot(q.x - x.rim.x, q.y - x.rim.y);
	const nearest = (at: number) => {
		let near = Infinity;
		for (const o of x.theirs) {
			near = Math.min(near, outOf(seenAt(o, at)));
		}
		return near;
	};
	if (!b.set && k > x.won) {
		const out = outOf(m);
		b.set = { out, ahead: nearest(k) - out };
	}
	const was = ball && x.ball(see - BACK_PUSH_MS / STEP);
	const { goal, anim } = decide(
		m,
		{
			man,
			on: x.holder(see) === b.man,
			ball,
			ballV,
			rim: x.rim,
			threat: b.threat,
			handTo,
			drive: help.drive,
			help: help.helper === b.pid ? help.at : undefined,
			ahead: nearest(see) - outOf(m),
			set: b.set,
			pushed:
				!!ball &&
				(outOf(ball) < COURT_W / 2 ||
					(!!was &&
						((outOf(was) - outOf(ball)) * 1000) / BACK_PUSH_MS >= BACK_PUSH)),
			quick: x.quick,
			since: (k - x.won) * STEP_S,
			soon,
			mates,
			gettingBack: true,
			side: b.side,
		},
		b.me,
	);
	const n = moveOn(m, goal, b.me, others, handTo !== undefined);
	// (Never off the floor - or, his play having taken him off it, no farther:
	// he comes back in at his own pace.)
	n.x = Math.min(Math.max(COURT_W, p.x), Math.max(Math.min(0, p.x), n.x));
	n.y = Math.min(Math.max(COURT_H, p.y), Math.max(Math.min(0, p.y), n.y));
	b.m = n;
	b.mk = k;
	b.how.set(k, anim);
	return n;
};
