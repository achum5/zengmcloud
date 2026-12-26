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
	GUARD_NEAR,
	GUARD_OUT,
	GUARD_OWN,
	guardStep,
	SHOT_OUT,
	SHOT_SOON,
	strayAt,
} from "../learned/guardStep.ts";
import {
	goneBy,
	HELP_OWN,
	helpStep,
	type Helping,
	MINE_SOON,
} from "../learned/helpStep.ts";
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
	// How long who has it has had it then, and how long till who it is on its
	// way to does, s.
	hands: (k: number) => { held: number; air: number };
	// The shot this trip ends in, if it does: whose, when and from where.
	shot?: { by: number; k: number; at: Pt };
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

// WHO HAS WHOM, SORTED OUT AGAIN AS THEY COME. Each knows who he has as he
// sets off (pickUps.ts); by the time the ball is in, his man may be past him,
// or have given it up to somebody nobody is near. NBA defenders do not run on
// after the man they were given then: whoever is there takes the ball, and the
// man left takes his. So two of them trade as soon as each of them having the
// other's man is less far to go for the two of them by TRADE_FOR ft, and has
// been for TRADE_SEEN steps - as the half court sorts its men out (engine.ts's
// Match: where a man guards one of theirs from is so much of the way from him
// to the ball and the rim).
//
// Held to the man he was given, the one with the ball coming in had nobody
// between him and the rim 45% of the time when somebody else was the nearest
// to him, 4% when his own man was.
const TRADE_FOR = 2;
const TRADE_SEEN = 6;
// (And one the play still has busy, the man with the ball his: as if he were so
// much farther off, ft.)
const TRADE_BUSY = 15;
const GUARD_BALL = 0.11;
const GUARD_RIM = 0.27;
export type Trade = { a: number; b: number; seen: number };
export const tradeMen = (
	five: readonly { b: Backer; o: { at: readonly Pt[] } }[],
	x: Trip,
	k: number,
	was: Trade | undefined,
): Trade | undefined => {
	const ball = x.ball(k);
	if (!ball || five.length !== 5) {
		return undefined;
	}
	const to = five.map(({ b }) => {
		const M = x.manAt(b.man)?.at(k);
		return (
			M && {
				x: M.x + (ball.x - M.x) * GUARD_BALL + (x.rim.x - M.x) * GUARD_RIM,
				y: M.y + (ball.y - M.y) * GUARD_BALL + (x.rim.y - M.y) * GUARD_RIM,
			}
		);
	});
	const h = x.holder(k - 1) ?? x.to(k - 1);
	const busy = five.map(({ b }) => k <= b.from || b.sure !== undefined);
	const off = (i: number, j: number): number => {
		const P = five[i]!.o.at.at(-1)!;
		const Q = to[j];
		return Q
			? Math.hypot(P.x - Q.x, P.y - Q.y) +
					(busy[i] && five[j]!.b.man === h ? TRADE_BUSY : 0)
			: Infinity;
	};
	let best: { i: number; j: number } | undefined;
	let less = TRADE_FOR;
	for (let i = 0; i < 5; i++) {
		for (let j = i + 1; j < 5; j++) {
			const by = off(i, i) + off(j, j) - off(i, j) - off(j, i);
			if (by > less) {
				less = by;
				best = { i, j };
			}
		}
	}
	if (!best) {
		return undefined;
	}
	const A = five[best.i]!.b;
	const B = five[best.j]!.b;
	const seen = was?.a === A.pid && was.b === B.pid ? was.seen + 1 : 1;
	if (seen < TRADE_SEEN) {
		return { a: A.pid, b: B.pid, seen };
	}
	[A.man, B.man] = [B.man, A.man];
	[A.threat, B.threat] = [B.threat, A.threat];
	return undefined;
};

// BY HIS OWN STEPS ONCE THE BALL IS IN. With the ball as near the rim as the
// half court's defenders learned it from (learned/guardStep.ts, helpStep.ts),
// one getting back goes on as they do, each step an NBA man's in his place:
// the floor's own play may begin only later, or not at all on a trip so quick.
// (A step of theirs: so many of ours.)
const OWN_OVER = 4;
// (And how far on along it he heads, s.)
const OWN_FAR = 0.4;
// (Off the likeliest, each his own way for the trip: so much of HELP_OWN's.)
const ownOf = (b: Backer): Way => {
	const u = (b.side ?? 0) * 0.8;
	return [u, ((u * 7.13) % 1) * 1.6];
};
type Way = [number, number];
export const ownStep = (
	five: readonly Backer[],
	b: Backer,
	x: Trip,
	k: number,
): Pt | undefined => {
	const j = k - 1;
	const u = x.holder(j) ?? x.to(j);
	const U = u === undefined ? undefined : x.manAt(u);
	const g = five.find((o) => o.man === u);
	const G = g && x.manAt(g.pid);
	const I = x.manAt(b.pid);
	const M = x.manAt(b.man);
	if (u === undefined || !U || !g || !G || !I || !M || five.length !== 5) {
		return undefined;
	}
	const flip = x.rim.x > COURT_W / 2;
	const at = (o: OnFloor, i = j): Way => {
		const p = o.at(Math.max(0, i));
		return flip ? [COURT_W - p.x, COURT_H - p.y] : [p.x, p.y];
	};
	const rim: Way = [flip ? COURT_W - x.rim.x : x.rim.x, x.rim.y];
	const less = (a: Way, c: Way): Way => [a[0] - c[0], a[1] - c[1]];
	const went = (o: OnFloor, i = j): Way => {
		const [dx, dy] = less(at(o, i), at(o, i - OWN_OVER));
		return [dx / (OWN_OVER * STEP_S), dy / (OWN_OVER * STEP_S)];
	};
	const ballAt = at(U);
	const toRim = less(rim, ballAt);
	const r = Math.hypot(toRim[0], toRim[1]);
	const onIt = b.man === u;
	const mine = at(I);
	const off = less(mine, ballAt);
	if (
		r < 4 ||
		r > GUARD_OUT ||
		(onIt && Math.hypot(off[0], off[1]) > GUARD_NEAR)
	) {
		return undefined;
	}
	const ball = [went(U), went(U, j - OWN_OVER)];
	const { held, air } = x.hands(j);
	const s = x.shot;
	const left = s ? (s.k - j) * STEP_S : Infinity;
	const far = s
		? Math.hypot(s.at.x - x.rim.x, s.at.y - x.rim.y) >= SHOT_OUT
		: false;
	const soon = s?.by === u ? Math.max(0, SHOT_SOON - left) : 0;
	const jumps = far ? soon : 0;
	const inside = far ? 0 : soon;
	const loose = strayAt(Math.hypot(ball[0]![0], ball[0]![1]));
	const own = ownOf(b);
	let v: Way;
	if (onIt) {
		v = guardStep(
			{
				toRim,
				at: off,
				ball,
				went: [went(I), went(I, j - OWN_OVER), went(I, j - 2 * OWN_OVER)],
				held,
				air,
				wide: ballAt[1] - rim[1],
				jumps,
				inside,
			},
			loose * own[0] * GUARD_OWN[0]!,
			loose * own[1] * GUARD_OWN[1]!,
		);
	} else {
		const mates: Helping["mates"] = [];
		const others: Way[] = [];
		for (const o of five) {
			const O = o === b ? undefined : x.manAt(o.pid);
			if (O) {
				mates.push({ at: less(at(O), mine), went: went(O) });
				if (o !== g) {
					others.push(less(at(O), ballAt));
				}
			}
		}
		const on = at(G);
		let since = 0;
		while (
			since < 1.6 &&
			j - since / STEP_S > 0 &&
			goneBy(
				less(rim, at(U, j - Math.round(since / STEP_S))),
				less(
					at(G, j - Math.round(since / STEP_S)),
					at(U, j - Math.round(since / STEP_S)),
				),
			)
		) {
			since += 0.1;
		}
		const his = s?.by === b.man ? Math.max(0, MINE_SOON - left) : 0;
		const spot: Way | undefined = s && [
			flip ? COURT_W - s.at.x : s.at.x,
			flip ? COURT_H - s.at.y : s.at.y,
		];
		v = helpStep(
			{
				toRim,
				on: less(on, ballAt),
				at: off,
				others,
				mates,
				ball,
				went: [went(I), went(I, j - OWN_OVER)],
				onWent: went(G),
				man: less(at(M), mine),
				manWent: went(M),
				since,
				held,
				air,
				jumps,
				inside,
				mineJumps: far ? his : 0,
				mineInside: far ? 0 : his,
				...(far && spot && left < MINE_SOON
					? { shot: { soon: MINE_SOON - left, at: less(spot, mine) } }
					: undefined),
			},
			loose * own[0] * HELP_OWN,
			loose * own[1] * HELP_OWN,
		);
	}
	return flip ? { x: -v[0], y: -v[1] } : { x: v[0], y: v[1] };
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
	five: readonly Backer[],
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
		b.set = {
			out,
			ahead: nearest(k) - out,
			going:
				((x.rim.x - m.x) * m.vx + (x.rim.y - m.y) * m.vy) / Math.max(1, out),
		};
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
	// (Once the ball is in, that is his own next step - see ownStep - unless
	// what the play has him do has him.)
	const V = handTo ? undefined : ownStep(five, b, x, k);
	const pace = V && Math.hypot(V.x, V.y);
	const n = moveOn(
		m,
		V && pace
			? {
					...goal,
					to: { x: p.x + V.x * OWN_FAR, y: p.y + V.y * OWN_FAR },
					toV: V,
					arrive: pace,
					effort: 1,
					most: pace,
					face:
						pace > b.me.slide || !ball
							? undefined
							: Math.atan2(ball.y - p.y, ball.x - p.x),
				}
			: goal,
		b.me,
		others,
		handTo !== undefined,
	);
	// (Never off the floor - or, his play having taken him off it, no farther:
	// he comes back in at his own pace.)
	n.x = Math.min(Math.max(COURT_W, p.x), Math.max(Math.min(0, p.x), n.x));
	n.y = Math.min(Math.max(COURT_H, p.y), Math.max(Math.min(0, p.y), n.y));
	b.m = n;
	b.mk = k;
	b.how.set(k, anim);
	return n;
};
