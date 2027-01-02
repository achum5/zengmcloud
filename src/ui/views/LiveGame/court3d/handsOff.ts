// HIS ARMS NOT INSIDE ANOTHER MAN. However his arms are posed - swung as
// he runs, out in his stance, up at a pass, tucked in off a man (see
// evaluate.ts tuckAt), on another man's body (a hand check, an arm bar -
// see scene.ts palmsOn) - an arm of his that would be inside another man's
// body, as the two of them are drawn, lies along it or is folded in from it,
// all of it from his elbow to his fingertips (see armOff), as an arm is
// that is up against somebody. (Only his hands were kept out, till 12-22:
// drawn back to his shoulder, his elbow bent out to carry it, his forearm
// went through the man next to him ten times a minute on the screen.)
//
// AHEAD OF HIM, AND EASED. Kept out a moment at a time, a hand stopped dead
// at him and was let go into him again in a frame: an arm swung through,
// its elbow thrown shut and open in two frames; a hand reaching past him,
// snapped back to the shoulder. (The body scorecard, 12-18: most of the
// elbows that snapped in a frame, all game, were these.) So how far each
// of his arms goes to be out of him is worked out every ROOM_STEP (see
// evaluate.ts roomAt), him and the men near him as they are at the step,
// each step the most of it and those either side (drawn in a little before
// his arm gets to the man, and on while it is at him, not only at the
// steps it is deepest in), the mean of that and those either side, looked at
// again where that has his arm and what is still in the man added on (see
// clearAtStep), and eased between: his arm comes in as he comes up to the
// man, as an arm does that sees a man there - and goes back out as smoothly.
//
// Worked out for each moment with everybody's state in it (scene.ts
// momentNow), kept on his state (`handsOff`), and taken up wherever he is
// drawn (sculpt.ts build).
//
// Not a hand on the ball - on his dribble, pushing it down; holding it,
// meeting it as it comes to him, coming off it as it goes, that much less
// as it is nearer the ball (on it, not at all: his elbow alone goes round):
// the ball has its own way off the men (see keepBall.ts). Nor a hand on the rim, nor two men meant
// to be up against each other (dapping up, hugging: see EMBRACES).

import { depthAt, outFrom, type Torso, torsoShape } from "./bodyShape.ts";
import { type ArmHere, armsApart } from "./armsApart.ts";
import {
	type LegHere,
	legMoved,
	legsApart,
	legsOwn,
	legWith,
} from "./legsApart.ts";
import { keepIn } from "./keepRound.ts";
import {
	armsKept,
	armsNow,
	armStopped,
	bonesOwn,
	heldOwn,
	legsGo,
	legsEased,
	legsKept,
	legStopped,
	legsWere,
	type Stood,
	stoodAt,
	stoodBefore,
} from "./limbWeight.ts";
import type { CourtTimeline } from "./director.ts";
import {
	armsDrawn,
	bodyPoint,
	curveThrough,
	EMBRACES,
	evalStep,
	feelsAt,
	handDribbles,
	holdOnto,
	inOnePicture,
	mixLimb,
	neckLook,
	type PlayerState,
	poseOf,
	ROOM_STEP,
	standingNear,
	stepMeans,
	stepOf,
	tapHand,
	withBody,
} from "./evaluate.ts";
import { BALL_R } from "./geometry.ts";
import { CLASPS, DAPS, dapsOn } from "./embrace.ts";
import {
	type Feel,
	handBetween,
	handOnHim,
	overHim,
	rodsOf,
	wayOpen,
} from "./feel.ts";
import type { Pt3 } from "./geometry.ts";
import {
	armClear,
	CLEARED,
	clearsHim,
	newSolid,
	type Solid,
	solidInto,
} from "./ownBody.ts";
import {
	type AnimName,
	type Body,
	bowed,
	type Limb,
	type Pose,
	type Skeleton,
	skeleton,
	type V3,
	wristGives,
} from "./poses.ts";

// (Only men this near each other across the floor, feet, middle to middle:
// further apart, no arm of one gets up to the other - its reach and the
// other man's half-width - and looking costs a man's pose and skeleton
// each.)
const NEAR = 3.6;
// (A hand is this thick, half of it, feet: its middle that far off him.)
const HAND_HALF = 0.07;
// Out to his surface and this much past it (a share of his size - see
// bodyShape.ts outFrom): off him, not on the line.
const OUT = 1.06;
// WHAT IS LEFT AT THE MOMENT (see handsOffBodies), taken out of him as far
// as it is a touch: all of it this far (feet), less and less of it up to
// that much further. More than that is an arm swung through him quicker
// than the steps see it, or two men right up in each other: put out of him
// a frame at a time, it was thrown a foot and a half and back. (By his hand
// or his elbow, whichever goes further. The steps have him out of the man
// now but for a touch - see clearAtStep; an elbow let go three feet round a
// man for a frame, his hand hardly moving, was half of all that jolted.)
const LEFT_ALL = 0.6;
const LEFT_NONE = 0.5;
// (This much more of it, a hand on its way onto a man or off him: what the
// steps have for it is let go as it lands - see handsOnThem - as smoothly as
// it does.)
const LEFT_HELD = 0.5;
// (And out of himself - see clearAsDrawn.)
const LEFT_OWN = 0.1;
const LEFT_OWN_NONE = 0.3;
// A hand on the ball is let be: on it (its middle no further than this
// from the ball's, feet), not moved at all; from there out over this much
// more, more and more of the way (see offBall).
const ON_BALL = BALL_R + 0.3;
const OFF_BALL = 0.5;
// (Kept, and drawn, to this much of a foot: his picture is made again only
// when it moves that much - see sprite.ts.)
export const HANDS_OFF_STEP = 0.03;

const across = (st: PlayerState, l: Limb, r: Limb) => {
	const L = bodyPoint(st, l.root);
	const R = bodyPoint(st, r.root);
	const x = L.x - R.x;
	const y = L.y - R.y;
	const n = Math.hypot(x, y);
	if (n < 1e-6) {
		// (Square to the way he faces.)
		return [Math.sin(st.yaw), -Math.cos(st.yaw)] as [number, number];
	}
	return [x / n, y / n] as [number, number];
};

export const torsoOf = (st: PlayerState, body: Body, sk: Skeleton): Torso =>
	torsoShape(
		bodyPoint(st, sk.pelvis),
		bodyPoint(st, sk.chest),
		across(st, sk.legL, sk.legR),
		across(st, sk.armL, sk.armR),
		bodyPoint(st, sk.head),
		body,
		HAND_HALF,
	);

const smooth01 = (x: number) => {
	const k = Math.max(0, Math.min(1, x));
	return k * k * (3 - 2 * k);
};

// How much a hand at `p` is kept off the men (0 to 1): all of it, away
// from the ball; none, on it.
const offBall = (p: Pt3, ball: Pt3 | undefined): number =>
	ball
		? smooth01(
				(Math.hypot(p.x - ball.x, p.y - ball.y, p.z - ball.z) - ON_BALL) /
					OFF_BALL,
			)
		: 1;

// How much a hand of his is kept off the men (0 to 1): on his dribble,
// not at all; holding it, or meeting it as it comes
// to him (see offBall), the less the nearer the ball - `ball`, where it is,
// or else where he holds it; on a ball he blocks or tips (see evaluate.ts
// onBall) the same, as much as it goes at it; any other hand, all of it.
const keptShare = (
	p: PlayerState,
	hand: "R" | "L",
	end: Pt3,
	body: Body,
	ball: Pt3 | undefined,
): number => {
	const on = handDribbles(p, hand);
	if (on === 1 || (!p.holding && p.grip === undefined)) {
		const { tap } = p;
		return tap && tapHand(p) === hand
			? (1 - on) * (1 - tap.w * (1 - offBall(end, tap.at)))
			: 1 - on;
	}
	return offBall(end, ball ?? bodyPoint(p, heldOwn(p, body, poseOf(p))!.ball));
};

// HIS ARM AGAINST THEM, AS A SOLID THING. Each place looked at along it
// that is inside another man - his upper arm toward his elbow, his forearm,
// his hand - is pushed out of him, level, to his surface on the side his own
// shoulder is, his elbow and his hand each taking their share of it by how
// near that place is to them; then each bone its own length again, his
// shoulder where it is. A few goes of that, and his arm lies along the other
// man or is folded in from him the least it has to be - as an arm does that
// is up against somebody. (Only his hand drawn back along the line to his
// shoulder, his elbow bent out to carry it - into the man, four times in
// five that any of his arm was inside anybody.)
//
// Where along his arm (0 to 1 his upper arm, 1 to 2 his forearm; past that
// his palm and his fingertips), and how far off the man it is kept (see
// OUT): his upper arm may be up against him, sunk in as flesh is.
const ALONG: readonly (readonly [number, number])[] = [
	[0.65, 0.85],
	[1, 1.08],
	[1.3, 1.1],
	[1.65, 1.1],
	[2, OUT],
	[2.5, OUT],
	[3, OUT],
];
const GOES = 10;
// (How much more the way out goes by where his shoulder is than by where
// that place of his arm is off the man's spine: over 1, and it never turns
// round as his arm swings through him.)
const OWN_SIDE = 1.6;
// AN ELBOW FOLDS SO FAR and no further, 145 degrees of it (the joint study poses.ts has
// its ankles from): his hand stays that far from his shoulder, whatever he is up
// against. (Let in to a few inches from it, a hand passing his shoulder threw his
// elbow right round him in two frames.) Twice the cosine of what is left of it.
const FOLDED = 1.638;
const leastReach = (A: number, B: number) =>
	Math.sqrt(A * A + B * B - FOLDED * A * B);
// (His body leaned over, this much further out than his width.)
const REACH_OUT = 1.5;

// How far a point inside him (see bodyShape.ts) has to go along (dx, dy),
// level, to be `out` of him - feet; none, out of him already.
const levelOut = (
	T: Torso,
	x: number,
	y: number,
	z: number,
	dx: number,
	dy: number,
	out: number,
): number => {
	let most = 0;
	// His head.
	const hx = x - T.h.x;
	const hy = y - T.h.y;
	const hz = z - T.h.z;
	const hr = T.hr * out;
	const hc = hx * hx + hy * hy + hz * hz - hr * hr;
	if (hc < 0) {
		const hb = hx * dx + hy * dy;
		most = -hb + Math.sqrt(hb * hb - hc);
	}
	// His torso, across his spine there.
	const ax = T.b.x - T.a.x;
	const ay = T.b.y - T.a.y;
	const az = T.b.z - T.a.z;
	const L2 = ax * ax + ay * ay + az * az || 1e-9;
	const vx = x - T.a.x;
	const vy = y - T.a.y;
	const along = (vx * ax + vy * ay + (z - T.a.z) * az) / L2;
	const u = Math.max(0, Math.min(1, along));
	const past = (along - u) * Math.sqrt(L2);
	const over = past / (past < 0 ? T.under : T.over);
	const left = out * out - over * over;
	if (left > 0) {
		const ox = vx - ax * u;
		const oy = vy - ay * u;
		const sx = T.sa[0] + (T.sb[0] - T.sa[0]) * u;
		const sy = T.sa[1] + (T.sb[1] - T.sa[1]) * u;
		const sn = Math.hypot(sx, sy) || 1;
		const w = (T.wa + (T.wb - T.wa) * u) * sn;
		const s0 = (ox * sx + oy * sy) / w;
		const s1 = (dx * sx + dy * sy) / w;
		const f0 = (ox * sy - oy * sx) / sn;
		const f1 = (dx * sy - dy * sx) / sn;
		if (s0 * s0 + (f0 / depthAt(T, u, f0)) ** 2 < left) {
			// (Out in front of him or behind him, whichever that comes out at.)
			const to = (ahead: number) => {
				const d = depthAt(T, u, ahead);
				const a = s1 * s1 + (f1 / d) ** 2 || 1e-9;
				const b = s0 * s1 + (f0 * f1) / (d * d);
				const c = s0 * s0 + (f0 / d) ** 2 - left;
				return (-b + Math.sqrt(Math.max(0, b * b - a * c))) / a;
			};
			const k = to(f1);
			most = Math.max(most, (f0 + f1 * k) * f1 >= 0 ? k : to(-f1));
		}
	}
	return most;
};

// Off his spine at a point's height (see bodyShape.ts), level: across him,
// to his left, and in front of him - each a share of how far out he is
// that way.
const offSpine = (T: Torso, x: number, y: number, z: number) => {
	const u = Math.max(0, Math.min(1, (z - T.a.z) / (T.b.z - T.a.z || 1e-9)));
	const ox = x - T.a.x - (T.b.x - T.a.x) * u;
	const oy = y - T.a.y - (T.b.y - T.a.y) * u;
	const [sx, sy] = T.sb;
	const ahead = ox * sy - oy * sx;
	return [(ox * sx + oy * sy) / T.wb, ahead / depthAt(T, u, ahead)] as const;
};
// HIS OWN BODY AS WELL. Pushed in from a man right beside him there is no
// room for his arm at his side: it goes across in front of him - or behind
// him, swung back there - all of it the one way: the way its elbow, its
// forearm and his hand are off his spine as his pose has them (and in
// front of him with nothing in it: FRONT_MORE), out to his side where they
// are neither. As far out as his surface, or as his pose had it there.
const FRONT_MORE = 0.4;
// (His elbow and forearm lie on him, sunk in a little.)
const ON_HIM = 1.12;
const offOwn = (
	own: Torso,
	S: Pt3,
	M: Pt3,
	E: Pt3,
	tx: number,
	ty: number,
	tz: number,
) => {
	let front = FRONT_MORE;
	const was = ALONG.map(([k]) => {
		if (k < 1) {
			return 0;
		}
		const we = Math.min(1, k - 1);
		const wt = Math.max(0, k - 2);
		const x = M.x + (E.x - M.x) * we + tx * wt;
		const y = M.y + (E.y - M.y) * we + ty * wt;
		const z = M.z + (E.z - M.z) * we + tz * wt;
		if (k <= 2) {
			front += Math.max(-1, Math.min(1, offSpine(own, x, y, z)[1])) / 3;
		}
		return Math.min(k < 2 ? ON_HIM : 1, outFrom(own, x, y, z));
	});
	front = Math.max(-1, Math.min(1, front * 2));
	const side =
		(offSpine(own, S.x, S.y, S.z)[0] < 0 ? -1 : 1) * (1 - Math.abs(front));
	const [sx, sy] = own.sb;
	const dx = sx * side + sy * front;
	const dy = sy * side - sx * front;
	const n = Math.hypot(dx, dy) || 1e-6;
	return { was, dx: dx / n, dy: dy / n };
};

// How far this arm's elbow and hand go for none of it to be inside any of
// them (feet, his own frame: elbow, then hand) - nowhere, if none of it is.
// `free`: how much his hand is let be moved (see keptShare) - none, on the
// ball: his elbow alone goes round.
export type ArmOff = readonly [number, number, number, number, number, number];
const NONE: ArmOff = [0, 0, 0, 0, 0, 0];
// HOW FAR ROUND HIS ELBOW GOES. An elbow, his shoulder and his hand where they
// are, goes nowhere but round the line between them: so how far it goes is told
// that way (a radian of it as so many feet), not as so far across. Told across,
// an elbow asked for on the other side of that line went over it all at once,
// thrown its whole width from one frame to the next.
const ROUND = 0.6;
// (No further round than this, radians. An elbow asked for right over on the
// other side can go either way: neither, there, and less and less of the way
// from this near it.)
const ROUND_MOST = 2.4;
const ROUND_EITHER = 0.7;
// (An arm this straight, feet its elbow is off the line, has no way of its own
// for it to be round to.)
const ROUND_BENT = 0.08;
// WHERE A HAND CAN GO: out from his shoulder the way it is from it, no nearer
// than his elbow folds (it was drawn back right over his shoulder,
// and his arm turned over with it), and no further than his arm reaches short of
// straight (it was drawn out past its own length).
const HAND_FAR = 0.985;
// (`x`, never past `room` - and none of it held back till it is most of it.)
const within = (x: number, room: number) => {
	if (x <= 0) {
		return x;
	}
	if (room <= 0) {
		return 0;
	}
	const k = (x / room) ** 2;
	return x / Math.sqrt(Math.sqrt(1 + k * k));
};
// An arm in the terms of that line: along it, and off it to his elbow - of his
// shoulder, his elbow and his hand there. (Written here, nothing made for it:
// asked of every arm there is, a few times a step.)
const LINE = { d: 0, kf: 0, ks: 0, ku: 0, A: 0, B: 0, of: 0, os: 0, ou: 0 };
const lined = (root: V3, mid: V3, end: V3) => {
	const f = end.f - root.f;
	const s = end.s - root.s;
	const u = end.u - root.u;
	const d = Math.hypot(f, s, u) || 1e-6;
	const kf = f / d;
	const ks = s / d;
	const ku = u / d;
	const mf = mid.f - root.f;
	const ms = mid.s - root.s;
	const mu = mid.u - root.u;
	const x = mf * kf + ms * ks + mu * ku;
	LINE.d = d;
	LINE.kf = kf;
	LINE.ks = ks;
	LINE.ku = ku;
	LINE.A = Math.hypot(mf, ms, mu);
	LINE.B = Math.hypot(end.f - mid.f, end.s - mid.s, end.u - mid.u);
	LINE.of = mf - kf * x;
	LINE.os = ms - ks * x;
	LINE.ou = mu - ku * x;
};
// His arm with his hand gone `by`, his elbow carried over with it by the
// shortest turn there is and then `round` that line.
const armGone = (arm: Limb, by: V3, round: number, any = false): Limb => {
	const { root, end, tip } = arm;
	lined(root, arm.mid, end);
	const { d, A, B } = LINE;
	const L = A + B;
	const nearer = -(by.f * LINE.kf + by.s * LINE.ks + by.u * LINE.ku);
	// (`any` way from his shoulder, as near it as his arm folds.)
	const back = any ? 0 : nearer - within(nearer, d - leastReach(A, B));
	let f = end.f - root.f + by.f + LINE.kf * back;
	let s = end.s - root.s + by.s + LINE.ks * back;
	let u = end.u - root.u + by.u + LINE.ku * back;
	const far = Math.hypot(f, s, u) || 1e-6;
	const D = any
		? Math.max(
				Math.min(d, leastReach(A, B)),
				Math.min(far, Math.max(d, HAND_FAR * L)),
			)
		: d + within(far - d, HAND_FAR * L - d);
	const kf = f / far;
	const ks = s / far;
	const ku = u / far;
	f = kf * D;
	s = ks * D;
	u = ku * D;
	const x = (D * D + A * A - B * B) / (2 * D);
	const h = Math.sqrt(Math.max(0, A * A - x * x));
	const turn =
		(LINE.of * kf + LINE.os * ks + LINE.ou * ku) /
		Math.max(0.05, 1 + LINE.kf * kf + LINE.ks * ks + LINE.ku * ku);
	let of = LINE.of - turn * (LINE.kf + kf);
	let os = LINE.os - turn * (LINE.ks + ks);
	let ou = LINE.ou - turn * (LINE.ku + ku);
	const n = Math.hypot(of, os, ou) || 1e-6;
	of /= n;
	os /= n;
	ou /= n;
	const a = round / ROUND;
	const q = a / Math.sqrt(1 + (a / ROUND_MOST) ** 2);
	const c = Math.cos(q) * h;
	const g = Math.sin(q) * h;
	const gone: Limb = {
		root,
		mid: {
			f: root.f + kf * x + of * c + (ks * ou - ku * os) * g,
			s: root.s + ks * x + os * c + (ku * of - kf * ou) * g,
			u: root.u + ku * x + ou * c + (kf * os - ks * of) * g,
		},
		end: { f: root.f + f, s: root.s + s, u: root.u + u },
	};
	if (tip) {
		gone.tip = {
			f: tip.f + gone.end.f - end.f,
			s: tip.s + gone.end.s - end.s,
			u: tip.u + gone.end.u - end.u,
		};
	}
	return gone;
};
// How far his hand and his elbow go, for them to be there.
const offTo = (arm: Limb, end: V3, mid: V3, any = false): ArmOff => {
	const l = armGone(arm, end, 0, any);
	lined(l.root, l.mid, l.end);
	const { of, os, ou } = LINE;
	lined(l.root, mid, l.end);
	const { kf, ks, ku, of: pf, os: ps, ou: pu } = LINE;
	const on = of * pf + os * ps + ou * pu;
	const by =
		kf * (os * pu - ou * ps) +
		ks * (ou * pf - of * pu) +
		ku * (of * ps - os * pf);
	const a = Math.atan2(by, on);
	const bent = of * of + os * os + ou * ou;
	const w =
		smooth01((Math.PI - Math.abs(a)) / ROUND_EITHER) *
		(bent / (bent + ROUND_BENT ** 2));
	return [a * w * ROUND, 0, 0, end.f, end.s, end.u];
};
// His elbow goes round no further than so many times as far as his arm was in
// the other man, and the less the more the way out of him is straight across
// the way it goes round: then there is as good a way out either side, and it
// was the one and, a frame later, the other.
const ROUND_DEEP = 3;
// (The way his elbow goes round the line of his arm.)
const roundOf = (S: Pt3, M: Pt3, E: Pt3): Pt3 => {
	const kx = E.x - S.x;
	const ky = E.y - S.y;
	const kz = E.z - S.z;
	const mx = M.x - S.x;
	const my = M.y - S.y;
	const mz = M.z - S.z;
	const x = ky * mz - kz * my;
	const y = kz * mx - kx * mz;
	const z = kx * my - ky * mx;
	const n = Math.hypot(x, y, z) || 1e-6;
	return { x: x / n, y: y / n, z: z / n };
};
type Mutable<T> = { -readonly [K in keyof T]: T[K] };
// STOPPED BY THEM, NOT TURNED BACK (see outOfThem): where his arm was a frame ago (`last`,
// of him as he was then), and where a man was.
type Was = {
	him: Stood;
	last: Limb;
	them: (T: Torso) => Torso | undefined;
	// (How far he is held from where his arm is to be: none to all of the way to
	// letting it go round the other side.)
	lets: number;
};
// (Which way out of a man a place along his arm goes, `ws` to `wt` of it his shoulder,
// elbow, wrist and fingertips: the nearest way, and the deeper in him the more the way it
// came into him. Held too far off, over to where it is to be after all: `dx`, `dy`, as it
// would be told from now alone.)
const WAY_OUT = { x: 0, y: 0 };
const wayOut = (
	was: Was,
	before: Torso,
	T: Torso,
	ws: number,
	wm: number,
	we: number,
	wt: number,
	x: number,
	y: number,
	z: number,
	ox: number,
	oy: number,
	dx: number,
	dy: number,
): void => {
	const { st } = was.him;
	const { root, mid, end } = was.last;
	const tip = was.last.tip ?? end;
	const f = root.f * ws + mid.f * wm + end.f * we + tip.f * wt;
	const s = root.s * ws + mid.s * wm + end.s * we + tip.s * wt;
	const u = root.u * ws + mid.u * wm + end.u * we + tip.u * wt;
	const c = Math.cos(st.yaw);
	const sn = Math.sin(st.yaw);
	const { a, b } = before;
	const v = Math.max(0, Math.min(1, (st.z + u - a.z) / (b.z - a.z || 1e-9)));
	const cx = st.x + f * c + s * sn - a.x - (b.x - a.x) * v;
	const cy = st.y + f * sn - s * c - a.y - (b.y - a.y) * v;
	const near = smooth01(outFrom(T, x, y, z));
	const from = ((1 - was.lets) * (1 - near)) / (Math.hypot(cx, cy) || 1e-6);
	const now = ((1 - was.lets) * near) / (Math.hypot(ox, oy) || 1e-6);
	const over = was.lets / (Math.hypot(dx, dy) || 1e-6);
	WAY_OUT.x = cx * from + ox * now + dx * over;
	WAY_OUT.y = cy * from + oy * now + dy * over;
};
export const armOff = (
	st: PlayerState,
	arm: Limb,
	them: readonly Torso[],
	own: Torso,
	free: number,
	was?: Was,
): ArmOff | undefined => {
	const c = Math.cos(st.yaw);
	const sn = Math.sin(st.yaw);
	const S = bodyPoint(st, arm.root);
	const M = bodyPoint(st, arm.mid);
	const E = bodyPoint(st, arm.end);
	const tip = arm.tip ? bodyPoint(st, arm.tip) : E;
	const tx = tip.x - E.x;
	const ty = tip.y - E.y;
	const tz = tip.z - E.z;
	const A = Math.hypot(M.x - S.x, M.y - S.y, M.z - S.z);
	const B = Math.hypot(E.x - M.x, E.y - M.y, E.z - M.z);
	// (Only those his arm could get to.)
	const long = A + B + Math.hypot(tx, ty, tz);
	const by = them.filter((T) => {
		const far = Math.max(T.wa, T.wb) * REACH_OUT + long;
		const hx = (T.a.x + T.b.x) / 2 - S.x;
		const hy = (T.a.y + T.b.y) / 2 - S.y;
		return hx * hx + hy * hy < far * far;
	});
	if (by.length === 0) {
		return undefined;
	}
	const least = leastReach(A, B);
	let mx = M.x;
	let my = M.y;
	let mz = M.z;
	let ex = E.x;
	let ey = E.y;
	let ez = E.z;
	// (Where a place along his arm is now - see ALONG.)
	let x = 0;
	let y = 0;
	let z = 0;
	const at = (k: number, wm: number, we: number) => {
		const ws = k < 1 ? 1 - k : 0;
		const wt = k > 2 ? k - 2 : 0;
		x = S.x * ws + mx * wm + ex * we + tx * wt;
		y = S.y * ws + my * wm + ey * we + ty * wt;
		z = S.z * ws + mz * wm + ez * we + tz * wt;
	};
	// (How much of it his elbow and his hand each carry.)
	let wm = 0;
	let we = 0;
	let share = 0;
	const push = (dx: number, dy: number, far: number) => {
		const w = far / share;
		mx += dx * w * wm;
		my += dy * w * wm;
		ex += dx * w * we * free;
		ey += dy * w * we * free;
	};
	let moved = false;
	// (How far in him it was to begin with, and how much of the way out of him
	// is the way his elbow goes round.)
	const round = roundOf(S, M, E);
	let deep = 0;
	let way = 0;
	let mine: ReturnType<typeof offOwn> | undefined;
	for (let go = 0; go < GOES; go++) {
		let any = false;
		for (let i = 0; i < ALONG.length; i++) {
			const [k, out] = ALONG[i]!;
			wm = k < 1 ? k : k < 2 ? 2 - k : 0;
			we = k <= 1 ? 0 : k < 2 ? k - 1 : 1;
			share = wm * wm + we * we * free;
			if (share < 1e-6) {
				continue;
			}
			// (Not into himself, either, further than it was.)
			if (mine && k >= 1) {
				at(k, wm, we);
				const was = mine.was[i]!;
				if (outFrom(own, x, y, z) < was - 0.01) {
					any = true;
					const { dx, dy } = mine;
					push(dx, dy, levelOut(own, x, y, z, dx, dy, was));
				}
			}
			for (let b = 0; b < by.length; b++) {
				const T = by[b]!;
				at(k, wm, we);
				if (outFrom(T, x, y, z) >= out) {
					continue;
				}
				// Out of him the way it is off his spine already, and
				// more so the way his own shoulder is.
				const u = Math.max(
					0,
					Math.min(1, (z - T.a.z) / (T.b.z - T.a.z || 1e-9)),
				);
				const qx = T.a.x + (T.b.x - T.a.x) * u;
				const qy = T.a.y + (T.b.y - T.a.y) * u;
				const near = Math.hypot(S.x - qx, S.y - qy) || 1e-6;
				let dx = (x - qx) / T.wb + ((S.x - qx) / near) * OWN_SIDE;
				let dy = (y - qy) / T.wb + ((S.y - qy) / near) * OWN_SIDE;
				const before = was?.them(T);
				if (was && before) {
					const ws = k < 1 ? 1 - k : 0;
					const wt = k > 2 ? k - 2 : 0;
					wayOut(
						was,
						before,
						T,
						ws,
						wm,
						we - wt,
						wt,
						x,
						y,
						z,
						x - qx,
						y - qy,
						dx,
						dy,
					);
					dx = WAY_OUT.x;
					dy = WAY_OUT.y;
				}
				const n = Math.hypot(dx, dy) || 1e-6;
				dx /= n;
				dy /= n;
				const far = levelOut(T, x, y, z, dx, dy, out + 0.01);
				if (far <= 0) {
					continue;
				}
				any = true;
				if (go === 0 && far > deep) {
					deep = far;
					way = Math.abs(dx * round.x + dy * round.y);
				}
				push(dx, dy, far);
			}
		}
		if (!any) {
			break;
		}
		moved = true;
		mine ??= offOwn(own, S, M, E, tx, ty, tz);
		// Each bone its own length: his hand no further than his arm
		// reaches nor nearer than it folds, his elbow between the two.
		let rx = ex - S.x;
		let ry = ey - S.y;
		let rz = ez - S.z;
		let r = Math.hypot(rx, ry, rz) || 1e-6;
		const to = Math.max(least, Math.min((A + B) * 0.999, r));
		if (free > 0 && to !== r) {
			const k = to / r;
			rx *= k;
			ry *= k;
			rz *= k;
			r = to;
			ex = S.x + rx;
			ey = S.y + ry;
			ez = S.z + rz;
		}
		const mid = (A * A - B * B + r * r) / (2 * r);
		const h = Math.sqrt(Math.max(0, A * A - mid * mid));
		rx /= r;
		ry /= r;
		rz /= r;
		let ox = mx - S.x;
		let oy = my - S.y;
		let oz = mz - S.z;
		const on = ox * rx + oy * ry + oz * rz;
		ox -= rx * on;
		oy -= ry * on;
		oz -= rz * on;
		const o = Math.hypot(ox, oy, oz) || 1e-6;
		mx = S.x + rx * mid + (ox / o) * h;
		my = S.y + ry * mid + (oy / o) * h;
		mz = S.z + rz * mid + (oz / o) * h;
	}
	if (!moved) {
		return undefined;
	}
	const m0 = mx - M.x;
	const m1 = my - M.y;
	// (Stopped by him, a hand on the ball goes with the ball.)
	const goes = was ? free : 1;
	const e0 = (ex - E.x) * goes;
	const e1 = (ey - E.y) * goes;
	const { mid } = arm;
	const [round0, ...rest] = offTo(
		arm,
		{ f: e0 * c + e1 * sn, s: e0 * sn - e1 * c, u: (ez - E.z) * goes },
		{
			f: mid.f + m0 * c + m1 * sn,
			s: mid.s + m0 * sn - m1 * c,
			u: mid.u + mz - M.z,
		},
		was !== undefined,
	);
	if (was) {
		return [round0, ...rest];
	}
	const most = ROUND_DEEP * deep * way || 1e-6;
	return [round0 / Math.hypot(1, round0 / most), ...rest];
};
// How much an arm's elbow is out from the line of it (shoulder to wrist) the
// same way as another's: all, about the same way; none, a quarter of the way
// round from it and on.
const elbowOut = (l: Limb): [number, number, number] => {
	const f = l.end.f - l.root.f;
	const s = l.end.s - l.root.s;
	const u = l.end.u - l.root.u;
	const mf = l.mid.f - l.root.f;
	const ms = l.mid.s - l.root.s;
	const mu = l.mid.u - l.root.u;
	const k = (mf * f + ms * s + mu * u) / (f * f + s * s + u * u || 1e-9);
	const x = mf - f * k;
	const y = ms - s * k;
	const z = mu - u * k;
	const n = Math.hypot(x, y, z) || 1e-9;
	return [x / n, y / n, z / n];
};
const sameSide = (a: Limb, b: Limb): number => {
	const p = elbowOut(a);
	const q = elbowOut(b);
	return smooth01((p[0] * q[0] + p[1] * q[1] + p[2] * q[2]) / 0.7);
};

// (Drawn back further than the mean of the steps either side has it: the
// mean of where he is in the man and where he isn't is half way out of him,
// and what is still in him is taken out at the moment - see keptOffBy - the
// less it moves the hand there, the better. Twice as far: what a mean of
// three of three leaves of a swing past somebody.)
const AHEAD_MORE = 2;
// A HAND ON THE MAN HE IS UP AGAINST (see press.ts). His weight on a man, a
// hand of his by the man's body, not doing anything else, is on him - a
// forearm in his back, a hand on his hip - not held in the air a few inches
// off him: brought onto the nearest of him, level, as much as he is up
// against him, all of the way from this near (feet, off his surface), none
// of it from that much further. Between the man's hips and his shoulders
// only: a hand up for the ball is up for the ball.
const ONTO_ALL = 0.8;
const ONTO_NONE = 1.6;
const ONTO_LOW = 0.35;
const ontoHim = (
	st: PlayerState,
	arm: Limb,
	them: readonly Torso[],
	free: number,
): ArmOff | undefined => {
	const on = st.against;
	if (!on || free <= 0) {
		return undefined;
	}
	const much = Math.min(1, Math.hypot(on[0], on[1]));
	if (much < 0.05) {
		return undefined;
	}
	// (Whichever of them is that way from him.)
	let T: Torso | undefined;
	let best = 0.5;
	for (const q of them) {
		const dx = q.a.x - st.x;
		const dy = q.a.y - st.y;
		const d = Math.hypot(dx, dy) || 1e-6;
		const k = (dx * on[0] + dy * on[1]) / (d * much) - d * 0.1;
		if (k > best) {
			best = k;
			T = q;
		}
	}
	if (!T) {
		return undefined;
	}
	const tip = arm.tip ?? arm.end;
	const h = bodyPoint(st, {
		f: (arm.end.f + tip.f) / 2,
		s: (arm.end.s + tip.s) / 2,
		u: (arm.end.u + tip.u) / 2,
	});
	const high = smooth01((T.b.z + ONTO_LOW - h.z) / ONTO_LOW);
	const low = smooth01((h.z - T.a.z + 2 * ONTO_LOW) / ONTO_LOW);
	if (high * low <= 0) {
		return undefined;
	}
	const u = Math.max(0, Math.min(1, (h.z - T.a.z) / (T.b.z - T.a.z || 1e-9)));
	const dx = T.a.x + (T.b.x - T.a.x) * u - h.x;
	const dy = T.a.y + (T.b.y - T.a.y) * u - h.y;
	const d = Math.hypot(dx, dy);
	const out = outFrom(T, h.x, h.y, T.a.z + (T.b.z - T.a.z) * u);
	if (out <= 1 || d < 1e-6) {
		return undefined;
	}
	const gap = d * (1 - 1 / out);
	const go =
		gap *
		much *
		free *
		high *
		low *
		(1 - smooth01((gap - ONTO_ALL) / (ONTO_NONE - ONTO_ALL)));
	if (go < 1e-3) {
		return undefined;
	}
	const c = Math.cos(st.yaw);
	const sn = Math.sin(st.yaw);
	// (Eased, it is taken AHEAD_MORE on - into him, for a hand going onto
	// him; and his elbow goes with it, half as far.)
	const x = ((dx / d) * go) / AHEAD_MORE;
	const y = ((dy / d) * go) / AHEAD_MORE;
	const f = x * c + y * sn;
	const s = x * sn - y * c;
	return [0, 0, 0, f, s, 0];
};
const offLen = (v: ArrayLike<number>, i = 0) =>
	Math.hypot(v[i]!, v[i + 1]!, v[i + 2]!) +
	Math.hypot(v[i + 3]!, v[i + 4]!, v[i + 5]!);
// His arm with its elbow and hand gone that far (`k` times it).
const armWith = (arm: Limb, v: ArrayLike<number>, i = 0, k = 1): Limb =>
	armGone(
		arm,
		{ f: v[i + 3]! * k, s: v[i + 4]! * k, u: v[i + 5]! * k },
		v[i]! * k,
	);

// HIS OWN BODY IN HIS ARM'S WAY (see ownBody.ts): how far its elbow and hand
// go to be out of him.
const offHimself = (
	S: Solid,
	arm: Limb,
	i: 0 | 1,
	free: number,
	room = 0,
	by = 0,
	head = false,
): ArmOff | undefined => {
	if (!clearsHim(S, arm, i ? 1 : -1, free, room, by, head)) {
		return undefined;
	}
	const c = CLEARED;
	return offTo(
		arm,
		{ f: c.ef - arm.end.f, s: c.es - arm.end.s, u: c.eu - arm.end.u },
		{ f: c.mf, s: c.ms, u: c.mu },
	);
};

// (Each man's skeleton as his pose has it, worked out once a moment for
// whatever asks - see scene.ts.)
export const bonesFor = (bodyFor: (pid: number) => Body) => {
	const bones = new Map<PlayerState, Skeleton>();
	return (q: PlayerState): Skeleton => {
		let sk = bones.get(q);
		if (!sk) {
			sk = skeleton(bodyFor(q.pid), poseOf(q));
			bones.set(q, sk);
		}
		return sk;
	};
};

// (A moment's men, each one's torso worked out once for whatever asks.)
const torsosFor = (
	bodyFor: (pid: number) => Body,
	bonesOf: (q: PlayerState) => Skeleton,
) => {
	const torsos = new Map<PlayerState, Torso>();
	return (q: PlayerState) => {
		let T = torsos.get(q);
		if (!T) {
			T = torsoOf(q, bodyFor(q.pid), bonesOf(q));
			torsos.set(q, T);
		}
		return T;
	};
};
// (Two of them with hold of each other are let be, their arms where that has
// them - but the hands of two men dapping each other up are kept off like
// anybody's, as much as they are not on each other: see embrace.ts.)
const letBe = (anim: AnimName) => EMBRACES.has(anim) && !DAPS.has(anim);
// (The men near him to keep his hands off - none, if he is not to.)
const nearOf = (
	p: PlayerState,
	players: readonly PlayerState[],
	torsoAt: (q: PlayerState) => Torso,
): Torso[] | undefined => {
	if (letBe(p.anim) || offRim(p) <= 0) {
		return undefined;
	}
	const near = players.filter(
		(q) =>
			q !== p &&
			!(p.from && letBe(p.from.anim) && letBe(q.anim)) &&
			Math.hypot(q.x - p.x, q.y - p.y) < NEAR,
	);
	return near.length > 0 ? near.map(torsoAt) : undefined;
};
// (Up on the rim, as much as his hands are on it: those hands are on it.)
const offRim = (p: PlayerState) => 1 - (p.dunk?.grip ?? 0);

// A HAND ON THE MAN HE IS NEAR (see feel.ts), on him as the two of them are
// drawn at `t`: his arm goes to where it lies on the man's body, as much of
// it as he has a hand on him - before any of his arms are kept out of
// anybody.
const NO_HOLD = { lean: 0, knee: 0, nod: 0 } as const;
// (All of it there from this much of his mind on it: a hand is quick to a man,
// and stays on till he is gone.)
const FELT_ALL = 0.35;
// (A hand opens and turns to lie along him before it lands: all the way by
// this much of his arm there. Turned only as his arm came, his fingertips went
// in him first.)
const LAID = 0.55;
// (And comes onto him from off him: this far off still, feet, all of the way
// to go.)
const LAND = 0.5;
const handsOnThem = (
	players: readonly PlayerState[],
	bodyFor: (pid: number) => Body,
	bonesOf: (q: PlayerState) => Skeleton,
	torsoAt: (q: PlayerState) => Torso,
	tl: CourtTimeline,
	t: number,
) => {
	for (const p of players) {
		if (p.hold || p.holding || p.dribble !== undefined) {
			continue;
		}
		const feels = feelsAt(tl, p.pid, t);
		if (!feels) {
			continue;
		}
		const hold: NonNullable<PlayerState["hold"]> = { ...NO_HOLD };
		for (const [k, side] of [
			["R", -1],
			["L", 1],
		] as const) {
			// (With one man in his mind as another goes out of it, his hand goes
			// over from the one to the other.)
			let mind = 0;
			let there = 0;
			for (const f of feels) {
				const q =
					f[k] > 0.01 ? players.find((o) => o.pid === f.pid) : undefined;
				if (!q || EMBRACES.has(q.anim)) {
					continue;
				}
				mind += f[k];
				const sk = bonesOf(p);
				const by0 = byAt(tl, p.pid, f, side, t, bodyFor);
				const root = bodyPoint(p, (k === "R" ? sk.armR : sk.armL).root);
				const on = handOnHim(
					root,
					p.yaw,
					p,
					side,
					torsoAt(q),
					bodyFor(p.pid),
					f.up,
					f.round,
					1,
					by0.over,
					by0.yaw === undefined
						? undefined
						: {
								root: { x: q.x + by0.x, y: q.y + by0.y, z: q.z + by0.z },
								yaw: by0.yaw,
								w: by0.w,
							},
				);
				if (on) {
					const by = f[k] * on.w;
					there += by;
					const had = hold[k];
					hold[k] = had ? handBetween(had, on, by / there) : on;
				}
			}
			const on = hold[k];
			if (on) {
				// (Not the hand up after his shot, till it is down.)
				const up =
					p.follows && k === (p.follows.left ? "L" : "R") ? p.follows.holds : 0;
				on.w = ((smooth01(mind / FELT_ALL) * there) / mind) * (1 - up);
				on.lay = smooth01(on.w / LAID);
				const off = LAND * (1 - on.w);
				on.at = {
					f: on.at.f - on.palm.f * off,
					s: on.at.s - on.palm.s * off,
					u: on.at.u - on.palm.u * off,
				};
				if (on.w < 0.02) {
					delete hold[k];
				}
			}
		}
		if (hold.R || hold.L) {
			holdOnto(p, hold);
		}
	}
};

// For men at one moment: how far each one's hands are drawn back off the
// rest (feet: right, left), each as much as it is kept off them (see
// keptShare) - only men with somebody near them. `ball`: where it is (the
// floor's frame), if it is known.
// (And what it was worked out from: his arms as his pose has them, the men
// near him, his own body, how much each hand is kept off them.)
type Backs = {
	off: readonly number[];
	p: PlayerState;
	arms: readonly [Limb, Limb];
	them: readonly Torso[];
	// (None, nobody near him.)
	own: Torso | undefined;
	free: readonly [number, number];
	// (His bones and his head's turn: his own body, solid - see ownBody.ts.)
	sk: Skeleton;
	look: number;
	bow: number;
};
// (Him solid, for whatever is asking just now.)
const HIM = newSolid();
const backsAmong = (
	players: readonly PlayerState[],
	bodyFor: (pid: number) => Body,
	bonesOf: (q: PlayerState) => Skeleton,
	ball: Pt3 | undefined,
	out: (pid: number, b: Backs) => void,
) => {
	const torsoAt = torsosFor(bodyFor, bonesOf);
	for (const p of players) {
		const them = nearOf(p, players, torsoAt) ?? [];
		// (His arms as drawn - see sculpt.ts build.)
		const body = bodyFor(p.pid);
		const sk = armsDrawn(p, body);
		const arms = [sk.armR, sk.armL] as const;
		const look = neckLook(p);
		const bow = bowed(poseOf(p), sk);
		const S = solidInto(HIM, body, sk, look, bow);
		const own = them.length > 0 ? torsoAt(p) : undefined;
		const share = (i: 0 | 1) =>
			keptShare(p, i ? "L" : "R", bodyPoint(p, arms[i].end), body, ball);
		const free = [share(0), share(1)] as const;
		// (Out of himself first, then out of them.)
		const m = ([0, 1] as const).map((i) => offHimself(S, arms[i], i, free[i]));
		const offOf = (i: 0 | 1) => {
			const arm = m[i] ? armWith(arms[i], m[i]) : arms[i];
			return (
				(own && armOff(p, arm, them, own, free[i])) ??
				ontoHim(p, arm, them, free[i]) ??
				NONE
			);
		};
		out(p.pid, {
			off: [...offOf(0), ...offOf(1)],
			p,
			arms,
			them,
			own,
			free,
			sk,
			look,
			bow,
		});
	}
};

// (Each man's steps kept - as far round a frame as it reads them, and a
// few over: see evaluate.ts STEPS_KEPT.)
const STEPS_KEPT = 64;
const NO_BACK: readonly number[] = [...NONE, ...NONE];
const backSteps = new WeakMap<CourtTimeline, Map<number, Map<number, Backs>>>();
// How far everybody's hands are drawn back at a step (h, ms) - the men
// with somebody near them where they stand only (nobody's pose worked out
// to find that out), each as the step has him (see evaluate.ts evalStep).
const backsAtStep = (
	tl: CourtTimeline,
	h: number,
	bodyFor: (pid: number) => Body,
): Map<number, Backs> => {
	let steps = backSteps.get(tl);
	if (!steps) {
		steps = new Map();
		backSteps.set(tl, steps);
	}
	let r = steps.get(h);
	if (r) {
		return r;
	}
	r = new Map();
	const spots = standingNear(tl, h);
	if (spots.length > 0) {
		const players = spots
			.map((p) => evalStep(tl, p.pid, h))
			.filter((st) => st.shown)
			.map((st) => withBody(st, bodyFor(st.pid)));
		const got = r;
		backsAmong(players, bodyFor, bonesFor(bodyFor), undefined, (pid, b) => {
			got.set(pid, b);
		});
	}
	keepIn(steps, h, r, STEPS_KEPT);
	return r;
};
// HIS OWN BODY IN HIS ARM'S WAY BETWEEN ONE STEP AND THE NEXT: a running man's
// hand goes by his hip and is gone in half a step, out of him at the one and
// out of him at the other. So his arms are looked at on their way from the one
// to the other, too, all of him part way with them.
const PASSING = [0, 0.5] as const;
// (The further his hand goes in the step, the wider of him it goes by: this
// much of it, no more than so far, feet - his hips and his thighs swing too,
// and the steps have them only so nearly.)
const WIDER = 0.25;
const WIDER_MOST = 0.12;
// (And out to his own side, not by the nearest way, all of it by this far.)
const BY_ALL = 0.5;
const newLimb = (): Limb & { tip: V3 } => ({
	root: { f: 0, s: 0, u: 0 },
	mid: { f: 0, s: 0, u: 0 },
	end: { f: 0, s: 0, u: 0 },
	tip: { f: 0, s: 0, u: 0 },
});
// (Him on his way from the one to the other: written over each time.)
const ON_THE_WAY = {
	pelvis: { f: 0, s: 0, u: 0 },
	chest: { f: 0, s: 0, u: 0 },
	head: { f: 0, s: 0, u: 0 },
	legR: newLimb(),
	legL: newLimb(),
	armR: newLimb(),
	armL: newLimb(),
};
const partWay = (o: V3, a: V3, b: V3, w: number) => {
	o.f = a.f + (b.f - a.f) * w;
	o.s = a.s + (b.s - a.s) * w;
	o.u = a.u + (b.u - a.u) * w;
};
const limbPartWay = (
	o: Limb & { tip: V3 },
	a: Limb,
	b: Limb,
	w: number,
	tip: boolean,
) => {
	partWay(o.root, a.root, b.root, w);
	partWay(o.mid, a.mid, b.mid, w);
	partWay(o.end, a.end, b.end, w);
	if (tip) {
		partWay(o.tip, a.tip ?? a.end, b.tip ?? b.end, w);
	}
};
const passings = new WeakMap<Backs, { to: Backs; by: readonly number[] }>();
const passing = (
	a: Backs | undefined,
	b: Backs | undefined,
	bodyFor: (pid: number) => Body,
): readonly number[] => {
	if (!a || !b) {
		return NO_BACK;
	}
	const had = passings.get(a);
	if (had?.to === b) {
		return had.by;
	}
	let by: number[] | undefined;
	const goes = ([0, 1] as const).map((i) => {
		const p = a.arms[i].end;
		const q = b.arms[i].end;
		return Math.hypot(p.f - q.f, p.s - q.s, p.u - q.u);
	});
	for (const w of PASSING) {
		const sk = ON_THE_WAY;
		partWay(sk.pelvis, a.sk.pelvis, b.sk.pelvis, w);
		partWay(sk.chest, a.sk.chest, b.sk.chest, w);
		partWay(sk.head, a.sk.head, b.sk.head, w);
		limbPartWay(sk.legR, a.sk.legR, b.sk.legR, w, false);
		limbPartWay(sk.legL, a.sk.legL, b.sk.legL, w, false);
		limbPartWay(sk.armR, a.sk.armR, b.sk.armR, w, true);
		limbPartWay(sk.armL, a.sk.armL, b.sk.armL, w, true);
		const S = solidInto(
			HIM,
			bodyFor(a.p.pid),
			sk,
			a.look + (b.look - a.look) * w,
			a.bow + (b.bow - a.bow) * w,
		);
		for (const i of [0, 1] as const) {
			const off = offHimself(
				S,
				i ? sk.armL : sk.armR,
				i,
				a.free[i] + (b.free[i] - a.free[i]) * w,
				Math.min(WIDER_MOST, WIDER * goes[i]!),
				Math.min(1, goes[i]! / BY_ALL),
			);
			if (off && offLen(off) > (by ? offLen(by, i * 6) : 0)) {
				by ??= [...NO_BACK];
				for (let k = 0; k < 6; k++) {
					by[i * 6 + k] = off[k]!;
				}
			}
		}
	}
	const out = by ?? NO_BACK;
	passings.set(a, { to: b, by: out });
	return out;
};
// Each arm at a step: the furthest of it and those either side - out of the
// others, and out of himself.
const mostWorked = (
	tl: CourtTimeline,
	pid: number,
	h: number,
	bodyFor: (pid: number) => Body,
): readonly number[] => {
	const was = backsAtStep(tl, h - ROOM_STEP, bodyFor).get(pid);
	const now = backsAtStep(tl, h, bodyFor).get(pid);
	const next = backsAtStep(tl, h + ROOM_STEP, bodyFor).get(pid);
	const by = furthest(
		furthest(undefined, was?.off, now?.off, next?.off, 1),
		passing(was, now, bodyFor),
		passing(now, next, bodyFor),
		undefined,
		1 / AHEAD_MORE,
	);
	return by ?? NO_BACK;
};
// (Each arm's furthest of those three, so much of it, onto `by`.)
const furthest = (
	by: number[] | undefined,
	a: readonly number[] | undefined,
	b: readonly number[] | undefined,
	c: readonly number[] | undefined,
	k0: number,
): number[] | undefined => {
	let out = by;
	for (let arm = 0; arm < 12; arm += 6) {
		let far = a ? offLen(a, arm) : 0;
		let most = far > 0 ? a : undefined;
		const nb = b ? offLen(b, arm) : 0;
		if (nb > far) {
			far = nb;
			most = b;
		}
		if (c && offLen(c, arm) > far) {
			most = c;
		}
		if (most) {
			out ??= [...NO_BACK];
			for (let k = arm; k < arm + 6; k++) {
				out[k]! += most[k]! * k0;
			}
		}
	}
	return out;
};
// (Kept a few steps: the look at a step asks for it and for those either side, so
// each was worked out three times over.)
const MOSTS_KEPT = 8;
const mosts = new WeakMap<
	CourtTimeline,
	Map<number, Map<number, readonly number[]>>
>();
const mostAtStep = (
	tl: CourtTimeline,
	pid: number,
	h: number,
	bodyFor: (pid: number) => Body,
): readonly number[] => {
	let all = mosts.get(tl);
	if (!all) {
		all = new Map();
		mosts.set(tl, all);
	}
	let mine = all.get(pid);
	if (!mine) {
		mine = new Map();
		all.set(pid, mine);
	}
	let by = mine.get(h);
	if (!by) {
		by = mostWorked(tl, pid, h, bodyFor);
		keepIn(mine, h, by, MOSTS_KEPT);
	}
	return by;
};
// THAT, AND CLEAR OF HIM. The mean of a step and those either side is not
// where any of them had his arm: in the man still, where he swings it past
// him quicker than the steps go by, or the men round him change - and what
// was left was taken out a frame at a time, feet of it, his elbow thrown
// round the man and back. So his arm is looked at again where the mean of
// them has it at the step, and what is still in anybody added on (and more:
// the mean of these is not each of them either) - the furthest of a step
// and those either side again, or it is let back into him just before and
// just after.
const STILL_IN = 1.6;
type Look = { mean: readonly number[]; still: readonly number[] };
const looks = new WeakMap<CourtTimeline, Map<number, Map<number, Look>>>();
const NO_LOOK: Look = { mean: NO_BACK, still: NO_BACK };
const lookAtStep = (
	tl: CourtTimeline,
	pid: number,
	h: number,
	bodyFor: (pid: number) => Body,
): Look => {
	let all = looks.get(tl);
	if (!all) {
		all = new Map();
		looks.set(tl, all);
	}
	let mine = all.get(pid);
	if (!mine) {
		mine = new Map();
		all.set(pid, mine);
	}
	const had = mine.get(h);
	if (had) {
		return had;
	}
	const a = mostAtStep(tl, pid, h - ROOM_STEP, bodyFor);
	const b = mostAtStep(tl, pid, h, bodyFor);
	const c = mostAtStep(tl, pid, h + ROOM_STEP, bodyFor);
	let out = NO_LOOK;
	if (a !== NO_BACK || b !== NO_BACK || c !== NO_BACK) {
		const mean = b.map((x, k) => (x + a[k]! + c[k]!) / 3);
		let still: number[] | undefined;
		const was = backsAtStep(tl, h, bodyFor).get(pid);
		if (was) {
			solidInto(HIM, bodyFor(pid), was.sk, was.look, was.bow);
			for (const i of [0, 1] as const) {
				const so = armWith(was.arms[i], mean, i * 6, AHEAD_MORE);
				const mine = offHimself(HIM, so, i, was.free[i]);
				const more =
					was.own &&
					armOff(
						was.p,
						mine ? armWith(so, mine) : so,
						was.them,
						was.own,
						was.free[i],
					);
				if (more || mine) {
					// (Put back against his own body by a man up on him, there is
					// nowhere for his arm to go but round behind him: left there.)
					const his = 1 - smooth01((offLen(was.off, i * 6) - 0.2) / 0.6);
					const by = NONE.map(
						(_, k) => (more?.[k] ?? 0) * STILL_IN + (mine?.[k] ?? 0) * his,
					);
					// (But never through his own face.)
					const face =
						his < 1
							? offHimself(HIM, armWith(so, by), i, was.free[i], 0, 0, true)
							: undefined;
					still ??= [...NO_BACK];
					for (let k = 0; k < 6; k++) {
						still[i * 6 + k] =
							(by[k]! + (face?.[k] ?? 0) * (1 - his)) / AHEAD_MORE;
					}
				}
			}
		}
		out = { mean, still: still ?? NO_BACK };
	}
	keepIn(mine, h, out, STEPS_KEPT);
	return out;
};
// (Each arm's: the furthest still in of a step and those either side.)
const clearAtStep = (
	tl: CourtTimeline,
	pid: number,
	h: number,
	bodyFor: (pid: number) => Body,
): readonly number[] => {
	const { mean, still: now } = lookAtStep(tl, pid, h, bodyFor);
	const { still: was } = lookAtStep(tl, pid, h - ROOM_STEP, bodyFor);
	const { still: next } = lookAtStep(tl, pid, h + ROOM_STEP, bodyFor);
	if (
		mean === NO_BACK &&
		now === NO_BACK &&
		was === NO_BACK &&
		next === NO_BACK
	) {
		return mean;
	}
	const by = [...mean];
	for (let arm = 0; arm < 12; arm += 6) {
		// (On the ball at a step or the one either side, his hand stays with it:
		// it is not feet off to the side the moment the ball leaves it.)
		let free = 1;
		for (let x = h - ROOM_STEP; x <= h + ROOM_STEP; x += ROOM_STEP) {
			const at = backsAtStep(tl, x, bodyFor).get(pid);
			free = Math.min(free, at ? at.free[arm ? 1 : 0] : 1);
		}
		let most = NO_BACK;
		if (offLen(now, arm) > offLen(most, arm)) {
			most = now;
		}
		if (offLen(was, arm) > offLen(most, arm)) {
			most = was;
		}
		if (offLen(next, arm) > offLen(most, arm)) {
			most = next;
		}
		for (let k = arm; k < arm + 6; k++) {
			by[k] = (by[k]! + most[k]!) * (k < arm + 3 ? 1 : free);
		}
	}
	return by;
};
// A STEP WORKED OUT AHEAD, from everybody as the front has them (see evaluate.ts
// THE FRONT): each man with somebody near him at step `h` as the step has him,
// a few of them a piece, then the step from them - done between frames (see
// courtFrames.ts stepSoon, scene.ts cutAhead), the frame that gets there finds
// it there already.
const MEN_EACH = 3;
export const handsOffAhead = (
	tl: CourtTimeline,
	h: number,
	bodyFor: (pid: number) => Body,
): (() => void)[] => {
	if (backSteps.get(tl)?.has(h)) {
		return [];
	}
	const spots = standingNear(tl, h);
	return [
		...Array.from(
			{ length: Math.ceil(spots.length / MEN_EACH) },
			(_, i) => () => {
				inOnePicture(() => {
					for (const p of spots.slice(i * MEN_EACH, (i + 1) * MEN_EACH)) {
						evalStep(tl, p.pid, h);
					}
				});
			},
		),
		() => {
			inOnePicture(() => backsAtStep(tl, h, bodyFor));
		},
	];
};
// OVER HIS ARM. A hand on a man lies on top of whatever arm of his is there (see
// feel.ts overHim) - and the man's arm comes and goes, swings by under it as he
// runs: so how far over it goes is worked out every step, the two of them as
// they are at the step, the most of it and those either side, the mean of that
// and those either side, and eased between: his hand is up off the man before
// his arm gets there, and comes down on him after it.
// AND HOW HE STANDS BY HIM, the same: his shoulder off the man, and the way he
// faces. Where a hand goes on a man is told from those, and told from them as
// they are at the moment - his shoulder swung on in a stride, a body turned by a
// step - it slid across the man and back between one frame and the next.
type By = {
	over: number;
	x: number;
	y: number;
	z: number;
	// How much of his arm gets to him.
	w: number;
	// (None: the two of them not near each other at that step.)
	yaw?: number;
};
const APART: By = { over: 0, x: 0, y: 0, z: 0, w: 0 };
const overs = new WeakMap<CourtTimeline, Map<number, Map<string, By>>>();
const byAtStep = (
	tl: CourtTimeline,
	pid: number,
	f: Feel,
	side: 1 | -1,
	h: number,
	bodyFor: (pid: number) => Body,
): By => {
	let steps = overs.get(tl);
	if (!steps) {
		steps = new Map();
		overs.set(tl, steps);
	}
	let step = steps.get(h);
	if (!step) {
		step = new Map();
		keepIn(steps, h, step, STEPS_KEPT);
	}
	const key = `${pid} ${f.pid} ${side}`;
	let by = step.get(key);
	if (!by) {
		by = APART;
		const all = backsAtStep(tl, h, bodyFor);
		const me = all.get(pid);
		const him = all.get(f.pid);
		if (me && him) {
			const body = bodyFor(f.pid);
			const { yaw } = me.p;
			const root = bodyPoint(me.p, me.arms[side === 1 ? 1 : 0].root);
			const T = torsoOf(him.p, body, him.sk);
			const mine = bodyFor(pid);
			const over = overHim(
				root,
				yaw,
				side,
				T,
				mine,
				f.up,
				f.round,
				rodsOf(
					him.arms.map((l) => [
						bodyPoint(him.p, l.root),
						bodyPoint(him.p, l.mid),
						bodyPoint(him.p, l.end),
					]),
					body.H / TALL,
				),
			);
			const on = handOnHim(root, yaw, me.p, side, T, mine, f.up, f.round, 1);
			by = {
				over: Math.min(OVER_MOST, over),
				x: root.x - him.p.x,
				y: root.y - him.p.y,
				z: root.z - him.p.z,
				w: on
					? on.w *
						wayOpen(
							root,
							bodyPoint(me.p, on.at),
							[...all].flatMap(([q, { own }]) =>
								q === pid || q === f.pid || !own ? [] : [own],
							),
						)
					: 0,
				yaw,
			};
		}
		step.set(key, by);
	}
	return by;
};
// (No further off him than this, feet: past that, it is not on him at all.)
const OVER_MOST = 0.6;
// (The man those arms were made for.)
const TALL = 7.06;
const byAt = (
	tl: CourtTimeline,
	pid: number,
	f: Feel,
	side: 1 | -1,
	t: number,
	bodyFor: (pid: number) => Body,
): By => {
	const g = stepOf(t);
	const u = (t - g) / ROOM_STEP;
	const at = [-3, -2, -1, 0, 1, 2, 3, 4].map((k) =>
		byAtStep(tl, pid, f, side, g + k * ROOM_STEP, bodyFor),
	);
	const eased = (of: (k: number) => number) => {
		const mean = (k: number) => (of(k - 1) + of(k) + of(k + 1)) / 3;
		return curveThrough(mean(2), mean(3), mean(4), mean(5), u);
	};
	const over = Math.max(
		0,
		eased((k) => Math.max(at[k - 1]!.over, at[k]!.over, at[k + 1]!.over)),
	);
	// (At a step they were not near each other, as at the nearest they were; his
	// turn from the one to the next the short way round.)
	let near = [3, 4, 2, 5, 1, 6].find((k) => at[k]!.yaw !== undefined);
	if (near === undefined) {
		return { ...APART, over };
	}
	// (Not near each other at a step, no hand on him there.)
	const at0 = [...at];
	const by: (By & { yaw: number })[] = [];
	const put = (k: number, last: number) => {
		const to = at[k]!.yaw === undefined ? at[last]! : at[k]!;
		const was = by[last]?.yaw ?? to.yaw!;
		const turn = to.yaw! - was;
		by[k] = {
			...to,
			yaw: was + turn - 2 * Math.PI * Math.round(turn / (2 * Math.PI)),
		};
		at[k] = to;
	};
	put(near, near);
	for (let k = near - 1; k >= 1; k--) {
		put(k, k + 1);
	}
	for (; near < 6; near++) {
		put(near + 1, near);
	}
	return {
		over,
		x: eased((k) => by[k]!.x),
		y: eased((k) => by[k]!.y),
		z: eased((k) => by[k]!.z),
		yaw: eased((k) => by[k]!.yaw),
		w: Math.max(
			0,
			Math.min(
				1,
				eased((k) => at0[k]!.w),
			),
		),
	};
};
// (Each man's means for a step - see stepMeans: kept, worked out once a
// step; none, nobody near him all through it.)
const backCurves = new WeakMap<
	CourtTimeline,
	Map<number, Map<number, Float64Array | null>>
>();
const curveOf = (
	tl: CourtTimeline,
	pid: number,
	g: number,
	bodyFor: (pid: number) => Body,
): Float64Array | null => {
	let all = backCurves.get(tl);
	if (!all) {
		all = new Map();
		backCurves.set(tl, all);
	}
	let mine = all.get(pid);
	if (!mine) {
		mine = new Map();
		all.set(pid, mine);
	}
	const had = mine.get(g);
	if (had !== undefined) {
		return had;
	}
	const m = stepMeans(12, g, (h) => clearAtStep(tl, pid, h, bodyFor));
	const out = m.some((x) => x !== 0) ? m : null;
	keepIn(mine, g, out, STEPS_KEPT);
	return out;
};
// HOW QUICK HIS HANDS GO, told from the steps round a moment: across the floor
// (feet a second: x, y, z), and by his own body. A hand on its way by a thing is
// in it for a frame or two - and taken out of it for just those, it went out to
// the side and back in thirty milliseconds, as no hand does. So as much is done of
// it - out of himself, or two men's arms out of each other - as a hand going by
// that quick could do.
type Goes = {
	hands: readonly [Pt3, Pt3];
	own: readonly [number, number];
};
// (Where all that is told of him is at a step, one after another: each hand on
// the floor, each by his body. Kept: four steps' go into every frame.)
const spotsOf = new WeakMap<Backs, Float64Array>();
const spotsAt = (b: Backs): Float64Array => {
	let at = spotsOf.get(b);
	if (!at) {
		at = new Float64Array(12);
		for (let i = 0; i < 2; i++) {
			const h = b.arms[i]!.end;
			const on = bodyPoint(b.p, h);
			at[i * 3] = on.x;
			at[i * 3 + 1] = on.y;
			at[i * 3 + 2] = on.z;
			at[i * 3 + 6] = h.f;
			at[i * 3 + 7] = h.s;
			at[i * 3 + 8] = h.u;
		}
		spotsOf.set(b, at);
	}
	return at;
};
const PACE = new Float64Array(12);
// (`steps`: the step before the one it is in, that one and the two after.)
const goesAt = (
	steps: readonly Map<number, Backs>[],
	pid: number,
	u: number,
): Goes | undefined => {
	const a = steps[0]!.get(pid);
	const b = steps[1]!.get(pid);
	const c = steps[2]!.get(pid);
	const d = steps[3]!.get(pid);
	if (!a || !b || !c || !d) {
		return undefined;
	}
	// (How much of it is from the step before this one, and the one after.)
	const soon = Math.max(0, 0.5 - u);
	const late = Math.max(0, u - 0.5);
	const A = spotsAt(a);
	const B = spotsAt(b);
	const C = spotsAt(c);
	const D = spotsAt(d);
	const v = PACE;
	for (let k = 0; k < v.length; k++) {
		v[k] =
			(((B[k]! - A[k]!) * soon +
				(C[k]! - B[k]!) * (1 - soon - late) +
				(D[k]! - C[k]!) * late) *
				1000) /
			ROOM_STEP;
	}
	return {
		hands: [
			{ x: v[0]!, y: v[1]!, z: v[2]! },
			{ x: v[3]!, y: v[4]!, z: v[5]! },
		],
		own: [Math.hypot(v[6]!, v[7]!, v[8]!), Math.hypot(v[9]!, v[10]!, v[11]!)],
	};
};
// (The share of a move of `far` feet a hand going `v` by his own body makes: no
// more than so far, over the square of that.)
const OWN_BY = 6;
const inTime = (far: number, v: number) =>
	1 / Math.sqrt(1 + ((far * v * v) / OWN_BY) ** 2);
// WHAT THE FRAMES OF THE NEXT STEP READ, for these men, a frame at `t` having
// all of its own: the last of the steps they read worked out (see
// handsOffAhead) - and the one after it, so a frame come late has that much in
// hand - then each man's means for them.
const HANDS_ON = 7;
// (And the first of them, back from the step a frame is in.)
const HANDS_BACK = 5;
export const handsOffNext = (
	tl: CourtTimeline,
	pids: readonly number[],
	t: number,
	bodyFor: (pid: number) => Body,
): (() => void)[] => {
	const g = stepOf(t) + ROOM_STEP;
	return [
		...handsOffAhead(tl, g + HANDS_ON * ROOM_STEP, bodyFor),
		() => {
			meansAhead(tl, pids, g, bodyFor);
		},
	];
};
const meansAhead = (
	tl: CourtTimeline,
	pids: readonly number[],
	g: number,
	bodyFor: (pid: number) => Body,
) => {
	inOnePicture(() => {
		for (const pid of pids) {
			curveOf(tl, pid, g, bodyFor);
		}
	});
};
// All of what the frames from one moment to another read, none of it worked
// out yet.
export const handsOffOver = (
	tl: CourtTimeline,
	pids: readonly number[],
	from: number,
	to: number,
	bodyFor: (pid: number) => Body,
): (() => void)[] => {
	const out: (() => void)[] = [];
	const g0 = stepOf(from);
	const g1 = stepOf(to);
	for (let h = g0 - HANDS_BACK * ROOM_STEP; h < g1 + HANDS_ON * ROOM_STEP;) {
		out.push(...handsOffAhead(tl, h, bodyFor));
		h += ROOM_STEP;
	}
	for (let g = g0; g <= g1; g += ROOM_STEP) {
		out.push(() => {
			meansAhead(tl, pids, g, bodyFor);
		});
	}
	return out;
};

// (How much two hands are gripped, the one in the other.)
const gripped = (
	a: { p: PlayerState; hand: "R" | "L" },
	b: { p: PlayerState; hand: "R" | "L" },
) =>
	a.hand === "R" &&
	b.hand === "R" &&
	CLASPS.has(a.p.anim) &&
	CLASPS.has(b.p.anim)
		? Math.min(a.p.hold?.R?.w ?? 0, b.p.hold?.R?.w ?? 0)
		: 0;

// For a moment: each man's hands kept off the rest (`handsOff` on his
// state, in his own frame). `ball`: where it is, the floor's frame. On a
// timeline (`on`): drawn back as far as eased through the steps either
// side (see AHEAD OF HIM, AND EASED); then, whatever is still in another
// man as they are at the moment, out of him (see keptOffBy) - from there,
// only as far as is left. A hand on the ball as it is now let be.
export const handsOffBodies = (
	players: readonly PlayerState[],
	bodyFor: (pid: number) => Body,
	bonesOf = bonesFor(bodyFor),
	ball?: Pt3,
	on?: { tl: CourtTimeline; t: number },
): void => {
	const torsoAt = torsosFor(bodyFor, bonesOf);
	const g = on ? stepOf(on.t) : 0;
	const u = on ? (on.t - g) / ROOM_STEP : 0;
	const q = HANDS_OFF_STEP;
	if (on) {
		dapsOn(players, bodyFor);
		handsOnThem(players, bodyFor, bonesOf, torsoAt, on.tl, on.t);
	}
	const steps =
		on &&
		[-1, 0, 1, 2].map((k) => backsAtStep(on.tl, g + k * ROOM_STEP, bodyFor));
	const here: (ArmHere & { p: PlayerState; hand: "R" | "L"; arm: Limb })[] = [];
	for (const p of players) {
		const goes = steps && goesAt(steps, p.pid, u);
		if (on) {
			p.easedOff = true;
			p.handPace = goes?.own;
		}
		const rim = offRim(p);
		if (letBe(p.anim) || rim <= 0) {
			continue;
		}
		const m = on ? curveOf(on.tl, p.pid, g, bodyFor) : null;
		// (Not up on the rim at all: there, his hands as the rim has them.)
		const them = rim >= 1 ? nearOf(p, players, torsoAt) : undefined;
		if (!m && !them) {
			continue;
		}
		const body = bodyFor(p.pid);
		const sk = bonesOwn(p, body);
		const off: NonNullable<PlayerState["handsOff"]> = {};
		for (const [i, hand, arm] of [
			[0, "R", sk.armR],
			[1, "L", sk.armL],
		] as const) {
			const w = keptShare(p, hand, bodyPoint(p, arm.end), body, ball);
			// (An arm he has on a man lies on him, not in him: the steps know
			// nothing of it, and have only what is left of it his own way; on its
			// way there it is kept out of him as he is at the moment, less and
			// less as it comes to lie on him.)
			const held = p.hold?.[hand]?.w ?? 0;
			const own = 1 - held;
			const still = 1 - held ** 4;
			const by: number[] = [...NONE];
			if (m) {
				for (let k = 0; k < 6; k++) {
					const at = (i * 6 + k) * 4;
					by[k] =
						curveThrough(m[at]!, m[at + 1]!, m[at + 2]!, m[at + 3]!, u) *
						AHEAD_MORE *
						rim *
						own *
						(k < 3 ? 1 : w);
				}
			}
			const eased = offLen(by) > 1e-3;
			// What is left in him, out of him.
			const so = eased ? armWith(arm, by) : arm;
			const more = them ? armOff(p, so, them, torsoAt(p), w) : undefined;
			const far = more
				? Math.max(Math.abs(more[0]), Math.hypot(more[3], more[4], more[5]))
				: 0;
			const all = more
				? 1 - smooth01((far - LEFT_ALL - held * LEFT_HELD) / LEFT_NONE)
				: 0;
			const mw = still * all;
			// (His elbow on round the way it is going, not over to the other
			// side of his arm: up against a man, there is as good a way out
			// either side, and it would be the one and then the other. And all of
			// it, his hand on the man or not: that stays where it is.)
			const ew = more && all > 0 ? all * sameSide(so, armWith(so, more)) : 0;
			const v = by.map((x, k) =>
				Math.round((x + (more ? more[k]! * (k < 3 ? ew : mw) : 0)) / q),
			) as Mutable<ArmOff>;
			const moved = v.some((x) => x !== 0);
			if (moved) {
				off[hand] = v;
			}
			if (them) {
				const l = moved ? armWith(arm, v, 0, q) : arm;
				here.push({
					p,
					hand,
					arm: l,
					at: [
						bodyPoint(p, l.root),
						bodyPoint(p, l.mid),
						bodyPoint(p, l.end),
						bodyPoint(p, l.tip ?? l.end),
					],
					size: body.H / TALL,
					free: w,
					by: [...NONE],
					v: goes?.hands[i],
				});
			}
		}
		if (off.R || off.L) {
			p.handsOff = off;
		}
	}
	// (Then their arms off each other's - see armsApart.ts.)
	for (const [i, a] of here.entries()) {
		for (let j = i + 1; j < here.length; j++) {
			const b = here[j]!;
			if (b.p !== a.p) {
				armsApart(a, b, 1 - gripped(a, b));
			}
		}
	}
	for (const { p, hand, by, arm } of here) {
		if (by.every((x) => x === 0)) {
			continue;
		}
		const c = Math.cos(p.yaw);
		const s = Math.sin(p.yaw);
		const mine = offTo(
			arm,
			{ f: by[3]! * c + by[4]! * s, s: by[3]! * s - by[4]! * c, u: by[5]! },
			{
				f: arm.mid.f + by[0]! * c + by[1]! * s,
				s: arm.mid.s + by[0]! * s - by[1]! * c,
				u: arm.mid.u + by[2]!,
			},
		).map((x) => Math.round(x / q));
		if (mine.some((x) => x !== 0)) {
			const had = p.handsOff?.[hand] ?? NONE;
			p.handsOff = {
				...p.handsOff,
				[hand]: had.map((x, k) => x + mine[k]!),
			};
		}
	}
	outOfThem(players, bodyFor, torsoAt, ball);
	legsOffBodies(players, bodyFor, bonesOf);
};

// WHAT IS STILL IN THEM AS HE IS DRAWN. His arms come over to where the steps have them with
// a weight of their own (see limbWeight.ts), and a man who is there by then is in the way:
// they were let go through him for it, a hundred times as often as the steps themselves had
// them there. So, last of all, each is stopped by him: on the side of him it came from, no
// more than its speed changed by STOPS for it (feet a frame, of a man of TALL) - and from
// there it goes on, sliding round him to where it is to be. Held HELD_BY from that, and as
// much again, it is let over to it the short way. A hand on the ball stays on it.
const STOPS = 0.15;
const HELD_BY = 0.5;
const outOfThem = (
	players: readonly PlayerState[],
	bodyFor: (pid: number) => Body,
	torsoAt: (q: PlayerState) => Torso,
	ball: Pt3 | undefined,
): void => {
	const was = (T: Torso) => {
		for (const q of players) {
			if (q.weight && torsoAt(q) === T) {
				return stoodBefore(q.weight);
			}
		}
	};
	for (const p of players) {
		const w = p.weight;
		if (!w || armsNow(w)) {
			continue;
		}
		const them = nearOf(p, players, torsoAt);
		if (!them) {
			continue;
		}
		const body = bodyFor(p.pid);
		const to = handsKeptOff(bonesOwn(p, body), p);
		const sk = armsKept(to, p);
		const own = torsoAt(p);
		const size = body.H / TALL;
		const { of } = w;
		const him = stoodAt(w, p, own);
		for (let i: 0 | 1 = 0; i < 2; i++) {
			const arm = i === 0 ? sk.armR : sk.armL;
			const aims = i === 0 ? to.armR : to.armL;
			const last = him?.arms[i];
			const by = armOff(
				p,
				// (His hand as it is drawn, no further round than his wrist gives:
				// told from it as it was before that, his fingertips were in them.)
				wristGives(arm),
				them,
				own,
				keptShare(p, i === 0 ? "R" : "L", bodyPoint(p, arm.end), body, ball) *
					offRim(p) *
					of.free[i]!,
				him && last
					? {
							him,
							last,
							them: was,
							lets: smooth01(away(arm.end, aims.end) / (HELD_BY * size) - 1),
						}
					: undefined,
			);
			if (by) {
				let out = stopAt(arm, by, 1);
				if (him && last) {
					const more = (STOPS * size * of.ms * 60) / 1000;
					const k = Math.min(
						asQuick(
							last.mid,
							arm.mid,
							out.mid,
							him.goes[i * 2]! * of.ms + more,
						),
						asQuick(
							last.end,
							arm.end,
							out.end,
							him.goes[i * 2 + 1]! * of.ms + more,
						),
					);
					if (k < 1) {
						out = stopAt(arm, by, k);
					}
				}
				armStopped(of, i as 0 | 1, aims, out, p);
			}
			if (last) {
				const { goes } = of.stood!.now;
				const is = of.arms![i]!;
				goes[i * 2] = away(is.mid, last.mid) / of.ms;
				goes[i * 2 + 1] = away(is.end, last.end) / of.ms;
			}
		}
	}
};
const stopAt = (arm: Limb, v: ArmOff, k: number) =>
	armGone(arm, { f: v[3] * k, s: v[4] * k, u: v[5] * k }, v[0] * k, true);
// (How much of the way from `a` to `b` is no further than `most` from `o`, or than it
// was: 0 to 1.)
const asQuick = (o: V3, a: V3, b: V3, most: number): number => {
	const x = a.f - o.f;
	const y = a.s - o.s;
	const z = a.u - o.u;
	const f = b.f - a.f;
	const s = b.s - a.s;
	const u = b.u - a.u;
	const A = f * f + s * s + u * u;
	if (A < 1e-9) {
		return 1;
	}
	const B = x * f + y * s + z * u;
	const C = Math.min(0, x * x + y * y + z * z - most * most);
	return Math.max(0, Math.min(1, (-B + Math.sqrt(B * B - A * C)) / A));
};
const away = (a: V3, b: V3) => Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);

// (A foot this far up off the floor, his toes and his heel, is in the air, all of
// it by that much more.)
const IN_AIR = [0.02, 0.15] as const;
const SWUNG_MS = 120;
// (How quick a foot swings by, feet a second, from how far it goes over how long:
// gathering all the way to mid-swing, and slowing from there.)
const SWUNG_BY = 30_000;
// (Two men with nothing of their legs near each other: feet, middle to middle.)
const LEGS_NEAR = 4.5;
const legsNear = (p: PlayerState, q: PlayerState): boolean => {
	const dx = p.x - q.x;
	const dy = p.y - q.y;
	const d = dx * dx + dy * dy;
	return d < LEGS_NEAR * LEGS_NEAR && d > 0.01;
};
// (Told in steps of this, feet.)
const LEGS_OFF_STEP = 0.01;
const LEGS_AGAIN = 2;
// (No more of it than this at once, as it is drawn: feet a frame, of a man of TALL.)
const LEGS_STOP = 0.12;
// (How much of the way over to where it is to be a leg held off it goes a second.)
const COMES_OVER = 22;
// His two legs, right and left, as `sk` has them, out on the floor.
const legsHere = (
	p: PlayerState,
	body: Body,
	sk: Skeleton,
): [LegHere, LegHere] => {
	const size = body.H / TALL;
	const c = Math.cos(p.yaw);
	const s = Math.sin(p.yaw);
	// (As bodyPoint, the way he faces worked out once.)
	const out = (v: V3): Pt3 => ({
		x: p.x + v.f * c + v.s * s,
		y: p.y + v.f * s - v.s * c,
		z: p.z + v.u,
	});
	const one = ({ root, mid, end, tip }: Limb, k: 0 | 1): LegHere => {
		const at = [out(root), out(mid), out(end), out(tip ?? end)] as const;
		const up = Math.min(at[2].z - body.ankleH, at[3].z - body.ankleR);
		// (Swung through low, its toes all but along the floor, it is as
		// free: so long after it came up, before it comes down.)
		const { swing = 0, swingMs = 0, takes } = p.feet?.[k] ?? {};
		const since = Math.min(swing, 1 - swing) * swingMs;
		const goes =
			swingMs > 0
				? (SWUNG_BY * swing * swing * (1 - swing) * (1 - swing)) / swingMs
				: 0;
		return {
			was: at,
			at,
			size,
			free: smooth01((up - IN_AIR[0]) / IN_AIR[1]),
			low: smooth01(since / SWUNG_MS),
			v: takes ? [takes[0] * goes, takes[1] * goes] : undefined,
			by: [0, 0, 0, 0],
		};
	};
	return [one(sk.legR, 0), one(sk.legL, 1)];
};
// (A foot his steps have swinging is down all the same while it goes nowhere: he moves by
// himself, and stands on it yet. Feet a second.)
const SWINGS = [0.5, 1.5] as const;
const legsFree = (
	two: [LegHere, LegHere],
	goes?: readonly Float64Array[],
): void => {
	for (let k: 0 | 1 = 0; k < 2; k++) {
		const leg = two[k]!;
		const go = goes?.[k];
		const quick = go ? Math.sqrt(go[4]! * go[4]! + go[5]! * go[5]!) : Infinity;
		leg.goes = go;
		leg.free = Math.max(
			leg.free,
			leg.low * smooth01((quick - SWINGS[0]) / SWINGS[1]),
		);
	}
};
// Each man's legs off the others' (`legsOff` on his state, in his own frame).
const legsOffBodies = (
	players: readonly PlayerState[],
	bodyFor: (pid: number) => Body,
	bonesOf: (q: PlayerState) => Skeleton,
): void => {
	const legs = new Map<PlayerState, [LegHere, LegHere]>();
	const legsOf = (p: PlayerState) => {
		let l = legs.get(p);
		if (!l) {
			const body = bodyFor(p.pid);
			l = legsHere(p, body, p.weight ? bonesOwn(p, body) : bonesOf(p));
			legs.set(p, l);
		}
		return l;
	};
	// (His own two first, and then the others' round them.)
	for (const p of players) {
		const two = legsOf(p);
		legsFree(two, p.weight && legsGo(p.weight, [two[0].at, two[1].at]));
		for (let go = 0; go < 2 && legsOwn(two); go++) {
			for (const leg of two) {
				legMoved(leg);
			}
		}
	}
	const near: [PlayerState, PlayerState, number, number][] = [];
	const in1: typeof near = [];
	let from = 0;
	const apart = ([p, q, x, y]: (typeof near)[number]) => {
		const on = p.weight && q.weight ? legsWere(p.weight, q.pid) : undefined;
		return legsApart(
			legsOf(p),
			legsOf(q),
			x,
			y,
			on?.was,
			on?.now,
			on?.ms,
			from,
		);
	};
	for (const [i, p] of players.entries()) {
		for (let j = i + 1; j < players.length; j++) {
			const q = players[j]!;
			if (legsNear(p, q)) {
				const dx = p.x - q.x;
				const dy = p.y - q.y;
				const d = Math.sqrt(dx * dx + dy * dy);
				const two: (typeof near)[number] = [p, q, dx / d, dy / d];
				const how = apart(two);
				if (how > 0) {
					near.push(two);
				}
				if (how > 1) {
					in1.push(two);
				}
			}
		}
	}
	const again = (pairs: typeof near) => {
		const men = new Set(pairs.flatMap(([p, q]) => [p, q]));
		for (const p of men) {
			for (const leg of legsOf(p)) {
				legMoved(leg);
			}
		}
		for (const two of pairs) {
			apart(two);
		}
	};
	// (And again from where that has them: a knee over a foot that is down goes only
	// so far, and the rest of it is the other man's; off one leg, he may be in another.)
	for (let go = 0; go < LEGS_AGAIN && in1.length > 0; go++) {
		again(in1);
	}
	for (const [p, two] of legs) {
		if (p.weight) {
			legsEased(p.weight, two[0].by, two[1].by, two[0].size);
		}
		for (let k = 0; k < 2; k++) {
			const v = inHis(p, two[k]!.by);
			if (v) {
				p.legsOff = { ...p.legsOff, [k === 0 ? "R" : "L"]: v };
			}
		}
	}

	// AND AS THEY ARE DRAWN. A leg comes over to there with a weight of its own (see
	// limbWeight.ts), and had gone through the other by then, or went back into it: so
	// once more, from where that has it, and it goes on from there.
	legs.clear();
	from = 12;
	const kept = new Map<PlayerState, [Limb, Limb]>();
	for (const p of new Set(near.flatMap(([p, q]) => [p, q]))) {
		// (Done already, asked for the same moment again.)
		if (!p.weight || p.weight.of.stands === p.weight.t) {
			continue;
		}
		const body = bodyFor(p.pid);
		const to = handsKeptOff(bonesOwn(p, body), p);
		const sk = legsKept(to, p);
		kept.set(p, [to.legR, to.legL]);
		const two = legsHere(p, body, sk);
		legsFree(two, p.weight.of.paces);
		// (On its way over to where it is to be, on top of how that goes.)
		for (let k: 0 | 1 = 0; k < 2; k++) {
			const { root, mid, end, tip } = k === 0 ? to.legR : to.legL;
			const was = p.weight.of.paces![k]!;
			const go = (two[k]!.goes = p.weight.of.paces![k + 2]!);
			for (let i = 0; i < 4; i++) {
				const a = bodyPoint(
					p,
					i === 0 ? root : i === 1 ? mid : i === 2 ? end : (tip ?? end),
				);
				const b = two[k]!.at[i]!;
				go[i * 2] = was[i * 2]! + (a.x - b.x) * COMES_OVER;
				go[i * 2 + 1] = was[i * 2 + 1]! + (a.y - b.y) * COMES_OVER;
			}
		}
		legs.set(p, two);
		if (legsOwn(two)) {
			for (const leg of two) {
				legMoved(leg);
			}
		}
	}
	const drawn = near.filter(
		(two) => legs.has(two[0]) && legs.has(two[1]) && apart(two) > 1,
	);
	if (drawn.length > 0) {
		again(drawn);
	}
	for (const [p, two] of legs) {
		const { of } = p.weight!;
		const as = [of.legs![0], of.legs![1]];
		const most = (LEGS_STOP * two[0].size * of.ms * 60) / 1000;
		for (let k: 0 | 1 = 0; k < 2; k++) {
			const { by } = two[k]!;
			const far = Math.max(Math.hypot(by[0], by[1]), Math.hypot(by[2], by[3]));
			if (far > most) {
				for (let c = 0; c < 4; c++) {
					by[c] = (by[c]! * most) / far;
				}
			}
			const v = inHis(p, by);
			if (v) {
				legStopped(of, k as 0 | 1, kept.get(p)![k]!, legOff(as[k]!, v), p);
			}
		}
	}
};
// (A leg as it is kept off others `by`, over the floor, in his own frame, in steps of
// LEGS_OFF_STEP. None: not at all.)
const inHis = (
	p: PlayerState,
	by: LegHere["by"],
): [number, number, number, number] | undefined => {
	if (by[0] === 0 && by[1] === 0 && by[2] === 0 && by[3] === 0) {
		return undefined;
	}
	const c = Math.cos(p.yaw);
	const s = Math.sin(p.yaw);
	const v0 = Math.round((by[0] * c + by[1] * s) / LEGS_OFF_STEP);
	const v1 = Math.round((by[0] * s - by[1] * c) / LEGS_OFF_STEP);
	const v2 = Math.round((by[2] * c + by[3] * s) / LEGS_OFF_STEP);
	const v3 = Math.round((by[2] * s - by[3] * c) / LEGS_OFF_STEP);
	return v0 !== 0 || v1 !== 0 || v2 !== 0 || v3 !== 0
		? [v0, v1, v2, v3]
		: undefined;
};
const legOff = (l: Limb, v: ArrayLike<number> | undefined): Limb => {
	const q = LEGS_OFF_STEP;
	return v ? legWith(l, v[0]! * q, v[1]! * q, v[2]! * q, v[3]! * q) : l;
};

// His skeleton with his hands kept off the rest, as worked out for the
// moment (see handsOffBodies).
export const handsKeptOff = (sk: Skeleton, st: PlayerState): Skeleton => {
	const o = st.handsOff ?? {};
	const legs = st.legsOff;
	if (!st.handsOff && !legs) {
		return sk;
	}
	const q = HANDS_OFF_STEP;
	const out = { ...sk };
	if (legs) {
		out.legR = legOff(sk.legR, legs.R);
		out.legL = legOff(sk.legL, legs.L);
	}
	if (o.R) {
		out.armR = armWith(sk.armR, o.R, 0, q);
	}
	if (o.L) {
		out.armL = armWith(sk.armL, o.L, 0, q);
	}
	return out;
};

// (Him, solid, as he is drawn: worked out again if somebody else has been
// since.)
export const himAsDrawn = (
	sk: Skeleton,
	st: PlayerState,
	body: Body,
	q: Pose,
): Solid =>
	(HIM.sk as Skeleton | undefined)?.pelvis === sk.pelvis && HIM.b === body
		? HIM
		: solidInto(HIM, body, sk, neckLook(st), bowed(q, sk));

// HIS ARMS AS THE PICTURE HAS THEM, NONE OF THEM IN HIM (see ownBody.ts): the
// last thing done to them, whatever they were on their way to or kept off -
// his head turned the way it is drawn. A hand on the ball, on the rim or on
// another man stays on it: his elbow goes round.
export const clearAsDrawn = (
	sk: Skeleton,
	st: PlayerState,
	body: Body,
	q: Pose,
	ball: V3 | undefined,
): Skeleton => {
	const S = solidInto(HIM, body, sk, neckLook(st), bowed(q, sk));
	const at = ball ? bodyPoint(st, ball) : undefined;
	const clear = (arm: Limb, hand: "R" | "L") => {
		const l = armClear(
			S,
			arm,
			hand === "R" ? -1 : 1,
			keptShare(st, hand, bodyPoint(st, arm.end), body, at) *
				offRim(st) *
				(1 - (st.hold?.[hand]?.w ?? 0)),
		);
		if (l === arm || !st.easedOff) {
			return l;
		}
		// (Eased out of him through the steps already: what is left, as with
		// the others - see LEFT_ALL.)
		const far = Math.max(
			Math.hypot(l.mid.f - arm.mid.f, l.mid.s - arm.mid.s, l.mid.u - arm.mid.u),
			Math.hypot(l.end.f - arm.end.f, l.end.s - arm.end.s, l.end.u - arm.end.u),
		);
		const w =
			(1 - smooth01((far - LEFT_OWN) / LEFT_OWN_NONE)) *
			sameSide(arm, l) *
			(st.handPace ? inTime(far, st.handPace[hand === "R" ? 0 : 1]) : 1);
		return w >= 1
			? l
			: w <= 0
				? arm
				: mixLimb(arm, l, w, hand === "R" ? -1 : 1);
	};
	const armR = wristGives(clear(wristGives(sk.armR), "R"));
	const armL = wristGives(clear(wristGives(sk.armL), "L"));
	return armR === sk.armR && armL === sk.armL ? sk : { ...sk, armR, armL };
};

// HIS BONES AS THE PICTURE HAS THEM: as he is posed, his arms and legs out of everybody
// and of himself, none of it thrown. (Kept off himself through the steps already, what is
// left of it is the last thing. Nobody on the floor of the game, he has not been: an arm
// on its way round him, from behind his back to folded, is put out of him first, and
// has its weight as it goes round.)
export const bonesDrawn = (
	st: PlayerState,
	body: Body,
	q: Pose,
	held: { sk: Skeleton; ball: V3 } | undefined,
): Skeleton => {
	const off = handsKeptOff(bonesOwn(st, body, q, held), st);
	const ball = held?.ball;
	return st.weight && !st.easedOff
		? legsKept(armsKept(clearAsDrawn(off, st, body, q, ball), st), st)
		: clearAsDrawn(legsKept(armsKept(off, st), st), st, body, q, ball);
};
