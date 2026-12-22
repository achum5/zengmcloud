// HIS HANDS NOT INSIDE ANOTHER MAN. However his arms are posed - swung as
// he runs, out in his stance, up at a pass, tucked in off a man (see
// evaluate.ts tuckAt), on another man's body (a hand check, an arm bar -
// see scene.ts palmsOn) - a hand of his that would be inside another man's
// body, as the two of them are drawn, is drawn back along the line to his
// shoulder, his elbow bending to carry it (see contact.ts armMoved), as far
// as takes it out of him. (The awkward-moment scan, 12-10: a hand inside
// another man's body about once a minute on the screen - a man a step or
// two away, his arm out at the ball, out wide in his stance or swung
// through as he went by.)
//
// AHEAD OF HIM, AND EASED. Kept out a moment at a time, a hand stopped dead
// at him and was let go into him again in a frame: an arm swung through,
// its elbow thrown shut and open in two frames; a hand reaching past him,
// snapped back to the shoulder. (The body scorecard, 12-18: most of the
// elbows that snapped in a frame, all game, were these.) So how far each
// of his hands is drawn back is worked out every ROOM_STEP (see
// evaluate.ts roomAt), him and the men near him as they are at the step,
// each step the most of it and those either side (drawn in a little before
// his hand gets to the man, and on while it is at him, not only at the
// steps it is deepest in), the mean of that and those either side, and
// eased between: his arm comes in as he comes up to the man, as an arm
// does that sees a man there - and goes back out as smoothly. Along the
// line to his shoulder as his arm is at the moment.
//
// Worked out for each moment with everybody's state in it (scene.ts
// momentNow), kept on his state (`handsOff`), and taken up wherever he is
// drawn (sculpt.ts build).
//
// Not a hand on the ball - on his dribble, pushing it down; holding it,
// meeting it as it comes to him, coming off it as it goes, that much less
// as it is nearer the ball (on it, not at all): the ball has its own way
// off the men (see keepBall.ts). Nor a hand on the rim, nor two men meant
// to be up against each other (dapping up, hugging: see EMBRACES).

import { inside, outFrom, type Torso, torsoShape } from "./bodyShape.ts";
import { armMoved } from "./contact.ts";
import type { CourtTimeline } from "./director.ts";
import {
	armsDrawn,
	BALL_R,
	bodyPoint,
	curveThrough,
	EMBRACES,
	evalStep,
	holdOf,
	inOneFrame,
	type PlayerState,
	poseOf,
	ROOM_STEP,
	standingAt,
	stepMeans,
	stepOf,
	withBody,
} from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import {
	type Body,
	type Limb,
	type Skeleton,
	skeleton,
	type V3,
} from "./poses.ts";

// (Only men this near each other across the floor, feet, middle to middle:
// further apart, no hand of one gets up to the other - his arm's reach and
// the other man's half-width - and looking costs a man's pose and skeleton
// each.)
const NEAR = 4.4;
// (A hand is this thick, half of it, feet: its middle that far off him.)
const HAND_HALF = 0.07;
// Out to his surface and this much past it (a share of his size - see
// bodyShape.ts outFrom): off him, not on the line.
const OUT = 1.06;
// Drawn back no further than this share of the way to his shoulder - past
// that, the two of them are too far into each other for his arm to help it
// (see solid.ts).
const BACK_MOST = 0.9;
// Worked out ahead (see AHEAD OF HIM, AND EASED), no further than this
// share of the way: further, his hand is folded back onto his shoulder, his
// elbow thrown round it - and two men that far into each other are no help
// to it (see solid.ts): what is left is taken out of him at the moment.
const AHEAD_BACK_MOST = 0.75;
// (That deep into him - see outFrom - there is no helping it.)
const TOO_DEEP = 0.75;
// WHAT IS LEFT AT THE MOMENT (see handsOffBodies), taken out of him as far
// as it is a touch: all of it this far (feet), less and less of it up to
// that much further. More than that is a hand swung through him quicker
// than the steps see it, or two men right up in each other: put out of him
// a frame at a time, it was thrown a foot and a half and back.
const LEFT_ALL = 0.3;
const LEFT_NONE = 0.5;
// (Looked at in this many goes along the way, then narrowed down.)
const LOOKS = 14;
const NARROW = 5;
// Round another man's body, his hand goes no further than this (feet),
// and his arm out to no more than this share of its length.
const ROUND_MOST = 1;
const REACH_MOST = 0.98;
// (Round him only if that is no more than this share of the way back.)
const ROUND_SHORTER = 0.7;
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

// How much a hand of his is kept off the men (0 to 1): on his dribble, or
// pushing the ball down, not at all; holding it, or meeting it as it comes
// to him (see offBall), the less the nearer the ball - `ball`, where it is,
// or else where he holds it; any other hand, all of it.
const keptShare = (
	p: PlayerState,
	hand: "R" | "L",
	end: Pt3,
	body: Body,
	ball: Pt3 | undefined,
): number => {
	if (
		(p.dribble !== undefined &&
			(p.dribbleHand === hand || p.dribbleFrom === hand)) ||
		(p.push !== undefined && p.push.w > 0 && p.push.hand === hand)
	) {
		return 0;
	}
	if (!p.holding && p.grip === undefined) {
		return 1;
	}
	return offBall(end, ball ?? bodyPoint(p, holdOf(p, body, poseOf(p)).ball));
};

// How far this arm's hand is drawn back along the line to his shoulder to
// be out of them all (feet; none, out of them already): to the near side of
// them, each of three points of his hand (wrist, palm, fingertips) - out
// through the far side of a man, his arm through the middle of him, it is
// as much in him as with the hand in his chest. (Looked at only where the
// hand was, it was drawn back a foot and a half in one frame and let go out
// the far side in the next, as he swung it.) No further than
// AHEAD_BACK_MOST of the way: still in him there, the two of them are that
// far into each other, and the deeper they are the less of it (see
// TOO_DEEP) - none, right in him.
const backFrom = (
	st: PlayerState,
	arm: Limb,
	them: readonly Torso[],
): number => {
	const tip = arm.tip ?? arm.end;
	const pts = [
		bodyPoint(st, arm.end),
		bodyPoint(st, {
			f: (arm.end.f + tip.f) / 2,
			s: (arm.end.s + tip.s) / 2,
			u: (arm.end.u + tip.u) / 2,
		}),
		bodyPoint(st, tip),
	];
	const S = bodyPoint(st, arm.root);
	const E = pts[0]!;
	const wx = S.x - E.x;
	const wy = S.y - E.y;
	const wz = S.z - E.z;
	// (How far out of them it is, that much of the way back: see outFrom.)
	const outAt = (k: number) => {
		let out = Infinity;
		for (const p of pts) {
			for (const T of them) {
				out = Math.min(
					out,
					outFrom(T, p.x + wx * k, p.y + wy * k, p.z + wz * k),
				);
			}
		}
		return out;
	};
	const far = Math.hypot(wx, wy, wz);
	const end = outAt(AHEAD_BACK_MOST);
	if (end < OUT) {
		return (
			AHEAD_BACK_MOST * far * smooth01((end - TOO_DEEP) / (OUT - TOO_DEEP))
		);
	}
	let lo = -1;
	let hi = AHEAD_BACK_MOST;
	for (let i = LOOKS - 1; i >= 0; i--) {
		const k = (AHEAD_BACK_MOST * i) / LOOKS;
		if (outAt(k) < OUT) {
			lo = k;
			break;
		}
		hi = k;
	}
	if (lo < 0) {
		return 0;
	}
	for (let i = 0; i < NARROW; i++) {
		const m = (lo + hi) / 2;
		if (outAt(m) < OUT) {
			lo = m;
		} else {
			hi = m;
		}
	}
	return hi * far;
};

// Where this arm's hand goes to be out of them all (in his own frame, from
// where it is) - nowhere, if it is in none of them, or his arm cannot take
// it out: back along the line to his shoulder, or round the other man's
// body, straight out from it - that only if it is well the shorter way (the
// hand kept to one way, not flicking between two).
export const keptOffBy = (
	st: PlayerState,
	arm: Limb,
	them: readonly Torso[],
): V3 | undefined => {
	const tip = arm.tip ?? arm.end;
	const pts = [
		bodyPoint(st, arm.end),
		bodyPoint(st, {
			f: (arm.end.f + tip.f) / 2,
			s: (arm.end.s + tip.s) / 2,
			u: (arm.end.u + tip.u) / 2,
		}),
		bodyPoint(st, tip),
	];
	const inAny = (wx: number, wy: number, wz: number, k: number) => {
		for (const p of pts) {
			const x = p.x + wx * k;
			const y = p.y + wy * k;
			const z = p.z + wz * k;
			for (const T of them) {
				if (inside(T, x, y, z)) {
					return true;
				}
			}
		}
		return false;
	};
	if (!inAny(0, 0, 0, 0)) {
		return undefined;
	}
	// (The least share of the way that is out of them all, out to `most`.)
	const least = (wx: number, wy: number, wz: number, most: number) => {
		let lo = 0;
		let hi = -1;
		for (let i = 1; i <= LOOKS; i++) {
			const k = (most * i) / LOOKS;
			if (!inAny(wx, wy, wz, k)) {
				hi = k;
				break;
			}
			lo = k;
		}
		if (hi < 0) {
			return -1;
		}
		for (let i = 0; i < NARROW; i++) {
			const m = (lo + hi) / 2;
			if (inAny(wx, wy, wz, m)) {
				lo = m;
			} else {
				hi = m;
			}
		}
		return hi;
	};
	const c = Math.cos(st.yaw);
	const sn = Math.sin(st.yaw);
	// (A way in his own frame, on the floor's - see bodyPoint.)
	const bf = arm.root.f - arm.end.f;
	const bs = arm.root.s - arm.end.s;
	const k = least(
		bf * c + bs * sn,
		bf * sn - bs * c,
		arm.root.u - arm.end.u,
		BACK_MOST,
	);
	// (A step past where it comes out of him: kept to HANDS_OFF_STEP, it
	// would be back in him half the time.)
	const kk =
		k +
		HANDS_OFF_STEP / Math.max(0.1, Math.hypot(bf, bs, arm.root.u - arm.end.u));
	const back: V3 | undefined =
		k >= 0
			? {
					f: (arm.root.f - arm.end.f) * kk,
					s: (arm.root.s - arm.end.s) * kk,
					u: (arm.root.u - arm.end.u) * kk,
				}
			: undefined;
	const round = roundBy(st, arm, pts, them, least);
	return !round || (back && len(round) > len(back) * ROUND_SHORTER)
		? back
		: round;
};
const len = (v: V3) => Math.hypot(v.f, v.s, v.u);
// Round him: straight out from his spine, level - through his hand, or
// back toward himself - as far as his arm reaches.
const roundBy = (
	st: PlayerState,
	arm: Limb,
	pts: readonly Pt3[],
	them: readonly Torso[],
	least: (wx: number, wy: number, wz: number, most: number) => number,
): V3 | undefined => {
	const c = Math.cos(st.yaw);
	const sn = Math.sin(st.yaw);
	const h = pts[1]!;
	const T = them.find((T) => pts.some((p) => inside(T, p.x, p.y, p.z)))!;
	const ax = T.b.x - T.a.x;
	const ay = T.b.y - T.a.y;
	const az = T.b.z - T.a.z;
	const L2 = ax * ax + ay * ay + az * az || 1e-9;
	const u = Math.max(
		0,
		Math.min(
			1,
			((h.x - T.a.x) * ax + (h.y - T.a.y) * ay + (h.z - T.a.z) * az) / L2,
		),
	);
	const reach =
		Math.hypot(
			arm.mid.f - arm.root.f,
			arm.mid.s - arm.root.s,
			arm.mid.u - arm.root.u,
		) +
		Math.hypot(
			arm.end.f - arm.mid.f,
			arm.end.s - arm.mid.s,
			arm.end.u - arm.mid.u,
		);
	// Out through his hand, or back toward himself - whichever is less far
	// (in his own frame - and no further from his shoulder than his arm
	// reaches).
	let best: V3 | undefined;
	let bestM = Infinity;
	for (const [wx, wy] of [
		[h.x - T.a.x - ax * u, h.y - T.a.y - ay * u],
		[st.x - T.a.x - ax * u, st.y - T.a.y - ay * u],
	] as const) {
		const on = Math.hypot(wx, wy);
		if (on < 1e-3) {
			continue;
		}
		const ox = wx / on;
		const oy = wy / on;
		const m = least(ox, oy, 0, ROUND_MOST);
		if (m < 0 || m >= bestM) {
			continue;
		}
		const mm = m + HANDS_OFF_STEP;
		const by: V3 = {
			f: (ox * c + oy * sn) * mm,
			s: (ox * sn - oy * c) * mm,
			u: 0,
		};
		const to = Math.hypot(
			arm.end.f + by.f - arm.root.f,
			arm.end.s + by.s - arm.root.s,
			arm.end.u - arm.root.u,
		);
		if (to < reach * REACH_MOST) {
			best = by;
			bestM = m;
		}
	}
	return best;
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
// (The men near him to keep his hands off - none, if he is not to.)
const nearOf = (
	p: PlayerState,
	players: readonly PlayerState[],
	torsoAt: (q: PlayerState) => Torso,
): Torso[] | undefined => {
	if (EMBRACES.has(p.anim) || offRim(p) <= 0) {
		return undefined;
	}
	const near = players.filter(
		(q) =>
			q !== p &&
			!EMBRACES.has(q.anim) &&
			Math.hypot(q.x - p.x, q.y - p.y) < NEAR,
	);
	return near.length > 0 ? near.map(torsoAt) : undefined;
};
// (Up on the rim, as much as his hands are on it: those hands are on it.)
const offRim = (p: PlayerState) => 1 - (p.dunk?.grip ?? 0);

// For men at one moment: how far each one's hands are drawn back off the
// rest (feet: right, left), each as much as it is kept off them (see
// keptShare) - only men with somebody near them. `ball`: where it is (the
// floor's frame), if it is known.
const backsAmong = (
	players: readonly PlayerState[],
	bodyFor: (pid: number) => Body,
	bonesOf: (q: PlayerState) => Skeleton,
	ball: Pt3 | undefined,
	out: (p: PlayerState, back: readonly [number, number], sk: Skeleton) => void,
) => {
	const torsoAt = torsosFor(bodyFor, bonesOf);
	for (const p of players) {
		const them = nearOf(p, players, torsoAt);
		if (!them) {
			continue;
		}
		// (His arms as drawn - see sculpt.ts build.)
		const body = bodyFor(p.pid);
		const sk = armsDrawn(p, body);
		const back = [sk.armR, sk.armL].map((arm, i) => {
			const w = keptShare(p, i ? "L" : "R", bodyPoint(p, arm.end), body, ball);
			return w > 0 ? backFrom(p, arm, them) * w : 0;
		});
		if (back[0]! > 0 || back[1]! > 0) {
			out(p, [back[0]!, back[1]!], sk);
		}
	}
};

// (Each man's steps kept - as far round a frame as it reads them, and a
// few over: see evaluate.ts STEPS_KEPT.)
const STEPS_KEPT = 24;
const keepIn = <K, V>(m: Map<K, V>, k: K, v: V, most: number) => {
	m.set(k, v);
	if (m.size > most) {
		m.delete(m.keys().next().value!);
	}
};
const NO_BACK: readonly [number, number] = [0, 0];
const backSteps = new WeakMap<
	CourtTimeline,
	Map<number, Map<number, readonly [number, number]>>
>();
// How far everybody's hands are drawn back at a step (h, ms) - the men
// with somebody near them where they stand only (nobody's pose worked out
// to find that out), each as the step has him (see evaluate.ts evalStep).
const backsAtStep = (
	tl: CourtTimeline,
	h: number,
	bodyFor: (pid: number) => Body,
): Map<number, readonly [number, number]> => {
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
	const spots = standingAt(tl, h);
	const busy = spots.filter((p) =>
		spots.some((q) => q !== p && Math.hypot(q.x - p.x, q.y - p.y) < NEAR + 1),
	);
	if (busy.length > 0) {
		const players = busy
			.map((p) => evalStep(tl, p.pid, h))
			.filter((st) => st.shown)
			.map((st) => withBody(st, bodyFor(st.pid)));
		const got = r;
		backsAmong(players, bodyFor, bonesFor(bodyFor), undefined, (p, back) => {
			got.set(p.pid, back);
		});
	}
	keepIn(steps, h, r, STEPS_KEPT);
	return r;
};
// A STEP WORKED OUT AHEAD (see evaluate.ts nextStepAhead): each man with
// somebody near him at step `h` as the step has him, a piece each, then the
// step from them - done between frames (see courtFrames.ts stepSoon,
// scene.ts cutAhead), the frame that gets there finds it there already.
export const handsOffAhead = (
	tl: CourtTimeline,
	h: number,
	bodyFor: (pid: number) => Body,
): (() => void)[] => {
	if (backSteps.get(tl)?.has(h)) {
		return [];
	}
	const spots = standingAt(tl, h);
	return [
		...spots
			.filter((p) =>
				spots.some(
					(q) => q !== p && Math.hypot(q.x - p.x, q.y - p.y) < NEAR + 1,
				),
			)
			.map((p) => () => {
				inOneFrame(() => evalStep(tl, p.pid, h));
			}),
		() => {
			inOneFrame(() => backsAtStep(tl, h, bodyFor));
		},
	];
};
// (The step a frame at `t` wants worked out next: the last of those the
// frames up to the next step read - see curveOf.)
export const handsOffNext = (t: number): number => stepOf(t) + 5 * ROOM_STEP;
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
	// (Each hand at a step: the furthest of it and those either side.)
	const most = (h: number): readonly [number, number] => {
		let R = 0;
		let L = 0;
		for (const x of [h - ROOM_STEP, h, h + ROOM_STEP]) {
			const b = backsAtStep(tl, x, bodyFor).get(pid);
			if (b) {
				R = Math.max(R, b[0]);
				L = Math.max(L, b[1]);
			}
		}
		return R > 0 || L > 0 ? [R, L] : NO_BACK;
	};
	const m = stepMeans(2, g, most);
	const out = m.some((x) => x !== 0) ? m : null;
	keepIn(mine, g, out, STEPS_KEPT);
	return out;
};

// (Drawn back a little further than the steps either side have it: his
// arm a few frames on from a step is as often further into the man as not,
// and what is still in him is taken out at the moment - see keptOffBy - the
// less it moves the hand there, the better.)
const AHEAD_MORE = 1.3;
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
	for (const p of players) {
		const rim = offRim(p);
		if (EMBRACES.has(p.anim) || rim <= 0) {
			continue;
		}
		const m = on ? curveOf(on.tl, p.pid, g, bodyFor) : null;
		// (Not up on the rim at all: there, his hands as the rim has them.)
		const them = rim >= 1 ? nearOf(p, players, torsoAt) : undefined;
		if (!m && !them) {
			continue;
		}
		const back = m
			? [
					Math.max(0, curveThrough(m[0]!, m[1]!, m[2]!, m[3]!, u)),
					Math.max(0, curveThrough(m[4]!, m[5]!, m[6]!, m[7]!, u)),
				]
			: [0, 0];
		const body = bodyFor(p.pid);
		const sk = armsDrawn(p, body);
		const off: { R?: [number, number, number]; L?: [number, number, number] } =
			{};
		for (const [i, hand, arm] of [
			[0, "R", sk.armR],
			[1, "L", sk.armL],
		] as const) {
			const w = keptShare(p, hand, bodyPoint(p, arm.end), body, ball);
			if (w <= 0) {
				continue;
			}
			// Back along the line to his shoulder, as his arm is now.
			const f = arm.root.f - arm.end.f;
			const sd = arm.root.s - arm.end.s;
			const up = arm.root.u - arm.end.u;
			const n = Math.hypot(f, sd, up);
			const k =
				n > 1e-6
					? Math.min(back[i]! * AHEAD_MORE * rim * w, n * AHEAD_BACK_MOST) / n
					: 0;
			const by = { f: f * k, s: sd * k, u: up * k };
			// What is left in him, out of him.
			const more = them
				? keptOffBy(p, k > 0 ? armMoved(arm, by) : arm, them)
				: undefined;
			const mw = more
				? w * (1 - smooth01((len(more) - LEFT_ALL) / LEFT_NONE))
				: 0;
			const v = [
				Math.round((by.f + (more ? more.f * mw : 0)) / q),
				Math.round((by.s + (more ? more.s * mw : 0)) / q),
				Math.round((by.u + (more ? more.u * mw : 0)) / q),
			] as [number, number, number];
			if (v[0] !== 0 || v[1] !== 0 || v[2] !== 0) {
				off[hand] = v;
			}
		}
		if (off.R || off.L) {
			p.handsOff = off;
		}
	}
};

// His skeleton with his hands kept off the rest, as worked out for the
// moment (see handsOffBodies).
export const handsKeptOff = (sk: Skeleton, st: PlayerState): Skeleton => {
	const o = st.handsOff;
	if (!o) {
		return sk;
	}
	const q = HANDS_OFF_STEP;
	const by = (v: readonly [number, number, number]) => ({
		f: v[0] * q,
		s: v[1] * q,
		u: v[2] * q,
	});
	return {
		...sk,
		...(o.R ? { armR: armMoved(sk.armR, by(o.R)) } : {}),
		...(o.L ? { armL: armMoved(sk.armL, by(o.L)) } : {}),
	};
};
