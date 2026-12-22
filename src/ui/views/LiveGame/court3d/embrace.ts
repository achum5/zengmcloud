// TWO PEOPLE WITH HOLD OF EACH OTHER. A move says how much of a hug a man is
// in, and how far he is pressed in to it (Pose.hugN, hugIn), or that his
// hand is in another's (Pose.shake). Where his arms go for that depends on
// who he has hold of: a tall man bends down to his mother, his arms over her
// shoulders and hers round his ribs; two men much of a height go one arm
// over and one under. So it is worked out here from the two of them as they
// stand, their own builds and all: how far each leans and bends for their
// chests to meet, where on the other's back each hand lies, which way each
// elbow goes round him - and for a handshake, the one spot their two hands
// meet. For every pair, in every scene and once the final horn has gone (see
// acting.ts); nobody else is touched.
import { type Torso, torsoShape } from "./bodyShape.ts";
import { bodyPoint, type PlayerState, poseOf, toBody } from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import {
	type AnimName,
	type Body,
	type HandOn,
	type HoldOn,
	type Pose,
	type Skeleton,
	skeleton,
	type V3,
} from "./poses.ts";

const HUGS = new Set<AnimName>([
	"embrace",
	"embraceUp",
	"embraceMan",
	"embraceManUp",
	"embraceGrin",
	"embraceManGrin",
]);
const SHAKES = new Set<AnimName>([
	"shake",
	"shakeHeld",
	"shakeOff",
	"handOver",
]);
// With hold of each other only this near (feet, across the floor).
const NEAR = 3.2;

// Pressed in, their chests this much nearer than touching (feet: clothes and
// all, they give); his hands this far off the other's back as drawn (the
// palm's own thickness and his jacket).
const PRESS = 0.08;
const HAND_PAD = 0.12;
// How far either leans in for it, and back off it, and how much of it the
// taller of them does (degrees; a share).
const LEAN_IN = 26;
const LEAN_OUT = 16;
// Taller than the other by this much and more at the shoulder (feet), his
// arms go over the other's; much of a height, one over and one under.
const OVER_BY = 0.35;
// And he comes down in his knees to them, so much for each foot between
// their heads (degrees), no more than so far; and bows his head to theirs.
const KNEE_FT = 15;
const KNEE_MOST = 26;
const NOD_FT = 20;
const NOD_MOST = 22;

// Where a hand lies: how far up the back (a share, hips to shoulders), how
// far round from the middle of it, his wrist and his fingertips (degrees,
// the side his arm comes round from positive), pressed in and at arm's
// length; and how much his elbow is up (over) or down (under).
type Lie = { up: number; wrist: number; tip: number; rise: number };
const OVER: [Lie, Lie] = [
	{ up: 0.74, wrist: 40, tip: -18, rise: -0.05 },
	{ up: 0.54, wrist: 44, tip: -12, rise: -0.12 },
];
const UNDER: [Lie, Lie] = [
	{ up: 0.56, wrist: 42, tip: -14, rise: 0.12 },
	{ up: 0.34, wrist: 46, tip: -10, rise: 0.06 },
];
const APART_ROUND = 92;
const APART_UP = 0.86;
// Coming in to it, his hands this far out off them (feet); and a pat.
const COMING_OUT = 0.5;
const PAT_OUT = 0.22;

// A handshake: the hands meet this far down from their shoulders (feet, a
// typical man's), each wrist this far back from the spot, the palms this
// far either side of it; pumped so far up and down (feet), so many times.
const SHAKE_LOW = 1.12;
const SHAKE_BACK = 0.27;
const SHAKE_SIDE = 0.05;
// (Handing something over, that between their hands: each this far back.)
const GIVE_BACK = 0.52;
const PUMP = 0.09;
const PUMPS = 2;

const RAD = Math.PI / 180;
const clamp = (x: number, lo: number, hi: number) =>
	Math.min(hi, Math.max(lo, x));
const smooth = (x: number) => {
	const k = clamp(x, 0, 1);
	return k * k * (3 - 2 * k);
};
const mix = (a: number, b: number, w: number) => a + (b - a) * w;
const norm = (p: Pt3): Pt3 => {
	const l = Math.hypot(p.x, p.y, p.z) || 1;
	return { x: p.x / l, y: p.y / l, z: p.z / l };
};
// (A way on the floor's axes, in his own frame.)
const wayIn = (st: PlayerState, p: Pt3): V3 =>
	toBody(st, { x: st.x + p.x, y: st.y + p.y, z: st.z + p.z });

type Man = { st: PlayerState; body: Body; q: Pose; sk: Skeleton };
const manOf = (st: PlayerState, body: Body): Man => {
	const q = poseOf(st);
	return { st, body, q, sk: skeleton(body, q) };
};
const shoulders = (m: Man) =>
	m.st.z + (m.sk.armR.root.u + m.sk.armL.root.u) / 2;

const torsoOn = (m: Man): Torso => {
	const level = (l: V3, r: V3): [number, number] => {
		const L = bodyPoint(m.st, l);
		const R = bodyPoint(m.st, r);
		const n = Math.hypot(L.x - R.x, L.y - R.y) || 1;
		return [(L.x - R.x) / n, (L.y - R.y) / n];
	};
	return torsoShape(
		bodyPoint(m.st, m.sk.pelvis),
		bodyPoint(m.st, m.sk.chest),
		level(m.sk.legL.root, m.sk.legR.root),
		level(m.sk.armL.root, m.sk.armR.root),
		bodyPoint(m.st, m.sk.head),
		m.body,
		HAND_PAD,
	);
};
// A spot on his back: so far up it, so far round from the middle of it
// (toward his own left positive), so far off it - and which way is out.
const onBack = (T: Torso, up: number, round: number, off: number) => {
	const sx = mix(T.sa[0], T.sb[0], up);
	const sy = mix(T.sa[1], T.sb[1], up);
	const n = Math.hypot(sx, sy) || 1;
	const l: [number, number] = [sx / n, sy / n];
	const b: [number, number] = [l[1], -l[0]];
	const w = mix(T.wa, T.wb, up);
	const c = Math.cos(round * RAD);
	const s = Math.sin(round * RAD);
	const out = norm({
		x: (b[0] * c) / T.d + (l[0] * s) / w,
		y: (b[1] * c) / T.d + (l[1] * s) / w,
		z: 0,
	});
	return {
		at: {
			x: mix(T.a.x, T.b.x, up) + b[0] * c * T.d + l[0] * s * w + out.x * off,
			y: mix(T.a.y, T.b.y, up) + b[1] * c * T.d + l[1] * s * w + out.y * off,
			z: mix(T.a.z, T.b.z, up),
		},
		out,
	};
};

// One arm of his round the other man: over his shoulder or under his arm.
const armRound = (
	me: Man,
	T: Torso,
	side: 1 | -1,
	lie: Lie,
	hug: number,
): HandOn | undefined => {
	if (hug <= 0) {
		return undefined;
	}
	const { q, st } = me;
	// (Facing him, his right arm comes round the other's left side.)
	const his = -side;
	const near = q.hugIn;
	const off =
		COMING_OUT * (1 - smooth(hug)) + (side < 0 ? PAT_OUT * q.hugPat : 0);
	const up = mix(APART_UP, lie.up, near);
	const wrist = onBack(T, up, his * mix(APART_ROUND, lie.wrist, near), off);
	const tip = onBack(
		T,
		clamp(up + lie.rise, 0, 1),
		his * mix(APART_ROUND - 48, lie.tip, near),
		off,
	);
	const root = bodyPoint(st, side < 0 ? me.sk.armR.root : me.sk.armL.root);
	// His elbow out round the other's side: away from the middle of him, off
	// the line from the shoulder to the hand, and out to his own side.
	const half = {
		x: (root.x + wrist.at.x) / 2,
		y: (root.y + wrist.at.y) / 2,
	};
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	const mid = { x: mix(T.a.x, T.b.x, up), y: mix(T.a.y, T.b.y, up) };
	const from = norm({ x: half.x - mid.x, y: half.y - mid.y, z: 0 });
	const elbow = norm({
		x: from.x + side * s,
		y: from.y - side * c,
		z: lie.rise < 0 ? -0.15 : -0.45,
	});
	const palm = { x: -wrist.out.x, y: -wrist.out.y, z: 0 };
	return {
		at: toBody(st, wrist.at),
		fingers: wayIn(
			st,
			norm({
				x: tip.at.x - wrist.at.x,
				y: tip.at.y - wrist.at.y,
				z: tip.at.z - wrist.at.z,
			}),
		),
		palm: wayIn(st, palm),
		elbow: wayIn(st, elbow),
		w: smooth(hug * 1.1),
	};
};

const held = (m: Man, on: HoldOn): Man => manOf({ ...m.st, hold: on }, m.body);
const NONE: HoldOn = { lean: 0, knee: 0, nod: 0 };

// How far apart their chests are, along the floor from the one to the other,
// past where the two of them touch.
const gapOf = (a: Man, b: Man, way: Pt3) => {
	const A = bodyPoint(a.st, a.sk.chest);
	const B = bodyPoint(b.st, b.sk.chest);
	return (
		(B.x - A.x) * way.x +
		(B.y - A.y) * way.y -
		(a.body.depth + b.body.depth) / 2 +
		PRESS
	);
};

const hugged = (a0: Man, b0: Man): [PlayerState, PlayerState] => {
	// The taller first.
	const [a1, b1] = shoulders(a0) >= shoulders(b0) ? [a0, b0] : [b0, a0];
	const by = shoulders(a1) - shoulders(b1);
	const w = Math.min(a1.q.hugIn, b1.q.hugIn);
	const heads = a1.st.z + a1.sk.head.u - (b1.st.z + b1.sk.head.u) - 0.25;
	const down = {
		knee: w * clamp(heads * KNEE_FT, 0, KNEE_MOST),
		nod: w * clamp(heads * NOD_FT, 0, NOD_MOST),
	};
	const way = norm({ x: b1.st.x - a1.st.x, y: b1.st.y - a1.st.y, z: 0 });
	// Leaning in till their chests meet: the taller the more of it.
	const share = 0.5 + 0.35 * smooth(by / 1.2);
	const at = (x: number): [Man, Man] => [
		held(a1, { ...NONE, ...down, lean: x * 2 * share }),
		held(b1, { ...NONE, lean: x * 2 * (1 - share) }),
	];
	let x0 = 0;
	let [a, b] = at(0);
	let g0 = gapOf(a, b, way);
	let x1 = 6;
	for (let i = 0; i < 3; i++) {
		const [a2, b2] = at(x1);
		const g1 = gapOf(a2, b2, way);
		a = a2;
		b = b2;
		if (Math.abs(g1) < 0.015 || Math.abs(g1 - g0) < 1e-4) {
			break;
		}
		const x2 = clamp(
			x1 - (g1 * (x1 - x0)) / (g1 - g0),
			-LEAN_OUT / 2,
			LEAN_IN / 2,
		);
		x0 = x1;
		g0 = g1;
		x1 = x2;
	}
	// (Only as far in as they are pressed together.)
	[a, b] = at(x1 * w);
	const over = by > OVER_BY;
	const armsOf = (me: Man, him: Man, tall: boolean): PlayerState => {
		const T = torsoOn(him);
		const lies: [Lie, Lie] = over ? (tall ? OVER : UNDER) : [OVER[0], UNDER[0]];
		const R = armRound(me, T, -1, lies[0], me.q.hugN);
		const L = armRound(me, T, 1, lies[1], me.q.hugF);
		return {
			...me.st,
			hold: {
				...me.st.hold!,
				...(R ? { R } : {}),
				...(L ? { L } : {}),
			},
		};
	};
	const A = armsOf(a, b, true);
	const B = armsOf(b, a, false);
	return a1 === a0 ? [A, B] : [B, A];
};

const shaken = (a: Man, b: Man): [PlayerState, PlayerState] => {
	const ra = bodyPoint(a.st, a.sk.armR.root);
	const rb = bodyPoint(b.st, b.sk.armR.root);
	const low = (m: Man, r: Pt3) => r.z - (SHAKE_LOW * m.body.upper) / 0.9;
	const phase = Math.min(a.st.phase, b.st.phase);
	const pump =
		a.st.anim === "shake" && b.st.anim === "shake"
			? PUMP * Math.sin(2 * Math.PI * PUMPS * clamp((phase - 0.32) / 0.5, 0, 1))
			: 0;
	// (Between the two of them, out in front of them both.)
	const c = {
		x: (Math.cos(a.st.yaw) + Math.cos(b.st.yaw)) / 2,
		y: (Math.sin(a.st.yaw) + Math.sin(b.st.yaw)) / 2,
	};
	const spot = {
		x: (ra.x + rb.x) / 2 + c.x * 0.9,
		y: (ra.y + rb.y) / 2 + c.y * 0.9,
		z: (low(a, ra) + low(b, rb)) / 2 + pump,
	};
	const way = norm({ x: rb.x - ra.x, y: rb.y - ra.y, z: 0 });
	const one = (m: Man, k: 1 | -1): PlayerState => {
		const w = m.q.shake;
		const go = { x: way.x * k, y: way.y * k, z: 0 };
		// (His palm to his left, the other man's hand in it: a right hand
		// going ahead has its palm in.)
		const left = { x: go.y, y: -go.x, z: 0 };
		const back =
			(m.st.anim === "handOver" ? GIVE_BACK : SHAKE_BACK) +
			0.35 * (1 - smooth(w));
		return {
			...m.st,
			hold: {
				...NONE,
				R: {
					at: toBody(m.st, {
						x: spot.x - go.x * back - left.x * SHAKE_SIDE,
						y: spot.y - go.y * back - left.y * SHAKE_SIDE,
						z: spot.z - 0.03,
					}),
					fingers: wayIn(m.st, norm({ ...go, z: 0.05 })),
					palm: wayIn(m.st, left),
					elbow: wayIn(
						m.st,
						norm({ x: -left.x * 0.5, y: -left.y * 0.5, z: -1 }),
					),
					w: smooth(w * 1.5),
				},
			},
		};
	};
	return [one(a, 1), one(b, -1)];
};

// Everybody at a moment, those with hold of each other holding on.
export const holdOn = (
	all: PlayerState[],
	bodyFor: (pid: number) => Body,
): PlayerState[] => {
	let out: PlayerState[] | undefined;
	for (const [moves, solve] of [
		[HUGS, hugged],
		[SHAKES, shaken],
	] as const) {
		const left = all.flatMap((st, i) =>
			st.shown && moves.has(st.anim) ? [i] : [],
		);
		while (left.length > 1) {
			const i = left.shift()!;
			const p = all[i]!;
			let k = -1;
			let near = NEAR;
			for (const [n, j] of left.entries()) {
				const d = Math.hypot(all[j]!.x - p.x, all[j]!.y - p.y);
				if (d < near) {
					near = d;
					k = n;
				}
			}
			if (k < 0) {
				continue;
			}
			const [j] = left.splice(k, 1) as [number];
			const o = all[j]!;
			out ??= [...all];
			[out[i], out[j]] = solve(
				manOf(p, bodyFor(p.pid)),
				manOf(o, bodyFor(o.pid)),
			);
		}
	}
	return out ?? all;
};
