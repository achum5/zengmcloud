// TWO PEOPLE WITH HOLD OF EACH OTHER. A move says how much of a hug a man is
// in, and how far he is pressed in to it (Pose.hugN, hugIn), or that his
// hand is in another's (Pose.shake). Where his arms go for that depends on
// who he has hold of: a tall man bends down to his mother, his arms over her
// shoulders and hers round his ribs; two men much of a height go one arm
// over and one under. So it is worked out here from the two of them as they
// stand, their own builds and all: how far each leans and bends for their
// chests to meet, where on the other's back each hand lies, which way each
// elbow goes round him - and for a handshake, the one spot their two hands
// meet. So is a hand put on the shoulder of the one sat beside him, and a
// phone held to his own ear, which is where his own head is. In every scene
// and once the final horn has gone (see acting.ts); nobody else is touched.
import { depthAt, type Torso, torsoShape } from "./bodyShape.ts";
import {
	bodyPoint,
	holdOnto,
	type PlayerState,
	poseOf,
	toBody,
} from "./evaluate.ts";
import { asHeHasIt } from "./feel.ts";
import type { Pt3 } from "./geometry.ts";
import { type Five, FIVE_HAND, fiveAt } from "./mingle.ts";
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
// A dap after the game (see poses.ts): their right hands gripped, thumbs up,
// up between them - and with it his other hand on the man's shoulder, or,
// pulled in by the hands, round his back.
export const DAPS = new Set<AnimName>(["dap", "dapPat", "dapHug"]);
// Hands slapped, low or high: palm to palm.
const FIVES = new Set<AnimName>(["lowFive", "highFive", "reachFive"]);
const isFive = (anim: AnimName): anim is Five => FIVES.has(anim);
// Either: a hand of each in the other's.
export const CLASPS: ReadonlySet<AnimName> = new Set([...DAPS, ...FIVES]);
// (A slap is an arm's length each: further than any of the rest.)
const FIVE_NEAR = 6.5;
// What takes the two of them, one in the other's arms or by the hand: nothing
// to see of it unless both are there (see floor/inGame.ts).
export const EMBRACES: ReadonlySet<AnimName> = new Set([...HUGS, ...DAPS]);
// A hand on the one beside him (see poses.ts sitComfort); his phone to his
// ear (sitCall). How much of the way there his arm is: Pose.hugN.
const COMFORTS: AnimName = "sitComfort";
const CALLS: AnimName = "sitCall";
// An arm round behind the man he is stood shoulder to shoulder with, for a
// picture of them (see poses.ts photoArm).
const BESIDE: AnimName = "photoArm";
// Arm in arm with whoever is either side of him (see poses.ts LINKED).
const LINKS = new Set<AnimName>(["linkLeap", "linkStand"]);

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

// A dap: the hands meet so far down from their shoulders (feet, a typical
// man's), and pulled in on each other lower; his fingers so far up as he
// reaches ahead for it (a share); his elbow down, a little out and behind him.
const DAP_LOW = 0.62;
const DAP_LOW_IN = 0.86;
const DAP_UP = 0.85;
const DAP_ELBOW = { out: 0.4, back: 0.7 } as const;
// His other hand on the man's shoulder: on the outside of it, so far out
// from the joint and down from it (feet, a typical man's).
const DAP_ON = { out: 0.3, down: 0.16, up: 0.35 } as const;
// Pulled in, his other arm round the man's back: over his shoulder, or - the
// shorter of them - under his arm.
const DAP_ROUND: [Lie, Lie] = [
	{ up: 0.76, wrist: 48, tip: -8, rise: -0.03 },
	{ up: 0.6, wrist: 48, tip: -8, rise: 0.06 },
];

// A hand on his shoulder: the wrist so far out along it toward whoever's
// hand it is, and up off it (feet: the shoulder's own thickness, and the
// hand's); its pats that far up off it, so many of them. The palm down on
// it, the fingers over it to his back.
const ON_SHOULDER = { out: 0.3, up: 0.24, pat: 0.09, pats: 3 } as const;
// A hand flat on the back of the man beside him: how far up it as near as it
// is to his own chest's height (a share of the way from hips to shoulders),
// how far round from the middle of it, toward him, his wrist and his
// fingertips are (degrees).
const ON_BACK = { low: 0.4, high: 0.82, wrist: 34, tip: -14, drop: 0.35 };
// Arm in arm: over his shoulders so high up it, or - a man a good deal taller
// than him, or whose arm is over his - round his back lower down; no further
// off him than this (feet), nor further ahead of him or behind than beside him.
const LINK = {
	over: 1.02,
	under: 0.62,
	near: 3.1,
	wrist: 30,
	tip: -22,
} as const;
// (Leaning over to him for it, if he is out of reach: so far at most.)
const LEAN_TO = 16;

// A phone to his ear: his ear, from the middle of his head (its radii:
// ahead, out to the side, up); the way his jaw goes from it, in to his
// mouth; and his wrist from there: so far down it, out from it and back
// (feet).
const EAR = { f: 0.02, s: 0.98, u: -0.12 } as const;
const JAW = { f: 0.42, s: -0.12, u: -0.9 } as const;
const AT_EAR = { down: 0.44, out: 0.2, back: 0.12 } as const;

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
	const d = depthAt(T, up, -c);
	const out = norm({
		x: (b[0] * c) / d + (l[0] * s) / w,
		y: (b[1] * c) / d + (l[1] * s) / w,
		z: 0,
	});
	return {
		at: {
			x: mix(T.a.x, T.b.x, up) + b[0] * c * d + l[0] * s * w + out.x * off,
			y: mix(T.a.y, T.b.y, up) + b[1] * c * d + l[1] * s * w + out.y * off,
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
	pat = side < 0 ? me.q.hugPat : 0,
): HandOn | undefined => {
	if (hug <= 0) {
		return undefined;
	}
	const { q, st } = me;
	// (Facing him, his right arm comes round the other's left side.)
	const his = -side;
	const near = q.hugIn;
	const off = COMING_OUT * (1 - smooth(hug)) + PAT_OUT * pat;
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
		skin: asHeHasIt(T, st, c, s),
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

// Two men dapping each other up: their right hands gripped midway between their
// shoulders, up between their chests, and each one's left on the other.
const dapped = (a: Man, b: Man): [PlayerState, PlayerState] => {
	const ra = bodyPoint(a.st, a.sk.armR.root);
	const rb = bodyPoint(b.st, b.sk.armR.root);
	const near = Math.min(a.q.hugIn, b.q.hugIn);
	const low = (m: Man, r: Pt3) =>
		r.z - (mix(DAP_LOW, DAP_LOW_IN, near) * m.body.upper) / 0.9;
	const spot = {
		x: (ra.x + rb.x) / 2,
		y: (ra.y + rb.y) / 2,
		z: (low(a, ra) + low(b, rb)) / 2,
	};
	const tall = shoulders(a) >= shoulders(b);
	const one = (m: Man, him: Man, over: boolean): PlayerState => {
		const go = { x: Math.cos(m.st.yaw), y: Math.sin(m.st.yaw), z: 0 };
		const left = { x: go.y, y: -go.x, z: 0 };
		const fingers = norm({ x: go.x, y: go.y, z: DAP_UP / 0.55 });
		const w = m.q.shake;
		const back = SHAKE_BACK + 0.3 * (1 - smooth(w));
		const R: HandOn | undefined =
			w > 0
				? {
						at: toBody(m.st, {
							x: spot.x - fingers.x * back - left.x * SHAKE_SIDE,
							y: spot.y - fingers.y * back - left.y * SHAKE_SIDE,
							z: spot.z - fingers.z * back,
						}),
						fingers: wayIn(m.st, fingers),
						palm: wayIn(m.st, left),
						elbow: wayIn(
							m.st,
							norm({
								x: -left.x * DAP_ELBOW.out - go.x * DAP_ELBOW.back,
								y: -left.y * DAP_ELBOW.out - go.y * DAP_ELBOW.back,
								z: -1,
							}),
						),
						w: smooth(w),
					}
				: undefined;
		const L =
			m.st.anim === "dapHug"
				? armRound(
						m,
						torsoOn(him),
						1,
						DAP_ROUND[over ? 0 : 1],
						m.q.hugF,
						m.q.hugPat,
					)
				: onShoulder(m, him, m.q.hugF);
		if (L) {
			// (Out to his own side, the whole way in and back out.)
			L.elbow = wayIn(m.st, norm({ ...left, z: -0.35 }));
		}
		return {
			...m.st,
			hold: { ...NONE, ...(R ? { R } : {}), ...(L ? { L } : {}) },
		};
	};
	return [one(a, b, tall), one(b, a, !tall)];
};
// TWO MEN SLAPPING HANDS: palm to palm at the one spot between their shoulders
// that both their arms get to, whatever their sizes (see mingle.ts fiveAt).
const FIVE_ELBOW = { out: 0.45, down: 0.9 } as const;
const PALM = 0.055;
const fived = (a: Man, b: Man): [PlayerState, PlayerState] => {
	const style = a.st.anim as Five;
	const which = (m: Man) => (m.st.mirror ? "L" : "R");
	const root = (m: Man) =>
		bodyPoint(m.st, which(m) === "L" ? m.sk.armL.root : m.sk.armR.root);
	const ra = root(a);
	const rb = root(b);
	const { u, out } = fiveAt(style, [a.body, ra.z], [b.body, rb.z]);
	const k = out[0] / (out[0] + out[1]);
	const spot = { x: mix(ra.x, rb.x, k), y: mix(ra.y, rb.y, k) };
	const way = norm({ x: rb.x - ra.x, y: rb.y - ra.y, z: 0 });
	const low = style === "lowFive";
	const ahead = low ? FIVE_HAND.low : FIVE_HAND.high;
	const up = Math.sqrt(1 - ahead * ahead);
	const one = (m: Man, dir: 1 | -1): PlayerState => {
		const w = smooth(m.q.shake);
		if (w <= 0) {
			return m.st;
		}
		const go = { x: way.x * dir, y: way.y * dir, z: 0 };
		const hand = which(m);
		const side = hand === "R" ? 1 : -1;
		// (In across him: a right hand's palm to his left. Up high, at the man.)
		const inward = { x: go.y * side, y: -go.x * side, z: 0 };
		const palm = low ? inward : go;
		const half = m.body.handR * 1.1;
		const on: HandOn = {
			at: toBody(m.st, {
				x: spot.x - go.x * half * ahead - palm.x * PALM,
				y: spot.y - go.y * half * ahead - palm.y * PALM,
				z: u,
			}),
			fingers: wayIn(m.st, { x: go.x * ahead, y: go.y * ahead, z: up }),
			palm: wayIn(m.st, palm),
			elbow: wayIn(
				m.st,
				norm({
					x: -inward.x * FIVE_ELBOW.out,
					y: -inward.y * FIVE_ELBOW.out,
					z: -FIVE_ELBOW.down,
				}),
			),
			w,
		};
		return { ...m.st, hold: { ...NONE, [hand]: on } };
	};
	return [one(a, 1), one(b, -1)];
};
const clasped = (a: Man, b: Man): [PlayerState, PlayerState] =>
	isFive(a.st.anim) ? fived(a, b) : dapped(a, b);

// (His left hand on the outside of the other man's right shoulder.)
const onShoulder = (me: Man, him: Man, w: number): HandOn | undefined => {
	if (w <= 0) {
		return undefined;
	}
	const k = him.body.H / 7;
	const his = him.sk.armR.root;
	const at = bodyPoint(him.st, {
		f: his.f,
		s: his.s - DAP_ON.out * k,
		u: his.u - DAP_ON.down * k,
	});
	const go = { x: Math.cos(me.st.yaw), y: Math.sin(me.st.yaw) };
	const left = { x: go.y, y: -go.x, z: 0 };
	const fingers = norm({ x: go.x, y: go.y, z: DAP_ON.up });
	const back = SHAKE_BACK + COMING_OUT * (1 - smooth(w));
	return {
		at: toBody(me.st, {
			x: at.x - fingers.x * back,
			y: at.y - fingers.y * back,
			z: at.z - fingers.z * back,
		}),
		fingers: wayIn(me.st, fingers),
		palm: wayIn(me.st, { x: -left.x, y: -left.y, z: 0 }),
		elbow: wayIn(me.st, left),
		w: smooth(w * 1.1),
		grip: "open",
	};
};

// HIS HANDS AT WORK ON HIM (Beat.tends): a trainer taping an ankle, loosening
// a shoulder; a hand laid on a man's back as he is talked to. The scene says
// whose, and which part of him; where that is, which way each hand comes to
// it and how far he bends for it are worked out from the two of them.
//
// On a leg: so far down it from his knee (0 to 1), how thick it is there
// (feet, a typical man's); his hands each side of its top (degrees round
// it), one a little ahead of the other along it (feet).
const SHIN = { thick: 0.17, round: 66, apart: 0.12 };
const LEGS = {
	ankleR: { leg: "legR", along: 0.92 },
	ankleL: { leg: "legL", along: 0.92 },
	calfR: { leg: "legR", along: 0.45 },
	calfL: { leg: "legL", along: 0.45 },
} as const;
// On his shoulders, a hand on each: so far in from the joint to his neck,
// so far up off it.
const SHOULDER = { in: 0.3, thick: 0.27 };
const isLeg = (part: Tended["part"]): part is keyof typeof LEGS =>
	Object.hasOwn(LEGS, part);
export type Tended = {
	pid: number;
	part: keyof typeof LEGS | "shoulders";
	// What his hands do there: go round it and round it (tape), press along
	// it (work), or lie on it - one of them, if so.
	how: "wrap" | "work" | "rest";
	one?: "R" | "L";
	// How much they are on it (0 to 1: coming to it, coming off it), and how
	// far through what they do (it goes round at each whole one).
	w: number;
	phase: number;
};
// How far he bends to it at the most (degrees), and how much of his arm's
// reach it is to be within; how far off it his hands start and end; how far
// round it, along it, they go at it.
const TEND_LEAN = 34;
const TEND_REACH = 0.86;
const TEND_OFF = 0.4;
const WRAP_ROUND = 34;
const WORK_ALONG = 0.1;
// (From his wrist to the middle of his palm and fingers, feet.)
const HALF_HAND = 0.26;
const cross = (a: Pt3, b: Pt3): Pt3 => ({
	x: a.y * b.z - a.z * b.y,
	y: a.z * b.x - a.x * b.z,
	z: a.x * b.y - a.y * b.x,
});
const dot = (a: Pt3, b: Pt3) => a.x * b.x + a.y * b.y + a.z * b.z;
const less = (a: Pt3, b: Pt3): Pt3 => ({
	x: a.x - b.x,
	y: a.y - b.y,
	z: a.z - b.z,
});
const plus = (a: Pt3, b: Pt3, k: number): Pt3 => ({
	x: a.x + b.x * k,
	y: a.y + b.y * k,
	z: a.z + b.z * k,
});
// (The rest of a way, square to another.)
const square = (a: Pt3, k: Pt3) => norm(plus(a, k, -dot(a, k)));
const tended = (me0: Man, him: Man, on: Tended): PlayerState => {
	const his = (v: V3) => bodyPoint(him.st, v);
	const size = him.body.headR / 0.4;
	const middle = (m: Man) => {
		const r = bodyPoint(m.st, m.sk.armR.root);
		return plus(r, less(bodyPoint(m.st, m.sk.armL.root), r), 0.5);
	};
	const leg = isLeg(on.part) ? LEGS[on.part] : undefined;
	const mid = leg
		? his(him.sk[leg.leg].mid)
		: plus(his(him.sk.chest), { x: 0, y: 0, z: 1 }, 0.2);
	const end = leg ? his(him.sk[leg.leg].end) : mid;
	const spot = leg ? plus(mid, less(end, mid), leg.along) : mid;
	// Bent to it no further than it takes to reach it.
	const reach = (me0.body.upper + me0.body.fore) * TEND_REACH;
	let me = me0;
	let lean = 0;
	for (let i = 0; i < 4; i++) {
		const d = less(middle(me), spot);
		const past = Math.hypot(d.x, d.y, d.z) - reach;
		if (past < 0.02 || lean >= TEND_LEAN) {
			break;
		}
		lean = Math.min(TEND_LEAN, lean + past * 26);
		me = held(me0, { ...NONE, lean: lean * on.w });
	}
	const right = {
		x: -Math.sin(me.st.yaw),
		y: Math.cos(me.st.yaw),
		z: 0,
	};
	const turn = 2 * Math.PI * on.phase;
	// Where each hand is on him: the spot, the way out of him there, and the
	// way it works along him.
	const lies = (side: 1 | -1): { p: Pt3; out: Pt3; k: Pt3; thick: number } => {
		if (!leg) {
			// (Whichever shoulder is on that side of him.)
			const neck = his(him.sk.chest);
			const joint = [him.sk.armR, him.sk.armL]
				.map((arm) => his(arm.root))
				.toSorted((a, b) => side * dot(less(b, a), right))[0]!;
			const k = norm(less(joint, neck));
			const p = plus(joint, less(neck, joint), SHOULDER.in);
			const back = less(middle(me), p);
			return {
				p,
				out: square(plus({ x: 0, y: 0, z: 1 }, norm(back), 0.35), k),
				k,
				thick: SHOULDER.thick,
			};
		}
		const k = norm(less(end, mid));
		const top = square(less(middle(me), spot), k);
		const over = cross(k, top);
		const rs = on.one ? 0 : side * Math.sign(dot(right, over) || 1);
		const ra = on.one ? 0 : side * Math.sign(dot(right, k) || 1);
		const round =
			(rs * SHIN.round +
				(on.how === "wrap" ? side * Math.sin(turn) * WRAP_ROUND : 0)) *
			RAD;
		return {
			p: plus(spot, k, ra * SHIN.apart),
			out: norm(
				plus(
					{
						x: top.x * Math.cos(round),
						y: top.y * Math.cos(round),
						z: top.z * Math.cos(round),
					},
					over,
					Math.sin(round),
				),
			),
			k,
			thick: SHIN.thick,
		};
	};
	const hand = (side: 1 | -1): HandOn => {
		const { p: p0, out, k, thick } = lies(side);
		const p =
			on.how === "work"
				? plus(p0, k, Math.sin(turn + (side > 0 ? 0 : 1.9)) * WORK_ALONG)
				: p0;
		// (His fingers on over it from his wrist, away from him, his palm on
		// it: his wrist back from the spot by half a hand.)
		const root = bodyPoint(me.st, side > 0 ? me.sk.armR.root : me.sk.armL.root);
		const go = square(less(p, root), out);
		const off = thick * size + HAND_PAD * 0.5 + TEND_OFF * (1 - smooth(on.w));
		return {
			at: toBody(me.st, plus(plus(p, out, off), go, -HALF_HAND)),
			fingers: wayIn(me.st, go),
			palm: wayIn(me.st, { x: -out.x, y: -out.y, z: -out.z }),
			elbow: wayIn(
				me.st,
				norm({ x: right.x * side, y: right.y * side, z: -0.8 }),
			),
			w: smooth(on.w),
		};
	};
	return {
		...me.st,
		hold: {
			...(me.st.hold ?? NONE),
			...(on.one === "L" ? {} : { R: hand(1) }),
			...(on.one === "R" ? {} : { L: hand(-1) }),
		},
	};
};

// Her hand up onto the near shoulder of the man beside her: whichever of her
// hands is on his side.
const comforting = (me0: Man, him: Man): PlayerState => {
	const w = me0.q.hugN;
	const { st } = me0;
	const between = norm({ x: him.st.x - st.x, y: him.st.y - st.y, z: 0 });
	const left = between.x * Math.sin(st.yaw) - between.y * Math.cos(st.yaw) > 0;
	const sides = [him.sk.armR.root, him.sk.armL.root].map((r) =>
		bodyPoint(him.st, r),
	) as [Pt3, Pt3];
	const far = (p: Pt3) => (p.x - st.x) * between.x + (p.y - st.y) * between.y;
	const [near, other] =
		far(sides[0]) < far(sides[1]) ? sides : [sides[1], sides[0]];
	// (Out along his shoulders, from the far one to the near.)
	const out = norm({ x: near.x - other.x, y: near.y - other.y, z: 0 });
	const back = { x: -Math.cos(him.st.yaw), y: -Math.sin(him.st.yaw) };
	const pat =
		ON_SHOULDER.pat *
		Math.sin(
			Math.PI * ON_SHOULDER.pats * clamp((st.phase - 0.4) / 0.25, 0, 1),
		) **
			2;
	const spot = {
		x: near.x + out.x * ON_SHOULDER.out + back.x * 0.08,
		y: near.y + out.y * ON_SHOULDER.out + back.y * 0.08,
		z: near.z + ON_SHOULDER.up + pat,
	};
	const reach = (me0.body.upper + me0.body.fore) * 0.96;
	const short = (m: Man) => {
		const r = bodyPoint(m.st, left ? m.sk.armL.root : m.sk.armR.root);
		return Math.hypot(spot.x - r.x, spot.y - r.y, spot.z - r.z) - reach;
	};
	let me = me0;
	const s0 = short(me0);
	if (s0 > 0 && w > 0) {
		// (As far over to him as gets it there.)
		const s1 = short(
			manOf({ ...st, hold: { ...NONE, lean: LEAN_TO } }, me0.body),
		);
		const lean = s1 < s0 ? LEAN_TO * clamp(s0 / (s0 - s1), 0, 1) : 0;
		me = manOf({ ...st, hold: { ...NONE, lean: lean * w } }, me0.body);
	}
	const fingers = norm({
		x: -out.x * 0.75 + back.x * 0.6,
		y: -out.y * 0.75 + back.y * 0.6,
		z: 0.02,
	});
	const on: HandOn = {
		at: toBody(st, spot),
		fingers: wayIn(st, fingers),
		palm: wayIn(st, { x: 0, y: 0, z: -1 }),
		elbow: wayIn(st, norm({ x: -back.x * 0.35, y: -back.y * 0.35, z: -1 })),
		w: smooth(w),
	};
	return {
		...me.st,
		hold: { ...(me.st.hold ?? NONE), ...(left ? { L: on } : { R: on }) },
	};
};

// His arm round behind the man beside him, for a picture: his hand flat on his
// back, whichever of his arms is on that side, straight across behind him.
const behind = (me: Man, him: Man): PlayerState => {
	const w = me.q.hugN;
	const { st } = me;
	const way = norm({ x: him.st.x - st.x, y: him.st.y - st.y, z: 0 });
	const left = way.x * Math.sin(st.yaw) - way.y * Math.cos(st.yaw) > 0;
	const T = torsoOn(him);
	const root = bodyPoint(st, left ? me.sk.armL.root : me.sk.armR.root);
	const up = clamp(
		(root.z - ON_BACK.drop - T.a.z) / Math.max(0.1, T.b.z - T.a.z),
		ON_BACK.low,
		ON_BACK.high,
	);
	// (Stood on his left, his hand comes to him from there.)
	const his =
		way.x * Math.sin(him.st.yaw) - way.y * Math.cos(him.st.yaw) > 0 ? -1 : 1;
	const wrist = onBack(T, up, his * ON_BACK.wrist, 0);
	const tip = onBack(T, up, his * ON_BACK.tip, 0);
	const back = { x: -Math.cos(st.yaw), y: -Math.sin(st.yaw) };
	const on: HandOn = {
		at: toBody(st, wrist.at),
		fingers: wayIn(
			st,
			norm({
				x: tip.at.x - wrist.at.x,
				y: tip.at.y - wrist.at.y,
				z: 0,
			}),
		),
		palm: wayIn(st, { x: -wrist.out.x, y: -wrist.out.y, z: 0 }),
		elbow: wayIn(st, norm({ x: back.x, y: back.y, z: -0.6 })),
		w: smooth(w),
	};
	return {
		...st,
		hold: { ...(st.hold ?? NONE), ...(left ? { L: on } : { R: on }) },
	};
};

// Arm in arm with the men either side of him: the taller of any two of them has
// his arm over the other's shoulders, the other his round the taller's back.
const linked = (
	me: Man,
	all: readonly PlayerState[],
	bodyFor: (pid: number) => Body,
): PlayerState => {
	const { st } = me;
	const right = { x: -Math.sin(st.yaw), y: Math.cos(st.yaw) };
	const armTo = (side: 1 | -1): HandOn | undefined => {
		const w = side > 0 ? me.q.hugN : me.q.hugF;
		let him: PlayerState | undefined;
		let near: number = LINK.near;
		for (const o of all) {
			const x = o.x - st.x;
			const y = o.y - st.y;
			const d = Math.hypot(x, y);
			if (
				o !== st &&
				o.shown &&
				o.team === st.team &&
				d < near &&
				(x * right.x + y * right.y) * side > d * 0.72
			) {
				near = d;
				him = o;
			}
		}
		if (!him || w <= 0) {
			return undefined;
		}
		const other = manOf(him, bodyFor(him.pid));
		const by = shoulders(me) - st.z - (shoulders(other) - him.z);
		const over = by === 0 ? st.pid < him.pid : by > 0;
		const T = torsoOn(other);
		const his =
			(st.x - him.x) * Math.sin(him.yaw) - (st.y - him.y) * Math.cos(him.yaw) >
			0
				? 1
				: -1;
		const up = over ? LINK.over : LINK.under;
		// (Across behind him, onto the far side of his back.)
		const wrist = onBack(T, up, his * LINK.wrist, over ? 0.04 : 0);
		const tip = onBack(T, up - (over ? 0.12 : 0), his * LINK.tip, 0);
		const back = { x: -Math.cos(st.yaw), y: -Math.sin(st.yaw) };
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
			palm: wayIn(st, { x: -wrist.out.x, y: -wrist.out.y, z: 0 }),
			elbow: wayIn(st, norm({ x: back.x, y: back.y, z: over ? 0.1 : -0.6 })),
			w: smooth(w),
		};
	};
	const R = armTo(1);
	const L = armTo(-1);
	return R || L
		? {
				...st,
				hold: {
					...(st.hold ?? NONE),
					...(R ? { R } : {}),
					...(L ? { L } : {}),
				},
			}
		: st;
};

// His phone up to his right ear (his left, the other way round).
const calling = (m: Man): PlayerState => {
	const side = m.st.mirror ? 1 : -1;
	const r = m.body.headR;
	const { head } = m.sk;
	const way = (v: { f: number; s: number; u: number }): V3 => {
		const l = Math.hypot(v.f, v.s, v.u);
		return { f: v.f / l, s: (side * v.s) / l, u: v.u / l };
	};
	const jaw = way(JAW);
	const on: HandOn = {
		at: {
			f: head.f + r * EAR.f + jaw.f * AT_EAR.down - AT_EAR.back,
			s: head.s + side * (r * EAR.s + AT_EAR.out) + jaw.s * AT_EAR.down,
			u: head.u + r * EAR.u + jaw.u * AT_EAR.down,
		},
		fingers: way({ f: -0.22, s: -0.02, u: 1 }),
		palm: way({ f: 0.25, s: -1, u: 0 }),
		elbow: way({ f: 0.35, s: 0.55, u: -1 }),
		w: smooth(Math.max(m.q.hugN, m.q.hugF)),
		grip: "cradle",
	};
	return {
		...m.st,
		hold: { ...NONE, ...(side < 0 ? { R: on } : { L: on }) },
	};
};

// WHO HAS HOLD OF WHOM: of the men at one of these moves, each with the nearest
// of the rest still without anybody. (Dapping each other up on the floor, they
// have had hold of each other since their arms were kept off the rest.)
const pairsOf = (
	all: readonly PlayerState[],
	moves: ReadonlySet<AnimName>,
): [number, number][] => {
	const left = all.flatMap((st, i) =>
		st.shown && moves.has(st.anim) && !(moves === CLASPS && st.hold) ? [i] : [],
	);
	const out: [number, number][] = [];
	while (left.length > 1) {
		const i = left.shift()!;
		const p = all[i]!;
		let k = -1;
		let near = isFive(p.anim) ? FIVE_NEAR : NEAR;
		for (const [n, j] of left.entries()) {
			// (Both of them at the same thing.)
			if (moves === CLASPS && all[j]!.anim !== p.anim) {
				continue;
			}
			const d = Math.hypot(all[j]!.x - p.x, all[j]!.y - p.y);
			if (d < near) {
				near = d;
				k = n;
			}
		}
		if (k >= 0) {
			out.push([i, left.splice(k, 1)[0]!]);
		}
	}
	return out;
};
// The men on the floor dapping each other up or slapping hands, palm to palm (`hold` on
// their states) - before any of their arms are kept out of anybody (see
// handsOff.ts), and that the last of it.
export const dapsOn = (
	players: readonly PlayerState[],
	bodyFor: (pid: number) => Body,
): void => {
	for (const [i, j] of pairsOf(players, CLASPS)) {
		const p = players[i]!;
		const o = players[j]!;
		const [a, b] = clasped(manOf(p, bodyFor(p.pid)), manOf(o, bodyFor(o.pid)));
		for (const [st, { hold }] of [
			[p, a],
			[o, b],
		] as const) {
			if (hold) {
				holdOnto(st, hold);
			}
		}
	}
};

// Everybody at a moment, those with hold of each other holding on, and those
// at work on somebody with their hands on him.
export const holdOn = (
	all: PlayerState[],
	bodyFor: (pid: number) => Body,
): PlayerState[] => {
	let out: PlayerState[] | undefined;
	for (const [moves, solve] of [
		[HUGS, hugged],
		[SHAKES, shaken],
		[CLASPS, clasped],
	] as const) {
		for (const [i, j] of pairsOf(all, moves)) {
			const p = all[i]!;
			const o = all[j]!;
			out ??= [...all];
			[out[i], out[j]] = solve(
				manOf(p, bodyFor(p.pid)),
				manOf(o, bodyFor(o.pid)),
			);
		}
	}
	for (const [i, st] of all.entries()) {
		const on = st.tends;
		// (Coming out of it, too: his arm off the other man over a moment.)
		if (
			st.shown &&
			(LINKS.has(st.anim) || (st.from && LINKS.has(st.from.anim)))
		) {
			const has = linked(manOf(st, bodyFor(st.pid)), all, bodyFor);
			if (has !== st) {
				out ??= [...all];
				out[i] = has;
			}
			continue;
		}
		if (on && st.shown && on.w > 0) {
			const his = (out ?? all).find((o) => o.pid === on.pid);
			if (his?.shown) {
				out ??= [...all];
				out[i] = tended(
					manOf(st, bodyFor(st.pid)),
					manOf(his, bodyFor(his.pid)),
					on,
				);
			}
			continue;
		}
		if (
			!st.shown ||
			(st.anim !== COMFORTS && st.anim !== CALLS && st.anim !== BESIDE)
		) {
			continue;
		}
		const me = manOf(st, bodyFor(st.pid));
		if (st.anim === CALLS) {
			out ??= [...all];
			out[i] = calling(me);
			continue;
		}
		if (st.anim === BESIDE) {
			// (The nearest to him, but another reaching round behind somebody.)
			let next: PlayerState | undefined;
			let near = NEAR;
			for (const o of all) {
				const d = Math.hypot(o.x - st.x, o.y - st.y);
				if (o !== st && o.shown && o.anim !== BESIDE && d < near) {
					near = d;
					next = o;
				}
			}
			if (next) {
				out ??= [...all];
				out[i] = behind(me, manOf(next, bodyFor(next.pid)));
			}
			continue;
		}
		// Whoever is beside her, on the side she is turned to.
		let him: PlayerState | undefined;
		let most = -Infinity;
		const to = st.yaw + (st.look ?? 0) * RAD;
		for (const o of all) {
			const d = Math.hypot(o.x - st.x, o.y - st.y);
			const facing =
				((o.x - st.x) * Math.cos(to) + (o.y - st.y) * Math.sin(to)) /
				Math.max(d, 0.1);
			// (The man on the phone beside her, too: anybody but another with
			// a hand out.)
			if (
				o !== st &&
				o.shown &&
				o.anim !== COMFORTS &&
				d < NEAR &&
				facing > most
			) {
				most = facing;
				him = o;
			}
		}
		if (him) {
			out ??= [...all];
			out[i] = comforting(me, manOf(him, bodyFor(him.pid)));
		}
	}
	return out ?? all;
};
