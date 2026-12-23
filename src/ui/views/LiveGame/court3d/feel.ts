// A HAND ON THE MAN. In the lane and round it two men of the two teams are
// hardly ever within an arm of each other and not touching (uncut game film,
// 12-23: fourteen times in sixteen one of them has a hand on the other). A man
// guarding has his on the man's hip or his ribs - to know where he is while he
// looks at the ball, and to feel him go; one straight out onto his chest or his
// back holds him off at arm's length; up on each other it is his forearm that
// is on him, across his back or in his side. The man with a spot to keep has
// an arm on the one after it. Ours stood there with their arms as they would
// have had them with nobody there: a hand on the man five times in a hundred
// two feet apart, none at three.
//
// Here: which of a man's arms would go to a man where that one is
// (whichArm), and where a hand of his goes on him and how the arm gets there
// (handOnHim), from the two bodies as they are drawn at the moment - so it
// stays on him as they both go. Who has one on whom, and when, is worked out
// from the floor, step by step, and eased between: see evaluate.ts feelNow,
// feelsAt; put on him: see handsOff.ts handsOnThem.
import { onTorso, type Torso } from "./bodyShape.ts";
import type { Pt3 } from "./geometry.ts";
import {
	type AnimName,
	type Body,
	elbowFrame,
	type HandOn,
	type V3,
} from "./poses.ts";

// One man he has a hand on, or two: whose body, how much of his right arm and
// his left is on it (0 to 1), where on him (see handOnHim).
export type Feel = {
	readonly pid: number;
	readonly R: number;
	readonly L: number;
	readonly up: number;
	readonly round: number;
};

// His arms his own, to put on a man: stood or going, nothing else being done
// with them.
export const FEELS: ReadonlySet<AnimName> = new Set<AnimName>([
	"easy",
	"stance",
	"ready",
	"help",
	"walk",
	"jog",
	"run",
	"drift",
	"back",
	"backWalk",
	"sideStep",
	"slide",
	"shuffle",
	"fight",
	"bump",
	"boxOut",
	"boxOutHigh",
	"boxOutWide",
]);

const smooth01 = (x: number) => {
	const k = Math.max(0, Math.min(1, x));
	return k * k * (3 - 2 * k);
};

// How well an arm gets to a man that way from him (degrees round from the way
// he faces, its own side positive): all the way from a little across him to
// straight out at his side; none of it back past his shoulder, or round the
// other side of him.
const ARM_OUT = [95, 140] as const;
const ARM_ACROSS = [25, 75] as const;
const reaches = (deg: number): number =>
	deg >= 0
		? 1 - smooth01((deg - ARM_OUT[0]) / (ARM_OUT[1] - ARM_OUT[0]))
		: 1 - smooth01((-deg - ARM_ACROSS[0]) / (ARM_ACROSS[1] - ARM_ACROSS[0]));
// (Its own side of him, the arm for it: this much more for it, straight out
// to that side.)
const OWN_SIDE = 0.9;
// (One arm for it and not the other: all of the one, from this much more for
// it.)
const ONE_ARM = 0.16;
// How much each of his arms (right, left) would be on a man `deg` round to
// his left. `rather`: which he would sooner use, -1 (his right) to 1;
// `both`: how much he has the other one on him too, a man in front of him.
export const whichArm = (
	deg: number,
	rather: number,
	both: number,
): [number, number] => {
	const r = reaches(-deg);
	const l = reaches(deg);
	const by =
		OWN_SIDE * Math.sin((deg * Math.PI) / 180) + rather * 0.35 + (l - r);
	const k = smooth01(0.5 + by / (2 * ONE_ARM));
	return [r * Math.max(1 - k, both), l * Math.max(k, both)];
};

// Where his hand is on him (feet, off his surface, his palm's middle).
const ON = 1.1;
// Up on him it goes on across the front of its own man, his forearm along
// him: so far round him (the slope of it), from this near his body to the
// shoulder (feet) to that.
const ACROSS = 0.5;
// (And each hand its own place, as far round again as this at the most.)
const ROUND = 0.45;
const ACROSS_NEAR = [0.6, 1.4] as const;
// (An arm this share of its length away it is on him; further, out toward
// him, less and less of it to none by this much more.)
const LONG = 0.98;
const SHORT_BY = 0.6;
// (His hand from its wrist to its fingertips - see poses.ts armOn - and how
// far along it the middle of his palm is.)
const PALM = 0.5;
// (The way his fingers lie: see handOnHim.)
const FINGERS = { ahead: 0.8, across: 0.6, up: 0.6, with: 0.9 };

// (His elbow is where it goes on any arm out that way - see poses.ts
// elbowFrame - so it never has to swing round on its way there; and this much
// of it back off the man.)
const ELBOW_OFF = 0.9;
// (A man right in at his shoulder leaves his hand nowhere to go: none of it by
// this near, all of it from this far, shares of his arm.)
const IN = [0.05, 0.3] as const;
// (At arm's length his hand is as high on the man as the arm has to be to get
// there: this much of what it could be under his shoulder, at the most.)
const UNDER = 0.85;
// (And right up on him, no nearer his own shoulder than this much of his arm:
// it is down on the man's ribs or his hip, his elbow bent, not folded up
// against himself.)
const BENT = 0.55;

// A hand of his on a man's body as the two of them are drawn. `root`: his
// shoulder (the floor's frame), `yaw`: the way he faces; `side`: 1 his left
// arm, -1 his right; `T`: the man's body; `up`: how far up it (0 his hips, 1
// his chest), `round`: how far round from the nearest of it (its slope, on
// past in front of him positive); `w`: how much of the arm. None, out of
// reach.
export const handOnHim = (
	root: Pt3,
	yaw: number,
	at: Pt3,
	side: 1 | -1,
	T: Torso,
	body: Body,
	up: number,
	round: number,
	w: number,
): HandOn | undefined => {
	const long = (body.upper + body.fore) * LONG;
	// (His left, on the floor - see evaluate.ts bodyPoint.)
	const lx = Math.sin(yaw);
	const ly = -Math.cos(yaw);
	const T0 = T.a;
	const T1 = T.b;
	// How far off his body the shoulder is, at the height of it.
	const off = (u: number) => {
		const x = root.x - T0.x - (T1.x - T0.x) * u;
		const y = root.y - T0.y - (T1.y - T0.y) * u;
		return { x, y, d: Math.hypot(x, y) || 1e-6 };
	};
	const out = (dx: number, dy: number, u: number) => {
		const sx = T.sa[0] + (T.sb[0] - T.sa[0]) * u;
		const sy = T.sa[1] + (T.sb[1] - T.sa[1]) * u;
		const n = Math.hypot(sx, sy) || 1;
		const wide = T.wa + (T.wb - T.wa) * u;
		const s = (dx * sx + dy * sy) / n / wide;
		const f = (dx * sy - dy * sx) / n / T.d;
		return 1 / Math.hypot(s, f);
	};
	const near = off(up);
	const gap = near.d - out(near.x / near.d, near.y / near.d, up);
	// (No further down than the arm gets that far out, and well short of it near
	// the end of it: straight along its reach the hand shot up him as he went.)
	const under = (l: number) => l * Math.max(0, 1 - (Math.max(0, gap) / l) ** 2);
	const drop = UNDER * under(long);
	const bent = 0.9 * under(BENT * long);
	const z = Math.min(
		Math.max(T0.z + (T1.z - T0.z) * up, root.z - drop),
		root.z - Math.min(bent, drop),
	);
	const u = Math.max(-0.1, Math.min(1, (z - T0.z) / (T1.z - T0.z || 1e-6)));
	const q = off(u);
	const slope =
		round * ROUND +
		ACROSS *
			(1 -
				smooth01((gap - ACROSS_NEAR[0]) / (ACROSS_NEAR[1] - ACROSS_NEAR[0])));
	let dx = q.x / q.d - side * lx * slope;
	let dy = q.y / q.d - side * ly * slope;
	const dn = Math.hypot(dx, dy) || 1e-6;
	dx /= dn;
	dy /= dn;
	const r = out(dx, dy, u);
	// (On him as he leans, not as he would be standing up straight.)
	const {
		at: { x: px, y: py, z: pz },
		off: n,
	} = onTorso(
		T,
		T0.x + (T1.x - T0.x) * u + dx * r,
		T0.y + (T1.y - T0.y) * u + dy * r,
		T0.z + (T1.z - T0.z) * u,
		ON,
	);
	// His fingers laid along him: round him, ahead of his own man and across in
	// front of him, up a man's chest, down over his hip.
	const c = Math.cos(yaw);
	const s = Math.sin(yaw);
	let vx = c * FINGERS.ahead - side * lx * FINGERS.across;
	let vy = s * FINGERS.ahead - side * ly * FINGERS.across;
	let vz =
		FINGERS.up +
		((pz - root.z) / Math.hypot(px - root.x, py - root.y, pz - root.z)) *
			FINGERS.with;
	const flat = vx * n.x + vy * n.y + vz * n.z;
	vx -= flat * n.x;
	vy -= flat * n.y;
	vz -= flat * n.z;
	const fn = Math.hypot(vx, vy, vz) || 1e-6;
	vx /= fn;
	vy /= fn;
	vz /= fn;
	const hand = body.handR * 2.2 * PALM;
	const wx = px - vx * hand;
	const wy = py - vy * hand;
	const wz = pz - vz * hand;
	const far = Math.hypot(wx - root.x, wy - root.y, wz - root.z);
	const much =
		w *
		(1 - smooth01((far / long - 1) / SHORT_BY)) *
		smooth01((far / long - IN[0]) / (IN[1] - IN[0]));
	if (much < 0.01) {
		return undefined;
	}
	const way = (x: number, y: number, k: number): V3 => ({
		f: x * c + y * s,
		s: x * s - y * c,
		u: k,
	});
	const k = way((wx - root.x) / far, (wy - root.y) / far, (wz - root.z) / far);
	const back = way(n.x, n.y, n.z);
	const { from } = elbowFrame(k, side);
	const e = {
		f: from.f + ELBOW_OFF * back.f,
		s: from.s + ELBOW_OFF * back.s,
		u: from.u + ELBOW_OFF * back.u,
	};
	const en = Math.hypot(e.f, e.s, e.u) || 1;
	return {
		at: way(wx - at.x, wy - at.y, wz - at.z),
		fingers: way(vx, vy, vz),
		palm: way(-n.x, -n.y, -n.z),
		elbow: { f: e.f / en, s: e.s / en, u: e.u / en },
		w: much,
		grip: "open",
	};
};

// His hand on its way from one man to another, `k` of the way there (0 to 1).
export const handBetween = (a: HandOn, b: HandOn, k: number): HandOn => {
	const m = (p: V3, q: V3): V3 => ({
		f: p.f + (q.f - p.f) * k,
		s: p.s + (q.s - p.s) * k,
		u: p.u + (q.u - p.u) * k,
	});
	const unit = (p: V3, q: V3): V3 => {
		const v = m(p, q);
		const n = Math.hypot(v.f, v.s, v.u);
		return n < 1e-3 ? p : { f: v.f / n, s: v.s / n, u: v.u / n };
	};
	return {
		...a,
		at: m(a.at, b.at),
		fingers: unit(a.fingers, b.fingers),
		palm: unit(a.palm, b.palm),
		elbow: unit(a.elbow, b.elbow),
	};
};
