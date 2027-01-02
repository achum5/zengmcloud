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
import { depthAt, onTorso, outFrom, type Torso } from "./bodyShape.ts";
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
// (How far under his shoulder a hand goes, shares of his upper arm: on a man
// that close to it, on one that far off - shares of his forearm.)
const LOW_BY = [0.6, 1.8] as const;
const LOW_FROM = [1, 2] as const;
// (An arm this share of its length away it is on him; further, out toward
// him, less and less of it to none by this much more.)
const LONG = 0.98;
const SHORT_BY = 0.6;
// (His hand from its wrist to its fingertips - see poses.ts armOn - and how
// far along it the middle of his palm is.)
const PALM = 0.5;
// (The way his fingers lie: see handOnHim.)
// `with`: on the way his forearm comes, so no hand is turned from its arm
// further than a wrist goes.
const FINGERS = { ahead: 0.8, across: 0.6, up: 0.6, with: 2.5 };

// (His elbow is where it goes on any arm out that way - see poses.ts
// elbowFrame - so it never has to swing round on its way there; and this much
// of it back off the man.)
const ELBOW_OFF = 0.7;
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

// (The man's body, in the frame of the one with a hand on him: `c`, `s`, the
// way that one faces.)
export const asHeHasIt = (T: Torso, at: Pt3, c: number, s: number): Torso => {
	const p = (q: Pt3): Pt3 => {
		const x = q.x - at.x;
		const y = q.y - at.y;
		return { x: x * c + y * s, y: x * s - y * c, z: q.z - at.z };
	};
	const w = ([x, y]: readonly [number, number]) =>
		[x * c + y * s, x * s - y * c] as const;
	return {
		...T,
		a: p(T.a),
		b: p(T.b),
		h: p(T.h),
		sa: w(T.sa),
		sb: w(T.sb),
		hand: 1,
	};
};

// HIS OWN ARM IN THE WAY: hanging at his side, across his ribs, it is on top of
// him there - and a hand coming to him there lies on the arm, not through it.
// Each arm of the man's (the floor's frame) as two rods, so big round (feet, on
// a man of 7.06, his own size with it: at one end of it, at the other).
type Rods = readonly { a: Pt3; b: Pt3; ra: number; rb: number }[];
const UPPER = [0.19, 0.155] as const;
const FORE = [0.16, 0.1] as const;
export const rodsOf = (
	arms: readonly (readonly [Pt3, Pt3, Pt3])[],
	size: number,
): Rods =>
	arms.flatMap(([root, mid, end]) => [
		{ a: root, b: mid, ra: UPPER[0] * size, rb: UPPER[1] * size },
		{ a: mid, b: end, ra: FORE[0] * size, rb: FORE[1] * size },
	]);
// (A hand is this thick over it, half of it; room for it under an arm out off
// him from this much on, all of it by that much more.)
const HAND_ON = 0.09;
const ROOM_UNDER = [0.03, 0.15] as const;
// (Coming onto the arm from beside it, it is up on it over this much of how
// big round it is: from there out to there.)
const BESIDE = [0.8, 1.7] as const;
// How much further off him a place at `p` goes, straight off him (`n`), to be
// on top of any of those (feet).
const overRods = (rods: Rods, p: Pt3, n: Pt3): number => {
	let most = 0;
	for (const { a, b, ra, rb } of rods) {
		const lx = b.x - a.x;
		const ly = b.y - a.y;
		const lz = b.z - a.z;
		const L = Math.hypot(lx, ly, lz) || 1e-6;
		const wx = p.x - a.x;
		const wy = p.y - a.y;
		const wz = p.z - a.z;
		const c = (n.x * lx + n.y * ly + n.z * lz) / L;
		const flat = 1 - c * c;
		if (flat < 0.1) {
			continue;
		}
		const wa = (wx * lx + wy * ly + wz * lz) / L;
		// (Where straight off him there goes by the middle of it, and how far
		// to the side of it.)
		const t0 = (wa * c - (wx * n.x + wy * n.y + wz * n.z)) / flat;
		const s0 = wa + t0 * c;
		const k = Math.max(0, Math.min(1, s0 / L));
		const R = ra + (rb - ra) * k + HAND_ON;
		if (t0 + R <= 0) {
			continue;
		}
		const by =
			Math.hypot(
				wx + n.x * t0 - (lx / L) * s0,
				wy + n.y * t0 - (ly / L) * s0,
				wz + n.z * t0 - (lz / L) * s0,
			) / R;
		const past = Math.max(0, -s0, s0 - L) / R;
		const much =
			(1 -
				smooth01(
					(Math.hypot(by, past) - BESIDE[0]) / (BESIDE[1] - BESIDE[0]),
				)) *
			(1 -
				smooth01((t0 - R - ROOM_UNDER[0]) / (ROOM_UNDER[1] - ROOM_UNDER[0])));
		if (much > 0) {
			most = Math.max(
				most,
				much * (t0 + (Math.max(0, 1 - (by * by) / 2) * R) / Math.sqrt(flat)),
			);
		}
	}
	return most;
};

// (His wrist to the middle of his palm.)
const palmAt = (body: Body) => body.handR * 2.2 * PALM;
// Which way his elbow is off the line from his shoulder to a hand on a man
// (`k`, the floor's frame): where it goes on any arm out that way, and back
// off the man (`n`, square off him).
const elbowOut = (
	kx: number,
	ky: number,
	kz: number,
	yaw: number,
	side: 1 | -1,
	n: Pt3,
): Pt3 => {
	const c = Math.cos(yaw);
	const s = Math.sin(yaw);
	const { from } = elbowFrame(
		{ f: kx * c + ky * s, s: kx * s - ky * c, u: kz },
		side,
	);
	let x = from.f * c + from.s * s + ELBOW_OFF * n.x;
	let y = from.f * s - from.s * c + ELBOW_OFF * n.y;
	let z = from.u + ELBOW_OFF * n.z;
	// (Square to the arm.)
	const l = x * kx + y * ky + z * kz;
	x -= l * kx;
	y -= l * ky;
	z -= l * kz;
	const d = Math.hypot(x, y, z) || 1;
	return { x: x / d, y: y / d, z: z / d };
};

// Where the middle of a hand of his goes on a man (`p`), which way is square off
// the man there (`n`), which way his fingers lie (`v`): see handOnHim.
const UP_MOST = 0.94;
const UP_SOFT = 0.12;
const noMore = (x: number, most: number, soft: number) => {
	const over = x - most;
	return over <= -soft
		? x
		: over >= soft
			? most
			: most - (soft - over) ** 2 / (4 * soft);
};
const spotOnHim = (
	root: Pt3,
	yaw: number,
	side: 1 | -1,
	T: Torso,
	body: Body,
	up: number,
	round: number,
): { p: Pt3; n: Pt3; v: Pt3 } => {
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
		const ahead = dx * sy - dy * sx;
		const f = ahead / n / depthAt(T, u, ahead);
		return 1 / Math.hypot(s, f);
	};
	const near = off(up);
	const gap = near.d - out(near.x / near.d, near.y / near.d, up);
	// (No further down than the arm gets that far out, and well short of it near
	// the end of it: straight along its reach the hand shot up him as he went.)
	// (Eased into: from the end of its reach down onto him, not dropped there.)
	const under = (l: number) => l * smooth01(1.35 * (1 - Math.max(0, gap) / l));
	// (Close to him, no lower than his own elbow: his forearm goes up to his
	// hand, or it hangs down off a wrist bent double.)
	const low =
		body.upper *
		(LOW_BY[0] +
			(LOW_BY[1] - LOW_BY[0]) *
				smooth01(
					(gap / body.fore - LOW_FROM[0]) / (LOW_FROM[1] - LOW_FROM[0]),
				));
	const drop = Math.min(UNDER * under(long), low);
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
	// (On him as he leans, not as he would be standing up straight - and on the
	// side of him, never over the edge onto the top of his shoulders: a hand by
	// that edge turned over from the one to the other and back.)
	const ax = T1.x - T0.x;
	const ay = T1.y - T0.y;
	const az = T1.z - T0.z;
	const lift = ((dx * ax + dy * ay) * r) / (ax * ax + ay * ay + az * az);
	const at = noMore(u, UP_MOST - lift, UP_SOFT);
	const {
		at: { x: px, y: py, z: pz },
		off: n,
	} = onTorso(
		T,
		T0.x + ax * at + dx * r,
		T0.y + ay * at + dy * r,
		T0.z + az * at,
		ON,
	);
	// His fingers laid along him: on the way his forearm comes, and round him,
	// ahead of his own man and across in front of him, up a man's chest.
	const kx = px - root.x;
	const ky = py - root.y;
	const kz = pz - root.z;
	const far = Math.hypot(kx, ky, kz) || 1e-6;
	const e = elbowOut(kx / far, ky / far, kz / far, yaw, side, n);
	// (His elbow that far along the line to his palm, and that far off it.)
	const reach = body.fore + palmAt(body);
	const along = Math.max(
		-body.upper,
		Math.min(
			body.upper,
			(far * far + body.upper * body.upper - reach * reach) / (2 * far),
		),
	);
	const bow = Math.sqrt(body.upper * body.upper - along * along) / reach;
	const on = (far - along) / far / reach;
	const c = Math.cos(yaw);
	const s = Math.sin(yaw);
	let vx =
		c * FINGERS.ahead -
		side * lx * FINGERS.across +
		(kx * on - e.x * bow) * FINGERS.with;
	let vy =
		s * FINGERS.ahead -
		side * ly * FINGERS.across +
		(ky * on - e.y * bow) * FINGERS.with;
	let vz = FINGERS.up + (kz * on - e.z * bow) * FINGERS.with;
	const flat = vx * n.x + vy * n.y + vz * n.z;
	vx -= flat * n.x;
	vy -= flat * n.y;
	vz -= flat * n.z;
	const fn = Math.hypot(vx, vy, vz) || 1e-6;
	vx /= fn;
	vy /= fn;
	vz /= fn;
	return { p: { x: px, y: py, z: pz }, n, v: { x: vx, y: vy, z: vz } };
};

// How much further off the man that hand goes, to be over whatever of his arms
// is there - all of it, from his wrist to his fingertips (feet).
export const overHim = (
	root: Pt3,
	yaw: number,
	side: 1 | -1,
	T: Torso,
	body: Body,
	up: number,
	round: number,
	rods: Rods,
): number => {
	const { p, n, v } = spotOnHim(root, yaw, side, T, body, up, round);
	const hand = palmAt(body);
	let over = 0;
	for (let k = -1; k <= 1; k++) {
		const l = hand * k;
		over = Math.max(
			over,
			overRods(
				rods,
				{ x: p.x + v.x * l, y: p.y + v.y * l, z: p.z + v.z * l },
				n,
			),
		);
	}
	return over;
};

// (How far round behind him his hand goes on a man, degrees from the way he
// faces: out on its own side, and across him.)
const HAND_OUT = [150, 179] as const;
const HAND_ACROSS = [90, 130] as const;
// A hand of his on a man's body as the two of them are drawn. `root`: his
// shoulder (the floor's frame), `yaw`: the way he faces; `side`: 1 his left
// arm, -1 his right; `T`: the man's body; `up`: how far up it (0 his hips, 1
// his chest), `round`: how far round from the nearest of it (its slope, on
// past in front of him positive); `w`: how much of the arm; `over`: that much
// further off him (see overHim); `eased`: his shoulder and the way he faces for
// where on the man it goes, and how much of it he reaches him with, worked out
// step by step (see handsOff.ts byAt). None, out of reach.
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
	over = 0,
	eased?: { root: Pt3; yaw: number; w: number },
): HandOn | undefined => {
	const long = (body.upper + body.fore) * LONG;
	const c = Math.cos(yaw);
	const s = Math.sin(yaw);
	const {
		p: { x: px, y: py, z: pz },
		n,
		v: { x: vx, y: vy, z: vz },
	} = spotOnHim(
		eased?.root ?? root,
		eased?.yaw ?? yaw,
		side,
		T,
		body,
		up,
		round,
	);
	const hand = palmAt(body);
	const wx = px + n.x * over - vx * hand;
	const wy = py + n.y * over - vy * hand;
	const wz = pz + n.z * over - vz * hand;
	const far = Math.hypot(wx - root.x, wy - root.y, wz - root.z);
	// (Round behind his shoulder an arm does not go: nor does a hand stay on a man
	// he has turned away from.)
	const lx = wx - root.x;
	const ly = wy - root.y;
	const behind =
		(Math.atan2(side * (lx * s - ly * c), lx * c + ly * s) * 180) / Math.PI;
	const much =
		w *
		(eased?.w ??
			(1 -
				smooth01(
					behind >= 0
						? (behind - HAND_OUT[0]) / (HAND_OUT[1] - HAND_OUT[0])
						: (-behind - HAND_ACROSS[0]) / (HAND_ACROSS[1] - HAND_ACROSS[0]),
				)) *
				(1 - smooth01((far / long - 1) / SHORT_BY)) *
				smooth01((far / long - IN[0]) / (IN[1] - IN[0])));
	if (much < 0.01) {
		return undefined;
	}
	const way = (x: number, y: number, k: number): V3 => ({
		f: x * c + y * s,
		s: x * s - y * c,
		u: k,
	});
	const e = elbowOut(
		(wx - root.x) / far,
		(wy - root.y) / far,
		(wz - root.z) / far,
		yaw,
		side,
		n,
	);
	return {
		at: way(wx - at.x, wy - at.y, wz - at.z),
		fingers: way(vx, vy, vz),
		palm: way(-n.x, -n.y, -n.z),
		elbow: way(e.x, e.y, e.z),
		w: much,
		grip: "open",
		skin: asHeHasIt(T, at, c, s),
	};
};

// NOBODY BETWEEN THEM. An arm out to one man goes through nobody else on its
// way there: another man in the way of it, from his shoulder to his hand, there
// is no hand on the one behind him - none of it, this near that man's body, all
// of it from this far off him, shares of his size: see bodyShape.ts outFrom.
const WAY_OPEN = [1.1, 1.6] as const;
const WAY_AT = [0.3, 0.45, 0.6, 0.75, 0.9, 1] as const;
// (No man further off than this, feet, is in the way of an arm.)
const WAY_NEAR = 4.5;
export const wayOpen = (
	from: Pt3,
	to: Pt3,
	others: Iterable<Torso>,
): number => {
	let open = WAY_OPEN[1] as number;
	for (const T of others) {
		if (Math.hypot(T.a.x - from.x, T.a.y - from.y) > WAY_NEAR) {
			continue;
		}
		for (const k of WAY_AT) {
			open = Math.min(
				open,
				outFrom(
					T,
					from.x + (to.x - from.x) * k,
					from.y + (to.y - from.y) * k,
					from.z + (to.z - from.z) * k,
				),
			);
		}
	}
	return smooth01((open - WAY_OPEN[0]) / (WAY_OPEN[1] - WAY_OPEN[0]));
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
		skin: k > 0.5 ? b.skin : a.skin,
	};
};
