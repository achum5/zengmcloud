import type { Pt } from "../geometry.ts";
import { acrossOf, heelOver, leftBehind, toesUp } from "../moves/swing.ts";

// ROOM FOR HIS LEGS BESIDE THE NEXT MAN'S. Two men up against each other put
// their feet down where there is room for them: a foot outside the other's, or
// in between his two, a knee past the side of his - never on the spot his leg
// is on. So before a step comes down (see footsteps.ts), his leg is worked out
// on it - hip to knee to ankle, as it will be while he is on it and on its way
// there - against the legs of the men by him then, and the foot goes to the
// nearest spot to where it was going that leaves them clear of each other.

// A leg: its hip, its knee, its ankle (feet, the floor at 0), how tall a man it
// is of - and its foot, from under his ankle to his toes: LEG_KEPT numbers, end
// to end.
export const LEG_KEPT = 16;
// (As shares of how tall he is: how high his hips are, on the middle, going or
// stood; from hip to knee; from knee to ankle; how high his ankle is, down;
// each hip out from the middle of him; half as thick as his leg is at his hip,
// his knee and his ankle.
// The men drawn, 13 000 legs.)
const HIP_UP = 0.5;
const THIGH = 0.246;
const SHIN = 0.255;
const ANKLE_UP = 0.0526;
const HIP_OUT = 0.0448;
const HALF_THICK = [0.0424, 0.0286, 0.0184] as const;
// (Half as wide as his shoe is, how long from his ankle to the toes of it but
// for that, and how high the middle of it is, down.)
const HALF_SHOE = 0.0184;
const TO_TOES = 0.092;
export const SHOE_UP = 0.0194;
// (His knee bends this much of the way in from where his toes point: his
// shin's twist, some 8 degrees - see SHIN_TWIST in poses.ts.)
const KNEE_IN = 0.14;

// A leg into `out` from `i` on: his hips over (x, y), (rx, ry) out to his
// right, `side` 1 his right leg and -1 his left, that foot at (fx, fy) and `up`
// feet off the floor, pointing (tx, ty): his knee bends over his toes, KNEE_IN.
export const legInto = (
	out: Float64Array,
	i: number,
	height: number,
	x: number,
	y: number,
	rx: number,
	ry: number,
	side: number,
	fx: number,
	fy: number,
	up: number,
	tx: number,
	ty: number,
): void => {
	const hx = x + rx * HIP_OUT * height * side;
	const hy = y + ry * HIP_OUT * height * side;
	const az = ANKLE_UP * height + up;
	let hz = HIP_UP * height;
	const thigh = THIGH * height;
	const shin = SHIN * height;
	const dx = fx - hx;
	const dy = fy - hy;
	const flat = dx * dx + dy * dy;
	// (Further off than his leg is long: his hips come down for it.)
	const long = 0.995 * (thigh + shin);
	if (flat + (hz - az) * (hz - az) > long * long) {
		hz = az + Math.sqrt(Math.max(0.01, long * long - flat));
	}
	const dz = az - hz;
	const d2 = flat + dz * dz;
	const d = Math.sqrt(d2);
	// (How far down it his knee is, and how far out off the line.)
	const along = (thigh * thigh - shin * shin + d2) / (2 * d);
	const off = Math.sqrt(Math.max(0, thigh * thigh - along * along));
	// (Out over his toes, or near it, square to that line.)
	const bx = tx - rx * side * KNEE_IN;
	const by = ty - ry * side * KNEE_IN;
	const k = (bx * dx + by * dy) / d2;
	const ox = bx - dx * k;
	const oy = by - dy * k;
	const oz = -dz * k;
	const o = off / Math.max(1e-6, Math.sqrt(ox * ox + oy * oy + oz * oz));
	out[i] = hx;
	out[i + 1] = hy;
	out[i + 2] = hz;
	out[i + 3] = hx + (dx * along) / d + ox * o;
	out[i + 4] = hy + (dy * along) / d + oy * o;
	out[i + 5] = hz + (dz * along) / d + oz * o;
	out[i + 6] = fx;
	out[i + 7] = fy;
	out[i + 8] = az;
	out[i + 9] = height;
	out[i + 10] = fx;
	out[i + 11] = fy;
	out[i + 12] = SHOE_UP * height + up;
	out[i + 13] = fx + tx * TO_TOES * height;
	out[i + 14] = fy + ty * TO_TOES * height;
	// (His heel up, it is over his toes; his foot in the air, all of it is up.)
	out[i + 15] = SHOE_UP * height + Math.max(0, up - TOES_LEFT);
};

// (His ankle up so far, feet, with his toes still down.)
const TOES_LEFT = 0.25;

// A FOOT ON ITS WAY from where it was down, (sx, sy) pointing `sYaw`, to where
// it comes down next, (nx, ny) pointing `nYaw`, `u` of the way there, the whole
// of it taking `ms`: swung through with his hips, that were over (ax, ay) as it
// came up, will be over (bx, by) as it comes down and are over (cx, cy) now, he
// facing aYaw, bYaw and cYaw - as it is drawn (see footOn in evaluate.ts) - and
// so far out of its way halfway, (wx, wy), round somebody. Written in here;
// swingInto works out where that has its ankle: x, y, how far it is `up` off
// where it is with him stood on it, and which way it points.
export const SWING = {
	sx: 0,
	sy: 0,
	sYaw: 0,
	nx: 0,
	ny: 0,
	nYaw: 0,
	wx: 0,
	wy: 0,
	ax: 0,
	ay: 0,
	aYaw: 0,
	bx: 0,
	by: 0,
	bYaw: 0,
	cx: 0,
	cy: 0,
	cYaw: 0,
	u: 0,
	ms: 0,
	x: 0,
	y: 0,
	up: 0,
	yaw: 0,
};
// (From his ankle to the ball of his foot, feet: his heel up over it, that is
// how far his ankle comes up, and on over his toes.)
const TO_BALL = 0.53;
// (Coming up off the floor and down onto it over this share of its swing,
// each: from there it goes with him, as film has it left behind and brought
// through - see ../moves/swing.ts leftBehind.)
export const SWING_ENDS = 0.1;
export const swingInto = (): void => {
	const g = SWING;
	const { u } = g;
	const dx = g.bx - g.ax;
	const dy = g.by - g.ay;
	const d = Math.sqrt(dx * dx + dy * dy);
	const pace = (d * 1000) / Math.max(1, g.ms);
	const across = d < 0.05 ? 1 : acrossOf(wrapOff(Math.atan2(dy, dx) - g.bYaw));
	const p = u * u * (3 - 2 * u);
	const behind = leftBehind(pace, across, u);
	const out = Math.sin(Math.PI * p);
	// (Where it was off his hips and where it will be, each carried round with
	// him as he turns.)
	const t0 = wrapOff(g.cYaw - g.aYaw);
	const t1 = wrapOff(g.cYaw - g.bYaw);
	const c0 = Math.cos(t0) * (1 - p);
	const s0 = Math.sin(t0) * (1 - p);
	const c1 = Math.cos(t1) * p;
	const s1 = Math.sin(t1) * p;
	const qx = g.sx - g.ax;
	const qy = g.sy - g.ay;
	const rx = g.nx - g.bx;
	const ry = g.ny - g.by;
	const hisX = g.cx + qx * c0 - qy * s0 + rx * c1 - ry * s1 - dx * behind;
	const hisY = g.cy + qx * s0 + qy * c0 + rx * s1 + ry * c1 - dy * behind;
	const e = Math.min(1, u / SWING_ENDS, (1 - u) / SWING_ENDS);
	const m = e * e * (3 - 2 * e);
	const flatX = g.sx + (g.nx - g.sx) * p;
	const flatY = g.sy + (g.ny - g.sy) * p;
	const heel = (heelOver(pace, across, u) * Math.PI) / 180;
	const on = TO_BALL * (1 - Math.cos(heel));
	const off = wrapOff(g.sYaw - g.aYaw);
	g.yaw = g.cYaw + off + wrapOff(wrapOff(g.nYaw - g.bYaw) - off) * p;
	g.x = flatX + (hisX - flatX) * m + g.wx * out + on * Math.cos(g.yaw);
	g.y = flatY + (hisY - flatY) * m + g.wy * out + on * Math.sin(g.yaw);
	g.up = toesUp(pace, across, u) + TO_BALL * Math.sin(heel);
};
// (Down, and about to come up: how far his ankle is up as he goes up onto its
// toes, `left` ms from it.)
const UP_MS = 200;
const UP_MOST = 0.25;
export const heelUp = (left: number): number =>
	left < UP_MS ? UP_MOST * (1 - Math.max(0, left) / UP_MS) ** 2 : 0;
const wrapOff = (a: number) => a - 2 * Math.PI * Math.round(a / (2 * Math.PI));

// A foot swinging by his other one, down on the floor, goes round it, at least
// this far off it (feet, ankle to ankle) - not straight through where it
// stands, the two feet in one spot as he spins round on it.
const CLEAR = 0.4;
// (Pushed out from its straight line at most this far, and by no more than
// this many times what it needs where it passes closest - a foot that comes
// up or down right by the other has only so much room to go round.)
const ROUND_MOST = 0.6;
const ROUND_GAIN = 2;
// (Going on the way he faces, within some 45 degrees.)
const OWN_SIDE = 0.7;
// How far out of its way (feet), at most - halfway through - a foot swung from
// (sx, sy) to (nx, ny), pointing `nYaw` there, goes round the other, down at
// (ox, oy): into OWN_ROUND.
export const OWN_ROUND = { x: 0, y: 0 };
export const roundOwn = (
	sx: number,
	sy: number,
	nx: number,
	ny: number,
	nYaw: number,
	ox: number,
	oy: number,
	foot: 0 | 1 | undefined,
): void => {
	OWN_ROUND.x = 0;
	OWN_ROUND.y = 0;
	const ax = nx - sx;
	const ay = ny - sy;
	const l2 = ax * ax + ay * ay;
	if (l2 < 1e-6) {
		return;
	}
	const q = Math.max(0, Math.min(1, ((ox - sx) * ax + (oy - sy) * ay) / l2));
	const l = Math.sqrt(l2);
	let wx = -ay / l;
	let wy = ax / l;
	let off = (sx + ax * q - ox) * wx + (sy + ay * q - oy) * wy;
	if (Math.abs(off) >= CLEAR) {
		return;
	}
	const own = foot === undefined ? 0 : foot === 0 ? -1 : 1;
	// (How much of the way square to its own is out to its side of him: his
	// left, (sin, -cos) of the way he faces as it comes down.)
	const out = (Math.sin(nYaw) * wx - Math.cos(nYaw) * wy) * own;
	// (Straight through it: round its own side of him - out to his right
	// for the right foot. And so, going on the way he faces, wherever it
	// would pass: a step that lands across the line under him goes by the leg
	// he is on outside it, as it hangs from his hip - not in through that
	// leg to the far side of it.)
	if (Math.abs(off) < 0.02 || Math.abs(out) > OWN_SIDE) {
		const side = Math.sign(out) || 1;
		wx *= side;
		wy *= side;
		off *= side;
	} else if (off < 0) {
		wx = -wx;
		wy = -wy;
		off = -off;
	}
	const need = CLEAR - off;
	const bump = Math.sin(Math.PI * q);
	const by = Math.min(
		ROUND_MOST,
		need * Math.min(ROUND_GAIN, 1 / Math.max(1e-3, bump)),
	);
	if (by > 0.005) {
		OWN_ROUND.x = wx * by;
		OWN_ROUND.y = wy * by;
	}
};

// (How far out of its way, as kept with a step: a whole number - each way to
// a 128th of a foot.)
const PER_FOOT = 128;
const HALF = 512;
export const packGoes = (x: number, y: number): number =>
	(Math.round(x * PER_FOOT) + HALF) * 2 * HALF +
	Math.round(y * PER_FOOT) +
	HALF;
export const goesX = (r: number): number =>
	(Math.floor(r / (2 * HALF)) - HALF) / PER_FOOT;
export const goesY = (r: number): number =>
	((r % (2 * HALF)) - HALF) / PER_FOOT;

// How near two sticks come, squared: from the numbers at `p` to those three
// on, and at `q` the same - and how far along each that is, left in alongA and
// alongB.
let alongA = 0;
let alongB = 0;
const apart2 = (
	a: Float64Array,
	p: number,
	b: Float64Array,
	q: number,
): number => {
	const ux = a[p + 3]! - a[p]!;
	const uy = a[p + 4]! - a[p + 1]!;
	const uz = a[p + 5]! - a[p + 2]!;
	const vx = b[q + 3]! - b[q]!;
	const vy = b[q + 4]! - b[q + 1]!;
	const vz = b[q + 5]! - b[q + 2]!;
	const wx = a[p]! - b[q]!;
	const wy = a[p + 1]! - b[q + 1]!;
	const wz = a[p + 2]! - b[q + 2]!;
	const uu = ux * ux + uy * uy + uz * uz;
	const vv = vx * vx + vy * vy + vz * vz;
	const uv = ux * vx + uy * vy + uz * vz;
	const uw = ux * wx + uy * wy + uz * wz;
	const vw = vx * wx + vy * wy + vz * wz;
	const den = uu * vv - uv * uv;
	let s = den > 1e-9 ? (uv * vw - uw * vv) / den : 0;
	s = s < 0 ? 0 : s > 1 ? 1 : s;
	let t = (uv * s + vw) / vv;
	if (t < 0) {
		t = 0;
		s = -uw / uu;
		s = s < 0 ? 0 : s > 1 ? 1 : s;
	} else if (t > 1) {
		t = 1;
		s = (uv - uw) / uu;
		s = s < 0 ? 0 : s > 1 ? 1 : s;
	}
	alongA = s;
	alongB = t;
	const x = wx + ux * s - vx * t;
	const y = wy + uy * s - vy * t;
	const z = wz + uz * s - vz * t;
	return x * x + y * y + z * z;
};
const thick = (part: number, along: number): number =>
	HALF_THICK[part]! + (HALF_THICK[part + 1]! - HALF_THICK[part]!) * along;
// (Two feet further apart than this, ankle to ankle, are nowhere near each
// other - and so much less air between two shoes than between two legs.)
const FEET_FAR = 1.8;
const SHOE_SPARE = 0.4;
// How far two legs are into each other (feet; 0, clear), `spare` feet between
// them counted as in.
export const legsIn = (
	a: Float64Array,
	i: number,
	b: Float64Array,
	j: number,
	spare: number,
): number => {
	let most = 0;
	for (let m = 0; m < 2; m++) {
		for (let n = 0; n < 2; n++) {
			const d2 = apart2(a, i + 3 * m, b, j + 3 * n);
			const w =
				thick(m, alongA) * a[i + 9]! + thick(n, alongB) * b[j + 9]! + spare;
			if (d2 < w * w) {
				most = Math.max(most, w - Math.sqrt(d2));
			}
		}
	}
	// (Their feet: one on the other, or on the other's shin.)
	const x = a[i + 6]! - b[j + 6]!;
	const y = a[i + 7]! - b[j + 7]!;
	if (x * x + y * y > FEET_FAR * FEET_FAR) {
		return most;
	}
	const shoes = HALF_SHOE * (a[i + 9]! + b[j + 9]!) + spare * SHOE_SPARE;
	for (let m = 0; m < 3; m++) {
		const d2 = apart2(a, m === 1 ? i + 3 : i + 10, b, m === 2 ? j + 3 : j + 10);
		if (d2 < shoes * shoes) {
			most = Math.max(most, shoes - Math.sqrt(d2));
		}
	}
	return most;
};

// THE NEAREST SPOT THAT LEAVES ROOM: from (0, 0), looked for out from there a
// step at a time, finer each time (feet), weighed as `cost` has it.
const LOOK = [0.45, 0.22, 0.11];
const D = Math.SQRT1_2;
const WAYS: readonly (readonly [number, number])[] = [
	[1, 0],
	[D, D],
	[0, 1],
	[-D, D],
	[-1, 0],
	[-D, -D],
	[0, -1],
	[D, -D],
];
export const nearestRoom = (
	// What going so far off costs: Infinity, not his to do. (Or, once it is
	// `most` or more, anything from there up: no use then.)
	cost: (x: number, y: number, most: number) => number,
	// (What it costs where he was going.)
	here: number,
	look: readonly number[] = LOOK,
	goes = 2,
): Pt => {
	const at = { x: 0, y: 0 };
	let best = here;
	for (const by of look) {
		for (let go = 0; go < goes; go++) {
			let x = at.x;
			let y = at.y;
			for (const [ux, uy] of WAYS) {
				const c = cost(at.x + ux * by, at.y + uy * by, best);
				if (c < best) {
					best = c;
					x = at.x + ux * by;
					y = at.y + uy * by;
				}
			}
			if (x === at.x && y === at.y) {
				break;
			}
			at.x = x;
			at.y = y;
		}
	}
	return at;
};
