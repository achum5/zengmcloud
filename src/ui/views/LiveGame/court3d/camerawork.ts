import { COURT_FRAMING } from "./camera.ts";
import type { Cam } from "./draftStage.ts";
import { poseOf, type PlayerState, withBody } from "./evaluate.ts";
import { COURT_H, endX, type Pt3 } from "./geometry.ts";
import { type Body, headOf } from "./poses.ts";
import { hash01 } from "./stepper.ts";

// HOW A SCENE IS FILMED (every scene with no game played in it: the team's
// day, a draft night, a press conference): what a cameraman and a director
// do with the shots a scene asks for.
//
// A scene says where a camera stands and what it is there for. It can't say
// how the picture falls: who is in it, how tall they are, which way they
// face, is not known till they are all there. Framed blind, heads were cut
// in half by the side of the picture, a face sat in the middle of it with a
// foot of wall over it, and every shot crept in and stopped at the same pace
// for twelve seconds. So each shot is framed here, off where everybody's
// head truly is: heads in it or out of it, never across its edge; the eyes
// of whoever it is on a third of the way down; and a long one cut in the
// middle, in close on one of them on a long lens, as a crew with two cameras
// shoots a room.

// ---- who is there ----------------------------------------------------------

// Somebody as a camera sees him: his head (its middle, and half of it from
// crown to chin), which way his face is turned (on the floor), and how much
// a shot of him alone is worth (0: never one).
export type Seen = {
	pid: number;
	head: Pt3;
	r: number;
	fx: number;
	fy: number;
	worth: number;
};
// (Crown to chin, in his head's radii - see poses.ts bodyOf - and with his
// hair.)
const HALF_HEAD = 1.3;
export const seenOf = (st0: PlayerState, body: Body, worth = 1): Seen => {
	const st = withBody(st0, body);
	const h = headOf(body, poseOf(st));
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	const face = st.yaw + ((st.look ?? 0) * Math.PI) / 180;
	return {
		pid: st.pid,
		// (See evaluate.ts bodyPoint.)
		head: {
			x: st.x + h.f * c + h.s * s,
			y: st.y + h.f * s - h.s * c,
			z: st.z + h.u,
		},
		r: body.headR * HALF_HEAD,
		fx: Math.cos(face),
		fy: Math.sin(face),
		worth,
	};
};
export type People = (t: number) => Seen[];

// ---- the picture -----------------------------------------------------------

// A picture's shape (as high as it is wide), and where what it looks at sits
// down it (see camera.ts): a phone's squarer one, and a wide one.
type Pic = { high: number; sit: number };
const picOf = (narrow: boolean): Pic =>
	narrow
		? { high: 3 / 4, sit: COURT_FRAMING.narrow }
		: { high: 9 / 16, sit: COURT_FRAMING.wide };

// A camera's own three ways: ahead, to its right, up.
const axes = (cam: Cam) => {
	const x = cam.look.x - cam.at.x;
	const y = cam.look.y - cam.at.y;
	const z = cam.look.z - cam.at.z;
	const far = Math.hypot(x, y, z) || 1;
	const f = { x: x / far, y: y / far, z: z / far };
	const flat = Math.hypot(f.x, f.y) || 1;
	const r = { x: -f.y / flat, y: f.x / flat };
	const u = { x: -f.z * r.y, y: f.z * r.x, z: f.x * r.y - f.y * r.x };
	return { far, f, r, u: u.z < 0 ? { x: -u.x, y: -u.y, z: -u.z } : u };
};

// The same shot, panned and tipped (shares of the picture across and up) and
// in closer or out.
type Trim = { pan: number; tip: number; zoom: number };
const trimmed = (cam: Cam, { pan, tip, zoom }: Trim, pic: Pic): Cam => {
	const { r, u } = axes(cam);
	const width = cam.width * zoom;
	const a = pan * width;
	const b = tip * width * pic.high;
	return {
		at: cam.at,
		look: {
			x: cam.look.x + r.x * a + u.x * b,
			y: cam.look.y + r.y * a + u.y * b,
			z: cam.look.z + u.z * b,
		},
		width,
	};
};

// Where the eyes of whoever a shot is on go: so far down it. (His eyes are
// at the middle of his head.)
const EYES = 0.37;
// What the camera looks at (see Cam), for a point to be so far down the
// picture: that much under or over it.
export const lookFor = (
	z: number,
	width: number,
	narrow: boolean,
	down = EYES,
) => {
	const pic = picOf(narrow);
	return z - (pic.sit - down) * width * pic.high;
};

// HOW WELL A PICTURE IS FRAMED: what is wrong with it, less what is right.
// Every head in it counts, the bigger the more (shares of the picture's
// height: nothing, and all of it).
const SMALL = 0.025;
const BIG = 0.16;
// (As wide as his shoulders, each side of him, in halves of his head.)
const SHOULDERS = 1.7;
// How much of a head is across an edge: none at all in it or out of it, the
// most cut down the middle.
const across = (from: number, to: number, edge0: number, edge1: number) => {
	const inIt =
		(Math.min(to, edge1) - Math.max(from, edge0)) / Math.max(1e-6, to - from);
	const c = Math.min(1, Math.max(0, inIt));
	return { inIt: c, cut: 4 * c * (1 - c) };
};
const badly = (
	cam: Cam,
	men: Seen[],
	pic: Pic,
	// (How much of each man's face something hides from it: see hidden.)
	hides: number[],
): number => {
	const { far, f, r, u } = axes(cam);
	let bad = 0;
	let mainly = 0;
	let eyes = 0;
	let main = 0;
	for (const [i, m] of men.entries()) {
		const x = m.head.x - cam.at.x;
		const y = m.head.y - cam.at.y;
		const z = m.head.z - cam.at.z;
		const depth = x * f.x + y * f.y + z * f.z;
		if (depth < 0.6) {
			continue;
		}
		const k = far / (depth * cam.width);
		const px = (x * r.x + y * r.y) * k;
		const py = pic.sit - ((x * u.x + y * u.y + z * u.z) * k) / pic.high;
		const rx = m.r * 0.72 * k;
		const ry = (m.r * k) / pic.high;
		const big = Math.min(1, Math.max(0, (ry * 2 - SMALL) / (BIG - SMALL)));
		if (big === 0 || Math.abs(px) > 0.5 + rx * 6) {
			continue;
		}
		const side = across(px - rx, px + rx, -0.5, 0.5);
		const tall = across(py - ry, py + ry, 0, 1);
		bad += big * 1.2 * side.cut * tall.inIt + big * 1.4 * tall.cut * side.inIt;
		// (His shoulder alone, or his head in it and hard up against its side.)
		const shoulders = across(
			px - rx * SHOULDERS * 1.4,
			px + rx * SHOULDERS * 1.4,
			-0.5,
			0.5,
		);
		bad += big * 0.35 * shoulders.cut * tall.inIt;
		// (Him in it, and his head over the top of it.)
		if (py < 0 && py > -1) {
			bad += big * HEADLESS * side.inIt * (1 - tall.inIt);
		}
		const whole = side.inIt * tall.inIt;
		if (whole < 0.95) {
			continue;
		}
		// (Turned to it: a face; away from it, and big: the back of a head.)
		const flat = Math.hypot(x, y) || 1;
		const turned = -(m.fx * x + m.fy * y) / flat;
		// (Not a face it can see: worse than nobody there, half of him behind
		// somebody.)
		const hid = hides[i]!;
		if (hid > 0) {
			bad += COVERED * big * hid * (0.4 + m.worth);
			if (hid > 0.5) {
				continue;
			}
		}
		if (turned > 0) {
			bad -= 0.3 * big * turned;
			// (Room ahead of him, the way he looks - not his nose to the side.)
			bad += 0.8 * big * Math.max(0, (m.fx * r.x + m.fy * r.y) * px);
		} else if (Math.abs(px) < 0.3) {
			bad += 0.25 * big * -turned;
		}
		const counts = big * (0.3 + Math.max(0, turned)) * (0.4 + m.worth);
		if (counts > mainly) {
			mainly = counts;
			eyes = py;
			main = big;
		}
	}
	// (Nobody in it: not framed off them all.)
	if (main === 0) {
		return bad + EMPTY;
	}
	// (The biggest face's eyes; lower, a wide one's.)
	const want = EYES + 0.06 * (1 - main);
	const off = Math.abs(eyes - want) / 0.1;
	return bad + main * (off < 1 ? off * off * 0.25 : off * 0.5 - 0.25);
};
const EMPTY = 1.5;
const COVERED = 0.7;

// HOW MUCH OF EACH MAN'S FACE IS HIDDEN from a camera (0 to 1): behind the
// head or the shoulders of somebody nearer it - or, all of it, behind
// something of the room's (`shut`: a seat's back, a column). The same however
// the shot is panned or closed in, so worked out once for each place.
const hidden = (
	at: Pt3,
	men: Seen[],
	shut?: (m: Seen) => boolean,
): number[] => {
	const far = men.map((m) =>
		Math.hypot(m.head.x - at.x, m.head.y - at.y, m.head.z - at.z),
	);
	return men.map((m, i) => {
		if (shut?.(m)) {
			return 1;
		}
		let most = 0;
		const d = far[i]!;
		for (const [j, o] of men.entries()) {
			const near = far[j]!;
			if (near > d - 0.5 || near < 0.6) {
				continue;
			}
			// (Where the line to his face goes by the other's head.)
			const k = near / d;
			const x = at.x + (m.head.x - at.x) * k - o.head.x;
			const y = at.y + (m.head.y - at.y) * k - o.head.y;
			const up = at.z + (m.head.z - at.z) * k - o.head.z;
			const side = Math.hypot(x, y);
			const his = m.r * 0.72 * k;
			// (His head; under it, his shoulders.)
			const wide = up < -o.r ? o.r * SHOULDERS : o.r * 0.72;
			if (up - m.r * k > o.r) {
				continue;
			}
			most = Math.max(
				most,
				Math.min(1, Math.max(0, (wide + his - side) / (2 * his))),
			);
		}
		return most;
	});
};
const HEADLESS = 1.6;
const strays = ({ pan, tip, zoom }: Trim) =>
	0.35 * (pan / 0.2) ** 2 +
	0.15 * (tip / 0.15) ** 2 +
	0.4 * (Math.log(zoom) / 0.3) ** 2;

const PANS = [0, -0.06, 0.06, -0.12, 0.12, -0.18, 0.18, -0.24, 0.24];
const TIPS = [0, -0.05, 0.05, -0.1, 0.1, -0.15, 0.15, -0.21, 0.21, -0.27, 0.27];
const ZOOMS = [1, 0.88, 0.77, 1.12];

// ---- nobody in the way ------------------------------------------------------

// HOW MUCH A MAN IS IN THE WAY OF A CAMERA: not at all, unless he is in its
// picture, a good deal nearer than what it looks at, and so near that he
// hardly fits in it, head to foot - the less of him fits, and the nearer
// the middle of it he is, the more. (This much of the way to what it looks
// at; the picture this many times as high as he is, or less; a man this
// far across, his shoulders; at its edge, this much of what he is in the
// middle of it.)
const NEARER = 0.6;
const FITS = 1.25;
const ACROSS = 0.9;
const EDGE = 0.5;
// (A picture this much as high as it is wide - 16:9.)
const HIGH = 0.5625;
const inTheWay = (cam: Cam, men: Seen[]) => {
	const { far, f, r, u } = axes(cam);
	let worst = 0;
	for (const m of men) {
		const top = m.head.z + m.r;
		const x = m.head.x - cam.at.x;
		const y = m.head.y - cam.at.y;
		for (let h = 0.5; h < top + 0.5; h += 1) {
			const z = Math.min(h, top) - cam.at.z;
			const depth = x * f.x + y * f.y + z * f.z;
			if (depth < 0.3 || depth > NEARER * far) {
				continue;
			}
			const w = (cam.width * depth) / far;
			const fits = (w * HIGH) / top;
			const side = Math.abs(x * r.x + y * r.y);
			if (
				fits < FITS &&
				side < w / 2 + ACROSS &&
				Math.abs(x * u.x + y * u.y + z * u.z) < w * 0.32 + ACROSS
			) {
				const mid = 1 - (1 - EDGE) * Math.min(1, side / (w / 2));
				worst = Math.max(worst, Math.min(1, FITS - fits) * mid);
			}
		}
	}
	return worst;
};

// What a room is made of (see teamDay/room.ts Room): whether any of it is
// between two points.
export type Walls = {
	pos: Int16Array;
	index: Uint16Array | Uint32Array;
	unit: number;
	// (And what else stands in it, near enough: its low corner, its high one.)
	boxes?: readonly (readonly [Pt3, Pt3])[];
};
// A court's two baskets: the board, the rim and its net, and what it all
// stands on.
export const BASKETS: readonly (readonly [Pt3, Pt3])[] = (
	[0, 1] as const
).flatMap((end) => {
	const rim = endX(end);
	const mid = COURT_H / 2;
	// (From the rim's middle, out toward the baseline.)
	const box = (
		from: number,
		to: number,
		half: number,
		z0: number,
		z1: number,
	): readonly [Pt3, Pt3] => {
		const x0 = end === 0 ? rim - to : rim + from;
		return [
			{ x: x0, y: mid - half, z: z0 },
			{ x: x0 + to - from, y: mid + half, z: z1 },
		];
	};
	return [
		box(1, 1.7, 3, 9.4, 13.2),
		box(-0.8, 1, 0.8, 8.4, 10.2),
		box(1.7, 12, 1, 0, 10.5),
	];
});
const throughBox = (
	[low, high]: readonly [Pt3, Pt3],
	a: Pt3,
	b: Pt3,
): boolean => {
	let from = 0;
	let to = 1;
	for (const k of ["x", "y", "z"] as const) {
		const d = b[k] - a[k];
		if (Math.abs(d) < 1e-9) {
			if (a[k] < low[k] || a[k] > high[k]) {
				return false;
			}
			continue;
		}
		const u = (low[k] - a[k]) / d;
		const v = (high[k] - a[k]) / d;
		from = Math.max(from, Math.min(u, v));
		to = Math.min(to, Math.max(u, v));
	}
	return from <= to;
};
// A room's triangles by so many at a time (three numbers each), and the box
// round each lot: most of a room is nowhere near a line through it. Worked
// out once for each room.
const CLUSTER = 3 * 32;
const CLUSTERS = new WeakMap<Walls["index"], Int16Array>();
const clustersOf = (pos: Walls["pos"], index: Walls["index"]) => {
	const had = CLUSTERS.get(index);
	if (had) {
		return had;
	}
	const out = new Int16Array(Math.ceil(index.length / CLUSTER) * 6);
	for (let c = 0, i = 0; i < index.length; c += 6, i += CLUSTER) {
		for (let k = 0; k < 3; k++) {
			let low = 32_767;
			let high = -32_768;
			const end = Math.min(index.length, i + CLUSTER);
			for (let j = i; j < end; j++) {
				const v = pos[index[j]! * 4 + k]!;
				low = v < low ? v : low;
				high = v > high ? v : high;
			}
			out[c + k] = low;
			out[c + k + 3] = high;
		}
	}
	CLUSTERS.set(index, out);
	return out;
};
// Whether a line goes through a cluster's box.
const passes = (
	box: Int16Array,
	c: number,
	ox: number,
	oy: number,
	oz: number,
	dx: number,
	dy: number,
	dz: number,
) => {
	let from = 0;
	let to = 1;
	for (let k = 0; k < 3; k++) {
		const o = k === 0 ? ox : k === 1 ? oy : oz;
		const d = k === 0 ? dx : k === 1 ? dy : dz;
		// (Either way in, along it; level with it, the caller has been.)
		if (d === 0) {
			continue;
		}
		const u = (box[c + k]! - o) / d;
		const v = (box[c + k + 3]! - o) / d;
		from = Math.max(from, u < v ? u : v);
		to = Math.min(to, u < v ? v : u);
	}
	return from <= to;
};
export const between = (
	{ pos, index, unit, boxes }: Walls,
	a: Pt3,
	b: Pt3,
): boolean => {
	if (boxes?.some((box) => throughBox(box, a, b))) {
		return true;
	}
	const ox = a.x / unit;
	const oy = a.y / unit;
	const oz = a.z / unit;
	const dx = b.x / unit - ox;
	const dy = b.y / unit - oy;
	const dz = b.z / unit - oz;
	const clusters = clustersOf(pos, index);
	// (Its way's own box, to leave out a cluster nowhere near it.)
	const lx = Math.min(ox, ox + dx);
	const ly = Math.min(oy, oy + dy);
	const lz = Math.min(oz, oz + dz);
	const gx = Math.max(ox, ox + dx);
	const gy = Math.max(oy, oy + dy);
	const gz = Math.max(oz, oz + dz);
	for (let i = 0; i < index.length; i += 3) {
		if (i % CLUSTER === 0) {
			const c = (i / CLUSTER) * 6;
			if (
				clusters[c]! > gx ||
				clusters[c + 1]! > gy ||
				clusters[c + 2]! > gz ||
				clusters[c + 3]! < lx ||
				clusters[c + 4]! < ly ||
				clusters[c + 5]! < lz ||
				!passes(clusters, c, ox, oy, oz, dx, dy, dz)
			) {
				i += CLUSTER - 3;
				continue;
			}
		}
		const p = index[i]! * 4;
		const q = index[i + 1]! * 4;
		const s = index[i + 2]! * 4;
		const x0 = pos[p]!;
		const y0 = pos[p + 1]!;
		const z0 = pos[p + 2]!;
		const ax = pos[q]! - x0;
		const ay = pos[q + 1]! - y0;
		const az = pos[q + 2]! - z0;
		const bx = pos[s]! - x0;
		const by = pos[s + 1]! - y0;
		const bz = pos[s + 2]! - z0;
		const hx = dy * bz - dz * by;
		const hy = dz * bx - dx * bz;
		const hz = dx * by - dy * bx;
		const det = ax * hx + ay * hy + az * hz;
		if (det === 0) {
			continue;
		}
		const tx = ox - x0;
		const ty = oy - y0;
		const tz = oz - z0;
		const v = (tx * hx + ty * hy + tz * hz) / det;
		if (v < 0 || v > 1) {
			continue;
		}
		const cx = ty * az - tz * ay;
		const cy = tz * ax - tx * az;
		const cz = tx * ay - ty * ax;
		const w = (dx * cx + dy * cy + dz * cz) / det;
		if (w < 0 || v + w > 1) {
			continue;
		}
		const at = (bx * cx + by * cy + bz * cz) / det;
		if (at > 0 && at < 1) {
			return true;
		}
	}
	return false;
};

// FACES SHUT OUT by something stood in the room (its boxes: a table's
// centerpiece, a basket): how much of the picture's faces is - each as big as
// it is in it, his eyes or his chin behind it half of him.
const SHUT = 1.6;
const shutOut = (cam: Cam, men: Seen[], pic: Pic, walls: Walls): number => {
	const { boxes } = walls;
	if (!boxes || boxes.length === 0) {
		return 0;
	}
	const { far, f, r } = axes(cam);
	let bad = 0;
	for (const m of men) {
		const x = m.head.x - cam.at.x;
		const y = m.head.y - cam.at.y;
		const depth = x * f.x + y * f.y + (m.head.z - cam.at.z) * f.z;
		if (m.worth <= 0 || depth < 0.6) {
			continue;
		}
		const k = far / (depth * cam.width);
		if (Math.abs((x * r.x + y * r.y) * k) > 0.5) {
			continue;
		}
		const ry = (m.r * k) / pic.high;
		const big = Math.min(1, Math.max(0, (ry * 2 - SMALL) / (BIG - SMALL)));
		if (big === 0) {
			continue;
		}
		for (const down of [0, m.r * 0.8]) {
			const to = { ...m.head, z: m.head.z - down };
			if (boxes.some((box) => throughBox(box, cam.at, to))) {
				bad += (big * (0.4 + m.worth) * SHUT) / 2;
			}
		}
	}
	return bad;
};

// Only those in the room: a man who comes on later in the loop is kept past
// its walls till then, and no camera is to make room for him there.
const inside = (people: People, { pos, unit }: Walls): People => {
	const low = [Infinity, Infinity];
	const high = [-Infinity, -Infinity];
	for (let i = 0; i < pos.length; i += 4) {
		for (const a of [0, 1] as const) {
			low[a] = Math.min(low[a]!, pos[i + a]! * unit);
			high[a] = Math.max(high[a]!, pos[i + a]! * unit);
		}
	}
	return (t) =>
		people(t).filter(
			({ head }) =>
				head.x > low[0]! &&
				head.x < high[0]! &&
				head.y > low[1]! &&
				head.y < high[1]!,
		);
};

// ---- how a camera moves -----------------------------------------------------

// Where something is, steadied: a cameraman on it a breath behind and a breath
// ahead, not jerked about with each step of his.
export const steady = (at: (t: number) => Pt3, t: number, over = 700): Pt3 => {
	const out = { x: 0, y: 0, z: 0 };
	let sum = 0;
	for (let j = -2; j <= 2; j++) {
		const w = 3 - Math.abs(j);
		const p = at(t + (j * over) / 4);
		out.x += p.x * w;
		out.y += p.y * w;
		out.z += p.z * w;
		sum += w;
	}
	return { x: out.x / sum, y: out.y / sum, z: out.z / sum };
};

// Cut to with the move under way already, and settling as it goes: never
// from a standstill, off, and to a stop again, as a machine moves.
export const settling = (u: number) => {
	const v = 1 - Math.min(1, Math.max(0, u));
	return 1 - v ** 1.6;
};

// A camera on a man's shoulder or a steadicam: never quite still - a slow
// drift, a little breathing in it (feet, at most about `amp` each way). The
// same at the same t on every device.
export const handheld = (t: number, amp: number, k: number): Pt3 => {
	const s = t / 1000;
	const w = (f: number, ph: number) => Math.sin(s * f * 2 * Math.PI + ph + k);
	return {
		x: amp * (0.6 * w(0.23, 0.4) + 0.4 * w(0.61, 2.1)),
		y: amp * (0.6 * w(0.19, 1.3) + 0.4 * w(0.53, 4.2)),
		z: amp * 0.7 * (0.6 * w(0.29, 3.1) + 0.4 * w(0.71, 0.7)),
	};
};
const plus = (a: Pt3, b: Pt3): Pt3 => ({
	x: a.x + b.x,
	y: a.y + b.y,
	z: a.z + b.z,
});
// The shot as somebody holds it: down among them, on his shoulder - what he
// looks at drifting about by this much of the picture, he himself by this
// much (feet); up high, on a stand. (`much`: more or less than that - on a
// tripod, hardly.)
const HELD = { look: 0.007, at: 0.035, under: 7.6 };
export const held = (cam: Cam, t: number, k = 0, much = 1): Cam =>
	cam.at.z > HELD.under && much === 1
		? cam
		: {
				at: plus(cam.at, handheld(t, HELD.at * much, k + 1.7)),
				look: plus(
					cam.look,
					handheld(t, HELD.look * much * Math.min(cam.width, 20), k),
				),
				width: cam.width,
			};

// ---- a scene's shots --------------------------------------------------------

// A shot a scene asks for: how long, and the camera over it (`u` from 0 to
// 1) - or more than one place it may be taken from, the first of them as
// good as any other the one.
export type Take = {
	ms: number;
	cam: ((u: number) => Cam) | ((u: number) => Cam)[];
	// Somebody in it has the floor: stayed on, however long.
	stay?: true;
	// Whose shot it is: of the places it may be taken from, his face to the
	// camera counts for the most.
	on?: number;
};
// (A narrow picture - 4:3 on a phone - in a little closer.)
export const NARROW = 0.82;

// Looked at so many times over a shot.
const LOOKS = 7;
// (As many again between each two of those.)
const WAY_LOOKS = 19;
const TIED = 0.04;
// A shot this long or longer is cut in two (ms), the first part this much of
// it.
const LONG = 9000;
const FIRST = 0.56;
// In close: so much of him, crown down (the picture's height, feet); from
// this far off to this (feet).
const CLOSE = { high: 2.95, near: 5, far: 48 };
// And from about his own height, this much over or under him for each foot
// off: any camera but one up in the stands (over this high) comes down to
// him, so what is behind him is the room and not its floor.
const LEVEL = 0.05;
const COMES_DOWN = 20;

type Shot = { cam: (u: number) => Cam; k: number };
// Where a camera goes on him: his head over the shot, steadied (a curve by
// its few places, none of them quite reached: a cameraman's pan, not each
// step of his).
const steadied = (at: Pt3[]) => (u: number) => {
	const n = at.length - 1;
	const s = Math.min(1, Math.max(0, u)) * n;
	const i = Math.min(n - 1, Math.floor(s));
	const f = s - i;
	const w = [
		(1 - f) ** 3 / 6,
		(3 * f ** 3 - 6 * f ** 2 + 4) / 6,
		(-3 * f ** 3 + 3 * f ** 2 + 3 * f + 1) / 6,
		f ** 3 / 6,
	];
	const out = { x: 0, y: 0, z: 0 };
	for (let j = 0; j < 4; j++) {
		const p = at[Math.min(n, Math.max(0, i + j - 1))]!;
		out.x += p.x * w[j]!;
		out.y += p.y * w[j]!;
		out.z += p.z * w[j]!;
	}
	return out;
};

type Asked = {
	cams: ((u: number) => Cam)[];
	t0: number;
	ms: number;
	stay: boolean;
	on: number | undefined;
	i: number;
};

// The faces a shot is of: those turned to it and in it, the nearest first.
const FACES = 6;
const facing = (cam: Cam, men: Seen[]): Seen[] => {
	const { f, far } = axes(cam);
	return men
		.flatMap((m) => {
			const x = m.head.x - cam.at.x;
			const y = m.head.y - cam.at.y;
			const depth = x * f.x + y * f.y + (m.head.z - cam.at.z) * f.z;
			const side = Math.abs(x * f.y - y * f.x);
			return depth > 0.6 &&
				m.worth > 0 &&
				m.fx * x + m.fy * y < 0 &&
				side < (cam.width * 0.6 * depth) / far
				? [{ m, depth }]
				: [];
		})
		.toSorted((a, b) => a.depth - b.depth)
		.slice(0, FACES)
		.map(({ m }) => m);
};
// Whether something of the room's is between a camera and a man's face (all
// but the last of the way: not his own chair).
const seenThrough = (walls: Walls, at: Pt3, m: Seen) => {
	const d = Math.hypot(m.head.x - at.x, m.head.y - at.y, m.head.z - at.z);
	const k = 1 - (m.r * 1.6) / d;
	return between(walls, at, {
		x: at.x + (m.head.x - at.x) * k,
		y: at.y + (m.head.y - at.y) * k,
		z: at.z + (m.head.z - at.z) * k,
	});
};

// How far his face is turned from a place: not at all within so much of
// straight at it (the cosine of it), all the way side on to it.
const TO_IT = 0.88;
const AWAY = 1.8;
const awayFrom = (at: Pt3, m: Seen) => {
	const x = at.x - m.head.x;
	const y = at.y - m.head.y;
	const turned = (m.fx * x + m.fy * y) / (Math.hypot(x, y) || 1);
	return Math.min(1, Math.max(0, (TO_IT - turned) / TO_IT));
};

// THE SHOT, FRAMED: of the places it may be taken from, the one with least in
// its way - men, or what stands in the room - and the best picture from it,
// panned, tipped and closed in a little to where nobody is cut by the side of
// it.
function* framing(
	{ cams, t0, ms, on, i }: Asked,
	people: People,
	narrow: boolean,
	walls: Walls | undefined,
): Generator<void, Shot> {
	const pic = picOf(narrow);
	const k = narrow ? NARROW : 1;
	const looks = <T>(n: number, of: (u: number) => T) =>
		Array.from({ length: n }, (_, j) => of(j / (n - 1)));
	const men: Seen[][] = [];
	for (let j = 0; j < WAY_LOOKS; j++) {
		men.push(people(t0 + (j / (WAY_LOOKS - 1)) * ms));
		yield;
	}
	const every = (WAY_LOOKS - 1) / (LOOKS - 1);
	let best: { cam: Shot["cam"]; trim: Trim; cost: number } | undefined;
	for (const cam of cams) {
		const views = looks(WAY_LOOKS, (u) => {
			const c = cam(settling(u));
			return { ...c, width: c.width * k };
		});
		let sum = 0;
		let worst = 0;
		if (cams.length > 1) {
			for (const [j, v] of views.entries()) {
				const way = inTheWay(v, men[j]!);
				sum += way / WAY_LOOKS;
				worst = Math.max(worst, way);
			}
		}
		let shut = 0;
		if (cams.length > 1 && walls) {
			for (let j = 0; j < LOOKS; j++) {
				shut += shutOut(views[j * every]!, men[j * every]!, pic, walls) / LOOKS;
			}
		}
		// (Whoever it is of, turned away from it.)
		let away = 0;
		if (on !== undefined && cams.length > 1) {
			for (let j = 0; j < LOOKS; j++) {
				const m = men[j * every]!.find((o) => o.pid === on);
				away += m ? awayFrom(views[j * every]!.at, m) / LOOKS : 0;
			}
		}
		const way = 2 * (sum + worst) + shut + AWAY * away;
		if (best && way > best.cost + 1.5) {
			continue;
		}
		// (Behind something of the room's, half way through it: only if there is
		// another place to take it from.)
		const behind = new Set<number>();
		if (walls && cams.length > 1) {
			const j = (WAY_LOOKS - 1) / 2;
			const from = views[j]!;
			for (const m of facing(from, men[j]!)) {
				if (seenThrough(walls, from.at, m)) {
					behind.add(m.pid);
				}
				yield;
			}
		}
		const hides = Array.from({ length: LOOKS }, (_, j) =>
			hidden(views[j * every]!.at, men[j * every]!, (m) => behind.has(m.pid)),
		);
		const costOf = (trim: Trim) => {
			let bad = 0;
			for (let j = 0; j < LOOKS; j++) {
				bad += badly(
					trimmed(views[j * every]!, trim, pic),
					men[j * every]!,
					pic,
					hides[j]!,
				);
			}
			return way + bad / LOOKS + strays(trim);
		};
		// (Closer or out, and over; then up or down; then over again.)
		let trim: Trim = { pan: 0, tip: 0, zoom: 1 };
		let cost = costOf(trim);
		const tryIt = (next: Trim) => {
			const c = costOf(next);
			if (c < cost - 0.01) {
				cost = c;
				trim = next;
			}
		};
		for (const zoom of ZOOMS) {
			for (const pan of PANS) {
				tryIt({ pan, tip: 0, zoom });
			}
		}
		const at = trim;
		for (const tip of TIPS) {
			tryIt({ ...at, tip });
		}
		const then = trim;
		for (const pan of PANS) {
			tryIt({ ...then, pan });
		}
		if (!best || cost < best.cost - TIED) {
			best = { cam, trim, cost };
		}
		yield;
	}
	const { cam, trim } = best!;
	return {
		cam: (u) => {
			const c = cam(settling(u));
			return trimmed({ ...c, width: c.width * k }, trim, pic);
		},
		k: i,
	};
}

// THE CUT IN, HALF WAY: one of them, close on a long lens, from wherever in
// the room one of its cameras has his face - nobody and nothing between
// them - as far off as it can be.
function* cutIn(
	{ t0, ms, i }: Asked,
	spots: Pt3[],
	people: People,
	narrow: boolean,
	walls: Walls | undefined,
	not: (at: Pt3) => boolean,
	used: number[],
): Generator<void, Shot | undefined> {
	const pic = picOf(narrow);
	const men: Seen[][] = [];
	for (let j = 0; j < LOOKS; j++) {
		men.push(people(t0 + (j / (LOOKS - 1)) * ms));
		yield;
	}
	const mid = men[(LOOKS - 1) / 2]!;
	const picks: { m: Seen; all: Seen[]; at: Pt3; score: number }[] = [];
	for (const m of mid) {
		if (m.worth <= 0 || not(m.head)) {
			continue;
		}
		const all = men.flatMap((of) => of.find((o) => o.pid === m.pid) ?? []);
		if (all.length < men.length) {
			continue;
		}
		// (Not somebody on his way across the room.)
		const gone = Math.max(
			...all.map((o) => Math.hypot(o.head.x - m.head.x, o.head.y - m.head.y)),
		);
		if (gone > 3) {
			continue;
		}
		for (const from of spots) {
			const off = Math.hypot(from.x - m.head.x, from.y - m.head.y);
			const at = {
				...from,
				z:
					from.z > COMES_DOWN
						? from.z
						: m.head.z +
							Math.max(-LEVEL * off, Math.min(LEVEL * off, from.z - m.head.z)),
			};
			const up = Math.abs(at.z - m.head.z) / off;
			if (off < CLOSE.near || off > CLOSE.far || up > 0.24) {
				continue;
			}
			const turned = Math.min(
				...all.map(
					(o) =>
						(o.fx * (at.x - o.head.x) + o.fy * (at.y - o.head.y)) /
						(Math.hypot(at.x - o.head.x, at.y - o.head.y) || 1),
				),
			);
			if (turned < 0.45) {
				continue;
			}
			let score =
				turned * 1.2 +
				Math.min(1, off / 16) * 0.8 -
				up * 3 +
				m.worth +
				hash01(m.pid, i) * 0.6 -
				used.filter((pid) => pid === m.pid).length * 2;
			// (Nobody between him and the lens, nor half in the picture in
			// front of him.)
			for (const [j, of] of men.entries()) {
				const h = all[j]!.head;
				const dx = h.x - at.x;
				const dy = h.y - at.y;
				const len = Math.hypot(dx, dy) || 1;
				for (const o of of) {
					const x = o.head.x - at.x;
					const y = o.head.y - at.y;
					const along = (x * dx + y * dy) / len;
					if (o.pid === m.pid || along < 0.3 || along > len + 6) {
						continue;
					}
					const side = Math.abs(x * dy - y * dx) / len;
					// (Somebody by him cut down the side of the picture.)
					const at0 = (len * side) / along;
					if (Math.abs(at0 - (CLOSE.high * 0.5) / pic.high) < 0.9) {
						score -= 0.12;
					}
					if (along > len - 0.6) {
						continue;
					}
					// (How low he is of the line to him.)
					const under = at.z + ((h.z - at.z) * along) / len - (o.head.z + o.r);
					const half = (CLOSE.high * 0.5 * along) / len / pic.high;
					if (side < half + 0.9 && under < half * pic.high * 1.3) {
						score -= side < half * 0.55 + 0.9 ? 3 : 0.8;
					}
				}
			}
			picks.push({ m, all, at, score });
		}
	}
	yield;
	picks.sort((a, b) => b.score - a.score);
	for (const { m, all, at, score } of picks.slice(0, 6)) {
		if (score < 1.4) {
			return undefined;
		}
		if (walls) {
			const near = Math.hypot(at.x - m.head.x, at.y - m.head.y);
			const short = 1 - (m.r * 1.8) / near;
			// (To his face, his chin, and either side of him.)
			let shut = false;
			for (const [over, down] of [
				[0, 0],
				[0, m.r],
				[1.2, 0],
				[-1.2, 0],
			] as const) {
				const sx = (-(m.head.y - at.y) / near) * over;
				const sy = ((m.head.x - at.x) / near) * over;
				shut = between(walls, at, {
					x: at.x + (m.head.x + sx - at.x) * short,
					y: at.y + (m.head.y + sy - at.y) * short,
					z: at.z + (m.head.z - down - at.z) * short,
				});
				yield;
				if (shut) {
					break;
				}
			}
			if (shut) {
				continue;
			}
		}
		used.push(m.pid);
		const track = steadied(all.map((o) => o.head));
		// (More room on the side he looks to.)
		const dx = m.head.x - at.x;
		const dy = m.head.y - at.y;
		const len = Math.hypot(dx, dy) || 1;
		const over = Math.max(
			-1,
			Math.min(1, (m.fx * -dy + m.fy * dx) / len / 0.7),
		);
		return {
			cam: (u) => {
				const h = track(u);
				const high = CLOSE.high * (1.05 - 0.09 * settling(u));
				const width = high / pic.high;
				return {
					at,
					look: {
						x: h.x + (-dy / len) * over * 0.09 * width,
						y: h.y + (dx / len) * over * 0.09 * width,
						z: lookFor(h.z, width, narrow),
					},
					width,
				};
			},
			k: i + 0.5,
		};
	}
	return undefined;
}

// A take worked out (each once, for a phone's picture and for a wide one):
// ahead of its cut a little at a time, or all at once if it is on already.
type Worked = { first: Shot; close?: Shot };
type Job = { it: Generator<void, Worked>; done?: Worked };

// ALL OF THEM, one after the other, round and round: where the camera is at a
// time. `people`: where everybody is at a time (round the same loop, so each
// shot comes on with everybody where they were the last time it did);
// `walls`: the room round them. (`much`: how much they are held, see held.)
export const filmed = (
	takes: Take[],
	loopMs: number,
	everybody: People,
	walls?: Walls,
	much = 1,
) => {
	const people =
		walls && walls.pos.length > 0 ? inside(everybody, walls) : everybody;
	const fit = loopMs / takes.reduce((a, s) => a + s.ms, 0);
	let sum = 0;
	const asked = takes.map(({ ms, cam, stay, on }, i): Asked => {
		const t0 = sum;
		sum += ms * fit;
		return {
			cams: Array.isArray(cam) ? cam : [cam],
			t0,
			ms: ms * fit,
			stay: !!stay || ms * fit < LONG,
			on,
			i,
		};
	});
	// (Who has been cut in on already: somebody else the next time.)
	const used: number[] = [];
	const usedNarrow: number[] = [];
	const spots = asked.flatMap((a) => a.cams.map((c) => c(0.5).at));
	const working = function* (a: Asked, narrow: boolean) {
		const ms = a.stay ? a.ms : a.ms * FIRST;
		const first = yield* framing({ ...a, ms }, people, narrow, walls);
		if (a.stay) {
			return { first };
		}
		// (In close on somebody already: somebody else then.)
		const c = first.cam(1);
		const close = yield* cutIn(
			{ ...a, t0: a.t0 + ms, ms: a.ms - ms },
			spots,
			people,
			narrow,
			walls,
			(at) => c.width < 9 && Math.hypot(at.x - c.look.x, at.y - c.look.y) < 2.5,
			narrow ? usedNarrow : used,
		);
		return close ? { first, close } : { first };
	};
	const jobs = new Map<string, Job>();
	const jobOf = (i: number, narrow: boolean) => {
		const key = `${i}${narrow ? "n" : ""}`;
		let job = jobs.get(key);
		if (!job) {
			job = { it: working(asked[i]!, narrow) };
			jobs.set(key, job);
		}
		return job;
	};
	const work = (job: Job, ms: number) => {
		const until = performance.now() + ms;
		while (!job.done && (ms === Infinity || performance.now() < until)) {
			const r = job.it.next();
			if (r.done) {
				job.done = r.value;
			}
		}
		return job.done;
	};
	return (time: number, narrow: boolean): Cam => {
		const t = time % loopMs;
		const i = Math.max(
			0,
			asked.findLastIndex((a) => t >= a.t0),
		);
		const a = asked[i]!;
		const { first, close } = work(jobOf(i, narrow), Infinity)!;
		// (The next one, before it is cut to.)
		work(jobOf((i + 1) % asked.length, narrow), AHEAD_MS);
		const cut = close ? FIRST : 1;
		const u = (t - a.t0) / a.ms;
		const shot = close && u >= cut ? close : first;
		return held(
			shot.cam(shot === close ? (u - cut) / (1 - cut) : u / cut),
			time,
			shot.k,
			much,
		);
	};
};
// (Of a frame.)
const AHEAD_MS = 1;
