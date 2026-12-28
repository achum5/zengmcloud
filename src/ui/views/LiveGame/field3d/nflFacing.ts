import type { BallSeg, Leg, Part, Play } from "./director.ts";
import type { Role } from "./formations.ts";
import type { Pt } from "./geometry.ts";
import { FACING_NET } from "./nflFacing.data.ts";
import type { Move } from "./poses.ts";

// WHICH WAY HE FACES AS HE GOES, AS THE NFL'S MEN DO. A corner runs with his
// shoulders to the quarterback, a safety backs off with his eyes on the ball,
// a man in pursuit comes across square to it: a fifth to a third of all the
// running on an NFL play is sideways on or back first. A small network (2,600
// numbers) learned it from the league's own tracking (1,860 plays: see
// tools/field3d-tape/facing): told where he goes over the next second and a
// half and where he comes from, the ball, the nearest man of the other side,
// what kind of play it is and what he plays, it says which way his shoulders
// are. Worked out as a play is first looked at, a man at a time.
//
// The new 3D only (see Play.nfl), and only while he is on his way somewhere of
// his own: in a block, a tackle, a catch or a throw he faces as that has him.

const HZ = 10;
const STEP_MS = 1000 / HZ;
const GROUPS = ["QB", "RB", "WR", "TE", "OL", "DL", "LB", "CB", "S"] as const;
const GROUP: Partial<Record<Role, (typeof GROUPS)[number]>> = {
	QB: "QB",
	RB: "RB",
	FB: "RB",
	X: "WR",
	Z: "WR",
	SL: "WR",
	SL2: "WR",
	TE: "TE",
	TE2: "TE",
	C: "OL",
	LG: "OL",
	RG: "OL",
	LT: "OL",
	RT: "OL",
	DE: "DL",
	DT: "DL",
	NT: "DL",
	SAM: "LB",
	MIKE: "LB",
	WILL: "LB",
	BUCK: "LB",
	CB: "CB",
	NB: "CB",
	FS: "S",
	SS: "S",
};
const OFFENSE = 5;

// (Told: where he was and will be, so many tenths of a second off; how he goes;
// the ball, how it goes; where he is on the field; what of the play it is; the
// nearest man of the other side; what he plays.)
const TIMES = [-10, -6, -3, 3, 6, 10, 15] as const;
const TOLD = 2 * TIMES.length + 31;
const WIDE = 32;

type Layer = { n: number; m: number; w: Float32Array; b: Float32Array };
let layers: Layer[] | undefined;
const layersOf = (): Layer[] => {
	if (!layers) {
		const text = atob(FACING_NET);
		const bytes = Uint8Array.from(text, (c) => c.charCodeAt(0));
		const view = new DataView(bytes.buffer);
		let at = 0;
		const four = (n: number) =>
			Float32Array.from({ length: n }, () => {
				at += 4;
				return view.getFloat32(at - 4, true);
			});
		layers = (
			[
				[WIDE, TOLD],
				[WIDE, WIDE],
				[2, WIDE],
			] as const
		).map(([n, m]) => {
			const one = four(n);
			const b = four(n);
			const w = new Float32Array(n * m);
			for (let i = 0; i < n * m; i++) {
				w[i] = view.getInt8(at++) * one[Math.floor(i / m)]!;
			}
			return { n, m, w, b };
		});
	}
	return layers;
};
const A = new Float32Array(TOLD);
const B = new Float32Array(TOLD);
// (What it says of `A`: which way, as a point that way off, further the surer.)
const said = (): [number, number] => {
	let into = A;
	let out = B;
	for (const [k, { n, m, w, b }] of layersOf().entries()) {
		for (let i = 0; i < n; i++) {
			let s = b[i]!;
			for (let j = 0; j < m; j++) {
				s += w[i * m + j]! * into[j]!;
			}
			out[i] = k < 2 ? s * Math.min(1, Math.max(0, s / 6 + 0.5)) : s;
		}
		[into, out] = [out, into];
	}
	return [into[0]!, into[1]!];
};

// The play as it is told of: every man's way over it and the ball's, ten times
// a second from the snap to the end of it, the offense going up the field.
type Told = {
	n: number;
	pass: boolean;
	throws: number;
	comes: number;
	ball: Float32Array;
	men: Map<number, { g: number; off: boolean; xy: Float32Array }>;
};
const tolds = new WeakMap<Play, Told | undefined>();
// (Where the ball is over the field, nobody having it.)
export const ballOnItsOwn = (
	b: Exclude<BallSeg, { kind: "held" }>,
	t: number,
): Pt => {
	if (b.kind !== "fly") {
		return b.at;
	}
	const u = Math.min(1, (t - b.t0) / (b.t1 - b.t0));
	return {
		x: b.from.x + (b.to.x - b.from.x) * u,
		y: b.from.y + (b.to.y - b.from.y) * u,
	};
};
const toldOf = (
	play: Play,
	spot: (part: Part, t: number) => Pt,
): Told | undefined => {
	if (tolds.has(play)) {
		return tolds.get(play);
	}
	const { snap, whistle, dir, losX, ballY } = play;
	let told: Told | undefined;
	if ((play.kind === "run" || play.kind === "pass") && whistle > snap) {
		const n = Math.max(2, Math.floor((whistle - snap) / STEP_MS) + 1);
		const men: Told["men"] = new Map();
		for (const p of play.parts) {
			const group = GROUP[p.role];
			if (!group) {
				continue;
			}
			const g = GROUPS.indexOf(group);
			const xy = new Float32Array(n * 2);
			for (let k = 0; k < n; k++) {
				const at = spot(p, snap + k * STEP_MS);
				xy[k * 2] = (at.x - losX) * dir;
				xy[k * 2 + 1] = (at.y - ballY) * dir;
			}
			men.set(p.pid, { g, off: g < OFFENSE, xy });
		}
		const ball = new Float32Array(n * 2);
		let s = 0;
		for (let k = 0; k < n; k++) {
			const t = snap + k * STEP_MS;
			while (play.ball[s + 1] && play.ball[s + 1]!.t0 <= t) {
				s++;
			}
			const b = play.ball[s];
			if (b?.kind === "held") {
				const man = men.get(b.pid);
				ball[k * 2] = man?.xy[k * 2] ?? 0;
				ball[k * 2 + 1] = man?.xy[k * 2 + 1] ?? 0;
			} else if (b) {
				const at = ballOnItsOwn(b, t);
				ball[k * 2] = (at.x - losX) * dir;
				ball[k * 2 + 1] = (at.y - ballY) * dir;
			}
		}
		const thrown = play.ball.find(
			(b) => b.kind === "fly" && b.spiral === true && b.t0 > snap,
		);
		const at = (t: number) => Math.round((t - snap) / STEP_MS);
		const thrownIs = thrown?.kind === "fly" ? thrown : undefined;
		told = {
			n,
			pass: play.kind === "pass",
			throws: thrownIs ? at(thrownIs.t0) : Infinity,
			comes: thrownIs ? at(thrownIs.t1) : Infinity,
			ball,
			men,
		};
	}
	tolds.set(play, told);
	return told;
};

const most = (x: number, by: number) => Math.min(by, Math.max(-by, x));
// (How a way goes at step k, feet a second.)
const goesAt = (xy: Float32Array, k: number, c: 0 | 1, n: number): number => {
	const a = Math.max(0, k - 1);
	const b = Math.min(n - 1, k + 1);
	return ((xy[b * 2 + c]! - xy[a * 2 + c]!) * HZ) / (b - a);
};

// HIS FACING OVER THE PLAY, a step at a time, run on from one to the next (not
// kept to one turn round), and eased: from the snap.
const EVEN = [0.0044, 0.054, 0.242, 0.399, 0.242, 0.054, 0.0044] as const;
const ways = new WeakMap<Part, Float32Array>();
const wayOf = (told: Told, part: Part, dir: number): Float32Array => {
	const had = ways.get(part);
	if (had) {
		return had;
	}
	const { n, ball, men } = told;
	const me = men.get(part.pid)!;
	const { xy } = me;
	const raw = new Float32Array(n * 2);
	for (let k = 0; k < n; k++) {
		const x = xy[k * 2]!;
		const y = xy[k * 2 + 1]!;
		let i = 0;
		const put = (...all: number[]) => {
			for (const v of all) {
				A[i++] = v;
			}
		};
		for (const by of TIMES) {
			const q = Math.min(n - 1, Math.max(0, k + by)) * 2;
			put((xy[q]! - x) / 10, (xy[q + 1]! - y) / 10);
		}
		const vx = goesAt(xy, k, 0, n);
		const vy = goesAt(xy, k, 1, n);
		const v = Math.sqrt(vx * vx + vy * vy);
		put(vx / 15, vy / 15, v / 15, vx / Math.max(v, 2), vy / Math.max(v, 2));
		const dx = ball[k * 2]! - x;
		const dy = ball[k * 2 + 1]! - y;
		const d = Math.sqrt(dx * dx + dy * dy);
		put(dx / Math.max(d, 2), dy / Math.max(d, 2), Math.min(d, 60) / 30);
		put(goesAt(ball, k, 0, n) / 30, goesAt(ball, k, 1, n) / 30);
		put(most(x / 30, 2), y / 60);
		const { pass, throws, comes } = told;
		put(
			pass && k < throws ? 1 : 0,
			k >= throws && k < comes ? 1 : 0,
			pass && k >= comes ? 1 : 0,
			pass ? 0 : 1,
			Math.min(k, 40) / 20,
			pass ? Math.min(20, Math.max(0, throws - k)) / 10 : 0,
		);
		let near = Infinity;
		let him = me;
		for (const o of men.values()) {
			if (o.off !== me.off) {
				const ox = o.xy[k * 2]! - x;
				const oy = o.xy[k * 2 + 1]! - y;
				if (ox * ox + oy * oy < near) {
					near = ox * ox + oy * oy;
					him = o;
				}
			}
		}
		put(
			most((him.xy[k * 2]! - x) / 10, 3),
			most((him.xy[k * 2 + 1]! - y) / 10, 3),
			goesAt(him.xy, k, 0, n) / 15,
			goesAt(him.xy, k, 1, n) / 15,
		);
		for (let g = 0; g < GROUPS.length; g++) {
			put(g === me.g ? 1 : 0);
		}
		const [c, s] = said();
		const l = Math.max(1e-6, Math.sqrt(c * c + s * s));
		raw[k * 2] = c / l;
		raw[k * 2 + 1] = s / l;
	}
	const out = new Float32Array(n);
	let was = 0;
	for (let k = 0; k < n; k++) {
		let c = 0;
		let s = 0;
		for (const [i, w] of EVEN.entries()) {
			const q = Math.min(n - 1, Math.max(0, k + i - 3)) * 2;
			c += w * raw[q]!;
			s += w * raw[q + 1]!;
		}
		const yaw = Math.atan2(s, c) + (dir > 0 ? 0 : Math.PI);
		was = k === 0 ? yaw : was + turnTo(was, yaw);
		out[k] = was;
	}
	ways.set(part, out);
	return out;
};
const turnTo = (a: number, b: number): number =>
	b - a - 2 * Math.PI * Math.round((b - a) / (2 * Math.PI));

// (On his way somewhere, in nothing that has him face any one way.)
export const OWN: ReadonlySet<Move> = new Set<Move>([
	"walk",
	"jog",
	"run",
	"sprint",
	"back",
	"shuffle",
	"slide",
	"settle",
]);
// (Nor with his arms out for the ball, on the run or off a cut: those men of the
// league's are in there too.)
const REACHES: ReadonlySet<Move> = new Set<Move>([
	"catch",
	"reachUp",
	"callFor",
]);
const isOwn = (l: Leg | undefined): boolean =>
	l !== undefined &&
	(OWN.has(l.move) || l.move === "juke") &&
	!l.turn &&
	(!l.arms || REACHES.has(l.arms)) &&
	!l.on;
// (Not for less than this; something else for less than this in the middle of
// it, on through it, ms.)
const LEAST_MS = 1000;
const THROUGH_MS = 200;
// (When he goes so, from the snap to the end of it.)
const freeOf = (play: Play, part: Part): [number, number][] => {
	const { snap, whistle } = play;
	// (Dropping back, he has the field to look at: see poses.ts.)
	const from =
		part.role === "QB" && play.kind === "pass"
			? (play.ball.find((b) => b.kind === "fly" && b.t0 > snap)?.t0 ?? Infinity)
			: snap;
	const out: [number, number][] = [];
	for (const l of part.legs) {
		const a = Math.max(l.t0, from);
		const b = Math.min(l.t1, whistle);
		if (b <= a || !isOwn(l)) {
			continue;
		}
		const last = out.at(-1);
		if (last && a - last[1] < THROUGH_MS) {
			last[1] = b;
		} else {
			out.push([a, b]);
		}
	}
	return out.filter(([a, b]) => b - a >= LEAST_MS);
};

// FROM THE ONE TO THE OTHER: he starts where he is, and what he is off the way
// he is to face then goes, over so long at least (ms) - and no quicker round
// than so much (radians a second, at its quickest).
const COMES_MS = 300;
const COMES_MOST = 9;
type Turn = { t: number; own: boolean; off: number; ms: number };
const eased = (x: number) => {
	const u = Math.min(1, Math.max(0, x));
	return u * u * (3 - 2 * u);
};
const turns = new WeakMap<Part, Turn[]>();

// Which way he faces at t: as real men do there, or `laid`, as the play has him.
export const nflFaces = (
	play: Play,
	part: Part,
	t: number,
	laid: (t: number) => number,
	spot: (part: Part, t: number) => Pt,
): number => {
	const told = t > play.snap ? toldOf(play, spot) : undefined;
	if (!told?.men.has(part.pid)) {
		return laid(t);
	}
	const faces = (q: Turn | undefined, at: number): number => {
		if (!q) {
			return laid(at);
		}
		const left = q.off * (1 - eased((at - q.t) / q.ms));
		if (!q.own) {
			return laid(at) + left;
		}
		const way = wayOf(told, part, play.dir);
		const u = Math.min(told.n - 1, (at - play.snap) / STEP_MS);
		const k = Math.min(told.n - 2, Math.floor(u));
		return way[k]! + (way[k + 1]! - way[k]!) * (u - k) + left;
	};
	let all = turns.get(part);
	if (!all) {
		all = [];
		for (const [a, b] of freeOf(play, part)) {
			for (const [at, own] of [
				[a, true],
				[b, false],
			] as const) {
				const q: Turn = { t: at, own, off: 0, ms: 1 };
				q.off = turnTo(faces(q, at), faces(all.at(-1), at));
				q.ms = Math.max(COMES_MS, (1500 * Math.abs(q.off)) / COMES_MOST);
				all.push(q);
			}
		}
		turns.set(part, all);
	}
	return faces(
		all.findLast((q) => q.t <= t),
		t,
	);
};
