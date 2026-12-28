// AFTER A SHOT, LEARNED FROM NBA MEN: how each man goes from the moment it
// leaves the hand - in for it, out to his spot, back for the other end, onto his
// man - as one way of his own over the three seconds after it.
//
// Once it was a table: how much farther from the rim, and how far round it, NBA
// men as far out as he was were 0.5 s on, as the ball got there and every 0.3 s
// after, and a curve through those. It had them in the right places on average,
// whatever a man was doing: one on the run was stopped where men who stood as far
// out as he did had got to. Real ones let go into it from where they were and as
// they went, 7 ft/s and more across or out, kept .95 of it for 0.2 s and .75 for
// 0.8; it had them at .80 and .60, and a man running out at .48 and .03. In the
// game they braked as the ball left the hand twice as often as NBA men did.
//
// So nothing says where he is to be now, only how he speeds up and slows down on
// the way he is on: PUSHES of them, the pace of it straight on in between, from
// exactly as he goes as it leaves the hand. What he sees: himself, the
// shooter, the shot (how far, how long in the air, whether it falls, who has it
// after and when), his own man and how that one goes, the nearest of his own
// side, who is in there before him - and three numbers of his own, for what NBA
// men in the same place did differently. Learned from 13,900 shots of 105 SportVU games of 2015-16 by how
// near a handful of his ways come to the one the man took, and how far apart
// they are (the energy score): neither all the same nor off anywhere no man
// went. On four games kept out of it: the share of the shooter's men within 8 ft
// of the rim as the ball gets there 19% (theirs 20), and of the others 40 (40).
//
// Fitted by tools/court3d-glass.

import { COURT_H, COURT_W } from "./geometry.ts";
import { GLASS_NETS } from "./glassGoes.data.ts";
import { normalCdf } from "./learned/closeouts.ts";

type Pt = { x: number; y: number };

// (Theirs this near the shooter as he lets it go, ft: on him.)
export const GLASS_ON = 6;
// 0 the shooter's men, 1 theirs, 2 theirs on the shooter.
export type GlassSide = 0 | 1 | 2;

export type GlassShot = {
	// The rim's middle, where the shooter was as it was let go (R) and when it is
	// at the rim (A), ms; who has it off the rim, and when.
	rim: Pt;
	at: Pt;
	// (He goes by it from then.)
	from: number;
	R: number;
	A: number;
	made: boolean;
	had?: { t: number; ours: boolean; pid: number };
};
export type GlassMan = {
	pid: number;
	// (The shooter's, or theirs.)
	ours: boolean;
	p: Pt;
	v: Pt;
};

// When his pushes are, s after it leaves the hand.
const PUSHES = [0, 0.2, 0.4, 0.7, 1, 1.4, 1.9, 2.5, 3.2, 4] as const;
// (Beyond the last of what they learned from, s: on as he was going then, ever
// less of it.)
const GOES_TILL = 3;
const COAST = 1.5;
// (How many of his ways he has it from: he takes one of them, by his draw, in
// their order from the rim - so that a better rebounder's is nearer in.)
export const GLASS_TRIES = 8;
// (Nearer in by so much of a normal score for each 1 of his rebounding, 0-1,
// over the average man's: NBA men's places among the others against their 2016
// ratings, by side.)
const REB: readonly (readonly [number, number])[] = [
	[-0.16, 0.497],
	[-0.2, 0.4],
	[-0.07, 0.49],
];
const NEXT_MOST = 15;
// (No nearer a line than this, ft, or than he was.)
const FROM_LINE = 1;
// (Spread evenly over three numbers, however many are taken.)
const EVENLY = [0.8191725133961645, 0.671043606703789, 0.5497004779019703];

// (The normal score of a draw, 0..1: Acklam's rational approximation, to
// 1.2e-9.)
export const scoreOf = (u: number): number => {
	const p = Math.min(1 - 1e-9, Math.max(1e-9, u));
	const a = [
		-39.69683028665376, 220.9460984245205, -275.9285104469687, 138.357751867269,
		-30.66479806614716, 2.506628277459239,
	];
	const b = [
		-54.47609879822406, 161.5858368580409, -155.6989798598866,
		66.80131188771972, -13.28068155288572,
	];
	const c = [
		-0.007784894002430293, -0.3223964580411365, -2.400758277161838,
		-2.549732539343734, 4.374664141464968, 2.938163982698783,
	];
	const d = [
		0.007784695709041462, 0.3224671290700398, 2.445134137142996,
		3.754408661907416,
	];
	const tail = (q: number) =>
		(((((c[0]! * q + c[1]!) * q + c[2]!) * q + c[3]!) * q + c[4]!) * q +
			c[5]!) /
		((((d[0]! * q + d[1]!) * q + d[2]!) * q + d[3]!) * q + 1);
	if (p < 0.02425) {
		return tail(Math.sqrt(-2 * Math.log(p)));
	}
	if (p > 1 - 0.02425) {
		return -tail(Math.sqrt(-2 * Math.log(1 - p)));
	}
	const q = p - 0.5;
	const r = q * q;
	return (
		((((((a[0]! * r + a[1]!) * r + a[2]!) * r + a[3]!) * r + a[4]!) * r +
			a[5]!) *
			q) /
		(((((b[0]! * r + b[1]!) * r + b[2]!) * r + b[3]!) * r + b[4]!) * r + 1)
	);
};

const seen = new Float64Array(37);
let many = 0;
const sees = (x: number, y: number, by: number): void => {
	seen[many++] = x / by;
	seen[many++] = y / by;
};

// The five of the shooter's and the five of theirs matched up as it goes up,
// nearest one another in all.
export const glassPairs = (men: readonly GlassMan[]): Map<number, number> => {
	const os = men.filter((m) => m.ours);
	const ds = men.filter((m) => !m.ours);
	const out = new Map<number, number>();
	const n = os.length;
	if (ds.length !== n || n === 0 || n > 5) {
		return out;
	}
	const d = os.map((o) =>
		ds.map((q) => Math.hypot(o.p.x - q.p.x, o.p.y - q.p.y)),
	);
	let best = Infinity;
	let bestPerm: number[] = [];
	const perm: number[] = [];
	const used = new Array<boolean>(n).fill(false);
	const walk = (i: number, sum: number) => {
		if (sum >= best) {
			return;
		}
		if (i === n) {
			best = sum;
			bestPerm = [...perm];
			return;
		}
		for (let j = 0; j < n; j++) {
			if (!used[j]) {
				used[j] = true;
				perm.push(j);
				walk(i + 1, sum + d[i]![j]!);
				perm.pop();
				used[j] = false;
			}
		}
	};
	walk(0, 0);
	for (const [i, j] of bestPerm.entries()) {
		out.set(os[i]!.pid, ds[j]!.pid);
		out.set(ds[j]!.pid, os[i]!.pid);
	}
	return out;
};

// (Where he is `t` s on, along one line of the floor, by his pushes from `at` of
// them on: from p, going v.)
const along = (
	p: number,
	v: number,
	push: Float64Array,
	at: number,
	t: number,
) => {
	let x = p;
	let w = v;
	for (let k = 0; k < PUSHES.length - 1; k++) {
		const a = push[at + k]!;
		const b = push[at + k + 1]!;
		const h = PUSHES[k + 1]! - PUSHES[k]!;
		const s = Math.min(h, t - PUSHES[k]!);
		const j = (b - a) / h;
		x += s * (w + s * (a / 2 + (s * j) / 6));
		w += s * (a + (s * j) / 2);
		if (s < h) {
			break;
		}
	}
	return [x, w] as const;
};

// (Pulled up over the last of it to a line, not at it: along it he is never nearer
// than FROM_LINE, or than he was.)
const EASES_OVER = 3;
const onFloor = (from: number, to: number, size: number): number => {
	const back = to < from;
	const room = Math.max(0, (back ? from : size - from) - FROM_LINE);
	const eases = Math.min(EASES_OVER, room);
	const goes = Math.abs(to - from);
	const over = goes - (room - eases);
	const by =
		over <= 0 ? goes : room - (eases > 0 ? eases * Math.exp(-over / eases) : 0);
	return back ? from - by : from + by;
};

// A man's way after the shot, from as he stands and goes as it leaves the hand.
export const glassGoes = (
	shot: GlassShot,
	men: readonly GlassMan[],
	me: GlassMan,
	side: GlassSide,
	shooter: number,
	// (His own man, and where that one is going.)
	man: { at: GlassMan; goes: (t: number) => Pt } | undefined,
	// (His draw, 0..1: which of his ways, the nearest in first; and three
	// more, his own.)
	u: number,
	own: readonly [number, number, number],
	reb: number | undefined,
	// (How much of the way there most went he goes: ./legs.ts.)
	legs = 1,
): ((t: number) => Pt) => {
	const { rim, at, from, R, A, made, had } = shot;
	const net = GLASS_NETS[side];
	// (All of it from the rim, out from the end line, his side of the floor the
	// same one always.)
	const sx = rim.x > COURT_W / 2 ? -1 : 1;
	const sy = me.p.y >= rim.y ? 1 : -1;
	const px = (me.p.x - rim.x) * sx;
	const py = (me.p.y - rim.y) * sy;
	const vx = me.v.x * sx;
	const vy = me.v.y * sy;
	const d = Math.hypot(px, py);
	const r = Math.max(0.5, d);
	const inX = -px / r;
	const inY = -py / r;
	const qx = (at.x - rim.x) * sx;
	const qy = (at.y - rim.y) * sy;
	const soon = (R - from) / 1000;
	const air = (A - R) / 1000;
	const got =
		made || !had ? 2.5 : Math.max(0, Math.min(2.5, (had.t - A) / 1000));
	many = 0;
	sees(px, py, 20);
	seen[many++] = d / 20;
	sees(vx * inX + vy * inY, vx * inY - vy * inX, 10);
	sees(vx, vy, 10);
	seen[many++] = Math.hypot(vx, vy) / 10;
	sees(qx, qy, 20);
	seen[many++] = Math.hypot(qx - px, qy - py) / 20;
	seen[many++] = Math.hypot(qx, qy) / 20;
	seen[many++] = soon;
	seen[many++] = air;
	seen[many++] = made ? 1 : 0;
	seen[many++] = got;
	seen[many++] = !made && had?.ours ? 1 : 0;
	seen[many++] = !made && had?.pid === me.pid ? 1 : 0;
	const by = men.find((m) => m.pid === shooter);
	sees(by ? (by.p.x - at.x) * sx : 0, by ? (by.p.y - at.y) * sy : 0, 10);
	const mx = man ? (man.at.p.x - me.p.x) * sx : 0;
	const my = man ? (man.at.p.y - me.p.y) * sy : 0;
	sees(mx, my, 10);
	sees(man ? man.at.v.x * sx : 0, man ? man.at.v.y * sy : 0, 10);
	seen[many++] = Math.hypot(mx, my) / 10;
	let same = 0;
	let others = 0;
	for (const o of men) {
		if (o !== me && Math.hypot(o.p.x - rim.x, o.p.y - rim.y) < d) {
			if (o.ours !== me.ours) {
				others += 1;
			} else if (o.pid !== shooter) {
				same += 1;
			}
		}
	}
	seen[many++] = same / 4;
	seen[many++] = others / 5;
	// (Whoever of his own is nearest him, the shooter aside: so far off, NEXT_MOST ft
	// at the most, and how that one goes.)
	let next: GlassMan | undefined;
	let nextBy = Infinity;
	for (const o of men) {
		if (o !== me && o.ours === me.ours && o.pid !== shooter) {
			const by = Math.hypot(o.p.x - me.p.x, o.p.y - me.p.y);
			if (by < nextBy) {
				nextBy = by;
				next = o;
			}
		}
	}
	const near = Math.min(1, NEXT_MOST / Math.max(0.1, nextBy));
	sees(
		next ? (next.p.x - me.p.x) * sx * near : 0,
		next ? (next.p.y - me.p.y) * sy * near : 0,
		10,
	);
	sees(next ? next.v.x * sx : 0, next ? next.v.y * sy : 0, 10);
	if (side !== 0) {
		for (const t of [0.5, air, air + 0.6]) {
			const q = man?.goes(R + Math.min(GOES_TILL, t) * 1000);
			sees(
				q ? (q.x - man!.at.p.x) * sx : 0,
				q ? (q.y - man!.at.p.y) * sy : 0,
				10,
			);
		}
	}
	// (What he sees, the same for all his ways; then each of them.)
	const { a, b, c, e } = net;
	const n = a.length;
	const base = new Float64Array(n);
	for (let i = 0; i < n; i++) {
		const w = a[i]!;
		let v = w[many + 3]!;
		for (let k = 0; k < many; k++) {
			v += w[k]! * seen[k]!;
		}
		base[i] = v;
	}
	const K = PUSHES.length;
	const straight = new Float64Array(2 * K);
	for (let i = 0; i < 2 * K; i++) {
		const w = e[i]!;
		let v = w[many + 3]!;
		for (let k = 0; k < many; k++) {
			v += w[k]! * seen[k]!;
		}
		straight[i] = v;
	}
	const h1 = new Float64Array(n);
	const h2 = new Float64Array(n);
	const ways: { push: Float64Array; far: number }[] = [];
	const look = soon + air + 0.3;
	const till = soon + GOES_TILL;
	for (let j = 0; j < GLASS_TRIES; j++) {
		const z = own.map((o, k) => {
			const f = o + (j + 1) * EVENLY[k]!;
			return scoreOf(f - Math.floor(f));
		});
		for (let i = 0; i < n; i++) {
			const w = a[i]!;
			h1[i] = Math.max(
				0,
				base[i]! +
					z[0]! * w[many]! +
					z[1]! * w[many + 1]! +
					z[2]! * w[many + 2]!,
			);
		}
		for (let i = 0; i < n; i++) {
			const w = b[i]!;
			let v = w[n]!;
			for (let k = 0; k < n; k++) {
				v += w[k]! * h1[k]!;
			}
			h2[i] = Math.max(0, v);
		}
		const push = new Float64Array(2 * K);
		for (let i = 0; i < 2 * K; i++) {
			const w = c[i]!;
			const l = e[i]!;
			let v =
				w[n]! +
				straight[i]! +
				z[0]! * l[many]! +
				z[1]! * l[many + 1]! +
				z[2]! * l[many + 2]!;
			for (let k = 0; k < n; k++) {
				v += w[k]! * h2[k]!;
			}
			push[i] = v * 10;
		}
		const [x] = along(px, vx, push, 0, look);
		const [y] = along(py, vy, push, K, look);
		ways.push({ push, far: Math.hypot(x, y) });
	}
	ways.sort((p, q) => p.far - q.far);
	const [k0, mid] = REB[side]!;
	const draw = normalCdf(
		scoreOf(u) +
			(reb === undefined ? 0 : k0 * (reb - mid) * Math.sqrt(2 * Math.PI)),
	);
	const { push } =
		ways[Math.min(GLASS_TRIES - 1, Math.floor(draw * GLASS_TRIES))]!;
	return (t) => {
		const s = (t - from) / 1000;
		if (s <= 0) {
			return { ...me.p };
		}
		const [x1, wx] = along(px, vx, push, 0, Math.min(till, s));
		const [y1, wy] = along(py, vy, push, K, Math.min(till, s));
		const on = s > till ? COAST * (1 - Math.exp(-(s - till) / COAST)) : 0;
		const x = x1 + wx * on;
		const y = y1 + wy * on;
		// (The quicker or slower for it, not at once.)
		const k = 1 + (legs - 1) * Math.min(1, s);
		return {
			x: onFloor(me.p.x, me.p.x + k * (x - px) * sx, COURT_W),
			y: onFloor(me.p.y, me.p.y + k * (y - py) * sy, COURT_H),
		};
	};
};
