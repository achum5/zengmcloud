import type { Pt } from "../geometry.ts";
import type { FootStep } from "../possession/footsteps.ts";
import {
	LEG_KEPT,
	legsIn,
	nearestRoom,
	packGoes,
	SHOE_UP,
} from "../possession/legRoom.ts";
import {
	ankleOff,
	chainAt,
	type FilmChain,
	footOver,
	type FootSpot,
	HIP_OUT,
	LEG,
	type Placed,
	READS,
	TOE,
} from "./chain.ts";
import { AT, FILM_HZ, type FilmLib } from "./library.ts";

// ROOM BESIDE THE NEXT MAN, FOR A MAN GOING AS FILMED. The men on film stepped
// where there was room for them beside the men they had by them - he has others.
// So each of his steps is held against the legs of whoever is by him, on its way
// there and while he is on it, his own as the film has it: and goes to the
// nearest spot to where it was going that leaves them clear of each other (see
// possession/legRoom.ts), and there round them.

const RAD = Math.PI / 180;
// (Of his leg, how much his thigh is.)
const THIGH = 0.511;
// HIS LEG AS FILMED, into `out` from `i` on (see legRoom.ts LEG_KEPT): `reads`
// as chainAt has it, him there, that foot where `foot` has it.
export const filmLeg = (
	out: Float64Array,
	i: number,
	height: number,
	size: number,
	reads: Float64Array,
	sink: number,
	him: Placed,
	side: number,
	foot: FootSpot,
): void => {
	const c = Math.cos(him.yaw);
	const sn = Math.sin(him.yaw);
	const h = reads[AT.legs]! * RAD;
	const lf = -Math.sin(h);
	const ls = Math.cos(h);
	const f = (reads[AT.swayF]! - side * HIP_OUT * lf) * size;
	const s = (reads[AT.swayS]! - side * HIP_OUT * ls) * size;
	const hx = him.x + f * c + s * sn;
	const hy = him.y + f * sn - s * c;
	let hz = (reads[AT.hips]! - sink) * size;
	const tx = Math.cos(foot.yaw);
	const ty = Math.sin(foot.yaw);
	ankleOff(foot.roll);
	const ax = foot.x + ankleOff.over * size * tx;
	const ay = foot.y + ankleOff.over * size * ty;
	const az = foot.lift + ankleOff.high * size;
	const thigh = THIGH * LEG * size;
	const shin = (1 - THIGH) * LEG * size;
	const dx = ax - hx;
	const dy = ay - hy;
	const flat = dx * dx + dy * dy;
	const long = 0.995 * (thigh + shin);
	if (flat + (hz - az) * (hz - az) > long * long) {
		hz = az + Math.sqrt(Math.max(0.01, long * long - flat));
	}
	const dz = az - hz;
	const d2 = flat + dz * dz;
	const d = Math.sqrt(d2);
	const along = (thigh * thigh - shin * shin + d2) / (2 * d);
	const off = Math.sqrt(Math.max(0, thigh * thigh - along * along));
	// (His knee out square to that line, so far round it from straight ahead of
	// his hips: see poses.ts FootAt.knee.)
	const uf = (dx * c + dy * sn) / d;
	const us = (dx * sn - dy * c) / d;
	const uu = dz / d;
	const by = lf * uf + ls * us;
	let af = lf - by * uf;
	let as = ls - by * us;
	let au = -by * uu;
	const an = Math.hypot(af, as, au) || 1;
	af /= an;
	as /= an;
	au /= an;
	const knee = reads[side > 0 ? AT.kneeOutN : AT.kneeOutF]!;
	const ck = Math.cos(knee);
	const sk = Math.sin(knee);
	const qf = ck * (us * au - uu * as) + sk * af;
	const qs = ck * (uu * af - uf * au) + sk * as;
	const qu = ck * (uf * as - us * af) + sk * au;
	out[i] = hx;
	out[i + 1] = hy;
	out[i + 2] = hz;
	out[i + 3] = hx + (dx * along) / d + (qf * c + qs * sn) * off;
	out[i + 4] = hy + (dy * along) / d + (qf * sn - qs * c) * off;
	out[i + 5] = hz + (dz * along) / d + qu * off;
	out[i + 6] = ax;
	out[i + 7] = ay;
	out[i + 8] = az;
	out[i + 9] = height;
	const shoe = SHOE_UP * height;
	out[i + 10] = ax;
	out[i + 11] = ay;
	out[i + 12] = Math.max(shoe, az - 0.15 * size);
	out[i + 13] = foot.x + tx * TOE * size;
	out[i + 14] = foot.y + ty * TOE * size;
	out[i + 15] = shoe + foot.lift;
};

// (See possession/footsteps.ts ROOM BESIDE THE NEXT MAN.)
const SWING = [0.15, 0.35, 0.55, 0.75] as const;
const DOWN = [0, 0.25, 0.5, 0.75, 1] as const;
const COUNTS = [0.5, 0.5, 0.5, 0.5, 0.6, 0.6, 0.6, 0.6, 0.5] as const;
const S = SWING.length;
const N = COUNTS.length;
const STOOD = 700;
const LEGS = 8;
const OFF = 0.8;
const IN = 0.12;
const MOST = 1;
const SPARE = 0.24;
const SIDE = 0.3;
const PAST = 0.15;
const REACH = 2.1;

const legs = COUNTS.map(() => new Float64Array(LEGS * LEG_KEPT));
const many = COUNTS.map(() => 0);
const times = COUNTS.map(() => 0);
const reads = COUNTS.map(() => new Float64Array(READS));
const hims = COUNTS.map((): Placed => ({ x: 0, y: 0, yaw: 0 }));
const spots = COUNTS.map((): FootSpot => ({
	x: 0,
	y: 0,
	yaw: 0,
	lift: 0,
	roll: 0,
}));
const mine = new Float64Array(LEG_KEPT);
const NOW: FootSpot = { x: 0, y: 0, yaw: 0, lift: 0, roll: 0 };
const ENDS: FootSpot = { x: 0, y: 0, yaw: 0, lift: 0, roll: 0 };
const HIM: Placed = { x: 0, y: 0, yaw: 0 };
const smooth = (u: number) => u * u * (3 - 2 * u);

// Each of his steps from `from` on, in turn: moved where there is room, where
// they are.
// (A little at a time: each `yield`, SOME more of them.)
const SOME = 24;
export function* filmBeside(
	lib: FilmLib,
	ch: FilmChain,
	steps: readonly [FootStep[], FootStep[]],
	from: number,
	to: number,
	height: number,
	him: (t: number, out: Placed) => void,
	// (See footsteps.ts StepIn.beside.)
	beside: (t: number, x: number, y: number, out: Float64Array) => number,
): Generator<undefined, void> {
	const { size } = ch;
	const end = ch.t0 + (ch.n - 1) * (1000 / FILM_HZ);
	const all = [...steps[0], ...steps[1]].sort(
		(a, b) => a.t0 - b.t0 || a.foot - b.foot,
	);
	const read = new Float64Array(READS);
	for (const [k, s] of all.entries()) {
		if (k % SOME === SOME - 1) {
			yield;
		}
		if (s.t0 < from || s.t0 > to) {
			continue;
		}
		const his = steps[s.foot];
		const i = his.indexOf(s);
		const was = his[i - 1];
		const t1 = Math.min(
			s.t1,
			s.t0 + (Number.isFinite(s.t1) ? 1e9 : STOOD),
			end,
		);
		let any = 0;
		for (let m = 0; m < N; m++) {
			if (m < S && !was) {
				many[m] = 0;
				continue;
			}
			const t =
				m < S
					? was!.t1 + (s.t0 - was!.t1) * SWING[m]!
					: s.t0 + (t1 - s.t0) * DOWN[m - S]!;
			times[m] = t;
			him(t, hims[m]!);
			many[m] = beside(t, hims[m]!.x, hims[m]!.y, legs[m]!);
			any += many[m]!;
		}
		if (any === 0) {
			continue;
		}
		// (How far off where the film has it that foot is, set down where it was
		// and where it is going to be.)
		let ax = 0;
		let ay = 0;
		if (was) {
			const t = Math.max(ch.t0, was.t1);
			him(t, HIM);
			chainAt(lib, ch, t, read);
			footOver(read, s.foot, HIM, size, ENDS);
			ax = was.x - ENDS.x;
			ay = was.y - ENDS.y;
		}
		him(s.t0, HIM);
		chainAt(lib, ch, s.t0, read);
		footOver(read, s.foot, HIM, size, ENDS);
		const bx = s.x - ENDS.x;
		const by = s.y - ENDS.y;
		for (let m = 0; m < N; m++) {
			if (many[m] === 0) {
				continue;
			}
			chainAt(lib, ch, times[m]!, reads[m]!);
			const p = spots[m]!;
			footOver(reads[m]!, s.foot, hims[m]!, size, p);
			if (m < S) {
				const u = smooth(SWING[m]!);
				p.x += ax + (bx - ax) * u;
				p.y += ay + (by - ay) * u;
			} else {
				p.x = s.x;
				p.y = s.y;
				p.yaw = s.yaw;
				p.lift = 0;
			}
		}
		const side = s.foot === 0 ? 1 : -1;
		const inBy = (
			n: number,
			dx: number,
			dy: number,
			wx: number,
			wy: number,
			so: number,
			most: number,
		): number => {
			for (let m = 0; m < n && so < most; m++) {
				const k = many[m]!;
				if (k === 0) {
					continue;
				}
				const p = spots[m]!;
				const u = m < S ? smooth(SWING[m]!) : 1;
				const out = m < S ? Math.sin(Math.PI * u) : 0;
				NOW.x = p.x + dx * u + wx * out;
				NOW.y = p.y + dy * u + wy * out;
				NOW.yaw = p.yaw;
				NOW.lift = p.lift;
				NOW.roll = p.roll;
				filmLeg(mine, 0, height, size, reads[m]!, 0, hims[m]!, side, NOW);
				let sum = 0;
				for (let j = 0; j < k; j++) {
					const d = legsIn(mine, 0, legs[m]!, j * LEG_KEPT, SPARE);
					sum += d * d;
				}
				so += (COUNTS[m]! * sum) / (IN * IN);
			}
			return so;
		};
		const here = inBy(N, 0, 0, 0, 0, 0, Infinity);
		if (here === 0) {
			continue;
		}
		// (Not across his other foot, nor further out than he reaches.)
		const others = steps[s.foot === 0 ? 1 : 0];
		let o: FootStep | undefined;
		for (const x of others) {
			if (x.t0 > s.t0) {
				break;
			}
			o = x;
		}
		const rx = -Math.sin(HIM.yaw);
		const ry = Math.cos(HIM.yaw);
		const apart = (x: number, y: number) =>
			o ? ((x - o.x) * rx + (y - o.y) * ry) * side : Infinity;
		const least = Math.min(SIDE * size, apart(s.x, s.y));
		const reach = Math.max(REACH * size, Math.hypot(s.x - HIM.x, s.y - HIM.y));
		const most = MOST * size;
		const hx = HIM.x;
		const hy = HIM.y;
		const off: Pt = nearestRoom((dx, dy, best) => {
			const d2 = dx * dx + dy * dy;
			return d2 > most * most ||
				Math.hypot(s.x + dx - hx, s.y + dy - hy) > reach ||
				apart(s.x + dx, s.y + dy) < least
				? Infinity
				: inBy(N, dx, dy, 0, 0, d2 / (OFF * OFF), best);
		}, here);
		s.x += off.x;
		s.y += off.y;
		if (!was) {
			continue;
		}
		const through = inBy(S, off.x, off.y, 0, 0, 0, Infinity);
		if (through === 0) {
			continue;
		}
		const past = apart((was.x + s.x) / 2, (was.y + s.y) / 2);
		const go = nearestRoom((wx, wy, best) => {
			const d2 = wx * wx + wy * wy;
			const out = (wx * rx + wy * ry) * side;
			return d2 > most * most || (out < 0 && past + out < PAST * size)
				? Infinity
				: inBy(S, off.x, off.y, wx, wy, d2 / (OFF * OFF), best);
		}, through);
		if (go.x !== 0 || go.y !== 0) {
			s.round = packGoes(go.x, go.y);
		}
	}
}
