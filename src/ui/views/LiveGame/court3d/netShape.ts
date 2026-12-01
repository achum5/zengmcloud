import type { HoopFx, HoopRing } from "./arena.ts";
import { COURT_W, RIM_Z } from "./geometry.ts";

// HOW THE NET MOVES (as the page's drawing of it has it - see arena.ts
// drawHoop - and the net built in Blender, knot by knot - see gpu/net.ts):
// after a make it whips up and sways, the bottom of it most; a dunk yanks it
// down first; the ball in its way down through the iron pulls it down with
// it, the bottom most as it gets down there, and the net goes round it, not
// through it.
//
// How near the middle of the rim the ball has to be to be in it (feet); how
// far down it pulls the net's foot; how far from the ball the net is kept
// (its radius and the cord's).
export const NET_IN = 0.9;
export const NET_DRAG = 0.35;
export const NET_ROUND = 0.39 + 0.06;
// The net's length at rest (feet, down from the rim), for where the ball is
// still in it.
const NET_LONG = 1.55;

// How far the net is pulled by the ball at this rim (`rz` its height): how
// much of the ball is in it (0 to 1) and how far down it drags it (0 to 1).
export const netPull = (
	ball: { x: number; y: number; z: number } | undefined,
	rx: number,
	ry: number,
	rz: number,
): { inNet: number; drag: number } => {
	if (!ball) {
		return { inNet: 0, drag: 0 };
	}
	const across = Math.hypot(ball.x - rx, ball.y - ry);
	const inNet =
		clamp01((NET_IN - across) / 0.3) *
		clamp01((rz + 0.1 - ball.z) / 0.4) *
		clamp01((ball.z - (rz - NET_LONG - 0.7)) / 0.4);
	return { inNet, drag: inNet * clamp01((rz - 0.5 - ball.z) / 0.7) };
};
const clamp01 = (v: number) => Math.max(0, Math.min(1, v));

// The net's knots where they are this moment (feet, the world's), from
// where each hangs at rest (`rest`: x, y, z round the middle of the rim, row
// by row of `cols` from the rim's down, `rows` rows under the rim's), the
// basket's ringing and what is going on at it (see hoopRing).
export const netKnots = (
	rest: Float32Array,
	cols: number,
	rows: number,
	side: 0 | 1,
	fx: HoopFx,
	ring: HoopRing,
	out = new Float32Array(rest.length),
): Float32Array => {
	const rx = side === 0 ? 5.25 : COURT_W - 5.25;
	const ry = 25 + ring.rock;
	const rz = RIM_Z - ring.bend + ring.shake * 0.5;
	const ringing = fx.dunk * fx.dunk * (fx.big ? 1.5 : 1);
	const lift = fx.swish * 0.75 - ringing * 0.5 * Math.cos(fx.t / 40);
	// (Swaying, the bottom a little behind the top - a wave down it.)
	const swing = fx.swish * 0.12 + ringing * 0.1;
	const { inNet, drag } = netPull(fx.ball, rx, ry, rz);
	const B = fx.ball;
	const n = rest.length / 3;
	for (let k = 0; k < n; k++) {
		const r = Math.floor(k / cols);
		const t = Math.min(1, r / rows);
		let x = rx + rest[k * 3]! + swing * t * Math.sin(fx.t / 45 - 0.35 * r);
		let y = ry + rest[k * 3 + 1]!;
		const z = rz + rest[k * 3 + 2]! + lift * t - NET_DRAG * drag * t ** 1.3;
		if (B && inNet > 0 && r > 0) {
			const vx = x - B.x;
			const vy = y - B.y;
			const d = Math.hypot(vx, vy);
			const dz = z - B.z;
			const need = Math.sqrt(Math.max(0, NET_ROUND ** 2 - dz * dz));
			if (d < need && d > 1e-4) {
				const s = 1 + ((need - d) / d) * inNet;
				x = B.x + vx * s;
				y = B.y + vy * s;
			}
		}
		out[k * 3] = x;
		out[k * 3 + 1] = y;
		out[k * 3 + 2] = z;
	}
	return out;
};
