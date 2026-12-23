import { bodyPoint, type PlayerState } from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import type { Skeleton } from "./poses.ts";
import { STAGE, STAND, trophyWith } from "./titleStage.ts";
import type { TitleStage } from "./titleTimes.ts";

// WHERE THE TROPHY IS at a moment: on its stand, or in the hands of whoever
// has it - as his hands are, each side of the foot of it - or on its way
// from one of them to the next, both with hold of it.

type V = [number, number, number];
export type TrophyPlace = {
	// Its foot; its own across, ahead (its front) and up.
	o: V;
	x: V;
	y: V;
	z: V;
};
type Man = { st: PlayerState; sk: Skeleton };
const PALM = 0.62;
const cross = (a: V, b: V): V => [
	a[1] * b[2] - a[2] * b[1],
	a[2] * b[0] - a[0] * b[2],
	a[0] * b[1] - a[1] * b[0],
];
const unit = (a: V): V => {
	const l = Math.hypot(...a) || 1;
	return [a[0] / l, a[1] / l, a[2] / l];
};
const mix = (a: V, b: V, k: number): V => [
	a[0] + (b[0] - a[0]) * k,
	a[1] + (b[1] - a[1]) * k,
	a[2] + (b[2] - a[2]) * k,
];
const ON_STAND: TrophyPlace = {
	o: [STAND.x, STAND.y, STAGE.z + STAND.z],
	x: [1, 0, 0],
	y: [0, 1, 0],
	z: [0, 0, 1],
};
const palm = (st: PlayerState, { end, tip = end }: Skeleton["armR"]): Pt3 =>
	bodyPoint(st, {
		f: end.f + (tip.f - end.f) * PALM,
		s: end.s + (tip.s - end.s) * PALM,
		u: end.u + (tip.u - end.u) * PALM,
	});
const inHands = ({ st, sk }: Man, grip: number): TrophyPlace => {
	const r = palm(st, sk.armR);
	const l = palm(st, sk.armL);
	const mid: V = [(r.x + l.x) / 2, (r.y + l.y) / 2, (r.z + l.z) / 2];
	// (Level across his hands, but as far as they are not - half of that.)
	const across = unit([r.x - l.x, r.y - l.y, (r.z - l.z) * 0.5]);
	const ahead: V = [Math.cos(st.yaw), Math.sin(st.yaw), 0];
	const z = unit(cross(across, ahead));
	const up: V = z[2] < 0 ? [-z[0], -z[1], -z[2]] : z;
	const y = unit(cross(up, across));
	const front: V =
		y[0] * ahead[0] + y[1] * ahead[1] < 0 ? [-y[0], -y[1], -y[2]] : y;
	return {
		o: [mid[0] - up[0] * grip, mid[1] - up[1] * grip, mid[2] - up[2] * grip],
		x: cross(front, up),
		y: front,
		z: up,
	};
};
// (Its front to whoever it was to, the one handing it over; turned round to
// the cameras as the next man turns with it.)
const between = (a: TrophyPlace, b: TrophyPlace, k: number): TrophyPlace => {
	const e = k * k * (3 - 2 * k);
	const z = unit(mix(a.z, b.z, e));
	// (Their fronts face each other: round by way of the cameras.)
	const side: V = [0, 1, 0];
	const y0 = e < 0.5 ? mix(a.y, side, e * 2) : mix(side, b.y, e * 2 - 1);
	const x = unit(cross(y0, z));
	return { o: mix(a.o, b.o, e), x, y: cross(z, x), z };
};
export const trophyPlace = (
	s: TitleStage,
	t: number,
	grip: number,
	man: (pid: number) => Man | undefined,
): TrophyPlace => {
	const has = trophyWith(s, t);
	if (has.by === "stand") {
		return ON_STAND;
	}
	const a = man(has.by);
	const b = "to" in has ? man(has.to) : undefined;
	if (!a) {
		return b ? inHands(b, grip) : ON_STAND;
	}
	const held = inHands(a, grip);
	return b && "to" in has ? between(held, inHands(b, grip), has.k) : held;
};
