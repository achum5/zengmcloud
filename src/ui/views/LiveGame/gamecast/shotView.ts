// THE SHOT CHART'S VIEW OF THE FLOOR: a half court from up behind half
// court, looking down at the basket. Everything on the chart - lines, shots,
// the basket, a shot's flight - goes through the one camera (project), so it
// all lies where it would.
//
// On the floor in feet: `across` 0-50 as that camera has it (its left to its
// right), `depth` out from the baseline under the basket, `up` off the floor.

import type { ShotSpot } from "./shots.ts";

export const COURT_LENGTH = 94;
export const COURT_WIDTH = 50;
// The rim: feet in from the baseline, and off the floor.
export const RIM = 5.25;
const RIM_UP = 10;

// How far out the floor is drawn (all but 1 in 200 threes are from inside
// it), and where a longer one, a heave, is kept on it.
export const FLOOR_DEPTH = 36;
const DEEPEST_SHOWN = FLOOR_DEPTH - 1;

export type Point = readonly [x: number, y: number];

// The camera: how far down it looks, how far off it is (the further, the
// straighter the sidelines), and the spot on the floor it looks at.
const PITCH = (50 * Math.PI) / 180;
const AWAY = 260;
const LOOKS_AT = 16;
const SIN = Math.sin(PITCH);
const COS = Math.cos(PITCH);

export const project = (across: number, depth: number, up = 0): Point => {
	const out = depth - LOOKS_AT;
	const size = AWAY / (AWAY - out * COS - up * SIN);
	return [(across - COURT_WIDTH / 2) * size, (out * SIN - up * COS) * size];
};

// How much shorter the floor looks going away than going across.
export const FLOOR_SQUASH = SIN;

// The basket, drawn bigger than life (as TV graphics have it) from the foot
// of the baseline: all of it stays clear of the floor, and of its shots.
const BASKET_SIZE = 1.5;
const FOOT = project(COURT_WIDTH / 2, 0);
export const projectBasket = (
	across: number,
	depth: number,
	up: number,
): Point => {
	const [x, y] = project(COURT_WIDTH / 2 + across, depth, up);
	return [
		FOOT[0] + (x - FOOT[0]) * BASKET_SIZE,
		FOOT[1] + (y - FOOT[1]) * BASKET_SIZE,
	];
};
export const BASKET_RIM = projectBasket(0, RIM, RIM_UP);

// What the picture takes in.
const WIDEST = -project(0, FLOOR_DEPTH)[0] + 0.5;
const TOP = projectBasket(0, -4, 6)[1] - 0.7;
const BOTTOM = project(0, FLOOR_DEPTH)[1];
export const VIEW = {
	x: -WIDEST,
	y: TOP,
	w: WIDEST * 2,
	h: BOTTOM - TOP,
};

// Where a shot is on this floor: the visitors shoot at the left basket of
// the court it is kept on, the home team at the right one.
export const onFloor = (
	s: Pick<ShotSpot, "side" | "x" | "y">,
): { across: number; depth: number } => ({
	across: s.side === 0 ? COURT_WIDTH - s.y : s.y,
	depth: s.side === 0 ? s.x : COURT_LENGTH - s.x,
});

export const shotPoint = (s: Pick<ShotSpot, "side" | "x" | "y">): Point => {
	const { across, depth } = onFloor(s);
	return project(across, Math.min(depth, DEEPEST_SHOWN));
};

export const shotFeet = (s: Pick<ShotSpot, "side" | "x" | "y">): number => {
	const { across, depth } = onFloor(s);
	return Math.round(Math.hypot(depth - RIM, across - COURT_WIDTH / 2));
};

// ---- paths

const n = (v: number) => Math.round(v * 100) / 100;
export const pathOf = (points: readonly Point[], closed = false): string =>
	`M${points.map(([x, y]) => `${n(x)},${n(y)}`).join("L")}${closed ? "Z" : ""}`;

// Round a spot on the floor, from one angle to another (0 to the right, 90
// out toward half court).
export const arcOn = (
	across: number,
	depth: number,
	r: number,
	from: number,
	to: number,
	steps = 48,
): Point[] => {
	const out: Point[] = [];
	for (let i = 0; i <= steps; i++) {
		const a = ((from + ((to - from) * i) / steps) * Math.PI) / 180;
		out.push(project(across + r * Math.cos(a), depth + r * Math.sin(a)));
	}
	return out;
};

// A shot's flight: up from where it was let go over an arch and down to the
// rim (the drawn one).
export const flightOf = (
	s: Pick<ShotSpot, "side" | "x" | "y">,
	steps = 32,
): Point[] => {
	const at = onFloor(s);
	const across = at.across;
	const depth = Math.min(at.depth, DEEPEST_SHOWN);
	const far = Math.hypot(depth - RIM, across - COURT_WIDTH / 2);
	const arch = 2 + far * 0.32;
	const end = project(COURT_WIDTH / 2, RIM, RIM_UP);
	const out: Point[] = [];
	for (let i = 0; i <= steps; i++) {
		const t = i / steps;
		const [x, y] = project(
			across + (COURT_WIDTH / 2 - across) * t,
			depth + (RIM - depth) * t,
			RIM_UP * t + 4 * arch * t * (1 - t),
		);
		out.push([
			x + (BASKET_RIM[0] - end[0]) * t,
			y + (BASKET_RIM[1] - end[1]) * t,
		]);
	}
	return out;
};
