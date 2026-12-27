import type { Lamps } from "../court3d/lamps.ts";

// The banks of lights over both sidelines: every man lit from high on the
// camera's side, and from behind by the ones across the field - along his
// helmet and his shoulders - with the green of the grass coming up at him.
export const LIGHTS: Lamps = {
	lamps: [
		{ way: [-0.42, 0.62, 0.72], color: [0.75, 0.76, 0.78] },
		{ way: [0.5, -0.66, 0.6], color: [0.5, 0.53, 0.58] },
	],
	roof: [0.29, 0.31, 0.35],
	floor: [0.14, 0.18, 0.1],
	front: [0.14, 0.14, 0.15],
};
// ... and so his shadows: away from each, longer the lower it is.
export const CASTS = {
	ways: [
		[0.46, -0.62],
		[-0.5, 0.52],
	],
	alpha: 0.52,
} as const;
