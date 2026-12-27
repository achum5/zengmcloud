import { bowlMatrix } from "../court3d/bowlData.ts";
import type { PicSource } from "../court3d/canvases.ts";
import type { Lamps } from "../court3d/lamps.ts";
import type { Venue } from "../court3d/scene.ts";
import type { FieldStyle } from "./fieldPaint.ts";
import type { GridironBall } from "./gridiron.ts";
import { type GridironBowl, makeBowl } from "./gridironBowl.ts";
import { type GridironGear, makeGear } from "./gridironGear.ts";
import { makeTurf, type Turf } from "./gridironTurf.ts";

// WHERE FOOTBALL IS PLAYED, as the court's engine takes a place that isn't its
// arena (see court3d/scene.ts Venue): the field and the stadium drawn first,
// on the graphics card, how near each of it is kept; then the men on it, lit
// by its lights, their shadows lying on the grass.

// The banks of lights over both sidelines: every man lit from high on the
// camera's side, and from behind by the ones across the field - along his
// helmet and his shoulders - with the green of the grass coming up at him.
const LIGHTS: Lamps = {
	lamps: [
		{ way: [-0.42, 0.62, 0.72], color: [0.75, 0.76, 0.78] },
		{ way: [0.5, -0.66, 0.6], color: [0.5, 0.53, 0.58] },
	],
	roof: [0.29, 0.31, 0.35],
	floor: [0.14, 0.18, 0.1],
	front: [0.14, 0.14, 0.15],
};
// ... and so his shadows: away from each, longer the lower it is.
const CASTS = {
	ways: [
		[0.46, -0.62],
		[-0.5, 0.52],
	],
	alpha: 0.52,
} as const;

export type GridironPlace = {
	style: FieldStyle;
	seed: string;
	home: { name: string; colors: readonly [string, string, string] };
	away: { colors: readonly [string, string, string] };
	logo?: PicSource;
};

export const gridironVenue = (
	place: GridironPlace,
	// (The ball this frame: in a man's hands, or on its own.)
	ballNow: () => GridironBall | undefined,
): Venue => {
	const made = new WeakMap<
		WebGL2RenderingContext,
		{ turf: Turf; bowl: GridironBowl; gear: GridironGear }
	>();
	return {
		floor: () => {},
		items: () => [],
		room: (gl, cam, W, H, _floor, t) => {
			let m = made.get(gl);
			if (!m) {
				m = {
					turf: makeTurf(gl, place.style, place.seed, place.logo),
					bowl: makeBowl(gl, place.home, place.away),
					gear: makeGear(gl, [place.away.colors[0], place.home.colors[0]]),
				};
				made.set(gl, m);
			}
			gl.viewport(0, 0, W, H);
			gl.clearColor(0.02, 0.03, 0.05, 1);
			gl.depthMask(true);
			gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
			const view = bowlMatrix(cam);
			const ball = ballNow();
			return (
				m.bowl.behind(cam) &&
				m.turf.draw(gl, cam, view, ball?.at) &&
				m.gear.draw(cam, view) &&
				m.bowl.draw(cam, view, H, t, ball)
			);
		},
		casts: CASTS,
		lamps: LIGHTS,
		tint: [1, 1, 1],
	};
};
