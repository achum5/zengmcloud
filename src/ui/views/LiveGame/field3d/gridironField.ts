import { bowlMatrix } from "../court3d/bowlData.ts";
import type { PicSource } from "../court3d/canvases.ts";
import type { Venue } from "../court3d/scene.ts";
import type { FieldStyle } from "./fieldPaint.ts";
import type { GridironBall } from "./gridiron.ts";
import { type GridironBowl, makeBowl } from "./gridironBowl.ts";
import { type GridironGear, makeGear } from "./gridironGear.ts";
import { CASTS, LIGHTS } from "./gridironLights.ts";
import type { Sticks } from "./gridironSticks.ts";
import type { Things } from "./gridironThings.ts";
import { makeTurf, type Turf } from "./gridironTurf.ts";

// WHERE FOOTBALL IS PLAYED, as the court's engine takes a place that isn't its
// arena (see court3d/scene.ts Venue): the field and the stadium drawn first,
// on the graphics card, how near each of it is kept; then the men on it, lit
// by its lights, their shadows lying on the grass.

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
	// (The chain crew's poles, where they are.)
	sticksNow?: () => Sticks | undefined,
	// (The flags and what the men have in their hands: see gridironThings.ts.)
	thingsNow?: () => Things | undefined,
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
				m.gear.draw(cam, view, sticksNow?.(), thingsNow?.()) &&
				m.bowl.draw(cam, view, H, t, ball)
			);
		},
		casts: CASTS,
		lamps: LIGHTS,
		tint: [1, 1, 1],
	};
};
