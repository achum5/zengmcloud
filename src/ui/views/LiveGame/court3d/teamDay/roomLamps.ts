import type { Lamp, Lamps } from "../lamps.ts";
import type { SceneId } from "./scenes.ts";

// THE LAMPS OF EACH ROOM, for the men in it (see lamps.ts): where the room's
// own hang (feet, the room's - as its script in tools/team-day has them, and
// its light is baked from), so a man by a window is lit from the window and
// one under the soffit from over him - the walls round him and he in the
// same light.

type At = readonly [number, number, number];
type Rgb = readonly [number, number, number];
const x = (c: Rgb, k: number): Rgb => [c[0] * k, c[1] * k, c[2] * k];

const DAY: Rgb = [0.93, 0.97, 1.04];
const OFFICE: Rgb = [1, 0.97, 0.92];
const COOL: Rgb = [0.96, 0.98, 1];
const WARM: Rgb = [1, 0.92, 0.8];
const BULB: Rgb = [1, 0.84, 0.66];

// Panels in a ceiling `z` up, at each of these.
const panels = (
	xs: readonly number[],
	ys: readonly number[],
	z: number,
	color: Rgb,
	reach: number,
	size = 1.5,
): Lamp[] =>
	xs.flatMap((px) =>
		ys.map((py): Lamp => ({ at: [px, py, z], color, reach, size })),
	);
// A line of lamps, or of windows.
const line = (at: At, to: At, color: Rgb, reach: number, size = 1): Lamp => ({
	at,
	to,
	color,
	reach,
	size,
});

// A STAGE SET UP FOR THE CAMERAS (a press conference's): the big soft box on
// one side of it the key, the other turned down to fill, the cans on the
// track in front of him over his face, and one behind him on his hair and
// shoulders - `side` and `gy` where the boxes stand, `at` where he sits.
const stage = (side: number, gy: number, at: At, top: number): Lamp[] => [
	{ at: [-side, gy, 8], color: [0.96, 0.93, 0.89], reach: side, size: 1.6 },
	{ at: [side, gy, 8], color: [0.05, 0.05, 0.05], reach: side, size: 1.6 },
	{
		at: [-2, at[1] + 4.6, top],
		color: x(WARM, 0.2),
		reach: 7.5,
		size: 1,
		aim: { to: at, within: [9, 14] },
	},
	{
		at: [3.4, at[1] - 4.2, top],
		color: [1.05, 1.08, 1.14],
		reach: 7.5,
		size: 0.4,
		aim: { to: at, within: [9, 14] },
	},
];

export const PRESS_LAMPS: Lamps = {
	lamps: [
		...stage(11.4, -5.4, [0, -10.4, 5], 10.6),
		...panels([-9, 0, 9], [0, 8], 10.9, x(OFFICE, 0.13), 6),
	],
	front: [0.075, 0.075, 0.08],
	roof: [0.08, 0.08, 0.085],
	floor: [0.045, 0.045, 0.045],
};

const ROOMS: Partial<Record<SceneId, Lamps>> = {
	podium: {
		lamps: [
			...stage(8.6, -5.4, [0, -9.6, 5], 10.2),
			...panels([-8, 0, 8], [0, 8], 10.4, x(OFFICE, 0.13), 6),
		],
		front: [0.075, 0.075, 0.08],
		roof: [0.08, 0.08, 0.085],
		floor: [0.045, 0.045, 0.045],
	},
	// The day in at the windows, the cabin's wash under the bins, its cove.
	plane: {
		lamps: [
			line([2, 5.5, 4.4], [50, 5.5, 4.4], x(DAY, 0.62), 3.2, 1),
			line([2, -5.5, 4.4], [50, -5.5, 4.4], x(DAY, 0.62), 3.2, 1),
			line([1, 0, 7.4], [51, 0, 7.4], x(OFFICE, 0.3), 3, 2),
		],
		front: [0.16, 0.16, 0.16],
		roof: [0.17, 0.17, 0.16],
		floor: [0.05, 0.05, 0.06],
	},
	// The day through the big side windows, next to nothing from the roof.
	bus: {
		lamps: [
			line([4, 3.8, 4], [38, 3.8, 4], x(DAY, 0.72), 2.6, 1.4),
			line([4, -3.8, 4], [38, -3.8, 4], x(DAY, 0.72), 2.6, 1.4),
			line([5, 0, 6.2], [38, 0, 6.2], [0.1, 0.13, 0.2], 3, 1.5),
		],
		front: [0.17, 0.18, 0.19],
		roof: [0.12, 0.13, 0.15],
		floor: [0.04, 0.04, 0.05],
	},
	hotel: {
		lamps: [
			...panels([10, 22, 34, 46], [-5.75, 5.75], 13.7, x(BULB, 0.34), 11, 1.6),
			line([8, -21, 8.9], [48, -21, 8.9], x(BULB, 0.3), 5, 0.5),
			line([8, 21, 8.9], [46, 21, 8.9], x(BULB, 0.3), 5, 0.5),
		],
		front: [0.2, 0.18, 0.15],
		roof: [0.13, 0.115, 0.095],
		floor: [0.05, 0.045, 0.035],
	},
	// The lines of light across the middle, the downlights in the soffit
	// over the stalls.
	locker: {
		lamps: [
			...panels([-8, 0, 8], [0], 10.1, x(WARM, 0.36), 8, 4),
			line([-15, 9.4, 9], [15, 9.4, 9], x(WARM, 0.78), 5, 0.4),
			line([-15, -9.4, 9], [15, -9.4, 9], x(WARM, 0.78), 5, 0.4),
			line([15.4, -8, 9], [15.4, 8, 9], x(WARM, 0.78), 5, 0.4),
		],
		front: [0.14, 0.133, 0.12],
		roof: [0.08, 0.076, 0.068],
		floor: [0.04, 0.04, 0.035],
	},
	visitors: {
		lamps: panels([-10, -4, 4, 10], [-5, 1, 7], 10.4, x(COOL, 0.4), 6),
		front: [0.17, 0.174, 0.18],
		roof: [0.13, 0.135, 0.14],
		floor: [0.055, 0.055, 0.06],
	},
	oldLocker: {
		lamps: panels([-8, 0, 8], [-4.5, 4.5], 7.6, x(BULB, 0.6), 5, 0.5),
		front: [0.2, 0.18, 0.15],
		roof: [0.14, 0.125, 0.1],
		floor: [0.07, 0.06, 0.045],
	},
	// Rows of lamps high over it all, the day at its sides.
	gym: {
		lamps: [
			{ way: [0, 0, 1], color: [0.84, 0.83, 0.81] },
			line([-10, -11, 22], [104, -11, 22], x(DAY, 0.34), 24, 5),
			line([-10, 75, 22], [104, 75, 22], x(DAY, 0.34), 24, 5),
		],
		front: [0.3, 0.3, 0.3],
		roof: [0.17, 0.17, 0.18],
		floor: [0.1, 0.085, 0.065],
	},
	roadGym: {
		lamps: [
			{ way: [0, 0, 1], color: [0.84, 0.82, 0.78] },
			{ way: [-1, 0.5, 1.4], color: [0.2, 0.19, 0.18] },
		],
		front: [0.29, 0.285, 0.275],
		roof: [0.16, 0.155, 0.145],
		floor: [0.095, 0.08, 0.06],
	},
	training: {
		lamps: [
			...panels([-15, -7, 1, 9, 17], [-8, 0, 8], 9.4, x(COOL, 0.38), 6),
			line([-13, -14, 5.5], [13, -14, 5.5], x(DAY, 0.18), 6, 3),
		],
		front: [0.17, 0.174, 0.18],
		roof: [0.13, 0.135, 0.14],
		floor: [0.055, 0.055, 0.06],
	},
	// The shaded windows down one side of the table, the panels over it.
	warRoom: {
		lamps: [
			...panels([-12, -6, 0, 6, 12], [-6, 0, 6], 9.4, x(OFFICE, 0.26), 5, 1),
			line([-14, 10.8, 5.2], [14, 10.8, 5.2], x(DAY, 0.62), 6, 3),
		],
		front: [0.2, 0.2, 0.2],
		roof: [0.12, 0.12, 0.12],
		floor: [0.055, 0.052, 0.045],
	},
};
// (After dark: no day in at the windows, the room's own lamps alone.)
const NIGHTS: Partial<Record<SceneId, Lamps>> = {
	plane: {
		lamps: [
			line([2, 5.3, 5.1], [50, 5.3, 5.1], x(OFFICE, 0.42), 3, 0.5),
			line([2, -5.3, 5.1], [50, -5.3, 5.1], x(OFFICE, 0.42), 3, 0.5),
			line([1, 0, 7.4], [51, 0, 7.4], x(OFFICE, 0.42), 3, 2),
		],
		front: [0.17, 0.165, 0.155],
		roof: [0.17, 0.165, 0.15],
		floor: [0.05, 0.05, 0.05],
	},
	warRoom: {
		lamps: panels([-12, -6, 0, 6, 12], [-6, 0, 6], 9.4, x(OFFICE, 0.32), 5, 1),
		front: [0.19, 0.18, 0.165],
		roof: [0.11, 0.105, 0.095],
		floor: [0.06, 0.055, 0.045],
	},
};

export const lampsIn = (scene: SceneId, night: boolean): Lamps | undefined =>
	(night ? NIGHTS[scene] : undefined) ?? ROOMS[scene];
