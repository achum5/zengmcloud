// GOING ACROSS OR BACK, as NBA men do it on film: sliding with a man, giving
// ground facing him. Not a walk to the side at one height and one speed, but a
// push and a hop at a time - and no two of them alike (227 men, two games: 150
// slides at 3 to 8 ft/s, 75 steps back).
import { bellOf, heldAwhile } from "./poise.ts";
import { WEIGHTS } from "./weight.ts";

// NOT SQUARE ON. A man slides with one foot up ahead of the other, on the
// middle .4 ft and often as much as a foot, the same one for a few seconds and
// then not. (Ours had both on the one line, .2 ft off it.) How far ahead of his
// left foot his right one goes, feet (under 0, behind it).
const AHEAD = 0.75;
const AHEAD_MOST = 1.3;
const AHEAD_MS = 2600;
export const footAhead = (pid: number, t: number): number =>
	Math.max(
		-AHEAD_MOST,
		Math.min(AHEAD_MOST, AHEAD * heldAwhile(pid, t, 170, AHEAD_MS, 0.2)),
	);

// NOR EVEN. A long push, then two short ones to catch up: one stride of a
// slide is a quarter of a second longer or shorter than the next, ours half
// that. How long the stride he starts at `t` is, against his usual.
const UNEVEN = 0.16;
const UNEVEN_MOST = 0.3;
const UNEVEN_MS = 350;
export const strideOwn = (pid: number, t: number): number =>
	1 +
	Math.max(
		-UNEVEN_MOST,
		Math.min(
			UNEVEN_MOST,
			UNEVEN * bellOf(pid + 0.37 * Math.floor(t / UNEVEN_MS), 180),
		),
	);

// (Going forward, where across him the step after the one down at `t` lands,
// off its place: see possession/footsteps.ts STRAYS.)
const STRAYS_MS = 10;
export const footStrays = (pid: number, t: number): number =>
	bellOf(pid + 0.37 * Math.round(t / STRAYS_MS), 190);

// AND EACH A PUSH. His weight goes on a slide's steps as on any (see weight.ts),
// and further: down onto the foot he leads with, off it and up through the air
// as the other closes under him - and quickest as he drives off that one,
// slowest as he hangs over the two of them coming together. (A steady glide to
// the side over feet that step is what a man being carried does.) As a curve a
// step round the moment it comes down, WEIGHT_AT, what is over weight.ts's:
// for the foot he leads with, the one closing after it, and either foot giving
// ground straight back - and how much more of each at every 5 ft/s over 5.
// Feet, a man with legs LEG long.
// prettier-ignore
const SLIDE_RISE: readonly (readonly number[])[] = [
	[-0.03, -0.09, -0.027, 0.036, 0.006, -0.001],
	[-0.03, -0.064, 0.01, 0.018, 0, 0.018],
	[-0.005, -0.035, 0.031, 0.002, -0.009, 0.024],
	[0.016, -0.009, 0.028, -0.004, -0.021, 0.013],
	[0.003, 0.008, 0.009, 0.004, -0.023, -0.001],
	[-0.019, 0.013, -0.004, 0.016, -0.005, -0.006],
	[-0.024, 0.016, -0.011, 0.017, 0.016, -0.003],
	[-0.009, 0.023, -0.026, 0.003, 0.022, -0.002],
	[0.015, 0.033, -0.031, -0.017, 0.012, -0.008],
	[0.033, 0.046, -0.01, -0.031, 0.002, -0.015],
	[0.048, 0.059, 0.03, -0.044, -0.002, -0.021],
];
// prettier-ignore
const SLIDE_CHECK: readonly (readonly number[])[] = [
	[0.056, -0.034, 0.018, -0.031, -0.031, -0.099],
	[0.011, -0.028, -0.001, -0.006, -0.021, -0.055],
	[-0.033, -0.01, -0.034, 0.022, -0.004, -0.013],
	[-0.065, 0.021, -0.067, 0.051, 0.009, 0.025],
	[-0.069, 0.048, -0.098, 0.06, 0.016, 0.042],
	[-0.041, 0.064, -0.109, 0.048, 0.019, 0.033],
	[-0.009, 0.05, -0.065, 0.028, 0.018, 0.014],
	[0.021, 0.015, 0.011, 0.001, 0.012, 0.007],
	[0.044, -0.02, 0.079, -0.028, 0.005, 0.009],
	[0.05, -0.045, 0.121, -0.057, -0.006, 0.014],
	[0.036, -0.06, 0.144, -0.087, -0.016, 0.024],
];
const SLIDE_PACE = 5;
const SLIDE_PACES = [2, 10] as const;
// A step's own, onto `out` from `from` (his rise and fall, then his check and
// go, as weighStep has them): at that pace, the way he goes `ahead` of the way
// he faces and `side` out to that foot's own side of him (a unit between them).
export const slideStep = (
	out: Float32Array,
	from: number,
	pace: number,
	ahead: number,
	side: number,
): void => {
	const w = Math.max(0, Math.min(1, (pace - 1) / 2));
	const leads = side > 0 ? w * side * side : 0;
	const closes = side < 0 ? w * side * side : 0;
	const backs = ahead < 0 ? w * ahead * ahead : 0;
	if (leads + closes + backs <= 0) {
		return;
	}
	const v =
		(Math.max(SLIDE_PACES[0], Math.min(SLIDE_PACES[1], pace)) - SLIDE_PACE) /
		SLIDE_PACE;
	for (const [k, curves] of [SLIDE_RISE, SLIDE_CHECK].entries()) {
		for (let i = 0; i < WEIGHTS; i++) {
			const r = curves[i]!;
			const at = from + k * WEIGHTS + i;
			out[at] =
				out[at]! +
				leads * (r[0]! + v * r[1]!) +
				closes * (r[2]! + v * r[3]!) +
				backs * (r[4]! + v * r[5]!);
		}
	}
};
