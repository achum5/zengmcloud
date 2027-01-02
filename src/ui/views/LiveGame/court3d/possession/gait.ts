import { packageOf } from "./packages.ts";
import type { Signature } from "./signature.ts";

// HOW QUICKLY HIS STEPS GO ROUND, at each pace: what makes a man's running
// look like his - neither the patter of a man whose steps are too short
// for how fast he goes, nor the slow loping of one whose are too long.
//
// Running, as NBA men do on the floor: 626 whole strides timed foot down to
// the same foot down, their paces off the floor's own lines (227 men, two
// games at 720p60): 2.6 steps a second at 7 to 11 ft/s, 2.7 at 12 to 14, 2.9
// at 16 to 18. (An older read, off how far the thigh swings in a picture, had
// 2.85 to 3.5: ours stepped a tenth quicker than men do, each step shorter.)
// Toward flat out, as runners on a track do (Dorn, Schache &
// Pandy 2012, J Exp Biol 215, table 2, legs 0.93 m long: 2.62 a second at
// 11.5 ft/s, 2.94 at 17, 3.50 at 22.8, 4.36 at 29.5). Each step longer as
// he goes faster, and quicker too. Walking with the ball in play, the same
// NBA men: short quick steps however slow, 2 a second at 2 to 3 ft/s, 2.3 at
// 6.5. Strolling, the ball dead (from the usual measures of men walking): 1.25
// at 1.6 ft/s, 1.9 at 4.6, 2.2 at 6.6.
// A bigger man's go round more slowly at the same pace, each step longer:
// men of different sizes move alike at the same pace for their legs (as
// v / sqrt(leg) - their Froude number), and then their steps go round as
// sqrt(leg) slower. His legs are his height's share of a real man's (a
// leg as long as the runners' on a man 5 ft 9 in tall).
const REF_INCHES = 69.3;
// (A real man's hip joint, him in his shoes, is this share of how tall he is
// out of them off the floor: 43.2 inches on a man of 6'6".)
export const LEG_SHARE = 0.554;
const RUN: readonly [number, number][] = [
	[0, 2.3],
	[4.5, 2.35],
	[7.5, 2.52],
	[10.5, 2.62],
	[13.5, 2.8],
	[17, 2.97],
	[22.83, 3.5],
	[29.49, 4.36],
];
const WALK: readonly [number, number][] = [
	[0, 1.7],
	[2.1, 1.95],
	[3.1, 2.03],
	[4.3, 2.12],
	[5.4, 2.18],
	[6.5, 2.26],
	[7.5, 2.35],
];
const STROLL: readonly [number, number][] = [
	[0, 1.1],
	[1.64, 1.25],
	[2.62, 1.55],
	[3.61, 1.75],
	[4.59, 1.9],
	[5.58, 2.05],
	[6.56, 2.2],
];
// Backpedaling, as NBA men on film do (126 whole strides): slow long steps
// back at first, quicker than going forward from about 5 feet a second.
const BACKPEDAL: readonly [number, number][] = [
	[1, 1.6],
	[2, 1.9],
	[3, 2.1],
	[4, 2.4],
	[5, 2.7],
	[7, 3],
	[10, 3.25],
	[16, 3.8],
];

// (Read by place, not taken apart by a list's own steps: asked a hundred
// thousand times over of a part of a game as it is staged, that was one part
// in twenty-five of all his steps took.)
const along = (keys: readonly [number, number][], v: number): number => {
	const first = keys[0]!;
	if (v <= first[0]) {
		return first[1];
	}
	const n = keys.length;
	for (let i = 1; i < n; i++) {
		const b = keys[i]!;
		if (v <= b[0]) {
			const a = keys[i - 1]!;
			return a[1] + ((b[1] - a[1]) * (v - a[0])) / (b[0] - a[0]);
		}
	}
	const a = keys[n - 2]!;
	const b = keys[n - 1]!;
	return b[1] + ((b[1] - a[1]) * (v - b[0])) / (b[0] - a[0]);
};

export type StepKind = "walk" | "stroll" | "run" | "backpedal" | "stance";
// (Which of them he keeps the beat of, stepping so - see footsteps.ts: across,
// a runner's.)
export const stepKindOf = (
	mode: "walk" | "stroll" | "run" | "back" | "slide",
): StepKind =>
	mode === "back" ? "backpedal" : mode === "slide" ? "run" : mode;

// What the picture needs of a man's own way of getting about: his
// signature, and how tall he is (inches) - carried on the timeline the new
// possession sim stages (see CourtTimeline.gaits).
// (Missing in a game staged and saved before it was known: see heavy.ts.)
export type OwnGait = { sig: Signature; inches: number; pounds?: number };

// How tall his ratings say he is (inches): the league's own height rating,
// 66 inches at 0 to 93 at 100.
export const inchesOf = (hgt: number | undefined): number =>
	66 + 0.27 * (hgt ?? 45);

// His steps a second going v (feet a second), stepping that way: an
// ordinary man of his height's, quickened or slowed his own way (his
// package's - see packages.ts).
export const stepsPerSecond = (
	how: StepKind,
	v: number,
	inches: number,
	sig?: Signature,
): number => {
	const k = Math.sqrt(REF_INCHES / inches);
	const own =
		packageOf(sig?.[how === "stroll" ? "walk" : how] ?? "")?.timing.cadence ??
		1;
	const base =
		how === "walk"
			? along(WALK, v * k)
			: how === "stroll"
				? along(STROLL, v * k)
				: along(how === "backpedal" ? BACKPEDAL : RUN, v * k);
	return base * k * own;
};
