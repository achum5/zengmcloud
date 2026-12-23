import { COURT_H, COURT_W } from "../geometry.ts";

// THE FLOOR'S MICROPHONES: a broadcast hears the floor through ones along
// the baselines, under either basket, and at the scorer's table - not from
// where its camera is. Right by one, everything is there: a ball put down, a
// foot, two men into each other; out in the middle of the floor, much less.
// How near the nearest of them is (0 to 1).
const MIC_NEAR = 26;
const MICS: readonly (readonly [number, number])[] = [
	[-3, COURT_H / 2],
	[COURT_W + 3, COURT_H / 2],
	[COURT_W / 2, COURT_H + 3],
];
export const nearMic = (x: number, y: number): number => {
	let least = Infinity;
	for (const [mx, my] of MICS) {
		least = Math.min(least, Math.hypot(x - mx, y - my));
	}
	return 1 / (1 + (least / MIC_NEAR) ** 2);
};

// How loud a sound down on the floor there comes out for it: as it is at a
// middling distance from one, louder nearer, quieter further.
const MIC_MIDDLING = 0.5;
const MIC_POWER = 0.8;
export const micGain = (x: number, y: number): number =>
	(nearMic(x, y) / MIC_MIDDLING) ** MIC_POWER;
