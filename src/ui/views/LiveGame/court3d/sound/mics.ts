import type { CourtTimeline } from "../director.ts";
import { COURT_H, COURT_W } from "../geometry.ts";
import { stopAt } from "./stops.ts";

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

// THE HAND ON THEM. Whoever mixes a broadcast has the floor's microphones up
// while the ball is in play, and pulls them down once a whistle stops it: so
// play sits right up against you, close and steady, and in between it falls
// away to the building. (Off two networks' own broadcasts, March and June
// 2026, the arena's sound by itself in the channels the announcers aren't in:
// a second on from a whistle the floor starts down, and three later is 14 dB
// under where it was, the crowd - they hear it too - some 3;
// the crowd's own microphones never move. Up again as the ball comes in.)
// How far up they are (0 to 1), as play has them.
const DOWN_AFTER = 1000;
const DOWN_MS = 3000;
const UP_MS = 2500;
const smooth = (u: number) => {
	const v = Math.min(1, Math.max(0, u));
	return v * v * (3 - 2 * v);
};
export const micsAt = (tl: CourtTimeline, t: number): number => {
	const s = stopAt(tl, t);
	if (!s || t >= s[1]) {
		return 1;
	}
	return Math.max(
		1 - smooth((t - s[0] - DOWN_AFTER) / DOWN_MS),
		smooth((t - s[1] + UP_MS) / UP_MS),
	);
};
// AT THE LINE the ones under his basket are up for him: each bounce of his,
// the net - with the rest of the floor still down. (From when he has it till
// it has dropped, over so long either side.)
const LINE_EASE = 500;
const LINE_AFTER = 1800;
export const lineMicsAt = (
	lines: readonly { a: number; b: number }[],
	t: number,
): number => {
	let up = 0;
	for (const { a, b } of lines) {
		if (a - LINE_EASE > t) {
			break;
		}
		up = Math.max(
			up,
			Math.min(
				smooth((t - a) / LINE_EASE + 1),
				smooth((b + LINE_AFTER + LINE_EASE - t) / LINE_EASE),
			),
		);
	}
	return up;
};
// What is left of the floor with them down, and of all else (dB).
const FLOOR_DOWN = -14;
const HALL_DOWN = -3;
export const floorGain = (up: number): number =>
	10 ** ((FLOOR_DOWN * (1 - up)) / 20);
export const hallGain = (up: number): number =>
	10 ** ((HALL_DOWN * (1 - up)) / 20);
