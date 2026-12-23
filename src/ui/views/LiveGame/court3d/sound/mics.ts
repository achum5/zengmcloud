import type { CourtTimeline } from "../director.ts";
import { COURT_H, COURT_W } from "../geometry.ts";
import { floorSpotOf } from "../evaluate.ts";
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

// THE TEN OF THEM, AS THEY HEAR IT: shoes, voices, breath - loud with everybody
// round one basket, and gone for a moment with the ball walked up and nobody
// within forty feet of a microphone. (A broadcast's quiet moments in play are
// just those: a second or less, 4 to 7 dB down, the ball out by the middle.)
// How loud against the usual (a gain), read off where they all are every so
// often (ms); each microphone's own pick up of what is right by it makes the
// swing so much wider than the distance alone.
const LIFE_EVERY = 200;
const LIFE_USUAL = -4.9;
const LIFE_SWING = 2.4;
const LIFE_MOST = 5;
// (Only the last few kept.)
const LIFE_KEPT = 32;
const lives = new WeakMap<CourtTimeline, Map<number, number>>();
const lifeDb = (tl: CourtTimeline, k: number): number => {
	let kept = lives.get(tl);
	if (!kept) {
		kept = new Map();
		lives.set(tl, kept);
	}
	let v = kept.get(k);
	if (v === undefined) {
		let sum = 0;
		let n = 0;
		for (const tr of tl.tracks.values()) {
			const p = floorSpotOf(tr, k * LIFE_EVERY);
			if (p) {
				sum += nearMic(p.x, p.y) ** 2;
				n++;
			}
		}
		const db = n > 0 ? 10 * Math.log10(sum / n) : LIFE_USUAL;
		v = Math.max(
			-LIFE_MOST,
			Math.min(LIFE_MOST, LIFE_SWING * (db - LIFE_USUAL)),
		);
		if (kept.size >= LIFE_KEPT) {
			kept.clear();
		}
		kept.set(k, v);
	}
	return v;
};
export const lifeAt = (tl: CourtTimeline, t: number): number => {
	const u = Math.max(0, t) / LIFE_EVERY;
	const k = Math.floor(u);
	const a = lifeDb(tl, k);
	return 10 ** ((a + (lifeDb(tl, k + 1) - a) * (u - k)) / 20);
};

// THE HAND ON THEM. Whoever mixes a broadcast has the floor's microphones up
// while the ball is in play, and pulls them down once a whistle stops it: so
// play sits right up against you, close and steady, and in between it falls
// away to the building. (Off 13 broadcasts, two networks and 11 cities, March
// to November 2026, the arena's sound by itself in the channels the announcers
// aren't in: a second on from a whistle the floor starts down. How far is up to
// who is mixing it - some leave it near where it was, some take 10 dB and more
// off it, most a few; the crowd's own microphones never move, and the crowd
// in them, they hear it too, comes up. Up again as the ball comes in.)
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
const FLOOR_DOWN = -8;
const HALL_DOWN = 0;
export const floorGain = (up: number): number =>
	10 ** ((FLOOR_DOWN * (1 - up)) / 20);
export const hallGain = (up: number): number =>
	10 ** ((HALL_DOWN * (1 - up)) / 20);
