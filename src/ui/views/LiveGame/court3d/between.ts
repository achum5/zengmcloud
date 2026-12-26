import { safeLocalStorage } from "../../../util/safeLocalStorage.ts";

// WHAT IS SEEN BETWEEN TWO OF THE KEY PLAYS, in place of the picture gone to
// black (two of them to pick from, 2026-12-26: not for master till Alex has):
// - "arena": a straight cut to the building from a camera stood still, for
//   ARENA_MS, the game going on down on its floor as it was - while the clock
//   and the score run on to the next of them - and a straight cut to that.
// - "fast": all that is left out, run through at up to BETWEEN_FAST times real
//   time, the game's own camera on it, slowing into the next.
export type BetweenKind = "arena" | "fast";

const KEY = "bbgmBetween";
export const betweenKind = (): BetweenKind | undefined => {
	const kind = safeLocalStorage.getItem(KEY);
	return kind === "arena" || kind === "fast" ? kind : undefined;
};

export const ARENA_MS = 1000;
// (The page's lines put up this often meanwhile, not each of them by itself.)
export const ARENA_LINES_MS = 120;
export const BETWEEN_FAST = 50;
// Up to speed in this long and back down in this long (screen ms), each an
// even change in how many times faster a frame is than the last, eased.
const UP_MS = 400;
const DOWN_MS = 650;

// How far (game ms) a change of speed over `ms` of the screen's time gets, and
// how fast it is going at each distance into it.
const rampOf = (ms: number) => {
	const n = 400;
	const far = [0];
	const speed = [1];
	for (let i = 1; i <= n; i++) {
		const u = i / n;
		speed.push(BETWEEN_FAST ** (u * u * (3 - 2 * u)));
		far.push(far[i - 1]! + ((speed[i - 1]! + speed[i]!) / 2) * (ms / n));
	}
	return (d: number): number => {
		let lo = 0;
		let hi = n;
		if (d >= far[n]!) {
			return BETWEEN_FAST;
		}
		while (hi - lo > 1) {
			const mid = (lo + hi) >> 1;
			if (far[mid]! <= d) {
				lo = mid;
			} else {
				hi = mid;
			}
		}
		const u = (d - far[lo]!) / (far[hi]! - far[lo]!);
		return speed[lo]! + (speed[hi]! - speed[lo]!) * u;
	};
};
const up = rampOf(UP_MS);
const down = rampOf(DOWN_MS);
// How many times real time, so far on from the one play and so far from the
// next (game ms).
export const betweenSpeed = (since: number, left: number): number =>
	Math.min(up(Math.max(0, since)), down(Math.max(0, left)));

// Where the clock is `u` (0 to 1) of the way through the look at the building.
export const clockEase = (u: number): number => {
	const v = Math.min(1, Math.max(0, u));
	return v * v * (3 - 2 * v);
};

// On from one to the next, now.
export type Between = {
	kind: BetweenKind;
	from: number;
	to: number;
	// How long of it has been seen (screen ms), and when the page's lines were
	// last moved on.
	at: number;
	lines: number;
	// The moment the clock and the score are at.
	clock: number;
};
