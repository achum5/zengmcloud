import { realGauss, uniform } from "../../../common/random.ts";
import { withOdds } from "./shotOdds.ts";
import type { Look } from "./shotChoice.ts";

// WHOSE BOARD IT IS, BY THE MISS (the realistic engine, realistic.ts). A layup
// that rolls off falls among the men who were at the rim for it, the shooter
// first of them; a three comes off long, to whoever is out there; a blocked shot
// goes where the hand sends it, one in four of them out of bounds. What the miss
// was says it here once: whether it goes out, how much likelier his own side is
// to have it than off any other miss, how much his being a rebounder counts, how
// often it is the shooter himself, and how long it is up. Who rebounds well, and
// how well the two fives do it, are the players' ratings' to say (probDrb).
//
// Fit to the NBA's play-by-play of 2023-24, 1,230 games and 114,000 misses, with
// the ten on the floor (tools: /mnt/project-files/threads/sim-engine, step2).
// Seconds: the 2026-27 files', 2023-24 writes its boards down late.

export type MissedFrom = "tip" | "rim" | "post" | "mid" | "three" | "ft";
export type Miss = { from: MissedFrom; blocked: boolean };

type Kind = {
	// Out of bounds before anybody has it, as shares of them: off the other
	// side, so it is kept, and off his own.
	kept: number;
	lost: number;
	// His own side's, next to any other miss (log odds)
	own: number;
	// How much a man's rebounding counts (pickPlayer's power), on either side: the
	// big men's in close, anybody's out where a three comes down.
	ownPower: number;
	otherPower: number;
	// The shooter's own part of his side's, next to a mate who rebounds as well
	his: number;
	// ... and his man's of the other's: out by the shooter of a long one, under the
	// basket with him off a layup
	hisMan: number;
};
const KINDS: Record<MissedFrom | "blocked", Kind> = {
	tip: {
		kept: 0.038,
		lost: 0.03,
		own: 0.47,
		ownPower: 4.1,
		otherPower: 3.3,
		his: 4,
		hisMan: 1.34,
	},
	rim: {
		kept: 0.029,
		lost: 0.029,
		own: 0.4,
		ownPower: 7.3,
		otherPower: 4,
		his: 1.9,
		hisMan: 1.45,
	},
	post: {
		kept: 0.028,
		lost: 0.027,
		own: 0.25,
		ownPower: 6.9,
		otherPower: 4.6,
		his: 1.75,
		hisMan: 1.15,
	},
	mid: {
		kept: 0.025,
		lost: 0.025,
		own: -0.24,
		ownPower: 5.5,
		otherPower: 3.2,
		his: 0.8,
		hisMan: 0.41,
	},
	three: {
		kept: 0.034,
		lost: 0.042,
		own: -0.17,
		ownPower: 3.1,
		otherPower: 2.5,
		his: 0.33,
		hisMan: 0.21,
	},
	ft: {
		kept: 0.024,
		lost: 0.025,
		own: -1.2,
		ownPower: 3.1,
		otherPower: 5.3,
		his: 0.9,
		hisMan: 1,
	},
	blocked: {
		kept: 0.185,
		lost: 0.058,
		own: 0.15,
		ownPower: 3.7,
		otherPower: 1.2,
		his: 3.6,
		hisMan: 1.45,
	},
};
export const kindOf = ({ from, blocked }: Miss) =>
	KINDS[blocked ? "blocked" : from];

// Out of bounds? Kept by the shooter's side then, or lost.
export const goesOut = (miss: Miss): "kept" | "lost" | undefined => {
	const { kept, lost } = kindOf(miss);
	const r = Math.random();
	return r < kept ? "kept" : r < kept + lost ? "lost" : undefined;
};

// With the defense on its way back (shotChoice.ts) the men who ran with him get
// there as soon as theirs, and after an own board they are all still around it.
const EARLY = 0.78;
const LOOSE = 0.5;
const LOOSE_FADES = 10.3; // [seconds]

// How likely his own side is to have it, `prob` being any miss at all.
export const ownBoardOdds = (prob: number, miss: Miss, look: Look) => {
	const around =
		miss.from === "ft"
			? 0
			: EARLY * look.early ** 2 +
				(look.loose === undefined
					? 0
					: LOOSE * Math.max(0, 1 - look.loose / LOOSE_FADES));
	return withOdds(prob, Math.exp(kindOf(miss).own + around));
};

// From the rim - or the hand that blocked it - till somebody has it [seconds]: a
// log curve. (Off a free throw the clock only starts as it is touched.)
const UP = { median: 0.9, spread: 0.42, min: 0.35, max: 2.6 };
const BLOCKED_MEDIAN = 1.15;
const OFF_FREE_THROW = [0.1, 0.7] as const;
// ... or till it is out and the clock stopped: most of them come down first and
// are fought for, or roll there, a long one from farther off. (21 games its
// cameras tracked, 83 of them: half by 1.8, 2.4 off a three, 1.8 blocked.)
const OUT = { median: 1.8, three: 2.4, spread: 0.45, min: 0.6, max: 3.8 };
export const boardSeconds = (
	{ from, blocked }: Miss,
	out?: "kept" | "lost",
) => {
	if (from === "ft" && !out) {
		return uniform(...OFF_FREE_THROW);
	}
	const { spread, min, max } = out ? OUT : UP;
	const median = out
		? from === "three" && !blocked
			? OUT.three
			: OUT.median
		: blocked
			? BLOCKED_MEDIAN
			: UP.median;
	const seconds = median * Math.exp(spread * realGauss(0, 1));
	return Math.min(max, Math.max(min, seconds));
};

// A shot in the air, from his hand to the rim [seconds]
export const FLIGHT: Record<MissedFrom, [number, number]> = {
	tip: [0.2, 0.5],
	rim: [0.2, 0.5],
	post: [0.6, 0.9],
	mid: [0.8, 1.2],
	three: [1.2, 1.5],
	ft: [0, 0], // (The clock is stopped.)
};
