import { hash01 } from "../stepper.ts";

// THE ALLEY-OOP: a finish at the rim off a mate's pass, the pass a lob that
// meets him up in the air instead of in his hands on his way in (see
// spliceFloor in ../floor/inGame.ts). Nothing scripted: the engine plays the
// half court to the game's word (who finishes, off whose pass, when), and
// its last pass to the man going up is then thrown as a lob as often as NBA
// ones are in his place.
//
// NBA, 81 SportVU games with their play-by-play, 2015-16: 2.28 alley-oops a
// game, 1.53 of them dunks (1.30 made), 0.69 within 8 s of the ball changing
// hands. A CHANCE for one is a dunk off a mate's pass that he had no more
// than a second before he let it go - or never had, the lob - without a
// dribble: 345 of them, 97 lobs. Each is looked at when a lob to meet him up
// there would go up (its catch less its time in the air, whichever pass was
// thrown), by three things:
//   his way from the rim   under 5 ft 14%, 5-18 ft 33%, farther 4%
//   the passer's           under 9 ft 12%, 9-18 ft 48%, 18-28 ft 29%,
//                          farther 11%
//   his pace               the faster he comes in, the oftener
// put together by logistic regression (its log-likelihood held out a ninth
// of the games at a time: -190.7, against -204.1 for the two cells there
// were before and -206.2 for the same odds everywhere). On the break the
// odds are the same as in the half court (28% and 30%).
//
// (Not a layup: ours is taken up in front of him, the ball no higher than
// 8.5 ft on its way up to the glass, where the NBA's 0.75 a game were caught
// up over his head, 9.5 to 11.4 ft.)
const CHANCE = {
	// (Its fit had 0.14 more: 77% of the NBA's lobs were found in the tracking,
	// and 67% of the other dunks off a pass.)
	base: -0.39,
	his: [10, 5, -0.14, -0.13],
	passer: [16, 8, 0.19, -0.38],
	pace: [12, 5, 0.61],
	// (No faster than any man came in, ft/s.)
	fastest: 25,
} as const;
// Caught this long before he lets it go at the most (ms).
export const LOB_CHANCE_MS = 1000;
// His pace is over the last this long (ms).
export const LOB_PACE_MS = 300;

// In the air (ms) for a lob that long (ft, the passer's hands to where the
// man catches it): NBA, 37 alley-oops, 0.31 s and 0.0206 s a foot (r 0.86);
// p10 0.46 s, p90 0.84 s.
const LOB_AIR_MS = 310;
const LOB_AIR_FT = 20.6;
const LOB_AIR_LEAST = 450;
const LOB_AIR_MOST = 1000;
// Caught up in his jump, this far (0 to 1) from leaving the floor to the
// top: just short of it, as the director's dunk lob has it (DUNK_CATCH,
// 0.376 of the act: off the floor at 0.16, at the top at 0.4). NBA, 24
// alley-oop dunks: caught 10.1 to 12.5 ft up, half of them under 10.9;
// ours 10.7 to 10.9.
const LOB_CATCH = 0.9;
// The passer has had it this long at the least before he throws it (ms):
// up over his head with it (LOB_WIND), not flicked on off the catch.
export const LOB_HELD = 400;
// His arms up and through it (ms either side of the ball leaving them), as
// the director throws one (RELEASE_MS + OVERHEAD_WIND, and on through).
export const LOB_WIND = 260;
export const LOB_FOLLOW = 180;

// How often it is thrown as a lob (0 to 1): `his` and `passer` how far each is
// from the rim as it would go up (ft), `pace` how fast he comes in (ft/s).
export const lobOdds = (his: number, passer: number, pace: number): number => {
	const h = (his - CHANCE.his[0]) / CHANCE.his[1];
	const p = (passer - CHANCE.passer[0]) / CHANCE.passer[1];
	const v = (Math.min(pace, CHANCE.fastest) - CHANCE.pace[0]) / CHANCE.pace[1];
	const x =
		CHANCE.base +
		h * (CHANCE.his[2] + h * CHANCE.his[3]) +
		p * (CHANCE.passer[2] + p * CHANCE.passer[3]) +
		v * CHANCE.pace[2];
	return 1 / (1 + Math.exp(-x));
};
// This one's draw (0 to 1), a lob where it is under those odds: the same
// play, the same draw.
export const lobDraw = (shooter: number, passer: number, release: number) =>
	hash01(shooter * 67 + passer, Math.round(release));

// When the lob meets him, up in his dunk (its heights keyed - see Act).
export const lobCatchOf = (act: {
	t0: number;
	t1: number;
	zKeys?: [number, number][];
}): number | undefined => {
	const k = act.zKeys;
	if (!k || k.length < 2) {
		return undefined;
	}
	let top = 0;
	for (let i = 1; i < k.length; i++) {
		if (k[i]![1] > k[top]![1]) {
			top = i;
		}
	}
	let off = 0;
	for (let i = 0; i < top; i++) {
		if (k[i]![1] <= 0) {
			off = i;
		}
	}
	const u0 = k[off]![0];
	const u = u0 + LOB_CATCH * (k[top]![0] - u0);
	return top > off ? act.t0 + u * (act.t1 - act.t0) : undefined;
};

// How long a lob that long (ft) is in the air (ms).
export const lobAir = (len: number): number =>
	Math.min(
		LOB_AIR_MOST,
		Math.max(LOB_AIR_LEAST, LOB_AIR_MS + LOB_AIR_FT * len),
	);
