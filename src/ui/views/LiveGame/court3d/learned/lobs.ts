import { GRAVITY } from "../bounce.ts";
import { type AnimName, bodyOf, standingReach } from "../poses.ts";
import { hash01 } from "../hash01.ts";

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
// (A layup off one: see LAID below.)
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
// Caught on his way up, and down through the rim this much later (ms). NBA, 24
// alley-oop dunks: caught 10.1 to 12.5 ft up, half of them under 10.9; and off
// film (nine of them, a frame at a time): in his hands 0.05 to 0.2 s after he
// leaves the floor, never waited for at the top of his jump, drawn back or
// down by his ear and thrown down 0.15 to 0.35 s after that. Any sooner than
// this and ours - their arms short for it - would have it well under 10 ft: a
// man on his way up is as far under the top of his jump so long before it,
// whoever he is and however high he goes.
const LOB_CARRY: [number, number] = [150, 235];
// (Nor any sooner than this far, 0 to 1, from leaving the floor to the top: 0.4
// had the lowest of them in his hands 9.23 ft up.)
const LOB_CATCH_LEAST = 0.5;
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
// WITH BOTH HANDS: caught up there in the two of them and thrown down with
// them, as often as not, where he goes up with the one otherwise.
const LOB_BOTH = 0.5;
export const lobBoth = (shooter: number, release: number): boolean =>
	hash01(shooter * 71 + 13, Math.round(release)) < LOB_BOTH;
// (What he goes up for one with: nothing he would be swinging the ball round
// for, or turning round himself, as it got to him.)
export const lobDunk = (anim: AnimName): AnimName =>
	anim === "windmill" ? "tomahawk" : anim === "dunk360" ? "dunk" : anim;
// This one's draw (0 to 1), a lob where it is under those odds: the same
// play, the same draw.
export const lobDraw = (shooter: number, passer: number, release: number) =>
	hash01(shooter * 67 + passer, Math.round(release));

// LAID IN OFF ONE. The other 0.75 a game: caught up there and laid straight
// in. A chance is the same as a dunk's - a layup off a mate's pass he had no
// more than a second, without a dribble: 9.7 a game (789 of them, 42 lobs
// found) - and one in nineteen is a lob, one in seventeen where the passer
// has had it long enough to throw one (LOB_HELD), wherever the two of them
// are and however fast he comes in (none of the three told the odds of a game held
// out any better than the same for all: log-likelihood -165.7, against -167
// to -187 with them). As many again as the tracking lost - 69% of the lobs
// found, 70% of the rest - leave it there.
//
// NBA, 40 of them in the tracking: the ball meets him 10.0 ft up (the middle
// half 9.6 to 10.6), 2.9 ft from the rim, and leaves his hands 0.2 s later
// (0.1 to 0.4), 9.9 ft up - up over the rim 0.9 ft higher and on it 0.3 s on.
const LAID_ODDS = 0.06;
// In his hands this long (ms), as often each.
const LAID_HOLDS = [100, 150, 200, 250, 320] as const;
// His jump: as high (ft) as has a typical man's fingers this high, the ball as high
// up as theirs (caught 9.6 ft up, let go 10.2), off
// the floor and down again as far through the act as a layup is, let go just
// past the top of it.
const LAID_FINGERS = 11.4;
const LAID_PEAK = LAID_FINGERS - standingReach(bodyOf());
const LAID_OFF = 0.24;
const LAID_DOWN = 0.93;
const LAID_GO = 0.65;
const LAID_MS =
	(2 * Math.sqrt((2 * LAID_PEAK) / GRAVITY) * 1000) / (LAID_DOWN - LAID_OFF);
export type Laid = {
	t0: number;
	t1: number;
	jump: [number, number, number];
	reach: true;
	lobbed: number;
};
// THE SHOT'S OWN WAY TO THE RIM IS KEPT. It was worked out going up out of
// his hands far lower, as he takes a layup up himself: up there already, he
// lets it go where it comes by them - this high (ft: the ball in his hand at
// the top) - a moment later, never thrown down onto it from over it. (That
// has it on the rim about as soon after as the NBA's.) In the air this long
// (ms) before the play at the rim has it, at the least.
const LAID_Z = 10.1;
const LAID_LEAST = 50;
export const laidGo = (
	release: number,
	// Where the play at the rim takes it over (ms), how high it is and how
	// fast it is going up then (ft, ft/s).
	rim: { t: number; z: number; vz: number } | undefined,
): number => {
	if (!rim) {
		return release;
	}
	const under = rim.vz * rim.vz + 2 * GRAVITY * (rim.z - LAID_Z);
	const back =
		rim.z > LAID_Z
			? ((Math.sqrt(under) - rim.vz) / GRAVITY) * 1000
			: LAID_LEAST;
	return Math.max(release, rim.t - Math.max(LAID_LEAST, back));
};
// A layup of the game's `release`, off a pass from him, up for a lob, as
// often as they are: when he goes up, how high, and when it meets him - let
// go at `go`.
export const laidOff = (
	shooter: number,
	passer: number,
	release: number,
	go: number,
): Laid | undefined => {
	const draw = lobDraw(shooter, passer, release) / LAID_ODDS;
	if (draw >= 1) {
		return undefined;
	}
	const t0 = go - LAID_GO * LAID_MS;
	return {
		t0,
		t1: t0 + LAID_MS,
		jump: [LAID_OFF, LAID_DOWN, LAID_PEAK],
		reach: true,
		lobbed: go - LAID_HOLDS[Math.floor(draw * LAID_HOLDS.length)]!,
	};
};

// When the lob meets him, up in his dunk (its heights keyed - see Act), or
// his layup off one.
export const lobCatchOf = (act: {
	t0: number;
	t1: number;
	zKeys?: [number, number][];
	lobbed?: number;
}): number | undefined => {
	if (act.lobbed !== undefined) {
		return act.lobbed;
	}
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
	const at = (i: number) => act.t0 + k[i]![0] * (act.t1 - act.t0);
	const [a, b] = LOB_CARRY;
	const carry = a + (b - a) * hash01(311, Math.round(act.t0));
	return top > off
		? Math.max(at(off) + LOB_CATCH_LEAST * (at(top) - at(off)), at(top) - carry)
		: undefined;
};

// How long a lob that long (ft) is in the air (ms).
export const lobAir = (len: number): number =>
	Math.min(
		LOB_AIR_MOST,
		Math.max(LOB_AIR_LEAST, LOB_AIR_MS + LOB_AIR_FT * len),
	);

// When it goes up, to meet him at S at `caught` (ms): from wherever the
// passer (`at`) is by then - `about` when, to start with.
export const lobUpAt = (
	caught: number,
	S: { x: number; y: number },
	at: (t: number) => { x: number; y: number },
	about: number,
): number => {
	let t0 = about;
	for (let k = 0; k < 2; k++) {
		const P = at(t0);
		t0 = caught - lobAir(Math.hypot(S.x - P.x, S.y - P.y));
	}
	return t0;
};
