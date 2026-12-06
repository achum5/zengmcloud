// THE ALLEY-OOP: a finish at the rim off a mate's pass, the pass a lob that
// meets him up in the air instead of in his hands on his last strides (see
// spliceFloor in ../floor/inGame.ts). Nothing scripted: the engine plays the
// half court to the game's word (who finishes, off whose pass, when), and
// its last pass to the man going up is then thrown as a lob as often as NBA
// ones are in his place.
//
// NBA, 21 SportVU games with their play-by-play, 2015-16: 56 alley-oops a
// 21 games (2.67 a game, 1.95 made), 61% of them dunks. Of rim finishes off
// a pass caught on the last strides (the man in the air or no more than
// 0.8 s from the release), the lobs were nearly all thrown with the man
// going up 15 ft or less from the rim and the passer 30 or less: there,
// 44% of dunks (25 of 57) and 9% of layups (11 of 122); farther out, 5% of
// dunks (1 of 20) and 3% of layups (2 of 60).
//
// Thrown to a man going up for a dunk, at those odds. (Not a layup: ours
// is taken up in front of him, the ball no higher than 8.5 ft on its way
// up to the glass, where the NBA's were caught up over his head, 9.5 to 11.4
// ft.) Ten games: 2.4 thrown a game, 2.3 made (before: 0.1 lobs a game) -
// NBA 2.67 thrown, 1.95 made.
const LOB_ODDS = [0.44, 0.05] as const;
const NEAR_SHOOTER = 15;
const NEAR_PASSER = 30;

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

// Thrown as a lob? (`u` a draw, 0 to 1.) `shooter` and `passer` how far each
// is from the rim as it is thrown (ft).
export const lobbed = (shooter: number, passer: number, u: number): boolean =>
	u < LOB_ODDS[shooter <= NEAR_SHOOTER && passer <= NEAR_PASSER ? 0 : 1];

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
