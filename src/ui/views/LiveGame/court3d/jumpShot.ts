// HOW HIGH HE GETS UP ON A JUMP SHOT, and when he is off the floor and down
// again for it: out of the shot and the man, not one jump for every jumper.
// (Ours every one was up half of his stroke, a foot high, from anywhere.)
//
// The NBA's own numbers for each shot, 17 games of 2026-27, 1,635 jumpers:
// he is 14.4 inches up on a two, from 8 ft or from 21, and 8.6 on a three -
// and the same man so much less on his threes. From man to man the middle of
// his jumps is 3.8 inches either way of that, and from one of his to the
// next 2.8.
//
// Only numbers and plain arithmetic, the draws passed in: every device
// stages the same one.

const GRAVITY = 32.2;

export type JumpShotIn = {
	three: boolean;
	// His own, the same every time, and this one's (draws, 0 to 1); how he
	// gets up (0 to 1: see ratings.ts), if it is known.
	own: number;
	now: number;
	leap: number | undefined;
	// How long it is all told (ms), and when his move has him off the floor,
	// letting it go and down again (shares of it - see jumpers.ts).
	ms: number;
	off: number;
	release: number;
	land: number;
};

// At the top of it, inches - he is on his way up as he lets it go, so far through his
// time in the air: sooner on a three, off his legs, than on a two, more of it hung on
// to (forty shots on film: off the floor a tenth of a second or so before the ball,
// down on it .3 after). That much more, then, than he is up as it goes.
const ON_TWO = 16;
const ON_THREE = 10.4;
const GONE = { two: 0.34, three: 0.29 };
const MAN = 18;
const TIME = 9.6;
const LEAST = 4;
// In his dip till this far through it at the least, and down on the floor by
// this far.
const DIPS = 0.2;
const DOWN = 0.92;
// His arm lets it go at its own pace however little he gets up: never more
// than this much quicker than his move has it, from off the floor till his
// wrist has snapped (that long after it is gone). Barely off the floor, he is
// still on his toes as it starts up, not whipped through it in the air.
const QUICKEST = 1.15;
const SNAP = 0.05;

// (He lets it go when he always does, as far through his time in the air as
// his move has it: off the floor that much sooner the higher he goes, and
// down that much later. `clock`: his move turned to it - see Act.clock.)
export const jumpShotAir = (
	s: JumpShotIn,
): {
	off: number;
	land: number;
	jump: [number, number, number];
	clock: [number, number][];
} => {
	const man = s.leap === undefined ? s.own : (s.own + s.leap) / 2;
	const inches = Math.max(
		LEAST,
		(s.three ? ON_THREE : ON_TWO) + MAN * (man - 0.5) + TIME * (s.now - 0.5),
	);
	const gone = s.three ? GONE.three : GONE.two;
	const air = Math.min(
		(Math.sqrt((8 * inches) / 12 / GRAVITY) * 1000) / s.ms,
		(s.release - DIPS) / gone,
		(DOWN - s.release) / (1 - gone),
	);
	const off = s.release - gone * air;
	const land = off + air;
	const up = (air * s.ms) / 1000;
	const starts = Math.max(s.off, s.release - (s.release - off) * QUICKEST);
	const snaps = (s.land - s.release) / (land - s.release) > QUICKEST;
	return {
		off,
		land,
		jump: [off, land, (GRAVITY * up * up) / 8],
		clock: [
			[0, 0],
			[off, starts],
			[s.release, s.release],
			...(snaps
				? [[s.release + SNAP, s.release + SNAP * QUICKEST] as [number, number]]
				: []),
			[land, s.land],
			[1, 1],
		],
	};
};
