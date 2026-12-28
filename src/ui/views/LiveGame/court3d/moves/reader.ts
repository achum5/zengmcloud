// WHAT THE READER OF FILM MAKES OF A MAN, BACK TO HOW HE IS. Every body here that
// was learned off game film was read off a picture shot from a hundred feet off and
// thirty-five up, by one reader, and that reader has a lean to it, the same for
// everybody: men bent forward who stand up straight, knees bent that are straight,
// elbows held out and bent that hang, and the arms of a man on the run nearly as they
// come. Set beside men who shot the same free throw under many cameras he has them 8
// degrees too far over.
//
// It is put right in one place for all that comes off that film, each as it is said:
// what the network makes (mover/carriage.ts), how a man goes, slides, guards and has
// the ball on his dribble, his crossovers and all (evaluate.ts goingSays), and his
// finishes at the rim (finish.ts). (His jump shots, as they are made:
// tools/court3d-film/shotform.py read_right.) How men are is by men with markers on
// them in a laboratory (library.ts: walking, jogging, running, with a ball).

const step = (v: number): number => {
	const x = Math.max(0, Math.min(1, v));
	return x * x * (3 - 2 * x);
};

// The reader's lean, and what is left of it for a man bent well over, or back.
const OVER = 8;
const OVER_FROM = 25;
const OVER_TO = 55;
const LEFT = 0.4;
// How much further back a man read `lean` degrees over is, by the reader's lean and
// `more` of whoever made him of it.
export const readOver = (lean: number, more = 0): number =>
	(OVER + more) *
	(1 - (1 - LEFT) * step((lean - OVER_FROM) / (OVER_TO - OVER_FROM))) *
	step((lean + 6) / 14);

// How much longer his legs are than it has them, stood on - on a man, less.
export const LONGER = 0.05;
export const LONGER_GUARDING = 0.03;
export const FULL = 0.985;
// How much higher his hip is over a foot of his on the floor: `flat` from over it and
// `z` up, his leg `leg` long, as much longer as `more`.
export const readLow = (
	flat: number,
	z: number,
	leg: number,
	more: number,
): number => {
	const was = Math.sqrt(flat * flat + z * z);
	const now = Math.min(Math.max(was, FULL * leg), was * (1 + more));
	return Math.max(0, Math.sqrt(Math.max(0, now * now - flat * flat)) - z);
};

// How much less bent than it has it (degrees) a knee read `bent` is, less of it the more
// that is: a knee by itself, his body not told how high it is.
const BENT_OVER = 8;
const BENT_LEAST = 6;
export const readBent = (bent: number): number =>
	Math.min(
		BENT_OVER * Math.min(1, Math.max(0.4, 1.4 - bent / 100)),
		Math.max(0, bent - BENT_LEAST),
	);

// His elbow off his side, and how much nearer in to it one read `out` degrees is.
export const ABDUCTED = 7;
const IN_MOST = 9;
const IN = 0.9;
export const readOut = (out: number): number =>
	IN * Math.min(IN_MOST, Math.max(0, out - ABDUCTED));

// HIS ARMS, of a man on his way straight on, by how quick (feet a second): his upper
// arm behind straight down at the middle of its swing, how much it swings a foot of
// his feet apart, how bent his elbow is there and how that goes with it (degrees).
const PACES = [2, 4.5, 7, 10, 13, 17] as const;
const BACK = [4, 7, 15, 24, 27, 30] as const;
const SWINGS = [3.5, 5.5, 6.2, 7, 7.6, 8] as const;
const BENT = [32, 38, 68, 92, 96, 98] as const;
const BENDS = [1.7, 3.5, 4, 3.5, 3.2, 3.5] as const;
// (And how far his shoulders go round on his hips a foot of them.)
const TWISTS = [2, 2.6, 3, 3.2, 3.2, 3] as const;
// (His own arms, still: so much of them.)
export const HIS_OWN = 0.22;
export const byPace = (of: readonly number[], pace: number): number => {
	let i = 0;
	while (i + 2 < PACES.length && pace > PACES[i + 1]!) {
		i++;
	}
	const u = Math.max(
		0,
		Math.min(1, (pace - PACES[i]!) / (PACES[i + 1]! - PACES[i]!)),
	);
	return of[i]! + (of[i + 1]! - of[i]!) * u;
};
// How far ahead of straight down his arm is then, and how bent, the other side's foot
// `goes` feet ahead of his own side's.
export const swungAhead = (pace: number, goes: number): number =>
	-byPace(BACK, pace) + goes * byPace(SWINGS, pace);
export const swungBent = (pace: number, goes: number): number =>
	byPace(BENT, pace) + goes * byPace(BENDS, pace);
// (To his left, over 0: his right foot `apart` feet ahead of his left.)
export const swungRound = (pace: number, apart: number): number =>
	-apart * byPace(TWISTS, pace);
// How much a man is on his way straight on: his pace, how much of it is the way he
// faces (-1 to 1).
export const straightOn = (pace: number, along: number): number =>
	step((pace - 1.2) / 1.6) * step((along - 0.55) / 0.35);
