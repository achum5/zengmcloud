// HOW A BOUNCE OF A DRIBBLE GOES. His hand pushes the ball down till his arm
// is all but out, lets it go, and it falls to the floor and comes back up on
// its own - gravity's, no more and no less, straight over the floor - till
// his hand, waiting low for it, meets it on its way up, rides up with it
// slowing it to the top, and pushes it down again: in his hand most of the
// bounce, in the air a tenth of a second or so either side of the floor.
// (A pro's workout filmed at 24 frames a second, pounding it and taking it
// between his legs: in his hand 60 to 70% of each bounce, caught a frame or
// two off the floor, down by his knee.) The ball (evaluate.ts ballOn), the
// arm that works it (poses.ts dribbleArm) and the fingers on it (sculpt.ts)
// all go by this.

// How far through a bounce the ball is on the floor (0 and 1: at the top of
// it, in his hand).
export const DOWN = 0.42;
// Feet per second, per second.
export const GRAVITY = 32.2;
const BALL_RADIUS = 0.39;

// HOW HIGH EACH BOUNCE COMES UP, by how long it takes, floor to floor: the
// ball has to go down to the floor and back up in that time, so a quick
// bounce is a low one and a slow one comes up round his waist - eased from
// the top he is on to the next as his hand goes down and back up. (NBA
// tracking, SportVU 2015-16 at 25 Hz, 6 games, 6,500 bounces of the man
// with the ball in live play: the top by how long the bounce took, his room
// and pace the same (6 ft, 8 ft a second) - 2.37 ft at 0.35 s, 3.10 at 0.5,
// 3.43 at 0.6, 3.65 at 0.7, 3.88 at 0.8, 4.12 at 0.95, 4.26 at 1.2 and
// longer; on our men, 0.85 of a real one to the shoulder, BEAT_TOPS. His
// beat sets how long each bounce is - his room and his pace, each bounce
// its own length round it: see dribbleBeat and beatOnFloor in stepper.ts -
// and his room and pace then raise it a little more on top, as his stance
// has them: see DRIBBLE_OPEN_UP and DRIBBLE_TOP_AHEAD in poses.ts. Theirs
// stayed level whatever his beat - 2.5 ft on a bounce of 0.4 s, 2.9 at 0.9,
// the NBA's 2.0 and 3.5 on our men - only a bounce long or short of the
// ones round it a little higher or lower.)
const BEAT_GAPS = [0.35, 0.5, 0.6, 0.7, 0.8, 0.95, 1.2] as const;
const BEAT_TOPS = [2.01, 2.63, 2.91, 3.1, 3.3, 3.51, 3.62] as const;
export const topOf = (gap: number): number => {
	if (gap <= BEAT_GAPS[0]) {
		return BEAT_TOPS[0];
	}
	for (let i = 1; i < BEAT_GAPS.length; i++) {
		if (gap < BEAT_GAPS[i]!) {
			const u = (gap - BEAT_GAPS[i - 1]!) / (BEAT_GAPS[i]! - BEAT_GAPS[i - 1]!);
			return BEAT_TOPS[i - 1]! + (BEAT_TOPS[i]! - BEAT_TOPS[i - 1]!) * u;
		}
	}
	return BEAT_TOPS.at(-1)!;
};

// How far through a bounce his hand lets the ball go, and how far through it
// his hand has it again.
export type InHand = readonly [off: number, on: number];
// (His hand goes this share of the ball's way to the floor with it.)
export const STROKE = 0.38;
// So long (s) from rest at the top to the floor, `fall` feet down: how long
// his hand pushes it, quicker all the way over the first `stroke` feet, for
// it to fall the rest of it on its own in what is left. (Back up, the same
// the other way round.)
const pushFor = (long: number, fall: number, stroke: number): number => {
	const rest = fall - stroke;
	// (Falling for x: 2 x stroke / (long - x) + g x x / 2 = rest.)
	let x = (rest * long) / (2 * stroke + rest);
	for (let i = 0; i < 6; i++) {
		const y = 0.5 * GRAVITY * x * x - rest;
		const f = 2 * stroke * x + y * (long - x);
		const d = 2 * stroke + GRAVITY * x * (long - x) - y;
		x -= f / d;
	}
	return Math.min(long * 0.9, Math.max(long * 0.2, long - x));
};
// By how long the bounce takes, down and up (s).
export const inHandOf = (down: number, up: number): InHand => {
	const fall = topOf(down + up) - BALL_RADIUS;
	const stroke = fall * STROKE;
	return [
		(DOWN * pushFor(down, fall, stroke)) / down,
		1 - ((1 - DOWN) * pushFor(up, fall, stroke)) / up,
	];
};
// (Nothing said of how long: a bounce at the usual pace.)
export const IN_HAND: InHand = inHandOf(0.21, 0.29);

// How high the ball is, `u` of the way (0 to 1) through so many seconds in the
// air from `a` feet up to `b`.
export const heightInAir = (
	a: number,
	b: number,
	seconds: number,
	u: number,
): number => a + (b - a) * u + 0.5 * GRAVITY * seconds * seconds * u * (1 - u);

// How far down his arm's reach his hand is, `ph` through the bounce (0 at the
// top, 1 where it lets the ball go and where it meets it again): with the
// ball while he has it; between, on down after it a little as his arm stops
// (`give`: that many of the stroke), and back to meet it.
export const handDepth = (ph: number, [off, on]: InHand, give = 0): number => {
	if (ph <= off) {
		const x = Math.max(0, ph) / off;
		return x * x;
	}
	if (ph >= on) {
		const x = (1 - Math.min(1, ph)) / (1 - on);
		return x * x;
	}
	const w = (ph - off) / (on - off);
	return 1 + 4 * give * w * (1 - w);
};
const smooth = (x: number) => {
	const u = Math.min(1, Math.max(0, x));
	return u * u * (3 - 2 * u);
};
// How much his fingers are laid on it (0 to 1): all the while he has it, off
// it after it as it goes, out to it as it comes.
const FINGERS = 0.08;
export const fingersOn = (ph: number, [off, on]: InHand): number =>
	ph <= off || ph >= on
		? 1
		: Math.max(
				1 - smooth((ph - off) / FINGERS),
				smooth(1 - (on - ph) / FINGERS),
			);
// How much a hand is his dribbling hand, its palm to the floor (0 to 1):
// taken across, the one it leaves till it has followed through, the one it
// goes to coming down for it.
const PALM_DOWN = 0.35;
export const palmDown = (
	ph: number,
	[off, on]: InHand,
	leaves: boolean,
): number =>
	leaves
		? 1 - smooth((ph - off) / PALM_DOWN)
		: smooth(1 - (on - ph) / PALM_DOWN);
// The way his hand points over it (degrees round from straight down toward
// the way he faces: 90 is level): laid over the top of it, tipping down as
// it pushes; following through once it has gone; back up onto the ball
// coming up under it, and flat again at the top.
const LIES = 74;
const LIES_OFF = 56;
const LIES_GONE = 30;
const LIES_ON = 58;
export const handLies = (ph: number, [off, on]: InHand): number => {
	if (ph <= off) {
		return LIES + (LIES_OFF - LIES) * smooth(ph / off);
	}
	if (ph >= on) {
		return LIES_ON + (LIES - LIES_ON) * smooth((ph - on) / (1 - on) / 0.7);
	}
	const w = (ph - off) / (on - off);
	return w < 0.4
		? LIES_OFF + (LIES_GONE - LIES_OFF) * smooth(w / 0.4)
		: LIES_GONE + (LIES_ON - LIES_GONE) * smooth((w - 0.4) / 0.6);
};
export const LIES_TOP = LIES;
export const LIES_LOW = LIES_OFF;
