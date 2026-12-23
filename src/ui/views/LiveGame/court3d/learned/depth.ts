// HOW DEEP HE STANDS OFF THE BALL: a defender guarding a man without it is as
// often up from his place between his man, the ball and the rim (place.ts) as
// he is nearer the rim than it, as NBA defenders were.
//
// The mover was fitted one decision at a time. Playing on from its own, each a
// little nearer the rim than an NBA defender's, it sinks: with nothing else on
// him he stood 0.7 ft deeper than NBA men on the whole, 1 ft with the ball
// past the arc. place.ts holds how FAR out of his place he is, not which way,
// so it stopped him going far and left him leaning: as far out of it as NBA
// defenders, but 0.4 ft deeper, 0.7 with the ball past the arc - that much
// farther off his man, in a crowd 8 to 12 ft from the rim.
//
// Told instead where NBA ones were (a draw among their depths, as elsewhere)
// he ran to it: half the lean was left, and he covered more ground than they
// did. So the lean is taken out of the mover itself: each foot a move takes
// him toward the rim counts so much against it. Nothing says where he should
// be, and he runs no more for it.
//
// Not the last man back, though: one DEPTH_LOW ft from the rim or nearer went
// out from it too soon, and is held in. And with the ball coming in at the rim
// NBA defenders sank, ours less than they did: then it is the other way about,
// for all but those with it still past the arc. (The lean taken out of them
// all alike left nobody within 8 ft of the rim on a third more drives.)
//
// Fitted by playing 4 games' half courts over and over (22, 44, 66, 88 of the
// 8 the 3D game is measured with), each number turned till the defenders were
// as deep, and as many of them within 8 ft of the rim, as those of 81 SportVU
// games of 2015-16 with the men and the ball where they were. (Past the arc
// a seventh less since they come up the floor nearer their men - SAG_BALL in
// ../possession/defense.ts - and three tenths less again since they keep to
// the count in the lane - ../rules.ts - which has them up out of it by itself.)

// (The ball this far from the rim, ft: from the first to the second, the
// third, the fourth, farther. Nearer in, help at the rim is help.)
export const DEPTH_BALL = [8, 15, 22, 26];
// DEPTH_TILT[p][b]: the ball not coming in at the rim (p 0), or at DEPTH_IN
// ft/s or more (1), or at DEPTH_FAST or more (2); b by DEPTH_BALL. (In the log
// of how likely he is to make the move, a foot.)
//
// (2 is a break: the ball run up at them, the half court's play just begun. As
// for a man who comes across half court at a walk, they were held out from the
// rim - and all five stopped where they were as he came at it, 0.3 to 0.5 ft
// every half second to where NBA defenders in their places got to.)
export const DEPTH_TILT = [
	[0.9, 1, 0.8, 1],
	[-1.5, -1.5, -0.4, 1.05],
	[-1.5, -1.5, -1.5, -0.5],
];
export const DEPTH_IN = 4;
// (And running at it, ft/s.)
export const DEPTH_FAST = 10;
// (And on top, of a man this near the rim himself, p again.)
export const DEPTH_LOW = 10;
export const DEPTH_TILT_LOW = [-1, -2.6, -2.6];
// (Not one whose man is this near the man with it, ft: he plays the screen.
// Nor one whose man is this near the rim.)
export const DEPTH_NEAR = 6;
export const DEPTH_RIM = 4;

// How much each foot nearer the rim counts against a move (less than 0: for
// it): the man with it coming in at vin ft/s, rb ft from the rim, the defender
// rk ft from it and his man rp, the two men mb apart. 0 where he is let be.
export const depthTilt = (
	vin: number,
	rb: number,
	rk: number,
	rp: number,
	mb: number,
	tilt: number[][] = DEPTH_TILT,
	low: number[] = DEPTH_TILT_LOW,
): number => {
	if (rb < DEPTH_BALL[0]! || rp < DEPTH_RIM || mb < DEPTH_NEAR) {
		return 0;
	}
	const p = vin >= DEPTH_FAST ? 2 : vin >= DEPTH_IN ? 1 : 0;
	let b = 0;
	while (b < DEPTH_BALL.length - 1 && rb >= DEPTH_BALL[b + 1]!) {
		b++;
	}
	return tilt[p]![b]! + (rk < DEPTH_LOW ? low[p]! : 0);
};
