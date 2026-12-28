// HE GOES ON THE WAY HE IS GOING: a man changes his way no harder than NBA
// men going at his pace changed theirs.
//
// Everything a man is told (his place off his man, the way to the rim he is
// on, a coverage's spot, a screen to come to) says where he should be 0.4 s
// on, and most of it says so whichever way he is running now. The mover alone
// does know: with all that off, a defender at 6 ft/s or more was brought to a
// stop within 0.4 s as often as an NBA one, and ran one way and straight back
// 9.3 times in 10 minutes of set offense (NBA 10.1). With it on he was stopped
// 2 to 6 times as often, and went straight back 18.5 times - and so did the
// men on offense, 10.8 off the ball (NBA 5.8) and 10.6 with it (5.8). Over
// 0.4 s a man was farther off where going on as he was would have had him, at
// every pace and every share of men, by a third to a half.
//
// So whatever he is told, he ends his next 0.4 s no farther from there than
// his own draw among NBA men in his place, going at his pace (GO_ON_TAB): they
// got 2 to 3 ft off it at the very most, about 30 ft/s/s. The rest of what he
// is told he gets to a little later, on a way a man can run.
//
// But a man due somewhere - a catch or his shot, or at a man about to have
// one of them - turns as hard as any NBA man did (GO_ON_MOST): held to his
// draw then, shooters were off their spots and more of their shots open.
// So does one opening the way for the pass to the shooter, and one a pass is
// coming by or who is about to run off the floor turns as hard as he can:
// held, half as many passes again went within a foot of a defender, and twice
// as many men were 1.5 ft out of bounds.
//
// The same stretches of 4 games staged again (3 seeds, 329 minutes), straight
// back in 10 minutes: the defense 18.7 -> 12.8 (NBA 10.1), the man with it
// 10.7 -> 8.1 (5.8), a mate 9.9 -> 4.9 (5.8).

// (How hard he is held to it: twice what the rest is, being what he can do,
// not what he is asked to. Set again once more was asked of the defense - how
// deep, how far off each other: at 16 they went straight back a fifth more
// often than NBA men by one count of whole games, 16.6 in 10 minutes to 14.0,
// the offense 11.3 to 9.9; at 26, 13.6 and 10.0; at 40, 11.9 and 9.1. And once
// more with half as many screens again off the ball - offCall.ts: at 26 mates'
// hard changes of pace were 9 in 100 more than before them and defenders' 7,
// at 39 5 more and 3 fewer; at 65 the screens were fewer and nearer the ball.)
export const GO_ON_W = 45;
// His draw is from this share of NBA men up, by who he is (goOnWho): the
// defense is told the most; a mate off the ball less, and he turned about as
// often as NBA mates with less off him. The man with it has the whole of their
// draw: held from 0.2 up (and by a screen as far as GO_ON_HARD of them),
// once he had had it a second he pushed over 12 ft/s/s 17.8% of the time, NBA
// men 14.9; so, 16.0.
const GO_ON_FROM = [0.2, 0.2, 0.7, 0];
// (Due somewhere within this many tenths: this share.)
export const GO_ON_DUE = 20;
export const GO_ON_MOST = 0.99;
// (And a mate, for a catch. At the other's share as the defense is, one man in a hundred
// each time, a man coming for a catch was at the hardest NBA men ever went
// again and again: over 17 ft/s/s 7.5% of his last 0.4 s to it, NBA 4.3; 5.1.)
export const GO_ON_MOST_OFF = 0.95;
// THE MAN WITH THE BALL IS HELD TO IT HARDEST. He is told the most, most of it
// far harder than the rest are (to a screen, off it, in at his shot), and at
// GO_ON_W he turned as hard as they said: 2.9 ft off his way in 0.4 s one time
// in 100 at 7 ft/s and more, NBA men 2.0, and straight back with hardly a stop
// between (under 0.4 s) 3 times in 10 minutes, NBA 0.2. So he is held harder;
// let go for a shot of his own only in his last steps to it, for a line only
// as far as any NBA man, and not for opening the way of his pass (one of ours
// goes within a foot of a defender 3.5 times in 100, an NBA one 8.5). What he
// is told of his pace is told him as he can do it (goOnGround).
export const GO_ON_BALL_W = 100;
export const GO_ON_BALL_DUE = 8;
// (And what he is told by a screen, or his own next step, he may turn as far as
// it takes, and this much more, ft. By a screen: so much of the way round to
// where it has him go at each look, and at his hardest as at this draw of
// theirs. Let round all the way at once, as hard as any of them ever did, he
// was off going on by 2.05 ft at the 90th percentile by a screen and 3.1 at
// the 99th, NBA men by 1.89 and 2.7. At .7 he came up short of what each look
// asked - .5 ft of 4.2 with 0.3 s to go - and set off again from there, behind
// NBA men all the way in: over 10 ft/s as it was set 40 times in 100, NBA men
// 54; at .85, 46, and turning as hard as they do 9 times in 10.)
export const GO_ON_MORE = 0.15;
export const GO_ON_ROUND = 0.5;
export const GO_ON_HARD = 0.85;
// And where he is due, at his shot or at a catch, he is kept where he can
// still turn to it from the way he is going, at this at the hardest, ft/s/s,
// and so hard. (Jumpers he was to stop for at 18, and the rest had no such
// thing: he went off at a run with 3 s left, and whipped round for his spot
// with one. Held harder without this, 22 plays in 100 had to be staged over;
// with it 7, as before.)
export const SHOT_TURN = 10;
export const SHOT_TURN_W = 16;
export const CATCH_TURN = 12;
export const CATCH_TURN_W = 4;
// (IN A SCREEN men change their way more than other mates going at their pace,
// so many times as far, the one setting it and the one it is for alike: they
// start for it, come off it, roll. 27 games, at .3, .5, .7 and .85 of each:
// coming 1.3 1.3 1.2 1.15; the man it is for from 1.5 s before it, the screener
// from 0.6, and both to 0.8 s after, 1.8 1.7 1.6 1.4; to 1.8 s after 1.4 1.35
// 1.3 1.2. Held as the others were, 9 in 100 of the screens on the ball and 15
// off it were gone, and off one NBA men pushed over 12 ft/s/s 25% of the time,
// ours 15.)
const IN_SCREEN = { coming: 1.2, on: 1.5, off: 1.3, over: 8, last: 18 };
export const SETS_FROM = 6;
export const USES_FROM = 15;
// By how many tenths since it began (less than 0: till it does), and from how
// many before it he is in it.
export const screenGives = (since: number, from: number): number =>
	since < -from
		? IN_SCREEN.coming
		: since <= IN_SCREEN.over
			? IN_SCREEN.on
			: since <= IN_SCREEN.last
				? IN_SCREEN.off
				: 1;
// (How much of his draw he keeps from one decision to the next, 0.2 s on:
// NBA men's went together 0.5 at 0.2 s, 0.2-0.3 at 0.4 s.)
export const GO_ON_KEEP = 0.5;

// GO_ON_TAB[who][v][q]: going GO_ON_DV * v ft/s over the last tenth, how far
// NBA men were 0.4 s on from where going on just so would have had them, at
// GO_ON_Q[q] of them, hundredths of a foot. 21 SportVU games of 2015-16, set
// offense from all ten in the half court to the shot (1.6 million
// man-tenths).
const GO_ON_DV = 2;
const GO_ON_Q = [
	0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 0.98, 0.99,
];
// prettier-ignore
const GO_ON_TAB: number[][][] = [
	// a defender off the ball
	[
		[0, 9, 16, 22, 28, 34, 42, 51, 64, 87, 110, 142, 167],
		[0, 16, 24, 30, 37, 44, 53, 63, 78, 103, 128, 161, 185],
		[0, 18, 27, 35, 43, 52, 62, 74, 91, 118, 145, 179, 204],
		[0, 21, 32, 41, 51, 61, 73, 87, 106, 136, 163, 198, 222],
		[0, 26, 38, 49, 60, 71, 84, 99, 119, 150, 178, 214, 241],
		[0, 30, 43, 55, 67, 79, 92, 108, 129, 161, 191, 230, 261],
		[0, 33, 48, 60, 73, 86, 101, 118, 141, 175, 206, 246, 282],
		[0, 36, 52, 66, 82, 96, 112, 131, 155, 191, 225, 291, 354],
	],
	// the man on the ball
	[
		[0, 9, 16, 22, 28, 35, 44, 54, 70, 96, 122, 157, 188],
		[0, 17, 26, 34, 42, 51, 61, 73, 90, 120, 149, 185, 211],
		[0, 22, 34, 44, 54, 65, 78, 94, 114, 146, 175, 210, 235],
		[0, 28, 42, 55, 68, 82, 97, 114, 136, 168, 197, 231, 256],
		[0, 34, 51, 65, 79, 94, 109, 127, 149, 181, 210, 244, 266],
		[0, 38, 56, 71, 85, 99, 115, 133, 155, 187, 214, 243, 265],
		[0, 40, 57, 73, 87, 101, 116, 134, 156, 187, 217, 250, 274],
		[1, 41, 59, 76, 90, 105, 120, 139, 161, 195, 228, 266, 301],
	],
	// a mate without it
	[
		[0, 4, 8, 13, 18, 24, 30, 38, 50, 71, 94, 128, 153],
		[0, 14, 21, 28, 35, 42, 50, 60, 74, 100, 127, 160, 185],
		[0, 16, 24, 32, 40, 48, 58, 70, 87, 115, 142, 175, 199],
		[0, 19, 29, 37, 46, 56, 67, 81, 99, 127, 154, 187, 213],
		[0, 26, 37, 47, 57, 67, 79, 92, 110, 137, 164, 198, 227],
		[0, 27, 39, 50, 60, 70, 81, 95, 113, 140, 167, 203, 232],
		[0, 26, 39, 49, 60, 70, 82, 96, 115, 144, 171, 206, 237],
		[0, 27, 40, 51, 62, 74, 87, 102, 122, 152, 179, 213, 249],
	],
	// the man with it
	[
		[0, 10, 16, 22, 29, 36, 45, 56, 70, 95, 120, 153, 177],
		[0, 19, 28, 36, 44, 53, 63, 76, 93, 122, 148, 180, 202],
		[0, 22, 33, 44, 54, 66, 79, 94, 114, 144, 170, 201, 222],
		[0, 25, 38, 51, 64, 78, 93, 110, 130, 159, 184, 215, 239],
		[0, 32, 48, 62, 76, 91, 105, 122, 142, 170, 196, 230, 252],
		[0, 35, 51, 66, 80, 93, 109, 126, 147, 176, 203, 234, 258],
		[0, 37, 54, 69, 83, 97, 112, 129, 149, 179, 205, 235, 257],
		[1, 41, 60, 76, 90, 105, 120, 136, 156, 183, 205, 235, 259],
	],
];

// Who he is in it: 0 a defender off the ball, 1 the man on the one with it
// (or on the one it is flying to), 2 a mate without it, 3 the man with it.
export const goOnWho = (off: boolean, onBall: boolean): number =>
	off ? (onBall ? 3 : 2) : onBall ? 1 : 0;

// The farthest from where going on has him 0.4 s on, ft: him going v ft/s,
// his draw u (0..1), or due somewhere.
export const goOnFar = (
	who: number,
	v: number,
	u: number,
	due: boolean,
	most = GO_ON_MOST,
): number => {
	const from = GO_ON_FROM[who]!;
	const share = due ? most : Math.min(GO_ON_MOST, from + (1 - from) * u);
	const tab = GO_ON_TAB[who]!;
	const g = Math.min(tab.length - 1, Math.max(0, v / GO_ON_DV));
	const g0 = Math.min(tab.length - 2, Math.floor(g));
	let q = 0;
	while (q < GO_ON_Q.length - 2 && share > GO_ON_Q[q + 1]!) {
		q++;
	}
	const w = (share - GO_ON_Q[q]!) / (GO_ON_Q[q + 1]! - GO_ON_Q[q]!);
	const at = (row: number[]) => row[q]! + (row[q + 1]! - row[q]!) * w;
	const a = at(tab[g0]!);
	return (a + (at(tab[g0 + 1]!) - a) * (g - g0)) / 100;
};

// The ground he can cover in 0.4 s, least and most, ft, no farther than `far`
// from where going on `ground` ft has him.
export const goOnGround = (ground: number, far: number): [number, number] => [
	Math.max(0, ground - far),
	ground + far,
];

// As hard as a man in a hurry stops, ft/s/s (GO_ON_TAB's top).
export const GO_ON_STOP = 30;
// Would going on 0.4 s as he is, a tenth's step (dx, dy) ft, and only then
// starting to stop take him off the floor - or, `far` given, that far out?
const EDGE = 0.3;
export const offFloor = (
	x: number,
	y: number,
	dx: number,
	dy: number,
	far = Infinity,
): boolean => {
	const ground = (step: number) =>
		4 * step + (50 * step * Math.abs(step)) / GO_ON_STOP;
	const endY = y + ground(dy);
	return (
		x + Math.min(0, ground(dx)) < EDGE ||
		endY < EDGE ||
		endY > 50 - EDGE ||
		x + Math.max(0, ground(dx)) > far
	);
};
