// HIS PLACE OFF THE BALL: a defender guarding a man without it stands where
// NBA ones stood for where his man, the ball and the rim are (see
// engine.ts), no farther out of it than his own draw among them.
//
// On their own nothing tied him to his man. The mover alone, and the bands
// on help (helpRoom.ts), know how far he is from the BALL: a handler coming
// his way sent him off, whichever way that was - out past his own man, or up
// the floor with his man gone down to the corner - and nobody brought him
// back. NBA defenders off the ball were 8 ft or more out of their place 4.8%
// of the time, ours 12.6; out of the triangle of man, ball and rim by 5 ft
// or more 0.7% on a man in the corner (ours 2.4), 2.5 on one out past the
// arc elsewhere (8.7), 2.1 on one inside it (8.2). A man in the corner who
// got the ball with nobody near him had been lost before it was thrown.
//
// His place is so much of the way out to his man and so much to the ball,
// from the rim (PLACE_TAB's first two), fitted by how far out his man is,
// how far out the ball, and the angle between them: 60 SportVU games of
// 2015-16 (900,748 places, a mate of his man holding it in the set half
// court, who has whom the engine's own matchup, Match). On the 21 games the
// 3D game is measured against, 10.0, 29.8, 49.6, 69.4, 89.6 and 96.8% were
// within the 10th to 97th percentiles here. NBA defenders were as far out of
// it whatever the ball did - still, on the move or coming in at the rim.

// (How hard he is kept to it: HELP_W's.)
export const PLACE_W = 8;
// (His draw, and this much more, is the farthest out of it he is.)
export const PLACE_BAND = 0.25;
// (His own man the one the ball goes to next, within a second - helpWho 0:
// this many times as far out of it, as NBA ones were, at the 50th, 70th,
// 90th and 97th percentiles alike.)
export const PLACE_NEXT = 1.25;
// (How much of his draw he keeps from one decision to the next, 0.2 s on:
// NBA ones' places among each other went together 0.92 at 0.2 s, 0.81 at
// 0.4 s, 0.47 at 1 s, 0.20 at 2 s.)
export const PLACE_KEEP = 0.92;
// (Classes: his man this far from the rim, ft; the ball; and the cosine of
// the angle between them.)
export const PLACE_MAN = [8, 14, 20, 24];
export const PLACE_BALL = [8, 15, 22, 30];
export const PLACE_ANGLE = [-0.2, 0.45, 0.85];
// (The draws PLACE_TAB's distances are at - the last the 99.7th percentile.)
const PLACE_Q = [0.1, 0.3, 0.5, 0.7, 0.9, 0.97, 1];
// (From farther out of it he goes back no faster than NBA ones did: the
// 10th percentile of the change over 0.4 s, ft, every 4 ft out of it.)
const PLACE_BACK = [-0.5, -1.2, -1.7, -2.1, -2.4, -2.8];

// PLACE_TAB[m][b][a]: man class m, ball class b, angle class a: his place, so
// many hundredths of the way to his man and to the ball, then how far out of
// it NBA defenders were, tenths of a foot, at PLACE_Q.
// prettier-ignore
export const PLACE_TAB: number[][][][] = [
	[
		[
			[54,28,13,22,30,40,60,90,161],
			[55,27,11,20,28,39,61,90,175],
			[54,18,10,19,27,38,66,96,157],
			[57,11,10,19,28,38,61,97,176],
		],
		[
			[58,20,10,19,27,36,57,85,157],
			[57,23,10,19,27,37,59,86,141],
			[55,24,10,19,26,34,55,79,133],
			[60,15,10,17,24,32,55,86,134],
		],
		[
			[57,13,10,19,26,36,57,91,157],
			[58,14,10,18,25,35,53,87,137],
			[60,16,10,19,26,36,60,95,140],
			[56,13,10,17,23,32,53,81,134],
		],
		[
			[60,11,11,20,29,39,61,89,158],
			[59,11,10,19,27,37,58,86,171],
			[58,11,11,20,27,38,60,95,156],
			[59,11,12,20,27,37,64,101,168],
		],
		[
			[64,8,11,21,30,39,59,84,139],
			[61,9,10,19,26,35,53,75,112],
			[58,10,11,19,27,36,55,79,149],
			[64,11,12,20,28,37,61,94,210],
		],
	],
	[
		[
			[50,17,11,21,29,42,66,92,151],
			[53,21,12,21,31,42,64,96,152],
			[57,21,12,22,31,42,63,97,169],
			[58,19,13,23,32,43,71,108,172],
		],
		[
			[56,14,9,17,25,33,53,84,138],
			[55,17,11,20,27,38,58,81,128],
			[50,29,13,22,30,38,57,83,147],
			[55,20,11,20,28,36,56,87,146],
		],
		[
			[57,10,9,17,24,32,55,92,164],
			[59,10,9,16,23,33,53,80,136],
			[57,19,11,21,29,39,65,94,148],
			[53,19,10,18,25,35,57,86,161],
		],
		[
			[59,8,8,16,22,31,53,84,138],
			[61,8,9,16,23,32,54,81,133],
			[63,10,8,16,23,34,57,92,157],
			[66,11,8,15,23,33,59,98,153],
		],
		[
			[62,6,8,15,22,30,47,70,155],
			[64,7,7,15,21,30,48,70,126],
			[64,8,7,14,20,29,48,71,155],
			[63,10,8,16,24,34,55,87,187],
		],
	],
	[
		[
			[47,20,12,24,35,49,75,102,157],
			[48,23,14,27,38,51,76,104,168],
			[53,23,13,25,36,48,69,93,147],
			[56,24,14,24,36,49,71,91,158],
		],
		[
			[53,15,10,19,28,39,64,97,148],
			[56,14,11,21,30,42,65,88,125],
			[53,25,15,26,35,46,63,83,130],
			[63,20,16,27,35,46,66,92,141],
		],
		[
			[56,13,11,20,28,40,65,91,167],
			[59,11,11,21,29,40,61,86,137],
			[60,15,12,22,32,43,65,89,138],
			[45,26,14,24,31,41,60,81,126],
		],
		[
			[57,9,10,19,28,39,63,90,145],
			[61,8,11,20,29,40,61,83,130],
			[63,9,10,20,28,38,60,89,148],
			[61,14,11,21,30,42,64,93,141],
		],
		[
			[59,8,9,17,24,33,56,79,149],
			[64,7,10,19,27,36,55,77,121],
			[65,8,9,17,25,34,54,76,141],
			[70,7,9,16,24,34,56,89,186],
		],
	],
	[
		[
			[45,27,13,25,37,53,81,110,166],
			[46,25,13,25,37,53,80,105,164],
			[48,29,14,26,38,51,76,100,165],
			[48,37,13,25,35,50,74,101,189],
		],
		[
			[50,21,11,20,29,40,63,91,156],
			[52,18,12,21,30,43,68,94,153],
			[53,24,11,20,30,42,63,85,189],
			[57,26,11,21,30,41,62,85,148],
		],
		[
			[53,15,11,20,29,41,63,90,152],
			[56,13,11,20,28,39,61,85,137],
			[57,16,10,19,28,39,60,81,120],
			[57,20,16,29,39,49,65,81,122],
		],
		[
			[55,12,11,20,29,39,60,86,129],
			[57,11,10,19,27,38,58,78,127],
			[60,11,9,18,26,37,58,83,146],
			[58,16,15,27,36,46,66,89,134],
		],
		[
			[54,9,11,20,28,37,55,79,125],
			[58,9,10,18,26,36,55,76,120],
			[63,9,10,18,26,36,55,75,159],
			[71,6,12,22,31,42,64,96,174],
		],
	],
	[
		[
			[48,15,18,33,47,65,104,137,210],
			[47,21,18,32,48,67,102,141,211],
			[48,28,17,32,47,66,101,136,221],
			[47,36,17,32,46,65,100,135,212],
		],
		[
			[52,16,11,22,32,45,69,96,196],
			[53,18,12,22,32,46,73,104,182],
			[52,21,12,22,33,46,71,94,146],
			[55,23,12,23,33,45,69,102,169],
		],
		[
			[53,12,12,22,32,44,69,95,148],
			[54,15,12,22,32,44,67,91,151],
			[56,16,11,21,30,42,64,91,146],
			[61,17,12,24,33,46,68,96,195],
		],
		[
			[55,10,12,23,32,44,65,89,133],
			[57,12,11,22,31,42,63,85,144],
			[61,12,11,20,29,39,59,85,156],
			[64,12,15,27,38,50,72,95,179],
		],
		[
			[56,9,11,20,29,39,62,85,145],
			[57,10,11,22,31,42,63,82,144],
			[60,10,11,21,30,40,61,84,156],
			[66,10,15,28,38,52,79,115,224],
		],
	],
];

const classOf = (v: number, edges: number[]): number => {
	let k = 0;
	while (k < edges.length && v >= edges[k]!) {
		k++;
	}
	return k;
};

// Which of PLACE_TAB: his man at (px, py) and the ball at (bx, by), from the
// rim, ft.
export const placeRow = (
	px: number,
	py: number,
	bx: number,
	by: number,
): number[] => {
	const rp = Math.hypot(px, py);
	const rb = Math.hypot(bx, by);
	const cos = (px * bx + py * by) / Math.max(rp * rb, 1e-6);
	return PLACE_TAB[classOf(rp, PLACE_MAN)]![classOf(rb, PLACE_BALL)]![
		classOf(cos, PLACE_ANGLE)
	]!;
};

// How far out of his place, ft, at draw u.
export const placeOut = (row: number[], u: number): number => {
	let q = 0;
	while (q < PLACE_Q.length - 2 && u > PLACE_Q[q + 1]!) {
		q++;
	}
	const f = Math.min(
		1,
		Math.max(0, (u - PLACE_Q[q]!) / (PLACE_Q[q + 1]! - PLACE_Q[q]!)),
	);
	return (row[2 + q]! + (row[3 + q]! - row[2 + q]!) * f) / 10;
};

// And 0.4 s on, d ft out of it now: at least this far still, going back.
export const placeBack = (d: number): number => {
	const g = Math.min(PLACE_BACK.length - 1, d / 4);
	const g0 = Math.min(PLACE_BACK.length - 2, Math.floor(g));
	return (
		d + PLACE_BACK[g0]! + (PLACE_BACK[g0 + 1]! - PLACE_BACK[g0]!) * (g - g0)
	);
};
