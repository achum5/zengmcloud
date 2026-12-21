// BACK TO HIS MAN BEFORE THE THROW: the man on the one the ball goes to
// next starts back at him in the last 0.4 s before it is thrown, as NBA men
// did (see engine.ts) - that far off him, that long before the throw, as far
// from him 0.4 s on as NBA men in his place were, at his own draw among
// them. (With it in the air: onBall.ts, closeouts.ts.)
//
// Ours waited for it. NBA men read the pass on its way out of the hands:
// 8-14 ft off a man a pass from the paint went out to, they went at him 3.1
// ft/s over the 0.4 s from 0.2 s before the throw and 4.4 from the throw;
// ours 1.1 and 2.2 - the same way out, 0.3 s late. Till the throw he was
// only help - kept so far from the ball (helpRoom.ts), not on his way
// anywhere. A man whose own was about to shoot a three off the pass came
// off him instead (caught helping: why he was open), and that is in the
// table too.
//
// By the time to the throw, not by his pace: one who has not started would
// be kept where he is. Fitted on 102 SportVU games of 2015-16 (set half
// court; 111,384 tenths of the man the matchup has on the next catcher); 5
// more held out fall 9.8/30.7/51.5/70.1/90.7% under the
// 10/30/50/70/90th percentiles.

// (How long before the throw he starts, tenths.)
export const REC_FROM = 4;
// (Which table, by who is to catch it: 0-3 one who will not shoot it at
// once - out this far from the rim or more, ft, passed to from nearer in
// than REC_PASSER (0) or from farther (1), or nearer in, from the one (2)
// or the other (3) - and 4 one who shoots a three off it.)
export const REC_OUT = 20;
export const REC_PASSER = 16;
export const recKind = (
	shoots: boolean,
	catcher: number,
	passer: number,
): number =>
	shoots ? 4 : (catcher >= REC_OUT ? 0 : 2) + (passer < REC_PASSER ? 0 : 1);

// REC_TAB[c][k][g][q]: catcher class c (recKind), 0.4-0.3 s before the throw
// (k 0) or 0.2-0.1 (1), his man 2g ft from him (g 0..11): how much farther
// from him he is 0.4 s on, tenths of a foot - the 10th, 30th, 50th, 70th,
// 90th percentiles. Gaussian kernel of 1 ft, wider where few were.
// prettier-ignore
export const REC_TAB: number[][][][] = [
	[
		[[-11,-3,2,9,20], [-10,-3,2,9,20], [-10,-2,3,10,20], [-14,-5,2,8,19], [-19,-10,-1,6,18], [-21,-12,-4,4,18], [-23,-13,-5,3,19], [-24,-12,-3,6,22], [-27,-14,-5,6,20], [-28,-15,-5,4,20], [-29,-13,-3,6,23], [-32,-14,-3,8,24]],
		[[-13,-6,-1,7,16], [-13,-4,0,9,16], [-10,-2,2,12,17], [-21,-10,-2,4,15], [-24,-15,-8,-2,11], [-27,-17,-10,-2,11], [-30,-19,-11,-3,13], [-32,-20,-10,-1,16], [-34,-23,-12,-1,16], [-34,-21,-11,0,17], [-35,-20,-9,0,19], [-37,-18,-4,5,21]],
	],
	[
		[[-2,3,8,15,25], [-5,2,7,14,24], [-9,1,7,14,24], [-12,-2,4,11,21], [-15,-6,1,7,19], [-17,-8,-2,5,19], [-21,-11,-4,3,19], [-26,-14,-7,2,18], [-31,-19,-10,0,16], [-36,-24,-13,-1,17], [-40,-26,-13,0,18], [-43,-28,-14,-1,13]],
		[[-2,3,7,13,24], [-6,1,6,11,21], [-11,-2,5,11,20], [-14,-5,2,8,18], [-17,-8,-2,4,16], [-21,-12,-5,1,14], [-26,-16,-9,-1,15], [-32,-20,-12,-3,15], [-36,-24,-15,-5,16], [-40,-28,-17,-4,17], [-44,-30,-18,-2,18], [-47,-31,-16,-1,18]],
	],
	[
		[[-3,1,6,12,24], [-7,0,3,11,19], [-15,-6,2,10,22], [-21,-10,-1,8,22], [-23,-9,-1,8,23], [-24,-9,1,12,27], [-31,-12,-2,10,27], [-37,-12,2,12,31], [-23,-5,2,13,28], [-39,-5,6,15,29], [-41,-8,5,18,31], [-37,-9,3,15,31]],
		[[-5,1,6,11,19], [-11,-3,2,7,17], [-20,-12,-4,5,18], [-25,-14,-6,3,18], [-27,-14,-6,4,19], [-26,-13,-4,5,20], [-28,-13,-2,10,27], [-26,-9,2,12,29], [-30,-9,-2,11,27], [-38,-9,0,12,27], [-41,-9,-1,13,27], [-40,-9,0,14,27]],
	],
	[
		[[-3,1,3,7,15], [-4,0,3,7,16], [-7,0,5,12,23], [-10,0,7,14,25], [-12,-2,5,14,28], [-15,-4,5,15,34], [-16,-4,6,19,44], [-23,-5,7,23,46], [-28,-6,5,19,46], [-27,-5,11,35,58], [-26,-5,11,26,57], [-24,-5,10,21,50]],
		[[-3,1,4,7,13], [-5,0,3,6,13], [-9,-1,3,9,18], [-13,-3,4,10,22], [-16,-5,2,10,26], [-18,-7,1,11,31], [-22,-8,2,14,39], [-27,-7,7,22,41], [-27,-7,7,23,41], [-25,-13,3,19,41], [-18,-4,7,30,46], [-18,-3,10,24,46]],
	],
	[
		[[-8,2,12,17,27], [-8,2,11,17,29], [-10,0,10,17,30], [-12,-1,11,20,34], [-12,-1,10,19,35], [-12,-1,9,18,34], [-15,-4,6,17,32], [-17,-5,4,14,27], [-21,-7,2,11,24], [-21,-8,1,10,25], [-22,-9,1,10,26], [-26,-12,-1,7,26]],
		[[-8,0,6,15,26], [-8,0,6,15,26], [-11,-2,4,12,26], [-15,-2,5,12,25], [-16,-5,3,13,27], [-20,-9,1,11,28], [-23,-13,-3,8,27], [-28,-15,-5,6,24], [-29,-16,-5,6,21], [-28,-16,-6,6,20], [-31,-16,-4,5,22], [-32,-17,-4,4,23]],
	],
];

// How much farther from the catcher his man is h tenths on (h <= 4), ft:
// catcher class c, `to` tenths before the throw (1..REC_FROM), d ft from
// him, at draw u.
export const recBy = (
	c: number,
	to: number,
	d: number,
	u: number,
	h: number,
): number => {
	const row = REC_TAB[c]![to > 2 ? 0 : 1]!;
	const g = Math.min(row.length - 1, Math.max(0, d / 2));
	const g0 = Math.min(row.length - 2, Math.floor(g));
	const q = Math.min(4, Math.max(0, (u - 0.1) / 0.2));
	const q0 = Math.min(3, Math.floor(q));
	const at = (v: number[]) => v[q0]! + (v[q0 + 1]! - v[q0]!) * (q - q0);
	const a = at(row[g0]!);
	return ((a + (at(row[g0 + 1]!) - a) * (g - g0)) / 10) * (h / 4);
};
