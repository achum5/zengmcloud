// OFF THE MAN IT GOES TO NEXT, BEFORE THE THROW: in the 3 s before a pass
// the man on the one who is to catch it leaves him as NBA men did - most of
// all off one who shoots it straight off the pass, which is why he was open
// and why it went to him. (From 0.4 s before the throw: recover.ts.)
//
// Off NBA men who then caught and shot a three from the corner their
// defenders went from 9.0 ft 2.6 s before the throw to 14.8 at it, on the
// arc 8.8 to 14.3; off men who only moved it on, 6.5 to 8.1. Ours, who kept
// so far from the ball whoever it went to next, stood 10.7 to 11.5 off the
// first, 8.4 to 9.9, and 7.0 to 8.1: the man left alone was as often one
// who held it, with nobody on him, as the one who let it go.
//
// How much farther off he is 0.4 s on, by how far he is now - off where the
// catcher would be by then, going on as he was, which is all the engine has
// to aim at too. Fitted on 60 SportVU games of 2015-16 (set half court;
// 209,022 tenths of the next catcher's man), 21 more held out fall
// 10.1/30.7/51.1/70.4/89.6% under the 10/30/50/70/90th percentiles.

// (How hard he is kept to it: over his place off the ball, place.ts, and how
// deep he is in it, depth.ts, which are what he does whoever it goes to next.
// Kept to all three alike he had gone 3.4 ft farther off by the throw where
// they had gone 5.5. And the move he makes is put right to it, by so much at
// most, ft: nextStep.ts STEP_PUT.)
export const NEXT_W = 32;
export const NEXT_PUT = 0.6;
// (He shoots it off the pass: within so many tenths of the catch. The tracking
// calls it his .2 s late, and its men were as far off one who let it go 1.4 s
// after that, 15 ft, as off one who did at 1.)
export const NEXT_SHOOTS = 15;
// (Off a pass for the shot he has it this long, and it is this long in the
// air, tenths: when it is to be thrown, before the ball plan has got to it.)
export const NEXT_USUAL = 9;
export const NEXT_AIR = 7;
// (How much more or less than his draw he may be.)
export const NEXT_BAND = 0.1;
// (How much of his draw he keeps from one tenth to the next: NBA ones' went
// together 0.61 at 0.4 s, 0.21 at 0.8 s.)
export const NEXT_KEEP = 0.87;
// (By how long till the throw: up to each, tenths.)
export const NEXT_TO = [8, 14, 21, 30];
// (Who is to catch it: one who shoots it within a second - a three from the
// corner 0, another 1, from NEXT_CLOSE ft out or more 2, nearer in 5 - or
// one who does not, NEXT_OUT ft out or more 3, nearer in 4.)
export const NEXT_CLOSE = 14;
export const NEXT_OUT = 20;
export const NEXT_THREE = 22;
export const nextKind = (shoots: boolean, r: number, corner: boolean) =>
	shoots
		? corner
			? 0
			: r >= NEXT_THREE
				? 1
				: r >= NEXT_CLOSE
					? 2
					: 5
		: r >= NEXT_OUT
			? 3
			: 4;

// NEXT_TAB[c][k][g][q]: catcher kind c (nextKind), so long before the throw
// (k, NEXT_TO), his man 2g ft from him (g 0..11): how much farther from him
// he is 0.4 s on, tenths of a foot - the 10th, 30th, 50th, 70th, 90th
// percentiles. Gaussian kernel of 1 ft, wider where few were.
// prettier-ignore
export const NEXT_TAB: number[][][][] = [
	[
		[[-2,6,12,22,47], [-2,6,12,22,47], [-2,6,12,23,49], [-3,7,18,27,53], [-2,5,13,24,49], [-6,2,12,19,39], [-12,1,9,18,30], [-11,2,10,17,29], [-10,6,13,19,30], [-16,1,9,17,32], [-19,-6,7,19,34], [-19,-8,3,25,38]],
		[[-3,4,11,21,41], [-3,3,9,19,37], [-6,3,11,21,36], [-4,6,15,23,34], [-3,4,13,21,34], [-2,5,14,21,36], [-2,7,14,21,35], [-4,6,14,21,34], [2,11,18,25,35], [-7,8,15,23,33], [-9,1,12,20,38], [-7,2,11,23,44]],
		[[-7,1,7,14,24], [-9,0,5,13,23], [-9,1,7,16,26], [-3,5,11,19,32], [-1,8,14,21,36], [-2,8,14,21,38], [-2,6,13,21,30], [-2,2,9,18,29], [-1,5,12,21,29], [3,10,16,23,40], [1,12,18,25,44], [1,11,17,26,44]],
		[[-7,-1,5,10,20], [-7,0,5,10,18], [-8,-1,4,13,24], [-10,0,7,16,28], [-5,2,10,16,28], [-2,6,10,18,30], [-4,3,8,12,22], [-6,1,5,10,17], [-5,1,5,10,20], [-10,0,5,11,25], [-12,-1,6,12,27], [-12,-1,6,14,27]],
	],
	[
		[[-2,11,20,27,40], [-2,12,20,27,39], [-4,11,21,27,42], [-3,11,19,27,45], [-4,10,18,29,48], [-2,10,19,30,47], [-4,10,19,28,40], [-6,5,13,23,39], [-9,3,12,21,33], [-9,5,13,20,30], [-13,1,8,14,27], [-19,-6,6,11,24]],
		[[-5,3,13,20,31], [-6,3,11,18,31], [-2,9,17,25,37], [-1,11,20,29,41], [-2,10,19,27,40], [-2,11,19,25,38], [-1,11,18,25,35], [-1,8,16,24,34], [-4,5,14,23,33], [-8,8,14,23,32], [-12,8,12,22,32], [-13,4,12,22,32]],
		[[-4,2,8,14,23], [-6,2,6,13,23], [-8,1,7,14,27], [-3,4,11,18,32], [-3,4,10,17,31], [-2,5,11,17,31], [-4,4,11,19,30], [-6,3,9,18,29], [-5,2,7,13,26], [-7,2,8,13,26], [-15,0,6,13,24], [-16,-3,5,12,23]],
		[[-8,-2,1,6,13], [-8,-2,1,7,14], [-10,-2,4,9,20], [-11,-1,4,11,24], [-6,1,7,14,22], [-5,2,7,13,22], [-3,3,6,12,22], [-6,1,6,11,19], [-14,-2,4,10,18], [-24,-4,4,8,19], [-24,-13,2,7,19], [-20,-5,3,8,19]],
	],
	[
		[[-8,1,5,13,25], [-10,0,5,12,25], [-5,4,9,17,28], [-3,6,15,24,35], [-2,7,17,26,38], [-2,5,14,24,37], [-4,4,11,19,34], [-11,1,9,16,33], [-15,1,9,16,33], [-17,0,7,15,33], [-16,0,7,15,33], [-16,0,8,16,33]],
		[[-9,-1,4,8,20], [-9,-2,3,8,20], [-11,-1,8,16,29], [-7,4,13,21,32], [-5,6,15,22,33], [-6,5,13,20,31], [1,7,13,19,29], [-3,5,11,18,29], [-4,6,11,18,30], [-6,6,11,18,31], [-6,6,11,19,31], [-7,5,12,19,31]],
		[[-5,2,6,11,21], [-5,1,6,12,21], [-8,-1,5,11,24], [-9,-2,5,16,30], [-9,-1,7,15,29], [-7,1,8,16,27], [-4,4,11,19,28], [-5,2,9,20,30], [-7,1,8,19,28], [-7,1,7,18,28], [-7,1,7,18,28], [-7,1,6,18,28]],
		[[-4,1,5,9,16], [-7,-1,3,8,17], [-8,-1,4,11,21], [-8,-1,5,12,25], [-8,2,8,14,27], [-8,3,10,20,32], [-11,2,10,20,32], [-8,2,7,19,33], [-8,2,7,18,33], [-8,2,7,18,32], [-7,2,7,19,35], [-7,2,7,18,33]],
	],
	[
		[[-5,1,5,11,21], [-7,-1,4,10,20], [-9,0,7,13,24], [-10,0,7,14,25], [-11,-1,6,13,26], [-13,-3,4,13,27], [-15,-4,4,12,27], [-17,-5,2,11,27], [-18,-6,3,12,28], [-19,-6,4,14,28], [-21,-8,2,13,28], [-23,-9,-1,12,28]],
		[[-5,1,5,10,19], [-7,-1,4,9,19], [-10,-2,5,13,25], [-11,-1,7,14,28], [-11,-1,7,15,28], [-11,-1,7,15,29], [-11,0,6,15,29], [-11,0,7,15,29], [-12,-1,7,16,29], [-13,-2,7,16,28], [-14,-1,6,15,27], [-16,-2,5,13,24]],
		[[-4,1,5,9,18], [-7,-1,3,8,18], [-10,-2,4,11,22], [-11,-1,5,13,25], [-10,-1,6,13,25], [-9,0,5,12,25], [-10,0,5,12,24], [-11,-1,6,12,25], [-11,-1,5,12,23], [-13,-2,4,12,25], [-20,-4,4,13,27], [-27,-5,1,15,29]],
		[[-5,0,4,8,17], [-7,-1,3,8,17], [-9,-2,4,10,21], [-9,-1,5,11,22], [-9,-1,4,11,22], [-8,-1,4,11,21], [-9,-1,4,10,21], [-11,-1,4,9,20], [-10,-2,3,9,18], [-14,-5,0,6,15], [-26,-9,-6,-1,11], [-25,-11,-4,-1,7]],
	],
	[
		[[-5,-1,3,7,15], [-8,-2,1,5,14], [-11,-3,2,9,22], [-12,-2,6,15,30], [-15,-2,7,16,30], [-16,-3,6,15,30], [-22,-5,5,14,29], [-30,-11,3,14,30], [-38,-13,0,12,29], [-39,-16,-5,5,28], [-42,-18,-5,4,28], [-42,-18,-4,5,33]],
		[[-5,-1,3,7,15], [-8,-2,2,6,16], [-12,-3,4,11,24], [-12,0,8,17,29], [-11,1,9,18,29], [-12,0,8,16,29], [-14,-3,6,16,29], [-22,-7,3,13,28], [-27,-9,2,12,28], [-27,-4,2,9,26], [-34,-15,-3,9,35], [-34,-18,-4,7,26]],
		[[-4,0,4,8,16], [-7,-1,2,7,16], [-10,-3,3,10,21], [-12,-3,4,12,24], [-14,-3,6,14,27], [-15,-2,7,15,28], [-14,-2,6,13,27], [-16,-2,7,14,26], [-13,1,7,14,25], [-10,2,8,12,25], [-10,1,8,11,29], [-15,1,8,15,33]],
		[[-5,0,3,8,16], [-7,-1,2,7,15], [-11,-2,3,8,19], [-12,-3,4,10,21], [-13,-4,2,10,23], [-13,-5,2,9,22], [-12,-3,4,12,24], [-9,1,8,13,24], [-6,0,7,13,24], [-14,-3,3,11,24], [-13,-5,4,12,37], [-14,-6,5,13,38]],
	],
	[
		[[-5,0,6,11,19], [-8,-1,4,10,24], [-8,1,8,19,32], [-11,0,7,16,28], [-15,-2,5,13,26], [-20,-5,3,12,24], [-20,-7,3,12,27], [-25,-8,2,12,32], [-25,-7,3,17,33], [-25,-8,3,20,33], [-25,-9,3,16,32], [-25,-9,3,15,31]],
		[[-5,1,5,11,19], [-7,0,7,12,22], [-11,1,10,17,27], [-10,1,10,17,29], [-12,0,7,16,29], [-16,0,8,16,28], [-29,-6,5,14,25], [-37,-11,2,10,25], [-39,-15,-2,8,21], [-42,-14,-1,9,27], [-42,-13,1,11,31], [-39,-11,2,12,34]],
		[[-5,1,6,10,19], [-9,0,5,10,20], [-10,-1,6,13,23], [-7,2,10,15,26], [-6,3,9,16,27], [-9,2,8,17,29], [-15,-1,5,13,28], [-22,-5,5,11,25], [-24,-6,5,11,30], [-23,-7,4,10,30], [-26,-9,2,9,28], [-26,-9,2,9,26]],
		[[-7,0,4,7,24], [-6,0,3,7,20], [-10,0,5,10,21], [-11,1,6,12,22], [-8,1,8,14,23], [-10,-4,5,14,21], [-7,0,5,13,18], [-6,1,7,12,17], [-7,2,7,12,17], [-7,1,7,12,21], [-8,1,7,13,23], [-8,2,8,13,23]],
	],
];

// How much farther from him his man is 0.4 s on, ft: catcher kind c, `to`
// tenths before the throw, d ft from him, at draw u.
export const nextBy = (c: number, to: number, d: number, u: number): number => {
	let k = 0;
	while (k < NEXT_TO.length - 1 && to > NEXT_TO[k]!) {
		k++;
	}
	const row = NEXT_TAB[c]![k]!;
	const g = Math.min(row.length - 1, Math.max(0, d / 2));
	const g0 = Math.min(row.length - 2, Math.floor(g));
	const q = Math.min(4, Math.max(0, (u - 0.1) / 0.2));
	const q0 = Math.min(3, Math.floor(q));
	const at = (v: number[]) => v[q0]! + (v[q0 + 1]! - v[q0]!) * (q - q0);
	const a = at(row[g0]!);
	return (a + (at(row[g0 + 1]!) - a) * (g - g0)) / 10;
};

// NEXT_AT[c][k][q]: and how far off him he was then, tenths of a foot - his
// own place among them (as far out of it as he is: place.ts), so many steps
// each a little short do not leave him near.
// prettier-ignore
export const NEXT_AT: number[][][] = [
	[[89,123,150,177,213], [71,110,139,165,201], [55,94,122,144,178], [45,81,105,130,156]],
	[[80,119,144,168,203], [62,100,126,152,191], [39,80,108,133,166], [35,72,98,120,151]],
	[[44,79,102,121,145], [28,62,85,107,133], [28,50,71,94,121], [21,47,65,85,116]],
	[[38,69,94,123,166], [30,63,90,119,161], [27,57,85,113,151], [27,56,82,108,144]],
	[[16,30,51,80,115], [17,30,53,79,114], [19,33,52,75,114], [19,35,53,74,111]],
	[[31,60,77,93,123], [32,58,75,95,124], [28,54,74,93,128], [26,49,68,88,129]],
];
export const nextAt = (c: number, to: number, u: number): number => {
	let k = 0;
	while (k < NEXT_TO.length - 1 && to > NEXT_TO[k]!) {
		k++;
	}
	const v = NEXT_AT[c]![k]!;
	const q = Math.min(4, Math.max(0, (u - 0.1) / 0.2));
	const q0 = Math.min(3, Math.floor(q));
	return (v[q0]! + (v[q0 + 1]! - v[q0]!) * (q - q0)) / 10;
};
// (Short of it, or past it: no faster there than this share of them went.)
export const NEXT_PACE = 0.8;

// And how many times as far out of his place off the ball (place.ts) he may
// be: at the 50th, 70th, 90th and 97th percentiles of NBA ones alike.
// (By NEXT_TO; the first for one who shoots it at once.)
export const NEXT_PLACE = [
	[1.45, 1.2, 1.1, 1],
	[1.17, 1.07, 1.04, 1],
];
export const nextPlace = (shoots: boolean, to: number): number => {
	if (to > NEXT_TO.at(-1)!) {
		return 1;
	}
	let k = 0;
	while (to > NEXT_TO[k]!) {
		k++;
	}
	return NEXT_PLACE[shoots ? 0 : 1]![k]!;
};
