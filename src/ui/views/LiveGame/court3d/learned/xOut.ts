// THE ROTATION: with the man on a shooter about to shoot a three still far
// off him, the next nearest defender comes out at him as NBA help did (see
// engine.ts) - from 1.7 s before the release, that far from him, as far from
// him 0.4 s on (or at the release, if sooner) as NBA help in his place were,
// at his own draw among them, within CLOSE_BAND either side. On its own he
// stayed where he was: with the man on a three shooter 8 ft or more off a
// second before, NBA help came in at 5 ft/s and was within 6 ft of him at
// the release on 13% of those shots; ours came at 2 and was there on 5%.
//
// Fitted on the 15 SportVU training games of 2015-16 (threes from the half
// court, all ten in it the 3 s before; 5,486 tenths with the man on the
// shooter 8 ft or more off him). The man nearest him but the one on him, by
// the engine's own matchup (Match); his pace pooled - keyed on it, a table
// keeps a man who has not started in place, as ours were.

// (How far off the man on the shooter is, ft, for the help to go.)
export const XOUT_MU = 8;
// (Which table, by tenths before the release: up to the first, up to the
// second, up to the third.)
export const XOUT_K = [4, 9, 17];

// XOUT_TAB[k][g][q]: tenths-before class k, the help 2g ft from the shooter
// (g 0..11): how much farther from him he is 0.4 s later, tenths of a foot -
// the 10th, 30th, 50th, 70th, 90th percentiles. Gaussian kernel of 1.5 ft.
// prettier-ignore
export const XOUT_TAB: number[][][] = [
	[
		[-43,-34,-24,-12,4],
		[-43,-34,-25,-13,0],
		[-43,-34,-27,-15,-5],
		[-43,-34,-25,-14,0],
		[-42,-33,-24,-8,8],
		[-43,-33,-14,-2,10],
		[-40,-19,-4,2,12],
		[-29,-11,-3,2,12],
		[-27,-11,-3,1,10],
		[-26,-15,-6,0,7],
		[-26,-16,-9,-2,11],
		[-26,-16,-10,-1,11],
	],
	[
		[-30,-14,0,10,20],
		[-26,-10,2,13,22],
		[-24,-9,3,13,22],
		[-23,-8,5,14,25],
		[-31,-16,-5,5,22],
		[-37,-23,-10,0,17],
		[-40,-24,-10,0,16],
		[-42,-22,-8,1,14],
		[-43,-21,-9,0,14],
		[-44,-21,-10,-2,15],
		[-39,-21,-10,-3,11],
		[-34,-21,-11,-4,9],
	],
	[
		[-3,10,18,34,55],
		[1,12,18,36,57],
		[-1,10,17,36,56],
		[-7,8,18,35,53],
		[-11,5,17,31,51],
		[-16,-5,8,20,44],
		[-21,-10,1,12,30],
		[-26,-12,-2,8,21],
		[-30,-15,-5,5,18],
		[-36,-19,-9,0,17],
		[-37,-20,-10,0,15],
		[-36,-21,-10,0,14],
	],
];

// How much farther off the help is h tenths on (h <= 4), at draw u, k
// tenths before the release, d ft from the shooter, ft.
export const xOutBy = (k: number, d: number, u: number, h: number): number => {
	const row = XOUT_TAB[k <= XOUT_K[0]! ? 0 : k <= XOUT_K[1]! ? 1 : 2]!;
	const g = Math.min(row.length - 1, Math.max(0, d / 2));
	const g0 = Math.min(row.length - 2, Math.floor(g));
	const q = Math.min(4, Math.max(0, (u - 0.1) / 0.2));
	const q0 = Math.min(3, Math.floor(q));
	const at = (r: number[]) => r[q0]! + (r[q0 + 1]! - r[q0]!) * (q - q0);
	const a = at(row[g0]!);
	return ((a + (at(row[g0 + 1]!) - a) * (g - g0)) / 10) * (h / 4);
};
