// THE ROTATION BEHIND THE HELP: a man off the ball whose own defender has
// gone to help - within ROT_HELP ft of the man with it, ROT_OPEN ft or more
// off his own - is taken by the nearest other defender (not his, not the man
// on the ball), as far from him 0.4 s on as NBA defenders in his place were
// (see engine.ts), at his own draw among them.
//
// On its own nobody took him. The help came as NBA help did - 90 drives in
// 100 had a second defender within 6 ft of the driver (NBA 90) - but the
// helpers' bands (helpRoom.ts) only keep each man so far from the ball, and
// the others left the man the help had left: with the ball coming in and
// the nearest other defender 8-12 ft off him, NBA ones were a median 0.7 ft
// nearer him 0.4 s on (a tenth of them 3.9 ft nearer), ours 0.6 ft farther.
// 1 s after the help came another defender was within 6 ft of the helper's
// man on 44 drives in 100 (37 as it came: the rotation), ours 29 (39).
//
// Fitted on 102 SportVU games of 2015-16 (set half court, the man with it
// under 30 ft out and holding it the 0.4 s; 95,622 tenths); 5 more held out
// fall 8.3/28.8/49.3/69.6/89.9% under the 10/30/50/70/90th percentiles. The
// defender who goes is by how far he is from his own man - one on his man
// stays nearer him, one already off his man goes - and the open man in from
// the arc or out past it. His pace is pooled, as the X-out's is (xOut.ts):
// keyed on it, the table keeps a man who has not started where he is.

// (His own defender this near the man with it, ft, and this far off him.)
export const ROT_HELP = 8;
export const ROT_OPEN = 8;
// (The defender who goes: how far from his own man, ft - classes.)
export const ROT_OWN = [4, 8, 12];
// (The open man out past the arc from this far from the rim, ft.)
export const ROT_ARC = 24;
// (How much of his draw he keeps from one decision to the next, 0.2 s on:
// NBA ones' places among each other went together 0.76 at 0.4 s, 0.40 at
// 0.8 s.)
export const ROT_KEEP = 0.87;

// ROT_TAB[r][o][g][q]: the nearest other defender's own man class r
// (ROT_OWN), the open man in or out o, the defender 2g ft from him (g 0..11):
// how much farther from him he is 0.4 s on, tenths of a foot - the 10th,
// 30th, 50th, 70th, 90th percentiles. Gaussian kernel of 1.5 ft.
// prettier-ignore
export const ROT_TAB: number[][][][] = [
	[
		[
			[-3,4,9,20,41],
			[-9,1,9,21,42],
			[-19,-4,6,19,39],
			[-23,-8,4,16,37],
			[-26,-10,2,16,37],
			[-28,-13,0,16,35],
			[-29,-12,3,15,33],
			[-29,-9,3,12,29],
			[-26,-9,2,11,24],
			[-24,-8,0,8,21],
			[-22,-9,-1,6,17],
			[-21,-10,-3,5,15],
		],
		[
			[5,20,26,37,51],
			[1,14,25,34,52],
			[-22,1,16,30,53],
			[-23,-5,10,23,53],
			[-20,-6,5,16,48],
			[-24,-10,2,12,37],
			[-26,-12,4,13,31],
			[-21,-5,6,15,31],
			[-19,-4,5,13,30],
			[-19,-5,4,11,25],
			[-20,-6,2,10,22],
			[-20,-6,1,9,20],
		],
	],
	[
		[
			[-8,0,7,15,29],
			[-10,-1,7,17,32],
			[-16,-3,6,19,35],
			[-24,-7,4,17,35],
			[-29,-11,1,14,31],
			[-32,-13,1,13,28],
			[-32,-13,1,11,27],
			[-31,-11,1,10,26],
			[-29,-10,0,9,22],
			[-27,-9,0,8,20],
			[-24,-8,0,8,18],
			[-23,-10,-2,6,16],
		],
		[
			[2,21,23,25,28],
			[2,17,23,27,35],
			[-19,7,15,23,35],
			[-27,1,10,18,32],
			[-24,-4,6,15,30],
			[-22,-5,4,14,29],
			[-22,-5,3,12,27],
			[-23,-6,3,11,25],
			[-23,-7,2,11,23],
			[-23,-8,1,10,22],
			[-23,-8,0,8,20],
			[-23,-9,-1,7,19],
		],
	],
	[
		[
			[-7,1,6,13,28],
			[-12,-1,6,14,32],
			[-20,-6,4,15,33],
			[-29,-12,0,13,32],
			[-35,-18,-3,10,27],
			[-38,-21,-5,7,24],
			[-40,-21,-5,6,22],
			[-40,-19,-5,5,19],
			[-38,-16,-5,4,17],
			[-34,-15,-4,5,17],
			[-29,-13,-3,5,17],
			[-27,-12,-4,4,14],
		],
		[
			[-10,1,4,6,35],
			[-13,-3,3,8,35],
			[-21,-3,8,14,33],
			[-25,-3,7,14,27],
			[-29,-7,2,11,24],
			[-30,-8,1,10,22],
			[-23,-7,2,9,21],
			[-21,-7,1,8,18],
			[-22,-8,0,6,16],
			[-23,-9,-1,5,16],
			[-23,-9,-2,5,15],
			[-23,-10,-3,4,15],
		],
	],
	[
		[
			[-7,-1,3,9,23],
			[-13,-3,2,10,26],
			[-23,-9,0,9,27],
			[-32,-18,-5,7,26],
			[-38,-24,-9,5,23],
			[-42,-27,-11,3,21],
			[-44,-26,-11,2,20],
			[-44,-25,-10,3,19],
			[-43,-22,-9,3,18],
			[-39,-18,-6,4,17],
			[-32,-14,-4,4,17],
			[-28,-13,-5,2,17],
		],
		[
			[-8,4,11,28,33],
			[-13,-3,6,13,34],
			[-16,-7,1,11,33],
			[-23,-10,-1,11,25],
			[-29,-11,-2,8,22],
			[-31,-10,-1,7,20],
			[-30,-10,-1,7,20],
			[-28,-10,-1,6,19],
			[-27,-10,-1,6,17],
			[-26,-10,-2,5,16],
			[-26,-11,-3,4,16],
			[-26,-12,-4,3,15],
		],
	],
];

// How much farther from the open man the nearest other defender is h tenths
// on (h <= 4), ft: his own man oFt away, the open man rFt from the rim, him
// d ft from the open man, at draw u.
export const rotBy = (
	oFt: number,
	rFt: number,
	d: number,
	u: number,
	h: number,
): number => {
	let r = 0;
	while (r < ROT_OWN.length && oFt >= ROT_OWN[r]!) {
		r++;
	}
	const row = ROT_TAB[r]![rFt >= ROT_ARC ? 1 : 0]!;
	const g = Math.min(row.length - 1, Math.max(0, d / 2));
	const g0 = Math.min(row.length - 2, Math.floor(g));
	const q = Math.min(4, Math.max(0, (u - 0.1) / 0.2));
	const q0 = Math.min(3, Math.floor(q));
	const at = (v: number[]) => v[q0]! + (v[q0 + 1]! - v[q0]!) * (q - q0);
	const a = at(row[g0]!);
	return ((a + (at(row[g0 + 1]!) - a) * (g - g0)) / 10) * (h / 4);
};
