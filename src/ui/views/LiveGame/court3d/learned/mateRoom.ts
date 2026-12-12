// ROOM FOR THE MAN WITH IT: a mate off the ball keeps as far from the man
// with the ball as NBA mates did (see engine.ts). Each mate has his own
// draw u (kept a while, as the man on a shooter's is: closeouts.ts) and
// stays no nearer the man with it 0.4 s on than the u-th share of NBA
// mates were, by how near the rim he has it - pulled in no further than
// MATE_CAP ft. On its own the mover let mates hang on him: with the ball
// 8-15 ft from the rim a mate was within 8 ft of him 28% of the time (NBA
// 12%), stood behind him on his own side of the floor - two defenders on
// him, the lane shut - where NBA mates had gone to the far side.
//
// Fitted on the 15 SportVU training games of 2015-16 (167,892 mate-tenths
// of set half court, the man with it 8-22 ft from the rim). Not the man
// setting a screen, the man a pass is planned to, nor the shooter on his
// way to his spot: they have somewhere to be.
//
// A mate the play has carried inside his floor - the man with it come at
// him, a cut past him - is kept from going any nearer, not sent back out
// to it within the 0.4 s: NBA mates 8 ft from the man with it were a
// median 0.2-1.2 ft farther 0.4 s on, p90 3.3-4.0 ft (15 training games),
// and the floor had them 4-5 ft out (p90 4.5-6.4), then the mover drew
// them back in: free mates within 12 ft of him turned 90 degrees+ on 2.3%
// of their looks, 0.5% without the floor - the spring behind out-and-back
// runs near the ball (off-ball 0.82 a man-minute vs NBA 0.41). Kept no
// nearer than now, 0.5%; mates within 8 ft of him 7 -> 11% (NBA 8),
// 8-15 ft from the rim; whole games, off-ball out-and-back runs 0.89 ->
// 0.67 a man-minute with A SCREEN IS SET (engine.ts).

// (How hard he is kept to it.)
export const MATE_W = 8;
// (Which table, by how far the man with it is from the rim: from the
// first, ft, to the second, then on to MATE_RIM_MAX. Nearer in than the
// first the mover's own mates were near enough NBA ones - a big at the
// rim beside a man finishing - and kept off they leave him too alone.)
export const MATE_RIM = [8, 15];
export const MATE_RIM_MAX = 22;
// (No floor past this, ft: farther out the mover plays as NBA mates did.)
export const MATE_CAP = 12;
export const mateClass = (r: number): number => (r < MATE_RIM[1]! ? 0 : 1);

// MATE_FLOOR[r][q]: rim class r (8-15, 15-22 ft), how far from the man
// with it the 5q-th percentile of NBA mates were (q 0..20), ft, at most
// MATE_CAP.
// prettier-ignore
export const MATE_FLOOR: number[][] = [
	[0, 9.4, 11.7, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12],
	[0, 7.7, 10.7, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12],
];

// The floor for a mate at draw u (0..1), rim class r, ft.
export const mateFloor = (r: number, u: number): number => {
	const row = MATE_FLOOR[r]!;
	const q = Math.min(row.length - 1, Math.max(0, u * (row.length - 1)));
	const q0 = Math.min(row.length - 2, Math.floor(q));
	return row[q0]! + (row[q0 + 1]! - row[q0]!) * (q - q0);
};
