// BEATING HIS MAN TO THE RIM: the man with the ball going in for a shot at
// the rim keeps his place among NBA men doing it (SportVU, 15 training games,
// shots let go under 4 ft) by how far his own man is still in his way -
// the man's goal-side, (his man - him) along the line from him to the rim.
// NBA drivers get level with their man a second out and are by him from
// 0.7 s on (the median), a fifth of them 4 ft and more clear; left alone,
// ours ran straight at the man in front and shot with him on top.
// See engine.ts (beat) for how it is held.

// BEAT_TAB[k - 1][q]: k tenths before the release (1..30), the 5th, 10th,
// .. 95th percentile of his man's goal-side, tenths of a foot (pooled over
// the tenths either side).
// prettier-ignore
export const BEAT_TAB: number[][] = [
	[-66, -49, -39, -30, -24, -18, -13, -9, -6, -3, 0, 4, 9, 13, 16, 19, 25, 33, 51],
	[-72, -51, -40, -31, -25, -19, -14, -10, -7, -3, 0, 4, 7, 12, 16, 19, 24, 34, 52],
	[-77, -53, -42, -34, -26, -21, -16, -11, -8, -4, 0, 2, 6, 11, 15, 18, 23, 35, 53],
	[-78, -56, -44, -35, -27, -21, -15, -11, -7, -4, -1, 2, 7, 10, 14, 18, 23, 36, 52],
	[-75, -55, -42, -34, -25, -18, -13, -8, -5, -3, 1, 4, 7, 11, 14, 17, 23, 36, 52],
	[-69, -52, -41, -29, -21, -14, -10, -6, -3, -1, 2, 6, 8, 12, 15, 17, 22, 36, 52],
	[-65, -50, -38, -25, -17, -12, -7, -4, -2, 2, 5, 8, 11, 13, 16, 18, 23, 36, 51],
	[-63, -45, -34, -24, -16, -10, -5, -3, 1, 4, 7, 9, 11, 14, 17, 20, 25, 36, 52],
	[-59, -40, -30, -21, -12, -7, -3, 0, 4, 6, 9, 11, 13, 15, 19, 22, 26, 36, 50],
	[-44, -33, -24, -16, -9, -4, 0, 3, 6, 8, 11, 13, 14, 17, 20, 24, 28, 36, 50],
	[-35, -26, -20, -12, -8, -2, 1, 5, 8, 10, 13, 14, 16, 19, 21, 25, 28, 35, 46],
	[-30, -21, -14, -10, -5, -1, 3, 7, 10, 12, 15, 16, 19, 20, 23, 27, 31, 36, 52],
	[-25, -16, -12, -7, -2, 2, 5, 8, 12, 14, 16, 18, 20, 22, 25, 28, 34, 40, 53],
	[-22, -13, -7, -3, 2, 5, 8, 12, 14, 16, 18, 20, 23, 26, 29, 34, 40, 45, 62],
	[-18, -9, -3, 2, 5, 8, 11, 13, 16, 18, 20, 23, 27, 29, 33, 39, 44, 51, 74],
	[-14, -5, 0, 5, 8, 11, 13, 15, 18, 20, 23, 27, 29, 32, 36, 42, 49, 56, 73],
	[-11, -4, 3, 7, 10, 13, 15, 17, 21, 24, 27, 29, 32, 36, 40, 44, 51, 61, 79],
	[-9, 0, 4, 8, 12, 15, 17, 21, 24, 27, 29, 32, 37, 40, 43, 48, 53, 65, 81],
	[-5, 1, 6, 10, 14, 16, 20, 24, 27, 29, 32, 37, 41, 44, 47, 50, 58, 70, 88],
	[-3, 2, 8, 12, 14, 18, 22, 25, 28, 31, 35, 40, 43, 46, 50, 56, 61, 72, 92],
	[-3, 2, 8, 13, 16, 19, 23, 27, 30, 33, 37, 42, 45, 49, 53, 58, 65, 77, 93],
	[-3, 3, 7, 14, 17, 21, 25, 28, 31, 36, 40, 43, 46, 50, 54, 62, 70, 81, 98],
	[-3, 5, 8, 14, 18, 22, 27, 29, 32, 37, 42, 45, 49, 52, 58, 64, 73, 86, 103],
	[-3, 6, 9, 14, 19, 23, 26, 30, 37, 41, 45, 48, 51, 54, 58, 67, 77, 92, 111],
	[-8, 8, 11, 15, 19, 22, 27, 32, 37, 44, 47, 50, 53, 56, 61, 68, 82, 101, 119],
	[-8, 9, 13, 15, 20, 24, 27, 34, 39, 45, 48, 52, 55, 58, 65, 73, 88, 108, 129],
	[-7, 10, 13, 17, 22, 26, 30, 35, 41, 45, 50, 54, 58, 63, 68, 80, 95, 116, 137],
	[-3, 12, 14, 21, 24, 27, 32, 37, 42, 46, 53, 57, 60, 66, 72, 84, 100, 120, 147],
	[-1, 12, 15, 21, 26, 29, 33, 39, 44, 49, 56, 58, 64, 69, 79, 88, 103, 129, 154],
	[1, 13, 15, 21, 26, 29, 33, 42, 45, 50, 57, 60, 65, 70, 79, 93, 103, 131, 154],
];

// (How hard he keeps to it, as driveW keeps his way in.)
export const BEAT_W = 8;

// His place among them, 0..18, from how far in his way his man is with k
// tenths to go.
export const beatRank = (
	k: number,
	g: number,
	tab: number[][] = BEAT_TAB,
): number => {
	const row = tab[Math.min(tab.length, Math.max(1, k)) - 1]!;
	const g10 = g * 10;
	if (g10 <= row[0]!) {
		return 0;
	}
	for (let q = 1; q < row.length; q++) {
		if (g10 <= row[q]!) {
			return (
				q - 1 + (g10 - row[q - 1]!) / Math.max(1e-6, row[q]! - row[q - 1]!)
			);
		}
	}
	return row.length - 1;
};

// The most in his way his man may be at that place, tau s before the shot (ft).
export const beatAt = (
	tau: number,
	rank: number,
	tab: number[][] = BEAT_TAB,
): number => {
	const tf = Math.min(tab.length, Math.max(1, tau * 10));
	const k0 = Math.floor(tf);
	const k1 = Math.min(tab.length, k0 + 1);
	const q0 = Math.floor(rank);
	const q1 = Math.min(tab[0]!.length - 1, q0 + 1);
	const at = (row: number[]) => row[q0]! + (row[q1]! - row[q0]!) * (rank - q0);
	const a = at(tab[k0 - 1]!);
	const b = at(tab[k1 - 1]!);
	return (a + (b - a) * (tf - k0)) / 10;
};

// AND BEFORE HE HAS IT: the man he is to catch it from cutting in for it, or
// dumped off to under the rim - his man's goal-side as NBA men's are,
// shots from under 4 ft, the tenths before the shooter has it (SportVU, 15
// training games; the last two tenths, few, as the third). Without it a man
// caught it late at the rim with his man still on top of him: our finishes
// off a catch inside 0.6 s had a man within 3 ft 78% of the time, NBA 57%.
// From a second out only: further back, the NBA men not yet with it are
// as much the ones who catch it out on the floor and drive (those keep to
// BEAT_TAB once they have it). CUT_TAB[k - 1][q]: as BEAT_TAB.
// prettier-ignore
export const CUT_TAB: number[][] = [
	[-46, -34, -27, -17, -15, -13, -9, -5, -4, -2, 0, 5, 8, 12, 16, 18, 22, 26, 31],
	[-46, -34, -27, -17, -15, -13, -9, -5, -4, -2, 0, 5, 8, 12, 16, 18, 22, 26, 31],
	[-46, -34, -27, -17, -15, -13, -9, -5, -4, -2, 0, 5, 8, 12, 16, 18, 22, 26, 31],
	[-68, -47, -39, -33, -21, -15, -13, -10, -7, -4, 0, 4, 9, 13, 18, 22, 26, 38, 64],
	[-84, -60, -47, -41, -35, -29, -19, -13, -10, -6, 0, 4, 9, 14, 21, 26, 35, 51, 74],
	[-88, -69, -49, -44, -37, -30, -24, -18, -10, -6, 1, 7, 12, 20, 25, 29, 48, 61, 83],
	[-85, -71, -51, -44, -35, -30, -23, -19, -8, -3, 3, 9, 17, 24, 28, 40, 52, 68, 87],
	[-80, -66, -52, -41, -33, -28, -21, -16, -6, 0, 6, 14, 23, 28, 36, 49, 58, 74, 91],
	[-74, -60, -50, -37, -32, -25, -20, -14, -4, 0, 7, 17, 27, 35, 48, 55, 67, 79, 97],
	[-69, -57, -47, -34, -28, -21, -18, -11, -3, 2, 8, 22, 32, 44, 52, 62, 73, 84, 104],
	[-65, -53, -39, -31, -24, -17, -12, -5, 0, 6, 20, 27, 40, 51, 57, 67, 75, 87, 111],
	[-60, -46, -32, -26, -18, -12, -7, 0, 5, 13, 24, 32, 45, 52, 61, 70, 79, 87, 111],
	[-58, -42, -28, -21, -13, -8, -1, 5, 12, 19, 26, 37, 47, 53, 62, 71, 79, 87, 110],
	[-56, -37, -25, -16, -11, -5, 3, 9, 16, 23, 32, 39, 47, 53, 61, 71, 78, 88, 109],
	[-54, -34, -22, -12, -7, -1, 7, 14, 19, 27, 34, 42, 48, 54, 63, 70, 78, 89, 111],
	[-51, -31, -19, -10, -3, 2, 13, 18, 24, 31, 39, 45, 52, 60, 66, 71, 80, 96, 116],
	[-47, -29, -15, -5, -1, 5, 15, 21, 27, 35, 41, 48, 53, 63, 67, 75, 84, 101, 120],
	[-42, -21, -11, -3, 1, 8, 16, 23, 30, 38, 42, 49, 57, 64, 72, 79, 93, 103, 126],
	[-41, -15, -5, -1, 3, 12, 20, 25, 34, 39, 46, 51, 61, 67, 75, 83, 96, 107, 130],
	[-33, -10, -1, 1, 8, 16, 24, 30, 36, 41, 49, 57, 62, 73, 79, 88, 100, 112, 132],
];
