// ROOM OFF THE BALL. Two mates neither of whom has it, and who are not in a
// screen together, keep apart as NBA men do. What NBA men do when they come
// by each other close is a screen, and the action planner - fitted on all of
// those - calls as many as there are. Ours came by each other close with none
// called as well: two men within 8 ft and not in a screen 25 of every 100
// tenths a man held it (878 of our plays; 19 with this), NBA 14 (81 SportVU
// games of 2015-16) - in one, 11 and 12. So over half our screens off the
// ball were two men who only happened by, which nobody with the ball looks
// for.
//
// So a man off the ball gets no nearer a mate off it over the next 0.4 s than
// the share, drawn for the two of them, of NBA pairs did who were as far
// apart and closing as fast. (Not while the ball is driven in at either's
// man: who goes in behind the help then is behindHelp.ts's, and held off his
// mates he went in less.)

// (How hard he is kept to it; past this far apart, ft, not at all.)
export const OFF_ROOM_W = 8;
export const OFF_ROOM_FAR = 12;

// (Ft apart now; ft/s farther apart over the last 0.2 s.)
const APART = [1, 3, 5, 7, 9, 11];
const OPENS = [-12.3, -6.5, -2.9, 0, 5.2];
// OFF_ROOM[d][c][q]: ft farther apart 0.4 s on - q every 10th percentile of
// them (2nd and 98th at the ends). (404,000 tenths of pairs within 14 ft,
// none in a screen off the ball within 1.5 s of then.)
// prettier-ignore
const OFF_ROOM: number[][][] = [
	[
		[-1.3, -0.3, 0.9, 1.9, 2.5, 3.1, 4, 4.5, 5.3, 6.2, 8],
		[-1.3, -0.2, 0.3, 1.2, 1.8, 2.3, 2.9, 3.4, 4.3, 5, 6.9],
		[-1.1, -0.2, 0, 0.5, 0.9, 1.3, 1.9, 2.5, 3.3, 4.1, 6],
		[0, 0, 0, 0, 0, 0, 0, 0.4, 1.3, 2.7, 4.8],
		[-0.8, 0.9, 1.3, 1.7, 2.3, 2.7, 3.3, 3.8, 4.5, 5.8, 8.2],
	],
	[
		[-2.8, -1.5, -0.6, 0.1, 0.7, 1.2, 1.9, 2.4, 3.1, 4.2, 6.4],
		[-2.1, -1.4, -0.9, -0.4, 0.1, 0.7, 1.4, 2.1, 2.8, 3.9, 5.9],
		[-1.7, -0.9, -0.5, -0.2, 0.1, 0.4, 0.8, 1.5, 2.4, 3.6, 5.4],
		[-1, -0.3, 0, 0.3, 0.5, 0.7, 1.1, 1.5, 2.3, 3.5, 5.6],
		[0, 0.7, 1.2, 1.8, 2.2, 2.7, 3.2, 3.7, 4.3, 5.3, 7.1],
	],
	[
		[-4.2, -3.3, -2.6, -2.1, -1.6, -1.1, -0.6, 0, 0.8, 1.9, 4.3],
		[-3.1, -2.3, -1.8, -1.5, -1.1, -0.7, -0.3, 0.2, 1, 2.1, 4.2],
		[-2, -1.3, -0.9, -0.6, -0.4, -0.1, 0.3, 0.7, 1.3, 2.3, 4.3],
		[-1, -0.4, -0.1, 0.2, 0.4, 0.7, 1, 1.4, 1.9, 2.7, 4.6],
		[0.1, 0.9, 1.4, 1.9, 2.3, 2.7, 3.2, 3.7, 4.3, 5.3, 7],
	],
	[
		[-5.3, -4.4, -3.8, -3.4, -3, -2.6, -2.1, -1.6, -0.9, 0.2, 2.2],
		[-3.6, -2.7, -2.2, -1.9, -1.6, -1.3, -0.9, -0.5, 0, 1, 2.9],
		[-2.1, -1.5, -1.1, -0.8, -0.6, -0.3, 0, 0.3, 0.8, 1.5, 3.3],
		[-1.1, -0.4, -0.1, 0.1, 0.4, 0.6, 0.9, 1.2, 1.6, 2.3, 4],
		[0.2, 0.9, 1.4, 1.8, 2.1, 2.5, 3, 3.4, 4.1, 5, 6.9],
	],
	[
		[-6.4, -5.2, -4.5, -4, -3.6, -3.2, -2.9, -2.4, -1.9, -1, 1],
		[-3.7, -2.9, -2.4, -2.1, -1.8, -1.5, -1.2, -0.9, -0.5, 0.3, 1.9],
		[-2.3, -1.6, -1.2, -0.9, -0.7, -0.5, -0.3, 0, 0.4, 1, 2.5],
		[-1.2, -0.5, -0.2, 0.1, 0.3, 0.5, 0.7, 1, 1.3, 1.9, 3.2],
		[0, 0.8, 1.2, 1.6, 1.9, 2.3, 2.7, 3.2, 3.8, 4.7, 6.5],
	],
	[
		[-6.9, -5.5, -4.8, -4.3, -3.9, -3.6, -3.2, -2.9, -2.4, -1.6, 0.2],
		[-4, -3.1, -2.6, -2.3, -2, -1.8, -1.5, -1.2, -0.8, -0.2, 1.2],
		[-2.4, -1.7, -1.3, -1.1, -0.8, -0.6, -0.4, -0.2, 0.1, 0.7, 1.9],
		[-1.3, -0.6, -0.3, -0.1, 0.1, 0.3, 0.5, 0.7, 1, 1.5, 2.7],
		[0, 0.7, 1.1, 1.5, 1.8, 2.1, 2.5, 3, 3.6, 4.5, 6.3],
	],
];

export const between = (at: readonly number[], x: number): [number, number] => {
	const top = at.length - 1;
	if (x <= at[0]!) {
		return [0, 0];
	}
	if (x >= at[top]!) {
		return [top - 1, 1];
	}
	let k = 0;
	while (x >= at[k + 1]!) {
		k++;
	}
	return [k, (x - at[k]!) / (at[k + 1]! - at[k]!)];
};

// The nearest one d ft from him, opening at `opens` ft/s, may be 0.4 s on, at
// draw u (0 to 1), ft.
export const offRoom = (d: number, opens: number, u: number): number => {
	const [i, a] = between(APART, d);
	const [j, b] = between(OPENS, opens);
	const top = OFF_ROOM[0]![0]!.length - 1;
	const q = Math.min(top, Math.max(0, u * top));
	const k = Math.min(top - 1, Math.floor(q));
	const at = (r: number[]) => r[k]! + (r[k + 1]! - r[k]!) * (q - k);
	const row = (r: number[][]) => at(r[j]!) * (1 - b) + at(r[j + 1]!) * b;
	return Math.max(
		0,
		d + row(OFF_ROOM[i]!) * (1 - a) + row(OFF_ROOM[i + 1]!) * a,
	);
};
