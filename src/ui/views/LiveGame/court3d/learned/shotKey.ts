import { between } from "./screenUse.ts";

// THE MAN WHO IS TO SHOOT IT, NEAR WHERE HE WILL. While a mate has it he is one
// of the five laid out for the next catch, and nothing in that knew the shot was
// his: 1.3 to 2 s before a three he was 13 ft off the spot he took it from, NBA
// shooters 5, and had it still to make up at a run as the ball came to him.
//
// So each place is as likely as the rest has it times how much likelier NBA men
// were that far from where they shot it, that long before (10,239 catches by a
// mate, 81 SportVU games; the log of theirs over ours, a round at a time on
// 2,088 trips from the starts NBA teams had). Fit it again when the formation's
// other tables change.

// (A three, or nearer in: ft from the rim.)
export const SHOT_KEY_THREE = 22;
// (Seconds from that catch to the shot, and ft off his spot.)
const KEY_LEFT = [1, 1.65, 2.5, 3.75, 5.75, 9];
const KEY_OFF = [0, 2, 4, 6.5, 9.5, 13, 17.5, 23, 30];
// (From nearer in, a three; then by the time, by how far off.)
export const SHOT_KEY: number[][][] = [
	[
		[1.17, 3.73, 1.23, 0.2, -0.33, -1.2, -3.51, -5.0, -5.0],
		[4.28, 2.85, 1.45, 0.44, -0.43, -0.75, -0.52, -1.8, -4.7],
		[3.48, 1.24, 2.01, 0.72, 0.03, -0.05, -0.07, -1.28, -4.08],
		[-1.07, 1.17, 0.67, 0.85, 0.7, -0.16, -0.05, -0.29, -1.72],
		[2.27, 1.31, 0.11, 0.71, 0.18, 0.35, 0.2, -0.45, -1.12],
		[1.17, 0.64, 1.16, 0.45, -0.23, -0.14, 0.15, -0.18, -0.44],
	],
	[
		[4.57, 3.18, -0.52, -2.43, -2.37, -5.0, -5.0, -5.0, -5.0],
		[2.17, 3.15, 1.0, 0.09, -1.41, -1.98, -2.37, -4.36, -5.0],
		[0.31, 0.42, 0.25, 0.64, 0.27, 0.02, -0.12, -0.08, -3.92],
		[-2.27, -0.03, 0.24, 0.3, -0.13, 0.26, 0.6, -0.05, -1.53],
		[-2.64, -1.73, -0.23, 0.26, 0.33, 0.13, 0.62, 0.27, -1.03],
		[-2.4, -1.18, -0.26, 0.16, -0.16, 0.01, 0.39, 0.67, -0.69],
	],
];

// How much likelier than the rest has it (log), by how far off his spot it is,
// `left` s before he shoots it.
export const shotKey = (
	table: number[][][],
	three: boolean,
	left: number,
): ((off: number) => number) => {
	const by = table[three ? 1 : 0]!;
	const [i, a] = between(KEY_LEFT, left);
	const row = by[i]!.map((v, k) => (a > 0 ? v + (by[i + 1]![k]! - v) * a : v));
	return (off) => {
		const [j, e] = between(KEY_OFF, off);
		return e > 0 ? row[j]! + (row[j + 1]! - row[j]!) * e : row[j]!;
	};
};

// AND THE BALL ON THE OTHER SIDE OF IT MEANWHILE. Whoever caught it on the way to
// a three, ours had it by the man who was to shoot: 5 s before it 23 ft from
// where he would, NBA mates 26, and only half as often behind the middle from
// him. With the ball there his own man need not leave him to help, and never had
// to come back out. So a mate catches it a place as much likelier as NBA mates
// did that far from where the three was to come from, that long before (1,800
// catches of 59 SportVU games over ours; the log of it).
const MATE_LEFT = [1.8, 3, 4.75, 7.5, 11];
const MATE_OFF = [4, 9, 14, 19, 24, 30, 37, 45];
export const MATE_HAS: number[][] = [
	[-1.51, -1.28, -0.07, 0.56, 0.47, 0.21, -0.25, -0.64],
	[-0.72, -0.57, -0.15, 0.15, 0.24, 0.13, 0.22, -0.01],
	[-0.71, -0.34, -0.24, -0.07, 0.05, 0.04, 0.34, 0.3],
	[-0.86, -0.19, -0.02, 0.04, 0.1, 0.18, 0.23, -0.04],
	[-0.6, 0.11, 0.43, 0.18, -0.17, -0.07, 0.1, -0.02],
];
export const mateHas = (
	table: number[][],
	left: number,
	off: number,
): number => {
	const [i, a] = between(MATE_LEFT, left);
	const [j, b] = between(MATE_OFF, off);
	const at = (row: number[]) =>
		b > 0 ? row[j]! + (row[j + 1]! - row[j]!) * b : row[j]!;
	return a > 0
		? at(table[i]!) + (at(table[i + 1]!) - at(table[i]!)) * a
		: at(table[i]!);
};
