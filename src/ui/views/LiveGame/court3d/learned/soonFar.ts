// HOW FAR OFF, HOW SOON. The planner says who has it next, when and where, as a
// man gets the ball, and there it is about right. Asked again with the ball in
// his hands a while - the way to his man shut, he looks elsewhere - it still
// answers as if it were all to come: a man clean across the floor, thrown it
// now, .4 s after, as likely as one next to him. No NBA man had a mate 34 ft off
// catch it inside half a second of that; one next to him, 5 times in 100. So
// each catch goes by this too: SOON_FAR[a][c][d], in logits, a 0 as he gets it
// and 1 asked again, by how long till it (SOON_AT, tenths) and how far off the
// man is now (SOON_FT, ft) - fitted on the planner's own odds at every fourth
// tenth of 15,000 NBA touches (81 SportVU games of 2015-16; asked again, a third
// held out: .59 a time likelier). As he gets it a little less at 34 ft and more
// than it came out: played on, our mates stand farther apart than theirs.
import { between } from "./screenUse.ts";

const SOON_AT = [3, 6, 10, 16, 26, 40];
const SOON_FT = [4, 10, 16, 22, 28, 34, 42, 55];
// prettier-ignore
const SOON_FAR: number[][][] = [
	[
		[0.5, -0.3, -0.64, -0.62, -0.48, -0.37, -0.32, -0.29],
		[-0.25, 0.06, 0.11, -0.06, -0.3, -0.46, -0.55, -0.62],
		[-0.57, -0.21, 0.11, 0.09, -0.1, -0.85, -1.2, -1.3],
		[0.01, -0.05, 0, 0.01, 0, -0.6, -1.1, -1.3],
		[0.12, 0.12, 0.09, -0.14, -0.12, -0.2, -0.3, -0.45],
		[-0, 0.07, 0.05, 0.01, -0.03, -0.18, 0.06, 0.2],
	],
	[
		[-1.14, -0.94, 0.19, -2.33, -7.6, -9, -9, -9],
		[1.4, 3.17, 3.27, 2.13, -0.87, -5.02, -7.4, -7.83],
		[1.91, 3, 3.04, 2.41, 1.56, -1.26, -4.72, -7.31],
		[3.76, 3.25, 2.99, 2.67, 2.66, 2.06, -0.75, -4.74],
		[4.06, 3.35, 2.92, 2.6, 2.69, 2.71, 2.34, 0.47],
		[3.16, 2.96, 2.97, 2.98, 2.95, 2.93, 2.87, 3.08],
	],
];
// (Odds, not logits: caught c tenths on by a man ft off now.)
export const soonFar = (again: boolean, c: number, ft: number): number => {
	const by = SOON_FAR[again ? 1 : 0]!;
	const [i, a] = between(SOON_AT, c);
	const [j, e] = between(SOON_FT, ft);
	const on = (row: number[]) =>
		e > 0 ? row[j]! + (row[j + 1]! - row[j]!) * e : row[j]!;
	const v = on(by[i]!);
	return Math.exp(a > 0 ? v + (on(by[i + 1]!) - v) * a : v);
};
