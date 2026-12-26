// THE MAN WHO GAVE IT UP goes on. An NBA man who has thrown it is off on his
// way: 12 ft along it by the next pass 3 to 5 s on, and seldom has it straight
// back - 8 in 100 passes within .8 s went to the man it came from, 11 at 1.4 s.
// Nothing told ours who had thrown it to whom: the formation laid him 3 ft along
// his way, as often behind him as ahead, and the planner gave it back 28 in 100
// and 30. So he hung on by the man he gave it to, within 12 ft of him 3 s on one
// time in three, NBA men one in ten. (2,102 trips of 81 SportVU games of
// 2015-16, played on from their starts.)
import { between } from "./screenUse.ts";

// BACK_AGAIN: how many times as likely as the planner says he is to have it
// back, by how long the man he gave it to has had it when he does (BACK_AT, s).
const BACK_AT = [0.5, 1, 1.4, 1.8, 2.5, 3.5, 5];
const BACK_AGAIN = [0.06, 0.15, 0.16, 0.38, 0.42, 0.8, 0.7];
export const backAgain = (s: number): number => {
	const [i, a] = between(BACK_AT, s);
	return a > 0
		? BACK_AGAIN[i]! + (BACK_AGAIN[i + 1]! - BACK_AGAIN[i]!) * a
		: BACK_AGAIN[i]!;
};

// And one of the rest has it then instead, not he keeps it longer: how many times
// as likely each of them is, by when (`dt`'s 0.2 s bins) - so that somebody has it
// by any time as often as the planner had it. `pick` and `dt` are its logits, who
// and when, `gave` the man who gave it up.
const OTHERS_MOST = 3;
export const othersThen = (
	pick: ArrayLike<number>,
	dt: readonly ArrayLike<number>[],
	gave: number,
): Float64Array => {
	const n = dt[gave]!.length;
	const all = new Float64Array(n);
	const his = new Float64Array(n);
	for (const [k, row] of dt.entries()) {
		let top = -Infinity;
		for (let b = 0; b < n; b++) {
			top = Math.max(top, row[b]!);
		}
		let sum = 0;
		for (let b = 0; b < n; b++) {
			sum += Math.exp(row[b]! - top);
		}
		const w = Math.exp(pick[k]!) / sum;
		for (let b = 0; b < n; b++) {
			const p = w * Math.exp(row[b]! - top);
			all[b] = all[b]! + p;
			if (k === gave) {
				his[b] = p;
			}
		}
	}
	return all.map((p, b) => {
		const rest = p - his[b]!;
		return rest > 0
			? Math.min(
					OTHERS_MOST,
					1 + (his[b]! * (1 - backAgain((2 * b + 1) / 10))) / rest,
				)
			: 1;
	});
};

// GAVE_ON[t][d]: what laying him d ft on along the way he is going is worth
// over any other mate (oneWay.ts FORM_WAY, the same steps and times, all paces one), logits.
// prettier-ignore
export const GAVE_ON: number[][][] = [
	[[-0.84, -0.9, -1.05, -0.76, 0, 0.24, -0.11, -0.25, -0.04, 0.13, 0.17, 0.18, 0.18]],
	[[-1.11, -0.81, -0.59, -0.3, 0, 0.18, 0.34, 0.55, 0.79, 0.86, 0.64, 0.34, 0.15]],
	[[-1.17, -0.48, -0.08, -0.05, 0, 0.13, 0.26, 0.45, 0.73, 0.93, 0.96, 0.91, 0.86]],
	[[-0.51, -0.22, 0.06, 0.04, 0, 0.14, 0.34, 0.5, 0.56, 0.67, 0.83, 1.05, 1.34]],
];
