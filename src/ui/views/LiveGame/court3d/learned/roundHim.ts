// ROUND HIS MAN: what the man in front of him changes in how the man with the
// ball goes on. The likeliest next step of an NBA man with it (nextStep.ts) was
// told by how he was going alone, and with somebody in his way he goes round
// him or pulls up: by how far off that man is, and how fast he comes at him and
// by him, so much more or less on toward him, and aside (SportVU 2015-16, 81
// games; hundredths of ft/s).
const ROUND_AT = [1.5, 2.5, 3.75, 5.25, 7.5, 10];
const ROUND_TO = [-4, 0, 2, 4, 6.5, 9.5, 14];
const ROUND_ASIDE = [0, 1.5, 4, 7, 11, 16];

// How much more than going on (vx, vy) he goes, ft/s, his man at (mx, my) from
// him: [x, y], in whichever frame both are said.
export const roundHim = (
	vx: number,
	vy: number,
	mx: number,
	my: number,
): [number, number] => {
	const d = Math.hypot(mx, my);
	if (d >= 14 || d < 0.1) {
		return [0, 0];
	}
	const ux = mx / d;
	const uy = my / d;
	const to = vx * ux + vy * uy;
	const by = vx * uy - vy * ux;
	const side = by < 0 ? -1 : 1;
	const [a, aw] = between(ROUND_AT, d);
	const [b, bw] = between(ROUND_TO, to);
	const [c, cw] = between(ROUND_ASIDE, Math.abs(by));
	const at = (table: number[][][]) => {
		let v = 0;
		for (let i = 0; i < 2; i++) {
			for (let j = 0; j < 2; j++) {
				const row = table[a + i]![b + j]!;
				v +=
					(i ? aw : 1 - aw) *
					(j ? bw : 1 - bw) *
					(row[c]! * (1 - cw) + row[c + 1]! * cw);
			}
		}
		return v / 100;
	};
	const away = Math.max(0, Math.min(1, (14 - d) / 4));
	const on = at(ROUND_ON) * away;
	const off = at(ROUND_BY) * side * away;
	return [on * ux + off * uy, on * uy - off * ux];
};

const between = (a: number[], x: number): [number, number] => {
	let k = 0;
	while (k < a.length - 2 && x > a[k + 1]!) {
		k++;
	}
	const w = (x - a[k]!) / (a[k + 1]! - a[k]!);
	return [k, Math.max(0, Math.min(1, w))];
};

// prettier-ignore
export const ROUND_ON: number[][][] = [
	[
		[-4, -1, -4, -14, 1, 13],
		[-1, -12, -15, -10, 3, 12],
		[-33, -25, -28, -14, 4, 17],
		[-46, -38, -26, -14, 4, 17],
		[-56, -46, -33, -16, -4, 10],
		[-43, -38, -25, -14, -5, 0],
		[-32, -28, -23, -23, -13, -4],
	],
	[
		[8, 7, -5, 2, 11, 32],
		[1, -1, -6, -13, 14, 36],
		[-20, -10, -5, -7, 18, 31],
		[-24, -27, -14, -1, 17, 30],
		[-46, -46, -28, -3, 17, 20],
		[-43, -39, -28, -9, 14, 16],
		[-32, -28, -21, -12, -4, 5],
	],
	[
		[28, 18, 5, 4, 18, 37],
		[12, 8, 2, -4, 20, 41],
		[-17, -16, 2, 2, 20, 46],
		[-25, -21, 3, 6, 28, 48],
		[-36, -34, -15, 11, 33, 50],
		[-40, -37, -27, 5, 30, 39],
		[-30, -26, -19, -3, 11, 24],
	],
	[
		[17, 23, 9, 2, 17, 30],
		[12, 10, 4, 1, 15, 40],
		[-18, -10, -3, 4, 14, 47],
		[-22, -20, -4, 3, 20, 46],
		[-29, -24, 0, 10, 21, 56],
		[-27, -22, -6, 13, 37, 51],
		[-18, -13, -3, 12, 31, 38],
	],
	[
		[17, 18, 14, 10, 20, 33],
		[15, 12, 7, 0, 13, 34],
		[-6, 2, 3, 7, 16, 36],
		[-10, -7, -7, -1, 12, 37],
		[-17, -12, -7, -1, 16, 40],
		[-18, -18, -7, 6, 23, 38],
		[-7, -5, 0, 14, 26, 33],
	],
	[
		[25, 18, 12, 16, 22, 28],
		[16, 18, 12, 15, 22, 28],
		[3, 5, 8, 10, 21, 28],
		[-1, 2, 1, 6, 15, 29],
		[-7, -5, 1, 3, 17, 30],
		[-5, -7, 3, 6, 21, 32],
		[1, 4, 6, 12, 22, 31],
	],
];
// prettier-ignore
export const ROUND_BY: number[][][] = [
	[
		[4, 6, 11, 22, 31, 22],
		[0, -11, -8, 5, 23, 21],
		[-4, -15, 2, 5, 22, 20],
		[1, -6, 2, 6, 20, 16],
		[4, 5, 3, 12, 23, 8],
		[5, 13, 14, 20, 19, 4],
		[7, 10, 14, 20, 15, 7],
	],
	[
		[0, 2, 12, 30, 39, 26],
		[-3, -15, -10, 14, 27, 14],
		[-5, -9, 5, 21, 26, 13],
		[-2, -6, 7, 16, 19, 9],
		[3, -2, 6, 18, 14, 1],
		[1, 6, 15, 20, 14, 2],
		[8, 12, 17, 22, 14, 6],
	],
	[
		[2, -8, 6, 25, 29, 23],
		[-3, -18, -11, 24, 34, 23],
		[-2, -4, 17, 40, 30, 17],
		[-4, 9, 30, 44, 32, 11],
		[4, 14, 32, 41, 22, -1],
		[2, 11, 30, 45, 16, -4],
		[9, 16, 32, 36, 11, 2],
	],
	[
		[4, -3, -8, 10, 30, 29],
		[-3, -21, -9, 10, 27, 28],
		[-1, 5, 17, 35, 27, 21],
		[4, 9, 24, 33, 26, 17],
		[6, 18, 34, 44, 28, 11],
		[0, 12, 34, 46, 25, 9],
		[8, 18, 33, 38, 21, 11],
	],
	[
		[3, -6, -18, 0, 24, 23],
		[-2, -18, -15, -9, 11, 18],
		[2, -4, -9, 2, 19, 15],
		[-2, 0, 9, 7, 16, 17],
		[-1, 6, 24, 25, 24, 19],
		[-1, 11, 24, 29, 28, 19],
		[3, 8, 22, 26, 23, 20],
	],
	[
		[5, -1, -9, 3, 22, 19],
		[-1, -15, -17, -6, 14, 18],
		[1, -6, -8, -1, 10, 14],
		[-3, -7, -3, 7, 10, 12],
		[-3, 1, 3, 14, 17, 17],
		[-1, -3, 6, 14, 22, 22],
		[0, 1, 11, 17, 20, 21],
	],
];
