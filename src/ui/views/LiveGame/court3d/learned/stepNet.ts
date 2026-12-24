// A STEP LEARNED FROM NBA MEN: how a man goes over his next 0.2 s, ft/s, from
// how things stand between him and the men he minds - a straight line through
// what he sees, and a few bends in it. Said along the way to the rim and across
// it, the side of the other man always the same one, so that left and right
// are one thing.
//
// Not learned a step at a time: fitted so, each step is off by a little, each
// a little its own way, and a second on he is nowhere NBA men were. Each was
// run on from its own steps for seconds, and learned by where that had him.

export type StepNet = {
	// (Of what he sees, in and across, and by itself last.)
	on: number[][];
	// (Each bend: so much of what he sees, and by itself last; over 0, it adds
	// so much, in and across.)
	sees: number[][];
	does: number[][];
};

const seen = new Float64Array(37);
let many = 0;
let ex = 0;
let ey = 0;
let side = 1;

// He looks: the way to the rim from the man all is measured from, and
// where the man is whose side is always the same.
export const looks = (
	rimX: number,
	rimY: number,
	x: number,
	y: number,
): number => {
	const r = Math.max(0.5, Math.hypot(rimX, rimY));
	ex = rimX / r;
	ey = rimY / r;
	side = ex * y - ey * x >= 0 ? 1 : -1;
	many = 0;
	return r;
};
export const sees = (v: number): void => {
	seen[many++] = v;
};
// (Along the way to the rim, and across it; to so much either way.)
export const seesWay = (x: number, y: number, most = Infinity): void => {
	seen[many++] = Math.max(-most, Math.min(most, x * ex + y * ey));
	seen[many++] = Math.max(-most, Math.min(most, (ex * y - ey * x) * side));
};
// (His side of the floor, ft from the middle.)
export const seesWide = (y: number): void => {
	seen[many++] = y * side * (ex > 0 ? 1 : -1);
};

const sum = (row: number[]): number => {
	let v = row[many]!;
	for (let k = 0; k < many; k++) {
		v += row[k]! * seen[k]!;
	}
	return v;
};

// So he goes, ft/s, so far off the likeliest in and across.
export const goes = (
	{ on, sees, does }: StepNet,
	offIn: number,
	offAcross: number,
): [number, number] => {
	let into = sum(on[0]!) + offIn;
	let across = sum(on[1]!) + offAcross;
	for (let k = 0; k < sees.length; k++) {
		const v = sum(sees[k]!);
		if (v > 0) {
			into += v * does[0]![k]!;
			across += v * does[1]![k]!;
		}
	}
	across *= side;
	return [into * ex - across * ey, into * ey + across * ex];
};
