// WHAT HE CAN DO WITH IT, by his ratings as they stand now: nothing about him is
// kept from one game to the next, no kinds of player, and nothing here knows
// what league it is.
//
// HIS OWN WAY IN. A man who drives and shoots close in is so far from where he
// lets it go so long before. NBA men differ in it far more than in how they
// step: given the ground left, the time left and the pace they are at, big men
// and guards took the next 0.2 s alike. What sets them apart is how much ground
// they ask of themselves in the time. Two seconds before he shoots a slow big
// man is 13 ft from there (1 in 20 are 23), a wing 19, a quick guard 21: he
// goes from close by, or goes early, and never needs a guard's pace. Ours all
// went from about 17 ft, so a slow center had to come down the lane like a
// guard, and a guard hardly had to run.
//
// And who is far out for his size stays so: his place among men like him 0.2 s
// on was 0.99 of what it was. So a man has a place among them, z, that comes
// from where he is and wanders a little, and it says where he is next. That is
// the chance in it: now and then a slow big man does go from 25 ft.
//
// Fitted on 81 SportVU games of 2015-16, half-court touches that ended in his
// shot inside 14 ft: ft to where he let it go, WAY_AT s before, at WAY_Z of the
// men, for one rated 50 all round (WAY_FT), and for 50 points more of height,
// speed and dribbling. (Speed as fitted, times 1.7: real men the same height are
// that much farther apart than their ratings of that season say, and here it is
// the rating that says who is quick.)

const WAY_AT = [0.2, 0.4, 0.6, 0.8, 1, 1.2, 1.6, 2, 2.4, 2.8, 3.4, 4];
const WAY_Z = [-1.88, -1.28, -0.67, 0, 0.67, 1.28, 1.88];
const WAY_FT = [
	[0.4, 0.7, 1.2, 1.7, 2.3, 2.7, 3],
	[1, 1.6, 2.6, 3.8, 4.9, 5.6, 6.2],
	[1.6, 2.7, 4.4, 6.1, 7.7, 8.7, 9.7],
	[2.1, 4, 6.2, 8.5, 10.5, 11.8, 13.2],
	[2.8, 5.3, 8.3, 10.9, 13.1, 14.9, 17.2],
	[3.7, 6.2, 9.9, 13.1, 15.3, 17.2, 20.4],
	[5.3, 8.6, 12.4, 16.2, 18.8, 21.1, 24.3],
	[6.9, 10, 14, 17.6, 20.8, 23.5, 26.2],
	[7.3, 10.8, 14.5, 18.6, 22, 24.9, 28.7],
	[7.6, 10.9, 14.6, 19.3, 22.7, 25.8, 28.3],
	[7.3, 11.3, 15, 19.5, 23.4, 27.8, 30.3],
	[7.7, 11.1, 16.3, 19.8, 23.7, 27.8, 32.7],
];
const WAY_HGT = [
	[-0.2, -0.3, -0.5, -0.5, -0.3, -0.3, -0.3],
	[-0.9, -1.1, -1.3, -1.1, -0.7, -0.7, -0.9],
	[-1.3, -2.2, -2.5, -1.8, -1.1, -1.1, -1.6],
	[-1.8, -3.6, -3.9, -2.7, -1.6, -1.6, -2.4],
	[-3, -5.3, -5.3, -3.6, -2.3, -2.1, -2.8],
	[-5.1, -7.4, -7.1, -5, -3.5, -3.5, -4.4],
	[-7.6, -10.1, -9.5, -7.2, -5.7, -5.5, -6.6],
	[-10.3, -12.3, -11.9, -9.9, -8, -7.1, -7.6],
	[-12.6, -13.7, -13.7, -12.4, -10.4, -9, -9.4],
	[-13.3, -15, -15.3, -14.4, -12.7, -11.5, -11.8],
	[-12.1, -16, -17, -16.1, -14.7, -13.4, -12.5],
	[-10.6, -15.4, -18.4, -18.1, -16.8, -15.4, -12.1],
];
const WAY_SPD = [
	[0, 0, 0.2, 0.4, 0.3, 0.2, 0.3],
	[0.3, 0.2, 0.5, 0.8, 0.9, 0.7, 0.8],
	[0.9, 0.6, 0.9, 1.4, 1.5, 1.3, 1.5],
	[0.6, 1.2, 1.7, 2.1, 2.1, 2.1, 2.8],
	[0, 1.6, 2.4, 2.5, 2.4, 2.7, 4.4],
	[0, 2, 3, 2.9, 2.5, 2.6, 4.5],
	[0.4, 3, 3.9, 3.5, 2.7, 2.3, 3.3],
	[3.4, 4.7, 4.9, 4.1, 3.2, 2.8, 2.7],
	[5.7, 6.7, 6.2, 4.7, 3.9, 3.3, 2.2],
	[6.2, 7.7, 7.6, 6.4, 5.3, 4, 1.7],
	[4.5, 6, 7.5, 7.8, 7.1, 5.7, 2.2],
	[4.2, 3.3, 4.8, 6.9, 7.9, 7.8, 3.8],
];
const WAY_DRB = [
	[0, 0.1, 0.1, 0.2, 0.2, 0.2, 0.2],
	[0, 0.2, 0.2, 0.2, 0.3, 0.3, 0.1],
	[0.1, 0.1, 0.1, 0.2, 0.3, 0.4, 0.2],
	[0.5, -0.2, -0.2, 0.1, 0.3, 0.4, 0.2],
	[0.5, -0.6, -0.5, 0.1, 0.6, 0.7, 0.4],
	[-0.7, -1.3, -0.9, 0, 0.8, 1.1, 0.6],
	[-3.2, -2.6, -1.6, -0.2, 1.1, 1.6, 1],
	[-6, -3.7, -1.9, -0.1, 1.6, 2.5, 1.8],
	[-7.6, -4.3, -2, 0, 2.2, 3.7, 3],
	[-7.3, -4.6, -2.3, -0.2, 2.4, 4.1, 4.6],
	[-5.2, -3.9, -2.3, -0.3, 2, 3, 3.1],
	[-3, -1.7, -1.5, -0.4, 1.7, 1.1, -2.2],
];

// (Out of so much, he makes up his mind to go from this far off, s before.)
export const OWN_WAY_FROM = 8;
export const OWN_WAY_SET = 0.8;
// (The last of it is his layup's, or the net's: no more said of it, s.)
export const OWN_WAY_LAST = 0.3;
// (How much of where he happens to be is in what he sets his mind on, the rest
// his own chance.)
export const OWN_WAY_MIND = 0.2;
// (He goes as fast as has him there so much later, s: so much of it each 0.2 s,
// so far at most, ft.)
export const OWN_WAY_ON = 0.4;
export const OWN_WAY_HOLD = 1;
export const OWN_WAY_MOST = 2;
// (Farther out than he meant, he hurries only so much more: a man who is late
// for his own way in is late, he finds no other man's pace.)
export const OWN_WAY_HURRY = 0.5;
// (Inside this, ft from the rim, he shoots off his way in; and he was so far
// out with it.)
export const OWN_WAY_SHOT = 14;
export const OWN_WAY_OUT = 16;

export type Limits = {
	// (His ratings, 50 at 0 and 100 at 1.)
	hgt: number;
	spd: number;
	drb: number;
	// (How quick he is with it next to other NBA men, in their spread, his size
	// and his speed together: 0, as quick as most.)
	quick: number;
	// (How sharply he changes his pace or his way next to the net's man: 1, all
	// he is asked.)
	turn: number;
};

// HOW QUICK HE IS WITH IT. NBA men went over 12 ft/s with it inside 22 ft 4% of
// the time they had it there (slow big men), 18 (wings) and 24 (guards), and
// ours all did about 12. It is his size as much as his legs. So each step he
// draws among NBA men's (nextStep.ts) comes from so much farther up or down
// them, OWN_QUICK of his spread.
const QUICK_HGT = -1.95;
const QUICK_SPD = 2.2;
// (At a screen or off one, off a handoff: each look goes on from how he has been
// going, so less of it.)
export const OWN_QUICK_AT = 0.24;
export const OWN_QUICK = 0.32;

// HOW SHARPLY HE CHANGES IT. At the same pace a big man with the ball changes
// how fast or which way he goes about .7 as hard as a guard does (three times
// in four under 10 ft/s/s where a guard's are under 14.5, 81 SportVU games).
// Ours all did it as guards do, 13 and 14.5. Mostly his size.
const TURN = { all: -0.1, hgt: -0.5, spd: 0.1, least: 0.6, most: 1.05 };
const turnOf = (hgt: number, spd: number): number =>
	Math.max(
		TURN.least,
		Math.min(
			TURN.most,
			Math.exp(TURN.all + (TURN.hgt * (hgt - 50) + TURN.spd * (spd - 50)) / 50),
		),
	);

export const limitsOf = (hgt: number, spd: number, drb: number): Limits => ({
	turn: turnOf(hgt, spd),
	hgt: (hgt - 50) / 50,
	spd: (spd - 50) / 50,
	drb: (drb - 50) / 50,
	quick: (QUICK_HGT * (hgt - 50) + QUICK_SPD * (spd - 50)) / 50,
});

// (So far off where he lets it go, ft, at each WAY_Z, `left` s before.)
const row = new Float64Array(WAY_Z.length);
const wayRow = (who: Limits, left: number): Float64Array => {
	let k = 0;
	while (k < WAY_AT.length - 2 && left > WAY_AT[k + 1]!) {
		k++;
	}
	const w = Math.max(
		0,
		Math.min(1, (left - WAY_AT[k]!) / (WAY_AT[k + 1]! - WAY_AT[k]!)),
	);
	const near = Math.min(1, left / WAY_AT[0]!);
	for (let q = 0; q < row.length; q++) {
		const at = (n: number) =>
			WAY_FT[n]![q]! +
			who.hgt * WAY_HGT[n]![q]! +
			who.spd * WAY_SPD[n]![q]! +
			who.drb * WAY_DRB[n]![q]!;
		const ft = near * (at(k) * (1 - w) + at(k + 1) * w);
		row[q] = Math.max(ft, q === 0 ? 0.2 * near : row[q - 1]! + 0.2 * near);
	}
	return row;
};

// His place among men like him, so far off with so long left. (Past the ends,
// on as the last two have it.)
export const placeOnWay = (who: Limits, left: number, ft: number): number => {
	const at = wayRow(who, left);
	let q = 0;
	while (q < at.length - 2 && ft > at[q + 1]!) {
		q++;
	}
	return (
		WAY_Z[q]! +
		((ft - at[q]!) * (WAY_Z[q + 1]! - WAY_Z[q]!)) / (at[q + 1]! - at[q]!)
	);
};

// How far off a man with that place is, ft.
export const wayAt = (who: Limits, left: number, z: number): number => {
	const at = wayRow(who, left);
	let q = 0;
	while (q < at.length - 2 && z > WAY_Z[q + 1]!) {
		q++;
	}
	return Math.max(
		0,
		at[q]! +
			((z - WAY_Z[q]!) * (at[q + 1]! - at[q]!)) / (WAY_Z[q + 1]! - WAY_Z[q]!),
	);
};

// How long before his shot he has to go from so far off, s, not to have more to
// run than SOONEST_Z of them did: as long as the table goes at the most.
const SOONEST_Z = 1.28;
export const waySoonest = (who: Limits, ft: number): number => {
	let was = 0;
	let wasFt = 0;
	for (const left of WAY_AT) {
		const at = wayAt(who, left, SOONEST_Z);
		if (at >= ft) {
			return was + ((left - was) * (ft - wasFt)) / Math.max(0.1, at - wasFt);
		}
		was = left;
		wasFt = Math.max(wasFt, at);
	}
	return was;
};
