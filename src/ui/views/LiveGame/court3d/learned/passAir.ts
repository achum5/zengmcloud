// HOW HARD A PASS IS THROWN - and so how long it is in the air, and how far
// it rises on its way. A ball thrown from one man's hands to another's goes
// under gravity, so its time in the air is all there is to its arc: it rises
// GRAVITY T^2 / 8 over the straight line between the two. A fifth too long
// in the air and it climbs near half as high again - a zipped pass is a lob.
//
// NBA, 10 SportVU games, 2015-16, the ball 25 times a second: 4,255 passes
// in live play, each by its own speed across the floor through the middle of
// its way, by how far apart the two men are (middle to middle). A pass 20 ft
// across goes 34 ft a second, is in the air 0.4 s and rises 8 inches: on a
// line, from his chest to the other man's. Only 14 in 100 get up over 7.5 ft
// from any lower than a man's chin.
//
// Their speeds (ft/s), at LENS ft apart (columns), the slowest 5% of them to
// the quickest (rows, as QS) - quantile regressions, bent at 22 ft.
const LENS = [6, 10, 14, 18, 22, 28, 36, 50] as const;
const QS = [0.05, 0.15, 0.25, 0.5, 0.75, 0.85, 0.95] as const;
type Speeds = readonly (readonly number[])[];
// Straight to him.
const FLAT: Speeds = [
	[9.6, 14.4, 19.2, 24, 28.7, 32.4, 37.2, 45.6],
	[11, 16.3, 21.6, 26.9, 32.1, 35.4, 39.7, 47.3],
	[12, 17.6, 23.1, 28.7, 34.3, 37.2, 41.1, 48],
	[14.5, 20.3, 26, 31.7, 37.5, 40.4, 44.4, 51.3],
	[17.7, 23.3, 29, 34.6, 40.3, 43.7, 48.4, 56.4],
	[19.2, 24.8, 30.4, 36, 41.6, 45.3, 50.3, 58.9],
	[22.8, 28.1, 33.4, 38.7, 44, 47.7, 52.6, 61.3],
];
// Up over the top (the ball up past 7.5 ft): thrown on a line as well, out of
// his hands up over his head, down to the other man's - not floated.
const OVER: Speeds = [
	[10.6, 13.3, 16, 18.7, 21.5, 24.3, 28, 34.6],
	[11.8, 15.2, 18.7, 22.1, 25.6, 28, 31.3, 37.1],
	[12.8, 16.8, 20.8, 24.8, 28.8, 30.8, 33.5, 38.2],
	[16.8, 21, 25.1, 29.3, 33.5, 35.5, 38.2, 43],
	[20.2, 24.4, 28.6, 32.8, 37.1, 39, 41.6, 46.1],
	[21.7, 26, 30.3, 34.6, 38.9, 40.8, 43.4, 47.9],
	[26.3, 30.1, 33.9, 37.8, 41.6, 43.6, 46.2, 50.8],
];
// Off the floor (463 of them, hand to hand, its bounce and all).
const BOUNCED: Speeds = [
	[11.2, 12.2, 13.2, 14.3, 15.3, 16.9, 18.9, 22.6],
	[12.5, 14.1, 15.7, 17.2, 18.8, 21, 23.8, 28.9],
	[13.8, 15.6, 17.3, 19, 20.8, 22.3, 24.4, 29],
	[16.4, 18.4, 20.4, 22.4, 24.5, 25.1, 26.5, 30],
	[19, 21.5, 23.9, 26.3, 28.8, 29.5, 30.5, 33],
	[21.5, 23.6, 25.7, 27.8, 29.8, 31.9, 34.6, 39.4],
	[25.2, 27.6, 29.9, 32.2, 34.6, 36.7, 39.6, 44.7],
];
// Nobody within this far of its way (ft), it is thrown that much easier; and
// somebody, that much harder (ft/s).
const OPEN_FROM = 8;
const OPEN = -1.4;
const NEAR = 1.1;
// The best passers' throws come from the quick end of all that, the worst's
// from the slow end: this much of it his, the rest as it falls.
const HIS = 0.35;

export type Thrown = "straight" | "over" | "bounce";

// Where `x` is in a list going up: between which two of it, and how far from
// the one to the other (either end, for past it).
export const place = (list: readonly number[], x: number) => {
	let i = 0;
	while (i < list.length - 2 && x >= list[i + 1]!) {
		i++;
	}
	return {
		i,
		f: Math.min(1, Math.max(0, (x - list[i]!) / (list[i + 1]! - list[i]!))),
	};
};
// How fast a pass goes across the floor (ft/s) between two men `apart` ft
// from each other, thrown `how`; `u` a roll (0 to 1: the slowest of them to
// the quickest); `near` how near a defender comes to its way (ft).
export const passSpeed = (
	how: Thrown,
	apart: number,
	u: number,
	near = Infinity,
): number => {
	const rows = how === "over" ? OVER : how === "bounce" ? BOUNCED : FLAT;
	const x = place(LENS, apart);
	const q = place(QS, u);
	const at = (row: readonly number[]) =>
		row[x.i]! + (row[x.i + 1]! - row[x.i]!) * x.f;
	const v = at(rows[q.i]!) + (at(rows[q.i + 1]!) - at(rows[q.i]!)) * q.f;
	return how === "straight" ? v + (near < OPEN_FROM ? NEAR : OPEN) : v;
};
// His roll of it: as it falls (`u`, 0 to 1), and by how good a passer he is
// (`skill`, 0 to 1, if the game has it).
export const passRoll = (u: number, skill: number | undefined): number =>
	skill === undefined ? u : u * (1 - HIS) + skill * HIS;
// It leaves his hands out in front of him, and is taken out in front of the
// other man: this much less far to go than from the one's middle to the
// other's (ft), as far as the ball really goes between our men's hands. (4.7
// of it taken off, when it was 3, had a pass of 12 ft there a quarter too
// fast and too flat: 31 ft a second through the middle of its way, NBA 26.)
const REACH = 3.1;
const REACH_SHARE = 0.34;
export const passReach = (apart: number): number =>
	Math.min(REACH, apart * REACH_SHARE);
// (Thrown hard, of all those that far: see passRoll.)
export const QUICK_PASS = 0.85;
// No pass is in the air less than this (ms).
export const PASS_AIR_LEAST = 200;
// How long it is in the air (ms).
export const passAirMs = (
	how: Thrown,
	apart: number,
	u: number,
	near = Infinity,
): number =>
	Math.max(
		PASS_AIR_LEAST,
		((apart - passReach(apart)) / passSpeed(how, apart, u, near)) * 1000,
	);
