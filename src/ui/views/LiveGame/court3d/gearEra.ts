// WHAT GEAR WAS WORN WHEN, season by season (the year a season ends): how
// many players in a hundred wore each piece, like the shorts' lengths in
// shortsEra.ts. Between two of the years here, the way from one to the next.
//
// Today's are counted: 95 players in five games of one night (the NBA's
// recap of Nov 28 2026, every player cut out of its frames) - tights down
// both legs 35 in a hundred and down one 12, a sleeve on an arm 17, a
// wristband 21, a pad or sleeve on a knee and nothing else 4. The years
// before are from the record - the first arm sleeve in 2000-01, tights asked
// off for 2006-07 and back as leg sleeves in the 2010s, the padded sleeves
// of 2009-16, the knee pads of the sixties and seventies - until there is
// film of them to count.

export type GearPiece = "sleeve" | "tights" | "wrist" | "knee";

type Curve = readonly (readonly [number, number])[];

const SHARE: Record<GearPiece, Curve> = {
	sleeve: [
		[2000, 0],
		[2001, 0.02],
		[2004, 0.06],
		[2008, 0.12],
		[2012, 0.22],
		[2016, 0.25],
		[2021, 0.19],
		[2027, 0.17],
	],
	tights: [
		[2005, 0],
		[2006, 0.05],
		[2007, 0.01],
		[2011, 0.03],
		[2015, 0.14],
		[2019, 0.3],
		[2023, 0.42],
		[2027, 0.47],
	],
	wrist: [
		[1969, 0],
		[1973, 0.1],
		[1980, 0.18],
		[1992, 0.2],
		[2001, 0.32],
		[2007, 0.34],
		[2013, 0.24],
		[2020, 0.2],
		[2027, 0.21],
	],
	// (Of the players with a leg bare to put one on.)
	knee: [
		[1955, 0.04],
		[1965, 0.12],
		[1978, 0.12],
		[1986, 0.06],
		[2007, 0.07],
		[2010, 0.14],
		[2014, 0.24],
		[2018, 0.15],
		[2022, 0.08],
		[2027, 0.07],
	],
};

// Of the players in tights, those with them down one leg only: a look of
// the last few years.
const ONE_LEG: Curve = [
	[2017, 0.04],
	[2020, 0.2],
	[2027, 0.25],
];

// The last season there is anything to go by: a season with no year, or one
// still to come, is dressed as this one.
export const GEAR_NOW = 2027;

// The first season a whole team's gear was one color (the league's rule):
// before it, each player's his own.
export const TEAM_GEAR_FROM = 2014;

const at = (curve: Curve, season: number | undefined): number => {
	const s =
		season === undefined || !Number.isFinite(season)
			? GEAR_NOW
			: Math.min(season, GEAR_NOW);
	const first = curve[0]!;
	if (s <= first[0]) {
		return first[1];
	}
	for (let i = 1; i < curve.length; i++) {
		const [y1, v1] = curve[i]!;
		if (s <= y1) {
			const [y0, v0] = curve[i - 1]!;
			return v0 + ((v1 - v0) * (s - y0)) / (y1 - y0);
		}
	}
	return curve.at(-1)![1];
};

// How many players in a hundred wore it that season (0 - 1).
export const gearShare = (
	piece: GearPiece,
	season: number | undefined,
): number => at(SHARE[piece], season);

export const oneLegShare = (season: number | undefined): number =>
	at(ONE_LEG, season);

// Whether anybody wore it then (the Gear form says so of a pick nobody did).
export const gearWorn = (
	piece: GearPiece,
	season: number | undefined,
): boolean => gearShare(piece, season) > 0;

// A number 0 - 1 from a name, the same every time.
const roll = (seed: string): number => {
	let h = 2166136261;
	for (let i = 0; i < seed.length; i += 1) {
		h ^= seed.charCodeAt(i);
		h = Math.imul(h, 16777619);
	}
	h = Math.imul(h ^ (h >>> 16), 0x7feb352d);
	h = Math.imul(h ^ (h >>> 15), 0x846ca68b);
	return ((h ^ (h >>> 16)) >>> 0) / 4294967296;
};

// A HABIT OF HIS: a number 0 - 1 he keeps for years. He wears a piece in a
// season when his habit for it is under how common the piece then was - so
// he keeps it from one season to the next, takes it up as it catches on and
// drops it as it goes out - and about one season in ten he changes his mind:
// a new number from then on. Worked out from who he is and the season alone,
// the same on every device, nothing kept.
const CHANGES = 0.1;
const BACK = 30;
export const gearHabit = (
	pid: number,
	piece: string,
	season: number | undefined,
): number => {
	const s = Math.round(
		season === undefined || !Number.isFinite(season) ? GEAR_NOW : season,
	);
	for (let y = s; y > s - BACK; y--) {
		if (roll(`gear-change|${pid}|${piece}|${y}`) < CHANGES) {
			return roll(`gear-habit|${pid}|${piece}|${y}`);
		}
	}
	return roll(`gear-habit|${pid}|${piece}`);
};

// Something about him that never changes (which arm, which leg, a color):
// a number 0 - 1.
export const gearTrait = (pid: number, what: string): number =>
	roll(`gear-trait|${pid}|${what}`);

// Something a whole team has in common in a season (the color of its gear,
// its socks, its shoes): a number 0 - 1, the same for everybody in that
// uniform.
export const teamTrait = (
	team: string,
	what: string,
	season?: number,
): number => roll(`gear-team|${team}|${what}|${season ?? ""}`);
