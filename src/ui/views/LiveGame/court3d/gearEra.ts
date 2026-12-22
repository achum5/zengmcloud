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

export type GearPiece = "sleeve" | "tights" | "wrist" | "knee" | "tee";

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
	// A T-shirt under the jersey, its sleeves showing: a few big men of the
	// late eighties and the nineties, then nobody, and 9 in a hundred in the
	// games counted.
	tee: [
		[1984, 0],
		[1988, 0.02],
		[1996, 0.02],
		[1999, 0],
		[2025, 0],
		[2027, 0.09],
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

// HOW HIGH THE SOCKS CAME, their top above the floor, of a man's height
// (his ankle is at about 0.05 of it, the bottom of his knee at 0.26): a crew
// sock's is what the body is painted with if nothing is said.
export const SOCK_TOP = {
	low: 0.09,
	crew: 0.115,
	mid: 0.17,
	long: 0.21,
	high: 0.24,
} as const;
// The height to pick nearest how high a man's come (a crew sock's, if it is
// not said).
export const nearestSock = (
	top: number = SOCK_TOP.crew,
): keyof typeof SOCK_TOP => {
	let best: keyof typeof SOCK_TOP = "crew";
	for (const [height, at] of Object.entries(SOCK_TOP) as [
		keyof typeof SOCK_TOP,
		number,
	][]) {
		if (Math.abs(at - top) < Math.abs(SOCK_TOP[best] - top)) {
			best = height;
		}
	}
	return best;
};
// The season's own height, everybody's - the tube socks of 1968-82 to under
// the knee, mid-calf through the eighties, pushed down low in the nineties,
// a crew sock since.
const SOCKS: Curve = [
	[1960, 0.15],
	[1967, 0.16],
	[1969, SOCK_TOP.high],
	[1981, SOCK_TOP.high],
	[1984, SOCK_TOP.mid],
	[1989, 0.14],
	[1992, 0.1],
	[2004, 0.1],
	[2007, SOCK_TOP.crew],
];
export const sockTopFor = (season: number | undefined): number =>
	at(SOCKS, season);
// Of the players in the tube-sock years, those with theirs pushed down to
// mid-calf; and since, of the players with no tights on, those with theirs
// pulled up - a few in the 2000s, 12 of the 53 in the games counted.
const SOCKS_DOWN = 0.25;
const SOCKS_UP: Curve = [
	[2004, 0],
	[2007, 0.05],
	[2014, 0.05],
	[2020, 0.12],
	[2027, 0.23],
];
export const socksUpShare = (season: number | undefined): number =>
	at(SOCKS_UP, season);
export const socksDownShare = (season: number | undefined): number => {
	const top = sockTopFor(season);
	return top > SOCK_TOP.long ? SOCKS_DOWN : 0;
};
// Stripes round the top of the socks: most teams' from 1968 to the early
// eighties, nobody's after.
const STRIPES: Curve = [
	[1967, 0],
	[1969, 0.65],
	[1980, 0.65],
	[1985, 0],
];
export const sockStripeShare = (season: number | undefined): number =>
	at(STRIPES, season);

// THE CUT OF THE SHOES: canvas high-tops until leather came in through the
// seventies; leather high-tops through the eighties and nineties, with low
// ones beside them in the seventies; mid cuts from the late eighties; low
// cuts on more and more players since 2008-09, most of them now. (What is
// left over of each year is the mid cut.)
export type ShoeCut = "canvas" | "high" | "mid" | "low";
const CUTS: Record<"canvas" | "high" | "low", Curve> = {
	canvas: [
		[1969, 1],
		[1973, 0.5],
		[1978, 0],
	],
	high: [
		[1969, 0],
		[1973, 0.25],
		[1978, 0.6],
		[1985, 0.85],
		[1990, 0.8],
		[1998, 0.5],
		[2008, 0.35],
		[2014, 0.15],
		[2027, 0.08],
	],
	low: [
		[1969, 0],
		[1973, 0.25],
		[1978, 0.4],
		[1985, 0.1],
		[1990, 0.03],
		[2008, 0.05],
		[2014, 0.35],
		[2020, 0.5],
		[2027, 0.55],
	],
};
// His shoes' cut that season, from a habit of his (0 - 1).
export const shoeCutFor = (
	habit: number,
	season: number | undefined,
): ShoeCut => {
	const canvas = at(CUTS.canvas, season);
	const high = at(CUTS.high, season);
	const low = at(CUTS.low, season);
	return habit < canvas
		? "canvas"
		: habit < canvas + high
			? "high"
			: habit < canvas + high + low
				? "low"
				: "mid";
};
// Whether anybody wore shoes of that cut that season.
export const shoeCutWorn = (
	cut: ShoeCut,
	season: number | undefined,
): boolean => {
	const canvas = at(CUTS.canvas, season);
	const high = at(CUTS.high, season);
	const low = at(CUTS.low, season);
	const share =
		cut === "canvas"
			? canvas
			: cut === "high"
				? high
				: cut === "low"
					? low
					: 1 - canvas - high - low;
	return share > 0.001;
};

// HEADBANDS are part of a face: about one made-up face in five is drawn with
// one, in any year - as many as wore them at their height, 2002-10, and a
// few more than the 12 in a hundred of the games counted. Before them, how
// many did: nobody till the end of the sixties, a few through the seventies,
// eighties and nineties. (From the record, not film.)
const HEADBANDS: Curve = [
	[1969, 0],
	[1972, 0.03],
	[1999, 0.03],
	[2002, 0.2],
];
const FACES_WITH_ONE = 0.2;
// Whether a made-up player drawn with a headband wears it that season: all
// of them from 2002, of the earlier ones as many as makes the league's share
// right - a habit of his, like his gear.
export const headbandWorn = (
	pid: number,
	season: number | undefined,
): boolean => {
	const share = at(HEADBANDS, season) / FACES_WITH_ONE;
	return share >= 1 || gearHabit(pid, "headband", season) < share;
};

// The first season anybody wore a sleeve on his calf.
export const CALF_SLEEVES_FROM = 2008;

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

// A sleeve on a knee comes with the years: fewer of the young in one,
// twice as many of those past thirty - so many times the season's share,
// which the league as a whole about keeps (a made-up league is two thirds
// 26 or younger and an eighth past thirty; the real one older). His age
// not known: as anybody.
export const kneeAge = (age: number | undefined): number =>
	age === undefined || !Number.isFinite(age)
		? 1
		: age <= 26
			? 0.7
			: age <= 30
				? 1
				: 2;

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
