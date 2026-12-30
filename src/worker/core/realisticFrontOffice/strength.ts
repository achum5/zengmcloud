import {
	synergyCompositeRating,
	synergySkillCounts,
	synergyTotalOf,
	type SynergyCompositeRating,
} from "../GameSim.basketball/synergy.ts";
import ovr from "../player/ovr.ts";
import pos from "../player/pos.basketball.ts";
import {
	IMPACT_RATINGS,
	shotWeight,
	type ImpactRatings,
} from "./playerImpact.ts";

// HOW GOOD A ROSTER IS, in points per game against an average team.
//
// Fit on this game's own sim, on whole games only (src/test/impact):
//
//   - Swap tests: a player dropped into one rotation spot of a team, with that
//     spot's place in the pecking order, played against the whole league
//     hundreds of times on the same random numbers as the team without him.
//   - Matchups: real rosters with players swapped in, each matchup played 40
//     times.
//
// Stint regressions were tried first and undersold stars by a third - the sim
// sends the benches out in blowouts, so bench lineups collect blowout margins.
//
// A player is two numbers, both from his full ratings: what he adds whatever
// his share of the ball (defense, rebounding, ...), and what his offense is
// worth at a full share. On the floor the sim hands the shot to one of the
// five in proportion to usage to the 1.25 power, so a scorer is worth his
// offense times his share - and two stars dilute each other. That is what
// makes talent add up to less than the sum of its parts: summing single-player
// swap values over a roster overstates the gaps between teams by about 40%.
// Lineup synergy is added on top, and once the ratings are known a season's
// box score adds nothing.
//
// A roster is its players in the order the sim plays them - by valueNoPot,
// which is what its substitutions rank on - each with his place's minutes and
// the share of the ball he can expect alongside whoever usually shares the
// floor with him. Empty places are filled with what a team can always get for
// the minimum, so a roster is never worth more for being short.
//
// Against fresh matchups it misses the true margin by 1.25 points a game where
// stock's spread misses by 2.16, and it predicts single swaps about as well as
// a model fit on swaps alone. First version: fit under the owner's league
// settings on five host teams' swaps; the mass-sim model replaces it.

const MODEL = {
	// Points a game, per full game on the floor, whatever his share of the ball.
	roleFree: {
		ovr: [-2.4452, 5.4354, -1.4085],
		linear: {
			hgt: -0.564,
			stre: 2.5267,
			spd: -3.0502,
			jmp: 1.0181,
			endu: 1.7557,
			ins: 6.3739,
			dnk: -1.746,
			ft: -1.7486,
			fg: 0.2186,
			tp: -3.675,
			oiq: 4.3686,
			diq: 3.2528,
			drb: -0.0382,
			pss: 0.9701,
			reb: 0.5375,
		},
		squared: {
			hgt: 2.5175,
			stre: 1.2017,
			spd: -4.369,
			jmp: 6.205,
			endu: -2.9495,
			ins: -5.3252,
			dnk: -2.2039,
			ft: 0.7951,
			fg: 3.2995,
			tp: 9.5101,
			oiq: -0.9548,
			diq: 2.39,
			drb: 6.8471,
			pss: -1.5745,
			reb: -1.2555,
		},
	},
	// Points a game, per full game on the floor, if every shot were his.
	offense: {
		ovr: [21.5748, 38.1932, 8.2915],
		linear: {
			hgt: 36.0405,
			stre: -1.167,
			spd: 34.7166,
			jmp: -9.9785,
			endu: -17.8762,
			ins: -28.2421,
			dnk: 1.2124,
			ft: 14.9941,
			fg: -25.376,
			tp: -20.0786,
			oiq: -18.1542,
			diq: -18.7327,
			drb: 5.6905,
			pss: 23.8591,
			reb: -1.4377,
		},
		squared: {
			hgt: -7.8313,
			stre: -8.4873,
			spd: 14.7144,
			jmp: -17.3272,
			endu: 23.0884,
			ins: 21.6196,
			dnk: 21.6558,
			ft: -0.788,
			fg: 1.5602,
			tp: 2.963,
			oiq: 6.9028,
			diq: -6.3729,
			drb: -20.2046,
			pss: -13.473,
			reb: 10.3475,
		},
	},
	// Points a game per unit of pregame lineup synergy.
	synergy: 3.1245,
	home: 3.1432,
	// Points a game per unit cubed that the floor's guards, place by place
	// over the game, fall short of `need`; and its forwards (POSITIONS).
	guards: { need: 3.7, cost: 0.106 },
	forwards: { need: 2.9, cost: 0.124 },
};

// Share of the game on the floor, by place in the pecking order.
export const SLOT_MINUTES = [
	0.7619, 0.6977, 0.6552, 0.6204, 0.5825, 0.4598, 0.4015, 0.33, 0.2323, 0.1327,
	0.0638, 0.0319, 0.019, 0.0123, 0.0085,
];

// How often the man in place k is on the floor while the man in place j is.
const TOGETHER = [
	[
		1, 0.715, 0.668, 0.629, 0.586, 0.424, 0.357, 0.28, 0.183, 0.094, 0.039,
		0.015, 0.006, 0.002, 0.001,
	],
	[
		0.78, 1, 0.673, 0.636, 0.593, 0.402, 0.333, 0.258, 0.169, 0.09, 0.038,
		0.016, 0.007, 0.003, 0.001,
	],
	[
		0.775, 0.716, 1, 0.641, 0.599, 0.383, 0.316, 0.245, 0.166, 0.09, 0.039,
		0.016, 0.007, 0.003, 0.002,
	],
	[
		0.772, 0.715, 0.677, 1, 0.605, 0.365, 0.301, 0.241, 0.164, 0.089, 0.039,
		0.017, 0.008, 0.004, 0.002,
	],
	[
		0.766, 0.71, 0.674, 0.645, 1, 0.349, 0.295, 0.236, 0.164, 0.089, 0.039,
		0.017, 0.009, 0.004, 0.002,
	],
	[
		0.702, 0.609, 0.546, 0.494, 0.442, 1, 0.434, 0.341, 0.221, 0.115, 0.05,
		0.022, 0.011, 0.006, 0.003,
	],
	[
		0.679, 0.58, 0.517, 0.467, 0.428, 0.498, 1, 0.362, 0.236, 0.124, 0.055,
		0.025, 0.013, 0.007, 0.004,
	],
	[
		0.646, 0.547, 0.488, 0.453, 0.417, 0.475, 0.439, 1, 0.264, 0.141, 0.063,
		0.029, 0.016, 0.009, 0.006,
	],
	[
		0.599, 0.509, 0.469, 0.438, 0.41, 0.438, 0.407, 0.374, 1, 0.18, 0.083, 0.04,
		0.022, 0.013, 0.009,
	],
	[
		0.542, 0.472, 0.444, 0.418, 0.39, 0.399, 0.376, 0.351, 0.315, 1, 0.132,
		0.066, 0.038, 0.024, 0.016,
	],
	[
		0.468, 0.421, 0.399, 0.382, 0.357, 0.363, 0.346, 0.328, 0.305, 0.275, 1,
		0.139, 0.085, 0.056, 0.036,
	],
	[
		0.368, 0.343, 0.335, 0.326, 0.314, 0.324, 0.315, 0.304, 0.292, 0.277, 0.279,
		1, 0.2, 0.138, 0.092,
	],
	[
		0.253, 0.254, 0.262, 0.263, 0.268, 0.279, 0.278, 0.281, 0.272, 0.27, 0.289,
		0.339, 1, 0.292, 0.201,
	],
	[
		0.15, 0.158, 0.179, 0.194, 0.208, 0.225, 0.239, 0.255, 0.254, 0.258, 0.293,
		0.359, 0.451, 1, 0.385,
	],
	[
		0.082, 0.093, 0.12, 0.144, 0.163, 0.186, 0.208, 0.226, 0.237, 0.244, 0.271,
		0.346, 0.445, 0.553, 1,
	],
];

export type ValueRatings = ImpactRatings & { ovr: number };

// What a roster needs to know about a player.
export type PlayerLine = {
	roleFree: number;
	offense: number;
	// usage ** 1.25, what the sim hands the ball out by.
	usage: number;
	synergy: SynergyCompositeRating;
	// What he counts for toward the guards and the forwards the sim keeps on
	// the floor (see POSITIONS).
	guard: number;
	forward: number;
};

// THE FLOOR'S POSITIONS. The sim starts 2 guards and 2 forwards or centers,
// and won't sub a man in if that leaves fewer than 2 guards (unless one is a
// PG) or fewer than 2 forwards (unless one is a C) on the floor, short of a
// man about to drop - so a PG counts as two guards and a C as two forwards.
// A roster whose minutes, place by place, hold too few of either plays its
// scrubs and its tired starters in their place.
//
// Fit on the positions lab (src/test/impact/positions.test.ts): every team
// of random-players leagues with its best guards swapped for forwards and
// centers of the same value and the other way round, against the rest of the
// league on the same random numbers. In those leagues a quarter of rosters are
// short of guards, and the model without this missed by up to 5 points a game.
export const guardWeight = (position: string) =>
	position === "PG" ? 2 : position.includes("G") ? 1 : 0;
export const forwardWeight = (position: string) =>
	position === "C" ? 2 : position.includes("F") ? 1 : 0;

// THE FIT'S SUPPORT. Each rating's range among the players the model was
// fit on: random players' leagues, the 1st to 99th percentile of 2,400
// players in five (src/test/impact/ratingRange.test.ts), out of 100. Its
// squared terms say how a rating's worth bends within that range; past it
// they only guess, and real players' leagues go well past it - League 34
// to 93 three-point, 100 field goal and 100 endurance, where the fit saw 77.
// Past the range each rating's curve carries on straight, at its slope at
// the edge: on 1,320 removals and swaps in Leagues 11 and 34, 3% off the
// model's error past the sim's noise, in each league and kind of change.
const FIT_SUPPORT: Record<(typeof IMPACT_RATINGS)[number], [number, number]> = {
	hgt: [0.18, 0.79],
	stre: [0.26, 0.77],
	spd: [0.19, 0.86],
	jmp: [0.11, 0.84],
	endu: [0.15, 0.77],
	ins: [0.16, 0.77],
	dnk: [0.2, 0.79],
	ft: [0.18, 0.78],
	fg: [0.17, 0.77],
	tp: [0.18, 0.77],
	oiq: [0.21, 0.75],
	diq: [0.2, 0.77],
	drb: [0.31, 0.83],
	pss: [0.28, 0.84],
	reb: [0.28, 0.81],
};

const evaluate = (
	coefficients: {
		ovr: readonly number[];
		linear: Record<string, number>;
		squared: Record<string, number>;
	},
	ratings: ValueRatings,
) => {
	const o = Math.min(95, Math.max(25, ratings.ovr)) / 100;
	let value =
		coefficients.ovr[0]! * o +
		coefficients.ovr[1]! * o * o +
		coefficients.ovr[2]! * o * o * o;
	for (const key of IMPACT_RATINGS) {
		const r = ratings[key] / 100;
		const linear = coefficients.linear[key]!;
		const squared = coefficients.squared[key]!;
		const [lo, hi] = strengthSettings.supportTails
			? FIT_SUPPORT[key]
			: [-Infinity, Infinity];
		// Past what the fit saw, its curve carried on straight.
		const edge = r > hi ? hi : r < lo ? lo : r;
		value += linear * r + squared * (edge * edge + 2 * edge * (r - edge));
	}
	return value;
};

// A player's line as the fit has it: what his ratings say, believed in full.
const rawCore = (ratings: ValueRatings) => ({
	roleFree: evaluate(MODEL.roleFree, ratings),
	offense: evaluate(MODEL.offense, ratings),
	usage: shotWeight(ratings),
});

const ovrPart = (coefficients: { ovr: readonly number[] }, overall: number) => {
	const o = Math.min(95, Math.max(25, overall)) / 100;
	return (
		coefficients.ovr[0]! * o +
		coefficients.ovr[1]! * o * o +
		coefficients.ovr[2]! * o * o * o
	);
};

// What a league's players of an overall add, on average, over an even
// profile of it (typicalRatings): real players lean on what the sim rewards
// more than an even profile does - 0.5 points of value over the minimum at
// 40-45 overall, 2.3 at 55-60, 3.7 at 65-70 (2,278 players of three leagues,
// the same in each; src/test/impact/profileTarget.test.ts). Cubics in
// overall / 100.
const AVERAGE_OVER_EVEN = {
	roleFree: [-3.2366, 16.535, -21.0418, 10.6786],
	offense: [27.7455, -211.2451, 434.1934, -234.1859],
	usage: [0.1427, -0.7293, 1.1683, -0.4755],
};
const cubic = (c: readonly number[], overall: number) => {
	const o = Math.min(85, Math.max(30, overall)) / 100;
	return c[0]! + c[1]! * o + c[2]! * o * o + c[3]! * o * o * o;
};

// What an even profile's ratings make of its line past its overall's own
// part of the fit.
const evenParts = new Map<number, ReturnType<typeof rawCore>>();
const evenPart = (overall: number) => {
	const target = Math.round(overall);
	let part = evenParts.get(target);
	if (!part) {
		const raw = rawCore(typicalRatings(target));
		part = {
			roleFree: raw.roleFree - ovrPart(MODEL.roleFree, target),
			offense: raw.offense - ovrPart(MODEL.offense, target),
			usage: raw.usage,
		};
		evenParts.set(target, part);
	}
	return part;
};

// BELIEVED PROFILE. What sets a player apart from the average one of his
// overall - his shooting against his defense, his share of the shots, his
// skills - is fit on the sim, and believed in full it is overstated. On 600
// players taken off their teams in two real leagues, played in the game's
// own sim (src/test/impact: removal, swapLab, profileLab), the part of the
// change his overall explains came in as the model said (1.05 +- 0.03), the
// part from the rest of his ratings at 0.77 +- 0.04; swapping a player for
// another of his overall moved the sim 0.75 +- 0.05 points for each point
// the model said (League 34, 360 swaps). A market that picks the best-looking of thousands of deals picks
// exactly those overstatements (League 34: the Lakers gave three players
// and three firsts for a 54-overall shooter the model rated 0.6 points a
// game better than the one they gave; the sim had him 0.3 worse). So each
// player is the average line of his overall (AVERAGE_OVER_EVEN) and
// `profile` of where his own ratings part from it, in his skills as in the
// rest (lineSynergy). On 1,320 removals and swaps in Leagues 11 and 34, at
// 0.85 the model's error past the sim's own noise is 11% smaller than
// believing all of it (with FIT_SUPPORT; 3% of it that), its changes as
// big as the sim's (0.99), and a swap's 0.90 of the sim's in League 34
// (0.75 before) and 0.96 in League 11 (0.88).
const believedCore = (ratings: ValueRatings) => {
	const raw = rawCore(ratings);
	const k = strengthSettings.profile;
	if (k === 1) {
		return raw;
	}
	const overall = ratings.ovr;
	const even = evenPart(overall);
	const roleFree =
		ovrPart(MODEL.roleFree, overall) +
		even.roleFree +
		cubic(AVERAGE_OVER_EVEN.roleFree, overall);
	const offense =
		ovrPart(MODEL.offense, overall) +
		even.offense +
		cubic(AVERAGE_OVER_EVEN.offense, overall);
	const usage = even.usage + cubic(AVERAGE_OVER_EVEN.usage, overall);
	return {
		roleFree: roleFree + k * (raw.roleFree - roleFree),
		offense: offense + k * (raw.offense - offense),
		usage: usage + k * (raw.usage - usage),
	};
};

// His skills' composites, as believed: an even profile's of his overall
// (theirs on average) and `profile` of where his part from it.
export const lineSynergy = (ratings: ValueRatings): SynergyCompositeRating => {
	const raw = synergyCompositeRating(ratings as any);
	const k = strengthSettings.profile;
	if (!strengthSettings.profileSynergy || k === 1) {
		return raw;
	}
	const even = typicalSynergy(ratings.ovr);
	const out = { ...raw };
	for (const key of Object.keys(out) as (keyof SynergyCompositeRating)[]) {
		out[key] = even[key] + k * (raw[key] - even[key]);
	}
	return out;
};

// `position`: the one the game has him at, if known; otherwise where his
// ratings put him.
export const playerLine = (
	ratings: ValueRatings,
	position = pos(ratings as any),
): PlayerLine => ({
	...believedCore(ratings),
	synergy: lineSynergy(ratings),
	guard: guardWeight(position),
	forward: forwardWeight(position),
});

// The parts of his line that average over simulated careers (outlook.ts,
// lineMeasure): all but his skills, where his ratings put him.
export const lineMeasures = (ratings: ValueRatings) => {
	const core = believedCore(ratings);
	const position = pos(ratings as any);
	return [
		core.roleFree,
		core.offense,
		core.usage,
		guardWeight(position),
		forwardWeight(position),
	];
};

// A typical 43 overall, about what is always there for the minimum. A stand-in
// until free agency's real supply is modelled.
export const REPLACEMENT_RATINGS: ValueRatings = {
	hgt: 47.2,
	stre: 44.3,
	spd: 48.1,
	jmp: 45.5,
	endu: 38.1,
	ins: 41.3,
	dnk: 48.7,
	ft: 44.6,
	fg: 45.7,
	tp: 41,
	oiq: 44.3,
	diq: 42.9,
	drb: 44.4,
	pss: 42.9,
	reb: 51.2,
	ovr: 43,
};

export type StrengthPlayer = PlayerLine & {
	// What the sim's substitutions rank him by.
	valueNoPot: number;
	// His age that season, where it is known (for injuries by age).
	age?: number;
};

let replacement: StrengthPlayer | undefined;
// A player worse than this is not worth a roster place.
export const REPLACEMENT_OVR = REPLACEMENT_RATINGS.ovr;

// The ratings of a player of this overall whose skills are not known: the
// minimum player's, raised evenly until they rate that overall.
const typicalRatingsByOvr = new Map<number, ValueRatings>();
export const typicalRatings = (overall: number) => {
	const target = Math.round(overall);
	let ratings = typicalRatingsByOvr.get(target);
	if (!ratings) {
		const shifted = (shift: number) => {
			const r = { ...REPLACEMENT_RATINGS };
			for (const key of IMPACT_RATINGS) {
				r[key] = REPLACEMENT_RATINGS[key] + shift;
			}
			return r;
		};
		let lo = -40;
		let hi = 60;
		for (let i = 0; i < 30; i++) {
			const mid = (lo + hi) / 2;
			if (ovr(shifted(mid) as any) < target) {
				lo = mid;
			} else {
				hi = mid;
			}
		}
		ratings = shifted(hi);
		typicalRatingsByOvr.set(target, ratings);
	}
	return ratings;
};
// The synergy composites of a player of this overall whose skills are not
// known yet - a pick's player, a free agent the team may sign: those of
// typicalRatings. The minimum player's own skills, which these once had,
// are those of a 43: a projected 60-overall starter cost his lineup about
// half a point of synergy.
const typicalSynergies = new Map<number, SynergyCompositeRating>();
export const typicalSynergy = (overall: number) => {
	const target = Math.round(overall);
	let synergy = typicalSynergies.get(target);
	if (!synergy) {
		synergy = synergyCompositeRating(typicalRatings(target) as any);
		typicalSynergies.set(target, synergy);
	}
	return synergy;
};

// What a player whose position is not known yet counts for toward the
// floor's guards and forwards: the average player's, in random-players
// leagues.
export const TYPICAL_GUARD = 0.5;
export const TYPICAL_FORWARD = 0.82;

export const getReplacement = () => {
	if (!replacement) {
		replacement = {
			...playerLine(REPLACEMENT_RATINGS),
			// Whoever the team needs.
			guard: TYPICAL_GUARD,
			forward: TYPICAL_FORWARD,
			valueNoPot: -Infinity,
		};
	}
	return replacement;
};

export const ROSTER_PLACES = SLOT_MINUTES.length;

// Synergy the way the sim's pregame spread reads it: 70% the first five, 30%
// the next five.
const STARTER_SYNERGY = 0.7;
const SYNERGY_PLACES = 10;

// A player's synergy skills are worked out once per line: rosters are priced
// many thousands of times a day, and the lines are cached upstream. They are
// kept as eight numbers in a row, in SKILLS order, so a place can add up its
// share of everyone who may play it cheaply. A lineup of five each sure of
// his place has its synergy remembered by the lines in it, for the lineups
// seen most recently.
const SKILLS = ["3", "A", "B", "Di", "Dp", "Po", "Ps", "R"] as const;
const NUM_SKILLS = SKILLS.length;
type SynergyInput = { skills: Float64Array; id: number };
// Each synergy's input is kept on the synergy itself, under a key of its own
// (never copied, saved or listed: the synergies here are the model's own) -
// a lookup in a WeakMap, as it was, was 4% of a market moment.
const SYNERGY_INPUT = Symbol("synergyInput");
type WithInput = SynergyCompositeRating & { [SYNERGY_INPUT]?: SynergyInput };
let nextSynergyId = 0;
const synergyInput = (synergy: SynergyCompositeRating) => {
	let input = (synergy as WithInput)[SYNERGY_INPUT];
	if (!input) {
		const counts = synergySkillCounts([{ compositeRating: synergy }]);
		input = {
			skills: Float64Array.from(SKILLS, (key) => counts[key]),
			id: nextSynergyId,
		};
		nextSynergyId = (nextSynergyId + 1) | 0;
		(synergy as WithInput)[SYNERGY_INPUT] = input;
	}
	return input;
};
const LINEUP_SLOTS = 1 << 15;
const lineupInputs: (SynergyInput | undefined)[] = new Array(
	5 * LINEUP_SLOTS,
).fill(undefined);
const lineupSynergy = new Float64Array(LINEUP_SLOTS);

// The places' synergy skills: those of whoever is sure to hold a place (the
// minimum player, if nobody may), in placeHeld, or else what the place is
// expected to bring, in placeSkills.
const placeHeld: (SynergyInput | undefined)[] = new Array(SYNERGY_PLACES).fill(
	undefined,
);
const placeSkills = new Float64Array(SYNERGY_PLACES * NUM_SKILLS);

// Synergy of a lineup whose skills add up to unitSkills.
const unitSkills = new Float64Array(NUM_SKILLS);
// A lineup with someone not sure of his place has its synergy remembered by
// the skills it adds up to, for the lineups seen most recently: a roster is
// priced again for every deal that leaves that season of it alone.
const unitBits = new Int32Array(unitSkills.buffer);
const MIXED_SLOTS = 1 << 14;
const mixedSkills = new Float64Array(NUM_SKILLS * MIXED_SLOTS).fill(Number.NaN);
const mixedSynergy = new Float64Array(MIXED_SLOTS);

const addSkills = (skills: Float64Array, at: number) => {
	for (let s = 0; s < NUM_SKILLS; s++) {
		unitSkills[s]! += skills[at + s]!;
	}
};

// Synergy of the five places starting at `from`.
const unitSynergy = (from: number) => {
	const s0 = placeHeld[from];
	const s1 = placeHeld[from + 1];
	const s2 = placeHeld[from + 2];
	const s3 = placeHeld[from + 3];
	const s4 = placeHeld[from + 4];
	if (s0 && s1 && s2 && s3 && s4) {
		let hash = s0.id;
		hash = Math.imul(hash ^ s1.id, 0x9e3779b1);
		hash = Math.imul(hash ^ s2.id, 0x9e3779b1);
		hash = Math.imul(hash ^ s3.id, 0x9e3779b1);
		hash = Math.imul(hash ^ s4.id, 0x9e3779b1);
		const slot = (hash ^ (hash >>> 15)) & (LINEUP_SLOTS - 1);
		const at = 5 * slot;
		if (
			lineupInputs[at] === s0 &&
			lineupInputs[at + 1] === s1 &&
			lineupInputs[at + 2] === s2 &&
			lineupInputs[at + 3] === s3 &&
			lineupInputs[at + 4] === s4
		) {
			return lineupSynergy[slot]!;
		}
		unitSkills.fill(0);
		addSkills(s0.skills, 0);
		addSkills(s1.skills, 0);
		addSkills(s2.skills, 0);
		addSkills(s3.skills, 0);
		addSkills(s4.skills, 0);
		const value = synergyTotalOf(unitSkills);
		lineupInputs[at] = s0;
		lineupInputs[at + 1] = s1;
		lineupInputs[at + 2] = s2;
		lineupInputs[at + 3] = s3;
		lineupInputs[at + 4] = s4;
		lineupSynergy[slot] = value;
		return value;
	}
	unitSkills.fill(0);
	for (let k = from; k < from + 5; k++) {
		const held = placeHeld[k];
		if (held) {
			addSkills(held.skills, 0);
		} else {
			addSkills(placeSkills, k * NUM_SKILLS);
		}
	}
	let hash = 0;
	for (let i = 0; i < unitBits.length; i++) {
		hash = Math.imul(hash ^ unitBits[i]!, 0x9e3779b1);
	}
	const slot = (hash ^ (hash >>> 15)) & (MIXED_SLOTS - 1);
	const at = NUM_SKILLS * slot;
	if (
		mixedSkills[at] === unitSkills[0] &&
		mixedSkills[at + 1] === unitSkills[1] &&
		mixedSkills[at + 2] === unitSkills[2] &&
		mixedSkills[at + 3] === unitSkills[3] &&
		mixedSkills[at + 4] === unitSkills[4] &&
		mixedSkills[at + 5] === unitSkills[5] &&
		mixedSkills[at + 6] === unitSkills[6] &&
		mixedSkills[at + 7] === unitSkills[7]
	) {
		return mixedSynergy[slot]!;
	}
	const value = synergyTotalOf(unitSkills);
	mixedSkills.set(unitSkills, at);
	mixedSynergy[slot] = value;
	return value;
};

const byValueNoPot = (a: StrengthPlayer, b: StrengthPlayer) =>
	b.valueNoPot - a.valueNoPot;

const TOGETHER_FLAT = Float64Array.from(TOGETHER.flat());

// The roster's places, one array per part of a player's line.
const placeRoleFree = new Float64Array(ROSTER_PLACES);
const placeOffense = new Float64Array(ROSTER_PLACES);
const placeUsage = new Float64Array(ROSTER_PLACES);
const placeGuard = new Float64Array(ROSTER_PLACES);
const placeForward = new Float64Array(ROSTER_PLACES);

// For the arena, to measure what a behaviour is worth by turning it off.
export const strengthSettings = {
	// Off: positions cost a roster nothing.
	positions: true,
	// What a shortage of guards, and of forwards, costs, against the model's
	// fit - for the positions lab to try others on its rosters.
	guardsCostScale: 1,
	forwardsCostScale: 1,
	// How much of what sets a player apart from the average one of his
	// overall the model believes (believedCore), and whether in his skills
	// too (lineSynergy) - measured in profileLab.test.ts.
	profile: 0.85,
	profileSynergy: true,
	// Each rating's curve straight past the fit's support (FIT_SUPPORT).
	supportTails: true,
};

// What the floor's positions cost a roster whose places hold this many guards
// and forwards, each counted at his place's minutes.
export const positionCost = (guards: number, forwards: number) => {
	if (!strengthSettings.positions) {
		return 0;
	}
	const g = Math.max(0, MODEL.guards.need - guards);
	const f = Math.max(0, MODEL.forwards.need - forwards);
	return (
		strengthSettings.guardsCostScale * MODEL.guards.cost * g ** 3 +
		strengthSettings.forwardsCostScale * MODEL.forwards.cost * f ** 3
	);
};

// The parts of the last roster priced, for the arena's trade checker: its
// players' points, its lineups' synergy and what its positions cost, in
// points a game.
const lastParts = { players: 0, synergy: 0, positions: 0 };

// Points of the roster in placeRoleFree, placeOffense, placeUsage,
// placeGuard, placeForward, placeHeld and placeSkills.
const pointsOfPlaces = () => {
	let total = 0;
	let guards = 0;
	let forwards = 0;
	for (let k = 0; k < ROSTER_PLACES; k++) {
		guards += SLOT_MINUTES[k]! * placeGuard[k]!;
		forwards += SLOT_MINUTES[k]! * placeForward[k]!;
		const row = k * ROSTER_PLACES;
		let others = 0;
		for (let j = 0; j < k; j++) {
			others += TOGETHER_FLAT[row + j]! * placeUsage[j]!;
		}
		for (let j = k + 1; j < ROSTER_PLACES; j++) {
			others += TOGETHER_FLAT[row + j]! * placeUsage[j]!;
		}
		const usage = placeUsage[k]!;
		const share = usage / (usage + others);
		total += SLOT_MINUTES[k]! * (placeRoleFree[k]! + share * placeOffense[k]!);
	}
	const synergy =
		STARTER_SYNERGY * unitSynergy(0) + (1 - STARTER_SYNERGY) * unitSynergy(5);
	const positions = positionCost(guards, forwards);
	lastParts.players = total;
	lastParts.synergy = MODEL.synergy * synergy;
	lastParts.positions = positions;
	return total + MODEL.synergy * synergy - positions;
};

// The roster's places from players already in pecking order.
const pointsOfSorted = (sorted: readonly StrengthPlayer[]) => {
	const r = getReplacement();
	for (let k = 0; k < ROSTER_PLACES; k++) {
		const p = sorted[k] ?? r;
		placeRoleFree[k] = p.roleFree;
		placeOffense[k] = p.offense;
		placeUsage[k] = p.usage;
		placeGuard[k] = p.guard;
		placeForward[k] = p.forward;
		if (k < SYNERGY_PLACES) {
			placeHeld[k] = synergyInput(p.synergy);
		}
	}
	return pointsOfPlaces();
};

// Points per game the roster is worth, before subtracting the league average.
// Only differences between rosters mean anything.
export const rosterPoints = (players: readonly StrengthPlayer[]) =>
	pointsOfSorted([...players].sort(byValueNoPot));

// The same, in its parts (see lastParts).
export const rosterParts = (players: readonly StrengthPlayer[]) => {
	const total = rosterPoints(players);
	return { total, ...lastParts };
};

// What one player is worth as a single number: his points at the sixth man's
// minutes with a typical share of the ball, over a minimum player's. For
// ranking and explaining; rosters are always priced whole.
// Points a game a player adds over the minimum, per full game on the floor at
// a typical share of the shots.
export const valueOverReplacement = (
	line: Pick<PlayerLine, "roleFree" | "offense">,
) => {
	const r = getReplacement();
	const typicalShare = 0.2;
	return line.roleFree - r.roleFree + typicalShare * (line.offense - r.offense);
};

export const playerValue = (line: Pick<PlayerLine, "roleFree" | "offense">) =>
	SLOT_MINUTES[5]! * valueOverReplacement(line);

// A roster of players we may not all have - injured for part of the season,
// leaving in free agency, a pick who may not stick, a free agent the team may
// not land - is priced place by place: each place in the pecking order goes to
// whoever is likely to fill it, given everyone's chance of being there, and a
// minimum player where nobody may. Pricing every player as there and then
// taking each one's absence off separately, as this once did, went wrong
// when a future roster held twenty players who might be there: the imaginary
// lineup of all of them, and its synergy, swung by points when any one moved.
// The most valuable players we may not have are played out both ways
// exactly, so a single injured starter costs exactly his share.
//
// WHAT A LINE PLAYS LIKE: all its numbers in one list, in the order below, and
// a hash of them (pointsOfPlayed). A market moment works through a hundred
// million of these, and most of that time went on waiting for memory while
// each number was fetched from a place of its own (2026-12-29).
const ROLE_FREE = 0;
const OFFENSE = 1;
const USAGE = 2;
const GUARD = 3;
const FORWARD = 4;
const FIRST_SKILL = 5;
const hashNumbers = new Float64Array(FIRST_SKILL + 2);
const hashBits = new Int32Array(hashNumbers.buffer);
const chanceNumber = new Float64Array(1);
const chanceBits = new Int32Array(chanceNumber.buffer);
// (Whole numbers of 30 bits: a browser keeps those in the object itself.)
const HASH_BITS = 0x3fffffff;
export class PlaysLike {
	readonly nums: readonly number[];
	readonly valueNoPot: number;
	readonly input: SynergyInput;
	readonly age: number | undefined;
	readonly a: number;
	readonly b: number;
	constructor(p: StrengthPlayer) {
		const input = synergyInput(p.synergy);
		const { skills } = input;
		this.input = input;
		this.valueNoPot = p.valueNoPot;
		this.age = p.age;
		this.nums = [
			p.roleFree,
			p.offense,
			p.usage,
			p.guard,
			p.forward,
			skills[0]!,
			skills[1]!,
			skills[2]!,
			skills[3]!,
			skills[4]!,
			skills[5]!,
			skills[6]!,
			skills[7]!,
		];
		for (let i = 0; i < FIRST_SKILL; i++) {
			hashNumbers[i] = this.nums[i]!;
		}
		hashNumbers[FIRST_SKILL] = p.valueNoPot;
		hashNumbers[FIRST_SKILL + 1] = p.age ?? -1;
		let a = input.id;
		let b = ~a;
		for (let i = 0; i < hashBits.length; i++) {
			const word = hashBits[i]!;
			a = Math.imul(a ^ word, 0x9e3779b1);
			a ^= a >>> 15;
			b = Math.imul(b ^ word, 0x85ebca77);
			b ^= b >>> 13;
		}
		this.a = a & HASH_BITS;
		this.b = b & HASH_BITS;
	}
}

// A LINE AS IT IS PLAYED: what it plays like, and the chance it is there.
export class PlayedLine {
	readonly like: PlaysLike;
	readonly availability: number;
	readonly valueNoPot: number;
	readonly a: number;
	readonly b: number;
	constructor(like: PlaysLike, availability: number) {
		this.like = like;
		this.availability = availability;
		this.valueNoPot = like.valueNoPot;
		chanceNumber[0] = availability;
		let { a, b } = like;
		for (let i = 0; i < 2; i++) {
			const word = chanceBits[i]!;
			a = Math.imul(a ^ word, 0x9e3779b1);
			a ^= a >>> 15;
			b = Math.imul(b ^ word, 0x85ebca77);
			b ^= b >>> 13;
		}
		this.a = a & HASH_BITS;
		this.b = b & HASH_BITS;
	}
}

// The players who may be there, in pecking order (inPeckingOrder), each with
// his chance of being there. The enumerated ones (0 and 1) are there for sure
// if their bit of `mask` is set, and not at all if not.
let sorted: readonly PlayedLine[] = [];
let sortedAvailability = new Float64Array(64);
let sortedEnumerated = new Int8Array(64);

// Everyone up to the last enumerated player is usually there for sure or not
// at all, so each of them just takes the next place. Who fills the places
// after them depends only on how many of them are there, not on which, so
// those places are worked out once, as if they started at the first, and
// moved down into place for each way of playing it out.
const ahead = new Float64Array(ROSTER_PLACES + 1);
const restFilled = new Float64Array(ROSTER_PLACES);
const restRoleFree = new Float64Array(ROSTER_PLACES);
const restOffense = new Float64Array(ROSTER_PLACES);
const restUsage = new Float64Array(ROSTER_PLACES);
const restGuard = new Float64Array(ROSTER_PLACES);
const restForward = new Float64Array(ROSTER_PLACES);
// Each place's synergy skills, by everyone's chance of playing it, and who is
// sure to play it (-1 if nobody is).
const restSkills = new Float64Array(SYNERGY_PLACES * NUM_SKILLS);
const restHeld = new Int32Array(SYNERGY_PLACES);

const NEVER = 1e-7;

// The players as they come, for fillRest: each one's chance of each place, place
// by place, and what he plays like, one after another.
const LIKE_NUMBERS = FIRST_SKILL + NUM_SKILLS;
let fillSize = 64;
let fillChances = new Float64Array(ROSTER_PLACES * fillSize);
let fillLikes = new Float64Array(LIKE_NUMBERS * fillSize);
// By place: past the last of them with a chance of it.
const fillUntil = new Int32Array(ROSTER_PLACES);

const fillRest = (from: number, n: number, mask: number) => {
	if (n - from > fillSize) {
		fillSize = 2 * (n - from);
		fillChances = new Float64Array(ROSTER_PLACES * fillSize);
		fillLikes = new Float64Array(LIKE_NUMBERS * fillSize);
	}
	const chances = fillChances;
	const likes = fillLikes;
	const size = fillSize;
	// The chance that exactly j of the players ahead are there, nonzero only
	// from lo to hi.
	ahead.fill(0);
	ahead[0] = 1;
	let lo = 0;
	let hi = 0;
	restHeld.fill(-1);
	let count = 0;
	for (let i = from; i < n; i++) {
		let a;
		const e = sortedEnumerated[i]!;
		if (e >= 0) {
			if (((mask >> e) & 1) === 0) {
				continue;
			}
			a = 1;
		} else {
			a = sortedAvailability[i]!;
		}
		const { nums } = sorted[i]!.like;
		const to = count * LIKE_NUMBERS;
		for (let s = 0; s < LIKE_NUMBERS; s++) {
			likes[to + s] = nums[s]!;
		}
		const top = Math.min(hi, ROSTER_PLACES - 1);
		for (let k = lo; k <= top; k++) {
			const chance = a * ahead[k]!;
			chances[k * size + count] = chance;
			if (chance === 1 && k < SYNERGY_PLACES) {
				restHeld[k] = i;
			}
		}
		count += 1;
		for (let j = hi; j >= lo; j--) {
			const x = ahead[j]!;
			if (j < ROSTER_PLACES) {
				ahead[j + 1]! += x * a;
			}
			ahead[j] = x * (1 - a);
		}
		const was = lo;
		if (a === 1) {
			lo += 1;
		}
		hi = Math.min(hi + 1, ROSTER_PLACES);
		// So few of them there next to never happens: past a dozen men, most of
		// the places had a chance too small to matter, worked through each time.
		while (lo < hi && ahead[lo]! < NEVER) {
			ahead[lo] = 0;
			lo += 1;
		}
		for (let k = was; k < lo && k < ROSTER_PLACES; k++) {
			fillUntil[k] = count;
		}
		if (lo >= ROSTER_PLACES) {
			break;
		}
	}
	for (let k = lo; k < ROSTER_PLACES; k++) {
		fillUntil[k] = count;
	}
	// Place by place, everyone who may play it, first to last: added up player by
	// player instead, each number of each place was read and written back for
	// every player (2026-12-30). (The first who may play place k is the one with
	// k ahead of him.)
	for (let k = 0; k < ROSTER_PLACES; k++) {
		const until = fillUntil[k]!;
		const row = k * size;
		let filled = 0;
		let roleFree = 0;
		let offense = 0;
		let usage = 0;
		let guard = 0;
		let forward = 0;
		for (let i = k, at = k * LIKE_NUMBERS; i < until; i++, at += LIKE_NUMBERS) {
			const chance = chances[row + i]!;
			filled += chance;
			roleFree += chance * likes[at + ROLE_FREE]!;
			offense += chance * likes[at + OFFENSE]!;
			usage += chance * likes[at + USAGE]!;
			guard += chance * likes[at + GUARD]!;
			forward += chance * likes[at + FORWARD]!;
		}
		restFilled[k] = filled;
		restRoleFree[k] = roleFree;
		restOffense[k] = offense;
		restUsage[k] = usage;
		restGuard[k] = guard;
		restForward[k] = forward;
		if (k >= SYNERGY_PLACES || restHeld[k]! >= 0) {
			continue;
		}
		let s0 = 0;
		let s1 = 0;
		let s2 = 0;
		let s3 = 0;
		let s4 = 0;
		let s5 = 0;
		let s6 = 0;
		let s7 = 0;
		for (
			let i = k, at = k * LIKE_NUMBERS + FIRST_SKILL;
			i < until;
			i++, at += LIKE_NUMBERS
		) {
			const chance = chances[row + i]!;
			s0 += chance * likes[at]!;
			s1 += chance * likes[at + 1]!;
			s2 += chance * likes[at + 2]!;
			s3 += chance * likes[at + 3]!;
			s4 += chance * likes[at + 4]!;
			s5 += chance * likes[at + 5]!;
			s6 += chance * likes[at + 6]!;
			s7 += chance * likes[at + 7]!;
		}
		const to = k * NUM_SKILLS;
		restSkills[to] = s0;
		restSkills[to + 1] = s1;
		restSkills[to + 2] = s2;
		restSkills[to + 3] = s3;
		restSkills[to + 4] = s4;
		restSkills[to + 5] = s5;
		restSkills[to + 6] = s6;
		restSkills[to + 7] = s7;
	}
};

const placeFilled = new Float64Array(ROSTER_PLACES);
let replacementInput: SynergyInput | undefined;

// The first `sure` players each take the next place if they are there; the
// rest of the places are from fillRest.
//
// Each place's synergy skills are those of whoever may play it, by his chance
// of playing it, and the minimum player's for the rest - as with everything
// else about the place. Handing the place the skills of whoever was likeliest
// to fill it, as this once did, made a lineup's synergy jump whenever that
// changed hands: a long shot with a 5% chance of being there could move a
// roster by a point.
const byPlace = (sure: number, mask: number) => {
	let next = 0;
	for (let i = 0; i < sure; i++) {
		const e = sortedEnumerated[i]!;
		if (e >= 0 && ((mask >> e) & 1) === 0) {
			continue;
		}
		if (next < ROSTER_PLACES) {
			placeFilled[next] = 1;
			const { nums, input } = sorted[i]!.like;
			placeRoleFree[next] = nums[ROLE_FREE]!;
			placeOffense[next] = nums[OFFENSE]!;
			placeUsage[next] = nums[USAGE]!;
			placeGuard[next] = nums[GUARD]!;
			placeForward[next] = nums[FORWARD]!;
			if (next < SYNERGY_PLACES) {
				placeHeld[next] = input;
			}
		}
		next += 1;
	}
	for (let k = next; k < ROSTER_PLACES; k++) {
		placeFilled[k] = restFilled[k - next]!;
		placeRoleFree[k] = restRoleFree[k - next]!;
		placeOffense[k] = restOffense[k - next]!;
		placeUsage[k] = restUsage[k - next]!;
		placeGuard[k] = restGuard[k - next]!;
		placeForward[k] = restForward[k - next]!;
	}
	const r = getReplacement();
	for (let k = 0; k < ROSTER_PLACES; k++) {
		const empty = Math.max(0, 1 - placeFilled[k]!);
		placeRoleFree[k]! += empty * r.roleFree;
		placeOffense[k]! += empty * r.offense;
		placeUsage[k]! += empty * r.usage;
		placeGuard[k]! += empty * r.guard;
		placeForward[k]! += empty * r.forward;
	}
	replacementInput ??= synergyInput(r.synergy);
	const replacementSkills = replacementInput.skills;
	for (let k = next; k < SYNERGY_PLACES; k++) {
		const rest = k - next;
		const held = restHeld[rest]!;
		const filled = restFilled[rest]!;
		if (held >= 0) {
			placeHeld[k] = sorted[held]!.like.input;
		} else if (filled === 0) {
			placeHeld[k] = replacementInput;
		} else {
			placeHeld[k] = undefined;
			const empty = Math.max(0, 1 - filled);
			const from = rest * NUM_SKILLS;
			const to = k * NUM_SKILLS;
			for (let s = 0; s < NUM_SKILLS; s++) {
				placeSkills[to + s] =
					restSkills[from + s]! + empty * replacementSkills[s]!;
			}
		}
	}
	return pointsOfPlaces();
};

// Everyone who may be there, in pecking order: the same order as sorting by
// valueNoPot keeps ties as they come, which an insertion sort does too. The
// first `orderSize` of `order` (kept and reused, never cut back: cutting an
// array back gives up its storage, and it was made again for each of the
// near million rosters a market moment prices) - sorted by their places in the
// list they came in, as numbers are cheaper to move than what they stand for.
const order: PlayedLine[] = [];
let orderSize = 0;
let orderValue = new Float64Array(128);
let orderFrom = new Int32Array(128);
const inPeckingOrder = (players: readonly PlayedLine[], count: number) => {
	if (count > orderValue.length) {
		orderValue = new Float64Array(2 * count);
		orderFrom = new Int32Array(2 * count);
	}
	let size = 0;
	for (let k = 0; k < count; k++) {
		const p = players[k]!;
		if (!(p.availability > 0)) {
			continue;
		}
		const v = p.valueNoPot;
		if (!Number.isFinite(v)) {
			const there = players
				.slice(0, count)
				.filter((x) => x.availability > 0)
				.sort((a, b) => b.valueNoPot - a.valueNoPot);
			orderSize = there.length;
			return there;
		}
		let j = size;
		while (j > 0 && v > orderValue[j - 1]!) {
			orderValue[j] = orderValue[j - 1]!;
			orderFrom[j] = orderFrom[j - 1]!;
			j -= 1;
		}
		orderValue[j] = v;
		orderFrom[j] = k;
		size += 1;
	}
	for (let i = 0; i < size; i++) {
		order[i] = players[orderFrom[i]!]!;
	}
	orderSize = size;
	return order;
};

// Played out both ways, exactly: the best players we may or may not have.
const ENUMERATED = 2;

// A chance of being there scaled by `factor` at this place in the pecking
// order: one for everyone, one a place (past the last, none), or one by the
// player.
export type AvailabilityFactor =
	number | readonly number[] | ((p: { age?: number }) => number);
const factorAt = (factor: AvailabilityFactor, i: number, p: PlayedLine) =>
	typeof factor === "number"
		? factor
		: typeof factor === "function"
			? factor(p.like)
			: (factor[i] ?? 1);

// Where the players played out both ways stand in the pecking order (-1 for
// none): kept for the purpose, not made afresh for each roster. By place, not
// by who: two picks that land alike are the same line twice, and taken for one
// player their chances no longer added up to 1 - a roster was worth 20 points
// a game more, or 28 less, for holding both (2026-12-28).
const uncertainNow = [-1, -1];

// `factor` scales everyone's chance of being there - or each place's, by
// where he stands in the pecking order: a share of games lost to injuries
// yet to come (outlookSettings.injuryRisk).
export const expectedRosterPoints = (
	players: readonly (StrengthPlayer & { availability: number })[],
	factor: AvailabilityFactor = 1,
	// Only the first this many of `players`.
	count = players.length,
) => {
	const lines: PlayedLine[] = [];
	for (let i = 0; i < count; i++) {
		const p = players[i]!;
		lines.push(new PlayedLine(new PlaysLike(p), p.availability));
	}
	return pointsInOrder(inPeckingOrder(lines, count), orderSize, factor);
};

// The same for the first n of these, there and in pecking order already.
const pointsInOrder = (
	lines: readonly PlayedLine[],
	n: number,
	factor: AvailabilityFactor,
) => {
	sorted = lines;
	if (n > sortedAvailability.length) {
		sortedAvailability = new Float64Array(2 * n);
		sortedEnumerated = new Int8Array(2 * n);
	}
	const uncertain = uncertainNow;
	uncertain[0] = -1;
	uncertain[1] = -1;
	let uncertainCount = 0;
	for (let i = 0; i < n; i++) {
		const p = lines[i]!;
		const there = Math.min(1, p.availability) * factorAt(factor, i, p);
		sortedAvailability[i] = there;
		sortedEnumerated[i] = -1;
		if (there < 1 && uncertainCount < ENUMERATED) {
			uncertain[uncertainCount] = i;
			sortedEnumerated[i] = uncertainCount;
			uncertainCount += 1;
		}
	}
	let sure = n;
	if (uncertainCount > 0) {
		sure = 0;
		for (let i = 0; i < n; i++) {
			if (sortedEnumerated[i]! >= 0) {
				sure = i + 1;
			}
		}
		for (let i = 0; i < sure; i++) {
			if (sortedEnumerated[i]! < 0 && sortedAvailability[i] !== 1) {
				sure = -1;
				break;
			}
		}
	}
	if (sure >= 0) {
		fillRest(sure, n, 0);
	}
	if (uncertainCount === 0) {
		return byPlace(sure, 0);
	}
	let total = 0;
	for (let mask = 0; mask < 1 << uncertainCount; mask++) {
		let chance = 1;
		for (let j = 0; j < uncertainCount; j++) {
			const there = sortedAvailability[uncertain[j]!]!;
			chance *= (mask >> j) & 1 ? there : 1 - there;
		}
		if (chance > 0) {
			if (sure < 0) {
				fillRest(0, n, mask);
			}
			total += chance * byPlace(Math.max(0, sure), mask);
		}
	}
	return total;
};

// One line of a roster as it is played: as one player, or two halves of him, or
// nobody, and a hash of them. (Two free agents a team is expected to sign are
// one too.)
export class PlayedAs {
	readonly one: PlayedLine | undefined;
	readonly two: PlayedLine | undefined;
	readonly a: number;
	readonly b: number;
	constructor(one: PlayedLine | undefined, two: PlayedLine | undefined) {
		this.one = one;
		this.two = two;
		let a = 0;
		let b = -1;
		if (one) {
			a = Math.imul(a ^ one.a, 0x9e3779b1);
			a ^= a >>> 15;
			b = Math.imul(b ^ one.b, 0x85ebca77);
			b ^= b >>> 13;
		}
		if (two) {
			a = Math.imul(a ^ two.a, 0x9e3779b1);
			a ^= a >>> 15;
			b = Math.imul(b ^ two.b, 0x85ebca77);
			b ^= b >>> 13;
		}
		// (0 for nobody.)
		this.a = one || two ? a & HASH_BITS || 1 : 0;
		this.b = b & HASH_BITS;
	}
}

// A ROSTER PLAYED BEFORE has its points remembered, for the rosters seen most
// recently: half of the million and a half a round of a summer's trades prices
// are one priced before - a season a deal leaves alone, or one a decision on
// whom to let go doesn't reach (2026-12-29). By two hashes, 60 bits in all, of
// everything its points are worked out from: two different rosters taken for
// each other is a one in 10^13 chance each.
const PLAYED_SLOTS = 1 << 17;
const playedHashes = new Int32Array(2 * PLAYED_SLOTS);
const playedPoints = new Float64Array(PLAYED_SLOTS).fill(Number.NaN);
let playedReplacement: StrengthPlayer | undefined;
let playedGuardsCost = Number.NaN;
let playedForwardsCost = Number.NaN;

const rememberedAt = (a: number, b: number) => {
	const slot = (a ^ (b >>> 7)) & (PLAYED_SLOTS - 1);
	return playedHashes[2 * slot] === a && playedHashes[2 * slot + 1] === b
		? playedPoints[slot]!
		: Number.NaN;
};
const remember = (a: number, b: number, points: number) => {
	const slot = (a ^ (b >>> 7)) & (PLAYED_SLOTS - 1);
	playedHashes[2 * slot] = a;
	playedHashes[2 * slot + 1] = b;
	playedPoints[slot] = points;
};

// expectedRosterPoints of a roster in parts: the first `count` of these, then
// `extra`, then `more`. (`factorId`: a number for the factor, no other's.)
// Looked for as it comes: a roster's lines come in the order it got them, and
// nearly always in the same one.
const playing: PlayedLine[] = [];
export const pointsOfPlayed = (
	lines: readonly PlayedAs[],
	count: number,
	extra: readonly PlayedAs[],
	more: readonly PlayedAs[],
	factor: AvailabilityFactor,
	factorId: number,
) => {
	const replacement = getReplacement();
	const { positions, guardsCostScale, forwardsCostScale } = strengthSettings;
	const guardsCost = positions ? guardsCostScale : 0;
	const forwardsCost = positions ? forwardsCostScale : 0;
	if (
		replacement !== playedReplacement ||
		guardsCost !== playedGuardsCost ||
		forwardsCost !== playedForwardsCost
	) {
		playedReplacement = replacement;
		playedGuardsCost = guardsCost;
		playedForwardsCost = forwardsCost;
		playedPoints.fill(Number.NaN);
	}
	let a = factorId;
	let b = ~factorId;
	for (let part = 0; part < 3; part++) {
		const from = part === 0 ? lines : part === 1 ? extra : more;
		const size = part === 0 ? count : from.length;
		for (let i = 0; i < size; i++) {
			const played = from[i]!;
			if (played.a !== 0) {
				a = Math.imul(a ^ played.a, 0x9e3779b1);
				a ^= a >>> 15;
				b = Math.imul(b ^ played.b, 0x85ebca77);
				b ^= b >>> 13;
			}
		}
	}
	const had = rememberedAt(a, b);
	if (!Number.isNaN(had)) {
		return had;
	}
	let n = 0;
	for (let part = 0; part < 3; part++) {
		const from = part === 0 ? lines : part === 1 ? extra : more;
		const size = part === 0 ? count : from.length;
		for (let i = 0; i < size; i++) {
			const { one, two } = from[i]!;
			if (one) {
				playing[n] = one;
				n += 1;
			}
			if (two) {
				playing[n] = two;
				n += 1;
			}
		}
	}
	const ordered = inPeckingOrder(playing, n);
	const points = pointsInOrder(ordered, orderSize, factor);
	remember(a, b, points);
	return points;
};

export const HOME_COURT_POINTS = MODEL.home;
