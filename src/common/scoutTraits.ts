import { COMPOSITE_WEIGHTS } from "./constants.basketball.ts";

// WHAT A SCOUTING REPORT GOES THROUGH: the parts of a prospect's game every
// draft outlet's report has its strengths and weaknesses out of (shooting off
// the arc and inside it, finishing, the post, handle, playmaking, the glass,
// protecting the rim, guarding the ball, athleticism), each as the game sim
// itself rates a player at it (its composite rating) - so a strength here is
// what he'll do more of on the floor.

export type ScoutTrait =
	| "three"
	| "mid"
	| "rim"
	| "post"
	| "handle"
	| "passing"
	| "rebounding"
	| "rimProtection"
	| "perimeter"
	| "athleticism";

type Info = {
	label: string;
	// What the sim plays him by.
	composite: keyof typeof COMPOSITE_WEIGHTS;
	// The ratings shown for it.
	ratings: readonly string[];
};

export const SCOUT_TRAITS: Record<ScoutTrait, Info> = {
	three: {
		label: "Three-point shooting",
		composite: "shootingThreePointer",
		ratings: ["tp"],
	},
	mid: {
		label: "Mid-range shooting",
		composite: "shootingMidRange",
		ratings: ["fg"],
	},
	rim: {
		label: "Finishing at the rim",
		composite: "shootingAtRim",
		ratings: ["dnk", "hgt"],
	},
	post: {
		label: "Post scoring",
		composite: "shootingLowPost",
		ratings: ["ins", "stre"],
	},
	handle: {
		label: "Ball handling",
		composite: "dribbling",
		ratings: ["drb", "spd"],
	},
	passing: {
		label: "Playmaking",
		composite: "passing",
		ratings: ["pss", "oiq"],
	},
	rebounding: {
		label: "Rebounding",
		composite: "rebounding",
		ratings: ["reb", "hgt"],
	},
	rimProtection: {
		label: "Rim protection",
		composite: "defenseInterior",
		ratings: ["diq", "hgt"],
	},
	perimeter: {
		label: "Perimeter defense",
		composite: "defensePerimeter",
		ratings: ["diq", "spd"],
	},
	athleticism: {
		label: "Athleticism",
		composite: "athleticism",
		ratings: ["spd", "jmp", "stre"],
	},
};

export const SCOUT_TRAIT_KEYS = Object.keys(SCOUT_TRAITS) as ScoutTrait[];

// A man in the pool a prospect is held up against: his size, and how he rates
// at each trait (any scale, higher better; undefined: nothing to go by).
export type ScoutRated = {
	pid: number;
	hgt: number;
	traits: Partial<Record<ScoutTrait, number>>;
};

export type ScoutRead = {
	trait: ScoutTrait;
	// Where he ranks at it among this many prospects around his size, him
	// included.
	rank: number;
	of: number;
};

// How many of the pool nearest his height he is held up against.
const PEERS = 24;
const MAX_STRENGTHS = 4;
const MAX_WEAKNESSES = 3;
// What it takes to be one. A report has MIN_READS of each anyway if he's on
// that side of the middle at that many - and one of each whatever he is: no
// scout's report goes without.
const STRENGTH_PCTL = 65;
const WEAKNESS_PCTL = 35;
const MIN_READS = 2;
// A trait men his size are this far behind the whole pool at isn't asked of
// them (a point guard protecting the rim, a center's handle).
const NOT_ASKED = 30;

const percentile = (value: number, among: readonly number[]) => {
	if (among.length === 0) {
		return 50;
	}
	let below = 0;
	for (const x of among) {
		below += x < value ? 1 : x === value ? 0.5 : 0;
	}
	return (100 * below) / among.length;
};

// How far ahead of these men he is, in standard deviations.
const ahead = (value: number, among: readonly number[]) => {
	if (among.length < 2) {
		return 0;
	}
	const mean = among.reduce((sum, x) => sum + x, 0) / among.length;
	const sd = Math.sqrt(
		among.reduce((sum, x) => sum + (x - mean) ** 2, 0) / among.length,
	);
	return sd > 0 ? (value - mean) / sd : 0;
};

// HIS STRENGTHS AND WEAKNESSES, biggest first, the way scouts weigh them:
// against prospects his own size, what's special at any size counting as much
// (a big man's rebounding over a guard's who rebounds well for a guard), and
// nothing held against him that isn't asked of a man his size.
export const readProspect = (
	p: ScoutRated,
	pool: readonly ScoutRated[],
): {
	strengths: ScoutRead[];
	weaknesses: ScoutRead[];
	// What's asked of a man his size and is neither, best first.
	others: ScoutRead[];
} => {
	const others = pool.filter((x) => x.pid !== p.pid);
	const peers = [...others]
		.sort(
			(a, b) =>
				Math.abs(a.hgt - p.hgt) - Math.abs(b.hgt - p.hgt) || a.pid - b.pid,
		)
		.slice(0, PEERS);
	const valuesOf = (men: readonly ScoutRated[], trait: ScoutTrait) =>
		men.flatMap((x) => x.traits[trait] ?? []);
	const reads = SCOUT_TRAIT_KEYS.flatMap((trait) => {
		const value = p.traits[trait];
		if (value === undefined) {
			return [];
		}
		const all = valuesOf(others, trait);
		const near = valuesOf(peers, trait);
		const middle = near.toSorted((a, b) => a - b)[near.length >> 1];
		return [
			{
				trait,
				rank: 1 + near.filter((x) => x > value).length,
				of: near.length + 1,
				pctl: percentile(value, near),
				near: ahead(value, near),
				all: ahead(value, all),
				asked: middle === undefined || percentile(middle, all) >= NOT_ASKED,
			},
		];
	});
	const read = ({ trait, rank, of }: ScoutRead): ScoutRead => ({
		trait,
		rank,
		of,
	});

	const strengths = reads
		.toSorted((a, b) => b.near + b.all - (a.near + a.all))
		.filter((r, i) => i === 0 || r.pctl >= (i < MIN_READS ? 50 : STRENGTH_PCTL))
		.slice(0, MAX_STRENGTHS);
	const weaknesses = reads
		.filter((r) => r.asked && !strengths.includes(r))
		.sort((a, b) => a.near - b.near)
		.filter((r, i) => i === 0 || r.pctl <= (i < MIN_READS ? 50 : WEAKNESS_PCTL))
		.slice(0, MAX_WEAKNESSES);
	return {
		strengths: strengths.map(read),
		weaknesses: weaknesses.map(read),
		others: reads
			.filter(
				(r) => r.asked && !strengths.includes(r) && !weaknesses.includes(r),
			)
			.sort((a, b) => a.rank - b.rank)
			.map(read),
	};
};
