// MAKING GENERATED FACES LOOK LIKE A BASKETBALL LEAGUE.
//
// facesjs picks every feature uniformly at random with no idea who the player
// is or how old he is. Realistic Faces draws them from the REAL FACES instead:
// the faces hand-picked from the photos of every current player in the real
// faces repo (achum5/bbgm-real-faces), fitted by tools/fit-real-faces.ts into
// one table, data/realFaceTable.json. For each ancestry it says how often each
// head, eye, brow, nose, mouth, ear, hairstyle and build turns up; which
// features go together (a grin and its smile line, cornrows and the braids
// behind them, a goatee and the stubble under it, a heavy man and a wide
// body); and how facial hair and lines come in with age. The generator draws
// from it and nothing else - no hand-made lists of styles to thin out or keep
// away from anyone - so a generated league uses the drawings the real league
// uses, as often as it uses them. Re-fitting the table is all it takes to
// follow the repo. (Drawings added since the faces were picked share what the
// nearest old one had - see HAIR_STOOD_FOR.)
//
// And faces AGE. A face is generated once and kept forever, so at the age a
// man's own schedule says, his facial hair comes in and fills out, lines set
// in, hairlines go and the build fills out. Every one of those is one-way,
// which is what lets a face be stored once and replayed from any age without
// ever contradicting itself, and each man's schedule is fixed from his id, so
// a face BUILT at an age and one AGED there come out the same.

import type { FaceConfig } from "facesjs";
import { makeSeededRandom } from "../../common/random.ts";
import type { Race } from "../../common/types.ts";
import realFaceTable from "../data/realFaceTable.json";
import {
	FACIAL_HAIR_STOOD_FOR,
	HAIR_BACK_OF,
	HAIR_BALD,
	HAIR_RECEDING,
	HAIR_STOOD_FOR,
	HAIR_THINNING,
	HAIR_VOLUMINOUS,
	NEVER_GENERATE,
	SKIN_TONES,
	hexToRgb,
	raceOfSkin,
	tierOf,
	type StoodFor,
} from "./faceCatalog.ts";

export {
	FACIAL_HAIR_TIERS,
	HAIR_BALD,
	HAIR_RECEDING,
	HAIR_THINNING,
	HAIR_VOLUMINOUS,
	NEVER_GENERATE,
	SKIN_TONES,
	TIER_ORDER,
	tierOf,
	type FacialHairTier,
} from "./faceCatalog.ts";

// EVERY FACE ROLLS ON ITS OWN STREAM, seeded by a single draw from the
// caller's. How many numbers a face consumes depends on the face, so drawing
// them straight from Math.random made every player generated after a face
// depend on the exact shape of these rules: tune one and the league's rosters,
// and every seeded test that builds one, came out different. One draw per
// face, whatever the face does with it.
export const faceStream = (from: () => number = Math.random): (() => number) =>
	makeSeededRandom(Math.floor(from() * 4294967296));

// ------------------------------------------------------------------ THE TABLE

type Weights = Record<string, number>;
type RaceTable = {
	faces: number;
	parts: Record<
		"head" | "eye" | "eyebrow" | "nose" | "mouth" | "ear" | "hair" | "body",
		Weights
	>;
	accessories: Weights;
	glasses: Weights;
	marks: Weights;
	hairColor: { skinSplit: number; lighterSkin: Weights; darkerSkin: Weights };
	facialHair: { light: number[]; medium: number[]; heavy: number[] };
};
export type RealFaceTable = {
	source: Record<string, string | number>;
	ages: [number, number];
	races: Record<Race | "all", RaceTable>;
	facialHairStyles: Record<"light" | "medium" | "heavy", Weights[]>;
	stubble: {
		byStyle: Record<string, Weights>;
		byTier: Record<"light" | "medium" | "heavy", Weights>;
		cleanByAge: Weights[];
	};
	smileLines: {
		byMouth: Record<string, number[]>;
		otherMouth: number[];
		styles: Record<string, Weights>;
		otherStyles: Weights;
		size: Weights;
	};
	lines: {
		eye: number[];
		forehead: number[];
		eyeStyles: Weights;
		foreheadStyles: Weights;
	};
	links: {
		order: DrawnPart[];
		parent: Partial<Record<DrawnPart, DrawnPart>>;
		lift: Partial<Record<DrawnPart, Record<string, Weights>>>;
	};
	hairBacks: Record<string, Weights>;
	dials: {
		eyeAngle: Weights;
		eyebrowAngle: Weights;
		noseSize: Weights;
		earSize: Weights;
		flips: Record<"hair" | "mouth" | "nose", number>;
	};
	build: {
		bmiEdges: number[];
		fatness: Weights[];
		bodySize: Weights[];
		fatnessFromAge: number;
		fatnessPerYear: number;
	};
};

// Each drawing's share divided among those it stood in for (see
// HAIR_STOOD_FOR). In place, so a roll lands on the same kind of hair or beard
// it did before, and the rest of the face is drawn as it was.
const divided = (weights: Weights, stoodFor: StoodFor): Weights => {
	const out: Weights = {};
	for (const [id, w] of Object.entries(weights)) {
		const others = Object.entries(stoodFor[id] ?? {}).filter(
			([other]) => !Object.hasOwn(weights, other),
		);
		const rest = others.reduce((sum, [, share]) => sum - share, 1);
		out[id] = (out[id] ?? 0) + w * rest;
		for (const [other, share] of others) {
			out[other] = (out[other] ?? 0) + w * share;
		}
	}
	return out;
};

// A new drawing goes with whatever the one it came out of goes with.
const alsoFor = <T>(
	byId: Record<string, T>,
	...stoodFor: StoodFor[]
): Record<string, T> => {
	const out = { ...byId };
	for (const one of stoodFor) {
		for (const [id, others] of Object.entries(one)) {
			for (const other of Object.keys(others)) {
				if (byId[id] !== undefined && out[other] === undefined) {
					out[other] = byId[id];
				}
			}
		}
	}
	return out;
};

const withNewDrawings = (table: RealFaceTable): RealFaceTable => {
	const hair = [HAIR_STOOD_FOR.black, HAIR_STOOD_FOR.white];
	const styles = (list: Weights[]) =>
		list.map((weights) => divided(weights, FACIAL_HAIR_STOOD_FOR));
	const { lift, parent } = table.links;
	return {
		...table,
		races: Object.fromEntries(
			Object.entries(table.races).map(([race, one]) => [
				race,
				{
					...one,
					parts: {
						...one.parts,
						hair: divided(one.parts.hair, HAIR_STOOD_FOR[race as Race | "all"]),
					},
				},
			]),
		) as RealFaceTable["races"],
		facialHairStyles: {
			light: styles(table.facialHairStyles.light),
			medium: styles(table.facialHairStyles.medium),
			heavy: styles(table.facialHairStyles.heavy),
		},
		stubble: {
			...table.stubble,
			byStyle: alsoFor(table.stubble.byStyle, FACIAL_HAIR_STOOD_FOR),
		},
		links: {
			...table.links,
			lift: Object.fromEntries(
				Object.entries(lift).map(([part, leans]) => [
					part,
					parent[part as DrawnPart] === "hair"
						? alsoFor(leans, ...hair)
						: leans,
				]),
			),
		},
		hairBacks: {
			...table.hairBacks,
			...Object.fromEntries(
				Object.entries(HAIR_BACK_OF).map(([id, back]) => [id, { [back]: 1 }]),
			),
		},
	};
};

export const REAL_FACE_TABLE = withNewDrawings(
	realFaceTable as unknown as RealFaceTable,
);

const raceTable = (race: Race | undefined): RaceTable =>
	REAL_FACE_TABLE.races[race ?? "all"] ?? REAL_FACE_TABLE.races.all;

// A per-age list's entry for this age; the ends hold outside the fitted span.
const atAge = <T>(list: readonly T[], age: number): T => {
	const [first] = REAL_FACE_TABLE.ages;
	const i = Math.max(
		0,
		Math.min(
			list.length - 1,
			Math.floor(Number.isFinite(age) ? age : 25) - first,
		),
	);
	return list[i]!;
};

// One draw: the entry whose slice of the weights `roll` lands in, in the
// table's own order (most common first). A roll is always consumed, whatever
// comes up, so the stream stays in step.
export const drawFrom = (
	weights: Weights,
	roll: number,
	keep: (key: string) => boolean = () => true,
): string | undefined => {
	const entries = Object.entries(weights).filter(([key]) => keep(key));
	const sum = entries.reduce((s, [, w]) => s + w, 0);
	let left = roll * sum;
	for (const [key, w] of entries) {
		left -= w;
		if (left < 0) {
			return key;
		}
	}
	return entries.at(-1)?.[0];
};

// The same, over numbers, lowest first - so a man held at one place in the
// draw (a fixed roll from his id) sits at the same place in it every season:
// the heaviest stubble of his age group stays the heaviest.
const drawNumber = (weights: Weights, roll: number): number | undefined => {
	const sorted = Object.entries(weights).sort(
		(a, b) => Number(a[0]) - Number(b[0]),
	);
	const value = drawFrom(Object.fromEntries(sorted), roll);
	return value === undefined ? undefined : Number(value);
};

// ------------------------------------------------------------------ PER-PLAYER TRAITS

// WHO IS EVEN SUSCEPTIBLE, DECIDED ONCE PER PLAYER AND NEVER STORED. Each
// trait is derived from the player's id: the same player always gets the same
// answer, on every device, forever, with nothing added to the save file and
// nothing to sync. Each trait has its own salt so no two are tied together.
const hashPid = (pid: number, salt: number): number => {
	let x = Math.imul(pid + 1, 2654435761) + Math.imul(salt, 40503);
	x = Math.imul(x ^ (x >>> 15), 2246822507);
	x = Math.imul(x ^ (x >>> 13), 3266489909);
	return ((x ^ (x >>> 16)) >>> 0) / 4294967296;
};

// Where a man sits in the league on one trait, 0 to 1. A man with an id gets
// the same place forever; a face drawn before its player has an id (a draft
// class being built) takes one from its stream instead.
const placeOf = (
	pid: number | undefined,
	salt: number,
	rand: () => number,
): number => (pid === undefined ? rand() : hashPid(pid, salt));

const SALT = {
	facialHair: 40,
	facialHairStyle: 41,
	stubble: 44,
	smileLine: 45,
	smileStyle: 46,
	smileSize: 47,
	eyeLine: 48,
	eyeLineStyle: 49,
	forehead: 50,
	foreheadStyle: 51,
} as const;

// ------------------------------------------------------------------ HAIR LOSS

// What a player of a given age risks losing. Hair loss is the one change the
// real faces cannot schedule - they are one season of photos - so it keeps its
// own model, measured over 8,000 replayed careers against the hand-picked
// faces of the league's real active players (shaved by choice counts, because
// on screen it is the same head):
//
//                  19-21 22-23 24-25 26-27 28-29 30-31 32-33 34-36 37-40
//   real players     1%    1%    1%    2%    2%    7%    7%    8%   13%
//   replayed         2%    3%    3%    3%    4%    5%    7%   10%   14%
//
// ONE successful roll is a big visual step, and the horseshoe between is a
// style nobody in the league wears - so a hairline that goes, goes to a shaved
// head, and only past each man's own onset age (see baldingOnsetAge). A few men
// keep what is left instead: theirs goes back at the temples and stays there
// (see hairlineGone). One change of hair in a career either way.
type AgeBand = {
	minAge: number;
	// Share of players this age with their hair gone, when a face is built.
	balding: number;
	// PER YEAR, for a player predisposed to it and past his onset, when a face
	// ages.
	baldingPerYear: number;
};

export const FACE_AGE_BANDS: AgeBand[] = [
	{ minAge: 0, balding: 0, baldingPerYear: 0 },
	{ minAge: 23, balding: 0.02, baldingPerYear: 0 },
	{ minAge: 27, balding: 0, baldingPerYear: 0 },
	{ minAge: 31, balding: 0.03, baldingPerYear: 0.08 },
];

export const bandForAge = (age: number): AgeBand => {
	let match = FACE_AGE_BANDS[0]!;
	for (const band of FACE_AGE_BANDS) {
		if (age >= band.minAge) {
			match = band;
		}
	}
	return match;
};

// The share who lose their hair over a playing career.
export const BALDING_PRONE_SHARE = 0.25;

// BALDNESS RUNS IN FAMILIES. A family's disposition is read off the family's
// own seed, and it moves the player's threshold rather than deciding for him.
// The two shares are chosen so the LEAGUE-WIDE rate is unchanged:
//   0.25 x 0.6 + 0.75 x 0.13 = 0.25
export const BALDING_PRONE_SHARE_IN_FAMILY = 0.6;
export const BALDING_PRONE_SHARE_OUT_OF_FAMILY = 0.13;

// WHEN IT STARTS: each player's own onset, from his id, and nothing at all
// before it. Thirty-one at the very earliest, with the spread running past the
// end of most careers.
export const BALDING_ONSET_MIN_AGE = 31;
export const BALDING_ONSET_SPREAD = 9;

export const baldingOnsetAge = (pid: number | undefined): number =>
	BALDING_ONSET_MIN_AGE +
	Math.floor(hashPid(pid ?? 0, 11) * BALDING_ONSET_SPREAD);

export const baldingProne = (
	pid: number | undefined,
	// The family's shared seed, when this player has relatives in the league.
	familyPid?: number,
): boolean => {
	if (pid === undefined) {
		return false;
	}
	if (familyPid === undefined || familyPid === pid) {
		return hashPid(pid, 1) < BALDING_PRONE_SHARE;
	}
	const familyProne = hashPid(familyPid, 1) < BALDING_PRONE_SHARE;
	return (
		hashPid(pid, 1) <
		(familyProne
			? BALDING_PRONE_SHARE_IN_FAMILY
			: BALDING_PRONE_SHARE_OUT_OF_FAMILY)
	);
};

// What a man's hair is once his hairline goes: shaved, or for a few left as it
// is, gone back at the temples.
export const KEEPS_RECEDING_SHARE = 0.25;
export const hairlineGone = (pid: number | undefined): string =>
	pid !== undefined && hashPid(pid, 13) < KEEPS_RECEDING_SHARE
		? HAIR_RECEDING
		: HAIR_BALD;

// Is this player both predisposed AND old enough for it to have begun?
export const baldingStarted = (
	age: number,
	pid: number | undefined,
	familyPid?: number,
): boolean =>
	Number.isFinite(age) &&
	age >= baldingOnsetAge(pid) &&
	baldingProne(pid, familyPid);

// One seed per family: the lowest id in the group, the only choice that is
// stable no matter who you start from.
export const familySeed = (
	pid: number | undefined,
	relatives: readonly { pid: number }[] | undefined,
): number | undefined => {
	if (
		pid === undefined ||
		!Array.isArray(relatives) ||
		relatives.length === 0
	) {
		return undefined;
	}
	let seed = pid;
	for (const relative of relatives) {
		if (typeof relative?.pid === "number" && relative.pid < seed) {
			seed = relative.pid;
		}
	}
	return seed;
};

// A SHAVED HEAD IS A HAIRSTYLE, NOT A DIAGNOSIS: a few men shave it by choice,
// at an age of their own, and keep it. Only from hair that is already short: a
// man with an afro or dreads keeps them.
export const SHAVES_HEAD_SHARE = 0.02;
export const SHAVES_HEAD_FROM_AGE = 22;
export const SHAVES_HEAD_SPREAD = 11;

export const shavesHead = (pid: number | undefined): boolean =>
	pid !== undefined && hashPid(pid, 3) < SHAVES_HEAD_SHARE;

export const shavesHeadAtAge = (pid: number | undefined): number =>
	SHAVES_HEAD_FROM_AGE +
	Math.floor(hashPid(pid ?? 0, 10) * (SHAVES_HEAD_SPREAD + 1));

// A CUT, SOMEWHERE IN HIS THIRTIES. Volume is a young man's hair, but a change
// of hair is the biggest change a face can make, so it is a few men, in their
// thirties, who cut it back to something short and keep it short. The cut is
// a short style the real faces of his ancestry wear (see shortCutFor). A man
// who cuts is never also taken bald: one change of hair in a career, not two.
export const CUTS_HAIR_SHARE = 0.12;
export const CUTS_HAIR_FROM_AGE = 31;
export const CUTS_HAIR_SPREAD = 5;

export const cutsHairFromAge = (pid: number | undefined): number =>
	CUTS_HAIR_FROM_AGE +
	(pid === undefined
		? 0
		: Math.floor(hashPid(pid, 14) * (CUTS_HAIR_SPREAD + 1)));
const CUT_PER_YEAR = 0.12;

export const cutsHair = (pid: number | undefined): boolean =>
	pid !== undefined && hashPid(pid, 12) < CUTS_HAIR_SHARE;

const VOLUMINOUS_HAIR = new Set<string>(HAIR_VOLUMINOUS);

// What a head of hair is cut down to: a short style, as often as the real
// faces of his ancestry wear each one.
export const shortCutFor = (
	race: Race | undefined,
	rand: () => number,
): string =>
	drawFrom(
		raceTable(race).parts.hair,
		rand(),
		(id) =>
			!VOLUMINOUS_HAIR.has(id) && id !== HAIR_BALD && id !== HAIR_THINNING,
	) ?? "short";

// The shadow a shaved scalp leaves at the least: a head that has just been
// shaved and has none reads as hairless rather than shaved.
export const SHAVED_SCALP_SHADOW = 0.15;

const shaveAlpha = (shave: string | undefined): number => {
	const match = /rgba\((?:\s*\d+\s*,){3}\s*([\d.]+)\s*\)/.exec(shave ?? "");
	const value = match ? Number.parseFloat(match[1]!) : 0;
	return Number.isFinite(value) ? value : 0;
};

// Shave the head: clear anything that was hanging off the back of it, and give
// the scalp a shadow if it has too little.
const shaveScalp = (face: FaceConfig) => {
	if (face.hairBg) {
		face.hairBg.id = "none";
	}
	if (face.head && shaveAlpha(face.head.shave) < SHAVED_SCALP_SHADOW) {
		face.head.shave = `rgba(0,0,0,${SHAVED_SCALP_SHADOW})`;
	}
};

// ------------------------------------------------------------------ FACIAL HAIR

// FACIAL HAIR COMES IN ON EACH MAN'S OWN SCHEDULE, AND THE SCHEDULES ADD UP
// TO THE REAL LEAGUE. The table gives, at every age, the share of the real
// faces wearing at least a light style, at least a connected goatee, and a
// full beard. Each man has one place in the league, fixed from his id: at any
// age, he wears the thickest tier whose share has reached past his place. So
// the man at the front grows in first and goes furthest, the man at the back
// never grows any, and the league at every age wears exactly what the real one
// does. The shares never fall with age, so nobody ever thins out.
//
// Which style he wears in a tier is drawn when he reaches it, from what the
// real faces that age wear in that tier, at a second place of his own - so a
// face built at an age and one that grew into it wear the same thing.
const LEVEL_TIER = ["none", "light", "medium", "heavy"] as const;

// How far along a style is. A style outside the catalogue (an edit, a newer
// facesjs) is left alone by aging.
export const facialHairLevel = (id: string): number => {
	if (id === "none") {
		return 0;
	}
	const tier = tierOf(id);
	if (tier === undefined) {
		return Infinity;
	}
	return tier === "heavy" ? 3 : tier === "light" ? 1 : 2;
};

// The tier a man at `place` wears at this age.
export const facialHairLevelAt = (
	age: number,
	place: number,
	race: Race | undefined,
): number => {
	const curves = raceTable(race).facialHair;
	if (place < atAge(curves.heavy, age)) {
		return 3;
	}
	if (place < atAge(curves.medium, age)) {
		return 2;
	}
	return place < atAge(curves.light, age) ? 1 : 0;
};

// The style for a tier reached at this age.
const facialHairStyle = (level: number, age: number, roll: number): string => {
	const tier = LEVEL_TIER[level] as "light" | "medium" | "heavy";
	return (
		drawFrom(
			atAge(REAL_FACE_TABLE.facialHairStyles[tier], age),
			roll,
			(id) => !NEVER_GENERATE.has(id),
		) ?? "none"
	);
};

// What a man drawn at this age is wearing: the tier his place has reached,
// in the style he picked up on reaching it.
export const facialHairForAge = (
	age: number,
	rand: () => number,
	pid?: number,
	race?: Race,
): string => {
	const place = placeOf(pid, SALT.facialHair, rand);
	const styleRoll = placeOf(pid, SALT.facialHairStyle, rand);
	const level = facialHairLevelAt(age, place, race);
	if (level === 0) {
		return "none";
	}
	// The age he reached it: the first age his place was inside its share.
	const [first] = REAL_FACE_TABLE.ages;
	let reached = Math.floor(age);
	for (let year = first; year < age; year++) {
		if (facialHairLevelAt(year, place, race) >= level) {
			reached = year;
			break;
		}
	}
	return facialHairStyle(level, reached, styleRoll);
};

// ONE SEASON OF IT. If his place has just crossed into a thicker tier this
// season, he grows into it; otherwise what he wears stays. Only a crossing
// counts, not where he stands, so a face made before these rules (or picked by
// hand) is never rewritten all at once - it changes when, and only when, the
// years would have changed it.
export const growFacialHair = (
	current: string,
	age: number,
	pid: number | undefined,
	rand: () => number,
	race?: Race,
): string => {
	const place = placeOf(pid, SALT.facialHair, rand);
	const styleRoll = placeOf(pid, SALT.facialHairStyle, rand);
	const level = facialHairLevelAt(age, place, race);
	if (
		level > facialHairLevelAt(age - 1, place, race) &&
		level > facialHairLevel(current)
	) {
		return facialHairStyle(level, age, styleRoll);
	}
	return current;
};

// STUBBLE GOES WITH WHAT IS ON THE CHIN. The real faces put cheek and scalp
// stubble (head.shave) under almost every dotted goatee and thin mustache, a
// lighter shadow under full beards, and on clean-shaven men a little more with
// every year. Drawn at a fixed place of his own, so the same man is always
// toward the same end of the range.
const stubbleWeights = (facialHair: string, age: number): Weights => {
	const { byStyle, byTier, cleanByAge } = REAL_FACE_TABLE.stubble;
	if (facialHair === "none") {
		return atAge(cleanByAge, age);
	}
	const level = facialHairLevel(facialHair);
	return (
		byStyle[facialHair] ??
		byTier[LEVEL_TIER[Math.min(3, level)] as "light" | "medium" | "heavy"] ??
		byTier.light
	);
};

const setStubble = (
	face: FaceConfig,
	age: number,
	pid: number | undefined,
	rand: () => number,
) => {
	if (!face.head) {
		return;
	}
	const value = drawNumber(
		stubbleWeights(face.facialHair?.id ?? "none", age),
		placeOf(pid, SALT.stubble, rand),
	);
	if (value !== undefined) {
		// A shaved scalp keeps at least its shadow - see shaveScalp.
		const floor = face.hair?.id === HAIR_BALD ? SHAVED_SCALP_SHADOW : 0;
		face.head.shave = `rgba(0,0,0,${Math.max(floor, value)})`;
	}
};

// ------------------------------------------------------------------ LINES

// SMILE LINES GO WITH THE MOUTH. The real faces draw a fold beside every grin,
// whatever the age, and beside a straight mouth only now and then - more often
// on a veteran. So the table gives each mouth its own share at every age, and
// a man has the fold once his place is inside his mouth's share. Eye lines and
// brow lines come in with age alone, and in the real league hardly ever.
const smileShare = (mouth: string | undefined, age: number): number =>
	atAge(
		REAL_FACE_TABLE.smileLines.byMouth[mouth ?? ""] ??
			REAL_FACE_TABLE.smileLines.otherMouth,
		age,
	);

const smileStyle = (mouth: string | undefined, roll: number): string =>
	drawFrom(
		REAL_FACE_TABLE.smileLines.styles[mouth ?? ""] ??
			REAL_FACE_TABLE.smileLines.otherStyles,
		roll,
	) ?? "line1";

type LineKind = "smile" | "eye" | "forehead";

const lineShare = (face: FaceConfig, kind: LineKind, age: number): number =>
	kind === "smile"
		? smileShare(face.mouth?.id, age)
		: atAge(REAL_FACE_TABLE.lines[kind], age);

const linePlace = (
	kind: LineKind,
	pid: number | undefined,
	rand: () => number,
) =>
	placeOf(
		pid,
		kind === "smile"
			? SALT.smileLine
			: kind === "eye"
				? SALT.eyeLine
				: SALT.forehead,
		rand,
	);

const FOREHEAD_LINE = /^forehead/;

const hasLine = (face: FaceConfig, kind: LineKind): boolean =>
	kind === "smile"
		? (face.smileLine?.id ?? "none") !== "none"
		: kind === "eye"
			? (face.eyeLine?.id ?? "none") !== "none"
			: FOREHEAD_LINE.test(face.miscLine?.id ?? "");

const drawLine = (
	face: FaceConfig,
	kind: LineKind,
	pid: number | undefined,
	rand: () => number,
) => {
	if (kind === "smile") {
		if (!face.smileLine) {
			return;
		}
		face.smileLine.id = smileStyle(
			face.mouth?.id,
			placeOf(pid, SALT.smileStyle, rand),
		);
		face.smileLine.size =
			drawNumber(
				REAL_FACE_TABLE.smileLines.size,
				placeOf(pid, SALT.smileSize, rand),
			) ?? 1;
	} else if (kind === "eye") {
		if (face.eyeLine) {
			face.eyeLine.id =
				drawFrom(
					REAL_FACE_TABLE.lines.eyeStyles,
					placeOf(pid, SALT.eyeLineStyle, rand),
				) ?? "none";
		}
	} else if (face.miscLine && (face.miscLine.id ?? "none") === "none") {
		// Brow lines share a slot with freckles and chin marks, which are not
		// age: a man who has one keeps it and goes without the brow lines.
		face.miscLine.id =
			drawFrom(
				REAL_FACE_TABLE.lines.foreheadStyles,
				placeOf(pid, SALT.foreheadStyle, rand),
			) ?? "none";
	}
};

const clearLine = (face: FaceConfig, kind: LineKind) => {
	if (kind === "smile" && face.smileLine) {
		face.smileLine.id = "none";
	} else if (kind === "eye" && face.eyeLine) {
		face.eyeLine.id = "none";
	} else if (
		kind === "forehead" &&
		FOREHEAD_LINE.test(face.miscLine?.id ?? "")
	) {
		face.miscLine.id = "none";
	}
};

const LINE_KINDS: readonly LineKind[] = ["smile", "eye", "forehead"];

// The lines a face built at this age has.
const setLinesForAge = (
	face: FaceConfig,
	age: number,
	pid: number | undefined,
	rand: () => number,
) => {
	for (const kind of LINE_KINDS) {
		const place = linePlace(kind, pid, rand);
		if (place < lineShare(face, kind, age)) {
			drawLine(face, kind, pid, rand);
		} else {
			clearLine(face, kind);
		}
	}
};

// ------------------------------------------------------------------ WRINKLE LEVELS

// The crowd's faces (socialFaces.ts) age by levels - 0 none, 1 smile, 2 + eyes,
// 3 + brow - with one style per feature fixed from their id. Players' lines
// come from the table above; these stay for the crowd.
const SMILE_LINES = ["line1", "line2", "line3", "line4"] as const;
const EYE_LINES = [
	"line1",
	"line2",
	"line3",
	"line4",
	"line5",
	"line6",
] as const;
const FOREHEAD_LINES = [
	"forehead1",
	"forehead2",
	"forehead3",
	"forehead4",
	"forehead5",
] as const;

export const MAX_WRINKLE_LEVEL = 3;

const pickStable = <T>(
	list: readonly T[],
	pid: number | undefined,
	salt: number,
): T => list[Math.floor(hashPid(pid ?? 0, salt) * list.length)]!;

export const lineStylesFor = (pid: number | undefined) => ({
	smile: pickStable(SMILE_LINES, pid, 5),
	eye: pickStable(EYE_LINES, pid, 6),
	forehead: pickStable(FOREHEAD_LINES, pid, 7),
});

// Read the level back off a face. Highest feature present wins.
export const wrinkleLevelOf = (face: FaceConfig): number => {
	if ((FOREHEAD_LINES as readonly string[]).includes(face?.miscLine?.id)) {
		return 3;
	}
	if (face?.eyeLine?.id && face.eyeLine.id !== "none") {
		return 2;
	}
	if (face?.smileLine?.id && face.smileLine.id !== "none") {
		return 1;
	}
	return 0;
};

export const applyWrinkles = (
	face: FaceConfig,
	level: number,
	pid?: number,
	size?: number,
) => {
	const capped = Math.max(0, Math.min(MAX_WRINKLE_LEVEL, level));
	const styles = lineStylesFor(pid);

	// A mark the face already carries is kept exactly as it is: a feature
	// never switches style.
	const keep = (
		current: string | undefined,
		wanted: boolean,
		fallback: string,
	) => (!wanted ? "none" : current && current !== "none" ? current : fallback);

	face.smileLine.id = keep(face.smileLine?.id, capped >= 1, styles.smile);
	face.eyeLine.id = keep(face.eyeLine?.id, capped >= 2, styles.eye);

	const misc = face.miscLine?.id ?? "none";
	if (misc === "none" || (FOREHEAD_LINES as readonly string[]).includes(misc)) {
		face.miscLine.id = keep(misc, capped >= 3, styles.forehead);
	}

	if (size !== undefined) {
		face.smileLine.size = size;
	}
};

// ------------------------------------------------------------------ COLOUR

// COLOR VARIETY: a small nudge to each colour's lightness, so no two players
// share an exact colour. Light hair takes a much smaller one: brightening a
// blond by a tenth turns it from hair into a highlighter.
const SKIN_JITTER = 0.06;
const HAIR_JITTER = 0.1;
const LIGHT_HAIR_JITTER = 0.03;

const rgbToHex = (rgb: [number, number, number]): string =>
	`#${rgb
		.map((v) =>
			Math.max(0, Math.min(255, Math.round(v)))
				.toString(16)
				.padStart(2, "0"),
		)
		.join("")}`;

const rgbToHsl = ([r, g, b]: [number, number, number]): [
	number,
	number,
	number,
] => {
	const R = r / 255;
	const G = g / 255;
	const B = b / 255;
	const max = Math.max(R, G, B);
	const min = Math.min(R, G, B);
	const l = (max + min) / 2;
	if (max === min) {
		return [0, 0, l];
	}
	const d = max - min;
	const s = l > 0.5 ? d / (2 - max - min) : d / (max + min);
	let h: number;
	if (max === R) {
		h = (G - B) / d + (G < B ? 6 : 0);
	} else if (max === G) {
		h = (B - R) / d + 2;
	} else {
		h = (R - G) / d + 4;
	}
	return [h * 60, s, l];
};

const hslToRgb = ([h, s, l]: [number, number, number]): [
	number,
	number,
	number,
] => {
	const hue = (((h % 360) + 360) % 360) / 360;
	if (s === 0) {
		return [l * 255, l * 255, l * 255];
	}
	const q = l < 0.5 ? l * (1 + s) : l + s - l * s;
	const p = 2 * l - q;
	const channel = (t0: number) => {
		let t = t0;
		if (t < 0) {
			t += 1;
		}
		if (t > 1) {
			t -= 1;
		}
		if (t < 1 / 6) {
			return p + (q - p) * 6 * t;
		}
		if (t < 1 / 2) {
			return q;
		}
		if (t < 2 / 3) {
			return p + (q - p) * (2 / 3 - t) * 6;
		}
		return p;
	};
	return [
		channel(hue + 1 / 3) * 255,
		channel(hue) * 255,
		channel(hue - 1 / 3) * 255,
	];
};

const hexLightness = (hex: string): number =>
	/^#[\da-f]{6}$/i.test(hex) ? rgbToHsl(hexToRgb(hex))[2] : 0;

// The same luminance the fitting script splits skin by.
const luminance = (hex: string): number => {
	const [r, g, b] = hexToRgb(hex);
	return (0.2126 * r + 0.7152 * g + 0.0722 * b) / 255;
};

export const jitterColor = (
	hex: string,
	rand: () => number,
	amount: number,
): string => {
	if (!/^#[\da-f]{6}$/i.test(hex)) {
		return hex;
	}
	const factor = 1 + (rand() * 2 - 1) * amount;
	return rgbToHex(
		hexToRgb(hex).map((v) => v * factor) as [number, number, number],
	);
};

// Degrees, and a share of the saturation.
const SKIN_HUE_JITTER = 4;
const SKIN_SATURATION_JITTER = 0.12;

// A tone somewhere between two neighbouring anchors, with an undertone of its
// own: two men can share a shade and still not share a colour.
export const skinToneAt = (
	race: Race,
	rand: () => number,
): { color: string; depth: number } => {
	const tones = SKIN_TONES[race];
	const i = Math.min(tones.length - 2, Math.floor(rand() * (tones.length - 1)));
	const t = rand();
	const a = hexToRgb(tones[i]!);
	const b = hexToRgb(tones[i + 1]!);
	const mixed = a.map((v, k) => v + (b[k]! - v) * t) as [
		number,
		number,
		number,
	];
	const [h, sat, l] = rgbToHsl(mixed);
	const hue = h + (rand() * 2 - 1) * SKIN_HUE_JITTER;
	const saturation = Math.max(
		0,
		Math.min(1, sat * (1 + (rand() * 2 - 1) * SKIN_SATURATION_JITTER)),
	);
	return {
		color: rgbToHex(hslToRgb([hue, saturation, l])),
		depth: (i + t) / (tones.length - 1),
	};
};

export const skinTone = (race: Race, rand: () => number): string =>
	skinToneAt(race, rand).color;

// HAIR COLOUR GOES WITH THE SKIN: the real faces' colours for his ancestry,
// from the lighter- or darker-skinned half of it - a fair man is the one with
// the brown or blond hair.
export const hairColorFor = (
	race: Race | undefined,
	skin: string,
	rand: () => number,
): string => {
	const { skinSplit, lighterSkin, darkerSkin } = raceTable(race).hairColor;
	const lighter = /^#[\da-f]{6}$/i.test(skin) && luminance(skin) >= skinSplit;
	return drawFrom(lighter ? lighterSkin : darkerSkin, rand()) ?? "#0f0902";
};

// ------------------------------------------------------------------ AGING DIALS

// EVERY MAN AGES AT HIS OWN PACE, from a bit over half the league rate to
// half again as fast, fixed from his id.
export const AGING_PACE_MIN = 0.6;
export const AGING_PACE_SPREAD = 0.9;

export const agingPace = (pid: number | undefined): number =>
	pid === undefined ? 1 : AGING_PACE_MIN + hashPid(pid, 21) * AGING_PACE_SPREAD;

// A per-year rate at this player's pace, as an exact number of thousandths,
// so a face aged a season at a time and one built at an age add up to the
// same thing.
const atPace = (rate: number, pid: number | undefined): number =>
	Math.round(rate * agingPace(pid) * 1000) / 1000;

const roundGrowth = (v: number): number => Math.round(v * 1000) / 1000;

// FILLING OUT: what the real faces put on past FATNESS_START_AGE beyond what
// their weight explains, at each man's pace. Small and one-way.
const FATNESS_START_AGE = REAL_FACE_TABLE.build.fatnessFromAge;
const FATNESS_MAX = 1;

export const fatnessPerYear = (pid: number | undefined): number =>
	atPace(REAL_FACE_TABLE.build.fatnessPerYear, pid);

// THE PARTS THAT KEEP LENGTHENING. Ears and noses really do get bigger with
// age (cartilage loses its elasticity and gravity does the rest), about seven
// percent over a career. Exact thousandths, so the stepwise and the
// all-at-once sums agree. They are also what keeps a career from being
// pixel-identical between steps.
const GROWTH_START_AGE = 19;
const EAR_GROWTH_PER_YEAR = 0.004;
const EAR_SIZE_MAX = 1.5;
const NOSE_GROWTH_PER_YEAR = 0.003;
export const NOSE_SIZE_MAX = 1.15;

const growthYears = (age: number): number =>
	Math.max(0, Math.floor(age) - GROWTH_START_AGE);

export const earGrowthByAge = (age: number): number =>
	growthYears(age) * EAR_GROWTH_PER_YEAR;

export const noseGrowthByAge = (age: number): number =>
	growthYears(age) * NOSE_GROWTH_PER_YEAR;

export const fatnessGainByAge = (age: number, pid?: number): number =>
	roundGrowth(
		Math.max(0, Math.floor(age) - FATNESS_START_AGE) * fatnessPerYear(pid),
	);

// THE EYES COME DOWN AT THE OUTSIDE: the outer corner sits on a tendon that
// slackens over a lifetime. A negative eye angle drops the outer corner. The
// brow angle reads as expression, not age, and is left alone.
const EYE_DROOP_PER_YEAR = 0.12;
export const EYE_ANGLE_AGED_MIN = -10;

// Some faces weather less, at any age, and hold their eyes up longer.
export const WEATHERS_LESS_SHARE = 0.25;
const EYE_DROOP_WEATHERS_LESS = 0.6;

export const weathersLess = (pid: number | undefined): boolean =>
	pid !== undefined && hashPid(pid, 4) < WEATHERS_LESS_SHARE;

export const eyeDroopPerYear = (pid: number | undefined): number =>
	atPace(
		EYE_DROOP_PER_YEAR * (weathersLess(pid) ? EYE_DROOP_WEATHERS_LESS : 1),
		pid,
	);

export const eyeDroopByAge = (age: number, pid: number | undefined): number =>
	growthYears(age) * eyeDroopPerYear(pid);

// ------------------------------------------------------------------ RACE

// WHAT ANCESTRY A FACE WAS DRAWN FOR, read back off its skin - a player does
// not store his race, and facesjs keeps nothing.
export const inferRaceFromFace = (face: FaceConfig): Race | undefined =>
	raceOfSkin(face?.body?.color);

// THE OLD DARK BROWN, ON A FACE THAT READS AS BLACK. An earlier cut of the
// hair colours gave Black players a dark brown that rendered as plainly brown
// hair. Recognised by what it is - warm, clearly coloured, lighter than any
// near-black but far darker than a colour anyone chooses - and swapped for a
// near-black picked from the old colour, so the same man gets the same one on
// every device and in every season of his history.
const NEAR_BLACKS = ["#141110", "#1a1613", "#211c19", "#272421"];

export const fixBrownHairOnBlackFace = (face: FaceConfig): boolean => {
	const color = face?.hair?.color;
	if (
		typeof color !== "string" ||
		!/^#[\da-f]{6}$/i.test(color) ||
		inferRaceFromFace(face) !== "black"
	) {
		return false;
	}
	const rgb = hexToRgb(color);
	const [h, saturation, l] = rgbToHsl(rgb);
	if (l <= 0.15 || l > 0.3 || saturation < 0.18 || h < 5 || h > 50) {
		return false;
	}
	face.hair.color =
		NEAR_BLACKS[(rgb[0] + rgb[1] + rgb[2]) % NEAR_BLACKS.length]!;
	return true;
};

// ------------------------------------------------------------------ DRAWING A FACE

// The features drawn from the table. A relative's face redraws only the ones
// facesjs changed from his father's (see face.ts).
export const DRAWN_PARTS = [
	"head",
	"eye",
	"eyebrow",
	"nose",
	"mouth",
	"ear",
	"hair",
	"body",
] as const;
export type DrawnPart = (typeof DRAWN_PARTS)[number];

// The build band a weight for height falls in.
const buildBand = (bmi: number | undefined, rand: () => number): number => {
	const edges = REAL_FACE_TABLE.build.bmiEdges;
	if (bmi === undefined || !Number.isFinite(bmi)) {
		// No body to go on: any band, as often as each holds real players.
		return Math.min(edges.length, Math.floor(rand() * (edges.length + 1)));
	}
	return edges.filter((edge) => bmi >= edge).length;
};

const drawParts = (
	face: FaceConfig,
	race: Race | undefined,
	rand: () => number,
	parts: ReadonlySet<DrawnPart>,
	everything: boolean,
	bmi: number | undefined,
) => {
	const table = raceTable(race);
	// In the order the links run (see the table's links): a part drawn after
	// its parent leans the way the real faces lean beside that parent.
	const { order, parent, lift } = REAL_FACE_TABLE.links;
	for (const part of order) {
		const roll = rand();
		const target = (face as any)[part];
		if (!parts.has(part) || !target) {
			continue;
		}
		const up = parent[part];
		const leans = up ? lift[part]?.[(face as any)[up]?.id] : undefined;
		const weights = leans
			? Object.fromEntries(
					Object.entries(table.parts[part]).map(([id, w]) => [
						id,
						w * (leans[id] ?? 1),
					]),
				)
			: table.parts[part];
		target.id = drawFrom(weights, roll) ?? target.id;
	}
	if (parts.has("hair") && face.hairBg) {
		const roll = rand();
		face.hairBg.id =
			drawFrom(REAL_FACE_TABLE.hairBacks[face.hair.id] ?? { none: 1 }, roll) ??
			"none";
	}
	if (parts.has("mouth") && face.smileLine) {
		// A new mouth takes the fold that goes with it (see setLinesForAge).
		face.smileLine.id = "none";
	}
	if (!everything) {
		return;
	}

	const roll = () => rand();
	if (face.accessories) {
		face.accessories.id = drawFrom(table.accessories, roll()) ?? "none";
	}
	if (face.glasses) {
		face.glasses.id = drawFrom(table.glasses, roll()) ?? "none";
	}
	if (face.miscLine) {
		face.miscLine.id = drawFrom(table.marks, roll()) ?? "none";
	}

	const { dials } = REAL_FACE_TABLE;
	const eyeAngle = drawNumber(dials.eyeAngle, roll());
	const browAngle = drawNumber(dials.eyebrowAngle, roll());
	const noseSize = drawNumber(dials.noseSize, roll());
	const earSize = drawNumber(dials.earSize, roll());
	if (face.eye && eyeAngle !== undefined) {
		face.eye.angle = eyeAngle;
	}
	if (face.eyebrow && browAngle !== undefined) {
		face.eyebrow.angle = browAngle;
	}
	if (face.nose && noseSize !== undefined) {
		face.nose.size = Math.min(NOSE_SIZE_MAX, noseSize);
	}
	if (face.ear && earSize !== undefined) {
		face.ear.size = Math.min(EAR_SIZE_MAX, earSize);
	}
	for (const part of ["hair", "mouth", "nose"] as const) {
		const flip = roll() < dials.flips[part];
		const target = face[part] as { flip?: boolean } | undefined;
		if (target && "flip" in target) {
			target.flip = flip;
		}
	}

	const band = buildBand(bmi, rand);
	const fatness = drawNumber(REAL_FACE_TABLE.build.fatness[band]!, roll());
	const size = drawNumber(REAL_FACE_TABLE.build.bodySize[band]!, roll());
	if (fatness !== undefined && typeof face.fatness === "number") {
		face.fatness = fatness;
	}
	if (size !== undefined && face.body) {
		face.body.size = size;
	}
};

// EVERY SEASON A PLAYER HAS ALREADY LIVED, run through the aging rules at once.
//
// Turning the setting on only affects faces generated afterwards, so an
// established league keeps a roster of unaged faces forever. This replays the
// career that already happened: normalise him to what he should have looked
// like as a rookie, then age him one year at a time up to today, handing each
// change to the caller so it can be kept as history.
export const applyFaceAgingHistory = ({
	face,
	rookieAge,
	currentAge,
	pid,
	familyPid,
	race,
	rand = faceStream(),
	onChange,
	onYear,
}: {
	face: FaceConfig;
	rookieAge: number;
	currentAge: number;
	pid?: number;
	familyPid?: number;
	race?: Race;
	rand?: () => number;
	// A season the look took a step in (see ageFace's return).
	onChange?: (age: number) => void;
	// Every season, the first one included, with the face as it was that
	// season - which is what a per-season history is built from.
	onYear?: (age: number) => void;
}) => {
	const startAge = Math.min(rookieAge, currentAge);
	applyRealisticFace(face, {
		age: startAge,
		race: race ?? inferRaceFromFace(face),
		pid,
		// This man already has his colours and his features. Replaying his
		// career is not an occasion to give him new ones.
		keepColors: true,
		rand,
	});
	onYear?.(startAge);

	for (let age = startAge + 1; age <= currentAge; age++) {
		if (ageFace(face, age, pid, rand, familyPid)) {
			onChange?.(age);
		}
		onYear?.(age);
	}
};

// Build a face for this player at this age, from the real faces. Mutates,
// matching how facesjs itself is used here.
export const applyRealisticFace = (
	face: FaceConfig,
	{
		age,
		race,
		pid,
		// Leave the skin and hair colour exactly as they arrived: a relative
		// (his father's colours ARE the family resemblance) or a career replay
		// (a man's colours are his own).
		keepColors = false,
		// The features likewise, for the same two callers.
		keepFeatures = keepColors,
		// A relative's face: the features facesjs changed from his father's,
		// drawn fresh from the table; the rest stay the family's.
		redraw,
		// Weight for height, which sets the build. Unknown: any build.
		bmi,
		rand = faceStream(),
	}: {
		age: number;
		race?: Race;
		pid?: number;
		keepColors?: boolean;
		keepFeatures?: boolean;
		redraw?: readonly DrawnPart[];
		bmi?: number;
		rand?: () => number;
	},
) => {
	const band = bandForAge(age);
	// The real faces of his ancestry; for a face nobody gave an ancestry to,
	// the ancestry its skin reads as.
	const group = race ?? inferRaceFromFace(face);

	if (!keepFeatures) {
		drawParts(face, group, rand, new Set(DRAWN_PARTS), true, bmi);
		// The build drawn is a rookie's; the years already lived go on top.
		if (typeof face.fatness === "number") {
			face.fatness = Math.min(
				FATNESS_MAX,
				roundGrowth(face.fatness + fatnessGainByAge(age, pid)),
			);
		}
	} else {
		if (redraw && redraw.length > 0) {
			drawParts(face, group, rand, new Set(redraw), false, bmi);
		}
		if (typeof face.fatness === "number") {
			face.fatness = Math.min(
				FATNESS_MAX,
				roundGrowth(face.fatness + fatnessGainByAge(age, pid)),
			);
		}
	}

	face.facialHair.id = facialHairForAge(age, rand, pid, group);
	setStubble(face, age, pid, rand);

	// The cut he may already have had by this age - see cutsHair.
	if (cutsHair(pid) && VOLUMINOUS_HAIR.has(face.hair.id)) {
		for (let year = cutsHairFromAge(pid); year <= age; year++) {
			if (rand() < CUT_PER_YEAR) {
				face.hair.id = shortCutFor(group, rand);
				if (face.hairBg) {
					face.hairBg.id = "none";
				}
				break;
			}
		}
	}

	// facesjs draws the horseshoe as one of its ordinary styles; nothing in
	// the league wears one, so on a face that has it it becomes a short cut.
	if (face.hair.id === HAIR_THINNING) {
		face.hair.id = shortCutFor(group, rand);
	}

	// Hairline. A face BUILT at some age asks the same question ageFace asks:
	// is this player old enough for his own balding to have started? The onset
	// only - `band.balding` is already the population share.
	const shaved = face.hair.id === HAIR_BALD || face.hair.id === HAIR_RECEDING;
	const couldBeBalding =
		Number.isFinite(age) &&
		age >= baldingOnsetAge(pid) &&
		!VOLUMINOUS_HAIR.has(face.hair.id) &&
		!cutsHair(pid);
	if (couldBeBalding && !shaved && rand() < band.balding) {
		face.hair.id = hairlineGone(pid);
		if (face.hairBg) {
			face.hairBg.id = "none";
		}
	}
	if (face.hair.id === HAIR_BALD) {
		shaveScalp(face);
	}

	setLinesForAge(face, age, pid, rand);

	if (!keepColors) {
		// Skin across the whole range when the ancestry is known, the library's
		// pick nudged when it is not; hair after skin, because it goes with it.
		const skin = race === undefined ? undefined : skinToneAt(race, rand);
		face.body.color = jitterColor(
			skin?.color ?? face.body.color,
			rand,
			SKIN_JITTER,
		);
		const hair = hairColorFor(group, face.body.color, rand);
		face.hair.color = jitterColor(
			hair,
			rand,
			hexLightness(hair) > 0.4 ? LIGHT_HAIR_JITTER : HAIR_JITTER,
		);
	}

	// The years of growth this age has already had, added last so nothing
	// above can overwrite it: a face built at 34 wears the ears and nose one
	// aged to 34 would.
	if (typeof face.ear?.size === "number") {
		face.ear.size = roundGrowth(
			Math.min(EAR_SIZE_MAX, face.ear.size + earGrowthByAge(age)),
		);
	}
	if (typeof face.nose?.size === "number") {
		face.nose.size = roundGrowth(
			Math.min(NOSE_SIZE_MAX, face.nose.size + noseGrowthByAge(age)),
		);
	}
	if (typeof face.eye?.angle === "number") {
		face.eye.angle = roundGrowth(
			Math.max(EYE_ANGLE_AGED_MIN, face.eye.angle - eyeDroopByAge(age, pid)),
		);
	}
};

// One year older. Returns true if the look took a step, so the caller only
// records the seasons something visible happened.
export const ageFace = (
	face: FaceConfig,
	age: number,
	pid?: number,
	rand: () => number = faceStream(),
	// The family's shared seed, so baldness runs in one - see baldingProne.
	familyPid?: number,
): boolean => {
	const band = bandForAge(age);
	const race = inferRaceFromFace(face);
	let changed = false;

	// Facial hair: a tier he has just reached, in the style he reaches it in,
	// with the stubble that goes under it.
	const grown = growFacialHair(face.facialHair.id, age, pid, rand, race);
	if (grown !== face.facialHair.id) {
		face.facialHair.id = grown;
		setStubble(face, age, pid, rand);
		changed = true;
	}

	// Lines, the season his place comes inside their share. Never taken away.
	for (const kind of LINE_KINDS) {
		const place = linePlace(kind, pid, rand);
		if (
			!hasLine(face, kind) &&
			place < lineShare(face, kind, age) &&
			place >= lineShare(face, kind, age - 1)
		) {
			drawLine(face, kind, pid, rand);
			if (hasLine(face, kind)) {
				changed = true;
			}
		}
	}

	// THE HAIR HE CHOSE: a man who shaves his head does it once, at his own
	// age, from short hair only.
	if (
		shavesHead(pid) &&
		age >= shavesHeadAtAge(pid) &&
		face.hair.id !== HAIR_BALD &&
		!VOLUMINOUS_HAIR.has(face.hair.id)
	) {
		face.hair.id = HAIR_BALD;
		shaveScalp(face);
		changed = true;
	}

	// THE CUT - see cutsHair. Only ever from volume to short.
	if (
		cutsHair(pid) &&
		age >= cutsHairFromAge(pid) &&
		VOLUMINOUS_HAIR.has(face.hair.id) &&
		rand() < CUT_PER_YEAR
	) {
		face.hair.id = shortCutFor(race, rand);
		if (face.hairBg) {
			face.hairBg.id = "none";
		}
		changed = true;
	}

	// Hairlines only ever go one way, and only for players who were ever going
	// to lose it. One rung, from short hair to the razor; volume and a man who
	// has had his one cut are left alone.
	if (
		baldingStarted(age, pid, familyPid) &&
		face.hair.id !== HAIR_BALD &&
		face.hair.id !== HAIR_RECEDING &&
		!VOLUMINOUS_HAIR.has(face.hair.id) &&
		!cutsHair(pid) &&
		rand() < band.baldingPerYear
	) {
		face.hair.id =
			face.hair.id === HAIR_THINNING ? HAIR_BALD : hairlineGone(pid);
		if (face.hair.id === HAIR_BALD) {
			shaveScalp(face);
		} else if (face.hairBg) {
			face.hairBg.id = "none";
		}
		changed = true;
	}

	// THE CONTINUOUS HALF, never recorded on its own: filling out, ears and
	// nose lengthening, eyes coming down at the outside.
	if (typeof face.fatness === "number" && age > FATNESS_START_AGE) {
		face.fatness = roundGrowth(
			Math.min(FATNESS_MAX, face.fatness + fatnessPerYear(pid)),
		);
	}
	if (age > GROWTH_START_AGE) {
		if (typeof face.ear?.size === "number") {
			face.ear.size = roundGrowth(
				Math.min(EAR_SIZE_MAX, face.ear.size + EAR_GROWTH_PER_YEAR),
			);
		}
		if (typeof face.nose?.size === "number") {
			face.nose.size = roundGrowth(
				Math.min(NOSE_SIZE_MAX, face.nose.size + NOSE_GROWTH_PER_YEAR),
			);
		}
		if (typeof face.eye?.angle === "number") {
			face.eye.angle = roundGrowth(
				Math.max(EYE_ANGLE_AGED_MIN, face.eye.angle - eyeDroopPerYear(pid)),
			);
		}
	}

	return changed;
};
