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
// nearest old one had - see FACIAL_HAIR_STOOD_FOR.)
//
// And faces AGE. A face is generated once and kept forever, so at the age a
// man's own schedule says, his facial hair comes in and fills out, big hair is
// cut short, a straight mouth turns into a grin, a headband goes on, lines set
// in and heads are shaved, while hairlines, ears, noses, eyes and builds move a
// little every season. The table says how much of the real league has each of
// those at every age, and the schedules add up to it. Every one is one-way,
// which is what lets a face be stored once and replayed from any age without
// ever contradicting itself, and each man's schedule is fixed from his id, so
// a face BUILT at an age and one AGED there come out the same.

import { dialRanges, withoutRetired, type FaceConfig } from "facesjs";
import { makeSeededRandom } from "../../common/random.ts";
import type { Race } from "../../common/types.ts";
import realFaceTable from "../data/realFaceTable.json";
import {
	FACIAL_HAIR_STOOD_FOR,
	GRINS,
	HAIR_BALD,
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
	glasses: Weights;
	marks: Weights;
	// By age: of the big hair he came in with, the share still worn; and the
	// share with a shaved head, a grin, a headband.
	bigHair: number[];
	shaved: number[];
	grin: number[];
	headband: number[];
	// What big hair is cut to, and which headband.
	shortHair: Weights;
	headbands: Weights;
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
// FACIAL_HAIR_STOOD_FOR). In place, so a roll lands on the same kind of beard it
// did before, and the rest of the face is drawn as it was.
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
	stoodFor: StoodFor,
): Record<string, T> => {
	const out = { ...byId };
	for (const [id, others] of Object.entries(stoodFor)) {
		for (const other of Object.keys(others)) {
			if (byId[id] !== undefined && out[other] === undefined) {
				out[other] = byId[id];
			}
		}
	}
	return out;
};

const withNewDrawings = (table: RealFaceTable): RealFaceTable => {
	const styles = (list: Weights[]) =>
		list.map((weights) => divided(weights, FACIAL_HAIR_STOOD_FOR));
	return {
		...table,
		facialHairStyles: {
			light: styles(table.facialHairStyles.light),
			medium: styles(table.facialHairStyles.medium),
			heavy: styles(table.facialHairStyles.heavy),
		},
		stubble: {
			...table.stubble,
			byStyle: alsoFor(table.stubble.byStyle, FACIAL_HAIR_STOOD_FOR),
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

// WHERE A MAN SITS IN THE LEAGUE, ONCE PER TRAIT AND NEVER STORED. Each trait
// is a number from 0 to 1 worked out from the player's id: the same player
// always gets the same one, on every device, forever, with nothing added to
// the save file and nothing to sync. The table says what share of the league
// has a thing at an age; he has it from the first age his place is inside that
// share. Each trait has its own salt so no two are tied together.
const hashPid = (pid: number, salt: number): number => {
	let x = Math.imul(pid + 1, 2654435761) + Math.imul(salt, 40503);
	x = Math.imul(x ^ (x >>> 15), 2246822507);
	x = Math.imul(x ^ (x >>> 13), 3266489909);
	return ((x ^ (x >>> 16)) >>> 0) / 4294967296;
};

const SALT = {
	hairLoss: 1,
	hairCut: 12,
	hairCutStyle: 13,
	hairStyle: 14,
	pace: 21,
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
	grin: 52,
	grinStyle: 53,
	restStyle: 54,
	headband: 55,
	headbandStyle: 56,
} as const;
type Trait = keyof typeof SALT;
export type Places = Record<Trait, number>;

// Which of a family's traits a man goes by (see baldness below).
const FAMILY_SALT = 9;
export const HAIR_LOSS_IN_FAMILY = 0.6;

// All of a man's places. A face drawn before its player has an id takes them
// from its stream instead, all at once, so it is one man for as long as the
// caller holds on to them - and is dressed again as himself once he has an id
// (see settleFace in face.ts).
//
// BALDNESS RUNS IN FAMILIES: a man with a father, a son or a brother in the
// league (familyPid, the family's shared seed) more often than not has the
// family's place in it rather than one of his own. Every place is as likely
// either way, so the league as a whole loses as much hair as it would.
export const placesOf = (
	pid: number | undefined,
	familyPid: number | undefined,
	rand: () => number,
): Places => {
	const places = {} as Places;
	for (const [trait, salt] of Object.entries(SALT) as [Trait, number][]) {
		places[trait] = pid === undefined ? rand() : hashPid(pid, salt);
	}
	if (
		pid !== undefined &&
		familyPid !== undefined &&
		hashPid(pid, FAMILY_SALT) < HAIR_LOSS_IN_FAMILY
	) {
		places.hairLoss = hashPid(familyPid, SALT.hairLoss);
	}
	return places;
};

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

// The first age a man at `place` is inside a share that only grows with age.
// Undefined: he never is.
const ageReached = (
	shareAt: (age: number) => number,
	place: number,
): number | undefined => {
	const [first, last] = REAL_FACE_TABLE.ages;
	for (let age = first; age <= last; age++) {
		if (place < shareAt(age)) {
			return age;
		}
	}
	return undefined;
};

// ------------------------------------------------------------------ HAIR

// WHAT THE YEARS DO TO HIS HAIR, all of it from the real faces. Young players
// wear big hair and older ones mostly do not, so a share of the men who came
// in with an afro, braids or a mop cut it short, most of them around thirty,
// to what the older men of their ancestry wear. And a few shave it off: one in
// a hundred by choice while young, one in ten or fifteen by the end of a
// career. A man who will shave a big head of hair cuts it short first, some
// seasons before: dreads one season and a bare scalp the next reads as a
// different man.
const CUT_BEFORE_SHAVED = 3;

export type HairPlan = {
	// The first age he wears it short, and shaved.
	cutAge: number;
	shavedAge: number;
};
export const hairPlanFor = (
	race: Race | undefined,
	places: Pick<Places, "hairLoss" | "hairCut">,
): HairPlan => {
	const { bigHair, shaved } = raceTable(race);
	const shavedAge =
		ageReached((age) => atAge(shaved, age), places.hairLoss) ?? Infinity;
	const cutAge =
		ageReached((age) => 1 - atAge(bigHair, age), places.hairCut) ?? Infinity;
	return {
		cutAge: Math.min(cutAge, shavedAge - CUT_BEFORE_SHAVED),
		shavedAge,
	};
};

// THE HAIRLINE GOES BACK, a little every season from its late twenties on: a
// finger's width on most men by the end of a career, a good deal on the ones
// near the losing end of the league, and as far as it goes on a man who will
// shave his head, by the season he does. (faces.js has no drawing between a
// full head of hair and a horseshoe nobody in the league wears, but the
// hairline of any haircut can be moved.) In faces.js's own units, up.
export const HAIRLINE_FROM_AGE = 27;
const HAIRLINE_TO_AGE = 40;
const HAIRLINE_MIN = dialRanges["hair.hairline"][0];
const HAIRLINE_LOST = 27;
const HAIRLINE_MOST = 9;
const HAIRLINE_NEAR = 13;
const HAIRLINE_NEAR_SHARE = 0.12;

export const hairlineBackAt = (
	age: number,
	race: Race | undefined,
	places: Pick<Places, "hairLoss" | "hairCut">,
): number => {
	const { shavedAge } = hairPlanFor(race, places);
	const from = HAIRLINE_FROM_AGE;
	const through = (to: number) =>
		Math.max(0, Math.min(1, (Math.floor(age) - from) / (to - from)));
	if (shavedAge < Infinity) {
		// (Shaved this young, he chose it: there was nothing wrong with it.)
		return shavedAge <= from + 1
			? 0
			: roundGrowth(HAIRLINE_LOST * through(shavedAge));
	}
	const shaved = raceTable(race).shaved.at(-1)!;
	const total =
		HAIRLINE_MOST +
		HAIRLINE_NEAR *
			Math.exp(-(places.hairLoss - shaved) / HAIRLINE_NEAR_SHARE);
	return roundGrowth(total * through(HAIRLINE_TO_AGE));
};

const moveHairline = (face: FaceConfig, back: number) => {
	if (back === 0 || !face.hair) {
		return;
	}
	face.hair.hairline = roundGrowth(
		Math.max(HAIRLINE_MIN, (face.hair.hairline ?? 0) - back),
	);
};

const VOLUMINOUS_HAIR = new Set<string>(HAIR_VOLUMINOUS);
const isBigHair = (face: FaceConfig) => VOLUMINOUS_HAIR.has(face.hair.id);

// What a head of hair is cut down to.
export const shortCutFor = (race: Race | undefined, roll: number): string =>
	drawFrom(raceTable(race).shortHair, roll) ?? "short";

const cutShort = (face: FaceConfig, race: Race | undefined, places: Places) => {
	face.hair.id = shortCutFor(race, places.hairCutStyle);
	if (face.hairBg) {
		face.hairBg.id = "none";
	}
};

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
	face.hair.id = HAIR_BALD;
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
	places: Pick<Places, "facialHair" | "facialHairStyle">,
	race?: Race,
): string => {
	const { facialHair: place, facialHairStyle: styleRoll } = places;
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
	places: Pick<Places, "facialHair" | "facialHairStyle">,
	race?: Race,
): string => {
	const { facialHair: place, facialHairStyle: styleRoll } = places;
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

const stubbleAt = (facialHair: string, age: number, places: Places) =>
	drawNumber(stubbleWeights(facialHair, age), places.stubble);

const setStubble = (face: FaceConfig, age: number, places: Places) => {
	if (!face.head) {
		return;
	}
	const value = stubbleAt(face.facialHair?.id ?? "none", age, places);
	if (value !== undefined) {
		// A shaved scalp keeps at least its shadow - see shaveScalp.
		const floor = face.hair?.id === HAIR_BALD ? SHAVED_SCALP_SHADOW : 0;
		face.head.shave = `rgba(0,0,0,${Math.max(floor, value)})`;
	}
};

// The heaviest shadow a clean-shaven man at his place has had by this age: a
// boy's chin gets a man's shadow, and never the other way round.
const cleanShadowBy = (age: number, places: Places): number => {
	let most = 0;
	for (let year = REAL_FACE_TABLE.ages[0]; year <= age; year++) {
		most = Math.max(most, stubbleAt("none", year, places) ?? 0);
	}
	return most;
};

const setCleanShadow = (face: FaceConfig, age: number, places: Places) => {
	if (face.head && (face.facialHair?.id ?? "none") === "none") {
		const floor = face.hair?.id === HAIR_BALD ? SHAVED_SCALP_SHADOW : 0;
		face.head.shave = `rgba(0,0,0,${Math.max(floor, cleanShadowBy(age, places))})`;
	}
};

// ------------------------------------------------------------------ THE MOUTH

// THE YOUNG LOOK STRAIGHT AT THE CAMERA, AND VETERANS GRIN AT IT. In the real
// faces a grin is worn by a third of a draft class and four in five men past
// thirty, and the fold beside it comes with it. So each man has the age he
// starts to grin from, and it is his: which grin, and which straight mouth he
// had before it, are drawn once.
const GRIN_MOUTHS = new Set<string>(GRINS);

const grins = (face: FaceConfig) => GRIN_MOUTHS.has(face.mouth?.id);

const grinsAt = (age: number, race: Race | undefined, places: Places) =>
	places.grin < atAge(raceTable(race).grin, age);

// The mouths that go with his head (see the table's links), of one kind.
const mouthFor = (
	face: FaceConfig,
	race: Race | undefined,
	grin: boolean,
	places: Places,
): string | undefined =>
	drawFrom(
		partWeights(face, "mouth", raceTable(race)),
		grin ? places.grinStyle : places.restStyle,
		(id) => GRIN_MOUTHS.has(id) === grin,
	);

const setMouth = (
	face: FaceConfig,
	race: Race | undefined,
	grin: boolean,
	places: Places,
) => {
	const id = mouthFor(face, race, grin, places);
	if (id !== undefined && face.mouth) {
		face.mouth.id = id;
	}
};

// ------------------------------------------------------------------ HEADBANDS

const HEADBANDS = new Set(["headband", "headband-high"]);

const setHeadband = (
	face: FaceConfig,
	race: Race | undefined,
	places: Places,
) => {
	if (face.accessories && face.accessories.id === "none") {
		face.accessories.id =
			drawFrom(raceTable(race).headbands, places.headbandStyle) ?? "none";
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

const LINE_TRAIT = {
	smile: "smileLine",
	eye: "eyeLine",
	forehead: "forehead",
} as const;

// A FOLD DEEPENS once it is there, a little every season past the mid
// twenties, at his own pace.
const FOLD_FROM_AGE = 26;
const FOLD_PER_YEAR = 0.035;
const FOLD_MAX = 1.8;

const foldYears = (age: number) => Math.max(0, Math.floor(age) - FOLD_FROM_AGE);

const foldPerYear = (places: Places) => atPace(FOLD_PER_YEAR, places);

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
	age: number,
	places: Places,
) => {
	if (kind === "smile") {
		if (!face.smileLine) {
			return;
		}
		face.smileLine.id = smileStyle(face.mouth?.id, places.smileStyle);
		const size =
			drawNumber(REAL_FACE_TABLE.smileLines.size, places.smileSize) ?? 1;
		face.smileLine.size = roundGrowth(
			Math.max(
				size,
				Math.min(FOLD_MAX, size + foldYears(age) * foldPerYear(places)),
			),
		);
	} else if (kind === "eye") {
		if (face.eyeLine) {
			face.eyeLine.id =
				drawFrom(REAL_FACE_TABLE.lines.eyeStyles, places.eyeLineStyle) ??
				"none";
		}
	} else if (face.miscLine && (face.miscLine.id ?? "none") === "none") {
		// Brow lines share a slot with freckles and chin marks, which are not
		// age: a man who has one keeps it and goes without the brow lines.
		face.miscLine.id =
			drawFrom(REAL_FACE_TABLE.lines.foreheadStyles, places.foreheadStyle) ??
			"none";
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
const setLinesForAge = (face: FaceConfig, age: number, places: Places) => {
	for (const kind of LINE_KINDS) {
		if (places[LINE_TRAIT[kind]] < lineShare(face, kind, age)) {
			drawLine(face, kind, age, places);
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

export const agingPace = (places: Pick<Places, "pace">): number =>
	AGING_PACE_MIN + places.pace * AGING_PACE_SPREAD;

// A per-year rate at this player's pace, as an exact number of thousandths,
// so a face aged a season at a time and one built at an age add up to the
// same thing.
const atPace = (rate: number, places: Pick<Places, "pace">): number =>
	Math.round(rate * agingPace(places) * 1000) / 1000;

const roundGrowth = (v: number): number => Math.round(v * 1000) / 1000;

// FILLING OUT: what the real faces put on past FATNESS_START_AGE beyond what
// their weight explains, at each man's pace. Small and one-way.
const FATNESS_START_AGE = REAL_FACE_TABLE.build.fatnessFromAge;
const FATNESS_MAX = 1;

export const fatnessPerYear = (places: Pick<Places, "pace">): number =>
	atPace(REAL_FACE_TABLE.build.fatnessPerYear, places);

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

export const fatnessGainByAge = (
	age: number,
	places: Pick<Places, "pace">,
): number =>
	roundGrowth(
		Math.max(0, Math.floor(age) - FATNESS_START_AGE) * fatnessPerYear(places),
	);

// THE EYES COME DOWN AT THE OUTSIDE: the outer corner sits on a tendon that
// slackens over a lifetime. A negative eye angle drops the outer corner. The
// brow angle reads as expression, not age, and is left alone.
const EYE_DROOP_PER_YEAR = 0.12;
export const EYE_ANGLE_AGED_MIN = -10;

export const eyeDroopPerYear = (places: Pick<Places, "pace">): number =>
	atPace(EYE_DROOP_PER_YEAR, places);

export const eyeDroopByAge = (
	age: number,
	places: Pick<Places, "pace">,
): number => growthYears(age) * eyeDroopPerYear(places);

// THE CONTINUOUS HALF OF A CAREER, ALL OF IT: the years between two ages put
// on a face, or taken back off it. One sum for a face built at an age, one
// aged a season and one sent back to school.
const growFace = (
	face: FaceConfig,
	from: number,
	to: number,
	race: Race | undefined,
	places: Places,
) => {
	const between = (at: (age: number) => number) =>
		roundGrowth(at(to) - at(from));
	if (typeof face.fatness === "number") {
		face.fatness = roundGrowth(
			Math.max(
				0,
				Math.min(
					Math.max(FATNESS_MAX, face.fatness),
					face.fatness + between((age) => fatnessGainByAge(age, places)),
				),
			),
		);
	}
	if (typeof face.ear?.size === "number") {
		face.ear.size = roundGrowth(
			Math.min(
				Math.max(EAR_SIZE_MAX, face.ear.size),
				face.ear.size + between(earGrowthByAge),
			),
		);
	}
	if (typeof face.nose?.size === "number") {
		face.nose.size = roundGrowth(
			Math.min(
				Math.max(NOSE_SIZE_MAX, face.nose.size),
				face.nose.size + between(noseGrowthByAge),
			),
		);
	}
	if (typeof face.eye?.angle === "number") {
		face.eye.angle = roundGrowth(
			Math.max(
				Math.min(EYE_ANGLE_AGED_MIN, face.eye.angle),
				face.eye.angle - between((age) => eyeDroopByAge(age, places)),
			),
		);
	}
	moveHairline(
		face,
		between((age) => hairlineBackAt(age, race, places)),
	);
};

// ------------------------------------------------------------------ RACE

// WHAT ANCESTRY A FACE WAS DRAWN FOR, read back off its skin - a player does
// not store his race, and facesjs keeps nothing.
export const inferRaceFromFace = (face: FaceConfig): Race | undefined =>
	raceOfSkin(face?.body?.color);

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

// How often each drawing of a part turns up on this face: his ancestry's
// share of it, leaning the way the real faces lean beside the part it goes
// with (see the table's links).
const partWeights = (
	face: FaceConfig,
	part: DrawnPart,
	table: RaceTable,
): Weights => {
	const { parent, lift } = REAL_FACE_TABLE.links;
	const up = parent[part];
	const leans = up ? lift[part]?.[(face as any)[up]?.id] : undefined;
	return leans
		? Object.fromEntries(
				Object.entries(table.parts[part]).map(([id, w]) => [
					id,
					w * (leans[id] ?? 1),
				]),
			)
		: table.parts[part];
};

// `parts` is everything drawn fresh: the features, and the marks. What goes
// with a feature (its size, its angle) is drawn with it, and what nobody gets
// from his father (glasses, build) always is.
const drawParts = (
	face: FaceConfig,
	race: Race | undefined,
	rand: () => number,
	parts: ReadonlySet<DrawnPart | "miscLine">,
	bmi: number | undefined,
) => {
	const table = raceTable(race);
	// In the order the links run: a part is drawn after the one it goes with.
	for (const part of REAL_FACE_TABLE.links.order) {
		const roll = rand();
		const target = (face as any)[part];
		if (!parts.has(part) || !target) {
			continue;
		}
		target.id = drawFrom(partWeights(face, part, table), roll) ?? target.id;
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

	const roll = () => rand();
	if (face.accessories) {
		// (His headband goes on at an age of his own - see setHeadband.)
		face.accessories.id = "none";
	}
	const glasses = drawFrom(table.glasses, roll());
	if (face.glasses) {
		face.glasses.id = glasses ?? "none";
	}
	const mark = drawFrom(table.marks, roll());
	if (face.miscLine && parts.has("miscLine")) {
		face.miscLine.id = mark ?? "none";
	}

	const { dials } = REAL_FACE_TABLE;
	const eyeAngle = drawNumber(dials.eyeAngle, roll());
	const browAngle = drawNumber(dials.eyebrowAngle, roll());
	const noseSize = drawNumber(dials.noseSize, roll());
	const earSize = drawNumber(dials.earSize, roll());
	if (face.eye && parts.has("eye") && eyeAngle !== undefined) {
		face.eye.angle = eyeAngle;
	}
	if (face.eyebrow && parts.has("eyebrow") && browAngle !== undefined) {
		face.eyebrow.angle = browAngle;
	}
	if (face.nose && parts.has("nose") && noseSize !== undefined) {
		face.nose.size = Math.min(NOSE_SIZE_MAX, noseSize);
	}
	if (face.ear && parts.has("ear") && earSize !== undefined) {
		face.ear.size = Math.min(EAR_SIZE_MAX, earSize);
	}
	for (const part of ["hair", "mouth", "nose"] as const) {
		const flip = roll() < dials.flips[part];
		const target = face[part] as { flip?: boolean } | undefined;
		if (target && "flip" in target && parts.has(part)) {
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

// ------------------------------------------------------------------ HIS AGE, ON HIS FACE

// Everything his years decide in steps, as a man his age and in his place
// wears it.
const dressForAge = (
	face: FaceConfig,
	age: number,
	race: Race | undefined,
	places: Places,
	// A face people have been looking at (a league that turns aging on years
	// in): his mouth and his headband are his, and so is a shaved head the
	// years do not explain.
	seen: boolean,
) => {
	const { cutAge, shavedAge } = hairPlanFor(race, places);
	// faces.js draws the horseshoe as one of its ordinary styles; nothing in
	// the league wears one, so on a face that has it it becomes a short cut.
	if (face.hair.id === HAIR_THINNING) {
		cutShort(face, race, places);
	}
	if (face.hair.id === HAIR_BALD && age < shavedAge && !seen) {
		face.hair.id =
			drawFrom(
				partWeights(face, "hair", raceTable(race)),
				places.hairStyle,
			) ?? "short";
	}
	if (age >= shavedAge) {
		shaveScalp(face);
	} else if (age >= cutAge && isBigHair(face)) {
		cutShort(face, race, places);
	}

	face.facialHair.id = facialHairForAge(age, places, race);
	setStubble(face, age, places);
	setCleanShadow(face, age, places);

	if (!seen) {
		if (face.accessories && HEADBANDS.has(face.accessories.id)) {
			face.accessories.id = "none";
		}
		if (places.headband < atAge(raceTable(race).headband, age)) {
			setHeadband(face, race, places);
		}
		const grin = grinsAt(age, race, places);
		if (face.mouth && grins(face) !== grin) {
			setMouth(face, race, grin, places);
		}
	}

	setLinesForAge(face, age, places);
	if (face.hair.id === HAIR_BALD) {
		shaveScalp(face);
	}
};

// One year older. Only what this year brings, so a face made before these
// rules (or picked by hand) is never rewritten all at once: it changes when,
// and only when, the years would have changed it. Returns true if the look
// took a step.
const stepFace = (
	face: FaceConfig,
	age: number,
	places: Places,
	// Leave his mouth and headband alone (see `seen`).
	seen = false,
): boolean => {
	const race = inferRaceFromFace(face);
	const table = raceTable(race);
	const crosses = (shareAt: (year: number) => number, place: number) =>
		place < shareAt(age) && place >= shareAt(age - 1);

	// (Hair faces.js no longer has: what it is drawn as now, from here on.)
	Object.assign(face, withoutRetired(face));

	// A fold already there gets a little deeper.
	if (
		hasLine(face, "smile") &&
		typeof face.smileLine.size === "number" &&
		foldYears(age) > foldYears(age - 1)
	) {
		face.smileLine.size = roundGrowth(
			Math.max(
				face.smileLine.size,
				Math.min(FOLD_MAX, face.smileLine.size + foldPerYear(places)),
			),
		);
	}

	const before = JSON.stringify(face);

	// Facial hair: a tier he has just reached, in the style he reaches it in,
	// with the stubble that goes under it. On a clean chin, a man's shadow.
	const grown = growFacialHair(face.facialHair.id, age, places, race);
	if (grown !== face.facialHair.id) {
		face.facialHair.id = grown;
		setStubble(face, age, places);
	} else if (cleanShadowBy(age, places) > cleanShadowBy(age - 1, places)) {
		if (cleanShadowBy(age, places) > shaveAlpha(face.head?.shave)) {
			setCleanShadow(face, age, places);
		}
	}

	if (!seen) {
		if (
			crosses((year) => atAge(table.headband, year), places.headband)
		) {
			setHeadband(face, race, places);
		}
		// The fold beside a mouth goes with it, so it comes with the grin.
		if (
			crosses((year) => atAge(table.grin, year), places.grin) &&
			!grins(face)
		) {
			setMouth(face, race, true, places);
			clearLine(face, "smile");
			if (places.smileLine < lineShare(face, "smile", age)) {
				drawLine(face, "smile", age, places);
			}
		}
	}

	// Lines, the season his place comes inside their share. Never taken away.
	for (const kind of LINE_KINDS) {
		if (
			!hasLine(face, kind) &&
			crosses((year) => lineShare(face, kind, year), places[LINE_TRAIT[kind]])
		) {
			drawLine(face, kind, age, places);
		}
	}

	// His hair, cut short or shaved off, the season he does it.
	const { cutAge, shavedAge } = hairPlanFor(race, places);
	if (age === cutAge && isBigHair(face)) {
		cutShort(face, race, places);
	}
	if (
		(age === shavedAge && !isBigHair(face)) ||
		// The horseshoe a face from long ago still has.
		(face.hair.id === HAIR_THINNING && age >= cutAge)
	) {
		shaveScalp(face);
	}

	const changed = before !== JSON.stringify(face);
	growFace(face, age - 1, age, race, places);
	return changed;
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
	grownTo,
	seen = false,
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
	// The age his ears, nose, eyes, build and hairline are at now: the age the
	// face was built for. Left out, it is the age the replay starts from.
	grownTo?: number;
	// A face he has been seen in (see dressForAge). What he looks like now is
	// kept as what he turns into: a man who grins today, and who would have
	// started to somewhere along his career, looked straight at the camera
	// before that - and it is this grin he starts to wear.
	seen?: boolean;
	// A season the look took a step in (see ageFace's return).
	onChange?: (age: number) => void;
	// Every season, the first one included, with the face as it was that
	// season - which is what a per-season history is built from.
	onYear?: (age: number) => void;
}) => {
	const startAge = Math.min(rookieAge, currentAge);
	const group = race ?? inferRaceFromFace(face);
	const places = placesOf(pid, familyPid, rand);

	const ownMouth =
		seen &&
		grins(face) &&
		!grinsAt(startAge, group, places) &&
		grinsAt(currentAge, group, places)
			? face.mouth.id
			: undefined;
	if (ownMouth !== undefined) {
		setMouth(face, group, false, places);
	}

	dressForAge(face, startAge, group, places, seen);
	growFace(face, grownTo ?? startAge, startAge, group, places);
	onYear?.(startAge);

	for (let age = startAge + 1; age <= currentAge; age++) {
		let changed = stepFace(face, age, places, seen);
		if (
			ownMouth !== undefined &&
			face.mouth.id !== ownMouth &&
			grinsAt(age, group, places)
		) {
			face.mouth.id = ownMouth;
			clearLine(face, "smile");
			if (places.smileLine < lineShare(face, "smile", age)) {
				drawLine(face, "smile", age, places);
			}
			changed = true;
		}
		if (changed) {
			onChange?.(age);
		}
		onYear?.(age);
	}
};

// The hair he had before the years took it, put back on a face about to have
// its career replayed: `first` is what he wore when his history starts. Only
// hair his own schedule has cut or shaved; anything else he wears is his.
export const hairBeforeAging = (
	face: FaceConfig,
	first: FaceConfig,
	{ age, pid, familyPid }: { age: number; pid?: number; familyPid?: number },
) => {
	const { cutAge, shavedAge } = hairPlanFor(
		inferRaceFromFace(face),
		placesOf(pid, familyPid, () => 1),
	);
	if (
		(face.hair.id === HAIR_BALD && age >= shavedAge) ||
		(isBigHair(first) && !isBigHair(face) && age >= cutAge)
	) {
		face.hair.id = first.hair.id;
		if (face.hairBg && first.hairBg) {
			face.hairBg.id = first.hairBg.id;
		}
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
		familyPid,
		inherited,
		bmi,
		rand = faceStream(),
	}: {
		age: number;
		race?: Race;
		pid?: number;
		familyPid?: number;
		// A relative's face: his father's colours ARE the family resemblance and
		// stay exactly as they arrived, and so do the features he got from him.
		// Everything else is drawn fresh.
		inherited?: {
			redraw: readonly (DrawnPart | "miscLine")[];
			// How old the father is in the face it came from, so the years on
			// his nose and ears are not handed down.
			fromAge?: number;
		};
		// Weight for height, which sets the build. Unknown: any build.
		bmi?: number;
		rand?: () => number;
	},
) => {
	// The real faces of his ancestry; for a face nobody gave an ancestry to,
	// the ancestry its skin reads as.
	const group = race ?? inferRaceFromFace(face);
	const places = placesOf(pid, familyPid, rand);

	if (inherited) {
		growFace(face, inherited.fromAge ?? 0, 0, group, places);
		// (His father's hairline, and what was done to his father's haircut.)
		if (face.hair) {
			delete face.hair.hairline;
			delete face.hair.volume;
		}
	}
	drawParts(
		face,
		group,
		rand,
		new Set(inherited ? inherited.redraw : [...DRAWN_PARTS, "miscLine"]),
		bmi,
	);

	if (!inherited) {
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

	// His years, by the ancestry his skin reads as, because that is what he
	// ages by from here on: a face built at 34 wears the beard, the ears and
	// the hairline one aged to 34 would.
	const lived = inferRaceFromFace(face) ?? group;
	// (The mouth he has at this age, not one drawn for any age: the straight
	// one he starts out with or the grin he picks up, whichever it is by now.)
	if (!inherited || inherited.redraw.includes("mouth")) {
		setMouth(face, lived, grinsAt(age, lived, places), places);
	}
	dressForAge(face, age, lived, places, false);
	growFace(face, 0, age, lived, places);
};

// One year older. Returns true if the look took a step, so the caller only
// records the seasons something visible happened.
export const ageFace = (
	face: FaceConfig,
	age: number,
	pid?: number,
	rand: () => number = faceStream(),
	// The family's shared seed, so baldness runs in one - see placesOf.
	familyPid?: number,
): boolean => stepFace(face, age, placesOf(pid, familyPid, rand));
