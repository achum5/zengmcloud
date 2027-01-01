import type { FaceConfig } from "facesjs";
import type { Race } from "../../../../common/types.ts";
import { makeCourtRng } from "../courtRng.ts";
import { faceFor } from "./crewWho.ts";

// HIS FAMILY LOOKING LIKE HIS FAMILY (see draftStage.ts kinOf, and
// draftGuests.ts for the rest of his table and the tables round it): each of
// them made from his own face, the way faces.js makes a son of his father.
// His skin, a shade either way. His hair's color - gone gray on the older of
// them - and its kind: tight curls in a family of them, straight hair in a
// straight-haired one. And some of his features each: between his mother
// and his father, all of them (each feature of his from the one or the
// other, so the two of them look like him and not like each other); more of
// him in a brother or a sister; less in an uncle, an aunt, a grandparent.
// A generation on, the lines of it, a little heavier, glasses on some. And
// their build off his: a tall man's family tall, a slight one's slight.

// Him, as much as his family takes after: his face, how tall and how heavy.
export type Likeness = {
	face?: FaceConfig;
	hgt?: number;
	weight?: number;
};
// One of his family who is in the game himself - his father, a brother, who
// played here or plays here - and alive: at his table as himself (see
// draftStage.ts kinAt), his own face, his own size, as old as he is that
// night.
export type RealKin = {
	who: "dad" | "brother";
	pid: number;
	face: FaceConfig;
	hgt: number;
	weight: number;
	age: number;
};
export type Kid = Likeness & {
	race?: Race;
	real?: RealKin[];
	// His father is known, and has died: nobody at his table in his place.
	noDad?: true;
};

export type Relation =
	| "mom"
	| "dad"
	| "brother"
	| "sister"
	| "uncle"
	| "aunt"
	| "grandpa"
	| "grandma";
// How much of him: the chance each feature of his is theirs (his mother and
// father apart - see fromMom). How many generations on.
const ROLES: Record<
	Relation,
	{ female: boolean; share: number; years: 0 | 1 | 2 }
> = {
	mom: { female: true, share: 0.9, years: 1 },
	dad: { female: false, share: 0.9, years: 1 },
	brother: { female: false, share: 0.72, years: 0 },
	sister: { female: true, share: 0.8, years: 0 },
	uncle: { female: false, share: 0.42, years: 1 },
	aunt: { female: true, share: 0.5, years: 1 },
	grandpa: { female: false, share: 0.5, years: 2 },
	grandma: { female: true, share: 0.55, years: 2 },
};
export const isFemale = (who: Relation) => ROLES[who].female;

const FEATURES = ["head", "eye", "eyebrow", "ear", "nose", "mouth"] as const;
type Feature = (typeof FEATURES)[number];
// Which of his a woman's face can have (faces.js draws a woman's eyes its
// own way, and most of its heads and one of its ears are men's).
const hers = (f: Feature, id: string | undefined): boolean =>
	f === "eye"
		? false
		: f === "head"
			? /^head(13|14|16|2|6)$/.test(id ?? "")
			: f === "ear"
				? id !== "ear3"
				: true;

// ---- colors ---------------------------------------------------------------

const rgbOf = (c: string): [number, number, number] | undefined => {
	const s = c.trim();
	const h = /^#([\da-f]{3}|[\da-f]{6})$/i.exec(s)?.[1];
	if (h) {
		const six = h.length === 3 ? [...h].map((x) => x + x).join("") : h;
		return [0, 2, 4].map((i) => Number.parseInt(six.slice(i, i + 2), 16)) as [
			number,
			number,
			number,
		];
	}
	const m = /^rgba?\(\s*(\d+)[\s,]+(\d+)[\s,]+(\d+)/i.exec(s);
	return m ? [Number(m[1]), Number(m[2]), Number(m[3])] : undefined;
};
// A color so far toward another (as it was, if it can't be read).
const toward = (
	c: string,
	to: readonly [number, number, number],
	k: number,
): string => {
	const from = rgbOf(c);
	if (!from || k <= 0) {
		return c;
	}
	return `#${from
		.map((v, i) =>
			Math.round(Math.min(255, Math.max(0, v + (to[i]! - v) * k)))
				.toString(16)
				.padStart(2, "0"),
		)
		.join("")}`;
};
// His skin a shade lighter or darker (so many steps of it).
const LIGHTER = [255, 238, 224] as const;
const DARKER = [38, 20, 14] as const;
const SHADE = 0.075;
export const shadeOf = (skin: string, steps: number): string =>
	toward(skin, steps > 0 ? LIGHTER : DARKER, Math.abs(steps) * SHADE);
// Hair gone gray, so far.
const GRAY = [186, 183, 176] as const;

// ---- hair -----------------------------------------------------------------

// The kind of hair his is, by how he wears it: tight coils (an afro, rows,
// locs, a high top), curls, or straight - cropped close, there is no
// telling.
const COILED = /^(afro|cornrows$|dreads$|high$|juice$|tall-fade$)/;
const CURLY = /^curly/;
const STRAIGHT =
	/^(hair$|parted$|middle-part$|messy|shaggy|emo$|longHair$|spike|shortBangs$|faux-?hawk|blowoutFade$)/;
type HairKind = "coiled" | "curly" | "straight" | "cropped";
export const hairKind = (id: string | undefined): HairKind =>
	COILED.test(id ?? "")
		? "coiled"
		: CURLY.test(id ?? "")
			? "curly"
			: STRAIGHT.test(id ?? "")
				? "straight"
				: "cropped";
// A man's hair, cut short (a father's, an uncle's); gone, or going; and as
// the young wear each kind of it.
const SHORT = [
	"short",
	"short2",
	"short3",
	"crop",
	"crop-fade",
	"crop-fade2",
	"short-fade",
	"short-fade-2",
];
const THIN = ["bald", "short-bald"];
const YOUNG: Record<HairKind, string[]> = {
	coiled: [
		"afro",
		"afro2",
		"cornrows",
		"dreads",
		"high",
		"tall-fade",
		"curlyFade1",
		"curlyFade2",
		"curly3",
		"short-fade",
		"crop-fade",
	],
	curly: [
		"curly",
		"curly2",
		"curly3",
		"curlyFade1",
		"curlyFade2",
		"short",
		"crop",
		"short-fade",
	],
	straight: [
		"hair",
		"parted",
		"middle-part",
		"messy",
		"messy-short",
		"shaggy1",
		"spike",
		"spike2",
		"shortBangs",
		"short",
		"crop",
	],
	cropped: SHORT,
};
// A woman's: long, as faces.js draws its women's own (so she is a woman
// from behind too - see faces.ts hairCut); or, in a family of tight curls,
// hers worn short and natural, the rest of it behind.
const HERS = [
	"female1",
	"female2",
	"female3",
	"female4",
	"female5",
	"female6",
	"female7",
	"female9",
	"female10",
	"female11",
	"female12",
];
const HERS_COILED = ["curly", "curly2", "curly3", "afro2"];
const HERS_COILED_BEHIND = ["female2", "longHair"];

const pickOf = <T>(rng: () => number, a: readonly T[]): T =>
	a[Math.min(a.length - 1, Math.floor(rng() * a.length))]!;
const clamp = (v: number, lo: number, hi: number) =>
	Math.min(hi, Math.max(lo, v));
const round2 = (v: number) => Math.round(v * 100) / 100;

// Which of his features are his mother's (the rest his father's): the same
// for both of them, whichever is asked for.
const fromMom = (face: FaceConfig, family: string): Set<Feature> => {
	const rng = makeCourtRng(`draft|kin|${family}|split`);
	const out = new Set<Feature>();
	for (const f of FEATURES) {
		const u = rng();
		if (hers(f, face[f]?.id) && u < 0.62) {
			out.add(f);
		}
	}
	return out;
};

// One of his family's face: `family` which family it is, `n` which of them
// (the same people every time it is shown). Without a face of his to go on,
// anybody's - of his race, if that is known.
export const kinFace = (
	kid: Kid | undefined,
	who: Relation,
	family: string,
	n = 0,
	// (His mother, father and brother as they were seeded before any of
	// this: see draftStage.ts kinOf.)
	seed = `kin|${family}|${who}|${n}`,
): FaceConfig => {
	const { female, share, years } = ROLES[who];
	const base = faceFor(`draft|${seed}`, female, kid?.race);
	const his = kid?.face;
	if (!his) {
		return base;
	}
	const rng = makeCourtRng(`draft|kin|${family}|${who}|${n}`);
	const face: FaceConfig = structuredClone(base);

	// His features: this one's share of them.
	const moms =
		who === "mom" || who === "dad" ? fromMom(his, family) : undefined;
	for (const f of FEATURES) {
		const u = rng();
		if (female && !hers(f, his[f]?.id)) {
			continue;
		}
		const mine = moms
			? moms.has(f) === (who === "mom")
				? u < share
				: u < 0.15
			: u < share;
		if (!mine || !his[f]) {
			continue;
		}
		if (f === "head") {
			face.head = { ...face.head, id: his.head.id };
		} else if (f === "eye") {
			face.eye = { ...his.eye };
		} else if (f === "eyebrow") {
			face.eyebrow = { ...his.eyebrow };
		} else if (f === "ear") {
			face.ear = {
				...his.ear,
				size: female ? Math.min(1, his.ear.size) : his.ear.size,
			};
		} else if (f === "nose") {
			face.nose = {
				...his.nose,
				size: female ? Math.min(1, his.nose.size) : his.nose.size,
			};
		} else {
			face.mouth = { ...his.mouth };
		}
	}
	// (Freckles run in a family.)
	if (/^freckles/.test(his.miscLine?.id ?? "") && rng() < 0.65) {
		face.miscLine = { ...his.miscLine };
	}

	// His skin, a shade either way - further off, the further from him.
	const close = who === "mom" || who === "dad" || years === 0;
	const steps = close
		? pickOf(rng, [-1, 0, 0, 0, 1])
		: pickOf(rng, [-2, -1, -1, 0, 0, 1, 1, 2]);
	face.body = { ...face.body, color: shadeOf(his.body.color, steps) };

	// His hair's color, gray with the years; and its kind.
	const gray =
		years === 0
			? 0
			: years === 2
				? pickOf(rng, [0.55, 0.75, 0.9, 1])
				: female
					? pickOf(rng, [0, 0, 0, 0, 0.2, 0.4])
					: pickOf(rng, [0, 0, 0.2, 0.4, 0.6, 0.8]);
	const kind = hairKind(his.hair?.id);
	const u = rng();
	let hair = face.hair.id;
	if (female) {
		if (kind === "coiled" && u < 0.28) {
			hair = pickOf(rng, HERS_COILED);
			face.hairBg = { id: pickOf(rng, HERS_COILED_BEHIND) };
		} else if (!/^female/.test(hair)) {
			hair = pickOf(rng, HERS);
		}
	} else if (years === 0) {
		// A brother: his own cut as often as not, or another of its kind.
		hair = u < 0.4 ? his.hair.id : pickOf(rng, YOUNG[kind]);
	} else {
		// A father, an uncle, a grandfather: cut short, or going, or gone -
		// now and then still as his son wears his.
		const thin = years === 2 ? 0.5 : 0.28;
		hair =
			u < thin
				? pickOf(rng, THIN)
				: u < thin + 0.14 && kind !== "straight"
					? his.hair.id
					: pickOf(rng, SHORT);
	}
	face.hair = {
		...face.hair,
		id: hair,
		color: toward(his.hair.color, GRAY, gray),
	};
	// (Nothing hanging behind a man's short hair.)
	if (!female) {
		face.hairBg = { id: "none" };
	}

	// The years on them: heavier, lined, glasses.
	const fat = his.fatness ?? 0.2;
	face.fatness = round2(
		clamp(
			years === 0
				? fat - 0.1 + rng() * 0.2
				: fat + 0.08 + rng() * (years === 2 ? 0.34 : 0.28),
			0,
			female ? 0.4 : 1,
		),
	);
	if (years > 0) {
		if (!female) {
			face.eyeLine = {
				id:
					his.eyeLine?.id && his.eyeLine.id !== "none"
						? his.eyeLine.id
						: pickOf(rng, [
								"line1",
								"line2",
								"line3",
								"line4",
								"line5",
								"line6",
							]),
			};
			if (rng() < (years === 2 ? 0.9 : 0.6)) {
				face.miscLine = {
					id: pickOf(rng, [
						"forehead1",
						"forehead2",
						"forehead3",
						"forehead4",
						"forehead5",
					]),
				};
			}
		}
		if (!female || rng() < (years === 2 ? 0.9 : 0.5)) {
			face.smileLine = {
				id:
					his.smileLine?.id && his.smileLine.id !== "none"
						? his.smileLine.id
						: pickOf(rng, ["line1", "line2", "line3", "line4"]),
				size: round2(
					female
						? 0.5 + rng() * (years === 2 ? 1 : 0.6)
						: 1.1 + rng() * (years === 2 ? 1.1 : 0.8),
				),
			};
		}
	} else if (!female && his.facialHair && rng() < 0.4) {
		// (A brother's beard his, as often as not.)
		face.facialHair = { ...his.facialHair };
	}
	face.glasses = {
		id: rng() < [0.04, 0.12, 0.3][years]! ? "glasses2-black" : "none",
	};
	return face;
};

// One of them who is in the game himself, as he is that night: his own face,
// nothing on his head he played in - and the years since he played on it (a
// face in the game is done aging the day he retires): gray coming into his
// hair past forty, the lines of it, a little heavier.
const OLD = { from: 40, gray: 30, lined: 44, brow: 55 };
export const realFace = (r: RealKin): FaceConfig => {
	const face: FaceConfig = structuredClone(r.face);
	face.accessories = { ...face.accessories, id: "none" };
	if (r.age < OLD.from) {
		return face;
	}
	const rng = makeCourtRng(`draft|kin|real|${r.pid}`);
	const gray = clamp(
		(r.age - OLD.from + 2) / OLD.gray + (rng() - 0.5) * 0.3,
		0,
		1,
	);
	face.hair = { ...face.hair, color: toward(face.hair.color, GRAY, gray) };
	const eye = pickOf(rng, [
		"line1",
		"line2",
		"line3",
		"line4",
		"line5",
		"line6",
	]);
	const smile = pickOf(rng, ["line1", "line2", "line3", "line4"]);
	const brow = pickOf(rng, [
		"forehead1",
		"forehead2",
		"forehead3",
		"forehead4",
	]);
	if (r.age >= OLD.lined) {
		if (!face.eyeLine?.id || face.eyeLine.id === "none") {
			face.eyeLine = { id: eye };
		}
		const deep = round2(Math.min(2.2, 1.1 + (r.age - OLD.lined) / 25));
		face.smileLine = {
			id:
				face.smileLine?.id && face.smileLine.id !== "none"
					? face.smileLine.id
					: smile,
			size: Math.max(face.smileLine?.size ?? 0, deep),
		};
	}
	if (
		r.age >= OLD.brow &&
		(!face.miscLine?.id || face.miscLine.id === "none")
	) {
		face.miscLine = { id: brow };
	}
	face.fatness = round2(
		clamp(
			(face.fatness ?? 0.2) + Math.min(0.2, (r.age - OLD.from) / 100),
			0,
			1,
		),
	);
	return face;
};

// How tall and how heavy one of them is, off him: the men of a tall man's
// family tall, the women tall for women; his frame theirs, heavier with the
// years.
const HIS_HGT = 78;
const HIS_WEIGHT = 215;
export const kinBuild = (
	kid: Kid | undefined,
	who: Relation,
	rng: () => number,
): { hgt: number; weight: number } => {
	const { female, years } = ROLES[who];
	const his = kid?.hgt ?? HIS_HGT;
	const frame = clamp(
		(kid?.weight ?? HIS_WEIGHT) /
			(his * his) /
			(HIS_WEIGHT / (HIS_HGT * HIS_HGT)),
		0.88,
		1.15,
	);
	// (Toward what anybody is, as families are: a seven-footer's brother
	// tall, not seven feet.)
	const hgt = female
		? clamp(
				66.5 +
					(his - HIS_HGT) * 0.4 -
					(years === 2 ? 1 : 0) +
					(rng() - 0.5) * 5,
				61,
				73,
			)
		: clamp(
				75 + (his - HIS_HGT) * 0.5 - [0, 1, 2.5][years]! + (rng() - 0.5) * 5,
				67,
				82,
			);
	const aged =
		years === 0 ? 0.95 + rng() * 0.08 : 1.04 + rng() * (female ? 0.12 : 0.16);
	const weight = (female ? 0.031 : 0.0353) * hgt * hgt * frame * aged;
	return { hgt: Math.round(hgt * 10) / 10, weight: Math.round(weight) };
};
