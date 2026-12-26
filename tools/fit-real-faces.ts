// FIT THE REALISTIC FACES TABLE FROM THE REAL FACES.
//
//   node tools/fit-real-faces.ts <bbgm-real-faces clone, or its league .json.gz>
//
// Reads the hand-picked faces in achum5/bbgm-real-faces (each one matched to
// the player's photo) and writes src/worker/data/realFaceTable.json, which is
// everything the Realistic Faces generator draws from: how often each head,
// eye, brow, nose, mouth, ear, hairstyle and build turns up for each ancestry,
// the features that go with each other (a smiling mouth and its smile line, a
// hairstyle and what hangs behind it, facial hair and the stubble under it),
// and how facial hair, hair, grins, headbands, lines and build change with age.
//
// Only the modern faces are fitted: players on rosters, free agents and
// prospects, 18 and over, at their age in the file's season. The whole repo
// (retired players too) decides which drawings are ALLOWED for a group, so a
// style nobody in the repo has ever worn is never handed out, and how fast
// lines round the eyes and brow come in late in a career, which takes more old
// players than one season has (see otherLines). Re-run it whenever the repo's
// faces change; the generator needs nothing else.

import { execFileSync } from "node:child_process";
import { readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import path from "node:path";
import { gunzipSync } from "node:zlib";
import { svgsIndex } from "facesjs";
import {
	FACIAL_HAIR_TIERS,
	GRINS,
	HAIR_BALD,
	HAIR_THINNING,
	HAIR_VOLUMINOUS,
	NEVER_GENERATE,
	raceOfSkin,
	tierOf,
} from "../src/worker/util/faceCatalog.ts";

const OUT = path.join(
	import.meta.dirname,
	"../src/worker/data/realFaceTable.json",
);

// First and last age with a value of its own; outside, the ends hold.
const AGE_MIN = 18;
const AGE_MAX = 40;
const AGES = Array.from(
	{ length: AGE_MAX - AGE_MIN + 1 },
	(_, i) => AGE_MIN + i,
);

// How hard a small group leans on everyone: a group's share of a drawing is
// (its count + PRIOR x everyone's share) / (its size + PRIOR).
const PRIOR = 30;
// Of every part's draws, this share is spread evenly over the drawings the
// group is allowed, so a drawing the modern faces happen not to use still
// turns up now and then and a league never looks cloned.
const FLOOR = 0.04;
// A drawing has to be worn this many times in the whole repo to be allowed.
const MIN_USES = 2;
// Age smoothing: a Gaussian over neighbouring ages, widened until at least
// this many faces carry the estimate.
const SIGMA = 1.5;
const MIN_EFFECTIVE = 60;

const RACES = ["white", "asian", "brown", "black"] as const;
type Race = (typeof RACES)[number];
type Weights = Record<string, number>;

const PARTS = [
	"head",
	"eye",
	"eyebrow",
	"nose",
	"mouth",
	"ear",
	"hair",
	"body",
] as const;

const fail = (message: string): never => {
	console.error(message);
	process.exit(1);
};

// ------------------------------------------------------------------ READ

const findLeagueFile = (input: string): string => {
	if (statSync(input).isFile()) {
		return input;
	}
	const files = readdirSync(input)
		.filter((name) => /^real-faces-.*\.json\.gz$/.test(name))
		.sort();
	return files.length > 0
		? path.join(input, files.at(-1)!)
		: fail(`No real-faces-*.json.gz in ${input}`);
};

const input =
	process.argv[2] ?? fail("Usage: node tools/fit-real-faces.ts <repo or file>");
const leaguePath = findLeagueFile(input);
const league = JSON.parse(
	gunzipSync(readFileSync(leaguePath)).toString("utf8"),
);

const attribute = (key: string) => {
	const attrs = league.gameAttributes;
	const raw = Array.isArray(attrs)
		? attrs.find((row: any) => row.key === key)?.value
		: attrs?.[key];
	return Array.isArray(raw) ? raw.at(-1)?.value : raw;
};
const season: number = attribute("season") ?? fail("No season in the file");

type Face = Record<string, any>;
type Row = {
	face: Face;
	race: Race;
	age: number;
	bmi: number | undefined;
	modern: boolean;
	// For a retired player: about how old he is in his photo (his last season),
	// and the year he came in.
	lastAge: number | undefined;
	draftYear: number;
};

const rows: Row[] = [];
for (const p of league.players as any[]) {
	const face = p.face;
	const race = raceOfSkin(face?.body?.color) as Race | undefined;
	if (!face || typeof face !== "object" || !race) {
		continue;
	}
	const age = season - p.born.year;
	rows.push({
		face,
		race,
		age,
		bmi:
			typeof p.weight === "number" && p.hgt > 0
				? (703 * p.weight) / p.hgt ** 2
				: undefined,
		modern: p.tid >= -2 && age >= AGE_MIN,
		lastAge:
			p.tid === -3 && Number.isInteger(p.retiredYear)
				? p.retiredYear - p.born.year
				: undefined,
		draftYear: p.draft.year,
	});
}
const modern = rows.filter((row) => row.modern);
const byRace = Object.fromEntries(
	RACES.map((race) => [race, modern.filter((row) => row.race === race)]),
) as Record<Race, Row[]>;

const get = (face: Face, part: string, key = "id") => face?.[part]?.[key];

// ------------------------------------------------------------------ HELPERS

const round = (value: number, places = 4) => {
	const scale = 10 ** places;
	return Math.round(value * scale) / scale;
};

const normalize = (weights: Weights): Weights => {
	const total = Object.values(weights).reduce((sum, w) => sum + w, 0);
	const out: Weights = {};
	for (const [key, w] of Object.entries(weights).sort((a, b) => b[1] - a[1])) {
		if (total > 0 && w / total >= 0.00005) {
			out[key] = round(w / total);
		}
	}
	return out;
};

const count = (
	list: Row[],
	value: (row: Row) => string | undefined,
	weight: (row: Row) => number = () => 1,
): Weights => {
	const out: Weights = {};
	for (const row of list) {
		const key = value(row);
		if (key !== undefined) {
			out[key] = (out[key] ?? 0) + weight(row);
		}
	}
	return out;
};

const total = (weights: Weights) =>
	Object.values(weights).reduce((sum, w) => sum + w, 0);

// (counts + prior x share) / (size + prior), over `allowed` only.
const shrink = (
	counts: Weights,
	prior: Weights,
	strength: number,
	allowed?: ReadonlySet<string>,
): Weights => {
	const keep = (key: string) => allowed === undefined || allowed.has(key);
	const priorTotal = Object.entries(prior)
		.filter(([key]) => keep(key))
		.reduce((sum, [, w]) => sum + w, 0);
	const out: Weights = {};
	for (const [key, w] of Object.entries(counts)) {
		if (keep(key)) {
			out[key] = w;
		}
	}
	if (priorTotal > 0) {
		for (const [key, w] of Object.entries(prior)) {
			if (keep(key)) {
				out[key] = (out[key] ?? 0) + (strength * w) / priorTotal;
			}
		}
	}
	return normalize(out);
};

const withFloor = (weights: Weights, allowed: ReadonlySet<string>) => {
	const out: Weights = {};
	for (const key of allowed) {
		out[key] = (1 - FLOOR) * (weights[key] ?? 0) + FLOOR / allowed.size;
	}
	return normalize(out);
};

// Gaussian weights around an age, widened until enough faces carry it.
const ageKernel = (list: Row[], age: number) => {
	let sigma = SIGMA;
	for (;;) {
		const weights = list.map((row) => {
			const d = Math.min(AGE_MAX, Math.max(AGE_MIN, row.age)) - age;
			return Math.exp(-(d * d) / (2 * sigma * sigma));
		});
		const sum = weights.reduce((a, b) => a + b, 0);
		const sumSq = weights.reduce((a, b) => a + b * b, 0);
		if (
			(sum * sum) / sumSq >= Math.min(MIN_EFFECTIVE, list.length) ||
			sigma > 20
		) {
			return { weights, effective: (sum * sum) / sumSq };
		}
		sigma *= 1.25;
	}
};

// Share of `list` meeting `test` at every age, smoothed.
const shareByAge = (list: Row[], test: (row: Row) => boolean) =>
	AGES.map((age) => {
		const { weights } = ageKernel(list, age);
		let hit = 0;
		let all = 0;
		for (const [i, row] of list.entries()) {
			all += weights[i]!;
			if (test(row)) {
				hit += weights[i]!;
			}
		}
		return {
			share: all > 0 ? hit / all : 0,
			effective: ageKernel(list, age).effective,
		};
	});

// Never falls: what age adds to a face (lines, facial hair) is never taken
// back, so the share wearing it cannot drop either.
const rising = (values: number[]) => {
	let max = 0;
	return values.map((v) => {
		max = Math.max(max, v);
		return round(max);
	});
};

const maleIds = (part: string): string[] =>
	((svgsIndex as Record<string, string[]>)[part] ?? []).filter(
		(id) => !id.startsWith("female"),
	);

const usedAtLeast = (list: Row[], part: string, min = MIN_USES) => {
	const uses = count(list, (row) => get(row.face, part));
	return new Set(maleIds(part).filter((id) => (uses[id] ?? 0) >= min));
};

// ------------------------------------------------------------------ PARTS

// Hair loss is the age rules' to decide, not a style to draw.
const NOT_DRAWN_HAIR = new Set([HAIR_BALD, HAIR_THINNING]);

const allowedFor = (part: string, race?: Race): Set<string> => {
	if (part === "hair") {
		const pool =
			race === undefined ? rows : rows.filter((r) => r.race === race);
		return new Set(
			[...usedAtLeast(pool, "hair")].filter((id) => !NOT_DRAWN_HAIR.has(id)),
		);
	}
	return usedAtLeast(rows, part);
};

// The hair a man comes into the league with: the young faces' only, because
// the older ones have already cut theirs (see bigHair).
const HAIR_YOUNG_TO = 27;

const partWeights = (part: string, race?: Race): Weights => {
	const allowed = allowedFor(part, race);
	const counted = (list: Row[]) =>
		count(
			part === "hair" ? list.filter((row) => row.age <= HAIR_YOUNG_TO) : list,
			(row) => get(row.face, part),
		);
	const everyone = counted(modern);
	if (race === undefined) {
		return withFloor(shrink(everyone, {}, 0, allowed), allowed);
	}
	return withFloor(
		shrink(counted(byRace[race]), everyone, PRIOR, allowed),
		allowed,
	);
};

// ------------------------------------------------------------------ WITH AGE

// A share at every age, an ancestry's own leaning on everyone's as far as it
// is small.
const ownCurve = (
	race: Race | undefined,
	test: (row: Row) => boolean,
	among: (row: Row) => boolean = () => true,
) => {
	const all = shareByAge(modern.filter(among), test);
	if (race === undefined) {
		return all.map((point) => point.share);
	}
	return shareByAge(byRace[race].filter(among), test).map(
		(point, i) =>
			(point.effective * point.share + PRIOR * all[i]!.share) /
			(point.effective + PRIOR),
	);
};

const BIG_HAIR = new Set(HAIR_VOLUMINOUS);
const isShaved = (row: Row) => NOT_DRAWN_HAIR.has(get(row.face, "hair"));

// Of the men who came in with big hair, the share who still have it at each
// age: how common it is there against how common it is on the young. Only
// falls: what is cut stays cut.
const bigHairKept = (race: Race | undefined) => {
	const curve = ownCurve(
		race,
		(row) => BIG_HAIR.has(get(row.face, "hair")),
		(row) => !isShaved(row),
	);
	const young = AGES.flatMap((age, i) =>
		age <= HAIR_YOUNG_TO ? [curve[i]!] : [],
	);
	const start = young.reduce((sum, v) => sum + v, 0) / young.length;
	let kept = 1;
	return AGES.map((age, i) => {
		if (age > HAIR_YOUNG_TO) {
			kept = Math.min(kept, curve[i]! / start);
		}
		return round(kept);
	});
};

// What it is cut to: the short styles, as the men past that age wear them.
const shortHair = (race: Race | undefined): Weights => {
	const short = (list: Row[]) =>
		count(
			list.filter((row) => !BIG_HAIR.has(get(row.face, "hair"))),
			(row) => get(row.face, "hair"),
		);
	const allowed = new Set(
		[...allowedFor("hair", race)].filter((id) => !BIG_HAIR.has(id)),
	);
	const older = (list: Row[]) => list.filter((row) => row.age > HAIR_YOUNG_TO);
	const everyone = shrink(short(older(modern)), {}, 0, allowed);
	return race === undefined
		? everyone
		: shrink(
				short(older(byRace[race])),
				shrink(short(byRace[race]), everyone, 10, allowed),
				10,
				allowed,
			);
};

const GRIN = new Set(GRINS);

// Add-ons are fitted as they are, with no floor: nobody should be handed a
// pair of glasses because glasses exist.
const ACCESSORIES = new Set(["none", "headband", "headband-high"]);
const HEADBANDS = new Set([...ACCESSORIES].filter((id) => id !== "none"));
const addOnWeights = (
	part: string,
	race: Race | undefined,
	allowed?: ReadonlySet<string>,
): Weights => {
	const everyone = count(modern, (row) => get(row.face, part) ?? "none");
	if (race === undefined) {
		return shrink(everyone, {}, 0, allowed);
	}
	const own = count(byRace[race], (row) => get(row.face, part) ?? "none");
	return shrink(own, everyone, PRIOR, allowed);
};

const FOREHEAD = /^forehead/;
const marksAllowed = new Set(
	maleIds("miscLine").filter((id) => !FOREHEAD.test(id)),
);
const marks = (row: Row) => {
	const id = get(row.face, "miscLine") ?? "none";
	return FOREHEAD.test(id) ? "none" : id;
};

// ------------------------------------------------------------------ COLOUR

const lightness = (hex: string) => {
	const [r, g, b] = [1, 3, 5].map((i) =>
		Number.parseInt(hex.slice(i, i + 2), 16),
	);
	return (0.2126 * r! + 0.7152 * g! + 0.0722 * b!) / 255;
};

const hairColor = (row: Row) => {
	const color = get(row.face, "hair", "color");
	return typeof color === "string" && /^#[\da-f]{6}$/i.test(color)
		? color.toLowerCase()
		: undefined;
};

const hairColors = (race: Race | undefined) => {
	const list = race === undefined ? modern : byRace[race];
	const everyone = count(modern, hairColor);
	const own =
		race === undefined
			? everyone
			: shrink(count(list, hairColor), everyone, PRIOR);
	const skins = list
		.map((row) => lightness(row.face.body.color))
		.sort((a, b) => a - b);
	const split = skins[Math.floor(skins.length / 2)] ?? 0.5;
	const half = (lighter: boolean) =>
		shrink(
			count(
				list.filter(
					(row) => lightness(row.face.body.color) >= split === lighter,
				),
				hairColor,
			),
			own,
			10,
		);
	// Colours worn by under one face in two hundred are dropped: they are the
	// picker's one-offs, not a part of the look.
	const trim = (weights: Weights) =>
		normalize(
			Object.fromEntries(Object.entries(weights).filter(([, w]) => w >= 0.005)),
		);
	return {
		skinSplit: round(split),
		lighterSkin: trim(half(true)),
		darkerSkin: trim(half(false)),
	};
};

// ------------------------------------------------------------------ FACIAL HAIR

// Where a style sits on the way to a full beard. The period styles the real
// faces wear (a goatee with chops) count as connected goatees.
const facialHairTier = (id: string) => {
	if (id === "none") {
		return 0;
	}
	const tier = tierOf(id);
	return tier === "heavy" ? 3 : tier === "light" ? 1 : 2;
};
const fh = (row: Row): string => get(row.face, "facialHair") ?? "none";

// Share at each age wearing at least light (1), medium (2) or heavy (3).
const tierCurves = (race: Race | undefined) => {
	const curve = (level: number) => {
		const all = shareByAge(modern, (row) => facialHairTier(fh(row)) >= level);
		if (race === undefined) {
			return rising(all.map((point) => point.share));
		}
		const own = shareByAge(
			byRace[race],
			(row) => facialHairTier(fh(row)) >= level,
		);
		return rising(
			own.map(
				(point, i) =>
					(point.effective * point.share + PRIOR * all[i]!.share) /
					(point.effective + PRIOR),
			),
		);
	};
	return { light: curve(1), medium: curve(2), heavy: curve(3) };
};

const TIER_NAMES = ["light", "medium", "heavy"] as const;
// Which style a man grows when he reaches a tier at an age.
const styleWeights = () =>
	Object.fromEntries(
		TIER_NAMES.map((name, index) => {
			const level = index + 1;
			const inTier = modern.filter(
				(row) =>
					facialHairTier(fh(row)) === level && !NEVER_GENERATE.has(fh(row)),
			);
			const overall = count(inTier, fh);
			const fallback =
				total(overall) > 0
					? overall
					: Object.fromEntries(
							(FACIAL_HAIR_TIERS[name] as readonly string[])
								.filter((id) => !NEVER_GENERATE.has(id))
								.map((id) => [id, 1]),
						);
			return [
				name,
				AGES.map((age) => {
					const { weights } = ageKernel(inTier, age);
					return shrink(
						count(inTier, fh, (row) => weights[inTier.indexOf(row)]!),
						fallback,
						5,
					);
				}),
			];
		}),
	);

// ------------------------------------------------------------------ STUBBLE

const shave = (row: Row): string | undefined => {
	const match = /rgba\((?:\s*\d+\s*,){3}\s*([\d.]+)\s*\)/.exec(
		get(row.face, "head", "shave") ?? "",
	);
	if (!match) {
		return undefined;
	}
	return String(Math.round(Number.parseFloat(match[1]!) * 20) / 20);
};

const stubble = () => {
	const withHair = modern.filter((row) => fh(row) !== "none");
	const everyone = count(withHair, shave);
	const byTier = Object.fromEntries(
		TIER_NAMES.map((name, index) => [
			name,
			shrink(
				count(
					withHair.filter((row) => facialHairTier(fh(row)) === index + 1),
					shave,
				),
				everyone,
				10,
			),
		]),
	);
	const byStyle: Record<string, Weights> = {};
	for (const [style, n] of Object.entries(count(withHair, fh))) {
		if (n >= 10) {
			byStyle[style] = shrink(
				count(
					withHair.filter((row) => fh(row) === style),
					shave,
				),
				byTier[TIER_NAMES[facialHairTier(style) - 1]!]!,
				10,
			);
		}
	}
	const clean = modern.filter((row) => fh(row) === "none");
	const cleanByAge = AGES.map((age) => {
		const { weights } = ageKernel(clean, age);
		return normalize(
			count(clean, shave, (row) => weights[clean.indexOf(row)]!),
		);
	});
	return { byStyle, byTier, cleanByAge };
};

// ------------------------------------------------------------------ LINES

const sigmoid = (x: number) => 1 / (1 + Math.exp(-x));

// SMILE LINES GO WITH THE MOUTH, and a little with age: the real faces draw a
// line beside every grin at any age, and on a straight mouth only now and then,
// more often on a veteran. One logistic fit - a pull for each mouth plus one
// for each age - so a rare mouth borrows the age trend from all of them.
const smileLines = () => {
	const mouths = [...new Set(modern.map((row) => get(row.face, "mouth")))];
	const ageIndex = (age: number) =>
		Math.min(AGES.length - 1, Math.max(0, age - AGE_MIN));
	const bMouth = new Map(mouths.map((m) => [m, 0]));
	const bAge = AGES.map(() => 0);
	const on = (row: Row) => (get(row.face, "smileLine") ?? "none") !== "none";
	const RATE = 0.5;
	const RIDGE_MOUTH = 0.3;
	const SMOOTH_AGE = 30;
	for (let step = 0; step < 4000; step++) {
		const gMouth = new Map(mouths.map((m) => [m, 0]));
		const gAge = AGES.map(() => 0);
		for (const row of modern) {
			const m = get(row.face, "mouth");
			const a = ageIndex(row.age);
			const err = sigmoid(bMouth.get(m)! + bAge[a]!) - (on(row) ? 1 : 0);
			gMouth.set(m, gMouth.get(m)! + err);
			gAge[a]! += err;
		}
		for (const m of mouths) {
			bMouth.set(
				m,
				bMouth.get(m)! -
					(RATE * (gMouth.get(m)! + RIDGE_MOUTH * bMouth.get(m)!)) /
						Math.max(5, modern.length / mouths.length),
			);
		}
		for (let a = 0; a < AGES.length; a++) {
			// Neighbouring ages pulled together, and the whole curve held at a
			// mean of zero so the mouths carry the level.
			const left = bAge[a - 1] ?? bAge[a]!;
			const right = bAge[a + 1] ?? bAge[a]!;
			const smooth = SMOOTH_AGE * (2 * bAge[a]! - left - right);
			bAge[a]! -= (RATE * (gAge[a]! + smooth)) / (modern.length / AGES.length);
		}
		const mean = bAge.reduce((s, v) => s + v, 0) / bAge.length;
		for (let a = 0; a < AGES.length; a++) {
			bAge[a]! -= mean;
		}
		for (const m of mouths) {
			bMouth.set(m, bMouth.get(m)! + mean);
		}
	}
	const ageTrend = rising(bAge);
	const byMouth = Object.fromEntries(
		[...bMouth].map(([m, b]) => [
			m,
			ageTrend.map((t) => round(sigmoid(b + t))),
		]),
	);
	// Every mouth gets a line drawn somehow; an unseen one gets the average.
	const meanB = [...bMouth.values()].reduce((s, v) => s + v, 0) / bMouth.size;
	const style = (row: Row) => {
		const id = get(row.face, "smileLine");
		return id && id !== "none" ? id : undefined;
	};
	const withLine = modern.filter((row) => style(row) !== undefined);
	const everyone = count(withLine, style);
	const styles = Object.fromEntries(
		mouths.map((m) => [
			m,
			shrink(
				count(
					withLine.filter((row) => get(row.face, "mouth") === m),
					style,
				),
				everyone,
				10,
			),
		]),
	);
	return {
		byMouth,
		otherMouth: ageTrend.map((t) => round(sigmoid(meanB + t))),
		styles,
		otherStyles: normalize(everyone),
		size: normalize(
			count(withLine, (row) => String(get(row.face, "smileLine", "size") ?? 1)),
		),
	};
};

// LINES ROUND THE EYES AND ACROSS THE BROW come in at the end of a career, and
// one season of photos has too few men that old to say how fast. The retired
// players do: how many more of them have the line at an age than the young ones
// of their own era, whose photos were picked the same way, averaged over the
// eras. That rise goes on top of what the modern faces have.
const ERAS: ((row: Row) => boolean)[] = [
	(row) => row.modern,
	...[
		[1980, 1995],
		[1995, 2005],
		[2005, 9999],
	].map(
		([from, to]) =>
			(row: Row) =>
				row.lastAge !== undefined &&
				row.draftYear >= from! &&
				row.draftYear < to!,
	),
];
const LINES_YOUNG_TO = 30;
const riseWithAge = (test: (row: Row) => boolean) => {
	const eras = ERAS.map((inEra) =>
		rows
			.filter(inEra)
			.map((row) => ({ ...row, age: row.lastAge ?? row.age }))
			.filter((row) => row.age >= AGE_MIN),
	).map((list) => {
		const young = list.filter((row) => row.age <= LINES_YOUNG_TO);
		const start = young.filter(test).length / young.length;
		return shareByAge(list, test).map((point) => ({
			rise: Math.max(0, point.share - start),
			weight: point.effective,
		}));
	});
	const rise = AGES.map((age, i) => {
		if (age <= LINES_YOUNG_TO) {
			return 0;
		}
		const weight = eras.reduce((sum, era) => sum + era[i]!.weight, 0);
		return (
			eras.reduce((sum, era) => sum + era[i]!.weight * era[i]!.rise, 0) / weight
		);
	});
	return rising(
		shareByAge(modern, test).map((point, i) =>
			Math.max(point.share, rise[i]!),
		),
	);
};

const otherLines = () => {
	const eye = (row: Row) => (get(row.face, "eyeLine") ?? "none") !== "none";
	const forehead = (row: Row) => FOREHEAD.test(get(row.face, "miscLine") ?? "");
	const styles = (test: (row: Row) => boolean, part: string, all: string[]) => {
		const seen = count(rows.filter(test), (row) => get(row.face, part));
		return shrink(seen, Object.fromEntries(all.map((id) => [id, 1])), 2);
	};
	return {
		eye: riseWithAge(eye),
		forehead: riseWithAge(forehead),
		eyeStyles: styles(
			eye,
			"eyeLine",
			maleIds("eyeLine").filter((id) => id !== "none"),
		),
		foreheadStyles: styles(
			forehead,
			"miscLine",
			maleIds("miscLine").filter((id) => FOREHEAD.test(id)),
		),
	};
};

// ------------------------------------------------------------------ DIALS AND BUILD

const dial = (part: string, key: string, places = 2) =>
	normalize(
		count(modern, (row) => {
			const v = part === "" ? row.face[key] : get(row.face, part, key);
			return typeof v === "number" ? String(round(v, places)) : undefined;
		}),
	);

const flips = () =>
	Object.fromEntries(
		["hair", "mouth", "nose"].map((part) => [
			part,
			round(
				modern.filter((row) => get(row.face, part, "flip") === true).length /
					modern.length,
			),
		]),
	);

// FATNESS AND BODY WIDTH FOLLOW WEIGHT FOR HEIGHT. Five bands of BMI, at the
// real faces' fifths, each with its own draw; and what fatness gains a year
// once a career passes FATNESS_FROM_AGE, beyond what his weight explains.
const FATNESS_FROM_AGE = 27;
const build = () => {
	const withBmi = modern.filter((row) => row.bmi !== undefined);
	const sorted = withBmi.map((row) => row.bmi!).sort((a, b) => a - b);
	const edges = [0.2, 0.4, 0.6, 0.8].map((q) =>
		round(sorted[Math.floor(q * sorted.length)]!, 2),
	);
	const band = (bmi: number) => edges.filter((edge) => bmi >= edge).length;
	const bands = [0, 1, 2, 3, 4].map((i) =>
		withBmi.filter((row) => band(row.bmi!) === i),
	);
	// The baseline is fitted on faces before the age gain starts, so the gain
	// is not counted twice.
	const young = (list: Row[]) => {
		const before = list.filter((row) => row.age <= FATNESS_FROM_AGE);
		return before.length >= 30 ? before : list;
	};
	const fatness = bands.map((list) =>
		normalize(
			count(young(list), (row) => String(round(row.face.fatness ?? 0, 2))),
		),
	);
	const bodySize = bands.map((list) =>
		normalize(
			count(list, (row) =>
				String(round(get(row.face, "body", "size") ?? 1, 2)),
			),
		),
	);
	const mean = bands.map((list) => {
		const base = young(list);
		return (
			base.reduce((s, row) => s + (row.face.fatness ?? 0), 0) / base.length
		);
	});
	let xy = 0;
	let xx = 0;
	for (const row of withBmi) {
		const x = Math.max(0, row.age - FATNESS_FROM_AGE);
		xy += x * ((row.face.fatness ?? 0) - mean[band(row.bmi!)]!);
		xx += x * x;
	}
	return {
		bmiEdges: edges,
		fatness,
		bodySize,
		fatnessFromAge: FATNESS_FROM_AGE,
		fatnessPerYear: round(Math.max(0, xx > 0 ? xy / xx : 0), 4),
	};
};

// ------------------------------------------------------------------ HAIR BACKS

// What hangs behind a hairstyle (braids behind cornrows, a mop behind long
// hair). A style the real faces barely wear borrows "nothing behind".
const hairBacks = () => {
	const out: Record<string, Weights> = {};
	const hairs = [...new Set(modern.map((row) => get(row.face, "hair")))];
	for (const hair of hairs) {
		const list = modern.filter((row) => get(row.face, "hair") === hair);
		const backs = shrink(
			count(list, (row) => get(row.face, "hairBg") ?? "none"),
			{ none: 1 },
			3,
		);
		if (Object.keys(backs).some((id) => id !== "none")) {
			out[hair] = backs;
		}
	}
	return out;
};

// ------------------------------------------------------------------ LINKS

// THE PARTS THAT GO TOGETHER. In the real faces a head goes with a hairstyle,
// a nose with a mouth, a brow with a nose - inside each ancestry, not just
// because of it. A Chow-Liu tree keeps the strongest of those links: every
// pair of parts is scored by how much one tells about the other (mutual
// information, worked out inside each ancestry and averaged, so ancestry
// itself is not mistaken for a link, and with the small-sample bias taken
// off), the best tree joining all of them is kept, and each part is drawn
// after its parent in it. A link is stored as a lift - how much more or less
// often a drawing turns up beside each of its parent's drawings than overall -
// so a group's own share of a drawing still sets the level.
const LINK_ROOT = "hair";
const LINK_PRIOR = 3;
const LIFT_MIN = 1.1;

const mutualInformation = (list: Row[], a: string, b: string) => {
	const n = list.length;
	const ca = count(list, (row) => get(row.face, a));
	const cb = count(list, (row) => get(row.face, b));
	const cab = count(list, (row) => `${get(row.face, a)}|${get(row.face, b)}`);
	let mi = 0;
	for (const [key, nab] of Object.entries(cab)) {
		const [x, y] = key.split("|");
		mi += (nab / n) * Math.log((nab * n) / (ca[x!]! * cb[y!]!));
	}
	// Miller-Madow: what chance alone adds for tables this size.
	const cells = Object.keys(cab).length;
	const ka = Object.keys(ca).length;
	const kb = Object.keys(cb).length;
	return mi - (cells - ka - kb + 1) / (2 * n);
};

const links = () => {
	const groups = RACES.map((race) => byRace[race]).filter(
		(list) => list.length >= 50,
	);
	const sizes = groups.reduce((s, list) => s + list.length, 0);
	const score = (a: string, b: string) =>
		groups.reduce(
			(s, list) => s + (list.length / sizes) * mutualInformation(list, a, b),
			0,
		);
	// Prim's algorithm from the root: the maximum spanning tree.
	const parent: Record<string, string> = {};
	const order = [LINK_ROOT];
	while (order.length < PARTS.length) {
		let best: { from: string; to: string; mi: number } | undefined;
		for (const from of order) {
			for (const to of PARTS) {
				if (order.includes(to)) {
					continue;
				}
				const mi = score(from, to);
				if (!best || mi > best.mi) {
					best = { from, to, mi };
				}
			}
		}
		parent[best!.to] = best!.from;
		order.push(best!.to);
		console.log(
			`link ${best!.from} -> ${best!.to} (${best!.mi.toFixed(3)} nats)`,
		);
	}
	// Each face is held against what its OWN ancestry would draw, so a
	// hairstyle that mostly one group wears does not drag that group's other
	// parts along as if they were linked to the hair.
	const lift: Record<string, Record<string, Weights>> = {};
	for (const child of order.slice(1)) {
		const up = parent[child]!;
		const ownShare = Object.fromEntries(
			RACES.map((race) => [
				race,
				normalize(count(byRace[race], (row) => get(row.face, child))),
			]),
		);
		lift[child] = {};
		const parents = count(modern, (row) => get(row.face, up));
		for (const [value, n] of Object.entries(parents)) {
			if (n < 5) {
				continue;
			}
			const list = modern.filter((row) => get(row.face, up) === value);
			const here = count(list, (row) => get(row.face, child));
			const expected: Weights = {};
			for (const row of list) {
				for (const [id, share] of Object.entries(ownShare[row.race]!)) {
					expected[id] = (expected[id] ?? 0) + share;
				}
			}
			const out: Weights = {};
			for (const [id, e] of Object.entries(expected)) {
				// A drawing seen this many more or fewer times than expected
				// moves the ratio only as far as the count can carry it.
				const ratio = ((here[id] ?? 0) + LINK_PRIOR) / (e + LINK_PRIOR);
				if (ratio >= LIFT_MIN || ratio <= 1 / LIFT_MIN) {
					out[id] = round(ratio, 2);
				}
			}
			if (Object.keys(out).length > 0) {
				lift[child][value] = out;
			}
		}
	}
	return { order, parent, lift };
};

// ------------------------------------------------------------------ WRITE

const raceTable = (race: Race | undefined) => {
	const list = race === undefined ? modern : byRace[race];
	return {
		faces: list.length,
		parts: Object.fromEntries(
			PARTS.map((part) => [part, partWeights(part, race)]),
		),
		// What the years do to him (see the generator): of the big hair he came
		// in with, the share still worn; what it is cut to; a shaved head; a
		// grin rather than a straight mouth; a headband, and which.
		bigHair: bigHairKept(race),
		shortHair: shortHair(race),
		shaved: rising(ownCurve(race, isShaved)),
		grin: rising(ownCurve(race, (row) => GRIN.has(get(row.face, "mouth")))),
		headband: rising(
			ownCurve(race, (row) => HEADBANDS.has(get(row.face, "accessories"))),
		),
		headbands: addOnWeights("accessories", race, HEADBANDS),
		glasses: addOnWeights("glasses", race),
		marks: shrink(
			count(list, marks),
			count(modern, marks),
			race === undefined ? 0 : PRIOR,
			marksAllowed,
		),
		hairColor: hairColors(race),
		facialHair: tierCurves(race),
	};
};

const table = {
	source: {
		repo: "achum5/bbgm-real-faces",
		file: path.basename(leaguePath),
		season,
		modernFaces: modern.length,
		allFaces: rows.length,
	},
	ages: [AGE_MIN, AGE_MAX],
	races: {
		all: raceTable(undefined),
		...Object.fromEntries(RACES.map((race) => [race, raceTable(race)])),
	},
	links: links(),
	facialHairStyles: styleWeights(),
	stubble: stubble(),
	smileLines: smileLines(),
	lines: otherLines(),
	hairBacks: hairBacks(),
	dials: {
		eyeAngle: dial("eye", "angle", 0),
		eyebrowAngle: dial("eyebrow", "angle", 0),
		noseSize: dial("nose", "size"),
		earSize: dial("ear", "size"),
		flips: flips(),
	},
	build: build(),
};

// Formatted the way the repo formats it, so a re-fit only shows what moved.
writeFileSync(OUT, JSON.stringify(table));
execFileSync(
	path.join(import.meta.dirname, "../node_modules/.bin/oxfmt"),
	[OUT],
	{ stdio: "ignore" },
);
console.log(
	`Wrote ${path.relative(process.cwd(), OUT)} from ${modern.length} modern faces (${rows.length} in all).`,
);
