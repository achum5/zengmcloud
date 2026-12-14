// THE HAND-MADE STYLE LISTS, kept for the faces that are not players.
//
// Players' faces are drawn from the real faces now (see realisticFaces.ts and
// data/realFaceTable.json). These lists are what the generator used before
// that, and they still draw the crowd: the reporters, fans and other accounts
// in socialFaces.ts, whose faces are rebuilt from their ids every time they
// are shown - so changing what they draw from would change every one of them.

import type { Race } from "../../common/types.ts";
import { HAIR_BALD, HAIR_THINNING } from "./faceCatalog.ts";

// HAIR TEXTURE FOLLOWS ANCESTRY. facesjs uses race only for color palettes
// and picks hairSTYLES uniformly, so straight flowing hair (curtains, shaggy
// cuts, emo swoops) lands on Black players at the same rate as anyone - and
// afros, dreads and hi-top fades land on players whose hair could essentially
// never grow into them. Both directions read as wrong on a roster page.
//
// Styles were classified from their rendered appearance, not their names
// (same method as the facial hair groups; "juice" and "high" turn out to be
// hi-top fades, which a name alone would never tell you):
//
//  - universal: short cuts, buzzes, fades, crops and loose curls - textures
//    and lengths anyone plausibly wears.
//  - straight: styles that need straight flowing hair.
//  - coiled: styles that need tightly coiled hair.
//
// "brown" spans the widest real range of hair (Latino, Middle Eastern, South
// Asian), so it keeps everything.
export const HAIR_TEXTURES = {
	universal: [
		"bald",
		"crop",
		"crop-fade",
		"crop-fade2",
		"curly",
		"curly2",
		"curly3",
		"curlyFade1",
		"curlyFade2",
		"fauxhawk-fade",
		"short",
		"short2",
		"short3",
		"short-bald",
		"short-fade",
		"short-fade-2",
		"spike3",
	],
	straight: [
		"emo",
		"faux-hawk",
		"hair",
		"longHair",
		"messy",
		"messy-short",
		"middle-part",
		"parted",
		"shaggy1",
		"shaggy2",
		"shortBangs",
		"spike",
		"spike2",
		"spike4",
	],
	coiled: [
		"afro",
		"afro2",
		"blowoutFade",
		"cornrows",
		"dreads",
		"high",
		"juice",
		"tall-fade",
	],
} as const;

// NOT WRONG FOR ANYONE'S HAIR - WRONG FOR A BASKETBALL LEAGUE.
//
// Texture is one axis; era is another. These four grow on plenty of real
// heads, they just do not turn up on an NBA floor: hair hanging past the jaw,
// a 2000s side fringe, two shades of skater shag. Uniform selection puts one
// on roughly one player in ten, which is how a 30-year-old small forward ends
// up with curtains down to his chin.
//
// Thinned rather than deleted, the same call made for the period facial hair:
// at this rate they show up about once every couple of rosters, which is a
// character and not a pattern. Deleting them outright would cost the league
// variety it cannot spare, and some players really do look like this.
export const HAIR_RARE: readonly string[] = [
	"longHair",
	"emo",
	"shaggy1",
	"shaggy2",
];

// PERIOD CUTS. Same problem as the period facial hair, on the other end of the
// head: `high` and `juice` are hi-top fades - a real style, worn by real
// players, and essentially extinct on a modern floor. Uniform selection puts
// one on about one Black player in twelve, which is how a draft class turns up
// with three of them.
//
// Thinned rather than deleted, and NOT restricted by ancestry the way HAIR_RARE
// is: there is nothing implausible about who wears these, only about how many
// and when. At this rate they turn up as a throwback rather than as a trend,
// which is also right for a league that can be set in any era.
export const HAIR_PERIOD: readonly string[] = ["high", "juice"];

// SPIKED AND FAUX-HAWKED. Six styles between them, and uniform selection
// plus the texture re-roll - which for a white or Asian player draws from a
// pool that is 40% these - put one on more than a fifth of every non-Black
// player. Measured on a generated league: 22% of white and Asian players, 20%
// of brown, and a roster page that looked like a boy band. A real floor has a
// few. Thinned the way the period cuts are, and kept out of the re-roll pool,
// to roughly a third of that.
export const HAIR_SPIKED: readonly string[] = [
	"spike",
	"spike2",
	"spike3",
	"spike4",
	"faux-hawk",
	"fauxhawk-fade",
	// And the jagged fringe, which is the same boy band from the front.
	"shortBangs",
];

const RARE_HAIR = new Set<string>(HAIR_RARE);
const PERIOD_HAIR = new Set<string>(HAIR_PERIOD);
const SPIKED_HAIR = new Set<string>(HAIR_SPIKED);

const STRAIGHT_HAIR = new Set<string>(HAIR_TEXTURES.straight);
const COILED_HAIR = new Set<string>(HAIR_TEXTURES.coiled);

export const hairAllowedForRace = (
	hairId: string,
	race: Race | undefined,
): boolean => {
	if (race === undefined) {
		// A generated relative inherits a face rather than a race: nothing to
		// judge it against.
		return true;
	}
	if (RARE_HAIR.has(hairId)) {
		// Hair worn long and loose enough to hang past the jaw. Held to the one
		// ancestry it reads as - a league owner's call after a brown-skinned
		// forward turned up in curtains - and rare even there.
		return race === "white";
	}
	if (race === "brown") {
		// The widest real range of hair (Latino, Middle Eastern, South Asian):
		// nothing left to rule out.
		return true;
	}
	if (STRAIGHT_HAIR.has(hairId)) {
		return race !== "black";
	}
	if (COILED_HAIR.has(hairId)) {
		return race === "black";
	}
	// Universal, or a style outside the male catalog - leave it be.
	return true;
};

// The pool a texture-implausible style is re-rolled from. Balding looks stay
// out of it: whether a player is balding is the age logic's decision, not a
// side effect of swapping hair texture.
export const hairPoolForRace = (race: Race): readonly string[] => {
	const pool = [
		...HAIR_TEXTURES.universal,
		...(race === "black" ? HAIR_TEXTURES.coiled : []),
		...(race === "white" || race === "asian" ? HAIR_TEXTURES.straight : []),
		...(race === "brown"
			? [...HAIR_TEXTURES.straight, ...HAIR_TEXTURES.coiled]
			: []),
	];
	return pool.filter(
		(id) =>
			id !== HAIR_THINNING &&
			id !== HAIR_BALD &&
			!RARE_HAIR.has(id) &&
			!PERIOD_HAIR.has(id) &&
			!SPIKED_HAIR.has(id),
	);
};

// FEATURES THAT READ AS A CARTOON.
//
// facesjs draws every eye, mouth and nose uniformly, and a few of them are
// drawn for a cartoon: a pop-eyed stare, a bug-eyed circle, a squint of slits,
// a gritted-teeth grimace, an open-mouthed gape, a bulb nose, a Pinocchio.
// Rendered side by side - which is how these lists were made - most variants
// read as a face at rest and a handful read as an expression, and an
// expression on a headshot is what makes a roster page look like a comic
// strip. Thinned, not removed: one in a while is a character.
export const EYES_CARTOON: readonly string[] = [
	"eye1",
	"eye2",
	"eye7",
	"eye8",
	"eye10",
	"eye11",
	"eye15",
];
export const EYES_NATURAL: readonly string[] = [
	"eye3",
	"eye4",
	"eye5",
	"eye6",
	"eye9",
	"eye12",
	"eye13",
	"eye14",
	"eye16",
	"eye17",
	"eye18",
	"eye19",
];
export const MOUTHS_CARTOON: readonly string[] = [
	"angry",
	"mouth",
	"mouth7",
	"mouth8",
];
export const MOUTHS_NATURAL: readonly string[] = [
	"closed",
	"mouth2",
	"mouth3",
	"mouth4",
	"mouth5",
	"mouth6",
	"side",
	"smile-closed",
	"smile",
	"smile2",
	"smile3",
	"smile4",
	"straight",
];
export const NOSES_CARTOON: readonly string[] = [
	"honker",
	"pinocchio",
	"nose3",
	"nose7",
	"nose9",
	"nose14",
];
export const NOSES_NATURAL: readonly string[] = [
	"nose1",
	"nose2",
	"nose4",
	"nose5",
	"nose6",
	"nose8",
	"nose10",
	"nose11",
	"nose12",
	"nose13",
	"small",
];

// HAIR COLOUR, and what it goes with.
//
// Black players' hair is black. The first cut of these lists gave them a dark
// brown as one of three anchors - "#3b2a20", as common as the black - and with
// the brightness nudge on top it rendered as plainly brown hair, and a brown
// beard to match, on a third of the league's Black players, which a league
// owner reported. Black hair under arena light is a warm near-black, not a
// brown, so the list is near-blacks only.
//
// "brown" is facesjs's lighter-brown skin, which in an American league is
// mostly lighter-skinned Black and mixed players as much as Latino or South
// Asian ones - the default USA mix draws it for a third of all players - and
// the same reddish brown read the same wrong way on them. Near-blacks too.
//
// White hair is the one real range, and facesjs drew it flat across eight
// colours: one white player in eight a redhead and one in four blond, on a
// league where red hair is a curiosity. Weighted toward the browns instead
// (HAIR_TONE_WEIGHTS), and the light colours fall away on darker, olive skin -
// a deeply tanned man with strawberry-blond hair is a combination you can
// find, and one a roster page full of them makes look like a mistake.
export const HAIR_TONES: Record<Race, readonly string[]> = {
	white: [
		"#272421",
		"#3D2314",
		"#5A3825",
		"#CC9966",
		"#2C1608",
		"#B55239",
		"#e9c67b",
		"#D7BF91",
	],
	asian: ["#272421", "#0f0902", "#2e1f16"],
	brown: ["#141110", "#1c1008", "#211c19", "#272421"],
	black: ["#141110", "#1a1613", "#211c19", "#272421"],
};

// Relative weights, in the same order as HAIR_TONES. Missing means even.
//
// For white players, measured against what a league of mostly American and
// European players looks like: dark and mid browns most of all, then black and
// light brown, blond about one in ten and red about one in thirty.
export const HAIR_TONE_WEIGHTS: Partial<Record<Race, readonly number[]>> = {
	white: [10, 20, 20, 12, 14, 4, 6, 8],
};

// The light colours - light brown, red, the two blonds - that thin out on
// darker skin. At the darkest white anchor they keep this share of their
// weight.
const LIGHT_HAIR = new Set(["#CC9966", "#B55239", "#e9c67b", "#D7BF91"]);
const LIGHT_HAIR_ON_DARKEST_SKIN = 0.15;

// `skinDepth` is where the skin sits in its race's range, 0 lightest to 1
// darkest (see skinToneAt).
export const hairTone = (
	race: Race,
	rand: () => number,
	skinDepth = 0.5,
): string => {
	const tones = HAIR_TONES[race];
	const base = HAIR_TONE_WEIGHTS[race];
	const weights = tones.map((tone, i) => {
		const w = base?.[i] ?? 1;
		return LIGHT_HAIR.has(tone)
			? w * (1 - (1 - LIGHT_HAIR_ON_DARKEST_SKIN) * skinDepth)
			: w;
	});
	const total = weights.reduce((a, b) => a + b, 0);
	let roll = rand() * total;
	for (const [i, w] of weights.entries()) {
		roll -= w;
		if (roll < 0) {
			return tones[i]!;
		}
	}
	return tones.at(-1)!;
};
