// WHAT THE FACESJS DRAWINGS ARE, for everything that has to sort them.
//
// Read by the Realistic Faces generator (util/realisticFaces.ts) and by the
// script that fits its face table from the real faces repo
// (tools/fit-real-faces.ts), so the two always agree on what a style is. Pure
// data and pure functions: the script imports this file straight into node.

import type { Race } from "../../common/types.ts";

// The style groups, assigned by looking at all 83 rendered styles rather than
// guessing from their names. A test asserts these cover facesjs's list exactly,
// so a library update that adds styles fails loudly instead of silently
// dropping them out of circulation.
export const FACIAL_HAIR_TIERS = {
	// A 19-year-old can plausibly turn up with any of these.
	light: [
		"soul",
		"soul-stache",
		"goatee-thin",
		"goatee-thin-stache",
		"mustache-thin",
		"chin-strap",
		"chin-strapStache",
		"sideburns1",
		"sideburns2",
		"sideburns3",
		"goatee1",
		"goatee1-stache",
		"goatee2",
		"goatee3",
		"goatee4",
		"goatee4-stache",
		"goatee5",
		"goatee6",
		"goatee7",
		"goatee8",
		"goatee9",
		"goatee10",
		"goatee11",
		"goatee12",
		"goatee15",
		"goatee16",
		"goatee17",
		"goatee18",
		"goatee19",
		"beard-patchy",
		"mustache-pencil",
		"mustache-goatee-short",
	],
	// Connected goatees and real mustaches - reads as mid-twenties and up.
	medium: [
		"fullgoatee",
		"fullgoatee2",
		"fullgoatee3",
		"fullgoatee4",
		"fullgoatee5",
		"fullgoatee6",
		"mustache1",
		"mustache1SB1",
		"mustache1SB2",
		"anchor",
		"goatee-long",
		"mustache-thick",
	],
	// Full beards.
	heavy: [
		"beard1",
		"beard2",
		"beard3",
		"beard4",
		"beard5",
		"beard6",
		"beard-point",
		"beard-boxed",
		"beard-curly",
		"beard-faded",
		"beard-long",
		"beard-square",
	],
	// Mutton chops, neckbeards, chin curtains, Wolverine chops, Wilt sideburns.
	// LISTED BUT NEVER GENERATED - see NEVER_GENERATE. The list stays because
	// it is also what classifies a face that already has one.
	period: [
		"harley1",
		"harley1-sb-1",
		"harley1-sb-2",
		"harley2",
		"harley2-sb-1",
		"harley2-sb-2",
		"harly3",
		"harly3-sb-1",
		"harly3-sb-2",
		"honest-abe",
		"honest-abe-stache",
		"logan",
		"loganGoatee2",
		"loganGoatee2Stache",
		"loganGoatee3",
		"loganGoatee3soul",
		"loganGoatee3soulStache",
		"loganSoul",
		"mutton",
		"muttonGoatee1",
		"muttonGoatee1Stache",
		"muttonGoatee2",
		"muttonGoatee2Stache",
		"muttonGoatee5",
		"muttonGoatee5Stache",
		"muttonSoul",
		"muttonStache",
		"muttonStacheSoul",
		"neckbeard",
		"neckbeard2",
		"neckbeard2SB1",
		"neckbeard2SB2",
		"neckbeardSB1",
		"neckbeardSB2",
		"wilt",
		"wilt-sideburns-long",
		"wilt-sideburns-short",
		"mustache-handlebar",
	],
} as const;

export type FacialHairTier = keyof typeof FACIAL_HAIR_TIERS;

// The order a beard fills out in, thinnest first.
export const TIER_ORDER: readonly FacialHairTier[] = [
	"light",
	"medium",
	"heavy",
	"period",
];

export const tierOf = (facialHairId: string): FacialHairTier | undefined => {
	for (const tier of TIER_ORDER) {
		if ((FACIAL_HAIR_TIERS[tier] as readonly string[]).includes(facialHairId)) {
			return tier;
		}
	}
	return undefined;
};

// STYLES THE LEAGUE NEVER GROWS, chosen by rendering all 83 and looking.
//
// How OFTEN a style is grown comes from the real faces (see
// data/realFaceTable.ts); this list only says which ones a made-up player is
// never handed at all, whatever the real faces do. The dotted goatee and
// mustache (goatee-thin, goatee-thin-stache, mustache-thin) used to be here as
// "a row of stitches"; over cheek stubble, the way the hand-picked faces wear
// them, they are the league's second and fourth most common looks, so they
// are back.
//
// The tiers above were built to decide WHEN a style is plausible, and they do
// that well, but plausible-for-an-age is not the same question as "does this
// belong on a basketball player at all". A field report of a 23-year-old
// wearing a mustache with flared chops is what separated them: nothing about
// the age model was wrong - mustache1SB1 is a legitimate medium-tier style and
// he was old enough for the medium tier - the style itself just does not
// belong in the league.
//
// Three groups, all judged from the rendered art:
//
//  - The whole PERIOD tier. Horseshoe biker mustaches (harley*), Amish chin
//    curtains (honest-abe*), Wolverine chops (logan*), mutton chops (mutton*),
//    neckbeards and Wilt's long sideburns. These were kept as "a rare touch on
//    the oldest players" for the sake of variety; a league that draws them at
//    all is a league where they turn up, and they read as costume every time.
//  - MUSTACHE PLUS FLARED CHOPS (mustache1SB1, mustache1SB2), which are the
//    mutton-chop look wearing a medium-tier label - and the one in the report.
//  - The BEADED novelties (beard5, beard6, fullgoatee5, fullgoatee6), which
//    render as pale blue blocks hanging under the chin and read as a drawing
//    error rather than as hair.
//
// Only GENERATION is affected. A face that already has one of these keeps it -
// nothing in this file has ever taken facial hair away, and a save full of
// silently rewritten faces is worse than the styles are - so the way to be rid
// of one already in a league is the revert control in the appearance gallery.
//  - SIDEBURNS ON A CLEAN FACE (sideburns1-3). Rendered, they are two
//    strips of hair with nothing between them, a 1970s look that no player
//    wears, and the one a league owner reported.
//  - The SOUL PATCH alone (soul, soul-stache): a real thing, but on a
//    generated face it reads as a smudge, and it was one light-tier draw in
//    five.
//  - The CHIN STRAP (chin-strap, chin-strapStache). Filed as light because it
//    is a thin line, but the line runs ear to ear around the whole jaw, so
//    rendered it is as heavy as a full beard - on a nineteen-year-old, the
//    single most aging thing a draft class could be handed. Hand-picking real
//    players' faces settled on stubble (head.shave) for the same look.
export const NEVER_GENERATE: ReadonlySet<string> = new Set([
	...FACIAL_HAIR_TIERS.period,
	"mustache1SB1",
	"mustache1SB2",
	"fullgoatee5",
	"fullgoatee6",
	"beard5",
	"beard6",
	"sideburns1",
	"sideburns2",
	"sideburns3",
	"soul",
	"soul-stache",
	"chin-strap",
	"chin-strapStache",
]);

// The horseshoe, and the shaved head. Nothing generates the horseshoe - a
// player who loses his hair shaves his head - but facesjs still draws it as
// one of its ordinary styles, and faces already carrying it have to be
// recognised.
export const HAIR_THINNING = "short-bald";
export const HAIR_BALD = "bald";

// HAIR THAT HAS TO GO SOMEWHERE BEFORE IT GOES AWAY. Losing your hair does not
// turn an afro into a shaved head overnight: the volume is cut first. These
// styles are the ones with volume to cut; everything else is already short.
export const HAIR_VOLUMINOUS: readonly string[] = [
	"afro",
	"afro2",
	"blowoutFade",
	"braids-long",
	"cornrows",
	"cornrows-back",
	"cornrows-curved",
	"curly3",
	"dreads",
	"emo",
	"faux-hawk",
	"frohawk",
	"hair",
	"high",
	"juice",
	"locs-fade",
	"locs-long",
	"locs-short",
	"long-curls",
	"longHair",
	"man-bun",
	"messy",
	"mini-afro",
	"mullet",
	"shaggy1",
	"shaggy2",
	"spike",
	"spike2",
	"spike4",
	"tall-fade",
];

// A hairline gone back at the temples, and staying there.
export const HAIR_RECEDING = "receding";

// THE DRAWINGS THE REAL FACES WERE PICKED BEFORE. Our own faces.js has cuts and
// beards the original did not when every real player's face was picked by hand,
// so a man with locs, twists or box braids was given "cornrows", and one with a
// long beard "beard3": the nearest there was. The share of each old drawing is
// therefore the share of everything it stood in for, and this says how that
// share divides, between the drawing itself (what is left over) and the ones
// it stood in for, going by how men in the league with that kind of hair wear
// it. How much of the league has each KIND of hair stays the real faces' own.
//
// Tight curls and straight hair stood behind different cuts, so the hair
// divides one way for Black and brown-skinned men, another for the rest. Once
// the real faces are picked again with these drawings, a drawing they use is
// in the table by itself and its line here goes.
export type StoodFor = Record<string, Record<string, number>>;
const TIGHT_HAIR: StoodFor = {
	cornrows: {
		"cornrows-back": 0.13,
		"cornrows-curved": 0.09,
		"braids-long": 0.05,
		"locs-short": 0.15,
		"locs-fade": 0.13,
		"locs-long": 0.07,
		"twists-fade": 0.12,
	},
	dreads: { "locs-short": 0.3, "locs-fade": 0.3 },
	curly3: { "mini-afro": 0.2, "twists-fade": 0.14, "curly-fringe": 0.06 },
	curly2: { "twists-fade": 0.15, "curly-fringe": 0.1 },
	afro: { "mini-afro": 0.35, frohawk: 0.05 },
	afro2: { frohawk: 0.08 },
	short: { waves: 0.3, lineup: 0.15 },
	short3: { waves: 0.2, "mini-afro": 0.12, lineup: 0.08 },
	crop: { waves: 0.25, lineup: 0.15 },
	longHair: { "man-bun": 0.2, "long-curls": 0.2 },
};
const STRAIGHT_HAIR: StoodFor = {
	hair: { quiff: 0.12, "slick-back": 0.05, "man-bun": 0.04, mullet: 0.03 },
	parted: { "comb-over": 0.25, "slick-back": 0.12, quiff: 0.08 },
	messy: { quiff: 0.12, "curly-fringe": 0.08 },
	curly2: { "curly-fringe": 0.25, "long-curls": 0.05 },
	curly3: { "curly-fringe": 0.3 },
	short: { lineup: 0.15 },
	short3: { lineup: 0.1 },
	crop: { lineup: 0.15 },
	"short-fade": { lineup: 0.2 },
	shaggy1: { mullet: 0.12, "long-curls": 0.08 },
	longHair: { "man-bun": 0.25, "long-curls": 0.2, mullet: 0.1 },
	"middle-part": { "slick-back": 0.1 },
};
export const HAIR_STOOD_FOR: Record<Race | "all", StoodFor> = {
	black: TIGHT_HAIR,
	brown: TIGHT_HAIR,
	white: STRAIGHT_HAIR,
	asian: STRAIGHT_HAIR,
	all: { ...STRAIGHT_HAIR, ...TIGHT_HAIR },
};
export const FACIAL_HAIR_STOOD_FOR: StoodFor = {
	"goatee-thin-stache": { "beard-patchy": 0.06 },
	"goatee1-stache": { "mustache-goatee-short": 0.35 },
	"mustache-thin": { "mustache-pencil": 0.3 },
	fullgoatee: { anchor: 0.06, "goatee-long": 0.03 },
	mustache1: { "mustache-thick": 0.12 },
	beard2: { "beard-boxed": 0.25, "beard-faded": 0.25 },
	beard1: { "beard-boxed": 0.3 },
	beard3: { "beard-long": 0.2, "beard-square": 0.15, "beard-curly": 0.2 },
};

// The hair that hangs behind these, drawn with them.
export const HAIR_BACK_OF: Record<string, string> = {
	"braids-long": "braids-long",
	"cornrows-back": "cornrow-braids",
	"locs-long": "locs-long",
	"locs-short": "locs-short",
	"long-curls": "long-curls",
	mullet: "mullet",
};

// SKIN, ACROSS THE WHOLE RANGE, per ancestry. A tone is drawn BETWEEN two
// neighbouring anchors, so no two players need share one, and a face's
// ancestry is read back off its skin by the nearest anchor (raceOfSkin) - by
// the game and by the fitting script alike, which is what lets the script sort
// the real faces into the same four groups the generator draws for.
//
// Fitted to the skin tones hand-picked from the photos of the 525 players on
// current NBA rosters. Each list is ordered light to dark, which skinToneAt
// relies on, and no two share an anchor, so raceOfSkin has one answer each.
export const SKIN_TONES: Record<Race, readonly string[]> = {
	white: ["#fbe9de", "#f5dccd", "#eccbb5", "#e3bda5", "#dbae8f"],
	asian: ["#ffe2cf", "#f8d2b6", "#f0c39f", "#e8b587", "#dca471", "#cf945f"],
	brown: ["#d4a283", "#cc9a78", "#c49070", "#b07a5f", "#a67358", "#9b6a50"],
	black: [
		"#a06e55",
		"#8d5d45",
		"#80523e",
		"#7a4a36",
		"#74453d",
		"#6e4030",
		"#673a2a",
	],
};

export const hexToRgb = (hex: string): [number, number, number] => [
	Number.parseInt(hex.slice(1, 3), 16),
	Number.parseInt(hex.slice(3, 5), 16),
	Number.parseInt(hex.slice(5, 7), 16),
];

// The ancestry a skin colour was drawn for: the race of the nearest anchor.
// A heuristic, and honest about it - the light end of brown and the dark ends
// of white and asian sit close together - but the same heuristic on both
// sides of the table.
export const raceOfSkin = (color: unknown): Race | undefined => {
	if (typeof color !== "string" || !/^#[\da-f]{6}$/i.test(color)) {
		return undefined;
	}
	const [r, g, b] = hexToRgb(color);
	let best: { race: Race; distance: number } | undefined;
	for (const [race, palette] of Object.entries(SKIN_TONES) as [
		Race,
		readonly string[],
	][]) {
		for (const entry of palette) {
			const [r2, g2, b2] = hexToRgb(entry);
			const distance = (r - r2) ** 2 + (g - g2) ** 2 + (b - b2) ** 2;
			if (!best || distance < best.distance) {
				best = { race, distance };
			}
		}
	}
	return best?.race;
};
