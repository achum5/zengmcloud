// ART ON A FLOOR: what is stained into its wood or painted on its lane and
// its apron, as NBA floors have it - a skyline along the sideline, rays off
// center court, a pattern in the lane. Each is drawn by the game (see
// ui/views/LiveGame/courtArt), so all a court keeps is which, where and in
// what color: a team recolored has its art follow.

// What there is to draw, as the court editor names it.
export const COURT_MOTIFS = {
	solid: "Solid",
	fadeEnds: "Fade from the baselines",
	fadeCenter: "Fade from center court",
	fadeNear: "Fade from the near sideline",
	glow: "Glow",
	logo: "Team logo",
	skyline: "City skyline",
	rays: "Rays",
	rimRays: "Rays from the baskets",
	ripples: "Rings",
	rimRipples: "Rings from the baskets",
	sunset: "Sunset",
	arches: "Arches",
	chevrons: "Chevrons",
	slants: "Slanted stripes",
	pinstripes: "Pinstripes",
	bars: "Bars",
	streaks: "Speed lines",
	checkers: "Checkers",
	argyle: "Argyle",
	tartan: "Tartan",
	lattice: "Lattice",
	hex: "Honeycomb",
	hexFade: "Honeycomb, filled",
	facets: "Facets",
	bricks: "Bricks",
	seigaiha: "Wave scales",
	scales: "Scales",
	deco: "Deco fans",
	girih: "Star tiles",
	azulejo: "Painted tiles",
	textile: "Woven diamonds",
	steps: "Stepped diamond",
	meander: "Key border",
	diamonds: "Diamond border",
	rope: "Rope border",
	mountains: "Mountains",
	waves: "Waves",
	topo: "Contour lines",
	treeRings: "Tree rings",
	flames: "Flames",
	bolts: "Lightning",
	cyclone: "Cyclone",
	snow: "Snowflakes",
	stars: "Stars",
	sparkles: "Night sky",
	orbits: "Orbits",
	web: "Web",
	wings: "Wings",
	claws: "Claw marks",
	tentacles: "Tentacles",
	mandala: "Petals",
	tulips: "Tulips",
	rose: "Rose",
	palms: "Palm trees",
	bamboo: "Bamboo",
	laurel: "Laurel",
	staff: "Sheet music",
	guilloche: "Engraving",
	chip: "Poker chip",
	compass: "Compass",
	wheels: "Wheels",
	roads: "Crossroads",
	scope: "Crosshair",
	jack: "Union Jack",
	pyramids: "Pyramids",
	cracks: "Fault lines",
	seismic: "Seismograph",
	splatter: "Splatter",
	drips: "Drips",
	holes: "Holes",
	sprinkles: "Seeds",
	beams: "Spotlights",
} as const;
export type CourtMotif = keyof typeof COURT_MOTIFS;

// Where on the floor it goes.
export const COURT_ART_AREAS = {
	court: "Whole court",
	outside: "Outside the three-point lines",
	inside: "Inside the three-point lines",
	arc: "Inside the lines, not the lane",
	lane: "Lane",
	top: "Free throw circle",
	circle: "Center circle",
	apron: "Rails and sidelines",
} as const;
export type CourtArtArea = keyof typeof COURT_ART_AREAS;

// The cities there is a skyline of (see courtArt/skylines.data.ts).
export const SKYLINE_CITIES = [
	"Atlanta",
	"Austin",
	"Beijing",
	"Berlin",
	"Boston",
	"Brooklyn",
	"Buffalo",
	"Cairo",
	"Calgary",
	"Charlotte",
	"Chicago",
	"Cincinnati",
	"Cleveland",
	"Dallas",
	"Denver",
	"Detroit",
	"Edmonton",
	"Houston",
	"Indianapolis",
	"Istanbul",
	"Jacksonville",
	"Jakarta",
	"Johannesburg",
	"Kansas City",
	"Kentucky",
	"Las Vegas",
	"London",
	"Los Angeles",
	"Manila",
	"Melbourne",
	"Memphis",
	"Miami",
	"Milwaukee",
	"Minneapolis",
	"Moscow",
	"Nashville",
	"New Orleans",
	"New York",
	"Oklahoma City",
	"Paris",
	"Philadelphia",
	"Pittsburgh",
	"Portland",
	"Riyadh",
	"San Antonio",
	"San Diego",
	"San Francisco",
	"Santiago",
	"Seattle",
	"Seoul",
	"Singapore",
	"St. Louis",
	"Sydney",
	"Taipei",
	"Tampa",
	"Tel Aviv",
	"Tokyo",
	"Toronto",
	"Vancouver",
	"Warsaw",
	"Washington",
];

export type CourtArt = {
	motif: CourtMotif;
	// (The whole court, left out.)
	area?: CourtArtArea;
	color: string;
	// 0 to 1; all of it, left out.
	opacity?: number;
	// Times its own size.
	size?: number;
	// A skyline's city, by name.
	city?: string;
};
export const COURT_ART_MOST = 8;

// What is wrong with a court's art, if anything.
export const courtArtProblem = (value: unknown): string | undefined => {
	if (!Array.isArray(value) || value.length > COURT_ART_MOST) {
		return `"art" should be a list of up to ${COURT_ART_MOST}.`;
	}
	for (const a of value) {
		if (typeof a !== "object" || a === null || Array.isArray(a)) {
			return `Each of "art" should be an object.`;
		}
		for (const [k, v] of Object.entries(a)) {
			if (k === "motif") {
				if (typeof v !== "string" || !Object.hasOwn(COURT_MOTIFS, v)) {
					return `"art.motif" should be one of ${Object.keys(COURT_MOTIFS).join(", ")}.`;
				}
			} else if (k === "area") {
				if (typeof v !== "string" || !Object.hasOwn(COURT_ART_AREAS, v)) {
					return `"art.area" should be one of ${Object.keys(COURT_ART_AREAS).join(", ")}.`;
				}
			} else if (k === "opacity" || k === "size") {
				if (typeof v !== "number" || !Number.isFinite(v)) {
					return `"art.${k}" should be a number.`;
				}
			} else if (k === "color" || k === "city") {
				if (typeof v !== "string") {
					return `"art.${k}" should be text.`;
				}
			} else {
				return `Unknown field "${k}" in "art".`;
			}
		}
		if (!("motif" in a) || !("color" in a)) {
			return `Each of "art" needs "motif" and "color".`;
		}
	}
	return undefined;
};

// A floor's lettering: the page's own three (see LiveCourt), and those drawn
// as outlines (see courtArt/letters.ts).
export const COURT_LETTERING = {
	block: "Block",
	serif: "Serif",
	italic: "Italic",
	wide: "Wide",
	tall: "Tall",
	slab: "Slab",
	ultra: "Heavy slab",
	round: "Round",
	square: "Square",
	tech: "Tech",
	sign: "Sign",
	racing: "Racing",
	comic: "Comic",
	stencil: "Stencil",
	roman: "Roman",
	didone: "Fat face",
	deco: "Deco",
	neon: "Neon",
	western: "Western",
	script: "Script",
	blackletter: "Blackletter",
	creepy: "Creepy",
} as const;
export type CourtLettering = keyof typeof COURT_LETTERING;
export const DRAWN_LETTERING = (
	Object.keys(COURT_LETTERING) as CourtLettering[]
).filter((k) => k !== "block" && k !== "serif" && k !== "italic") as Exclude<
	CourtLettering,
	"block" | "serif" | "italic"
>[];
