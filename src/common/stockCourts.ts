import type { CourtArt, CourtArtArea, CourtMotif } from "./courtArt.ts";
import type { CourtStyle } from "./types.ts";

// THE GAME'S OWN TEAMS' HOME FLOORS: one for every team the game comes with,
// laid out the way an NBA floor is - the wood, the lane painted in the
// team's colors, the colored border round the floor with the team written
// on the baselines, the logo at center court, the second logo out on the
// wings - each its own, from its own logos and colors.
//
// A team plays on its stock floor till it has a court of its own: the
// court editor opens on it, and a team that changes it keeps its change.
// The floor is worked out from the team as it is - its colors, its name,
// its logos - so a team recolored or renamed has its floor follow.
//
// Every spot a stock floor puts something is clear of everything else on
// it, the lines included (see stockCourts.test), and of where a league's
// own pictures go (inside each three-point line toward the corners).

// Wood stains.
const WOODS = {
	blonde: "#dfc495",
	maple: "#d4ad74",
	natural: "#c9a165",
	honey: "#c18f52",
	amber: "#b37a43",
	pecan: "#9a6a43",
	walnut: "#7a5236",
	espresso: "#4e3426",
	ash: "#b8aa93",
	smoke: "#8f8577",
} as const;
type Wood = keyof typeof WOODS;

// A color on the floor: one of the team's (by its place in the team's
// colors), the darkest of them taken darker still, or a color outright.
type Ink = 0 | 1 | 2 | "dark" | "white" | "black" | `#${string}` | Wood;

// And for the art: the floor's wood a good deal darker or lighter, the
// lane's paint a shade darker or lighter.
type ArtInk = Ink | "stain" | "bleach" | "deep" | "pale";

type Design = {
	wood: Wood;
	// Inside the three-point lines, another stain.
	inside?: Wood;
	pattern?: CourtStyle["floorPattern"];
	paint?: Ink;
	trim?: Ink;
	apron: Ink;
	text: Ink;
	lines?: Ink;
	circle?: Ink;
	// The center logo, as a share of its 30 ft box.
	logo: number;
	// The second logo out on each wing, near the far sideline: its size, as a
	// share of its 13 ft box.
	wings?: number;
	// What the city and the name are written in, either side of each basket.
	lettering: NonNullable<CourtStyle["lettering"]>;
	// What is stained into the wood and painted on the lane and the apron, the
	// first at the bottom: what, in what, how strong, where (the whole court,
	// left out), how big.
	art: [CourtMotif, ArtInk, number, CourtArtArea?, number?][];
};

// Where the wing logos sit: out past the three-point line, toward the far
// sideline, a stride short of center court (feet from where the secondary
// slot is laid out - see LiveCourt).
export const WING = { dx: 6.1, dy: -17 } as const;

const DESIGNS: Record<string, Design> = {
	ABQ: {
		wood: "maple",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.62,
		wings: 0.55,
		lettering: "slab",
		art: [
			["steps", "stain", 0.55, "court", 1.1],
			["textile", "deep", 0.9, "lane"],
		],
	},
	AMS: {
		wood: "honey",
		pattern: "chevron",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 2,
		logo: 0.62,
		wings: 0.55,
		lettering: "deco",
		art: [
			["tulips", "stain", 0.5, "outside"],
			["tulips", "deep", 0.8, "lane", 0.7],
		],
	},
	ANC: {
		wood: "blonde",
		paint: 0,
		apron: "#0f2f45",
		text: 0,
		lines: "#0f2f45",
		circle: 0,
		logo: 0.36,
		wings: 0.55,
		lettering: "tall",
		art: [
			["mountains", "#0f2f45", 0.32],
			["snow", "white", 0.5, "lane", 0.5],
		],
	},
	ATH: {
		wood: "pecan",
		inside: "natural",
		trim: 1,
		apron: "dark",
		text: 1,
		circle: 2,
		logo: 0.36,
		wings: 0.55,
		lettering: "roman",
		art: [
			["laurel", 1, 0.75, "court", 0.86],
			["meander", 1, 1, "apron"],
		],
	},
	ATL: {
		wood: "honey",
		pattern: "chevron",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		logo: 0.7,
		lettering: "deco",
		art: [
			["deco", "stain", 0.5, "outside"],
			["deco", "deep", 0.9, "lane"],
		],
	},
	AUS: {
		wood: "amber",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 2,
		circle: 2,
		logo: 0.36,
		wings: 0.55,
		lettering: "slab",
		art: [
			["skyline", 0, 0.34],
			["scales", "deep", 0.9, "lane"],
		],
	},
	BAL: {
		wood: "pecan",
		inside: "maple",
		paint: 2,
		trim: 0,
		apron: 2,
		text: 0,
		logo: 0.66,
		wings: 0.6,
		lettering: "script",
		art: [
			["waves", 2, 0.32],
			["argyle", "deep", 0.9, "lane", 0.5],
		],
	},
	BEI: {
		wood: "honey",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 2,
		logo: 0.72,
		wings: 0.55,
		lettering: "tech",
		art: [
			["orbits", 0, 0.4],
			["sparkles", 2, 0.9, "lane"],
		],
	},
	BEL: {
		wood: "natural",
		paint: 1,
		trim: 2,
		apron: 1,
		text: "white",
		logo: 0.74,
		wings: 0.55,
		lettering: "racing",
		art: [
			["streaks", 1, 0.4],
			["chevrons", "deep", 0.9, "lane", 0.7],
		],
	},
	BER: {
		wood: "natural",
		paint: 0,
		trim: 2,
		apron: 1,
		text: 2,
		logo: 0.64,
		wings: 0.55,
		lettering: "wide",
		art: [
			["skyline", 1, 0.38],
			["claws", "stain", 0.5],
			["slants", "deep", 0.8, "lane", 0.6],
		],
	},
	BKN: {
		wood: "smoke",
		pattern: "chevron",
		paint: 0,
		apron: 0,
		text: 1,
		circle: 2,
		logo: 0.36,
		wings: 0.55,
		lettering: "round",
		art: [
			["skyline", 0, 0.4],
			["sprinkles", 2, 1, "lane", 0.8],
		],
	},
	BOG: {
		wood: "natural",
		paint: 0,
		trim: 1,
		apron: "dark",
		text: 1,
		logo: 0.6,
		wings: 0.6,
		lettering: "ultra",
		art: [
			["palms", "stain", 0.55],
			["topo", "deep", 0.9, "lane", 0.5],
		],
	},
	BOI: {
		wood: "ash",
		paint: 0,
		trim: 2,
		apron: 1,
		text: 2,
		logo: 0.62,
		wings: 0.6,
		lettering: "wide",
		art: [
			["mountains", 1, 0.24],
			["wings", 0, 0.3],
			["argyle", "deep", 0.8, "lane", 0.5],
		],
	},
	BOS: {
		wood: "natural",
		paint: 2,
		trim: 1,
		apron: 2,
		text: 0,
		logo: 0.68,
		wings: 0.6,
		lettering: "stencil",
		art: [
			["skyline", 2, 0.34],
			["splatter", 1, 0.62],
			["bars", "deep", 0.8, "lane", 0.6],
		],
	},
	BRU: {
		wood: "natural",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.62,
		wings: 0.55,
		lettering: "blackletter",
		art: [
			["claws", 2, 0.5],
			["scales", "pale", 0.7, "lane"],
		],
	},
	BUE: {
		wood: "maple",
		paint: 0,
		trim: 2,
		apron: "dark",
		text: "white",
		logo: 0.66,
		wings: 0.55,
		lettering: "round",
		art: [
			["sunset", 2, 0.6],
			["bars", "white", 0.45, "lane", 0.55],
		],
	},
	BUF: {
		wood: "natural",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.66,
		wings: 0.55,
		lettering: "comic",
		art: [
			["flames", 1, 0.55, "arc"],
			["wings", "stain", 0.5],
			["flames", "deep", 0.9, "lane", 0.6],
		],
	},
	CAI: {
		wood: "amber",
		inside: "honey",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.62,
		wings: 0.55,
		lettering: "roman",
		art: [
			["pyramids", 1, 0.5],
			["girih", 1, 0.5, "lane", 0.6],
		],
	},
	CGY: {
		wood: "amber",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 2,
		logo: 0.66,
		wings: 0.55,
		lettering: "western",
		art: [
			["mountains", "stain", 0.6],
			["tartan", "deep", 0.8, "lane", 0.5],
			["rope", 2, 1, "apron"],
		],
	},
	CHA: {
		wood: "maple",
		paint: 1,
		trim: 0,
		apron: 1,
		text: "white",
		logo: 0.64,
		wings: 0.55,
		lettering: "didone",
		art: [
			["skyline", 1, 0.3],
			["azulejo", "deep", 0.9, "lane", 0.6],
			["diamonds", 0, 1, "apron"],
		],
	},
	CHI: {
		wood: "walnut",
		inside: "pecan",
		paint: 0,
		trim: 2,
		apron: 1,
		text: 2,
		logo: 0.6,
		wings: 0.55,
		lettering: "deco",
		art: [
			["skyline", 1, 0.5],
			["pinstripes", 2, 0.5, "lane"],
		],
	},
	CHW: {
		wood: "maple",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		circle: 1,
		logo: 0.36,
		wings: 0.6,
		lettering: "square",
		art: [
			["cyclone", "stain", 0.5],
			["ripples", 1, 0.3, "lane", 0.6],
		],
	},
	CIN: {
		wood: "walnut",
		paint: 1,
		apron: 0,
		text: 1,
		logo: 0.7,
		wings: 0.58,
		lettering: "stencil",
		art: [
			["skyline", 0, 0.4],
			["cracks", 1, 0.75],
			["slants", "deep", 0.9, "lane", 0.6],
		],
	},
	CLB: {
		wood: "natural",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		logo: 0.62,
		wings: 0.55,
		lettering: "wide",
		art: [
			["wings", 0, 0.4],
			["facets", "deep", 0.9, "lane", 0.6],
		],
	},
	CLE: {
		wood: "espresso",
		inside: "walnut",
		paint: 2,
		trim: 1,
		apron: 0,
		text: 1,
		lines: 1,
		logo: 0.62,
		lettering: "creepy",
		art: [
			["skyline", "black", 0.55],
			["sparkles", 1, 0.6],
			["web", 1, 0.3, "lane", 0.5],
		],
	},
	CPH: {
		wood: "blonde",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		lines: 0,
		logo: 0.66,
		wings: 0.55,
		lettering: "racing",
		art: [
			["wheels", 0, 0.3],
			["streaks", "deep", 0.9, "lane", 0.6],
		],
	},
	DAL: {
		wood: "natural",
		paint: 1,
		trim: 0,
		apron: 0,
		text: 1,
		logo: 0.7,
		wings: 0.55,
		lettering: "square",
		art: [
			["scope", "stain", 0.6],
			["stars", "deep", 0.9, "lane", 0.7],
		],
	},
	DEL: {
		wood: "honey",
		pattern: "chevron",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		logo: 0.64,
		wings: 0.55,
		lettering: "didone",
		art: [
			["mandala", "stain", 0.5, "court", 1.1],
			["azulejo", "deep", 0.9, "lane", 0.6],
		],
	},
	DEN: {
		wood: "natural",
		inside: "maple",
		paint: 0,
		apron: 1,
		text: 2,
		circle: 1,
		logo: 0.36,
		wings: 0.55,
		lettering: "wide",
		art: [
			["mountains", 1, 0.42],
			["topo", "pale", 0.8, "lane", 0.5],
		],
	},
	DET: {
		wood: "ash",
		pattern: "diagonal",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 2,
		logo: 0.78,
		wings: 0.55,
		lettering: "racing",
		art: [
			["streaks", 2, 0.6],
			["checkers", "deep", 0.9, "lane", 0.7],
		],
	},
	EDM: {
		wood: "ash",
		paint: 1,
		trim: 0,
		apron: 1,
		text: "white",
		circle: 1,
		logo: 0.36,
		wings: 0.55,
		lettering: "comic",
		art: [
			["waves", 1, 0.3],
			["ripples", "pale", 0.6, "lane", 0.6],
		],
	},
	HAW: {
		wood: "blonde",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		lines: 0,
		logo: 0.64,
		wings: 0.55,
		lettering: "round",
		art: [
			["waves", 0, 0.3],
			["palms", 0, 0.34],
			["hex", "deep", 0.9, "lane", 0.8],
		],
	},
	HOU: {
		wood: "maple",
		paint: 0,
		trim: "white",
		apron: "dark",
		text: "white",
		logo: 0.62,
		lettering: "tech",
		art: [
			["glow", 0, 0.25, "court", 1.2],
			["orbits", 0, 0.8],
			["sparkles", "white", 1, "lane"],
		],
	},
	IND: {
		wood: "honey",
		inside: "maple",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.62,
		wings: 0.55,
		lettering: "square",
		art: [
			["roads", "stain", 0.6],
			["bricks", "pale", 0.7, "lane", 0.8],
		],
	},
	IST: {
		wood: "amber",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		logo: 0.6,
		wings: 0.55,
		lettering: "didone",
		art: [
			["skyline", 0, 0.4],
			["girih", "deep", 0.9, "lane", 0.6],
		],
	},
	JAX: {
		wood: "natural",
		paint: 2,
		trim: 0,
		apron: 2,
		text: 0,
		logo: 0.64,
		wings: 0.6,
		lettering: "comic",
		art: [
			["scales", "stain", 0.5, "outside"],
			["scales", "deep", 0.9, "lane"],
		],
	},
	JKT: {
		wood: "pecan",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.66,
		wings: 0.58,
		lettering: "ultra",
		art: [
			["scales", "stain", 0.5],
			["textile", "deep", 0.9, "lane"],
		],
	},
	JNB: {
		wood: "amber",
		paint: 2,
		trim: 1,
		apron: 0,
		text: 1,
		circle: 1,
		logo: 0.36,
		wings: 0.55,
		lettering: "slab",
		art: [
			["textile", "stain", 0.55],
			["textile", "deep", 0.9, "lane"],
			["diamonds", 1, 1, "apron"],
		],
	},
	KAU: {
		wood: "natural",
		pattern: "parquet",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.62,
		wings: 0.55,
		lettering: "blackletter",
		art: [
			["laurel", 1, 0.85, "court", 0.86],
			["checkers", "deep", 0.9, "lane", 0.7],
		],
	},
	KC: {
		wood: "amber",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.62,
		wings: 0.55,
		lettering: "ultra",
		art: [
			["drips", 0, 0.7],
			["skyline", 0, 0.4],
			["flames", 1, 0.5, "lane", 0.6],
		],
	},
	KEN: {
		wood: "natural",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.62,
		wings: 0.55,
		lettering: "ultra",
		art: [
			["skyline", 1, 0.4],
			["bars", "deep", 0.9, "lane", 0.6],
		],
	},
	KYV: {
		wood: "maple",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.62,
		wings: 0.55,
		lettering: "square",
		art: [
			["facets", "stain", 0.3],
			["laurel", 1, 0.6, "court", 0.86],
			["diamonds", 0, 1, "apron"],
		],
	},
	LA: {
		wood: "natural",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		logo: 0.75,
		wings: 0.58,
		lettering: "script",
		art: [
			["sunset", 2, 0.4, "court", 1.1],
			["palms", 0, 0.4],
			["streaks", "deep", 0.9, "lane", 0.6],
		],
	},
	LAE: {
		wood: "maple",
		paint: 1,
		apron: "#1c1c1c",
		text: 1,
		logo: 0.62,
		lettering: "stencil",
		art: [
			["skyline", "black", 0.4],
			["cracks", 1, 0.85],
			["seismic", "deep", 0.9, "lane", 0.5],
		],
	},
	LAG: {
		wood: "natural",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 2,
		circle: 2,
		logo: 0.36,
		wings: 0.55,
		lettering: "wide",
		art: [
			["wings", 0, 0.36],
			["textile", "deep", 0.9, "lane"],
		],
	},
	LIM: {
		wood: "honey",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.62,
		wings: 0.55,
		lettering: "slab",
		art: [
			["mountains", "stain", 0.5],
			["textile", 1, 0.5, "lane"],
			["diamonds", 1, 1, "apron"],
		],
	},
	LIS: {
		wood: "natural",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		circle: 1,
		logo: 0.36,
		wings: 0.55,
		lettering: "didone",
		art: [
			["compass", 0, 0.4, "court", 1.15],
			["seigaiha", "pale", 0.8, "lane"],
		],
	},
	LON: {
		wood: "honey",
		pattern: "chevron",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		circle: 2,
		logo: 0.36,
		wings: 0.55,
		lettering: "didone",
		art: [
			["jack", "stain", 0.35],
			["skyline", 0, 0.45],
			["argyle", "pale", 0.7, "lane", 0.5],
		],
	},
	LV: {
		wood: "maple",
		paint: 2,
		trim: 1,
		apron: 2,
		text: 1,
		circle: 1,
		logo: 0.36,
		wings: 0.55,
		lettering: "sign",
		art: [
			["skyline", 2, 0.4],
			["chip", 0, 0.5, "court", 1.1],
			["argyle", "deep", 0.9, "lane", 0.5],
		],
	},
	MAD: {
		wood: "amber",
		paint: 1,
		trim: 2,
		apron: 1,
		text: 0,
		logo: 0.62,
		wings: 0.55,
		lettering: "roman",
		art: [
			["cyclone", 1, 0.28],
			["azulejo", "deep", 0.8, "lane", 0.6],
		],
	},
	MCM: {
		wood: "ash",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.64,
		wings: 0.55,
		lettering: "tall",
		art: [
			["mountains", "bleach", 0.75],
			["snow", 1, 0.24],
			["snow", "pale", 0.7, "lane", 0.5],
		],
	},
	MEM: {
		wood: "espresso",
		paint: 2,
		trim: 1,
		apron: 0,
		text: 2,
		logo: 0.8,
		lettering: "script",
		art: [
			["skyline", 2, 0.22],
			["staff", 1, 0.6],
			["staff", "deep", 0.7, "lane", 0.4],
		],
	},
	MIA: {
		wood: "blonde",
		paint: 1,
		trim: 0,
		apron: 0,
		text: "white",
		lines: 0,
		logo: 0.6,
		wings: 0.55,
		lettering: "deco",
		art: [
			["sunset", 2, 0.5, "court", 1.1],
			["palms", 1, 0.5],
			["deco", "pale", 0.7, "lane"],
		],
	},
	MIL: {
		wood: "natural",
		inside: "blonde",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.64,
		wings: 0.6,
		lettering: "ultra",
		art: [
			["holes", 1, 0.55, "outside"],
			["holes", "pale", 0.7, "lane", 0.5],
		],
	},
	MIN: {
		wood: "ash",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.7,
		wings: 0.55,
		lettering: "square",
		art: [
			["snow", 1, 0.3],
			["snow", "pale", 0.8, "lane", 0.5],
		],
	},
	MLB: {
		wood: "honey",
		paint: 2,
		trim: 0,
		apron: 1,
		text: 0,
		circle: 2,
		logo: 0.36,
		wings: 0.58,
		lettering: "comic",
		art: [
			["skyline", 1, 0.3],
			["claws", 0, 0.8],
			["claws", "deep", 0.9, "lane", 0.5],
		],
	},
	MNL: {
		wood: "natural",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.72,
		wings: 0.55,
		lettering: "wide",
		art: [
			["wings", 0, 0.38],
			["scales", "pale", 0.6, "lane"],
		],
	},
	MON: {
		wood: "natural",
		pattern: "parquet",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		logo: 0.7,
		lettering: "slab",
		art: [
			["treeRings", "stain", 0.55],
			["tartan", "deep", 0.9, "lane", 0.5],
		],
	},
	MOS: {
		wood: "natural",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.64,
		wings: 0.55,
		lettering: "tech",
		art: [
			["orbits", 1, 0.5],
			["skyline", 1, 0.3],
			["sparkles", "white", 1, "lane"],
		],
	},
	MXC: {
		wood: "amber",
		paint: 1,
		trim: 2,
		apron: 1,
		text: 2,
		logo: 0.72,
		wings: 0.55,
		lettering: "slab",
		art: [
			["steps", 0, 0.42, "court", 1.1],
			["textile", 2, 0.55, "lane"],
			["meander", 2, 1, "apron"],
		],
	},
	NJ: {
		wood: "natural",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.72,
		wings: 0.58,
		lettering: "comic",
		art: [
			["waves", 0, 0.34],
			["claws", 1, 0.55],
			["scales", "deep", 0.9, "lane"],
		],
	},
	NOL: {
		wood: "pecan",
		paint: 0,
		trim: 1,
		apron: 2,
		text: 1,
		logo: 0.72,
		wings: 0.55,
		lettering: "script",
		art: [
			["waves", 0, 0.42],
			["skyline", 2, 0.4],
			["scales", "deep", 0.9, "lane"],
		],
	},
	NSH: {
		wood: "honey",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		logo: 0.62,
		wings: 0.58,
		lettering: "script",
		art: [
			["skyline", 0, 0.3],
			["staff", 0, 0.5],
			["pinstripes", "pale", 0.8, "lane"],
		],
	},
	NYC: {
		wood: "natural",
		paint: 0,
		trim: 1,
		apron: 0,
		text: "white",
		logo: 0.64,
		wings: 0.55,
		lettering: "didone",
		art: [
			["skyline", 0, 0.45],
			["guilloche", "pale", 0.7, "lane", 0.5],
		],
	},
	OAK: {
		wood: "pecan",
		inside: "natural",
		paint: 0,
		apron: 2,
		text: "white",
		circle: 0,
		logo: 0.36,
		wings: 0.6,
		lettering: "round",
		art: [
			["treeRings", "stain", 0.55],
			["treeRings", "deep", 0.8, "lane", 0.5],
		],
	},
	OKC: {
		wood: "honey",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 2,
		logo: 0.62,
		wings: 0.55,
		lettering: "square",
		art: [
			["roads", "stain", 0.5],
			["skyline", 0, 0.4],
			["web", "pale", 0.6, "lane", 0.5],
		],
	},
	OMA: {
		wood: "amber",
		inside: "honey",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.68,
		wings: 0.58,
		lettering: "western",
		art: [
			["wheels", "stain", 0.6],
			["stars", 1, 0.5, "lane", 0.7],
			["rope", 1, 1, "apron"],
		],
	},
	ORL: {
		wood: "maple",
		paint: 0,
		trim: 2,
		apron: 2,
		text: "white",
		logo: 0.62,
		wings: 0.55,
		lettering: "round",
		art: [
			["rimRays", 0, 0.3, "inside"],
			["drips", "deep", 0.8, "lane", 0.6],
		],
	},
	OTT: {
		wood: "walnut",
		paint: 2,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.62,
		wings: 0.55,
		lettering: "creepy",
		art: [
			["web", "white", 0.4],
			["web", "deep", 0.9, "lane", 0.5],
		],
	},
	PAR: {
		wood: "honey",
		pattern: "parquet",
		paint: 0,
		trim: 1,
		apron: 0,
		text: "white",
		logo: 0.64,
		wings: 0.55,
		lettering: "didone",
		art: [
			["skyline", 0, 0.48],
			["deco", "pale", 0.6, "lane"],
		],
	},
	PHI: {
		wood: "natural",
		paint: 0,
		trim: 1,
		apron: 2,
		text: "white",
		logo: 0.62,
		wings: 0.6,
		lettering: "round",
		art: [
			["skyline", 2, 0.42],
			["sprinkles", 1, 1, "lane", 0.8],
		],
	},
	PHO: {
		wood: "amber",
		inside: "honey",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.72,
		wings: 0.6,
		lettering: "western",
		art: [
			["sunset", 0, 0.6, "court", 1.2],
			["mountains", 1, 0.4],
			["slants", "pale", 0.5, "lane", 0.6],
		],
	},
	PIT: {
		wood: "natural",
		paint: 1,
		trim: 0,
		apron: 0,
		text: 1,
		logo: 0.62,
		wings: 0.55,
		lettering: "tall",
		art: [
			["skyline", 0, 0.5],
			["waves", 1, 0.45, "court", 0.45],
			["hex", "pale", 0.7, "lane", 0.7],
		],
	},
	POR: {
		wood: "walnut",
		inside: "pecan",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 2,
		logo: 0.62,
		wings: 0.55,
		lettering: "didone",
		art: [
			["rose", 0, 0.5, "court", 1.1],
			["skyline", 1, 0.35],
			["pinstripes", "pale", 0.7, "lane"],
		],
	},
	PRO: {
		wood: "smoke",
		paint: 2,
		trim: 1,
		apron: 0,
		text: 1,
		circle: 1,
		logo: 0.36,
		wings: 0.55,
		lettering: "blackletter",
		art: [
			["tentacles", 2, 0.55],
			["scales", "deep", 0.8, "lane"],
		],
	},
	QUE: {
		wood: "honey",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		circle: 1,
		logo: 0.36,
		wings: 0.55,
		lettering: "didone",
		art: [
			["compass", 1, 0.45, "court", 1.1],
			["waves", 0, 0.3],
			["seigaiha", "pale", 0.6, "lane"],
		],
	},
	RAL: {
		wood: "natural",
		paint: 0,
		trim: 2,
		apron: 2,
		text: 0,
		logo: 0.66,
		wings: 0.55,
		lettering: "racing",
		art: [
			["mountains", 2, 0.32],
			["claws", 0, 0.6],
			["claws", "deep", 0.8, "lane", 0.5],
		],
	},
	RIO: {
		wood: "maple",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.64,
		wings: 0.55,
		lettering: "script",
		art: [
			["waves", 1, 0.4],
			["palms", 1, 0.4],
			["waves", "deep", 0.9, "lane", 0.5],
		],
	},
	ROM: {
		wood: "amber",
		pattern: "diagonal",
		paint: 0,
		trim: 1,
		apron: 2,
		text: 1,
		logo: 0.62,
		wings: 0.55,
		lettering: "roman",
		art: [
			["laurel", 1, 0.8, "court", 0.86],
			["checkers", "deep", 0.8, "lane", 0.5],
			["meander", 1, 1, "apron"],
		],
	},
	RYD: {
		wood: "maple",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.62,
		lettering: "didone",
		art: [
			["skyline", 0, 0.45],
			["girih", "deep", 0.9, "lane", 0.6],
		],
	},
	SA: {
		wood: "honey",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		circle: 1,
		logo: 0.36,
		wings: 0.55,
		lettering: "script",
		art: [
			["skyline", 0, 0.4],
			["sprinkles", 2, 0.5, "outside"],
			["sprinkles", 1, 0.8, "lane", 0.8],
		],
	},
	SAC: {
		wood: "pecan",
		inside: "honey",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.62,
		wings: 0.55,
		lettering: "deco",
		art: [
			["facets", 1, 0.4],
			["facets", "deep", 0.9, "lane", 0.6],
		],
	},
	SD: {
		wood: "blonde",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		lines: 0,
		logo: 0.6,
		lettering: "round",
		art: [
			["bamboo", "stain", 0.6],
			["bamboo", "pale", 0.6, "lane", 0.5],
		],
	},
	SEA: {
		wood: "ash",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		circle: 1,
		logo: 0.36,
		wings: 0.55,
		lettering: "didone",
		art: [
			["skyline", 1, 0.32],
			["staff", 1, 0.5],
			["ripples", "pale", 0.6, "lane", 0.6],
		],
	},
	SEL: {
		wood: "maple",
		paint: 0,
		trim: 1,
		apron: 2,
		text: 1,
		logo: 0.62,
		wings: 0.55,
		lettering: "round",
		art: [
			["beams", 0, 0.3],
			["skyline", 2, 0.36],
			["stars", 1, 0.8, "lane", 0.7],
		],
	},
	SF: {
		wood: "maple",
		pattern: "chevron",
		paint: 0,
		trim: 1,
		apron: 0,
		text: "white",
		logo: 0.66,
		wings: 0.55,
		lettering: "round",
		art: [
			["arches", 2, 0.4],
			["skyline", 0, 0.6],
			["sparkles", 1, 1, "lane"],
		],
	},
	SGO: {
		wood: "natural",
		paint: 0,
		trim: 2,
		apron: 1,
		text: 2,
		circle: 0,
		logo: 0.36,
		wings: 0.6,
		lettering: "wide",
		art: [
			["mountains", 1, 0.3],
			["wings", 0, 0.4],
			["textile", "pale", 0.6, "lane"],
		],
	},
	SIN: {
		wood: "maple",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		logo: 0.66,
		wings: 0.55,
		lettering: "wide",
		art: [
			["skyline", 0, 0.42],
			["seigaiha", "pale", 0.7, "lane"],
		],
	},
	SJ: {
		wood: "natural",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 2,
		logo: 0.64,
		wings: 0.55,
		lettering: "didone",
		art: [
			["guilloche", 0, 0.3],
			["guilloche", "pale", 0.7, "lane", 0.5],
		],
	},
	STL: {
		wood: "ash",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.72,
		wings: 0.6,
		lettering: "sign",
		art: [
			["skyline", 1, 0.4],
			["arches", 0, 0.5],
			["pinstripes", 0, 0.5, "lane"],
		],
	},
	STO: {
		wood: "ash",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.68,
		wings: 0.6,
		lettering: "blackletter",
		art: [
			["splatter", 1, 0.7],
			["splatter", "deep", 0.9, "lane", 0.5],
		],
	},
	SYD: {
		wood: "honey",
		paint: 1,
		trim: 0,
		apron: 1,
		text: 0,
		logo: 0.62,
		wings: 0.55,
		lettering: "western",
		art: [
			["sunset", 2, 0.45],
			["skyline", 1, 0.5],
			["bars", "pale", 0.8, "lane", 0.55],
		],
	},
	THR: {
		wood: "honey",
		paint: 1,
		trim: 2,
		apron: 1,
		text: 0,
		circle: 2,
		logo: 0.36,
		wings: 0.55,
		lettering: "didone",
		art: [
			["rays", 2, 0.2],
			["girih", "pale", 0.7, "lane", 0.6],
		],
	},
	TLV: {
		wood: "maple",
		paint: 1,
		trim: 2,
		apron: 1,
		text: 0,
		logo: 0.64,
		wings: 0.55,
		lettering: "square",
		art: [
			["skyline", 1, 0.34],
			["waves", 2, 0.4, "court", 0.5],
			["argyle", "pale", 0.7, "lane", 0.5],
		],
	},
	TOK: {
		wood: "blonde",
		paint: 1,
		trim: 2,
		apron: 2,
		text: 1,
		lines: 2,
		logo: 0.66,
		wings: 0.58,
		lettering: "square",
		art: [
			["seigaiha", "stain", 0.5, "outside"],
			["claws", 1, 0.75],
			["seigaiha", "deep", 0.9, "lane"],
		],
	},
	TOR: {
		wood: "natural",
		paint: 0,
		trim: 2,
		apron: 2,
		text: 1,
		logo: 0.64,
		wings: 0.55,
		lettering: "wide",
		art: [
			["skyline", 2, 0.42],
			["bars", "deep", 0.9, "lane", 0.6],
		],
	},
	TPA: {
		wood: "natural",
		paint: 1,
		trim: 2,
		apron: 0,
		text: 1,
		logo: 0.7,
		wings: 0.55,
		lettering: "comic",
		art: [
			["hex", "stain", 0.6, "outside", 1.6],
			["palms", 0, 0.3],
			["hexFade", "deep", 0.9, "lane", 0.5],
		],
	},
	TPE: {
		wood: "natural",
		paint: 0,
		trim: 2,
		apron: 0,
		text: 1,
		circle: 2,
		logo: 0.36,
		wings: 0.55,
		lettering: "square",
		art: [
			["skyline", 0, 0.45],
			["bamboo", "pale", 0.7, "lane", 0.5],
		],
	},
	UTA: {
		wood: "maple",
		paint: 1,
		trim: 2,
		apron: 1,
		text: 2,
		logo: 0.62,
		wings: 0.52,
		lettering: "roman",
		art: [
			["mountains", 1, 0.34],
			["hex", "pale", 0.7, "lane", 0.8],
		],
	},
	VAN: {
		wood: "pecan",
		inside: "natural",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.72,
		lettering: "wide",
		art: [
			["mountains", 0, 0.2],
			["waves", 1, 0.42, "court", 0.7],
			["ripples", "pale", 0.6, "lane", 0.6],
		],
	},
	VB: {
		wood: "honey",
		paint: 2,
		trim: 0,
		apron: 2,
		text: 0,
		logo: 0.6,
		wings: 0.5,
		lettering: "didone",
		art: [
			["beams", "bleach", 0.35],
			["waves", 0, 0.5],
			["rope", 0, 1, "apron"],
		],
	},
	WAS: {
		wood: "natural",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		circle: 0,
		logo: 0.36,
		wings: 0.55,
		lettering: "roman",
		art: [
			["skyline", 0, 0.45],
			["stars", 1, 0.8, "lane", 0.7],
			["stars", 1, 0.9, "circle", 0.5],
		],
	},
	WAW: {
		wood: "honey",
		pattern: "parquet",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.66,
		wings: 0.55,
		lettering: "blackletter",
		art: [
			["wings", 0, 0.42],
			["checkers", "pale", 0.5, "lane", 0.7],
		],
	},
	WPG: {
		wood: "ash",
		paint: 0,
		trim: 1,
		apron: 0,
		text: 1,
		logo: 0.62,
		wings: 0.55,
		lettering: "stencil",
		art: [
			["chevrons", 2, 0.22, "outside"],
			["stars", "pale", 0.8, "lane", 0.7],
		],
	},
};

export const STOCK_COURT_TEAMS = Object.keys(DESIGNS);

// (Colors, worked with as 0-1 red, green, blue.)
const rgb = (hex: string): [number, number, number] => {
	const h = hex.replace("#", "");
	const full =
		h.length === 3
			? h
					.split("")
					.map((c) => c + c)
					.join("")
			: h.padEnd(6, "0").slice(0, 6);
	const n = Number.parseInt(full, 16);
	return Number.isFinite(n)
		? [((n >> 16) & 255) / 255, ((n >> 8) & 255) / 255, (n & 255) / 255]
		: [0, 0, 0];
};
const hex = ([r, g, b]: [number, number, number]) =>
	`#${[r, g, b]
		.map((c) =>
			Math.round(Math.max(0, Math.min(1, c)) * 255)
				.toString(16)
				.padStart(2, "0"),
		)
		.join("")}`;
const luminance = (color: string) => {
	const [r, g, b] = rgb(color).map((c) =>
		c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4,
	) as [number, number, number];
	return 0.2126 * r + 0.7152 * g + 0.0722 * b;
};
export const contrast = (a: string, b: string) => {
	const la = luminance(a);
	const lb = luminance(b);
	return (Math.max(la, lb) + 0.05) / (Math.min(la, lb) + 0.05);
};
// How far apart two colors look, 0 (the same) to 1 (black and white) - the
// "redmean" weighting, close enough to the eye for telling paint from wood.
export const apart = (a: string, b: string) => {
	const [r1, g1, b1] = rgb(a);
	const [r2, g2, b2] = rgb(b);
	const rm = (r1 + r2) / 2;
	return (
		Math.sqrt(
			(2 + rm) * (r1 - r2) ** 2 +
				4 * (g1 - g2) ** 2 +
				(3 - rm) * (b1 - b2) ** 2,
		) / 3
	);
};
// The first of these that stands apart from a color - for paint laid on
// the wood, a trim round the paint.
const distinct = (on: string, wanted: string, others: string[], least = 0.12) =>
	[wanted, ...others].find((c) => apart(c, on) >= least) ?? wanted;
const darken = (color: string, by: number) =>
	hex(rgb(color).map((c) => c * (1 - by)) as [number, number, number]);

const lighten = (color: string, by: number) =>
	hex(rgb(color).map((c) => c + (1 - c) * by) as [number, number, number]);

// The best of these to read against a color: the first that stands out
// from it well enough, else whichever stands out most.
const readable = (on: string, wanted: string, others: string[], least = 3) => {
	if (contrast(wanted, on) >= least) {
		return wanted;
	}
	let best = wanted;
	for (const c of others) {
		if (contrast(c, on) >= least) {
			return c;
		}
		if (contrast(c, on) > contrast(best, on)) {
			best = c;
		}
	}
	return best;
};

const LINES = "#f8f5f0";

export type StockTeam = {
	region?: string;
	name?: string;
	colors?: [string, string, string];
	imgURL?: string;
	imgURLSmall?: string;
};

// The game's own team a team is, by the logo it has on: one of the game's
// own logos, or none.
export const stockCourtKey = (t: StockTeam): string | undefined => {
	const m = /^\/img\/logos-primary\/([A-Z]+)\.svg$/.exec(t.imgURL ?? "");
	return m && Object.hasOwn(DESIGNS, m[1]!) ? m[1] : undefined;
};

// A team's stock floor, if it is one of the game's own teams.
export const stockCourt = (t: StockTeam): CourtStyle | undefined => {
	const key = stockCourtKey(t);
	if (key === undefined) {
		return undefined;
	}
	const d = DESIGNS[key]!;
	const colors = t.colors ?? ["#333333", "#ffffff", "#999999"];
	const darkest = [...colors].sort((a, b) => luminance(a) - luminance(b))[0]!;
	const ink = (i: Ink): string =>
		typeof i === "number"
			? (colors[i] ?? darkest)
			: i === "dark"
				? luminance(darkest) > 0.05
					? darken(darkest, 0.55)
					: darkest
				: i === "white"
					? "#ffffff"
					: i === "black"
						? "#141414"
						: i in WOODS
							? WOODS[i as Wood]
							: i;
	const floor = WOODS[d.wood];
	const inside = d.inside ? WOODS[d.inside] : undefined;
	const apron = ink(d.apron);
	const court: CourtStyle = {
		floor,
		...(inside ? { insideFloor: inside } : {}),
		...(d.pattern && d.pattern !== "hardwood"
			? { floorPattern: d.pattern }
			: {}),
		apron,
		apronText: readable(apron, ink(d.text), [...colors, "#ffffff", "#141414"]),
		// (Lines that stand out from the wood - white, the default, unless the
		// floor is too light for it.)
		lines: readable(
			floor,
			d.lines !== undefined ? ink(d.lines) : LINES,
			[LINES, darkest, "#141414"],
			1.5,
		),
	};
	if (d.paint !== undefined) {
		// (Paint that stands out from the wood it is laid on.)
		court.paint = distinct(inside ?? floor, ink(d.paint), [darkest, ...colors]);
	}
	if (d.trim !== undefined) {
		court.paintTrim = distinct(court.paint ?? inside ?? floor, ink(d.trim), [
			...colors,
			"#ffffff",
			"#141414",
		]);
	}
	if (d.circle !== undefined) {
		court.centerCircle = distinct(floor, ink(d.circle), [darkest, ...colors]);
	}
	const region = (t.region ?? "").toUpperCase();
	const name = (t.name ?? "").toUpperCase();
	if (region && name) {
		court.railText = region;
		court.railText2 = name;
	}
	court.railSize = "large";
	court.lettering = d.lettering;
	const lane = court.paint ?? inside ?? floor;
	const artInk = (i: ArtInk) =>
		i === "stain"
			? darken(floor, 0.42)
			: i === "bleach"
				? lighten(floor, 0.6)
				: i === "deep"
					? luminance(lane) < 0.02
						? lighten(lane, 0.16)
						: darken(lane, 0.24)
					: i === "pale"
						? lighten(lane, 0.2)
						: ink(i);
	court.art = d.art.map(([motif, color, opacity, area, size]): CourtArt => ({
		motif,
		color: artInk(color),
		opacity,
		...(area && area !== "court" ? { area } : {}),
		...(size === undefined ? {} : { size }),
		// (Its own city's, wherever it plays: none for one the game has no
		// skyline of.)
		...(motif === "skyline" ? { city: t.region ?? "" } : {}),
	}));
	court.adjust = { logo: { scale: d.logo } };
	if (d.wings !== undefined && t.imgURLSmall) {
		court.secondaryLogoURL = t.imgURLSmall;
		court.adjust.secondary = { scale: d.wings, ...WING, opacity: 0.95 };
	}
	return court;
};

// The court a team's floor is drawn from: its own, or its stock floor.
export const courtOf = (t: StockTeam & { court?: CourtStyle }) =>
	t.court ?? stockCourt(t);
