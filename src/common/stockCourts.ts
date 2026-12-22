import type { CourtArt, CourtArtArea, CourtMotif } from "./courtArt.ts";
import { COURT_LINES, type CourtLineName, DEFAULT_LINES } from "./courtInks.ts";
import type { CourtStyle } from "./types.ts";

// THE GAME'S OWN TEAMS' HOME FLOORS: one for every team the game comes with,
// laid out the way an NBA floor is - maple, boards and all, the key painted
// solid (or in two tones, or left bare), the border round the floor with the
// team written on the near half of each baseline, the logo at center court,
// the second logo in opposite corners - with a bit of its own on top, from
// its own logos and colors: its city's skyline or what it is named for
// stained into the wood, a pattern in the key.
//
// A team plays on its stock floor till it has a court of its own: the
// court editor opens on it, and a team that changes it keeps its change.
// The floor is worked out from the team as it is - its colors, its name,
// its logos - so a team recolored or renamed has its floor follow.
//
// Every spot a stock floor puts something is clear of everything else on
// it, the lines included (see stockCourts.test), and of where a league's
// own pictures go (inside each three-point line toward the corners).

// Wood stains (as NBA floors come out in pictures from above).
const WOODS = {
	pale: "#edd5a9",
	clean: "#e6c48c",
	maple: "#dcb67a",
	plank: "#cf9f5f",
	honey: "#c98f45",
	pecan: "#9c6636",
	silver: "#c2bdb3",
	ash: "#a89c8a",
	smoke: "#8b8075",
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
	// The lane: its paint (bare wood without), a second tone either side of
	// the old 12 ft lane, that lane's lines, the free throw circle filled in
	// (inside the lane, past the line).
	paint?: Ink;
	outer?: Ink;
	inner?: true;
	circleIn?: Ink;
	circleTop?: Ink;
	// The apron: painted, or left as wood (`apronWood`: the text on that),
	// with a stripe between it and the court.
	apron: Ink;
	apronWood?: Wood;
	border?: Ink;
	text: Ink;
	// The city along the near sideline.
	side?: true;
	// The lines, and any with a color of their own.
	lines?: Ink;
	own?: Partial<Record<CourtLineName, Ink>>;
	// The center logo, as a share of its 30 ft box.
	logo: number;
	// The second logo in a corner at each end (see CORNER): its size, as a
	// share of its 13 ft box.
	wings?: number;
	// What the baselines and the sideline are written in.
	lettering: NonNullable<CourtStyle["lettering"]>;
	// What is stained into the wood and painted on the lane and the apron, the
	// first at the bottom: what, in what, how strong, where (the whole court,
	// left out), how big.
	art?: [CourtMotif, ArtInk, number, CourtArtArea?, number?][];
};

// Where the second logo sits: inside the three-point line, in the far corner at one end and the near
// one at the other.
export const CORNER = { dx: -14.4, dy: -15 } as const;

const DESIGNS: Record<string, Design> = {
	ABQ: {
		wood: "maple",
		paint: 1,
		apron: 1,
		border: 0,
		text: 0,
		side: true,
		logo: 0.64,
		wings: 0.7,
		lettering: "slab",
		art: [
			["steps", "stain", 0.6, "outside"],
			["textile", 0, 0.55, "lane", 0.6],
		],
	},
	ANC: {
		wood: "pale",
		paint: 0,
		apron: "#0b3348",
		border: 1,
		text: 0,
		side: true,
		lines: "#0b3348",
		logo: 0.68,
		lettering: "tall",
		art: [
			["mountains", "stain", 0.6],
			["snow", "white", 0.5, "lane", 0.5],
		],
	},
	ATL: {
		wood: "maple",
		paint: 0,
		circleIn: 1,
		apron: 0,
		border: 1,
		text: "white",
		logo: 0.72,
		lettering: "deco",
		art: [
			["deco", "stain", 0.4, "outside"],
			["deco", 1, 0.45, "lane"],
		],
	},
	BAL: {
		wood: "maple",
		paint: 2,
		outer: 1,
		apron: 2,
		text: 0,
		side: true,
		logo: 0.7,
		wings: 0.72,
		lettering: "script",
		art: [
			["waves", "stain", 0.55],
			["argyle", "deep", 0.7, "lane", 0.6],
		],
	},
	BOS: {
		wood: "honey",
		inside: "pecan",
		pattern: "parquet",
		paint: 2,
		circleIn: 1,
		apron: 2,
		border: 1,
		text: "white",
		side: true,
		logo: 0.68,
		wings: 0.7,
		lettering: "stencil",
		art: [["stars", "white", 0.85, "lane", 0.6]],
	},
	BKN: {
		wood: "ash",
		pattern: "herringbone",
		paint: 0,
		apron: 0,
		text: 1,
		side: true,
		logo: 0.68,
		lettering: "round",
		art: [
			["skyline", "stain", 0.6],
			["sprinkles", 2, 0.9, "lane", 0.7],
		],
	},
	CHA: {
		wood: "pale",
		paint: 1,
		apron: 1,
		border: 0,
		text: "white",
		side: true,
		lines: 1,
		own: { arc: 0 },
		logo: 0.66,
		wings: 0.72,
		lettering: "didone",
		art: [
			["skyline", "stain", 0.5],
			["azulejo", "pale", 0.5, "lane", 0.6],
		],
	},
	CIN: {
		wood: "maple",
		paint: 1,
		apron: 0,
		border: 1,
		text: "white",
		logo: 0.72,
		wings: 0.72,
		lettering: "stencil",
		art: [
			["cracks", "stain", 0.6],
			["slants", "deep", 0.7, "lane", 0.5],
		],
	},
	CLE: {
		wood: "silver",
		paint: 2,
		apron: 0,
		text: 1,
		border: 2,
		lines: 0,
		logo: 0.66,
		lettering: "creepy",
		art: [
			["web", "stain", 0.5, "outside"],
			["sparkles", 1, 0.9, "lane", 0.7],
		],
	},
	DAL: {
		wood: "clean",
		circleIn: 1,
		apron: 0,
		text: 1,
		border: 1,
		side: true,
		lines: 0,
		own: { circle: 1 },
		logo: 0.72,
		wings: 0.72,
		lettering: "square",
		art: [
			["scope", "stain", 0.55],
			["skyline", "stain", 0.5],
		],
	},
	DEN: {
		wood: "clean",
		circleIn: 0,
		apron: 1,
		apronWood: "plank",
		border: 0,
		text: 1,
		lines: 1,
		own: { circle: 0, center: 0 },
		logo: 0.6,
		lettering: "wide",
		art: [["mountains", "stain", 0.65]],
	},
	DET: {
		wood: "pale",
		paint: 0,
		circleTop: 2,
		apron: 0,
		border: 2,
		text: "white",
		side: true,
		lines: 0,
		logo: 0.76,
		wings: 0.68,
		lettering: "racing",
		art: [
			["streaks", 2, 0.55, "outside"],
			["checkers", "deep", 0.7, "lane", 0.6],
		],
	},
	HOU: {
		wood: "pale",
		paint: 0,
		apron: 0,
		text: "white",
		side: true,
		lines: 0,
		logo: 0.64,
		lettering: "tech",
		art: [
			["orbits", "stain", 0.7],
			["sparkles", "white", 0.9, "lane"],
		],
	},
	IND: {
		wood: "maple",
		paint: 1,
		outer: 0,
		apron: 1,
		text: 0,
		side: true,
		logo: 0.66,
		wings: 0.7,
		lettering: "square",
		art: [
			["roads", "stain", 0.45],
			["bricks", "deep", 0.5, "lane", 0.6],
		],
	},
	KC: {
		wood: "plank",
		paint: 0,
		apron: 0,
		text: 1,
		border: 1,
		logo: 0.66,
		wings: 0.7,
		lettering: "ultra",
		art: [
			["flames", 1, 0.85, "lane", 0.7],
			["skyline", "stain", 0.55],
		],
	},
	LA: {
		wood: "clean",
		paint: 0,
		apron: 0,
		border: 2,
		text: "white",
		side: true,
		logo: 0.76,
		wings: 0.72,
		lettering: "script",
		art: [
			["palms", "stain", 0.5],
			["fadeEnds", 2, 0.9, "lane"],
		],
	},
	LAE: {
		wood: "silver",
		paint: "black",
		apron: "black",
		border: 1,
		text: 1,
		lines: "black",
		own: { circle: 1 },
		logo: 0.66,
		lettering: "stencil",
		art: [
			["cracks", "stain", 0.7],
			["seismic", 1, 0.8, "lane"],
		],
	},
	LV: {
		wood: "clean",
		paint: 0,
		apron: 2,
		border: 1,
		text: 1,
		side: true,
		lines: 2,
		logo: 0.68,
		lettering: "sign",
		art: [
			["chip", "stain", 0.5, "court", 1.3],
			["argyle", "deep", 0.6, "lane", 0.6],
		],
	},
	MEM: {
		wood: "plank",
		paint: 0,
		apron: 0,
		border: 2,
		text: 1,
		logo: 0.8,
		lettering: "script",
		art: [
			["staff", "stain", 0.75],
			["pinstripes", 2, 0.4, "lane"],
		],
	},
	MIA: {
		wood: "pale",
		paint: 1,
		outer: 0,
		inner: true,
		apron: "black",
		border: 0,
		text: 1,
		side: true,
		lines: 1,
		logo: 0.68,
		wings: 0.75,
		lettering: "deco",
		art: [
			["palms", "stain", 0.45],
			["deco", "pale", 0.5, "lane"],
		],
	},
	MIL: {
		wood: "maple",
		paint: 0,
		apron: 0,
		border: 1,
		text: 1,
		side: true,
		logo: 0.66,
		wings: 0.72,
		lettering: "ultra",
		art: [
			["holes", "stain", 0.5, "outside"],
			["holes", 1, 0.8, "lane", 0.4],
		],
	},
	MIN: {
		wood: "silver",
		paint: 1,
		apron: 1,
		border: 0,
		text: 0,
		side: true,
		lines: 1,
		own: { lane: "white", circle: 0 },
		logo: 0.72,
		wings: 0.7,
		lettering: "square",
		art: [
			["snow", "bleach", 0.9, "outside"],
			["snow", 0, 0.4, "lane", 0.5],
		],
	},
	MXC: {
		wood: "clean",
		paint: 1,
		outer: 0,
		apron: 1,
		border: 2,
		text: "white",
		side: true,
		lines: 1,
		logo: 0.72,
		wings: 0.68,
		lettering: "slab",
		art: [
			["steps", "stain", 0.55],
			["textile", 2, 0.6, "lane", 0.6],
		],
	},
	NOL: {
		wood: "pale",
		circleTop: 2,
		circleIn: 2,
		apron: 2,
		text: 1,
		side: true,
		lines: 2,
		logo: 0.72,
		wings: 0.7,
		lettering: "script",
		art: [["waves", "stain", 0.55]],
	},
	NYC: {
		wood: "maple",
		paint: 0,
		outer: 1,
		inner: true,
		apron: 0,
		text: "white",
		side: true,
		logo: 0.68,
		wings: 0.7,
		lettering: "didone",
		art: [
			["skyline", "stain", 0.65],
			["pinstripes", "white", 0.35, "lane"],
		],
	},
	OAK: {
		wood: "clean",
		inside: "plank",
		paint: 0,
		apron: 2,
		text: "white",
		border: 0,
		lines: 2,
		logo: 0.68,
		lettering: "round",
		art: [
			["treeRings", "stain", 0.55, "outside"],
			["treeRings", "pale", 0.5, "lane", 0.6],
		],
	},
	OKC: {
		wood: "pale",
		paint: 0,
		circleTop: 1,
		apron: 0,
		border: 1,
		text: 2,
		side: true,
		lines: 0,
		logo: 0.66,
		wings: 0.7,
		lettering: "square",
		art: [
			["roads", "stain", 0.45],
			["stars", 1, 0.7, "lane", 0.7],
		],
	},
	ORL: {
		wood: "pale",
		pattern: "parquet",
		paint: 0,
		apron: 2,
		border: 0,
		text: "white",
		lines: 2,
		logo: 0.68,
		wings: 0.7,
		lettering: "round",
		art: [["rimRays", 0, 0.3, "arc"]],
	},
	PHI: {
		wood: "maple",
		paint: 0,
		apron: 2,
		border: 1,
		text: "white",
		logo: 0.66,
		wings: 0.68,
		lettering: "round",
		art: [
			["skyline", "stain", 0.6],
			["sprinkles", 1, 0.9, "lane", 0.8],
		],
	},
	PHO: {
		wood: "clean",
		paint: 1,
		apron: 1,
		border: 0,
		text: 0,
		side: true,
		lines: 1,
		logo: 0.74,
		wings: 0.7,
		lettering: "western",
		art: [
			["mountains", "stain", 0.55],
			["fadeEnds", 0, 0.9, "lane"],
		],
	},
	PIT: {
		wood: "pale",
		paint: 0,
		circleTop: 1,
		inner: true,
		apron: 0,
		border: 1,
		text: 1,
		lines: 0,
		own: { lane: 1, key: 1 },
		logo: 0.66,
		lettering: "tall",
		art: [
			["waves", "stain", 0.6],
			["checkers", "deep", 0.5, "lane", 0.6],
		],
	},
	POR: {
		wood: "pale",
		paint: 0,
		circleIn: 1,
		apron: 1,
		border: 0,
		text: 2,
		side: true,
		lines: 1,
		logo: 0.66,
		wings: 0.68,
		lettering: "didone",
		art: [
			["rose", "stain", 0.5, "court", 1.2],
			["pinstripes", 1, 0.35, "lane"],
		],
	},
	SA: {
		wood: "honey",
		paint: 0,
		apron: 0,
		border: 1,
		text: 1,
		side: true,
		logo: 0.68,
		lettering: "script",
		art: [
			["sprinkles", "white", 0.55, "lane"],
			["ripples", "stain", 0.45],
		],
	},
	SAC: {
		wood: "clean",
		paint: 0,
		apron: 0,
		border: 1,
		text: 1,
		lines: 0,
		logo: 0.66,
		wings: 0.68,
		lettering: "deco",
		art: [
			["facets", "stain", 0.4, "outside"],
			["facets", "pale", 0.5, "lane"],
		],
	},
	SD: {
		wood: "silver",
		paint: 0,
		apron: 0,
		text: "white",
		side: true,
		lines: 0,
		own: { lane: "white" },
		logo: 0.62,
		lettering: "round",
		art: [
			["bamboo", "stain", 0.6],
			["bamboo", "pale", 0.6, "lane", 0.6],
		],
	},
	TPA: {
		wood: "pale",
		paint: 1,
		outer: 0,
		inner: true,
		apron: 0,
		border: 1,
		text: 2,
		lines: 0,
		logo: 0.72,
		wings: 0.72,
		lettering: "comic",
		art: [
			["hexFade", "stain", 0.55, "outside"],
			["hex", 0, 0.35, "lane", 0.8],
		],
	},
	UTA: {
		wood: "clean",
		paint: 1,
		apron: 1,
		border: 2,
		text: 2,
		side: true,
		lines: 1,
		logo: 0.66,
		wings: 0.6,
		lettering: "roman",
		art: [
			["mountains", "stain", 0.7],
			["hex", 2, 0.4, "lane", 0.7],
		],
	},
	VAN: {
		wood: "pale",
		paint: 1,
		circleTop: 0,
		apron: 0,
		border: 1,
		text: "white",
		side: true,
		lines: 0,
		logo: 0.74,
		lettering: "wide",
		art: [
			["waves", "stain", 0.55],
			["seigaiha", "pale", 0.4, "lane", 0.6],
		],
	},
	WAS: {
		wood: "maple",
		paint: 0,
		apron: 0,
		border: 1,
		text: 1,
		side: true,
		logo: 0.66,
		lettering: "roman",
		art: [
			["skyline", "stain", 0.6],
			["stars", 1, 0.8, "lane", 0.7],
		],
	},
	AUS: {
		wood: "clean",
		circleTop: 0,
		circleIn: 0,
		apron: 0,
		border: 2,
		text: 1,
		lines: 0,
		logo: 0.68,
		lettering: "slab",
		art: [
			["scales", "stain", 0.3, "inside", 0.8],
			["skyline", "stain", 0.5],
		],
	},
	BUF: {
		wood: "pale",
		paint: 0,
		apron: 0,
		border: 2,
		text: 1,
		lines: 0,
		logo: 0.68,
		wings: 0.66,
		lettering: "comic",
		art: [
			["flames", 1, 0.95, "lane", 0.7],
			["wings", "stain", 0.5],
		],
	},
	HAW: {
		wood: "plank",
		paint: 2,
		apron: 0,
		border: 1,
		text: 1,
		side: true,
		logo: 0.68,
		wings: 0.7,
		lettering: "round",
		art: [
			["palms", "stain", 0.5],
			["hex", 1, 0.4, "lane", 0.7],
		],
	},
	JAX: {
		wood: "pale",
		paint: 1,
		circleTop: 0,
		apron: 2,
		border: 1,
		text: 0,
		lines: 2,
		logo: 0.68,
		wings: 0.7,
		lettering: "comic",
		art: [
			["scales", "stain", 0.3, "outside"],
			["scales", "deep", 0.7, "lane", 0.6],
		],
	},
	OTT: {
		wood: "silver",
		paint: 0,
		apron: 0,
		border: 2,
		text: "white",
		side: true,
		lines: 2,
		logo: 0.66,
		wings: 0.62,
		lettering: "creepy",
		art: [
			["web", "stain", 0.6],
			["web", "white", 0.3, "lane", 0.7],
		],
	},
	QUE: {
		wood: "maple",
		paint: 0,
		apron: 2,
		border: 1,
		text: 1,
		side: true,
		logo: 0.68,
		lettering: "didone",
		art: [
			["compass", "stain", 0.5, "court", 1.3],
			["seigaiha", "pale", 0.6, "lane", 0.6],
		],
	},
	SF: {
		wood: "pale",
		paint: 0,
		apron: 0,
		border: 1,
		text: "white",
		side: true,
		lines: 0,
		logo: 0.68,
		wings: 0.68,
		lettering: "round",
		art: [
			["arches", "stain", 0.4],
			["fadeEnds", 2, 0.9, "lane"],
		],
	},
	TOR: {
		wood: "clean",
		paint: 2,
		outer: 0,
		apron: 0,
		text: "white",
		side: true,
		lines: 2,
		logo: 0.68,
		wings: 0.7,
		lettering: "wide",
		art: [
			["skyline", "stain", 0.6],
			["bars", 0, 0.8, "lane", 0.6],
		],
	},
	VB: {
		wood: "maple",
		paint: 0,
		apron: 2,
		border: 1,
		text: "white",
		logo: 0.64,
		wings: 0.62,
		lettering: "didone",
		art: [
			["waves", "stain", 0.6],
			["seigaiha", "pale", 0.5, "lane", 0.6],
		],
	},
	CGY: {
		wood: "plank",
		paint: 0,
		apron: 0,
		border: 2,
		text: "white",
		logo: 0.68,
		wings: 0.7,
		lettering: "western",
		art: [
			["mountains", "stain", 0.55],
			["tartan", 1, 0.5, "lane", 0.6],
		],
	},
	MON: {
		wood: "pale",
		inside: "plank",
		paint: 0,
		apron: 0,
		border: 2,
		text: 2,
		side: true,
		lines: 0,
		logo: 0.72,
		lettering: "slab",
		art: [
			["treeRings", "stain", 0.5, "outside"],
			["tartan", 2, 0.5, "lane", 0.6],
		],
	},
	SJ: {
		wood: "clean",
		paint: 0,
		apron: 0,
		border: 1,
		text: 2,
		side: true,
		lines: 0,
		logo: 0.68,
		wings: 0.68,
		lettering: "didone",
		art: [
			["guilloche", "stain", 0.5, "outside"],
			["pinstripes", 2, 0.35, "lane"],
		],
	},
	CHW: {
		wood: "silver",
		paint: 1,
		circleIn: 0,
		apron: 0,
		text: 1,
		side: true,
		lines: 0,
		logo: 0.68,
		lettering: "square",
		art: [
			["cyclone", "stain", 0.45],
			["ripples", 0, 0.3, "lane", 0.6],
		],
	},
	SEA: {
		wood: "clean",
		inside: "pecan",
		paint: 1,
		apron: 1,
		text: 0,
		side: true,
		own: { arc: 0 },
		logo: 0.62,
		wings: 0.72,
		lettering: "didone",
		art: [
			["staff", "stain", 0.6],
			["ripples", 0, 0.35, "lane", 0.6],
		],
	},
	STL: {
		wood: "pale",
		paint: 0,
		outer: 1,
		apron: 1,
		border: 2,
		text: 0,
		side: true,
		lines: 1,
		logo: 0.72,
		wings: 0.68,
		lettering: "sign",
		art: [
			["skyline", "stain", 0.65],
			["pinstripes", 2, 0.45, "lane"],
		],
	},
	BEI: {
		wood: "clean",
		paint: 2,
		outer: 0,
		apron: 0,
		text: "white",
		side: true,
		lines: 0,
		logo: 0.72,
		wings: 0.7,
		lettering: "tech",
		art: [
			["orbits", "stain", 0.6],
			["sparkles", "white", 0.9, "lane"],
		],
	},
	EDM: {
		wood: "pale",
		paint: 1,
		circleTop: 0,
		apron: 1,
		border: 0,
		text: 0,
		lines: 1,
		logo: 0.68,
		lettering: "comic",
		art: [
			["waves", "stain", 0.5],
			["ripples", 0, 0.5, "lane", 0.6],
		],
	},
	LON: {
		wood: "maple",
		pattern: "herringbone",
		paint: 0,
		circleIn: 2,
		apron: 0,
		border: 2,
		text: "white",
		side: true,
		logo: 0.68,
		lettering: "didone",
		art: [
			["jack", "stain", 0.4, "outside"],
			["argyle", "deep", 0.7, "lane", 0.6],
		],
	},
	MNL: {
		wood: "honey",
		paint: 0,
		apron: 0,
		border: 1,
		text: 1,
		logo: 0.72,
		wings: 0.7,
		lettering: "wide",
		art: [
			["wings", "stain", 0.5],
			["scales", 1, 0.35, "lane", 0.7],
		],
	},
	NJ: {
		wood: "clean",
		paint: 1,
		outer: 0,
		apron: "black",
		border: 1,
		text: 0,
		side: true,
		lines: "black",
		logo: 0.72,
		wings: 0.68,
		lettering: "comic",
		art: [
			["claws", "stain", 0.6],
			["scales", 0, 0.4, "lane", 0.7],
		],
	},
	PAR: {
		wood: "clean",
		pattern: "herringbone",
		paint: 0,
		apron: 0,
		border: 1,
		text: 2,
		lines: 0,
		logo: 0.68,
		wings: 0.68,
		lettering: "didone",
		art: [
			["skyline", "stain", 0.6],
			["deco", 2, 0.4, "lane"],
		],
	},
	RIO: {
		wood: "maple",
		paint: 1,
		circleTop: 0,
		apron: "dark",
		border: 0,
		text: 0,
		side: true,
		lines: "dark",
		logo: 0.68,
		wings: 0.7,
		lettering: "script",
		art: [
			["mountains", "stain", 0.5],
			["topo", 0, 0.5, "lane", 0.5],
		],
	},
	TOK: {
		wood: "pale",
		paint: 1,
		apron: 2,
		border: 1,
		text: "white",
		lines: 2,
		logo: 0.68,
		wings: 0.68,
		lettering: "square",
		art: [
			["seigaiha", "stain", 0.4, "outside"],
			["seigaiha", "deep", 0.6, "lane", 0.6],
		],
	},
	WPG: {
		wood: "silver",
		pattern: "herringbone",
		paint: 0,
		circleTop: 1,
		apron: 0,
		border: 2,
		text: 1,
		side: true,
		lines: 0,
		logo: 0.66,
		wings: 0.7,
		lettering: "stencil",
		art: [
			["chevrons", "stain", 0.35, "outside"],
			["stars", 1, 0.8, "lane", 0.7],
		],
	},
	BEL: {
		wood: "pale",
		paint: 1,
		outer: 2,
		apron: 1,
		text: "white",
		side: true,
		lines: 1,
		logo: 0.74,
		wings: 0.66,
		lettering: "racing",
		art: [
			["streaks", 2, 0.5, "outside"],
			["chevrons", "deep", 0.7, "lane", 0.6],
		],
	},
	BER: {
		wood: "clean",
		paint: 1,
		inner: true,
		apron: 1,
		border: 0,
		text: "white",
		lines: 1,
		own: { circle: 0, arc: 0 },
		logo: 0.68,
		wings: 0.7,
		lettering: "wide",
		art: [
			["claws", "stain", 0.55],
			["slants", 0, 0.5, "lane", 0.5],
		],
	},
	BUE: {
		wood: "maple",
		paint: 0,
		apron: "dark",
		border: 2,
		text: "white",
		side: true,
		logo: 0.68,
		wings: 0.66,
		lettering: "round",
		art: [
			["sunset", "stain", 0.35, "court", 1.3],
			["bars", "white", 0.6, "lane"],
		],
	},
	CAI: {
		wood: "plank",
		paint: 0,
		apron: 0,
		border: 1,
		text: 1,
		lines: 0,
		logo: 0.66,
		wings: 0.7,
		lettering: "roman",
		art: [
			["pyramids", "stain", 0.4],
			["girih", 1, 0.45, "lane", 0.6],
		],
	},
	JKT: {
		wood: "honey",
		paint: 2,
		apron: 0,
		text: 1,
		side: true,
		logo: 0.68,
		wings: 0.64,
		lettering: "ultra",
		art: [
			["scales", "stain", 0.3, "inside", 0.8],
			["scales", 1, 0.4, "lane", 0.6],
		],
	},
	KAU: {
		wood: "plank",
		pattern: "parquet",
		paint: 0,
		circleIn: 2,
		apron: 0,
		border: 1,
		text: 1,
		logo: 0.66,
		wings: 0.7,
		lettering: "blackletter",
		art: [
			["laurel", "stain", 0.6, "court", 1.2],
			["checkers", 1, 0.3, "lane", 0.7],
		],
	},
	KEN: {
		wood: "pale",
		paint: 1,
		apron: 1,
		text: "white",
		side: true,
		lines: 2,
		logo: 0.68,
		wings: 0.64,
		lettering: "ultra",
		art: [
			["skyline", "stain", 0.55],
			["bars", "white", 0.85, "lane"],
		],
	},
	MAD: {
		wood: "plank",
		inside: "honey",
		paint: 1,
		apron: "black",
		border: 1,
		text: "white",
		logo: 0.68,
		wings: 0.7,
		lettering: "roman",
		art: [
			["cyclone", "stain", 0.4],
			["azulejo", "white", 0.3, "lane", 0.6],
		],
	},
	MLB: {
		wood: "pale",
		paint: 1,
		outer: 0,
		apron: 1,
		border: 2,
		text: 0,
		side: true,
		lines: 1,
		logo: 0.68,
		lettering: "comic",
		art: [
			["claws", "stain", 0.6],
			["scales", 2, 0.35, "lane", 0.7],
		],
	},
	ROM: {
		wood: "clean",
		paint: 0,
		apron: 0,
		border: 1,
		text: 1,
		lines: 2,
		logo: 0.66,
		wings: 0.68,
		lettering: "roman",
		art: [
			["laurel", "stain", 0.6, "court", 1.2],
			["checkers", "deep", 0.6, "lane", 0.6],
		],
	},
	SIN: {
		wood: "pale",
		paint: 0,
		circleTop: 2,
		apron: 0,
		border: 2,
		text: 1,
		side: true,
		lines: 0,
		logo: 0.68,
		wings: 0.7,
		lettering: "wide",
		art: [
			["skyline", "stain", 0.6],
			["seigaiha", 2, 0.5, "lane", 0.6],
		],
	},
	SYD: {
		wood: "honey",
		paint: 1,
		apron: 1,
		border: 2,
		text: 0,
		logo: 0.66,
		wings: 0.66,
		lettering: "western",
		art: [
			["sunset", "stain", 0.4, "court", 1.3],
			["fadeEnds", 2, 0.9, "lane"],
		],
	},
	ATH: {
		wood: "silver",
		paint: 1,
		apron: "black",
		border: 1,
		text: 1,
		side: true,
		lines: "black",
		logo: 0.68,
		lettering: "roman",
		art: [
			["laurel", "stain", 0.6, "court", 1.2],
			["pinstripes", "white", 0.5, "lane"],
		],
	},
	CLB: {
		wood: "pale",
		paint: 0,
		apron: "black",
		text: "white",
		side: true,
		lines: "black",
		own: { circle: 1, lane: 1, key: 1 },
		logo: 0.66,
		wings: 0.72,
		lettering: "wide",
		art: [
			["wings", "stain", 0.5],
			["facets", "deep", 0.8, "lane", 0.6],
		],
	},
	DEL: {
		wood: "plank",
		paint: 0,
		outer: 2,
		apron: 0,
		border: 2,
		text: "white",
		side: true,
		logo: 0.68,
		wings: 0.7,
		lettering: "didone",
		art: [
			["mandala", "stain", 0.45],
			["azulejo", 2, 0.35, "lane", 0.6],
		],
	},
	IST: {
		wood: "clean",
		paint: 0,
		apron: 0,
		border: 2,
		text: 2,
		lines: 0,
		logo: 0.64,
		wings: 0.7,
		lettering: "didone",
		art: [
			["skyline", "stain", 0.6],
			["girih", 2, 0.45, "lane", 0.6],
		],
	},
	LIS: {
		wood: "clean",
		paint: 2,
		apron: 0,
		border: 2,
		text: 1,
		side: true,
		lines: 0,
		logo: 0.68,
		lettering: "didone",
		art: [
			["compass", "stain", 0.5, "court", 1.3],
			["azulejo", "white", 0.5, "lane", 0.6],
		],
	},
	PRO: {
		wood: "smoke",
		paint: 0,
		apron: 0,
		border: 2,
		text: 1,
		logo: 0.68,
		lettering: "blackletter",
		art: [
			["tentacles", "stain", 0.8],
			["scales", 1, 0.35, "lane", 0.7],
		],
	},
	RAL: {
		wood: "pale",
		paint: 2,
		circleIn: 0,
		apron: 2,
		border: 0,
		text: "white",
		side: true,
		lines: 2,
		logo: 0.7,
		wings: 0.7,
		lettering: "racing",
		art: [
			["mountains", "stain", 0.55],
			["slants", "deep", 0.8, "lane", 0.5],
		],
	},
	SEL: {
		wood: "pale",
		paint: 1,
		outer: 0,
		apron: 2,
		border: 0,
		text: 1,
		lines: 2,
		logo: 0.66,
		wings: 0.7,
		lettering: "round",
		art: [
			["beams", "stain", 0.35],
			["stars", "white", 0.85, "lane", 0.7],
		],
	},
	AMS: {
		wood: "clean",
		paint: 0,
		circleTop: 2,
		apron: 0,
		text: 2,
		side: true,
		lines: 0,
		logo: 0.66,
		wings: 0.7,
		lettering: "deco",
		art: [
			["tulips", "stain", 0.4, "outside"],
			["tulips", 2, 0.8, "lane", 0.7],
		],
	},
	BOG: {
		wood: "silver",
		paint: 1,
		apron: "black",
		border: 1,
		text: 1,
		lines: "black",
		logo: 0.64,
		wings: 0.64,
		lettering: "ultra",
		art: [
			["palms", "stain", 0.55],
			["topo", "deep", 0.5, "lane", 0.5],
		],
	},
	BOI: {
		wood: "silver",
		paint: 0,
		outer: 1,
		apron: 0,
		border: 1,
		text: "white",
		side: true,
		lines: 1,
		logo: 0.66,
		wings: 0.7,
		lettering: "wide",
		art: [
			["mountains", "stain", 0.6],
			["argyle", 1, 0.35, "lane", 0.6],
		],
	},
	BRU: {
		wood: "maple",
		paint: 2,
		apron: 1,
		border: 0,
		text: 0,
		logo: 0.66,
		wings: 0.66,
		lettering: "blackletter",
		art: [
			["claws", "stain", 0.5],
			["scales", 0, 0.5, "lane", 0.6],
		],
	},
	CHI: {
		wood: "pecan",
		paint: 1,
		apron: 1,
		border: 0,
		text: 2,
		logo: 0.64,
		wings: 0.7,
		lettering: "deco",
		art: [
			["skyline", "#2a1508", 0.5],
			["pinstripes", 2, 0.55, "lane"],
		],
	},
	CPH: {
		wood: "pale",
		paint: 0,
		inner: true,
		apron: 0,
		text: 1,
		side: true,
		lines: 0,
		own: { key: 1 },
		logo: 0.7,
		wings: 0.66,
		lettering: "racing",
		art: [
			["wheels", "stain", 0.5],
			["streaks", 1, 0.7, "lane", 0.6],
		],
	},
	JNB: {
		wood: "honey",
		paint: 2,
		outer: 1,
		apron: 0,
		border: 1,
		text: 1,
		logo: 0.68,
		lettering: "slab",
		art: [
			["textile", "stain", 0.35, "outside"],
			["textile", 0, 0.5, "lane", 0.6],
		],
	},
	KYV: {
		wood: "pale",
		paint: 2,
		outer: 0,
		apron: 1,
		border: 0,
		text: 0,
		side: true,
		lines: 1,
		logo: 0.66,
		wings: 0.7,
		lettering: "square",
		art: [
			["facets", "stain", 0.35, "outside"],
			["facets", "pale", 0.5, "lane"],
		],
	},
	LAG: {
		wood: "clean",
		paint: 0,
		circleIn: 2,
		apron: 0,
		border: 2,
		text: 2,
		side: true,
		lines: 0,
		logo: 0.68,
		lettering: "wide",
		art: [
			["wings", "stain", 0.5],
			["textile", 2, 0.5, "lane", 0.6],
		],
	},
	LIM: {
		wood: "plank",
		paint: 0,
		apron: 0,
		border: 2,
		text: 1,
		logo: 0.66,
		wings: 0.7,
		lettering: "slab",
		art: [
			["mountains", "stain", 0.55],
			["textile", 1, 0.6, "lane", 0.6],
		],
	},
	MCM: {
		wood: "silver",
		paint: 1,
		apron: 1,
		border: 0,
		text: 0,
		side: true,
		lines: 1,
		logo: 0.68,
		wings: 0.66,
		lettering: "tall",
		art: [
			["mountains", "stain", 0.55],
			["snow", 0, 0.5, "lane", 0.5],
		],
	},
	MOS: {
		wood: "silver",
		paint: 1,
		circleTop: 0,
		apron: 1,
		border: 0,
		text: 0,
		lines: 1,
		logo: 0.68,
		wings: 0.7,
		lettering: "tech",
		art: [
			["orbits", "stain", 0.65],
			["sparkles", "white", 0.9, "lane"],
		],
	},
	NSH: {
		wood: "maple",
		paint: 0,
		circleTop: 2,
		apron: 0,
		border: 2,
		text: 1,
		side: true,
		logo: 0.66,
		wings: 0.68,
		lettering: "script",
		art: [
			["staff", "stain", 0.65],
			["pinstripes", 1, 0.35, "lane"],
		],
	},
	OMA: {
		wood: "plank",
		paint: 2,
		apron: 0,
		border: 1,
		text: 1,
		side: true,
		logo: 0.7,
		wings: 0.66,
		lettering: "western",
		art: [
			["wheels", "stain", 0.5],
			["stars", 1, 0.85, "lane", 0.7],
		],
	},
	SGO: {
		wood: "clean",
		paint: 1,
		outer: 0,
		apron: 1,
		border: 2,
		text: 0,
		lines: 1,
		logo: 0.68,
		lettering: "wide",
		art: [
			["mountains", "stain", 0.55],
			["textile", 2, 0.5, "lane", 0.6],
		],
	},
	STO: {
		wood: "silver",
		paint: 0,
		apron: 0,
		border: 1,
		text: 1,
		lines: 0,
		logo: 0.7,
		wings: 0.7,
		lettering: "blackletter",
		art: [
			["splatter", "stain", 0.5],
			["streaks", 1, 0.85, "lane", 0.5],
		],
	},
	THR: {
		wood: "clean",
		paint: 1,
		apron: 1,
		border: 2,
		text: 2,
		lines: 1,
		logo: 0.68,
		lettering: "didone",
		art: [
			["rays", "stain", 0.3, "outside"],
			["girih", 2, 0.5, "lane", 0.6],
		],
	},
	TLV: {
		wood: "pale",
		paint: 1,
		inner: true,
		apron: 1,
		border: 2,
		text: "white",
		side: true,
		lines: 1,
		logo: 0.68,
		wings: 0.68,
		lettering: "square",
		art: [
			["waves", "stain", 0.5],
			["argyle", "pale", 0.5, "lane", 0.6],
		],
	},
	TPE: {
		wood: "maple",
		paint: 0,
		apron: 0,
		border: 2,
		text: 1,
		side: true,
		logo: 0.68,
		lettering: "square",
		art: [
			["skyline", "stain", 0.6],
			["bamboo", 1, 0.4, "lane", 0.7],
		],
	},
	WAW: {
		wood: "honey",
		pattern: "parquet",
		paint: 0,
		outer: 1,
		apron: 0,
		border: 2,
		text: 1,
		logo: 0.68,
		wings: 0.68,
		lettering: "blackletter",
		art: [
			["wings", "stain", 0.55],
			["checkers", "pale", 0.5, "lane", 0.7],
		],
	},
	RYD: {
		wood: "pale",
		paint: 0,
		apron: 0,
		text: "white",
		side: true,
		lines: 0,
		logo: 0.64,
		lettering: "didone",
		art: [
			["skyline", "stain", 0.55],
			["girih", "white", 0.35, "lane", 0.6],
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

// A stain over the wood, as one dries: darker, and redder with it.
const stained = (floor: string) => {
	const [r, g, b] = rgb(floor);
	return hex([r * 0.76, g * 0.63, b * 0.45]);
};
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
	// (What the lettering is on.)
	const under = d.apronWood ? WOODS[d.apronWood] : apron;
	const court: CourtStyle = {
		floor,
		...(inside ? { insideFloor: inside } : {}),
		...(d.pattern && d.pattern !== "hardwood"
			? { floorPattern: d.pattern }
			: {}),
		apron,
		...(d.apronWood ? { apronFloor: WOODS[d.apronWood] } : {}),
		...(d.border === undefined ? {} : { border: ink(d.border) }),
		apronText: readable(under, ink(d.text), [...colors, "#ffffff", "#141414"]),
		// (Lines that stand out from the wood - white, the default, unless the
		// floor is too light for it.)
		lines: readable(
			floor,
			d.lines !== undefined ? ink(d.lines) : DEFAULT_LINES,
			[DEFAULT_LINES, darkest, "#141414"],
			1.5,
		),
	};
	if (d.paint !== undefined) {
		// (Paint that stands out from the wood it is laid on.)
		court.paint = distinct(inside ?? floor, ink(d.paint), [darkest, ...colors]);
	}
	for (const [key, i] of [
		["paintOuter", d.outer],
		["paintCircle", d.circleIn],
		["paintTop", d.circleTop],
	] as const) {
		if (i !== undefined) {
			court[key] = ink(i);
		}
	}
	if (d.inner) {
		court.innerLane = true;
	}
	// (What is painted on the lane, to be seen on it.)
	let onLane = readable(
		court.paint ?? inside ?? floor,
		d.own?.key === undefined ? court.lines! : ink(d.own.key),
		[DEFAULT_LINES, "#141414"],
		1.8,
	);
	if (court.paintCircle && contrast(onLane, court.paintCircle) < 1.3) {
		// (Its dashes along the edge of a circle filled in: not its own color.)
		onLane = readable(court.paintCircle, DEFAULT_LINES, ["#141414"]);
	}
	if (onLane !== court.lines) {
		court.lineColors = { key: onLane };
	}
	if (d.own) {
		court.lineColors ??= {};
		for (const line of Object.keys(COURT_LINES) as CourtLineName[]) {
			const i = d.own[line];
			if (i !== undefined && line !== "key") {
				court.lineColors[line] = ink(i);
			}
		}
	}
	const region = (t.region ?? "").toUpperCase();
	const name = (t.name ?? "").toUpperCase();
	if (region && name) {
		court.railText = region;
		court.railText2 = name;
	}
	court.railSize = "near";
	if (d.side && region && name) {
		// (Then the name at both ends.)
		court.sideText = region;
		court.railText = name;
		delete court.railText2;
	}
	court.lettering = d.lettering;
	const lane = court.paint ?? inside ?? floor;
	const artInk = (i: ArtInk) =>
		i === "stain"
			? stained(floor)
			: i === "bleach"
				? lighten(floor, 0.6)
				: i === "deep"
					? luminance(lane) < 0.02
						? lighten(lane, 0.16)
						: darken(lane, 0.24)
					: i === "pale"
						? lighten(lane, 0.2)
						: ink(i);
	court.art = d.art?.map(([motif, color, opacity, area, size]): CourtArt => ({
		motif,
		color: artInk(color),
		opacity,
		...(area && area !== "court" ? { area } : {}),
		...(size === undefined ? {} : { size }),
		// (Its own city's, wherever it plays: none for one the game has no
		// skyline of.)
		...(motif === "skyline" ? { city: t.region ?? "" } : {}),
	}));
	court.adjust = { logo: { scale: d.logo, opacity: 1 } };
	if (d.wings !== undefined && t.imgURLSmall) {
		court.secondaryLogoURL = t.imgURLSmall;
		court.secondaryPair = "diagonal";
		court.adjust.secondary = { scale: d.wings, ...CORNER, opacity: 0.97 };
	}
	return court;
};

// The court a team's floor is drawn from: its own, or its stock floor.
export const courtOf = (t: StockTeam & { court?: CourtStyle }) =>
	t.court ?? stockCourt(t);
