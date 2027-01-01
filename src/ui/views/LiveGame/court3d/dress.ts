import type { HeadDeep } from "./headGeo.ts";
import type { PicCanvas } from "./canvases.ts";
import type { Hurt, HurtPart } from "../../../../common/hurtGear.ts";
import {
	gearHex,
	UNIFORM,
	type GearShoe,
	type PlayerGear,
	type KneeStyle,
	type MaskKind,
	type TeamGear,
	type TightsLength,
	type WristWidth,
} from "../../../../common/playerGear.ts";
import { parseUniform } from "../../../../common/uniform.ts";
import { makeCourtRng } from "../courtRng.ts";
import type {
	FaceTex,
	HairCut,
	HairStyle,
	HeadSprite,
	Profile,
} from "./faces.ts";
import type { KitArt } from "./kitArt.ts";
import type { OwnFit } from "./ownKit.ts";
import type { Cap } from "./cap.ts";
import {
	GEAR_NOW,
	CALF_SLEEVES_FROM,
	SOCK_TOP,
	TEAM_GEAR_FROM,
	gearHabit,
	gearShare,
	kneeAge,
	gearTrait,
	oneLegShare,
	shoeCutFor,
	sockStripeShare,
	sockTopFor,
	socksDownShare,
	socksUpShare,
	teamTrait,
	type GearPiece,
	type ShoeCut,
} from "./gearEra.ts";
import { leftyOf } from "./lefty.ts";
import { readShoe } from "../../../../common/realShoes.ts";
import { gearMarksOf } from "./gearMarks.ts";
import { shoeArtOf, type ShoeArt } from "./shoeArt.ts";
import { KNIT_FROM } from "./shoeLook.ts";
import { SHORTS_HEM, shortsHemOf } from "./shortsEra.ts";
import { lightness, shade } from "./colors.ts";

// WHAT HE WEARS: a player's uniform - his team's - and his own gear, or the
// clothes he is in; on the court, in his pictures and on the pages that pick
// them. (Drawing him in it is not here: see figure.ts, sculpt.ts. Who only asks
// what he wears is not to have all of that loaded with it.)

export type Kit = {
	jersey: string;
	trim: string;
	// Lettering and numbers, and the edge round them.
	number: string;
	numberEdge: string;
	shorts: string;
	stripe: string;
	sock: string;
	shoe: string;
	sole: string;
	// The team's own shoes, worn by everybody (see UniformSpec.shoes) - and
	// the stripe down their side, if it has one.
	teamShoes?: true;
	shoeStripe?: string;
	// The team's own gear (Team Gear - see common/playerGear.ts): the color
	// of everybody's sleeves, tights and bands, and of their socks.
	teamGear?: string;
	teamSock?: string;
	// And the stripes round the top of everybody's socks, or none (null).
	teamStripes?: { n: 2 | 3; color?: string; middle?: string } | null;
	// His name across his back, if not in his number's color.
	name?: string;
	// The team's name across his chest: its color, if not his number's, and
	// what it says, if not the team's name (at home) or its city (away).
	chest?: string;
	chestText?: string;
};

// What a player wears besides the uniform, and makes him himself: a sleeve
// on his shooting arm, tights down a leg, a wristband, a knee pad, his own
// shoes and socks.
export type Gear = {
	// (elbow: to his elbow from his wrist; upper: to it from his shoulder.)
	sleeve?: {
		arms: "R" | "L" | "RL";
		color: string;
		elbow: boolean;
		upper?: true;
	};
	tights?: { legs: "R" | "L" | "RL"; color: string; length?: TightsLength };
	wrist?: { arms: "R" | "L" | "RL"; color: string; width?: WristWidth };
	knee?: { legs: "R" | "L" | "RL"; color: string; style?: KneeStyle };
	shoe: string;
	sole: string;
	// The wing up the side of his shoes; and them leather, not knit (see
	// shoeLook.ts).
	accent?: string;
	leather?: true;
	// A real shoe's picture over them, once it is in (see shoeArt.ts).
	shoeArt?: ShoeArt;
	// Their cut: low under his ankle bone, mid at it (the one the body is
	// built with, if not said), high over it, canvas an old high-top with a
	// rubber toe cap, drawn as a high one. (See gearEra.ts for these four.)
	cut?: ShoeCut;
	sock: string;
	// How high his socks come: their top above the floor, of his height
	// (gearEra.ts SOCK_TOP - a crew sock's 0.115 if not said), and the
	// stripes round their top, from the top down.
	sockTop?: number;
	sockStripes?: string[];
	// A sleeve on his calf, from under his knee to his ankle.
	calf?: { legs: "R" | "L" | "RL"; color: string };
	// A T-shirt under his jersey, its short sleeves showing: its color (made
	// as cloth: see meshBody.ts WEAR.tee).
	tee?: string;
	// Worn for an injury (see hurtGear below): a pad on his elbow, tape round
	// fingers of a hand (which: see tapeFingers), a brace on his ankle over
	// the sock, a mask over a broken nose, goggles (these two on his head:
	// see courtFace.ts, headWear.ts).
	elbow?: { arms: "R" | "L" | "RL"; color: string };
	tape?: { hands: "R" | "L" | "RL"; fingers: number; color?: string };
	ankle?: { legs: "R" | "L" | "RL"; color: string };
	mask?: MaskKind;
	goggles?: true;
	// The makers' and the league's marks on all of it, once they are in (see
	// gearMarks.ts).
	marks?: ShoeArt;
};

// Not a uniform: what the people on the floor who don't play wear (see
// crew.ts). Trousers are tights down both legs under shorts of the same
// color; the rest is here.
export type Outfit = {
	// Shirt sleeves, in the shirt's color: to the elbow, or the wrist.
	sleeves?: "short" | "long";
	// No zip at the neck of a long-sleeved top: a warm-up shirt.
	plain?: boolean;
	// A top of his own worn over his uniform's shorts - a player's warm-up
	// top, before the game - made as cloth hanging on him, not painted on
	// his skin (see meshBody.ts wearOf): which of his street clothes' tops
	// (see streetWear.ts), and painted as what.
	over?: { top: StreetTop; topStyle?: StreetTopStyle };
	// Stripes down the shirt: a referee's.
	stripes?: string;
	// Sleeves of their own color, and a panel of it down each side of the
	// shirt: an NBA official's, black on gray.
	sleeveColor?: string;
	sides?: string;
	// The shirt and tie in the open neck of a jacket: a coach's suit.
	shirt?: string;
	tie?: string;
	// Trousers down to his shoes, hanging straight - not shorts over tights.
	trousers?: boolean;
	// No shirt at all: his chest and his arms bare (a man in a cold tub).
	bare?: true;
	// Fine stripes down a suit's jacket, in this.
	pin?: string;
	// A camera in his hands: a photographer's.
	camera?: boolean;
	// A microphone in his right hand: a reporter's.
	mic?: boolean;
	// A towel in his hands: a mopper's.
	towel?: boolean;
	// Made as cloth of its own, not painted on him (see meshBody.ts
	// STAFF_WEAR): an official's shirt and trousers, a coach's suit, his
	// quarter-zip.
	cloth?: StaffCloth;
	// A suit's check, in this: a 1970s plaid.
	check?: string;
	// Round an official's V-neck, in these (from the edge in).
	neckTrim?: string[];
	// A player's street clothes made as cloth (see streetWear.ts): a top
	// and a bottom of them, in the shirt's and the shorts' colors - and a
	// hoodie's strings, in this.
	street?: StreetFit;
	strings?: string;
	// What a jacket made with what it is worn over (a T-shirt, a long-
	// sleeve: see streetWear.ts STREET_OVER) shows of that, in this.
	under?: string;
};
// A player's street clothes made as cloth (see streetWear.ts): a top and a
// bottom of them.
export type StreetTop =
	| "tee"
	| "crew"
	| "hoodie"
	| "track"
	| "bomber"
	| "puffer"
	| "varsity"
	| "denim"
	| "vest"
	// A shooting shirt: a light, close long-sleeve worn over his uniform
	// before the game (see Outfit.over) - never one of his street clothes.
	| "shooter";
export type StreetBottom = "joggers" | "jeans" | "shorts";
// Painted on the same cut (see streetWear.ts STREET_STYLE): a T-shirt with
// a pocket or striped, a crew a long-sleeve T-shirt, a hoodie zipped up, a
// track jacket a quarter-zip, a jean jacket's cut a flannel shirt open over
// a T-shirt; joggers track pants or cargos, jeans chinos, shorts cargos.
export type StreetTopStyle =
	| "pocket"
	| "striped"
	| "longSleeve"
	| "zip"
	| "quarterZip"
	| "flannel"
	// A long-sleeve printed as his warm-up is, his name and number on it:
	// worn over his uniform's shorts (see Outfit.over).
	| "printed";
export type StreetBottomStyle = "trackPants" | "cargo" | "chinos";
export type StreetFit = {
	top: StreetTop;
	bottom: StreetBottom;
	topStyle?: StreetTopStyle;
	bottomStyle?: StreetBottomStyle;
};
export type StaffCloth = "ref" | "suit" | "quarterZip";
export const CAMERA_BODY = "#1c1d22";
export const CAMERA_LENS = "#34363e";

export type Look = {
	kit: Kit;
	// The team's uniform drawn from a picture (see kitArt.ts).
	kitArt?: KitArt;
	gear?: Gear;
	outfit?: Outfit;
	// Another sport's uniform, made as cloth of its own (see ownKit.ts), in
	// place of a jersey and shorts.
	own?: OwnFit;
	skin: string;
	hair: string;
	// How his hair sits on the back of his head (short, if unsaid), and its
	// shape there (cropped close, if unsaid).
	cut?: HairCut;
	style?: HairStyle;
	// What shows of his face side on, beyond his skin and hair.
	profile?: Profile;
	// A player whose face is a photo: solid black, head to toe, no face -
	// only his uniform on him.
	silhouette?: boolean;
	jerseyNumber: string;
	// His full name, shown under him while he has the ball.
	name: string;
	// Across his back, over the number.
	lastName: string;
	// Across his chest: the team's name at home, the city on the road.
	wordmark: string;
	// The team's logo, drawn: on the front of his warm-up top.
	crest?: PicCanvas;
	// All there is on his shirt the same as on everyone's with this - laid
	// out once for the lot of them (the champions' shirts: see champs.ts).
	printed?: object;
	head?: HeadSprite;
	// Drawn as a man (see meshBody.ts), not the court's cartoon of one - and
	// his face for his head, apart from his head's picture (which stays on
	// the page: see farm.ts).
	real?: true;
	faceTex?: FaceTex;
	// In his street clothes, not his uniform - out hurt (see streetClothes):
	// never put into a warm-up top.
	street?: true;
	// A team's cap on his head (see cap.ts): a draft pick's.
	cap?: Cap;
	// One put on over his own hair, his head with depth (see champs.ts).
	champCap?: HeadDeep["cap"];
	// Where his shorts come down to, of the way from his hip to his knee:
	// his season's (see shortsEra.ts) - today's, if unsaid.
	hem?: number;
};

const contrast = (a: string, b: string) =>
	Math.abs(lightness(a) - lightness(b));

// A team's two uniforms: at home, white with its main color on it; on the
// road, its main color (or its darkest, if the main one is light) with white
// on it.
export type Edition = "home" | "road";

const WHITE = "#f4f1ea";
const INK_DARK = "#1b1b20";

const uniform = (colors: [string, string, string], edition: Edition): Kit => {
	const darkest = [...colors].sort((x, y) => lightness(x) - lightness(y))[0]!;
	const main = lightness(colors[0]) < 0.6 ? colors[0] : darkest;
	const base = edition === "home" ? WHITE : main;
	const trim = edition === "home" ? main : WHITE;
	// Round the numbers, another of the team's colors where it shows on both.
	const edge =
		colors.find(
			(c) =>
				c !== trim &&
				c !== base &&
				contrast(c, trim) > 0.2 &&
				contrast(c, base) > 0.12,
		) ?? shade(edition === "home" ? main : base, -0.4);
	const light = edition === "home";
	return {
		jersey: base,
		trim,
		number: trim,
		numberEdge: edge,
		shorts: base,
		stripe: trim,
		sock: light ? "#f1f1f1" : shade(base, -0.25),
		shoe: light ? "#f4f4f4" : "#1d1d22",
		sole: light ? trim : "#e9e6df",
	};
};

// #rgb, #rgba and #rrggbbaa as #rrggbb.
const hex6 = (c: string): string => {
	const h = c.replace("#", "");
	if (h.length === 3 || h.length === 4) {
		return `#${h[0]}${h[0]}${h[1]}${h[1]}${h[2]}${h[2]}`;
	}
	return `#${h.slice(0, 6)}`;
};

// What a team wears: its colors, and the jersey it has made its own (see
// common/uniform.ts), if it has.
export type TeamDress = {
	colors?: [string, string, string];
	jersey?: string;
	// Its own gear, home and road (Team Gear).
	gear?: TeamGear;
};

// A team's uniform. Its own jersey, if it has made one, is worn on the side
// its color suits - a light one at home, a dark one away - with the shorts,
// trim, lettering and name across the chest it was made with; on the other
// side the team wears the usual uniform in that jersey's color.
const kitOf = (
	dress: TeamDress | undefined,
	fallback: [string, string, string],
	edition: Edition,
): Kit => {
	const made = uniformOf(dress, fallback, edition);
	// The team's shoes, home and away.
	const shoes = parseUniform(dress?.jersey)?.shoes;
	const kit: Kit = shoes
		? {
				...made,
				shoe: hex6(shoes.color),
				sole: shoes.sole ? hex6(shoes.sole) : WHITE,
				...(shoes.stripe ? { shoeStripe: hex6(shoes.stripe) } : {}),
				teamShoes: true,
			}
		: made;
	// Its own gear with this uniform (Team Gear), over all of that.
	const own = dress?.gear?.[edition];
	if (!own) {
		return kit;
	}
	const hex = (c: Parameters<typeof gearHex>[0]) =>
		hex6(gearHex(c, dress?.colors ?? fallback));
	return {
		...kit,
		...(own.gear ? { teamGear: hex(own.gear) } : {}),
		...(own.sock ? { teamSock: hex(own.sock) } : {}),
		...(own.sockStripes === null
			? { teamStripes: null }
			: own.sockStripes
				? {
						teamStripes: {
							n: own.sockStripes.n,
							...(own.sockStripes.color
								? { color: hex(own.sockStripes.color) }
								: {}),
							...(own.sockStripes.middle
								? { middle: hex(own.sockStripes.middle) }
								: {}),
						},
					}
				: {}),
		...(own.shoe
			? {
					shoe: hex(own.shoe.color),
					sole: hex(own.shoe.sole),
					shoeStripe: hex(own.shoe.stripe),
					teamShoes: true as const,
				}
			: {}),
	};
};
const uniformOf = (
	dress: TeamDress | undefined,
	fallback: [string, string, string],
	edition: Edition,
): Kit => {
	const colors = dress?.colors ?? fallback;
	const spec = parseUniform(dress?.jersey);
	if (!spec) {
		return uniform(colors, edition);
	}
	const base = hex6(spec.base ?? colors[0]);
	if (lightness(base) >= 0.6 !== (edition === "home")) {
		return uniform([base, colors[1], colors[2]], edition);
	}
	const auto = uniform(colors, edition);
	const band = spec.collar?.at(-1) ?? spec.arm?.at(-1);
	const trim = band ? hex6(band.color) : auto.trim;
	const light = edition === "home";
	return {
		...auto,
		jersey: base,
		trim,
		number: spec.number?.color ? hex6(spec.number.color) : trim,
		numberEdge: spec.number?.outline
			? hex6(spec.number.outline)
			: auto.numberEdge,
		shorts: spec.shorts?.base ? hex6(spec.shorts.base) : base,
		stripe: spec.shorts?.side ? hex6(spec.shorts.side) : trim,
		sock: light ? "#f1f1f1" : shade(base, -0.25),
		...(spec.wordmark?.color ? { chest: hex6(spec.wordmark.color) } : {}),
		...(spec.wordmark?.text ? { chestText: spec.wordmark.text } : {}),
	};
};

// What the two teams wear: the home team in white, the visitors in their
// color.
export const kitsFor = (
	away: TeamDress | undefined,
	home: TeamDress | undefined,
): [Kit, Kit] => [
	kitOf(away, ["#1d3461", "#f28c28", "#ffffff"], "road"),
	kitOf(home, ["#8c1d40", "#f2c14e", "#ffffff"], "home"),
];

// OUT HURT, on the bench in his street clothes: a suit - the jacket and
// trousers in the same color - and a shirt open at the neck, his own every
// game (decided by who he is). No number, no name, no team on him.
const STREET_SUITS = [
	"#1d2333",
	"#24262c",
	"#151517",
	"#3a3f4a",
	"#2f2924",
	"#41352a",
];
const STREET_SHIRTS = ["#eceae4", "#d9e3ee", "#1a1a1c", "#f4f4f4"];
export const streetClothes = (
	pid: number,
): Pick<Look, "kit" | "gear" | "outfit"> => {
	const rng = makeCourtRng(`street|${pid}`);
	const suit = STREET_SUITS[Math.floor(rng() * STREET_SUITS.length)]!;
	const shirt = STREET_SHIRTS[Math.floor(rng() * STREET_SHIRTS.length)]!;
	const shoe = rng() < 0.7 ? "#141416" : "#f2f2f0";
	const sole = shoe === "#141416" ? "#2a2a2c" : "#d8d8d4";
	return {
		kit: {
			jersey: suit,
			trim: suit,
			number: suit,
			numberEdge: suit,
			shorts: suit,
			stripe: suit,
			sock: suit,
			shoe,
			sole,
		},
		gear: { tights: { legs: "RL", color: suit }, shoe, sole, sock: suit },
		outfit: { sleeves: "long", shirt },
	};
};

// OUT HURT, on the bench in his street clothes - what a player wears off the
// floor (Alex 2026-12-01: the store's casual clothes, not a suit): a top
// and a bottom made as cloth (see streetWear.ts), his own every game
// (decided by who he is), in colors of their own; sneakers, crew socks. No
// number, no name, no team on him. (A hoodie the likeliest top, and joggers
// or jeans far likelier than shorts; a jacket one time in three - each in
// the colors it comes in, a second where it has one: a track jacket's
// stripes, a varsity's sleeves; and what it is worn over, open or
// sleeveless.)
const CASUAL_TOPS: readonly [StreetTop, number][] = [
	["hoodie", 4],
	["crew", 3],
	["tee", 3],
	["track", 1],
	["bomber", 1],
	["puffer", 1],
	["varsity", 0.7],
	["denim", 0.8],
	["vest", 0.8],
];
const JACKET_COLORS: Partial<
	Record<StreetTop, readonly (readonly [string, string?, string?])[]>
> = {
	track: [
		["#1d2747", "#ecebe6"],
		["#141416", "#ecebe6"],
		["#5b2330", "#ecebe6"],
		["#27402f", "#ecebe6"],
		["#2a4b8d", "#ecebe6"],
		["#8e9095", "#141416"],
	],
	bomber: [["#4e5537"], ["#141416"], ["#1d2747"], ["#8a9a7b"], ["#a8946c"]],
	puffer: [
		["#141416"],
		["#1d2747"],
		["#4e5537"],
		["#e9e4d8"],
		["#8a2027"],
		["#5f6166"],
	],
	varsity: [
		["#141416", "#ece6d6"],
		["#1d2747", "#ece6d6"],
		["#5b2330", "#ece6d6"],
		["#27402f", "#ece6d6"],
		["#2a4b8d", "#141416"],
		["#141416", "#a8835a"],
	],
	denim: [
		["#6f86a3", undefined, "#efefec"],
		["#4f6d94", undefined, "#efefec"],
		["#3a5478", undefined, "#1b1c1f"],
		["#6f86a3", undefined, "#8e9095"],
	],
	vest: [
		["#141416", undefined, "#8e9095"],
		["#1d2747", undefined, "#efefec"],
		["#4e5537", undefined, "#1b1c1f"],
		["#a8946c", undefined, "#efefec"],
		["#141416", undefined, "#5b2330"],
	],
};
const CASUAL_BOTTOMS: readonly [StreetBottom, number][] = [
	["joggers", 9],
	["jeans", 8],
	["shorts", 3],
];
const CASUAL_TOP_COLORS = [
	"#8e9095",
	"#1b1c1f",
	"#ecebe6",
	"#232c42",
	"#3d3f44",
	"#4e5537",
	"#d6ccb8",
	"#5b2330",
	"#27402f",
	"#a8b4c2",
];
const CASUAL_BOTTOM_COLORS: Record<StreetBottom, readonly string[]> = {
	joggers: ["#8e9095", "#1b1c1f", "#3d3f44", "#232c42", "#4e5537"],
	jeans: ["#2c3b57", "#3f5677", "#1f2024", "#6f86a3"],
	shorts: ["#8e9095", "#1b1c1f", "#232c42", "#a39575"],
};
// Each cut painted as what else is worn so (see StreetTopStyle), so often
// against it as it is - in the colors those come in, where they have their
// own: a striped T-shirt's stripes; a flannel's check, and what it is open
// over; track pants' stripes down each leg; chinos', cargos'.
const TOP_STYLES: Partial<
	Record<StreetTop, readonly [StreetTopStyle | undefined, number][]>
> = {
	tee: [
		[undefined, 3],
		["pocket", 1],
		["striped", 1],
	],
	crew: [
		[undefined, 1],
		["longSleeve", 1],
	],
	hoodie: [
		[undefined, 3],
		["zip", 2],
	],
	track: [
		[undefined, 3],
		["quarterZip", 2],
	],
	denim: [
		[undefined, 1],
		["flannel", 1],
	],
};
const BOTTOM_STYLES: Record<
	StreetBottom,
	readonly [StreetBottomStyle | undefined, number][]
> = {
	joggers: [
		[undefined, 5],
		["trackPants", 2],
		["cargo", 2],
	],
	jeans: [
		[undefined, 2],
		["chinos", 1],
	],
	shorts: [
		[undefined, 3],
		["cargo", 2],
	],
};
const STRIPED_TEES = [
	["#ecebe6", "#1d2747"],
	["#1d2747", "#ecebe6"],
	["#ecebe6", "#141416"],
	["#ecebe6", "#8a2027"],
	["#141416", "#ecebe6"],
] as const;
const FLANNELS = [
	["#8a2027", "#141416", "#efefec"],
	["#27402f", "#1d2747", "#1b1c1f"],
	["#2a4b8d", "#ecebe6", "#1b1c1f"],
	["#5f6166", "#141416", "#efefec"],
	["#a8835a", "#3a2a1e", "#efefec"],
	["#8a2027", "#1d2747", "#8e9095"],
] as const;
const TRACK_PANTS = [
	["#141416", "#ecebe6"],
	["#1d2747", "#ecebe6"],
	["#3d3f44", "#ecebe6"],
	["#27402f", "#ecebe6"],
	["#8e9095", "#141416"],
] as const;
const CHINOS = [
	"#a8946c",
	"#4e5537",
	"#1d2747",
	"#d6ccb8",
	"#141416",
	"#6e5a43",
];
const CARGOS = ["#4e5537", "#a8946c", "#1b1c1f", "#8e9095", "#5f5a4c"];
const CASUAL_SHOES = [
	["#f2f2f0", "#e2e2de"],
	["#141416", "#2a2a2c"],
	["#9a9ca1", "#ecebe6"],
] as const;
export const casualClothes = (
	pid: number,
	// (Somewhere nobody goes in shorts.)
	noShorts = false,
): Pick<Look, "kit" | "gear" | "outfit"> => {
	const rng = makeCourtRng(`casual|${pid}`);
	const pick = <T>(list: readonly (readonly [T, number])[]) => {
		let r = rng() * list.reduce((a, [, w]) => a + w, 0);
		for (const [x, w] of list) {
			r -= w;
			if (r < 0) {
				return x;
			}
		}
		return list.at(-1)![0];
	};
	const any = <T>(list: readonly T[]) => list[Math.floor(rng() * list.length)]!;
	const top = pick(CASUAL_TOPS);
	// (Not a winter jacket over shorts.)
	const bottom = pick(
		!noShorts &&
			(top === "tee" || top === "crew" || top === "hoodie" || top === "track")
			? CASUAL_BOTTOMS
			: CASUAL_BOTTOMS.filter(([b]) => b !== "shorts"),
	);
	const jacket = JACKET_COLORS[top];
	let [shirt, second, under]: readonly [string, string?, string?] = jacket
		? any(jacket)
		: [any(CASUAL_TOP_COLORS)];
	let pants = any(CASUAL_BOTTOM_COLORS[bottom]);
	const [shoe, sole] = any(CASUAL_SHOES);
	const sock = rng() < 0.75 ? "#efefec" : "#1b1c1f";
	const strings =
		rng() < 0.55 ? shirt : lightness(shirt) < 0.45 ? "#e8e6e0" : "#26272a";
	// (Picked after the rest, so that each man's top and bottom are what
	// they were before there were these.)
	const styles = TOP_STYLES[top];
	const topStyle = styles ? pick(styles) : undefined;
	const bottomStyle = pick(BOTTOM_STYLES[bottom]);
	if (topStyle === "striped") {
		[shirt, second] = any(STRIPED_TEES);
	} else if (topStyle === "flannel") {
		[shirt, second, under] = any(FLANNELS);
	}
	let stripe = pants;
	if (bottomStyle === "trackPants") {
		[pants, stripe] = any(TRACK_PANTS);
	} else if (bottomStyle === "chinos" || bottomStyle === "cargo") {
		pants = stripe = any(bottomStyle === "chinos" ? CHINOS : CARGOS);
	}
	const long = bottom !== "shorts";
	return {
		kit: {
			jersey: shirt,
			trim: second ?? shirt,
			number: shirt,
			numberEdge: shirt,
			shorts: pants,
			stripe,
			sock,
			shoe,
			sole,
		},
		gear: {
			...(long ? { tights: { legs: "RL" as const, color: pants } } : {}),
			shoe,
			sole,
			sock,
		},
		outfit: {
			sleeves: top === "tee" ? "short" : "long",
			plain: true,
			...(long ? { trousers: true } : {}),
			street: {
				top,
				bottom,
				...(topStyle ? { topStyle } : {}),
				...(bottomStyle ? { bottomStyle } : {}),
			},
			...(top === "hoodie" ? { strings } : {}),
			...(under ? { under } : {}),
		},
	};
};

// A player's own gear: decided by who he is and the season it is (see
// gearEra.ts) - what was worn then, and how many wore it - in the colors of
// whatever his team wears tonight; and over it, whatever someone picked for
// him (see common/playerGear.ts), piece by piece, in his team's colors
// (`colors`) where a pick asks for them - or, all he has on saved, that and
// nothing else of his own.
export const gearFor = (
	pid: number,
	kit: Kit,
	{
		colors,
		picks,
		realShoe,
		season,
		road,
		hurt,
		real,
		age,
	}: {
		colors?: readonly [string, string, string];
		picks?: PlayerGear;
		// The real shoes Real Team Info has him in (a picture's link - see
		// common/realShoes.ts): worn unless someone picked his shoes.
		realShoe?: string;
		// The season being played (the year it ends): today's, if not said.
		season?: number;
		// Playing on the road: in his road shoes, if a second pair was picked.
		road?: boolean;
		// What he has been hurt lately (see common/hurtGear.ts).
		hurt?: readonly Hurt[];
		// What the real man wore that season, from Real Team Info (see
		// common/realGear.ts): over his own, under what is picked for him.
		real?: PlayerGear;
		// How old he is that season, for what comes with the years.
		age?: number;
	} = {},
): Gear => {
	const shoe = shoePick(picks, road);
	// (His shooting hand: picked for him, the real man's, or by chance.)
	const lefty = leftyOf(pid, picks?.hand ?? real?.hand);
	// (The shoes he has on, if they are real ones: cut as those are, whatever
	// he would have worn - unless that is picked for him too.)
	const on = shoe ? shoe.art : realShoe;
	const made = on === undefined ? undefined : readShoe(on);
	const whole = picks?.whole === true;
	const [auto, own] = autoGear(
		pid,
		kit,
		season,
		whole ? undefined : hurt,
		age,
		lefty,
		picks?.cut ? undefined : made?.cut,
		whole,
	);
	const his =
		real && !whole
			? pickedGear(
					auto,
					pid,
					kit,
					colors,
					real,
					shoePick(real, road),
					own,
					lefty,
					season,
				)
			: auto;
	const gear = picks
		? pickedGear(his, pid, kit, colors, picks, shoe, own, lefty, season)
		: his;
	// (All he has on saved: what he wears for an injury goes on with it, a
	// piece that is saved left as it is.)
	if (whole && hurt) {
		const saved = { ...gear };
		hurtGear(gear, pid, gearSeason(season), hurt, own);
		for (const key of HURT_PIECES) {
			if (picks[key] !== undefined) {
				delete gear[key];
				Object.assign(gear, saved[key] && { [key]: saved[key] });
			}
		}
	}
	if (made?.cut && !picks?.cut) {
		gear.cut = made.cut;
	}
	if (!shoe && realShoe !== undefined) {
		const art = shoeArtOf(realShoe);
		if (art) {
			gear.shoeArt = art;
		}
		if (made?.colors) {
			gear.shoe = made.colors.color;
			gear.sole = made.colors.sole;
			gear.accent = made.colors.stripe;
		}
	}
	const marks = gearMarksOf(real?.marks, brandsOf(real, picks));
	if (marks) {
		gear.marks = marks;
	}
	return gear;
};

// Whose each piece of his gear is, where it is said: as picked for him, over
// what the real man wore.
export const brandsOf = (
	real: PlayerGear | undefined,
	picks: PlayerGear | undefined,
): PlayerGear["brands"] =>
	real?.brands && picks?.brands
		? { ...real.brands, ...picks.brands }
		: (picks?.brands ?? real?.brands);

// HOW LONG HIS SHORTS ARE (Look.hem): as picked for him, as the real man
// wore them that season (Real Team Info), or his season's - as far ahead of
// the fashion or behind it as he is (see shortsEra.ts SHORTS_LAG), the same
// all his career.
export const hemFor = (
	pid: number,
	{
		season,
		picks,
		real,
	}: { season?: number; picks?: PlayerGear; real?: PlayerGear } = {},
): number => {
	const length = picks?.shorts ?? real?.shorts;
	return length
		? SHORTS_HEM[length]
		: shortsHemOf(gearTrait(pid, "shorts-lag"), season);
};

const SOCK_WHITE = "#f1f1f1";
const SHOE_WHITE = "#f4f4f4";
const SOLE_DARK = "#2a2a2c";
// The rubber of a canvas shoe.
const SOLE_CANVAS = "#ece8dc";
// Shoes of any color, as the league has let them be since 2018-19: about
// half the shoes on the floor (see gearEra.ts).
const ANY_COLOR_FROM = 2019;
const LOUD_SHOES = [
	"#ff3d7f",
	"#ff7a00",
	"#e63946",
	"#8a4fff",
	"#19c9b4",
	"#f4d000",
	"#6fc3ff",
	"#9be22d",
];

// How likely he is to come back from an injury to each part of him with
// something on it, if it kept him out no time at all (and surely, if it kept
// him out 30 games): he wears it for the rest of that season - and through
// the next, most of those a knee or an ankle kept out 25 games or more.
const HURT_ODDS: Record<HurtPart, number> = {
	knee: 0.3,
	ankle: 0.3,
	thigh: 0.5,
	calf: 0.5,
	wrist: 0.6,
	hand: 0.8,
	elbow: 0.5,
	arm: 0.4,
	shoulder: 0.3,
	nose: 1,
	eye: 0.5,
};
const NEXT_SEASON = 0.7;
// Of those who ever wore goggles for an eye, the ones who kept them on for
// good.
const GOGGLES_KEPT = 0.2;

// A mask is clear, or black: carbon, some of them since about 2012.
const BLACK_MASKS = { from: 2012, share: 0.4 };
export const maskOf = (pid: number, season: number | undefined): MaskKind =>
	(season ?? BLACK_MASKS.from) >= BLACK_MASKS.from &&
	gearTrait(pid, "mask") < BLACK_MASKS.share
		? "black"
		: "clear";

type Sides = "R" | "L" | "RL";
const withSide = (had: Sides | undefined, side: "R" | "L"): Sides =>
	had === undefined || had === side ? side : "RL";

// Which fingers of a hand he tapes (bits, his first finger 1 to his little
// finger 8: see sculpt.ts tapedFinger) - the same ones every time. Mostly two
// taped together, the little finger to the one beside it most; or one alone.
const TAPED: readonly (readonly [number, number])[] = [
	[0.4, 0b1100],
	[0.6, 0b0110],
	[0.75, 0b0011],
	[0.85, 0b1000],
	[0.93, 0b0100],
	[1, 0b0010],
];
export const tapeFingers = (pid: number): number => {
	const r = gearTrait(pid, "tape-fingers");
	return TAPED.find(([upTo]) => r < upTo)![1];
};

// The season his gear is of: today's, for one still to come or not said.
const gearSeason = (season: number | undefined): number =>
	season === undefined || !Number.isFinite(season)
		? GEAR_NOW
		: Math.min(Math.round(season), GEAR_NOW);

// The color of his gear with that uniform: what a piece with no color of its
// own is in.
export const gearColorOf = (
	pid: number,
	kit: Kit,
	season: number | undefined,
): string => autoGear(pid, kit, season, undefined, undefined, false)[1]();

// His own gear - and the color of it (a piece picked with no color of its
// own is in that).
const autoGear = (
	pid: number,
	kit: Kit,
	season: number | undefined,
	hurt: readonly Hurt[] | undefined,
	age: number | undefined,
	// A left-hander (see lefty.ts leftyOf).
	lefty: boolean,
	// The cut his shoes are made in, if they are real ones.
	made?: ShoeCut,
	// Only what goes with his uniform: the pieces he wears are all saved.
	bare?: boolean,
): [Gear, () => string] => {
	const s = gearSeason(season);
	const wears = (piece: GearPiece, share: number) =>
		!bare && gearHabit(pid, piece, s) < share;
	const lum = lightness(kit.jersey);
	const light = lum >= 0.6;
	// The team's own color: the one its road uniform is made in.
	const main = light ? kit.trim : kit.jersey;
	const team = `${kit.jersey}|${kit.trim}`;

	// THE COLOR OF HIS GEAR. One color for the whole team since 2013-14:
	// white with nearly every uniform these days, black with a black one -
	// and black as often as white with a team's color through the 2010s.
	// Before that each man's was his own: white, black, or his team's color.
	const teamGear = (): string => {
		// (The team's own, if it has picked one.)
		if (kit.teamGear) {
			return kit.teamGear;
		}
		const r = teamTrait(team, "gear", s);
		if (light) {
			return r < (s >= 2021 ? 0.92 : 0.75) ? WHITE : INK_DARK;
		}
		if (lum < 0.12) {
			return r < 0.8 ? INK_DARK : WHITE;
		}
		if (s >= 2021) {
			return r < 0.75 ? WHITE : r < 0.92 ? INK_DARK : main;
		}
		return r < 0.5 ? INK_DARK : r < 0.88 ? WHITE : main;
	};
	const color = (): string => {
		if (s >= TEAM_GEAR_FROM || kit.teamGear) {
			return teamGear();
		}
		const r = gearTrait(pid, "color");
		return r < 0.45 ? WHITE : r < 0.7 ? INK_DARK : main;
	};

	// HIS SOCKS: the team's, everybody's the same. White until black ones
	// came in with the nineties; in the team's colors as often as not in
	// 2015-17; since then white, or black with black gear.
	const sock = (): string => {
		if (kit.teamSock) {
			return kit.teamSock;
		}
		if (s < 1993) {
			return SOCK_WHITE;
		}
		if (s >= 2018) {
			return teamGear() === INK_DARK ? INK_DARK : SOCK_WHITE;
		}
		const r = teamTrait(team, "sock", s);
		if (s >= 2015) {
			if (light) {
				return r < 0.7 ? SOCK_WHITE : main;
			}
			return r < 0.4 ? main : r < 0.7 ? INK_DARK : SOCK_WHITE;
		}
		if (light) {
			return r < 0.88 ? SOCK_WHITE : INK_DARK;
		}
		return r < (s >= 2006 ? 0.45 : 0.35) ? INK_DARK : SOCK_WHITE;
	};

	const gear: Gear = {
		shoe: kit.shoe,
		sole: kit.sole,
		sock: sock(),
	};

	// Most teams' with stripes round the top in the team's colors, in the
	// tube-sock years.
	if (
		gear.sock === SOCK_WHITE &&
		teamTrait(main, "sock-stripes", s >= 1975 ? 1975 : 1968) <
			sockStripeShare(s)
	) {
		const second = [kit.numberEdge, INK_DARK].find(
			(c) => contrast(c, main) > 0.15 && contrast(c, SOCK_WHITE) > 0.15,
		);
		gear.sockStripes =
			teamTrait(main, "sock-stripe-count") < 0.5 || !second
				? [main, main]
				: [main, second, main];
	}
	// Or as his team has them (Team Gear).
	if (kit.teamStripes === null) {
		delete gear.sockStripes;
	} else if (kit.teamStripes) {
		gear.sockStripes = stripesFor(
			kit.teamStripes.n,
			kit.teamStripes.color,
			kit.teamStripes.middle,
			gear.sock,
			[main, kit.trim],
			kit,
		);
	}
	// The cut of his shoes that season: the canvas ones the whole team's.
	const cut = made ?? shoeCutFor(gearHabit(pid, "cut", s), s);
	if (cut !== "mid") {
		gear.cut = cut;
	}
	// A T-shirt under his jersey: white, or the color of the team's gear.
	if (wears("tee", gearShare("tee", s))) {
		gear.tee = s >= TEAM_GEAR_FROM ? teamGear() : WHITE;
	}

	if (s < KNIT_FROM) {
		gear.leather = true;
	}

	// HIS SHOES - unless his team has its own, worn by everybody.
	if (!kit.teamShoes) {
		if (cut === "canvas") {
			// Canvas: a whole team in white, or in black.
			gear.shoe = teamTrait(main, "canvas") < 0.2 ? INK_DARK : SHOE_WHITE;
			gear.sole = SOLE_CANVAS;
		} else if (s < ANY_COLOR_FROM) {
			// Leather, white or black as the team wears them, with its color
			// on them: a few in the other, and in the team's color more and
			// more of them as the years went.
			const base =
				teamTrait(team, "shoe", s) < (s <= 1988 ? 0.15 : light ? 0.3 : 0.55)
					? INK_DARK
					: SHOE_WHITE;
			const colored =
				s <= 1988 ? 0.03 : 0.03 + (0.17 * (s - 1989)) / (2018 - 1989);
			const r = gearHabit(pid, "shoe", s);
			gear.shoe =
				r < colored
					? main
					: r < colored + 0.12
						? base === INK_DARK
							? SHOE_WHITE
							: INK_DARK
						: base;
		} else {
			// Any color: bright ones on about half of them, white on a
			// quarter, black on a fifth, the team's on the rest.
			const r = gearHabit(pid, "shoe", s);
			gear.shoe =
				r < 0.45
					? LOUD_SHOES[
							Math.floor(gearTrait(pid, `loud|${s}`) * LOUD_SHOES.length)
						]!
					: r < 0.7
						? SHOE_WHITE
						: r < 0.88
							? INK_DARK
							: main;
		}
		if (cut !== "canvas") {
			const r = gearTrait(pid, "sole");
			gear.sole =
				gear.shoe === SHOE_WHITE
					? r < 0.5
						? WHITE
						: r < 0.8
							? main
							: INK_DARK
					: gear.shoe === INK_DARK
						? r < 0.6
							? WHITE
							: SOLE_DARK
						: r < 0.75
							? WHITE
							: SOLE_DARK;
		}
	}

	// A sleeve: on his shooting arm, nearly always - a left-hander's left -
	// and to the biceps.
	const shoot = lefty ? "L" : "R";
	if (wears("sleeve", gearShare("sleeve", s))) {
		const r = gearTrait(pid, "sleeve-arm");
		gear.sleeve = {
			arms: r < 0.85 ? shoot : r < 0.95 ? "RL" : other(shoot),
			color: color(),
			elbow: gearTrait(pid, "sleeve-length") < 0.15,
		};
	}
	// Tights: down both legs, or - these last few years - down one.
	if (wears("tights", gearShare("tights", s))) {
		gear.tights = {
			legs:
				gearTrait(pid, "tights-one") < oneLegShare(s)
					? gearTrait(pid, "tights-leg") < 0.5
						? "R"
						: "L"
					: "RL",
			color: color(),
		};
	}
	// How high he wears his socks: the season's height - pushed down to
	// mid-calf by some in the tube-sock years, pulled up to under the knee
	// since by some of those with no tights on.
	const pull = bare ? 1 : gearHabit(pid, "sock-top", s);
	const sockTop =
		pull < socksDownShare(s)
			? SOCK_TOP.mid
			: !gear.tights && pull < socksUpShare(s)
				? SOCK_TOP.long
				: sockTopFor(s);
	if (Math.abs(sockTop - SOCK_TOP.crew) > 0.004) {
		gear.sockTop = sockTop;
	}
	if (wears("wrist", gearShare("wrist", s))) {
		const r = gearTrait(pid, "wrist-arms");
		gear.wrist = {
			arms: r < 0.4 ? "RL" : r < 0.7 ? "R" : "L",
			color: color(),
		};
	}
	// A pad or a sleeve on a knee with no tights over it: the white pads of
	// the sixties and seventies, the padded sleeves of the 2010s - on more
	// knees the older they are (see kneeAge).
	if (
		gear.tights?.legs !== "RL" &&
		wears("knee", gearShare("knee", s) * kneeAge(age))
	) {
		const r = gearTrait(pid, "knee-legs");
		gear.knee = {
			legs: gear.tights
				? other(gear.tights.legs as "R" | "L")
				: r < 0.55
					? "RL"
					: r < 0.78
						? "R"
						: "L",
			color:
				s < 2000
					? gearTrait(pid, "knee-color") < 0.8
						? WHITE
						: INK_DARK
					: color(),
		};
	}

	if (hurt) {
		hurtGear(gear, pid, s, hurt, color);
	}

	// The stripe down the side of his shoes: his uniform's color, or black
	// or white, whichever shows on them.
	const accents = [kit.trim, INK_DARK, WHITE].filter(
		(c) => contrast(c, gear.shoe) > 0.25,
	);
	gear.accent =
		kit.shoeStripe ??
		accents[Math.floor(gearTrait(pid, "accent") * accents.length)] ??
		WHITE;
	return [gear, color];
};

// WHAT HE WEARS FOR AN INJURY, put on with the rest: playing through one, or
// back from one this season (see HURT_ODDS) - a sleeve on the knee, tights
// down the leg of a pulled muscle, tape round a wrist, a sleeve over an
// elbow, and so on, on the side of him it was to.
const HURT_PIECES = [
	"sleeve",
	"wrist",
	"tights",
	"knee",
	"calf",
	"tee",
	"elbow",
	"tape",
	"ankle",
	"mask",
	"goggles",
] as const;
const hurtGear = (
	gear: Gear,
	pid: number,
	s: number,
	hurt: readonly Hurt[],
	color: () => string,
) => {
	for (const h of hurt) {
		const odds = HURT_ODDS[h.part];
		const r = gearTrait(pid, `hurt|${h.n}`);
		const wears =
			h.now ||
			(h.ago === 0
				? r < odds + (1 - odds) * Math.min(1, h.games / 30)
				: h.ago === 1
					? (h.part === "knee" || h.part === "ankle") &&
						h.games >= 25 &&
						r < NEXT_SEASON
					: h.part === "eye" && gearTrait(pid, "goggles-kept") < GOGGLES_KEPT);
		if (!wears) {
			continue;
		}
		const side = gearTrait(pid, `hurt-side|${h.n}`) < 0.5 ? "R" : "L";
		const covered = gear.tights?.legs === "RL" || gear.tights?.legs === side;
		switch (h.part) {
			case "knee":
				if (!covered) {
					gear.knee = {
						legs: withSide(gear.knee?.legs, side),
						color: gear.knee?.color ?? (s < 2000 ? WHITE : color()),
					};
				}
				break;
			case "thigh":
				if (s >= 2006 && !covered) {
					gear.tights = {
						legs: withSide(gear.tights?.legs, side),
						color: gear.tights?.color ?? color(),
					};
					// (No sleeve on a knee under them.)
					if (gear.knee?.legs === side || gear.tights.legs === "RL") {
						delete gear.knee;
					} else if (gear.knee?.legs === "RL") {
						gear.knee = { ...gear.knee, legs: other(side) };
					}
				}
				break;
			case "calf":
				if (s >= CALF_SLEEVES_FROM && !covered) {
					gear.calf = {
						legs: withSide(gear.calf?.legs, side),
						color: gear.calf?.color ?? color(),
					};
				}
				break;
			case "ankle":
				gear.ankle = {
					legs: withSide(gear.ankle?.legs, side),
					color: gear.sock === INK_DARK ? INK_DARK : WHITE,
				};
				break;
			case "wrist":
				// (Tape: white.)
				gear.wrist = {
					arms: withSide(gear.wrist?.arms, side),
					color: gear.wrist?.color ?? WHITE,
				};
				break;
			case "hand":
				gear.tape = {
					hands: withSide(gear.tape?.hands, side),
					fingers: tapeFingers(pid),
				};
				break;
			case "elbow":
				if (s >= 2001) {
					// (Over the elbow: to his biceps.)
					gear.sleeve = {
						arms: withSide(gear.sleeve?.arms, side),
						color: gear.sleeve?.color ?? color(),
						elbow: false,
					};
				} else {
					gear.elbow = {
						arms: withSide(gear.elbow?.arms, side),
						color: gearTrait(pid, "knee-color") < 0.8 ? WHITE : INK_DARK,
					};
				}
				break;
			case "arm":
				// (A torn biceps, a broken arm: a sleeve the length of it, once
				// there were sleeves.)
				if (s >= 2001) {
					gear.sleeve = {
						arms: withSide(gear.sleeve?.arms, side),
						color: gear.sleeve?.color ?? color(),
						elbow: false,
					};
				}
				break;
			case "shoulder":
				if (s >= 2008) {
					gear.tee ??= color();
				}
				break;
			case "nose":
				gear.mask = maskOf(pid, s);
				break;
			case "eye":
				gear.goggles = true;
				break;
		}
	}
};

const other = (side: "R" | "L"): "R" | "L" => (side === "R" ? "L" : "R");

// Stripes round the top of his socks, two or three, as picked: in his
// team's color, as stripes were, if none was picked (the first of its colors
// that shows on his socks); the middle one of three in a color that shows
// on the others and on his socks, if none was.
const stripesFor = (
	n: 2 | 3,
	color: string | undefined,
	middle: string | undefined,
	sock: string,
	team: readonly string[],
	kit: Kit,
): string[] => {
	const a =
		color ??
		[team[0]!, team[1]!, INK_DARK].find((c) => contrast(c, sock) > 0.15) ??
		INK_DARK;
	if (n === 2) {
		return [a, a];
	}
	const b =
		middle ??
		[kit.numberEdge, INK_DARK, WHITE].find(
			(c) => contrast(c, a) > 0.15 && contrast(c, sock) > 0.15,
		) ??
		a;
	return [a, b, a];
};

// The pieces someone picked, over his own: a piece picked is worn as picked,
// one picked as none taken off, the rest left as they were.
const pickedGear = (
	auto: Gear,
	pid: number,
	kit: Kit,
	colors: readonly [string, string, string] | undefined,
	picks: PlayerGear,
	shoe: GearShoe | undefined,
	// The color of his own gear, for a piece picked with none.
	own: () => string,
	lefty: boolean,
	season: number | undefined,
): Gear => {
	// (No colors of the team's to go by: the uniform's own.)
	const team = colors ?? ([kit.trim, kit.number, kit.numberEdge] as const);
	const hex = (c: Parameters<typeof gearHex>[0] | undefined) =>
		c === undefined ? own() : gearHex(c, team);
	const gear: Gear = { ...auto };
	if (picks.sleeve === null) {
		delete gear.sleeve;
	} else if (picks.sleeve) {
		const shoot = lefty ? "L" : "R";
		const arm = picks.sleeve.arm;
		gear.sleeve = {
			arms: arm === "both" ? "RL" : arm === "shoot" ? shoot : other(shoot),
			color: hex(picks.sleeve.color),
			elbow: picks.sleeve.length === "forearm",
			...(picks.sleeve.length === "upper" ? { upper: true as const } : {}),
		};
	}
	if (picks.wrist === null) {
		delete gear.wrist;
	} else if (picks.wrist) {
		gear.wrist = {
			arms: picks.wrist.arms,
			color: hex(picks.wrist.color),
			...(picks.wrist.width ? { width: picks.wrist.width } : {}),
		};
	}
	if (picks.tights === null) {
		delete gear.tights;
	} else if (picks.tights) {
		gear.tights = {
			legs: picks.tights.legs,
			color: hex(picks.tights.color),
			...(picks.tights.length ? { length: picks.tights.length } : {}),
		};
	}
	if (picks.knee === null) {
		delete gear.knee;
	} else if (picks.knee) {
		gear.knee = {
			legs: picks.knee.legs,
			color: hex(picks.knee.color),
			...(picks.knee.style ? { style: picks.knee.style } : {}),
		};
	}
	if (picks.sock) {
		gear.sock = hex(picks.sock);
	}
	if (picks.sockTop) {
		if (picks.sockTop === "crew") {
			delete gear.sockTop;
		} else {
			gear.sockTop = SOCK_TOP[picks.sockTop];
		}
	}
	if (picks.sockStripes === null) {
		delete gear.sockStripes;
	} else if (picks.sockStripes) {
		const { n, color, middle } = picks.sockStripes;
		gear.sockStripes = stripesFor(
			n,
			color && hex(color),
			middle && hex(middle),
			gear.sock,
			team,
			kit,
		);
	}
	if (picks.calf === null) {
		delete gear.calf;
	} else if (picks.calf) {
		gear.calf = { legs: picks.calf.legs, color: hex(picks.calf.color) };
	}
	if (picks.tee === null) {
		delete gear.tee;
	} else if (picks.tee) {
		gear.tee = picks.tee === UNIFORM ? own() : hex(picks.tee);
	}
	if (picks.cut) {
		// Canvas picked over leather (his own shoes, not his team's): white
		// or black canvas on a canvas sole, as his own canvas ones would be;
		// leather picked over canvas: on a white sole.
		if (
			!shoe &&
			!kit.teamShoes &&
			(picks.cut === "canvas") !== (auto.cut === "canvas")
		) {
			if (picks.cut === "canvas") {
				gear.shoe = gear.shoe === INK_DARK ? INK_DARK : SHOE_WHITE;
				gear.sole = SOLE_CANVAS;
				delete gear.shoeArt;
			} else {
				gear.sole = WHITE;
			}
		}
		if (picks.cut === "mid") {
			delete gear.cut;
		} else {
			gear.cut = picks.cut;
		}
	}
	if (picks.elbow === null) {
		delete gear.elbow;
	} else if (picks.elbow) {
		gear.elbow = { arms: picks.elbow.arms, color: hex(picks.elbow.color) };
	}
	if (picks.tape === null) {
		delete gear.tape;
	} else if (picks.tape) {
		gear.tape = {
			hands: picks.tape.hands,
			fingers: picks.tape.fingers ?? tapeFingers(pid),
			...(picks.tape.color ? { color: hex(picks.tape.color) } : {}),
		};
	}
	if (picks.ankle === null) {
		delete gear.ankle;
	} else if (picks.ankle) {
		gear.ankle = { legs: picks.ankle.legs, color: hex(picks.ankle.color) };
	}
	if (picks.goggles === true) {
		gear.goggles = true;
	} else if (picks.goggles === false) {
		delete gear.goggles;
	}
	if (picks.mask === false) {
		delete gear.mask;
	} else if (picks.mask) {
		gear.mask = picks.mask === true ? maskOf(pid, season) : picks.mask;
	}
	if (shoe) {
		gear.shoe = hex(shoe.color);
		gear.sole = hex(shoe.sole);
		gear.accent = hex(shoe.stripe);
		// (Their own picture, or none: not one from under them.)
		const art = shoeArtOf(shoe.art);
		if (art) {
			gear.shoeArt = art;
		} else {
			delete gear.shoeArt;
		}
	}
	return gear;
};

// The shoes picked for him tonight: his road pair on the road, if he has
// one.
const shoePick = (
	picks: PlayerGear | undefined,
	road: boolean | undefined,
): GearShoe | undefined => (road && picks?.shoeRoad) || picks?.shoe;
