// A PLAYER'S OWN GEAR, AS SOMEONE SET IT (Customize Player, Gear).
//
// Every player has gear of his own from the start, worked out the same way
// on every device from who he is and the season (see court3d figure.ts
// gearFor), and not saved. Once somebody changes any of it, all he has on is
// saved, here (`whole`), and stays as it is: a piece left out he doesn't
// wear, but for an injury; one set to null he never does. (Saved before
// `whole`: the pieces picked alone, each over his own; one left out his own.)
//
// What goes with the uniform still goes with it: the color of a piece that
// has none of its own, his socks' color and stripes, his team's shoes.
//
// Colors are kept as roles - his team's three colors, black, white - so they
// follow him to a new team and onto any uniform; or a color of its own. A
// piece with no color is in the color of his gear that night, to go with the
// uniform.
//
// Each game's replay keeps the gear of that night (see ReplayLooks), so an
// edit never changes a game already played.

import type { Hurt } from "./hurtGear.ts";
import type { JerseySkinIds } from "./types.ts";

export const GEAR_ROLES = [
	"team1",
	"team2",
	"team3",
	"black",
	"white",
] as const;
export type GearRole = (typeof GEAR_ROLES)[number];
export type GearColor = GearRole | `#${string}`;
export const UNIFORM = "uniform";

// How far down tights come: to his ankle, the middle of his calf, just
// under his knee - or compression shorts, a little of them showing under his
// shorts. (Not said: to his ankle.)
export const TIGHTS_LENGTHS = ["full", "three", "knee", "shorts"] as const;
export type TightsLength = (typeof TIGHTS_LENGTHS)[number];
// How wide a wristband is: thin, a terrycloth one (not said), or long up his
// forearm.
export const WRIST_WIDTHS = ["thin", "wide", "long"] as const;
export type WristWidth = (typeof WRIST_WIDTHS)[number];

// What is on a knee: a thin sleeve (not said), a sleeve with a pad over the
// kneecap, a brace hinged at each side, an old pad round the kneecap alone.
export const KNEE_STYLES = ["sleeve", "padded", "brace", "pad"] as const;
export type KneeStyle = (typeof KNEE_STYLES)[number];

// Which arm or leg: right, left, both.
export type GearSide = "R" | "L" | "RL";
export const GEAR_SIDES: readonly GearSide[] = ["R", "L", "RL"];

export const MASK_KINDS = ["clear", "black"] as const;
export type MaskKind = (typeof MASK_KINDS)[number];

export type PlayerGear = {
	// All he has on, not a few pieces of it (see above).
	whole?: true;
	// A sleeve on his shooting arm (whichever hand he shoots with), the other
	// arm, or both: wrist to biceps, wrist to elbow, or elbow to shoulder.
	sleeve?: {
		arm: "shoot" | "other" | "both";
		length: "full" | "forearm" | "upper";
		color?: GearColor;
	} | null;
	// (Its width: see WRIST_WIDTHS.)
	wrist?: { arms: GearSide; color?: GearColor; width?: WristWidth } | null;
	// (How far down: see TIGHTS_LENGTHS.)
	tights?: {
		legs: GearSide;
		color?: GearColor;
		length?: TightsLength;
	} | null;
	// (Which kind: see KNEE_STYLES.)
	knee?: { legs: GearSide; color?: GearColor; style?: KneeStyle } | null;
	sock?: GearColor;
	// How high his socks come (see SOCK_HEIGHTS), and stripes round their
	// top: two of a color, or three with the middle one of its own color
	// (no color: his team's, one that shows on his socks; no middle color:
	// one that shows on the others).
	sockTop?: SockHeight;
	sockStripes?: SockStripes | null;
	// A sleeve on a calf, knee to ankle.
	calf?: { legs: GearSide; color?: GearColor } | null;
	// A T-shirt under his jersey, its sleeves showing (UNIFORM: the color his
	// gear is that night).
	tee?: GearColor | typeof UNIFORM | null;
	// His shoes - and a second pair for the road, if he has one (`shoe` then
	// worn at home only) - and their cut.
	shoe?: GearShoe;
	shoeRoad?: GearShoe;
	cut?: ShoeCutPick;
	// A pad on an elbow, tape round the fingers of a hand, a brace on an
	// ankle.
	elbow?: { arms: GearSide; color?: GearColor } | null;
	// (Which fingers: bits, first finger 1 to little finger 8, thumb 16 - not
	// said, his own; no color: white.)
	tape?: { hands: GearSide; fingers?: number; color?: GearColor } | null;
	ankle?: { legs: GearSide; color?: GearColor } | null;
	// A mask over his nose, clear or black (true: whichever is his own),
	// goggles (false: none, whatever he has hurt).
	mask?: boolean | MaskKind;
	goggles?: boolean;
	// How long his shorts are, whatever the season's (see SHORTS_LENGTHS).
	shorts?: ShortsLength;
	// The hand he shoots, dribbles and finishes with - not said, about one
	// man in ten a left-hander (see court3d lefty.ts). Not a piece he wears,
	// but kept with them: picked in the same place, kept the same ways.
	hand?: Hand;
	// The makers' and the league's marks on his gear, as they were that season:
	// a sheet of them (a link: see court3d/gearMarks.ts). Real Team Info's,
	// never picked.
	marks?: string;
	// Whose each piece of his gear is, where that is picked: its maker's mark (a
	// link: see realGear.ts GearBrands), or none on it (null) - a piece not said,
	// as it was that season.
	brands?: Partial<Record<BrandedPiece, string | null>>;
};

// The pieces a maker's mark is on.
export const BRANDED_PIECES = [
	"band",
	"sleeve",
	"wrist",
	"elbow",
	"tights",
	"knee",
	"calf",
	"sock",
	"ankle",
] as const;
export type BrandedPiece = (typeof BRANDED_PIECES)[number];

export const HANDS = ["R", "L"] as const;
export type Hand = (typeof HANDS)[number];

// The pieces saved for him, his hand left out: what Team Gear's reset takes
// away and Copy from copies (his hand stays his own).
export const piecesOf = (
	gear: PlayerGear | undefined,
): PlayerGear | undefined => {
	if (gear === undefined) {
		return undefined;
	}
	const { hand: _hand, ...pieces } = gear;
	return Object.keys(pieces).length > 0 ? pieces : undefined;
};

// Where his shorts come down to: short (the seventies and eighties), to
// mid-thigh, to just above the knee (today's), to the knee (the 2000s) -
// the lengths themselves: court3d shortsEra.ts SHORTS_HEM.
export const SHORTS_LENGTHS = ["short", "mid", "above", "knee"] as const;
export type ShortsLength = (typeof SHORTS_LENGTHS)[number];

export type SockStripes = {
	n: 2 | 3;
	color?: GearColor;
	middle?: GearColor;
};

// How high socks come: low on the ankle, a crew sock, to mid-calf, pulled up
// long, to under the knee (the heights themselves: court3d gearEra.ts
// SOCK_TOP).
export const SOCK_HEIGHTS = ["low", "crew", "mid", "long", "high"] as const;
export type SockHeight = (typeof SOCK_HEIGHTS)[number];

// The cut of a shoe: under the ankle bone, at it, over it, an old canvas
// high-top.
export const SHOE_CUTS = ["low", "mid", "high", "canvas"] as const;
export type ShoeCutPick = (typeof SHOE_CUTS)[number];

// `art`: a real shoe's picture painted over them (a link, or "pic:<id>" - a
// picture kept in the league), its colors standing in where it can't be.
export type GearShoe = {
	color: GearColor;
	sole: GearColor;
	stripe: GearColor;
	art?: string;
};

// (The same black and white as in the gear worked out for him.)
export const GEAR_BLACK = "#1b1b20";
export const GEAR_WHITE = "#f4f1ea";

const HEX = /^#[\da-f]{6}$/i;

// A piece's color: one that can be, none said (null: his gear's own color),
// or one that can't (undefined: the piece is dropped).
const pieceColor = (raw: unknown): GearColor | null | undefined =>
	raw === undefined ? null : colorOf(raw);

const colorOf = (raw: unknown): GearColor | undefined => {
	if (typeof raw !== "string") {
		return undefined;
	}
	if ((GEAR_ROLES as readonly string[]).includes(raw)) {
		return raw as GearRole;
	}
	return HEX.test(raw) ? (raw.toLowerCase() as GearColor) : undefined;
};

// (A picture: a link, or one kept in the league.)
const ART = /^(?:https?:\/\/\S{1,2000}|pic:[\w-]{1,100})$/;
const LINK = /^https?:\/\/\S{1,2000}$/;

const sideOf = (raw: unknown): GearSide | undefined =>
	GEAR_SIDES.includes(raw as GearSide) ? (raw as GearSide) : undefined;

const isObject = (raw: unknown): raw is Record<string, unknown> =>
	typeof raw === "object" && raw !== null && !Array.isArray(raw);

// Sock stripes, or none (null) - or, not stripes, nothing (undefined).
const stripesOf = (raw: unknown): SockStripes | null | undefined => {
	if (raw === null) {
		return null;
	}
	if (!isObject(raw)) {
		return undefined;
	}
	const { n } = raw;
	const color = pieceColor(raw.color);
	const middle = pieceColor(raw.middle);
	if ((n !== 2 && n !== 3) || color === undefined || middle === undefined) {
		return undefined;
	}
	return {
		n,
		...(color ? { color } : {}),
		...(middle && n === 3 ? { middle } : {}),
	};
};

// Kept to what it can be: anything else - an unknown key, a value no option
// has, a color that is not one - dropped; nothing left, nothing at all. Run
// on whatever comes from a form, a league file or another device.
export const cleanPlayerGear = (raw: unknown): PlayerGear | undefined => {
	if (!isObject(raw)) {
		return undefined;
	}
	const out: PlayerGear = {};
	if (raw.whole === true) {
		out.whole = true;
	}

	if (raw.sleeve === null) {
		out.sleeve = null;
	} else if (isObject(raw.sleeve)) {
		const { arm, length } = raw.sleeve;
		const color = pieceColor(raw.sleeve.color);
		if (
			(arm === "shoot" || arm === "other" || arm === "both") &&
			(length === "full" || length === "forearm" || length === "upper") &&
			color !== undefined
		) {
			out.sleeve = { arm, length, ...(color ? { color } : {}) };
		}
	}

	for (const key of ["wrist", "elbow"] as const) {
		const v = raw[key];
		if (v === null) {
			out[key] = null;
		} else if (isObject(v)) {
			const arms = sideOf(v.arms);
			const color = pieceColor(v.color);
			if (arms && color !== undefined) {
				out[key] = { arms, ...(color ? { color } : {}) };
				if (
					key === "wrist" &&
					(WRIST_WIDTHS as readonly unknown[]).includes(v.width)
				) {
					out.wrist!.width = v.width as WristWidth;
				}
			}
		}
	}

	if (raw.tape === null) {
		out.tape = null;
	} else if (isObject(raw.tape)) {
		const hands = sideOf(raw.tape.hands);
		const color = pieceColor(raw.tape.color);
		const fingers = raw.tape.fingers;
		if (hands && color !== undefined) {
			out.tape = {
				hands,
				...(typeof fingers === "number" &&
				Number.isInteger(fingers) &&
				fingers > 0 &&
				fingers < 32
					? { fingers }
					: {}),
				...(color ? { color } : {}),
			};
		}
	}

	if (raw.tee === null) {
		out.tee = null;
	} else {
		const tee = raw.tee === UNIFORM ? UNIFORM : colorOf(raw.tee);
		if (tee) {
			out.tee = tee;
		}
	}

	if ((SOCK_HEIGHTS as readonly unknown[]).includes(raw.sockTop)) {
		out.sockTop = raw.sockTop as SockHeight;
	}
	const stripes = stripesOf(raw.sockStripes);
	if (stripes !== undefined) {
		out.sockStripes = stripes;
	}
	if ((SHOE_CUTS as readonly unknown[]).includes(raw.cut)) {
		out.cut = raw.cut as ShoeCutPick;
	}
	if ((SHORTS_LENGTHS as readonly unknown[]).includes(raw.shorts)) {
		out.shorts = raw.shorts as ShortsLength;
	}
	if ((HANDS as readonly unknown[]).includes(raw.hand)) {
		out.hand = raw.hand as Hand;
	}
	if (typeof raw.marks === "string" && LINK.test(raw.marks)) {
		out.marks = raw.marks;
	}
	if (isObject(raw.brands)) {
		const brands: PlayerGear["brands"] = {};
		for (const piece of BRANDED_PIECES) {
			const mark = raw.brands[piece];
			if (mark === null || (typeof mark === "string" && LINK.test(mark))) {
				brands[piece] = mark;
			}
		}
		if (Object.keys(brands).length > 0) {
			out.brands = brands;
		}
	}
	if (typeof raw.goggles === "boolean") {
		out.goggles = raw.goggles;
	}
	if (
		typeof raw.mask === "boolean" ||
		(MASK_KINDS as readonly unknown[]).includes(raw.mask)
	) {
		out.mask = raw.mask as boolean | MaskKind;
	}

	for (const key of ["tights", "knee", "calf", "ankle"] as const) {
		const v = raw[key];
		if (v === null) {
			out[key] = null;
		} else if (isObject(v)) {
			const legs = sideOf(v.legs);
			const color = pieceColor(v.color);
			if (legs && color !== undefined) {
				out[key] = { legs, ...(color ? { color } : {}) };
				if (
					key === "tights" &&
					(TIGHTS_LENGTHS as readonly unknown[]).includes(v.length)
				) {
					out.tights!.length = v.length as TightsLength;
				}
				if (
					key === "knee" &&
					(KNEE_STYLES as readonly unknown[]).includes(v.style)
				) {
					out.knee!.style = v.style as KneeStyle;
				}
			}
		}
	}

	const sock = colorOf(raw.sock);
	if (sock) {
		out.sock = sock;
	}

	for (const key of ["shoe", "shoeRoad"] as const) {
		const v = raw[key];
		if (isObject(v)) {
			const color = colorOf(v.color);
			const sole = colorOf(v.sole);
			const stripe = colorOf(v.stripe);
			if (color && sole && stripe) {
				const art = v.art;
				out[key] = {
					color,
					sole,
					stripe,
					...(typeof art === "string" && ART.test(art) ? { art } : {}),
				};
			}
		}
	}

	return Object.keys(out).length > 0 ? out : undefined;
};

// A TEAM'S OWN GEAR (Team Gear): what everybody on it wears with its home
// uniform, and with its road one - the color of their sleeves, tights and
// bands, their socks, their shoes - where it is set; what is not is each
// player's own, by the season. A player's own picks still win.
export type TeamGearSet = {
	gear?: GearColor;
	sock?: GearColor;
	// Stripes round the top of their socks, or none (null).
	sockStripes?: SockStripes | null;
	shoe?: { color: GearColor; sole: GearColor; stripe: GearColor };
};
export type TeamGear = { home?: TeamGearSet; road?: TeamGearSet };

// The team a player is shown in with his gear (Customize Player): its colors,
// the jersey it has made its own, its uniforms drawn from pictures, and its
// Team Gear.
export type GearTeam = {
	colors: [string, string, string];
	jersey?: string;
	jerseySkins?: JerseySkinIds;
	gear?: TeamGear;
	region: string;
	name: string;
};

// And in a season before this one: the team he played for then, his number
// then, and what the real man wore then (see realShoes.ts, realGear.ts).
export type GearSeason = {
	team?: GearTeam;
	jerseyNumber?: string;
	realShoe?: string;
	realGear?: PlayerGear;
	// What he had been hurt lately.
	hurt?: Hurt[];
};

// A player whose gear can be copied: it, and - not all of it saved - what the
// rest of it is worked out from.
export type GearFrom = {
	pid: number;
	name: string;
	gear: PlayerGear;
	age?: number;
	realShoe?: string;
	realGear?: PlayerGear;
};

export const cleanTeamGear = (raw: unknown): TeamGear | undefined => {
	if (!isObject(raw)) {
		return undefined;
	}
	const out: TeamGear = {};
	for (const side of ["home", "road"] as const) {
		const v = raw[side];
		if (!isObject(v)) {
			continue;
		}
		const set: TeamGearSet = {};
		const gear = colorOf(v.gear);
		if (gear) {
			set.gear = gear;
		}
		const sock = colorOf(v.sock);
		if (sock) {
			set.sock = sock;
		}
		const stripes = stripesOf(v.sockStripes);
		if (stripes !== undefined) {
			set.sockStripes = stripes;
		}
		if (isObject(v.shoe)) {
			const color = colorOf(v.shoe.color);
			const sole = colorOf(v.shoe.sole);
			const stripe = colorOf(v.shoe.stripe);
			if (color && sole && stripe) {
				set.shoe = { color, sole, stripe };
			}
		}
		if (Object.keys(set).length > 0) {
			out[side] = set;
		}
	}
	return Object.keys(out).length > 0 ? out : undefined;
};

// A color as drawn, his team's colors standing in for the roles.
export const gearHex = (
	c: GearColor,
	teamColors: readonly [string, string, string],
): string => {
	switch (c) {
		case "team1":
			return teamColors[0];
		case "team2":
			return teamColors[1];
		case "team3":
			return teamColors[2];
		case "black":
			return GEAR_BLACK;
		case "white":
			return GEAR_WHITE;
		default:
			return c;
	}
};
