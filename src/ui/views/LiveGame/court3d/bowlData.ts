import { atPanAm } from "./panAm.ts";
import { atKohl } from "./kohl.ts";
import { atMackey } from "./mackey.ts";
import { atRupp } from "./rupp.ts";
import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";
import { raisedBarn } from "./here.ts";
import { collegeArenaTier } from "../../../../common/collegeArenas.ts";
import type { SchoolArena } from "../../../../common/types.ts";
import { type BowlChunk, chunkBowl } from "./bowlChunks.ts";
import { type Camera, MAIN_RIG } from "./camera.ts";
import { farFloor } from "./farFloor.ts";
import type { OwnFloor } from "./floorAround.ts";
import { COURT_H, COURT_W, type HungClock } from "./geometry.ts";
import {
	type DownLight,
	downLight,
	FLOOR_ON_TV,
	type HouseLight,
	houseLight,
	STANDS_ON_TV,
} from "./standsLight.ts";
import { type NearRow, nearRowsOf } from "./nearRows.ts";
import type { BoardStyle, BuildingBoard } from "./gpu/scoreboard.ts";

// THE BOWL OF THE BUILDING, BUILT IN BLENDER (see tools/court3d-arena/
// bowl.py, EXPORT): the lower bowl's rows, its aisles and tunnels, the two
// rings of suites with a ribbon board along each, the upper deck, the
// catwalk and the roof - the far side and both ends, as the game's cameras
// see them - each point of it with the light it gets on a game night baked
// in (Cycles), and every seat in it with the light a fan sat there gets.
// Drawn on the graphics card (see bowlGl.ts), the fans in its seats.
//
// The file, little-endian:
//   header: "BOWL", version, points, opaque indices, see-through indices,
//     seats (u32 each); feet per unit of position, of uv, the brightest
//     light (f32 each); bytes an index (u32)
//   anchors: how many (u32), then each (f32) - see ANCHORS
//   version 2: how many numbers (u32), then the near side's share of the
//     opaque indices, the see-through ones and the seats (u32 each): the
//     last of each (see Bowl near)
//   points: x, y, z (i16 each, in units), padded to 4 bytes
//           u, v (u16 each)
//           light r, g, b (u8 each: the square root of its share of the
//             brightest) and its material (u8: see BOWL_MATERIALS)
//           version 2: its place on the lightmap (bowl-light.webp), u, v
//             (u16 each; 65535 on none of it)
//   indices: triangles, the opaque first then the see-through, padded to 4
//   seats: x, y, z of the pan (i16 each, in units) and the way it faces
//          (i16: its angle, -32767..32767 for -pi..pi)
//          light r, g, b (u8 each, as the points') and its deck (u8: see
//          SEAT_DECKS)
//   version 2, the seat as modeled: its corners and triangles (u32 each),
//     each corner along the row, out toward the floor and up from the pan
//     (f32 each, feet), each its light over the seat's (u8, 255 for twice
//     it) padded to 4, the triangles (u16 each) padded to 4

// The materials, by number (as bowl.py's GAME_MATS has them).
export const BOWL_MATERIALS = [
	"concrete",
	"tread",
	"riser",
	"black",
	"fascia",
	"seat",
	"suiteWall",
	"suiteFloor",
	"suiteCeil",
	"suiteLight",
	"mullion",
	"glass",
	"rail",
	"floor",
	"apron",
	"stepLight",
	"tunnelLight",
	"concourse",
	"tunnelWall",
	"roof",
	"steel",
	"fixture",
	"portal",
	"banner0",
	"banner1",
	"ribbon",
	"wall",
	"tunnelFloor",
	"suiteAccent",
	"counter",
	"counterTop",
	"tv",
	"exitSign",
	// (The roof's underside where a building has it - see arenas.py CEILING.)
	"ceiling",
	// (A real building's own: see arenas.py BOXES and TOP.)
	"boxFront",
	"column",
	"green",
	"pilaster",
	"slats",
	"tanEdge",
	"leather",
	// (The Kohl Center's: grey block walls, the boxes' white panels and the
	// home school's color in them, the aluminium rails behind the baskets.)
	"brick",
	"panel",
	"trim",
	"alum",
	// (Mackey's: the floor round the court out to the stands, and its
	// steps in light concrete.)
	"slab",
	"treadL",
	"riserL",
	"concreteL",
	// (Cameron Indoor's: its oak, the floor's maple out to the walls, the
	// plaster walls and the cream steel frames.)
	"wood",
	"woodDark",
	"woodLight",
	"plaster",
	"cream",
	// (Cleveland's: the gold walls of its ways in.)
	"gold",
	// (Madison Square Garden's: the bars of colored light between its suites.)
	"glowWarm",
	"glowCool",
	// (Crypto.com Arena's: the lit branches round its lounge.)
	"glowGold",
	// (Little Caesars Arena's: its ceiling's meshes, lit blue from over them.)
	"louvre",
	// (Barclays Center's: the light along its terraces' steps.)
	"glowWhite",
] as const;
export type BowlMaterial = (typeof BOWL_MATERIALS)[number];
export const SEAT_DECKS = ["lower", "balcony", "upper"] as const;

// Where things are in it (feet), as bowl.py writes them.
const ANCHORS = [
	// The front of the stands all round: a rectangle round the floor,
	// rounded at the corners.
	"x0",
	"x1",
	"y0",
	"y1",
	"corner",
	// How far back from it the balconies' fronts are - the ribbon boards
	// along them, the bottom and top of each.
	"balcony",
	"ribbon1Bottom",
	"ribbon1Top",
	"ribbon2Bottom",
	"ribbon2Top",
	// The upper deck's front and top row, how far back its top row is, the
	// roof, the catwalk.
	"upperFront",
	"upperTop",
	"upperBack",
	"roof",
	"catwalk",
	// How many feet round a ribbon its u goes from 0 to 1 over (0: a bowl
	// from before it was by the feet, its u already the picture's).
	"ribbonRound",
	// How round each side's front is, its radius - an oval's, its ends' the
	// corners' (0: a bowl of straight sides).
	"sideRound",
	// How far behind the front its banners hang (0: over the upper deck's
	// front rows).
	"bannersBack",
	// Where the banners hang over an end instead (its x), and along how
	// much of it, middle to the floor's (none: over the far side first).
	"bannersEnd",
	"bannersLong",
	// (And how high, where that is lower than over the far side.)
	"bannersEndZ",
	// (Where the retired numbers hang, on a pipe of their own across, the
	// titles on the first - 0: all of them on the first, then the far side.)
	"bannersNext",
	// (How round that end's pipe is, its radius: it curves along the ends of
	// the building, the other end's the same - 0: straight.)
	"bannersRound",
	// The far side's pipe's own height, where it isn't up by the catwalk (0: it
	// is). With one over an end as well: the titles there, the retired numbers
	// here.
	"bannersZ",
	// Whether the retired numbers hang over the near side, the titles alone over
	// the far (1), or both over the far (0).
	"bannersNear",
	// (How high the retired numbers' own pipe across is, where that isn't as
	// high as the titles'.)
	"bannersNextZ",
	// How much of the far side they hang along, in a hall whose end walls are
	// nearer than a big building's 150 ft (0: that).
	"bannersFar",
	// How far toward the near side the middle of the titles' run over an end is,
	// and of the retired numbers' toward the far one: either side of a board there
	// (0: both over the middle).
	"bannersAside",
] as const;
export type BowlAnchors = Record<(typeof ANCHORS)[number], number>;

// How round the court's own floor is at its corners, laid in this bowl: as
// round as the stands' front - unless the stands' ends are back past the
// floor's (a real building's floor seats behind the baskets - see bowl.py
// FLOOR SEATS), the bowl's own floor out to them.
export const bowlEndsBack = (
	bowl: Bowl | undefined,
	floorX0: number,
): boolean => !!bowl && bowl.anchors.x0 < floorX0 - 0.5;
export const floorCorner = (bowl: Bowl | undefined, floorX0: number): number =>
	!bowl || bowlEndsBack(bowl, floorX0) ? 0 : bowl.anchors.corner;

export type Bowl = {
	points: number;
	// Feet a unit of position.
	unit: number;
	pos: Int16Array;
	uv: Uint16Array;
	// Light and material, four bytes a point.
	lightMat: Uint8Array;
	// Its place on the lightmap, u and v a point (65535: on none), if the
	// light is baked into one too (see LIGHT_URL).
	lm?: Uint16Array;
	index: Uint16Array | Uint32Array;
	opaque: number;
	clear: number;
	seats: number;
	// x, y, z, angle a seat.
	seat: Int16Array;
	// Light and deck, four bytes a seat.
	seatLight: Uint8Array;
	// The seat as modeled (if it is): its corners, x, y, z each; their light
	// over the seat's (a byte each, 255 for twice it); its triangles.
	seatModel?: { pos: Float32Array; shade: Uint8Array; index: Uint16Array };
	// The light a byte of 255 stands for.
	brightest: number;
	// How much of it there is on a game night (see standsLight.ts).
	house: HouseLight;
	// And down by the floor, and on it.
	down: DownLight;
	// How many of the opaque indices, the see-through ones and the seats
	// are the near side's - past the near sideline's stands' front, the
	// last of each.
	near: { opaque: number; clear: number; seats: number };
	// Whether there is the room behind the scorer's table for the second row
	// of people at work there (see farFloor.ts).
	secondRow: boolean;
	// The near side's front rows (see nearRows.ts).
	rows: NearRow[];
	anchors: BowlAnchors;
	// Its opaque triangles and its seats in pieces round and up it, in their
	// order (see bowlChunks.ts): to draw only those in sight.
	chunks: BowlChunk[];
	// Which real building it is (see ARENA_BOWLS; none, the made-up one),
	// and where its lightmap is.
	key?: string;
	light?: string;
	// (The home team's bench the left one there: see homeBenchLeft.)
	homeLeft?: boolean;
};

// Where each part of the file is, and what is said of it at its start.
const bowlParts = (buf: ArrayBuffer) => {
	const dv = new DataView(buf);
	const magic = String.fromCharCode(
		dv.getUint8(0),
		dv.getUint8(1),
		dv.getUint8(2),
		dv.getUint8(3),
	);
	const version = dv.getUint32(4, true);
	if (magic !== "BOWL" || (version !== 1 && version !== 2)) {
		throw new Error("not a bowl");
	}
	const points = dv.getUint32(8, true);
	const opaque = dv.getUint32(12, true);
	const clear = dv.getUint32(16, true);
	const seats = dv.getUint32(20, true);
	const unit = dv.getFloat32(24, true);
	const brightest = dv.getFloat32(32, true);
	const indexBytes = dv.getUint32(36, true);
	let at = 40;
	const nAnchors = dv.getUint32(at, true);
	at += 4;
	const anchors = {} as BowlAnchors;
	ANCHORS.forEach((name, i) => {
		anchors[name] = i < nAnchors ? dv.getFloat32(at + i * 4, true) : 0;
	});
	at += nAnchors * 4;
	const near = { opaque: 0, clear: 0, seats: 0 };
	if (version === 2) {
		const n = dv.getUint32(at, true);
		const part = (i: number) =>
			i < n ? dv.getUint32(at + 4 + i * 4, true) : 0;
		near.opaque = part(0);
		near.clear = part(1);
		near.seats = part(2);
		at += 4 + n * 4;
	}
	const pad4 = (n: number) => Math.ceil(n / 4) * 4;
	const next = (bytes: number) => {
		const from = at;
		at += pad4(bytes);
		return from;
	};
	const nIdx = opaque + clear;
	return {
		dv,
		version,
		points,
		opaque,
		clear,
		seats,
		unit,
		brightest,
		indexBytes,
		anchors,
		near,
		pad4,
		posAt: next(points * 6),
		uvAt: next(points * 4),
		lightMatAt: next(points * 4),
		lmAt: version === 2 ? next(points * 4) : undefined,
		indexAt: next(nIdx * indexBytes),
		nIdx,
		seatAt: next(seats * 8),
		seatLightAt: next(seats * 4),
		end: at,
	};
};
// (Its rows along the far sideline as they are round the game's own.)
const seatsIn = (
	buf: ArrayBuffer,
	{ unit, seats, seatAt, seatLightAt }: ReturnType<typeof bowlParts>,
) =>
	farFloor({
		unit,
		seats,
		seat: new Int16Array(buf.slice(seatAt, seatAt + seats * 8)),
		seatLight: new Uint8Array(buf.slice(seatLightAt, seatLightAt + seats * 4)),
	});

export const parseBowl = (buf: ArrayBuffer): Bowl => {
	const parts = bowlParts(buf);
	const {
		dv,
		version,
		points,
		opaque,
		clear,
		unit,
		brightest,
		anchors,
		near,
		pad4,
		posAt,
		uvAt,
		lightMatAt,
		lmAt,
		indexAt,
		nIdx,
	} = parts;
	// (Copied out: an Int16Array has to start on an even byte, and the rest
	// on a fourth.)
	const pos = new Int16Array(buf.slice(posAt, posAt + points * 6));
	const uv = new Uint16Array(buf.slice(uvAt, uvAt + points * 4));
	const lightMat = new Uint8Array(
		buf.slice(lightMatAt, lightMatAt + points * 4),
	);
	const lm =
		lmAt === undefined
			? undefined
			: new Uint16Array(buf.slice(lmAt, lmAt + points * 4));
	const index =
		parts.indexBytes === 4
			? new Uint32Array(buf.slice(indexAt, indexAt + nIdx * 4))
			: new Uint16Array(buf.slice(indexAt, indexAt + nIdx * 2));
	let at = parts.end;
	let seatModel: Bowl["seatModel"];
	if (version === 2) {
		const n = dv.getUint32(at, true);
		const ni = dv.getUint32(at + 4, true);
		at += 8;
		const pos = new Float32Array(buf.slice(at, at + n * 12));
		at += n * 12;
		const shade = new Uint8Array(buf.slice(at, at + n));
		at += pad4(n);
		const index = new Uint16Array(buf.slice(at, at + ni * 2));
		seatModel = { pos, shade, index };
	}
	const bowl = {
		points,
		unit,
		pos,
		uv,
		lightMat,
		lm,
		index,
		opaque,
		clear,
		...seatsIn(buf, parts),
		seatModel,
		brightest,
		house: [1, 1] as const,
		down: downLight(undefined),
		near,
		rows: [] as NearRow[],
		anchors,
	};
	bowl.rows = nearRowsOf(bowl);
	// (The game's own camera is up over a low one's roof: that is in pieces of
	// its own.)
	const roofFrom = overCeiling(MAIN_RIG.high, ceilingOver(bowl))
		? anchors.catwalk
		: undefined;
	return { ...bowl, chunks: chunkBowl({ ...bowl, roofFrom }) };
};

// Fetched once a visit (bump the v when bowl.py's export is run again: the
// browser keeps the old one otherwise).
const URL = "/img/arena/bowl.bin?v=7";
export const TONE_URL = "/img/arena/bowl-tone.png?v=1";
// The light of the stands and the suites as a picture (the square root of
// its share of the brightest, as the points'), sharper than the points'.
export const LIGHT_URL = "/img/arena/bowl-light.webp?v=3";

// The Boston Garden's paint, as it changed: grey walls and white fronts in its
// first pictures (arenas.py _BGN_PAINT), cream ones with the red seats, gold at
// the end.
const GARDEN = {
	tread: "#55524c",
	slab: "#5c564d",
	plaster: "#e4e2da",
	column: "#b9b4a6",
	steel: "#aeb0ad",
	ceiling: "#33312c",
	woodLight: "#7d5c3a",
};
// (The court laid on a plywood floor that runs on out to the rink's boards.)
const GARDEN_FLOOR = { side: 4.5, end: 6.5, color: "#c39a66" };
const GARDEN_47 = {
	...GARDEN,
	cream: "#d6d3ca",
	brick: "#5d5c59",
	concreteL: "#6a675f",
};
const GARDEN_70 = {
	...GARDEN,
	cream: "#cdc5ae",
	brick: "#8d877a",
	concreteL: "#716c62",
};
const GARDEN_84 = {
	...GARDEN,
	cream: "#c9a34a",
	brick: "#a88a45",
	concreteL: "#6f685c",
};
// Chicago Stadium's (see tools/court3d-arena/arenas.py): its floor red round the
// court, all the way out to the rink's boards.
const STADIUM = {
	plaster: "#d8d2bd",
	cream: "#d9d6cd",
	panel: "#77777a",
	column: "#c9c6bd",
	slab: "#4d3b39",
	boxFront: "#a85c4d",
	counter: "#3d3331",
	tunnelWall: "#26242a",
	steel: "#8d8f7c",
	ceiling: "#3b3a38",
	wood: "#6b2320",
	woodLight: "#6c2e2d",
	gold: "#d6a72a",
};
const STADIUM_FLOOR = { side: 5, end: 7, color: "#6c2e2d" };
// The Forum's (see tools/court3d-arena/arenas.py): dark steps between its gold
// and its orange seats, a grey curtain all round behind them.
const FORUM = {
	plaster: "#77726c",
	cream: "#cfccc6",
	column: "#6c6d72",
	pilaster: "#8f8d8b",
	slab: "#5a5552",
	tread: "#3a3130",
	boxFront: "#8a4a2b",
	tunnelWall: "#26242a",
	tanEdge: "#8d7c5a",
	steel: "#b9bcc2",
	ceiling: "#151517",
	woodLight: "#552c24",
	woodDark: "#3a3226",
};
const FORUM_FLOOR = { side: 6, end: 8, color: "#552c24" };
// (By each of the short names a league may have the Lakers under.)
const lakersFrom = (from: number, to: number) =>
	["LAL", "LA", "LAE"].map((abbrev) => ({
		abbrev,
		region: "Los Angeles",
		from,
		to,
	}));

// The Spectrum's: cream fronts and columns, concrete between, a dull gold
// ceiling, red rails, a blue floor round the court.
const SPECTRUM = {
	cream: "#d8cfb8",
	plaster: "#b3a78e",
	column: "#c9bfa6",
	slab: "#a79c86",
	tread: "#67605a",
	tunnelWall: "#2b2828",
	woodLight: "#5f6f86",
	steel: "#c4b997",
	ceiling: "#8d8468",
};
const SPECTRUM_FLOOR = { side: 6, end: 8, color: "#5f6f86" };

// The Oakland Coliseum Arena's: bare concrete, yellow rails and doors, a roof
// on ribs of it.
const OAKLAND = {
	cream: "#a79c8e",
	pilaster: "#8d8275",
	plaster: "#1f1d1e",
	boxFront: "#b98a1e",
	leather: "#a8321c",
	green: "#5f7a4a",
	gold: "#c4952f",
	tanEdge: "#8f8576",
	wood: "#5b4334",
	woodDark: "#4a2f20",
	woodLight: "#8b8378",
	tread: "#6b5546",
	slab: "#6f655a",
	tunnelWall: "#4c4640",
	steel: "#8b8174",
	ceiling: "#4a443c",
};
const OAKLAND_FLOOR = { side: 6, end: 8, color: "#8b8378" };
// The same hall's after it was rebuilt: dark concrete, stone-colored fronts.
const ORACLE = {
	panel: "#8f8474",
	cream: "#4f463b",
	plaster: "#26231f",
	slab: "#5d584f",
	riserL: "#4b4740",
	suiteWall: "#a58c68",
	suiteAccent: "#6e2420",
	woodDark: "#2b2219",
	tanEdge: "#8f8576",
	tunnelWall: "#4c4640",
	steel: "#8b8174",
	ceiling: "#4a443c",
};
// (By each of the short names a league may have the Warriors under.)
const warriorsFrom = (from: number, to: number) =>
	["GSW", "GS"].map((abbrev) => ({
		abbrev,
		region: "Golden State",
		from,
		to,
	}));

// The Palace of Auburn Hills: pale concrete and plaster, dark blue ways out
// under its upper level, warm walls in its suites.
const PALACE = {
	cream: "#a9a294",
	plaster: "#8f897d",
	slab: "#8a857b",
	tread: "#77726a",
	riser: "#55524d",
	boxFront: "#1c2540",
	suiteWall: "#8f7f66",
	tunnelWall: "#35322f",
	steel: "#8d8a80",
	ceiling: "#5b574f",
};
const PALACE_FLOOR = { side: 6, end: 9, color: "#9b9d92" };
// Arco Arena: pale concrete and plaster, dark blue trusses under a white roof,
// wood in its suites.
const ARCO = {
	cream: "#aeaca4",
	plaster: "#8f8d86",
	slab: "#85837c",
	tread: "#6f6d67",
	riser: "#4a4a4c",
	boxFront: "#20305c",
	suiteWall: "#8f6238",
	tunnelWall: "#4b4a48",
	steel: "#425689",
	// (The lower stand: plywood between its rows, its steps' edges yellow.)
	gold: "#c3b246",
	woodLight: "#a58448",
	ceiling: "#a3a29e",
};
const ARCO_FLOOR = { side: 6, end: 8, color: "#8f8d86" };
// KeyArena: pale concrete, a tan wall behind its last rows, tan steel under
// pale panels.
const KEYARENA = {
	cream: "#b3a78c",
	plaster: "#77726a",
	slab: "#8b867a",
	concreteL: "#8d897c",
	tread: "#5b5853",
	riser: "#3c3a39",
	green: "#1b463a",
	trim: "#1b463a",
	boxFront: "#2c2e31",
	suiteWall: "#9a7448",
	tunnelWall: "#77684f",
	steel: "#a3a4a0",
	slats: "#a8a083",
	ceiling: "#97958c",
};
const KEYARENA_FLOOR = { side: 6, end: 8, color: "#6d675c" };
// The Coliseum before it: bare concrete under a tan roof of tiles.
const SEATTLE_COLISEUM = {
	cream: "#c9c3b2",
	plaster: "#a39c8b",
	slab: "#8f8a7d",
	concreteL: "#a8a193",
	tread: "#77726a",
	riser: "#5d5954",
	trim: "#8a2a1c",
	tunnelWall: "#3a3735",
	steel: "#b9b8b0",
	ceiling: "#b5ab92",
};
const SEATTLE_COLISEUM_FLOOR = { side: 6, end: 8, color: "#8d8a82" };
// Memorial Coliseum: grey concrete, blue and red discs with its sections' numbers.
const MEMORIAL = {
	pilaster: "#a39e94",
	panel: "#77736c",
	plaster: "#232326",
	cream: "#b5afa3",
	concreteL: "#c9c6bf",
	tread: "#8a857b",
	slab: "#7d786f",
	trim: "#23467f",
	leather: "#b8452e",
	tunnelWall: "#4c4a47",
	steel: "#55504b",
	ceiling: "#1c1a19",
};
const MEMORIAL_FLOOR = { side: 6, end: 8, color: "#77736b" };
// Reunion Arena: pale walls, dark concrete, its fronts blue, then green.
const REUNION = {
	pilaster: "#1f3b86",
	boxFront: "#2a3f63",
	trim: "#27519c",
	cream: "#c4bfae",
	plaster: "#8d897d",
	concreteL: "#8f8c83",
	tread: "#7d7b73",
	riser: "#6a685f",
	slab: "#7d817b",
	gold: "#b9b19a",
	green: "#1d3b35",
	tunnelWall: "#5a4a42",
	steel: "#4d5053",
	ceiling: "#2a2c2e",
};
const REUNION_GREEN = {
	...REUNION,
	pilaster: "#1d3a37",
	boxFront: "#2f5552",
	trim: "#24413d",
};
const REUNION_FLOOR = { side: 6, end: 8, color: "#7d817b" };
// Market Square Arena: its round wall dark, lit blue in its last years.
const MARKET = {
	pilaster: "#3a3e47",
	boxFront: "#8f2f22",
	trim: "#b9b4a6",
	leather: "#7a4a38",
	cream: "#c9b391",
	tread: "#7f776c",
	riser: "#6d665d",
	slab: "#8b8477",
	steps: "#948c7e",
	tunnelWall: "#4c443c",
	steel: "#55585c",
	ceiling: "#33363a",
};
const MARKET_BLUE = {
	...MARKET,
	pilaster: "#7389ad",
	boxFront: "#242c4a",
	trim: "#2a3150",
};
const MARKET_FLOOR = { side: 6, end: 8, color: "#8b8477" };
// The Summit: cream fronts, white boards round the floor as for hockey.
const SUMMIT = {
	cream: "#c6bd9c",
	plaster: "#a39a80",
	pilaster: "#57524a",
	panel: "#dbd9d1",
	gold: "#c79f33",
	trim: "#2c55ab",
	tread: "#6f6a62",
	riser: "#5d5952",
	slab: "#7f7c74",
	concreteL: "#4a4c40",
	tunnelWall: "#262426",
	steel: "#494c50",
	ceiling: "#2a2c2f",
};
const CHARLOTTE_COLISEUM = {
	cream: "#c9bfae",
	plaster: "#b0a896",
	panel: "#e4e2da",
	gold: "#d8b04a",
	trim: "#16786f",
	tread: "#6b675f",
	riser: "#504d48",
	slab: "#8f8778",
	concreteL: "#9a917e",
	tunnelWall: "#1a1a1c",
	steel: "#a38f66",
	ceiling: "#2a2724",
};
const CHARLOTTE_COLISEUM_FLOOR = { side: 8, end: 8, color: "#706a5f" };
const MIAMI_ARENA = {
	plaster: "#b9afa9",
	concreteL: "#9b958c",
	trim: "#10443f",
	tread: "#66645f",
	riser: "#4b4a48",
	slab: "#77736c",
	tunnelWall: "#17181b",
	steel: "#4a4c50",
	ceiling: "#1d1e22",
};
const MIAMI_ARENA_FLOOR = { side: 8, end: 8, color: "#6f6b65" };
const MCNICHOLS = {
	cream: "#c9c1ab",
	plaster: "#a29b8c",
	panel: "#dedcd4",
	trim: "#8c2a1e",
	leather: "#5b4a3e",
	suiteWall: "#5d5044",
	tread: "#6c6861",
	riser: "#5a5751",
	slab: "#7d7a72",
	concreteL: "#8d887c",
	tunnelWall: "#262426",
	steel: "#707173",
	ceiling: "#3c3b39",
};
const MCNICHOLS_FLOOR = { side: 8, end: 8, color: "#7f7d77" };
const SALT_PALACE = {
	trim: "#d9cfb8",
	plaster: "#cfc4ae",
	cream: "#b29c6f",
	// (The drum's underside, lit blue off the floor round the court.)
	gold: "#d9c07b",
	leather: "#232026",
	boxFront: "#8a2620",
	tread: "#8f8878",
	riser: "#6a6458",
	slab: "#7d7666",
	tunnelWall: "#3a3734",
	steel: "#4a4845",
	ceiling: "#b7a475",
};
const SALT_PALACE_FLOOR = { side: 8, end: 8, color: "#7d7666" };
const HEMISFAIR = {
	trim: "#d8d3c6",
	plaster: "#c9c7c0",
	cream: "#8d8b86",
	gold: "#39406a",
	leather: "#4a3a52",
	boxFront: "#8a2620",
	brick: "#9c5a62",
	tread: "#77746e",
	riser: "#5b5854",
	slab: "#7d7a73",
	tunnelWall: "#3a3734",
	steel: "#4a4845",
	ceiling: "#a39d90",
};
const HEMISFAIR_FLOOR = { side: 8, end: 8, color: "#7f7d77" };
const COMPAQ = { ...SUMMIT, concreteL: "#9a8d62" };
const SUMMIT_FLOOR = { side: 6, end: 8, color: "#8a8983" };
const MECCA = {
	cream: "#cdc5b0",
	plaster: "#bfb296",
	pilaster: "#3b3c3a",
	panel: "#8c8778",
	gold: "#bdb196",
	trim: "#2b5cab",
	tread: "#4b4640",
	riser: "#4b4640",
	slab: "#83807a",
	concreteL: "#6a675f",
	tunnelWall: "#232326",
	woodLight: "#b98d58",
	woodDark: "#33261c",
	steel: "#33363a",
	ceiling: "#857c64",
};
const RICHFIELD = {
	cream: "#d2c08e",
	plaster: "#857b6c",
	panel: "#e4e2dc",
	gold: "#b39156",
	trim: "#8c8272",
	leather: "#a34a1c",
	suiteWall: "#6e6252",
	tread: "#5a5750",
	riser: "#4d4a45",
	slab: "#77736a",
	concreteL: "#4c4f50",
	tunnelWall: "#cfc9ba",
	steel: "#2e2f33",
	ceiling: "#3a3734",
};
const cavsFrom = (from: number, to: number) => [
	{ abbrev: "CLE", region: "Cleveland", from, to },
];
const SUNS = {
	cream: "#b7ae9f",
	plaster: "#d6cfbd",
	panel: "#e6e3da",
	gold: "#8f8677",
	trim: "#d8d3c6",
	wood: "#b98236",
	tread: "#6d6a64",
	riser: "#4c4a47",
	slab: "#8b887f",
	concreteL: "#cbc7bb",
	tunnelWall: "#2f4a50",
	steel: "#6d6b67",
	ceiling: "#c3b9a6",
	slats: "#d8cfb8",
	boxFront: "#a8261f",
};
const SUNS_FLOOR = { side: 8, end: 8, color: "#8b887f" };
const sunsFrom = (from: number, to: number) => [
	{ abbrev: "PHO", region: "Phoenix", from, to },
	{ abbrev: "PHX", region: "Phoenix", from, to },
];
const OMNI = {
	cream: "#e2dfd6",
	plaster: "#a49e88",
	panel: "#f0eee8",
	gold: "#c8b820",
	trim: "#a81f28",
	tread: "#55534f",
	riserL: "#5f5e59",
	slab: "#4b4b49",
	tunnelWall: "#2c2f36",
	steel: "#a19679",
	ceiling: "#b3a992",
};
const OMNI_FLOOR = { side: 8, end: 8, color: "#3b3b3d" };
const omniFrom = (from: number, to: number) => [
	{ abbrev: "ATL", region: "Atlanta", from, to },
];
const CAPITAL_CENTRE = {
	cream: "#d3b384",
	plaster: "#a9a59b",
	boxFront: "#26439a",
	leather: "#b3261c",
	panel: "#e4e4e0",
	trim: "#8f8a80",
	suiteWall: "#3a3532",
	tunnelWall: "#1d2231",
	tread: "#5b5a58",
	riser: "#45454a",
	slab: "#77736a",
	concreteL: "#85827a",
	steel: "#25282e",
	ceiling: "#3b4350",
};
const bulletsFrom = (from: number, to: number) => [
	...(from <= 1974
		? [{ abbrev: "CAP", region: "Capital", from: 1974, to: 1974 }]
		: []),
	{ abbrev: "WSB", region: "Washington", from, to },
	{ abbrev: "WAS", region: "Washington", from, to },
];
const MECCA_FLOOR = { side: 6, end: 8, color: "#8a8983" };
const bucksFrom = (from: number, to: number) => [
	{ abbrev: "MIL", region: "Milwaukee", from, to },
];
const nuggetsFrom = (from: number, to: number) => [
	{ abbrev: "DEN", region: "Denver", from, to },
	{ abbrev: "DNN", region: "Denver", from, to },
];
const spursFrom = (from: number, to: number) => [
	{ abbrev: "SAS", region: "San Antonio", from, to },
];
const rocketsFrom = (from: number, to: number) => [
	{ abbrev: "HOU", region: "Houston", from, to },
];
const pacersFrom = (from: number, to: number) => [
	{ abbrev: "IND", region: "Indiana", from, to },
];
const mavericksFrom = (from: number, to: number) => [
	{ abbrev: "DAL", region: "Dallas", from, to },
];
const blazersFrom = (from: number, to: number) => [
	{ abbrev: "POR", region: "Portland", from, to },
];
const sonicsFrom = (from: number, to: number) => [
	{ abbrev: "SEA", region: "Seattle", from, to },
];
const kingsFrom = (from: number, to: number) => [
	{ abbrev: "SAC", region: "Sacramento", from, to },
];
const pistonsFrom = (from: number, to: number) => [
	{ abbrev: "DET", region: "Detroit", from, to },
];

// THE REAL BUILDINGS (bowl.py ARENA=<key>, see tools/court3d-arena/
// arenas.py): each its own bowl and lightmap, bowl-<key>.bin and
// bowl-<key>-light.webp - for the team that plays there, from the season it
// opened, and in the seasons before that too, unless an older one of its own
// is built (see ownArena: `from` is always the season it really opened).
// Every other home team plays in the first one built (DEFAULT_ARENA) until
// its own is; the made-up one is what's left if it won't load.
// Which bench: the left one or the right, as seen on TV.
type HomeBench = "left" | "right";
export type OldFronts = "lit" | `#${string}`;
type ArenaBowl = {
	v: number;
	// (to: the last season there, of a team that has moved out.)
	homes: { abbrev: string; region: string; from: number; to?: number }[];
	// What in it is another color than the same thing is in the rest (as
	// arenas.py has them for its bake: see bowlGl.ts ALBEDO).
	colors?: Partial<Record<BowlMaterial, string>>;
	// The board over its court, where it has its own.
	board?: BuildingBoard;
	// Which bench is the home team's, as seen on TV (this season's games'
	// film: the one the same colors sit at whoever visits).
	homeBench: HomeBench;
	// Where the court ends and the building's own floor goes on, where that is
	// another color (see floorAround.ts).
	floor?: OwnFloor;
	// The same building as another here, in other years: that one's files,
	// painted as it was then.
	file?: string;
	// From before there were screens: every board in it a painted sign, up all
	// game long; no computers on the scorer's table; none of the sponsors that
	// came later.
	old?: true;
	// The front of an old one's balcony, where it isn't painted signs all along:
	// bare, this color - or signs lit from within. (A newer one's, from before it
	// had a screen along it: bare too.)
	fronts?: OldFronts;
};
export const ARENA_BOWLS: Record<string, ArenaBowl> = {
	// TD Garden (opened for 1995-96).
	garden: {
		v: 7,
		homeBench: "left",
		homes: [{ abbrev: "BOS", region: "Boston", from: 1996 }],
	},
	// Boston Garden (from the league's first season to 1994-95; torn down since),
	// off its photos of the 1950s, 1964, 1971 and 1995. As it was until 1969:
	// clocks and dials over center court, one row fewer along its balconies.
	// (Nothing but black and white pictures of it: how light each thing is is
	// theirs, the seats' brown a guess.)
	bostonGarden47: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: [{ abbrev: "BOS", region: "Boston", from: 1947, to: 1969 }],
		colors: GARDEN_47,
		floor: GARDEN_FLOOR,
		board: "dials",
	},
	// From 1969-70: a row hung out in front of the balcony all along each side,
	// signs along it, a board of digits.
	bostonGarden: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: [{ abbrev: "BOS", region: "Boston", from: 1970, to: 1983 }],
		colors: GARDEN_70,
		floor: GARDEN_FLOOR,
		board: "funnel",
	},
	// And as it ended, its lower seats and walls gold. (When they were painted
	// isn't known: between 1975's pictures and 1995's.)
	bostonGarden84: {
		v: 1,
		file: "bostonGarden",
		homeBench: "left",
		old: true,
		homes: [{ abbrev: "BOS", region: "Boston", from: 1984, to: 1995 }],
		colors: GARDEN_84,
		floor: GARDEN_FLOOR,
		board: "funnel",
	},
	// Cleveland's, as rebuilt for 2019-20.
	cleveland: {
		v: 3,
		homeBench: "left",
		homes: [{ abbrev: "CLE", region: "Cleveland", from: 2020 }],
		colors: {
			plaster: "#8d8169",
			cream: "#9a8f7a",
			brick: "#5a3b2e",
			panel: "#c3c9c6",
			wood: "#6e4728",
			woodLight: "#8a5c34",
			woodDark: "#2a211d",
			// (Its decks of light concrete.)
			slab: "#7c7a74",
			riserL: "#938f86",
			concreteL: "#aaa59b",
		},
		board: "lean",
	},
	// Charlotte's, as its bowl was rebuilt for 2025-26.
	charlotte: {
		v: 4,
		homeBench: "left",
		homes: [
			{ abbrev: "CHA", region: "Charlotte", from: 2026 },
			// (The Hornets of 1989-2002, by the game's name and Team Info's.)
			{ abbrev: "CHQ", region: "Charlotte", from: 2026 },
			{ abbrev: "CHH", region: "Charlotte", from: 2026 },
		],
		colors: {
			plaster: "#2e2e33",
			panel: "#d9dbdc",
			woodDark: "#2a211d",
			slab: "#424246",
			riserL: "#6b6a6a",
			concreteL: "#8b8985",
			suiteWall: "#d6c19c",
		},
		board: "comb",
	},
	// Madison Square Garden, as rebuilt for 2013-14.
	newyork: {
		v: 3,
		homeBench: "left",
		homes: [
			{ abbrev: "NYK", region: "New York", from: 2014 },
			{ abbrev: "NYC", region: "New York", from: 2014 },
		],
		colors: {
			panel: "#a5836f",
			slab: "#5f5851",
			riserL: "#4b4640",
			concreteL: "#8f785a",
			suiteWall: "#8f5a34",
			woodLight: "#bd9279",
			woodDark: "#2a211d",
			ceiling: "#82665a",
			brick: "#86725f",
			cream: "#cbbfa8",
		},
		board: "drum",
	},
	// The Forum in Inglewood (from the last day of 1967 to the spring of 1999; the
	// Great Western Forum from December 1988; without basketball since), off its
	// photos of 1974, 1986, 1987 and the 1990s, most of them of the 1990s. The
	// building stayed as it was; the board over center court did not: a bowed face
	// of bulbs, four signs hung over it by 1986 (when they were first there no
	// picture says), one of eight sides with pictures from 1991-92 on.
	// (Nothing in color of its seats before the 1980s: they are taken to have been
	// gold and orange all along.)
	forum68: {
		v: 1,
		file: "forum",
		homeBench: "right",
		old: true,
		homes: lakersFrom(1968, 1984),
		colors: FORUM,
		floor: FORUM_FLOOR,
		board: "arch",
	},
	forum85: {
		v: 1,
		file: "forum",
		homeBench: "right",
		old: true,
		homes: lakersFrom(1985, 1991),
		colors: FORUM,
		floor: FORUM_FLOOR,
		board: "archSigns",
	},
	forum: {
		v: 1,
		homeBench: "right",
		old: true,
		homes: lakersFrom(1992, 1999),
		colors: FORUM,
		floor: FORUM_FLOOR,
		board: "octagon",
	},
	// Crypto.com Arena (opened for 1999-2000; its ribbon boards are 2022's, its
	// center board 2024's) - the Clippers' too, until they built their own.
	losangeles: {
		v: 3,
		homeBench: "left",
		homes: [
			{ abbrev: "LAL", region: "Los Angeles", from: 2000 },
			{ abbrev: "LA", region: "Los Angeles", from: 2000 },
			{ abbrev: "LAE", region: "Los Angeles", from: 2000 },
			{ abbrev: "LAC", region: "Los Angeles", from: 2000, to: 2024 },
		],
		colors: {
			plaster: "#77757a",
			panel: "#c9c6bf",
			column: "#8d8a84",
			suiteWall: "#5a4a3c",
			slab: "#4c4a4c",
			riserL: "#3c3b3d",
			concreteL: "#8a8782",
			woodDark: "#2a211d",
		},
		board: "round",
	},
	// The Oakland-Alameda County Coliseum Arena (the Warriors' from the fall of
	// 1971 to 1996), off its photos of 1966 and stills of 1980 to 1994. A bare
	// front all round between its two levels.
	oaklandColiseum: {
		v: 1,
		homeBench: "right",
		old: true,
		homes: warriorsFrom(1972, 1993),
		colors: OAKLAND,
		floor: OAKLAND_FLOOR,
		// (Bare concrete: this much darker, a screen adds its own glow.)
		fronts: "#1c140c",
		board: "saucer",
	},
	// Lit signs along the front (first seen in the 1994 playoffs).
	oaklandColiseum94: {
		v: 1,
		file: "oaklandColiseum",
		homeBench: "right",
		old: true,
		homes: warriorsFrom(1994, 1996),
		colors: OAKLAND,
		floor: OAKLAND_FLOOR,
		fronts: "lit",
		board: "saucer",
	},
	// Its walls and roof round all new stands (1997 to 2019; Oracle Arena from
	// the fall of 2006; the team was in San Jose for 1996-97), off its photos of
	// 2006 to 2019.
	oracleArena98: {
		v: 1,
		file: "oracleArena",
		homeBench: "left",
		homes: warriorsFrom(1998, 2012),
		colors: ORACLE,
		floor: { side: 5, end: 10, color: "#55585c" },
		board: "diadem",
	},
	// The big board, and screens at the corners.
	oracleArena: {
		v: 1,
		homeBench: "left",
		homes: warriorsFrom(2013, 2019),
		colors: ORACLE,
		board: "goblet",
	},
	// Chase Center (opened for 2019-20).
	goldenstate: {
		v: 2,
		homeBench: "left",
		homes: [
			{ abbrev: "GSW", region: "Golden State", from: 2020 },
			{ abbrev: "GS", region: "Golden State", from: 2020 },
			{ abbrev: "SF", region: "San Francisco", from: 2020 },
		],
		colors: {
			plaster: "#504e52",
			panel: "#b9ab97",
			column: "#8b8078",
			suiteWall: "#5d5048",
			slab: "#8d8c8a",
			riserL: "#7f7e7c",
			concreteL: "#a3a19d",
			wood: "#5e4138",
			woodLight: "#8d7363",
			woodDark: "#2a211d",
		},
		board: "bay",
	},
	// Kaseya Center (opened for 1999-2000 as American Airlines Arena; its
	// boards are 2024's).
	miami: {
		v: 2,
		homeBench: "right",
		homes: [{ abbrev: "MIA", region: "Miami", from: 2000 }],
		colors: {
			plaster: "#8f887c",
			panel: "#a49d90",
			column: "#5b4636",
			suiteWall: "#5a4a3c",
			slab: "#7f7a70",
			riserL: "#6f6a62",
			concreteL: "#97928a",
		},
		board: "rings",
	},
	// Xfinity Mobile Arena (opened in 1996 as the CoreStates Center, the Wells
	// Fargo Center for most of its years).
	// The Spectrum (the 76ers' from the fall of 1967 to 1996; torn down since),
	// off its photos of 1967 to 1996. As it opened: two levels, a bare front
	// between them, white-rimmed board.
	spectrum68: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: [{ abbrev: "PHI", region: "Philadelphia", from: 1968, to: 1972 }],
		colors: SPECTRUM,
		floor: SPECTRUM_FLOOR,
		fronts: "#d8cfb8",
		board: "rim",
	},
	// From the fall of 1972: a third level hung over the back of the second.
	spectrum73: {
		v: 1,
		file: "spectrum",
		homeBench: "left",
		old: true,
		homes: [{ abbrev: "PHI", region: "Philadelphia", from: 1973, to: 1982 }],
		colors: SPECTRUM,
		floor: SPECTRUM_FLOOR,
		fronts: "#d8cfb8",
		board: "rim",
	},
	// Lit signs all along the front (first seen in the 1983 Finals).
	spectrum83: {
		v: 1,
		file: "spectrum",
		homeBench: "left",
		old: true,
		homes: [{ abbrev: "PHI", region: "Philadelphia", from: 1983, to: 1986 }],
		colors: SPECTRUM,
		floor: SPECTRUM_FLOOR,
		fronts: "lit",
		board: "rim",
	},
	// The board with big pictures.
	spectrum: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: [{ abbrev: "PHI", region: "Philadelphia", from: 1987, to: 1996 }],
		colors: SPECTRUM,
		floor: SPECTRUM_FLOOR,
		fronts: "lit",
		board: "vision",
	},
	philadelphia: {
		v: 2,
		homeBench: "left",
		homes: [{ abbrev: "PHI", region: "Philadelphia", from: 1997 }],
		colors: {
			plaster: "#77757a",
			panel: "#d9d6d0",
			column: "#6f6d70",
			suiteWall: "#4d4846",
			slab: "#bdb9b0",
			riserL: "#9b9995",
			concreteL: "#b9b7b1",
		},
		board: "bow",
	},
	// Chicago Stadium (the Stags' all their four seasons, the Bulls' from their
	// second to 1993-94; torn down since), off its photos of 1930 to 1994, most of
	// them of the late 1980s. The building stayed as it was; the board over center
	// court did not: dials till 1975, bulbs on a red face, colored lamps.
	// (Nothing in color of it before 1968: its seats are taken to have been red
	// all along.)
	chicagoStadium47: {
		v: 1,
		file: "chicagoStadium",
		homeBench: "left",
		old: true,
		homes: [
			{ abbrev: "CHS", region: "Chicago", from: 1947, to: 1950 },
			{ abbrev: "CHI", region: "Chicago", from: 1968, to: 1975 },
		],
		colors: STADIUM,
		floor: STADIUM_FLOOR,
		board: "timer",
	},
	chicagoStadium76: {
		v: 1,
		file: "chicagoStadium",
		homeBench: "left",
		old: true,
		homes: [{ abbrev: "CHI", region: "Chicago", from: 1976, to: 1985 }],
		colors: STADIUM,
		floor: STADIUM_FLOOR,
		board: "keystone",
	},
	chicagoStadium: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: [{ abbrev: "CHI", region: "Chicago", from: 1986, to: 1994 }],
		colors: STADIUM,
		floor: STADIUM_FLOOR,
		board: "matrix",
	},
	// The United Center (opened for 1994-95; its center board is 2019's, its
	// top level 2025's).
	chicago: {
		v: 2,
		homeBench: "right",
		homes: [{ abbrev: "CHI", region: "Chicago", from: 1995 }],
		colors: {
			plaster: "#9c8a73",
			panel: "#ddd8d2",
			column: "#cfcac2",
			suiteWall: "#a58c6c",
			slab: "#857d72",
			riserL: "#766b5f",
			concreteL: "#958976",
			cream: "#a08d75",
			woodDark: "#2a211d",
		},
		board: "loop",
	},
	dallas: {
		v: 2,
		homeBench: "left",
		homes: [{ abbrev: "DAL", region: "Dallas", from: 2002 }],
		colors: {
			plaster: "#b3b1ab",
			panel: "#bfbdb6",
			column: "#a3a099",
			suiteWall: "#8a7458",
			slab: "#8f8d88",
			riserL: "#6e6c69",
			concreteL: "#6b6965",
			steel: "#1d2a27",
			ceiling: "#a6a6a3",
		},
		board: "skirt",
	},
	// Ball Arena (opened for 1999-2000 as the Pepsi Center; its center board is
	// 2013's).
	denver: {
		v: 2,
		homeBench: "left",
		homes: [
			{ abbrev: "DEN", region: "Denver", from: 2000 },
			{ abbrev: "DNN", region: "Denver", from: 2000 },
		],
		colors: {
			plaster: "#575759",
			panel: "#6c6b69",
			column: "#5d5a56",
			suiteWall: "#6e5a45",
			slab: "#66645f",
			riserL: "#4a4946",
			concreteL: "#74726c",
			cream: "#77736c",
		},
		board: "wedge",
	},
	// Mortgage Matchup Center (opened in 1992 as America West Arena), as it was
	// rebuilt in 2020.
	phoenix: {
		v: 2,
		homeBench: "left",
		homes: [
			{ abbrev: "PHX", region: "Phoenix", from: 1993 },
			{ abbrev: "PHO", region: "Phoenix", from: 1993 },
		],
		colors: {
			plaster: "#45454b",
			panel: "#8f8a81",
			column: "#a59c8a",
			suiteWall: "#b09d7e",
			slab: "#8d8c89",
			riserL: "#5b5a58",
			concreteL: "#74665e",
			woodDark: "#4b2318",
			steel: "#2a2147",
		},
		board: "quad",
	},
	sanantonio: {
		v: 3,
		homeBench: "left",
		homes: [
			{ abbrev: "SAS", region: "San Antonio", from: 2003 },
			// (The random players teams' own.)
			{ abbrev: "SA", region: "San Antonio", from: 2003 },
		],
		colors: {
			plaster: "#8f8b84",
			panel: "#c9c7c2",
			trim: "#8f9396",
			column: "#b9b5ac",
			suiteWall: "#a58a66",
			slab: "#77746f",
			riserL: "#4f4d4a",
			concreteL: "#63605c",
			brick: "#4b3a33",
			steel: "#26282c",
			ceiling: "#74767b",
		},
		board: "tilt",
	},
	// Scotiabank Arena (opened in February 1999 as the Air Canada Centre; its
	// center board is 2015's).
	toronto: {
		v: 2,
		homeBench: "left",
		homes: [{ abbrev: "TOR", region: "Toronto", from: 1999 }],
		colors: {
			plaster: "#2b2c31",
			panel: "#4d4e54",
			column: "#5a564f",
			suiteWall: "#b7a27f",
			slab: "#7f7c75",
			riserL: "#5d5a56",
			concreteL: "#6f6b64",
			cream: "#b7ad98",
			tanEdge: "#b9bbbd",
			steel: "#6f7573",
		},
		board: "belt",
	},
	// Fiserv Forum (opened for 2018-19).
	milwaukee: {
		v: 2,
		homeBench: "right",
		homes: [{ abbrev: "MIL", region: "Milwaukee", from: 2019 }],
		colors: {
			plaster: "#6f6b66",
			panel: "#98958f",
			column: "#77736d",
			suiteWall: "#6e5a45",
			slab: "#5f5d59",
			riserL: "#4a4946",
			concreteL: "#85827b",
			cream: "#8b877f",
		},
		board: "flare",
	},
	oklahomacity: {
		v: 2,
		homeBench: "right",
		homes: [
			{ abbrev: "OKC", region: "Oklahoma City", from: 2003 },
			// (New Orleans's two seasons here.)
			{ abbrev: "NOK", region: "New Orleans/Oklahoma City", from: 2006 },
		],
		colors: {
			plaster: "#c4c5c4",
			panel: "#35618f",
			trim: "#8f9396",
			column: "#35618f",
			suiteWall: "#b99a6a",
			slab: "#7d7c79",
			riserL: "#4a4a4b",
			concreteL: "#8a8986",
			cream: "#a9a8a4",
			woodLight: "#b08e62",
			boxFront: "#6a2320",
			brick: "#4b3a33",
			steel: "#3a3c42",
			ceiling: "#5f6167",
		},
		board: "wrap",
	},
	// Toyota Center (opened in October 2003; its center board is 2024's).
	houston: {
		v: 2,
		homeBench: "left",
		homes: [{ abbrev: "HOU", region: "Houston", from: 2004 }],
		colors: {
			plaster: "#3a3c41",
			panel: "#a3a5a6",
			column: "#c4c5c4",
			suiteWall: "#978a78",
			slab: "#7b7974",
			riserL: "#6a6864",
			concreteL: "#a09d95",
			cream: "#cbc1b0",
			tanEdge: "#dcdcd8",
			steel: "#59626a",
			ceiling: "#b5ae9f",
		},
		board: "sweep",
	},
	minnesota: {
		v: 2,
		homeBench: "right",
		homes: [
			{ abbrev: "MIN", region: "Minnesota", from: 1991 },
			// (The random players teams'.)
			{ abbrev: "MIN", region: "Minneapolis", from: 1991 },
		],
		colors: {
			plaster: "#8f8d88",
			panel: "#6f6d69",
			trim: "#27508c",
			column: "#8d8c8a",
			suiteWall: "#dcc4a0",
			slab: "#82817e",
			riserL: "#5a5a5b",
			concreteL: "#8d8c88",
			cream: "#8b8a87",
			woodLight: "#a5825c",
			steel: "#2b2d32",
			ceiling: "#5f6167",
		},
		board: "hoop",
	},
	// The Palace of Auburn Hills (the Pistons' from the fall of 1988 to the spring
	// of 2017; torn down since), off its photos of 1990 to 2017. The stands stayed
	// as they were; over the court hung three boards, one after the other. The
	// first, between four tall posts; bare concrete along the upper level.
	palace89: {
		v: 1,
		file: "palace",
		homeBench: "right",
		old: true,
		homes: pistonsFrom(1989, 1999),
		colors: PALACE,
		floor: PALACE_FLOOR,
		fronts: "#8f897d",
		board: "mast",
	},
	// The second (it was fifteen years old when they took it down in 2014): four
	// screens between two rings.
	palace00: {
		v: 1,
		file: "palace",
		homeBench: "right",
		homes: pistonsFrom(2000, 2004),
		colors: PALACE,
		floor: PALACE_FLOOR,
		fronts: "#8f897d",
		board: "collarBare",
	},
	// A screen all along the upper level, and lit rings (put in in 2004).
	palace: {
		v: 1,
		homeBench: "right",
		homes: pistonsFrom(2005, 2014),
		colors: PALACE,
		floor: PALACE_FLOOR,
		board: "collar",
	},
	// The third board, and a second screen along the last suites (the fall of
	// 2014).
	palace15: {
		v: 1,
		homeBench: "right",
		homes: pistonsFrom(2015, 2015),
		colors: PALACE,
		floor: PALACE_FLOOR,
		board: "piston",
	},
	// All its seats up to the suites black.
	palace16: {
		v: 1,
		file: "palace15",
		homeBench: "right",
		homes: pistonsFrom(2016, 2017),
		colors: PALACE,
		floor: PALACE_FLOOR,
		board: "piston",
	},
	// Little Caesars Arena (opened for 2017-18).
	detroit: {
		v: 1,
		homeBench: "left",
		homes: [{ abbrev: "DET", region: "Detroit", from: 2018 }],
		colors: {
			plaster: "#b9b3ae",
			panel: "#b01c22",
			boxFront: "#a81f33",
			trim: "#1d428a",
			column: "#d8d4ce",
			suiteWall: "#d6c9b4",
			slab: "#7d7e82",
			riserL: "#5f6064",
			concreteL: "#b4b5b8",
			cream: "#c9c4bd",
			tanEdge: "#d9d8d6",
			woodLight: "#c39a68",
			tunnelFloor: "#a8a49b",
			brick: "#b4471f",
			green: "#4a4757",
			steel: "#3a3b3f",
			ceiling: "#39476b",
		},
		board: "block",
	},
	// Gainbridge Fieldhouse (Conseco, then Bankers Life; opened for 1999-2000).
	indiana: {
		v: 2,
		homeBench: "left",
		homes: [{ abbrev: "IND", region: "Indiana", from: 2000 }],
		colors: {
			plaster: "#7d7972",
			panel: "#8d8981",
			column: "#857a6c",
			suiteWall: "#574f47",
			slab: "#5d5b57",
			riserL: "#45443f",
			concreteL: "#96928a",
			cream: "#a89880",
			woodLight: "#8f7152",
			boxFront: "#37383b",
			brick: "#7d5a4a",
			slats: "#6a5038",
			green: "#1f4a38",
			steel: "#8b8a84",
			ceiling: "#a9a79f",
		},
		board: "vault",
	},
	atlanta: {
		v: 2,
		homeBench: "left",
		homes: [{ abbrev: "ATL", region: "Atlanta", from: 2000 }],
		colors: {
			plaster: "#77746f",
			panel: "#8d8a86",
			column: "#6c6965",
			suiteWall: "#ada297",
			slab: "#4d4b49",
			riserL: "#55524e",
			concreteL: "#6b6863",
			cream: "#d6cdbf",
			tanEdge: "#b6b7b7",
			trim: "#26282d",
			wood: "#62483a",
			woodDark: "#35261e",
			woodLight: "#9c7a58",
			gold: "#c4a660",
			steel: "#26272b",
			ceiling: "#3a3734",
		},
		board: "barrel",
	},
	// Kia Center (Amway Center till 2023; opened for 2010-11).
	orlando: {
		v: 1,
		homeBench: "right",
		homes: [{ abbrev: "ORL", region: "Orlando", from: 2011 }],
		colors: {
			plaster: "#858482",
			panel: "#a5a5a8",
			column: "#a4a5aa",
			suiteWall: "#b3a595",
			slab: "#605f60",
			riserL: "#5b5a5a",
			concreteL: "#626263",
			cream: "#c9c6c0",
			tanEdge: "#a9adb4",
			trim: "#2f78b8",
			wood: "#764535",
			woodDark: "#472c25",
			woodLight: "#a98163",
			gold: "#a86f22",
			boxFront: "#1b3a83",
			green: "#183a78",
			steel: "#47454a",
			ceiling: "#4b494b",
		},
		board: "oval",
	},
	memphis: {
		v: 1,
		homeBench: "right",
		homes: [{ abbrev: "MEM", region: "Memphis", from: 2005 }],
		colors: {
			plaster: "#8f8b83",
			panel: "#8a121c",
			column: "#7f7b73",
			suiteWall: "#c79c6c",
			slab: "#6f6b64",
			riserL: "#4d4a46",
			concreteL: "#a39c8a",
			cream: "#a5a097",
			tanEdge: "#b9b6b0",
			trim: "#23304f",
			woodDark: "#3a2a22",
			woodLight: "#8c6540",
			boxFront: "#232838",
			green: "#232c4e",
			steel: "#2f2e30",
			ceiling: "#3b3937",
			tunnelFloor: "#8b877f",
		},
		board: "cushion",
	},
	// Barclays Center (opened for 2012-13).
	brooklyn: {
		v: 1,
		homeBench: "left",
		homes: [
			{ abbrev: "BKN", region: "Brooklyn", from: 2013 },
			// (The Team Info file's.)
			{ abbrev: "BRK", region: "Brooklyn", from: 2013 },
		],
		colors: {
			plaster: "#403f3e",
			panel: "#757169",
			trim: "#20293a",
			column: "#4b4a48",
			suiteWall: "#a39d92",
			slab: "#6d6961",
			riserL: "#4a4844",
			concreteL: "#8f8b81",
			cream: "#b7a88c",
			woodLight: "#8a6236",
			woodDark: "#2b2119",
			boxFront: "#27282b",
			brick: "#75685a",
			steel: "#2c2d30",
			ceiling: "#2a2b2d",
		},
		board: "crown",
	},
	// Capital One Arena (opened as the MCI Center in 1997-98), as it is in
	// 2026-27, halfway through being made over.
	washington: {
		v: 1,
		homeBench: "left",
		homes: [
			{ abbrev: "WAS", region: "Washington", from: 1998 },
			// (The Team Info file's, up to the season before.)
			{ abbrev: "WSB", region: "Washington", from: 1998 },
		],
		colors: {
			plaster: "#8f8b84",
			panel: "#25374c",
			trim: "#1f4f86",
			column: "#8d8880",
			suiteWall: "#d8c29c",
			slab: "#7f7e7b",
			riserL: "#59595a",
			concreteL: "#a09d96",
			cream: "#b3aea4",
			woodLight: "#8f7a5c",
			woodDark: "#3b2a20",
			boxFront: "#8f2630",
			fascia: "#25272b",
			green: "#24443c",
			steel: "#3a4046",
			ceiling: "#4b4a48",
		},
		board: "tiers",
	},
	// Smoothie King Center (New Orleans Arena till 2014; opened in 1999, the
	// team's from 2002-03).
	neworleans: {
		v: 1,
		homeBench: "left",
		homes: [
			{ abbrev: "NOP", region: "New Orleans", from: 2003 },
			// (The game's own; the Hornets' years there.)
			{ abbrev: "NOL", region: "New Orleans", from: 2003 },
			{ abbrev: "NOH", region: "New Orleans", from: 2003 },
		],
		colors: {
			tread: "#1a2238",
			plaster: "#8f877b",
			panel: "#6d6862",
			trim: "#2a4690",
			column: "#8f897f",
			suiteWall: "#8a5a38",
			slab: "#66635e",
			riserL: "#5f5b55",
			concreteL: "#6f6a60",
			cream: "#8d8474",
			boxFront: "#1f2f66",
			green: "#171d33",
			steel: "#3b3a3d",
			ceiling: "#3f3e40",
		},
		board: "brow",
	},
	// Delta Center (1991; other names between 2006 and 2023), as rebuilt inside
	// for 2025-26 and 2026-27.
	utah: {
		v: 1,
		homeBench: "left",
		homes: [{ abbrev: "UTA", region: "Utah", from: 1992 }],
		colors: {
			plaster: "#2f2e2f",
			panel: "#8d8a84",
			trim: "#2b2140",
			column: "#3a393a",
			suiteWall: "#8a5c38",
			slab: "#5b5955",
			riserL: "#4b4844",
			concreteL: "#8a8478",
			woodDark: "#35261c",
			woodLight: "#8a6a48",
			fascia: "#1b1b1d",
			steel: "#5c574e",
			ceiling: "#3f3e40",
		},
		board: "lantern",
	},
	// The Milwaukee Arena (the Bucks' from their first fall, 1968, to the spring of
	// 1988; the MECCA's from 1974), off a dozen photos of the hall of 1985 to 1994,
	// its own seating chart, drawn to scale, and stills of games of 1971 to 1985: a
	// low bowl under a stepped arch, stands of their own over both long sides, a
	// case of lamps over the middle. Its fronts pale and a dark board in two of its
	// corners at first; its fronts blue and a thin board over either end (seen in
	// 1987; when they came isn't known: with the name here).
	milwaukeeArena: {
		v: 1,
		homeBench: "left",
		old: true,
		file: "mecca",
		homes: bucksFrom(1969, 1974),
		colors: { ...MECCA, trim: "#c9c1ac" },
		floor: MECCA_FLOOR,
		board: "meccaCorner",
	},
	mecca: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: bucksFrom(1975, 1988),
		colors: MECCA,
		floor: MECCA_FLOOR,
		board: "meccaCube",
	},
	// The Coliseum at Richfield, outside Cleveland (the Cavaliers' from its first
	// fall, 1974, to the spring of 1994), off photos of the empty hall and of games
	// of 1975 and later and stills of 1976 to 1994: two even bowls right round, two
	// floors of boxes over the upper one's last rows. Lamps along the boxes and
	// nothing over the middle at first; a cube of color screens by 1986 (when it came
	// isn't known).
	richfield: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: cavsFrom(1975, 1985),
		colors: RICHFIELD,
		floor: MECCA_FLOOR,
		board: "richfieldFront",
		// (No sign to be seen on it in the photos and film of 1975 and 1976.)
		fronts: "#1d1b1a",
	},
	richfield86: {
		v: 1,
		homeBench: "left",
		old: true,
		file: "richfield",
		homes: cavsFrom(1986, 1994),
		colors: RICHFIELD,
		floor: MECCA_FLOOR,
		board: "richfieldCube",
	},
	// The Capital Centre in Landover (the Bullets' from their first season by
	// Washington, 1973-74, to the fall of 1997; USAir Arena and US Airways Arena at the
	// end), off its own seating chart, photos of the empty hall and of a hockey night
	// and stills of the 1970s, 1980 and 1997: one bowl right round, blue below and red
	// above, sixteen ways in let into it, a saddle roof high over the sides. The first
	// board anywhere with a picture on each side, the same one all of its years.
	capitalCentre: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: bulletsFrom(1974, 1997),
		colors: CAPITAL_CENTRE,
		floor: { side: 6, end: 8, color: "#8f8570" },
		board: "telscreen",
	},
	// Arizona Veterans Memorial Coliseum (the Suns' from their first fall, 1968, to the
	// spring of 1992), off Bob Busser's photos of 1984 to 1991, one of a full house in
	// the cube's years, stills of 1975 to 1990 and of the empty hall of 2021, and its own
	// seating chart: an oval under a saddle roof, thirty rows up along the sides, eight
	// at the ends. A small cube in the 1970s; the bank's cube and the mural by 1984; the
	// long boards at the ends by 1989, the black chairs at the left end gone then. (The
	// years between: ours.)
	sunsColiseum: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: sunsFrom(1969, 1981),
		colors: SUNS,
		floor: SUNS_FLOOR,
		board: "sunsPlain",
	},
	sunsColiseum82: {
		v: 1,
		homeBench: "left",
		old: true,
		file: "sunsColiseum",
		homes: sunsFrom(1982, 1988),
		// (Its columns and the ledge along the wall terracotta then.)
		colors: { ...SUNS, gold: "#a5543c" },
		floor: SUNS_FLOOR,
		board: "sunsCube",
	},
	phoenixColiseum: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: sunsFrom(1989, 1992),
		colors: SUNS,
		floor: SUNS_FLOOR,
		board: "sunsEnds",
	},
	// The Omni (the Hawks' from its first fall, 1972, to the spring of 1997), off Bob
	// Busser's photos of a game in 1996 and of the empty hall, press photos of 1972 to
	// 1990, its architects' plan and a seating chart: a square hall set cornerwise under
	// a roof of 25 steel pyramids, the upper seats round all four walls, a corner's own
	// few rows up on a ledge. A cube of lamps at first; by 1985 a board of eight sides,
	// with two screens of lamps on the wall in the corners; at the last cloths over the
	// board, the hawk painted in the other two corners, black stands in the gaps under
	// it. (The years between: ours.)
	omni: {
		v: 1,
		homeBench: "right",
		old: true,
		homes: omniFrom(1973, 1984),
		colors: OMNI,
		floor: OMNI_FLOOR,
		board: "omniCube",
	},
	omni85: {
		v: 1,
		homeBench: "right",
		old: true,
		file: "omni",
		homes: omniFrom(1985, 1995),
		colors: OMNI,
		floor: OMNI_FLOOR,
		board: "omniEight",
	},
	omni96: {
		v: 1,
		homeBench: "right",
		old: true,
		homes: omniFrom(1996, 1997),
		colors: OMNI,
		floor: OMNI_FLOOR,
		board: "omniDrapes",
	},
	// The Summit (the Rockets' from its first fall, 1975, to the spring of 2003; the
	// Compaq Center from 1998), off photos of games and of the empty hall of 1990,
	// 1994 and about 2000, its own seating chart and stills of 1978 to 2003: no board
	// over the floor, one of lamps at either end; three screens over it, signs and a
	// small score along both long sides' fronts, a cage of loudspeakers over the
	// middle (seen from 1990 on); then its seats all navy, its steps' edges yellow,
	// other signs, a ring of lights over the middle.
	// The Miami Arena (1988): the Heat's to the end of 1999.
	miamiArena: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: [{ abbrev: "MIA", region: "Miami", from: 1989, to: 1999 }],
		colors: MIAMI_ARENA,
		floor: MIAMI_ARENA_FLOOR,
		board: "miamiCube",
	},
	// HemisFair Arena, San Antonio (1973 to the spring of 1993): under its first roof, two
	// small scores over each side's last rows; with the roof raised and the upper level under it, in
	// the summer of 1978; then the eight-sided board, and boards along both ends.
	hemisfair: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: spursFrom(1974, 1978),
		colors: HEMISFAIR,
		floor: HEMISFAIR_FLOOR,
		board: "hemisfairPair",
	},
	hemisfair79: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: spursFrom(1979, 1986),
		colors: HEMISFAIR,
		floor: HEMISFAIR_FLOOR,
		board: "hemisfairLamps",
	},
	hemisfair87: {
		v: 1,
		homeBench: "left",
		old: true,
		file: "hemisfair79",
		homes: spursFrom(1987, 1993),
		colors: HEMISFAIR,
		floor: HEMISFAIR_FLOOR,
		board: "hemisfairVideo",
	},
	// The Salt Palace, Salt Lake City (the Jazz's from their first season there, 1979, to
	// the spring of 1991): a board on the wall at either end, loudspeakers over the floor.
	saltPalace: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: [{ abbrev: "UTA", region: "Utah", from: 1980, to: 1991 }],
		colors: SALT_PALACE,
		floor: SALT_PALACE_FLOOR,
		board: "saltLamps",
	},
	// The Charlotte Coliseum on Tyvola Road (1988): the Hornets' to 2002, the Bobcats'
	// first season's.
	charlotteColiseum: {
		v: 1,
		homeBench: "right",
		old: true,
		homes: [
			{ abbrev: "CHH", region: "Charlotte", from: 1989, to: 2002 },
			{ abbrev: "CHQ", region: "Charlotte", from: 1989, to: 2002 },
			{ abbrev: "CHA", region: "Charlotte", from: 1989, to: 2002 },
			{ abbrev: "CHA", region: "Charlotte", from: 2005, to: 2005 },
			{ abbrev: "CHQ", region: "Charlotte", from: 2005, to: 2005 },
			{ abbrev: "CHH", region: "Charlotte", from: 2005, to: 2005 },
		],
		colors: CHARLOTTE_COLISEUM,
		floor: CHARLOTTE_COLISEUM_FLOOR,
		board: "charlotteEight",
	},
	// McNichols Arena, Denver (1975 to the spring of 1999): lamps in the middle of its
	// boards, from 1986 on a color screen, then the Post's under them and new seats.
	mcnichols: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: nuggetsFrom(1976, 1986),
		colors: MCNICHOLS,
		floor: MCNICHOLS_FLOOR,
		board: "mcnicholsLamps",
	},
	mcnichols87: {
		v: 1,
		homeBench: "left",
		old: true,
		file: "mcnichols",
		homes: nuggetsFrom(1987, 1995),
		colors: MCNICHOLS,
		floor: MCNICHOLS_FLOOR,
		board: "mcnicholsVideo",
	},
	mcnichols96: {
		v: 1,
		homeBench: "left",
		old: true,
		file: "mcnichols",
		homes: nuggetsFrom(1996, 1999),
		colors: MCNICHOLS,
		floor: MCNICHOLS_FLOOR,
		board: "mcnicholsPost",
	},
	summit: {
		v: 1,
		homeBench: "right",
		old: true,
		homes: rocketsFrom(1976, 1986),
		colors: SUMMIT,
		floor: SUMMIT_FLOOR,
		board: "summitLamps",
	},
	summit87: {
		v: 1,
		homeBench: "right",
		old: true,
		file: "summit",
		homes: rocketsFrom(1987, 1998),
		colors: SUMMIT,
		floor: SUMMIT_FLOOR,
		board: "summitVideo",
	},
	compaq99: {
		v: 1,
		homeBench: "right",
		old: true,
		file: "summit",
		homes: rocketsFrom(1999, 2003),
		colors: COMPAQ,
		floor: SUMMIT_FLOOR,
		board: "compaqVideo",
	},
	// Market Square Arena (the Pacers' from its first fall, 1974, to the spring of
	// 1999), off a dozen photos and stills of games of the late 1970s to 1999: a
	// round house under a dome, its seats orange and gold, the men's side of its
	// first board all lamps; the board with a picture in its middle and screens on
	// the wall at the ends (seen from 1985 on); its seats navy (seen in 1996).
	marketSquare: {
		v: 1,
		homeBench: "left",
		old: true,
		homes: pacersFrom(1975, 1984),
		colors: MARKET,
		floor: MARKET_FLOOR,
		board: "marketLamps",
	},
	marketSquare85: {
		v: 1,
		homeBench: "left",
		old: true,
		file: "marketSquare",
		homes: pacersFrom(1985, 1995),
		colors: MARKET,
		floor: MARKET_FLOOR,
		board: "marketVideo",
	},
	marketSquare96: {
		v: 1,
		homeBench: "left",
		old: true,
		file: "marketSquare",
		homes: pacersFrom(1996, 1999),
		colors: MARKET_BLUE,
		floor: MARKET_FLOOR,
		board: "marketVideo",
	},
	// Reunion Arena (the Mavericks' from its first fall, 1980, to the spring of
	// 2001), off a dozen photos of 1993 to 2008 and stills of games: blue seats with
	// a green row every few and a board with lamps in its middle at first; a board of
	// video screens, the dark signs along the upper level's front (seen in 1993);
	// then its seats all dark green, its sections' numbers slanted (seen in 1994).
	reunion: {
		v: 1,
		homeBench: "right",
		old: true,
		homes: mavericksFrom(1981, 1991),
		colors: REUNION,
		floor: REUNION_FLOOR,
		board: "reunionLamps",
	},
	reunion92: {
		v: 1,
		homeBench: "right",
		old: true,
		file: "reunion",
		homes: mavericksFrom(1992, 1993),
		colors: REUNION,
		floor: REUNION_FLOOR,
		board: "reunionVideo",
	},
	reunion94: {
		v: 1,
		homeBench: "right",
		old: true,
		homes: mavericksFrom(1994, 2001),
		colors: REUNION_GREEN,
		floor: REUNION_FLOOR,
		board: "reunionVideo",
	},
	// Memorial Coliseum (the Trail Blazers' from the fall of 1970 to the spring of
	// 1995), off its architects' plans, photos of 1965 to 2024 and stills of games:
	// its ceiling closed as it was built, over the floor the box of a board it had
	// in 1967; then that ceiling open and a cube of video screens (both seen in
	// 1992), up at an end the board of the men's numbers (seen from 1990 on).
	memorialColiseum: {
		v: 1,
		homeBench: "right",
		old: true,
		homes: blazersFrom(1971, 1989),
		colors: MEMORIAL,
		floor: MEMORIAL_FLOOR,
		board: "memorialBox",
	},
	memorialColiseum90: {
		v: 1,
		homeBench: "right",
		old: true,
		homes: blazersFrom(1990, 1995),
		colors: MEMORIAL,
		floor: MEMORIAL_FLOOR,
		board: "memorialCube",
	},
	// The Seattle Center Coliseum (the SuperSonics' from the fall of 1967 to the
	// spring of 1978 and from the fall of 1985 to the spring of 1994), off a photo of
	// it empty in 1965 and stills of games in 1992 and 1994: a small box of a
	// board at first (there in 1965), one with lamps in its middle when they came back.
	seattleColiseum: {
		v: 1,
		homeBench: "right",
		old: true,
		homes: sonicsFrom(1968, 1978),
		colors: SEATTLE_COLISEUM,
		floor: SEATTLE_COLISEUM_FLOOR,
		board: "coliseumBox",
	},
	seattleColiseum86: {
		v: 1,
		file: "seattleColiseum",
		homeBench: "right",
		old: true,
		homes: sonicsFrom(1986, 1994),
		colors: SEATTLE_COLISEUM,
		floor: SEATTLE_COLISEUM_FLOOR,
		board: "coliseumLamps",
	},
	// KeyArena (the SuperSonics' from the fall of 1995 to the spring of 2008, under
	// the roof of the hall they had before; that roof stands today over another
	// one), off its photos of 2004 to 2017. The lit ring along the upper level's
	// front is in the photos from 2004 on: a dark front till then.
	keyArena96: {
		v: 1,
		file: "keyArena",
		homeBench: "right",
		homes: sonicsFrom(1996, 2003),
		colors: KEYARENA,
		floor: KEYARENA_FLOOR,
		fronts: "#2c2e31",
		board: "keyEight",
	},
	keyArena: {
		v: 1,
		homeBench: "right",
		homes: sonicsFrom(2004, 2008),
		colors: KEYARENA,
		floor: KEYARENA_FLOOR,
		board: "keyEight",
	},
	// Arco Arena (the Kings' from the fall of 1988 to the spring of 2016; Power
	// Balance Pavilion in 2011-12, Sleep Train Arena after; torn down since), off
	// its photos of 1992 to 2013. The stands stayed as they were, over the court
	// hung one board all along: two men a side on it at first, all five from 1991,
	// a lit screen in place of its LCD from about 2001. The signs along the upper
	// level hang with it: its front is bare between them.
	arco89: {
		v: 1,
		file: "arco",
		homeBench: "right",
		old: true,
		homes: kingsFrom(1989, 1991),
		colors: ARCO,
		floor: ARCO_FLOOR,
		fronts: "#a3a199",
		board: "arcoTwo",
	},
	arco92: {
		v: 1,
		file: "arco",
		homeBench: "right",
		old: true,
		homes: kingsFrom(1992, 2001),
		colors: ARCO,
		floor: ARCO_FLOOR,
		fronts: "#a3a199",
		board: "arcoLcd",
	},
	arco: {
		v: 1,
		homeBench: "right",
		homes: kingsFrom(2002, 2016),
		colors: ARCO,
		floor: ARCO_FLOOR,
		fronts: "#a3a199",
		board: "arcoLed",
	},
	// Golden 1 Center (tools/court3d-arena/arenas.py's SACRAMENTO), Sacramento's
	// since 2016.
	sacramento: {
		v: 1,
		homeBench: "right",
		homes: [{ abbrev: "SAC", region: "Sacramento", from: 2017 }],
		colors: {
			tread: "#6c6c6b",
			plaster: "#7c7976",
			panel: "#43271d",
			trim: "#3a2a63",
			column: "#8f877b",
			suiteWall: "#b09a80",
			slab: "#767675",
			riserL: "#5c5c5b",
			concreteL: "#949493",
			cream: "#9c9184",
			boxFront: "#2b3346",
			woodLight: "#8a6a48",
			woodDark: "#2a2019",
			steel: "#626467",
			ceiling: "#2f2d2e",
		},
		board: "waist",
	},
	clippers: {
		v: 2,
		homeBench: "left",
		// (Their own since the 2024-25 season; the Lakers' building before.)
		homes: [{ abbrev: "LAC", region: "Los Angeles", from: 2025 }],
		colors: {
			concrete: "#3a3b40",
			plaster: "#55524f",
			panel: "#8b8783",
			column: "#8a7a66",
			suiteWall: "#d6c8ab",
			slab: "#64615e",
			concreteL: "#77746f",
			fascia: "#17181b",
			steel: "#26272b",
			ceiling: "#1c1c1f",
		},
		board: "egg",
	},
	// Moda Center (the Rose Garden till 2013; opened in 1995).
	portland: {
		v: 1,
		homeBench: "left",
		homes: [{ abbrev: "POR", region: "Portland", from: 1996 }],
		colors: {
			tread: "#5f5b55",
			plaster: "#8a8478",
			panel: "#5d5b59",
			trim: "#8c1420",
			column: "#8f8a82",
			suiteWall: "#94806a",
			slab: "#7d7973",
			riserL: "#6b6862",
			concreteL: "#989389",
			cream: "#b3ada3",
			boxFront: "#2a2624",
			steel: "#4a4a4e",
			ceiling: "#d9c8ad",
		},
		board: "bulge",
	},
};
export const DEFAULT_ARENA = "garden";

// THE COLLEGE BUILDINGS (bowl.py ARENA=<key>): each one a real program's
// arena, built from photos of it (arenas/college/ in the project files), in
// its neutral copy (grey seats) for every school its size (see
// common/collegeArenas.ts) - or, until that size's is built, the nearest
// size that is; schools that size spread over that size's by sid. The
// branded copy (Alex, 2026-12-06: its twin's colors) isn't the game's: it
// is the custom college file's, a school's own building (School Info's
// arena, see SchoolArena) - this building baked again in its colors, kept
// with the file. Each one: its file's v (bump it when it is exported
// again), its size, and its own boards where it has them, in place of a
// board picked for the home team (see gpu/scoreboard.ts).
export const COLLEGE_BOWLS: Record<
	string,
	{
		v: number;
		// (See ARENA_BOWLS.)
		homeBench: HomeBench;
		tier: number;
		// Only a school's with at least so many seats (a football dome).
		from?: number;
		// Its baskets hang from the ceiling, nothing of them on the floor.
		hung?: true;
		// (Their shot clocks beside them, where not over the board.)
		clock?: HungClock;
		// (What its materials are, where not as the others' - see ARENA_BOWLS.)
		colors?: ArenaBowl["colors"];
		board?: BoardStyle | BuildingBoard;
		// Its seats' shells, where they aren't the color of what is sat on.
		seatShell?: string;
		// Its own floor, from the court's edge out to the stands.
		floor?: OwnFloor;
	}
> = {
	// Rupp's (Alex's photos, arenas/college/1-mega): baked with dark seats
	// (its seats' color is the game's, arenaSpec.ts); the four-sided board
	// over center court.
	college1: {
		v: 4,
		homeBench: "right",
		tier: 1,
		// (Its steps and rows grey, as on TV and in the photos - and those of
		// the others below that have their own.)
		colors: { tread: "#8a867f", riser: "#6b6863", concrete: "#8a867f" },
		board: "campusLarge",
	},
	// The JMA Wireless Dome's (seat views, photos and maps, arenas/college/1-mega-
	// jma-dome): a football dome, the court across one end of its field: two decks
	// and a smaller one between on three sides, a stand of its own put up across
	// the field, the far half shut, a tent of white cloth 165 ft up on steel
	// arches; its big four-sided board over the middle of the field, not the
	// court. (Its navy and orange in greys: SchoolArena paint.) Too big for any
	// school that hasn't a crowd like it.
	wireless: {
		v: 1,
		homeBench: "left",
		tier: 1,
		from: 25000,
		board: "stadium",
		colors: {
			boxFront: "#2b2f37",
			tread: "#6d6a66",
			concreteL: "#8f8c86",
			slab: "#8c8a87",
			plaster: "#a3a4a8",
			column: "#8d8986",
			ceiling: "#6a696b",
			steel: "#6a6766",
		},
	},
	// The Dean Dome's (Alex's photos and chart, arenas/college/1-mega-dean-dome):
	// eight-sided, two decks right round under a hipped steel roof with a window
	// in its top; its left end pulled in over a stage; no board over center court,
	// a long one out over each corner. (Its own blue: SchoolArena paint.)
	deanDome: {
		v: 1,
		homeBench: "left",
		tier: 1,
		board: "quarters",
		colors: {
			slab: "#77736b",
			riserL: "#5c5a55",
			concreteL: "#8b877e",
			gold: "#8c7c48",
			woodDark: "#4c3b2c",
			woodLight: "#c69a5e",
			panel: "#d9dce0",
			cream: "#b9ae98",
			ceiling: "#8d8270",
			boxFront: "#2b2f37",
			column: "#9aa0a8",
			steel: "#878c94",
			alum: "#7b7e84",
		},
	},
	// Bud Walton Arena's (seat views, plans and TV, arenas/college/1-mega-bud-walton):
	// eight sides, one steep lower deck over rows pulled out on the floor, suites
	// and a ribbon board right round, a balcony under white trusses; four screens
	// leaning out over center court, black corners between them. (In greys: a
	// school's own colors, SchoolArena paint.)
	budWalton: {
		v: 1,
		homeBench: "right",
		tier: 1,
		board: "trunk",
		colors: {
			slab: "#8a8987",
			riserL: "#5f5d5b",
			concreteL: "#8f8d89",
			panel: "#47525c",
			ceiling: "#4b4845",
			boxFront: "#2b2f37",
			column: "#80848a",
			steel: "#b3ada2",
		},
	},
	// The Kohl Center's (Alex's seat views, arenas/college/2-big-kohl); the
	// four-sided board over center court.
	college2: {
		v: 6,
		homeBench: "right",
		tier: 2,
		colors: { tread: "#7d766d", riser: "#5f5a54", concrete: "#7d766d" },
		board: "campus",
	},
	// Assembly Hall's (Alex's seat views and real photos, arenas/college/2-big-
	// assembly-hall): a theater - two huge curved stands facing each other, their
	// concrete ends leaning together over a few benches behind each basket, a roof
	// hung between them; four screens on bare trusses over center court.
	assembly: {
		v: 1,
		homeBench: "right",
		tier: 2,
		board: "trestle",
		colors: {
			tread: "#55534f",
			riser: "#4a4845",
			slab: "#77736d",
			riserL: "#6f7577",
			concreteL: "#565250",
			plaster: "#c2b7a2",
			cream: "#d2cabd",
			pilaster: "#988d7d",
			ceiling: "#6a5f50",
			steel: "#3c3c3e",
			suiteWall: "#3a3632",
			wood: "#c0913a",
			woodLight: "#d9b373",
		},
	},
	// Mackey Arena's (Alex's seat views, arenas/college/3-large-mackey):
	// round, under a ribbed dome; benches in the lower bowl, chairs on one
	// side of it and on the floor, the four-sided board over center court.
	college3: { v: 4, homeBench: "left", tier: 3, board: "campus" },
	// The McKale Center's (photos from its own seats, arenas/college/3-large-
	// mckale): one bowl of 32 rows round the floor, a shallow upper level hung in
	// over its concourse under a low pale ceiling; four leaning screens between
	// two round rings, a long board over each end.
	mckale: {
		v: 1,
		homeBench: "right",
		tier: 3,
		board: "tub",
		colors: {
			tread: "#5a5751",
			riserL: "#77746e",
			concreteL: "#57544e",
			slab: "#7a766e",
			cream: "#cfc6b2",
			steel: "#2b2c30",
			woodLight: "#c9a26a",
		},
	},
	// The Maravich Center's (Alex's seat views, arenas/college/3-large-
	// maravich): round, under a concrete dome, a round light ceiling hung
	// under it; the board with long screens along the sides over center
	// court.
	"college3-dome": {
		v: 4,
		homeBench: "right",
		tier: 3,
		colors: { tread: "#5c5c60", riser: "#47474b", concrete: "#66666a" },
		board: "wide",
	},
	// The Pan American Center's (Alex's photos, arenas/college/4-bowl-pan-am):
	// its corners cut across, the floor's pulled-out stands; the four-sided
	// board over center court.
	college4: {
		v: 5,
		homeBench: "left",
		tier: 4,
		colors: { tread: "#928f8a", riser: "#716e6a", concrete: "#928f8a" },
		board: "campusMid",
	},
	college5: { v: 3, homeBench: "left", tier: 5, board: "campus" },
	// Cameron Indoor's (Alex's seat views, arenas/college/5-mid-cameron): a
	// gym, its bleachers on the floor; grey seats. (Its twin's own copy, in
	// its blue, is in the custom college file - bbgmhistoric college/arenas.)
	cameron: {
		v: 3,
		homeBench: "left",
		tier: 5,
		// (Its steps upstairs tan, as its walls.)
		colors: { tread: "#a3957f", riser: "#857864", concrete: "#a3957f" },
		board: "campusSmall",
	},
	// Chaifetz Arena's (Alex's photos, arenas/college/4-bowl-chaifetz): its
	// four boards over the corners, none over center court.
	chaifetz: {
		v: 3,
		homeBench: "left",
		tier: 4,
		colors: { tread: "#6a6c70", riser: "#505257", concrete: "#74767a" },
		board: "corners",
	},
	// Redbird Arena's (Alex's photos and chart, arenas/college/5-mid-redbird):
	// a fabric dome on cables over a two-deck bowl; the four-sided board over
	// center court.
	redbird: {
		v: 3,
		homeBench: "left",
		tier: 5,
		colors: { tread: "#77757a", riser: "#5c5a5e", concrete: "#77757a" },
		board: "campus",
	},
	// The Robins Center's (Alex's photos, arenas/college/6-mid-robins): one bowl
	// round its corners, a terrace over each with a big screen in its front; the
	// low drum over center court.
	robins: {
		v: 1,
		homeBench: "left",
		tier: 6,
		board: "disc",
		colors: {
			wood: "#543a29",
			woodLight: "#a9774a",
			brick: "#8a6a52",
			cream: "#c9bda6",
			suiteWall: "#a87a4e",
			slab: "#9a958b",
			riserL: "#8d887e",
			concreteL: "#958f83",
			ceiling: "#2a2c3c",
			tunnelFloor: "#b39a78",
		},
	},
	// Foster Pavilion's (Alex's seat views, arenas/college/6-mid-foster, and a
	// real game photo): eight-sided under a gabled roof on open trusses; no
	// board over center court, a peaked one hung before each end wall.
	foster: {
		v: 1,
		homeBench: "left",
		tier: 6,
		colors: {
			slab: "#a19f9a",
			riserL: "#6f6d69",
			concreteL: "#8d8b86",
			cream: "#d2d0ca",
			plaster: "#85878b",
			panel: "#a9aea2",
			boxFront: "#5a5c5e",
			column: "#6d6f73",
			slats: "#a58a5c",
			suiteWall: "#a9a59c",
			steel: "#6e6c66",
			ceiling: "#46484a",
			woodLight: "#c9ac7f",
		},
		board: "gable",
	},
	// The Spanos Center's (Alex's photos, arenas/college/7-small-spanos): a
	// small one under a star of timber trusses, bleachers pulled out along
	// the near side, the ends' seats on a padded wall; a screen over three of
	// its corners' doors, none over center court.
	spanos: {
		v: 1,
		homeBench: "left",
		tier: 7,
		board: "lodge",
		colors: {
			slab: "#7d7b77",
			riserL: "#5f5e5d",
			concreteL: "#54555a",
			plaster: "#7f7d79",
			pilaster: "#a56c40",
			boxFront: "#242428",
			steel: "#4a4a4c",
			wood: "#c08a3e",
			woodDark: "#6a3f28",
			woodLight: "#d3ae7c",
			ceiling: "#cfc5bb",
			cream: "#faf8f4",
		},
	},
	// Reese Court's (Alex's photos, arenas/college/7-small-reese): a square one,
	// a concrete front nine feet up all the way round, bleachers pulled out
	// under it, an upper deck along each side, a ceiling at two heights; its
	// boards flat on the end walls, none over center court.
	reese: {
		v: 1,
		homeBench: "right",
		tier: 7,
		board: "wall",
		colors: {
			slab: "#837f79",
			riserL: "#6a6864",
			concreteL: "#7f7c77",
			plaster: "#a29a8e",
			boxFront: "#8a857d",
			steel: "#3a3b3e",
			wood: "#c98f42",
			woodDark: "#4a3222",
			woodLight: "#d6ad74",
			ceiling: "#d3cbc3",
			cream: "#ded9d2",
		},
	},
	// The Reilly Center's (Alex's photos, arenas/college/8-small-reilly): a box,
	// two stands alike down its long sides behind a walk over the pulled-out
	// bleachers, flat walls at its ends, a flat steel roof; two screens back to
	// back over center court, a board of the score on each end wall.
	reilly: {
		v: 1,
		homeBench: "right",
		tier: 8,
		board: "fold",
		colors: {
			slab: "#8a9093",
			riserL: "#7b8084",
			concreteL: "#727d88",
			plaster: "#dfd9cd",
			cream: "#d8d2c4",
			panel: "#d6cdbd",
			brick: "#8f9aa0",
			pilaster: "#2b2a2c",
			ceiling: "#a89a82",
			column: "#6f6a60",
			steel: "#837b6e",
			woodLight: "#d9b67c",
			gold: "#8a7434",
			slats: "#a7a098",
			tunnelWall: "#b7b0a2",
		},
	},
	// The Smith Center's (Alex's photos, arenas/college/8-small-smith): four
	// straight stands in a white cross of walls under a low ribbed ceiling, the
	// ends' seats in tiers over the floor; four screens in a black hood over
	// center court.
	smith: {
		v: 1,
		homeBench: "right",
		tier: 8,
		board: "hood",
		colors: {
			tread: "#3c3d42",
			slab: "#838386",
			riserL: "#4b4c51",
			concreteL: "#77777a",
			plaster: "#cfcdc8",
			cream: "#e4e2dd",
			pilaster: "#cbc9c4",
			ceiling: "#c9c7c1",
			suiteWall: "#8b8075",
			steel: "#26272b",
			gold: "#b89a68",
			woodLight: "#cda878",
		},
	},
	// Gersten Pavilion's (Alex's photos, arenas/college/9-gym-gersten): a white
	// gym far longer than its floor, big shapes painted over the two walls
	// behind the baskets, plank seats up to a wall of offices on the far side,
	// chairs on the near one, sawtooth windows under open trusses; two screens
	// back to back over center court. (Its walls and benches in two greys: a
	// school's own colors, SchoolArena paint.)
	gersten: {
		v: 1,
		homeBench: "left",
		tier: 9,
		board: "slab",
		colors: {
			boxFront: "#5a6069",
			leather: "#4a4d55",
			slats: "#62666e",
			tread: "#55565a",
			slab: "#8f8e8a",
			riserL: "#3d3e42",
			concreteL: "#8d8f92",
			plaster: "#d6d4ce",
			cream: "#e6e5e1",
			pilaster: "#3a3d42",
			panel: "#cfc7b4",
			ceiling: "#bdb6a4",
			steel: "#d0cbbd",
			column: "#4c4d50",
			suiteWall: "#cfc6bb",
			wood: "#c2a06a",
			woodLight: "#d2ab74",
			tanEdge: "#b99a62",
		},
	},
	// Levien Gymnasium's (Alex's photos, arenas/college/9-gym-levien): a low
	// white-ceilinged gym across the floor's length, 21 rows of benches up either
	// side, nothing but wall behind the baskets, which hang from the ceiling; two
	// screens on one end's wall, an old scoreboard of bulbs on the other's. (Its
	// benches and painted walls in greys: a school's own colors, SchoolArena
	// paint.)
	levien: {
		v: 1,
		homeBench: "right",
		tier: 9,
		board: "gym",
		hung: true,
		colors: {
			boxFront: "#4a4f59",
			leather: "#7d828c",
			tread: "#4d4e53",
			slab: "#8d8f93",
			riserL: "#54565b",
			concreteL: "#8d8f92",
			plaster: "#d9d5cd",
			cream: "#c9bfa9",
			pilaster: "#4b4f56",
			panel: "#cfdbe6",
			ceiling: "#dcd4c4",
			steel: "#a9a8a4",
			suiteWall: "#1b2438",
			woodLight: "#d9bd92",
			gold: "#7d828c",
		},
	},
	// Hammel Court's (Alex's photos, arenas/college/10-gym-hammel, and two
	// broadcasts): a college's small gym, ten rows of pulled-out bleachers up
	// either side under bare steel joists, a painted wall behind each basket; no
	// screens, a scoreboard of bulbs on each end's wall. (In greys, as Levien's.)
	hammel: {
		v: 1,
		homeBench: "left",
		tier: 10,
		board: "bulbs",
		hung: true,
		clock: { off: 2, z: 14.46, halfW: 0.95, halfH: 1.08, d: 3.44 },
		colors: {
			boxFront: "#454a54",
			leather: "#4a4f59",
			slats: "#8d929c",
			gold: "#a5a9b0",
			pilaster: "#3a3f48",
			tread: "#8b8e92",
			slab: "#a5a8ab",
			riserL: "#5f6266",
			concreteL: "#8d8f92",
			plaster: "#dcdad4",
			panel: "#8f9296",
			ceiling: "#c9bfa4",
			steel: "#d3c9ad",
			wood: "#b9804a",
			woodLight: "#d2ab74",
			tanEdge: "#c25a2a",
		},
	},
	// Kirby Sports Center's (Alex's photos, arenas/college/10-gym-kirby): a tan
	// field house far longer than its stands, white steel and rows of bell lamps
	// under its roof; fifteen rows of chairs up either side, a stand of benches
	// pulled out behind each basket; a small box of four screens over center
	// court. (Its benches and painted end wall in greys: a school's own colors,
	// SchoolArena paint.)
	kirby: {
		v: 1,
		homeBench: "right",
		tier: 10,
		board: "cant",
		colors: {
			boxFront: "#4a4f59",
			leather: "#6b7079",
			tread: "#7b7d80",
			slab: "#575b5f",
			riserL: "#5b5d60",
			concreteL: "#868a8c",
			plaster: "#aea789",
			cream: "#d9d8d2",
			pilaster: "#bdb08a",
			panel: "#b4b6b6",
			ceiling: "#c4c3bc",
			steel: "#d3d2cb",
			column: "#cfcfca",
			suiteWall: "#6f6a58",
			wood: "#b07a3c",
			gold: "#6b7079",
		},
	},
	// Allen Fieldhouse's (photos and plans, arenas/college/2-big-allen): a great
	// hall of eight flats, benches in two colors all the way round, wooden chairs
	// midway along the sides, frames of steel plate up to a low ridge, brick and
	// windows behind the baskets; four screens over a case of digits, a wide one
	// across two of the upper corners. (Its benches, steel and walls in greys: a
	// school's own colors, SchoolArena paint.)
	allen: {
		v: 2,
		homeBench: "left",
		tier: 2,
		board: "marquee",
		colors: {
			boxFront: "#2b2f37",
			leather: "#6a6f79",
			tread: "#33363d",
			pilaster: "#474b53",
			slab: "#77777a",
			brick: "#857a66",
			panel: "#8fa1b3",
			plaster: "#d3d6da",
			ceiling: "#34383f",
			steel: "#565b64",
			concreteL: "#77777a",
		},
	},
	// Louisville's (twenty-odd seat views whose cameras are solved, arenas/college/
	// 1-mega-riverfront): twelve flats, thirty-one rows from the floor back, two
	// floors of suites along the sides, a terrace over each end - one of rows, one
	// of boxes in steps - and an upper deck right round, a zigzag wall behind its
	// ends; two ribbon boards; four bowed screens leaning out, one more over each
	// corner's stands.
	riverfront: {
		v: 1,
		homeBench: "right",
		tier: 1,
		board: "sails",
		seatShell: "#17181b",
		colors: {
			tread: "#3b3b3e",
			slab: "#8d8a83",
			riserL: "#7d7a73",
			concreteL: "#a5a39c",
			plaster: "#5c554e",
			roof: "#454345",
			apron: "#151517",
			cream: "#6b6157",
			tanEdge: "#8f8a82",
			panel: "#33363a",
			suiteWall: "#8c6f4e",
			column: "#3b3f47",
			trim: "#3b3f47",
			ceiling: "#3c3b3d",
			steel: "#666461",
		},
	},
	// The Breslin Center's (photos, seat views and plans, arenas/college/3-large-
	// breslin): sixteen flats all the way round, benches pulled out on the floor
	// under fifteen rows of chairs, a ribbon of screens, nineteen steep rows over
	// it, a curtain rolled up in swags under a white steel roof; four bowed
	// screens over center court.
	breslin: {
		v: 2,
		homeBench: "left",
		tier: 3,
		board: "swell",
		colors: {
			// (Its floor on past the game's, in its brighter light.)
			apron: "#161618",
			boxFront: "#4a4f59",
			leather: "#45474b",
			tread: "#5f5f5d",
			slab: "#5d5e61",
			riserL: "#525251",
			concreteL: "#7a7975",
			plaster: "#7a6752",
			cream: "#d9dadb",
			pilaster: "#8c745a",
			ceiling: "#c9ccd0",
			steel: "#b9bbbd",
		},
	},
	// Pauley Pavilion's (photos and plans, arenas/college/3-large-pauley): eight
	// flats, two decks with a wide open walk between them, padded seats in black
	// shells, a gold ceiling's edge with a ribbon board right round it under dark
	// trusses; four screens leaning out over a ring, a long one low on the wall
	// at each of the floor's corners. (Its walls' fronts and the gold in greys: a
	// school's own colors, SchoolArena paint.)
	pauley: {
		v: 2,
		homeBench: "right",
		tier: 3,
		board: "taper",
		seatShell: "#17181b",
		colors: {
			boxFront: "#2f343d",
			cream: "#67686b",
			tread: "#3b3b3e",
			concreteL: "#8b8a86",
			slab: "#6b6a6b",
			woodLight: "#c79a62",
			woodDark: "#4a3022",
			plaster: "#d5d6d8",
			ceiling: "#77787b",
			steel: "#77797c",
		},
	},
	// Gampel Pavilion's (photos, arenas/college/5-mid-gampel): a drum under a
	// white dome of triangles, four stands cut off for a way out at each corner,
	// a walkway round behind them and an octagon of benches and chairs over it;
	// no board over center court but a wall of screen 120 ft wide over each end.
	// (Its seats, rails and the band along its wall in greys: a school's own
	// colors, SchoolArena paint.)
	gampel: {
		v: 1,
		homeBench: "left",
		tier: 5,
		board: "billboard",
		colors: {
			boxFront: "#2b2f37",
			leather: "#5d636d",
			tread: "#97928a",
			treadL: "#7f7b74",
			slab: "#7f7b74",
			tunnelFloor: "#b39a78",
			riserL: "#77736c",
			concreteL: "#938e85",
			plaster: "#85817b",
			cream: "#a89a86",
			ceiling: "#c9c9c7",
			slats: "#9b9c9d",
			steel: "#8f9092",
		},
	},
	// Thompson-Boling Arena's (its cameras solved off ten photos from its seats,
	// arenas/college/1-mega-thompson-boling): eight flats, thirty rows and
	// twenty-four over a ribbon board all round, two floors of suites along the
	// far side in place of the upper ones, white trusses both ways; four
	// screens swelling out in their middles over a ring, one on a pier in each
	// upper corner. (Its low walls in greys: a school's own, SchoolArena trim.)
	boling: {
		v: 1,
		homeBench: "left",
		tier: 1,
		board: "billow",
		seatShell: "#17181b",
		floor: { side: 4.4, end: 12.3, color: "#17181b" },
		colors: {
			tread: "#3a3a3c",
			concreteL: "#8a8983",
			slab: "#5a5a5c",
			plaster: "#c9c2b0",
			suiteWall: "#cdbf9f",
			suiteFloor: "#5b5148",
			cream: "#d9cdb0",
			column: "#75757a",
			steel: "#c9c4b2",
			ceiling: "#1d1e22",
		},
	},
	// McCarthey Athletic Center's (photos, arenas/college/7-small-mccarthey):
	// eight flats of chairs, a second deck on the sides alone under a low white
	// roof, great white pipe trusses and round columns before it, an open
	// concourse round the ends with a dark band across the building over it;
	// four screens in a steel frame over a ring let down on its own, a long one
	// and a board of digits over each basket. (In greys, as the others.)
	mccarthey: {
		v: 1,
		homeBench: "left",
		tier: 7,
		board: "frame",
		colors: {
			boxFront: "#2b2f36",
			cream: "#a8977d",
			plaster: "#d8cdb2",
			pilaster: "#5d4130",
			brick: "#5b5e64",
			panel: "#cfcdc8",
			column: "#d6d6d2",
			tread: "#55575b",
			slab: "#7a766e",
			riserL: "#a0a3a7",
			concreteL: "#8b867c",
			woodLight: "#d3ae7c",
			woodDark: "#3a2418",
			suiteWall: "#b08a62",
			ceiling: "#a9abac",
			steel: "#b9babb",
		},
	},
	// The Finneran Pavilion's (photos, arenas/college/7-small-finneran): a square
	// hall turned a quarter of a right angle to the floor under four twisted
	// planes of roof on timber beams, chairs and benches up into its corners, a
	// walk with a pale rail right round, steps to stand on behind one basket; one
	// low ring of screens, one more over each corner. (Its seats, bands and
	// fronts in greys: a school's own colors, SchoolArena paint.)
	finneran: {
		v: 1,
		tier: 7,
		board: "hoopla",
		homeBench: "left",
		colors: {
			boxFront: "#2b2f37",
			leather: "#8a919c",
			tread: "#8d8f92",
			treadL: "#8f8f8c",
			riser: "#6d6f72",
			riserL: "#85888b",
			slab: "#a3a29d",
			concreteL: "#3a3b3d",
			plaster: "#c9c4ba",
			cream: "#b9b2a6",
			panel: "#b4b1aa",
			suiteWall: "#595d60",
			column: "#cfcdc6",
			suiteAccent: "#c9c4ba",
			counter: "#6a3a1c",
			woodLight: "#dcc49c",
			ceiling: "#c3b8a2",
			steel: "#cfcdc6",
		},
	},
	// The State Farm Center's (photos and TV, arenas/college/2-big-state-farm-center):
	// round, under one shell of 48 folds of concrete that comes down behind the
	// last row; a deep round stand on the camera's side, a low one over the
	// students' on the other, round ends; suites along the far side alone, boxes
	// over one end; four screens under a square ring, a long one over either
	// side's upper seats. (Its seats, walls and bands in greys: a school's own
	// colors, SchoolArena paint.)
	prairie: {
		v: 1,
		tier: 2,
		board: "visor",
		homeBench: "left",
		floor: { side: 5, end: 13, color: "#9a9ba0" },
		colors: {
			boxFront: "#2b2f37",
			tread: "#6c6b69",
			concreteL: "#9a9894",
			slab: "#8d8983",
			panel: "#a9a7a6",
			column: "#bdb09b",
			cream: "#e6e4e2",
			counter: "#5a3422",
			suiteWall: "#8f8578",
			ceiling: "#a89e97",
			steel: "#cbbfa6",
		},
	},
	// The Fertitta Center's (photos and TV, arenas/college/6-mid-fertitta): rows
	// cut into the ground under a flat white ceiling with a long oval opened in
	// it, a ribbon board right round that; club chairs and tables on the far side
	// under a balcony, the near side straight up; a long low screen on the wall
	// over each end. (Its walls' red in grey: a school's own colors, SchoolArena
	// paint.)
	fertitta: {
		v: 1,
		tier: 6,
		board: "letterbox",
		homeBench: "left",
		colors: {
			boxFront: "#33353a",
			tread: "#77736c",
			riserL: "#6c6861",
			concreteL: "#a39c8e",
			slab: "#a19d97",
			panel: "#dad7d2",
			cream: "#d3d1ce",
			column: "#8f9094",
			ceiling: "#0c0d10",
			steel: "#565a61",
			tunnelWall: "#17181b",
		},
	},
	// The Moody Center's (photos and TV, arenas/college/4-bowl-moody): one bowl of
	// flats to a ribbon board all the way round, a floor of suites over that on
	// three sides under long pale panels leaning in to the roof, the right end
	// open: steps of tables, tall columns before black drapes, a round balcony
	// over them; four leaning screens under the building's name in lights. (Its
	// seats and bands in grey: a school's own colors, SchoolArena paint.)
	moody: {
		v: 1,
		tier: 4,
		board: "prow",
		homeBench: "left",
		colors: {
			tread: "#6f6d70",
			riserL: "#656367",
			concreteL: "#9a979a",
			slab: "#8d8a86",
			panel: "#b9b7b8",
			cream: "#f3efe6",
			column: "#8f8c86",
			steel: "#565a61",
			tunnelWall: "#17181b",
		},
	},
	// The Crisler Center's (photos and TV, arenas/college/3-large-crisler): two
	// rings of flats, a walk between them under a wall of light wood, a ribbon
	// board over each way in off it; its floor's own rows rolled out before a low
	// wall along both sides; a way out through the middle of the right end; pale
	// concrete with the sections' numbers painted on it round the top, open steel
	// over all of it; an eight-sided board. (Its seats and bands in grey: a
	// school's own colors, SchoolArena paint.)
	crisler: {
		v: 1,
		tier: 3,
		board: "turret",
		homeBench: "left",
		floor: { side: 17, end: 11, color: "#42465a" },
		colors: {
			boxFront: "#33353a",
			tread: "#75747a",
			riserL: "#6a696c",
			concreteL: "#868587",
			slab: "#8f8d8b",
			concrete: "#5a5957",
			panel: "#a9a8a4",
			wood: "#94643f",
			woodDark: "#5c3d26",
			steel: "#4a4b4e",
			plaster: "#42465a",
			treadL: "#6c6d72",
			tunnelWall: "#17181b",
			tunnelFloor: "#42465a",
		},
	}, // Neville Arena's (photos and TV, arenas/college/5-mid-neville): eight flats
	// of chairs over a concrete front ten feet up, its floor's own rows rolled
	// out under that along all four sides, a way out through each corner; a
	// balcony of four rows right round with a ribbon board along its front, pale
	// ceiling and wall over it, black steel; one round board, screens all the way
	// round it. (Its seats in grey: a school's own colors, SchoolArena paint.)
	neville: {
		v: 1,
		tier: 5,
		board: "keg",
		homeBench: "left",
		colors: {
			boxFront: "#2b2f37",
			tread: "#77756f",
			riserL: "#8a8780",
			concreteL: "#97948c",
			slab: "#a5a096",
			panel: "#b5afa4",
			slats: "#625d56",
			cream: "#dcd8ce",
			plaster: "#a8a196",
			column: "#8d857a",
			suiteWall: "#6b665e",
			suiteAccent: "#8a8172",
			counter: "#26231f",
			tunnelWall: "#6b665e",
			ceiling: "#26272a",
			steel: "#565860",
		},
	},
	// Hilton Coliseum's (photos and TV, arenas/college/3-large-hilton): one ring
	// of rows over a concrete front, rows pulled out under it along the sides and
	// benches at the ends, screens in its corners' fronts over a way out each; an
	// open walk behind it, a deep balcony right round with a ribbon board on its
	// front, a ceiling of planks round a black octagon; one screen right round a
	// square with round corners, its name standing on it.
	hilton: {
		v: 1,
		tier: 3,
		board: "sleeve",
		homeBench: "right",
		colors: {
			boxFront: "#30333a",
			tread: "#7d7a74",
			riserL: "#87847d",
			concreteL: "#8d8a83",
			slab: "#a8a49b",
			concrete: "#6f6c66",
			cream: "#7a766e",
			plaster: "#8f8b84",
			suiteWall: "#4a4038",
			wood: "#a97e55",
			woodDark: "#17161a",
			ceiling: "#17171a",
			steel: "#2c2d31",
			tunnelWall: "#4b4a48",
		},
	},
	// Coleman Coliseum's (photos and TV, arenas/college/2-big-coleman): two tall
	// banks along the sides, lower ends and corners before them, ways in through
	// all of it with pale walls, a walk behind the ends; folding chairs behind the
	// baskets, two rows on a platform along each side; a barrel vault from end to
	// end in pale strips, a lit band under its edges; a square board with round
	// corners, four more screens under it.
	coleman: {
		v: 1,
		tier: 2,
		board: "cowl",
		homeBench: "left",
		colors: {
			boxFront: "#2b2f37",
			tread: "#64625e",
			riserL: "#5b5955",
			concreteL: "#6a6863",
			slab: "#7e7b75",
			cream: "#cbc7c0",
			panel: "#cfc8b8",
			suiteWall: "#3b3b3d",
			ceiling: "#5c5241",
			plaster: "#6b5a42",
			steel: "#33353a",
			tunnelWall: "#8b8880",
		},
	},
	// United Supermarkets Arena's (photos from its seats, arenas/college/2-big-united):
	// an octagon, thirteen rows from the floor up, a low wall, twelve to eighteen
	// more; suites behind those along the sides, an open walk round the ends and the
	// corners; four upper decks, a ribbon along each, a screen over the corner
	// between each two; a white steel grid under the roof.
	lubbock: {
		v: 1,
		tier: 2,
		board: "pendant",
		homeBench: "left",
		colors: {
			boxFront: "#2b2f37",
			tread: "#7b7d7c",
			riserL: "#6b6c6a",
			concreteL: "#858887",
			slab: "#7f7b74",
			cream: "#d9d3c4",
			panel: "#cfccc5",
			suiteWall: "#1b1d21",
			ceiling: "#6b665f",
			plaster: "#8f8270",
			steel: "#33353a",
			tunnelWall: "#5f5c57",
		},
	},
	// The Marriott Center's (photos from its seats, arenas/college/1-mega-marriott):
	// one bowl dug into the ground, twenty-seven rows with round corners, a way in
	// at each corner down on the floor; a walk with doors in blue pens; nineteen
	// rows of benches with backs above it, all round.
	marriott: {
		v: 1,
		tier: 1,
		board: "ribs",
		homeBench: "left",
		colors: {
			boxFront: "#2b2f37",
			tread: "#827e70",
			riserL: "#77736a",
			concreteL: "#a09a86",
			slab: "#7c7a72",
			cream: "#c9c1a8",
			panel: "#cfccc5",
			plaster: "#a08d6d",
			steel: "#26282d",
			tunnelWall: "#8f897a",
		},
	},
	// John Paul Jones Arena's (photos from its seats and the school's own seat
	// tour, arenas/college/3-large-jpj): a horseshoe of flats, one bowl of rows, ten
	// of the far side's pulled out before a wall; suites along both sides, one deep
	// upper deck round over them; at its open left end a brick wall of tall windows
	// over a stand of benches and a short balcony.
	jpj: {
		v: 1,
		tier: 3,
		board: "brim",
		homeBench: "right",
		floor: { side: 9, end: 12.3, color: "#6f7274" },
		colors: {
			tread: "#7d7c78",
			riserL: "#6d6c69",
			concreteL: "#8d8c88",
			slab: "#85837d",
			cream: "#cdc2a8",
			panel: "#b9b4a8",
			brick: "#6f5145",
			suiteWall: "#28313e",
			suiteAccent: "#6b3426",
			steel: "#2b2e35",
			tunnelWall: "#5f5c57",
		},
	},
	// The CHI Health Center's in Omaha (fifty photos from its seats and the seating
	// chart, arenas/college/1-mega-omaha): flats all the way round, rows on the
	// floor pulled out behind the baskets, suites along both sides over four short
	// rows; the far side's upper deck eight rows deeper than the near one's, the
	// ends' lower than the sides', the right end further back than the left.
	omaha: {
		v: 1,
		tier: 1,
		board: "pillow",
		homeBench: "left",
		seatShell: "#17181b",
		floor: { side: 9, end: 12.3, color: "#74736e" },
		colors: {
			concrete: "#74736e",
			tread: "#807d76",
			riserL: "#6f6d68",
			concreteL: "#8d8a83",
			slab: "#8d8a83",
			cream: "#b89a78",
			panel: "#a5a6a8",
			suiteWall: "#3a3a3f",
			suiteAccent: "#a8653a",
			trim: "#3b3f47",
			tunnelWall: "#3d3f44",
			steel: "#1d1f24",
			ceiling: "#6f6c68",
		},
	},
	// The O'Connell Center's (fifty-nine photos from its seats, arenas/college/
	// 5-mid-oconnell): an octagon under a low dome of steel, ten rows pulled out all
	// round, sixteen fixed ones over a walk with ways in through them, a third ring
	// of nine; a club behind loge seats along the near side, a screen over each
	// corner. Its real scorer's table and benches are on that side, the game's
	// across from it.
	oconnell: {
		v: 1,
		tier: 4,
		board: "hopper",
		homeBench: "right",
		floor: { side: 9, end: 12.3, color: "#77787a" },
		colors: {
			concrete: "#77787a",
			tread: "#6d6d70",
			riserL: "#77777a",
			concreteL: "#8c8b88",
			slab: "#86858a",
			cream: "#a19c92",
			panel: "#a3a2a4",
			suiteWall: "#2c2a2c",
			suiteAccent: "#a88a62",
			boxFront: "#4a4e56",
			slats: "#d9d4c6",
			ceiling: "#b9b4a6",
			green: "#1c2238",
			tunnelWall: "#26272b",
			steel: "#1d1f24",
		},
	},
	// The Xfinity Center's (sixty photos from its seats, arenas/college/
	// 2-big-xfinity): an octagon, ten rows pulled out over the floor and eighteen
	// over those, a steep wall of thirty-one behind the right basket with no upper
	// deck over it, a club of armchairs behind the left one, suites along the sides.
	xfinity: {
		v: 1,
		tier: 2,
		board: "bolster",
		homeBench: "left",
		colors: {
			concrete: "#5a5a5c",
			tread: "#6f6e6b",
			riserL: "#7b7a76",
			concreteL: "#93918c",
			tunnelFloor: "#c2a476",
			slab: "#6c6a68",
			cream: "#c9b48e",
			panel: "#c4b8a2",
			suiteWall: "#5d3530",
			suiteAccent: "#bda888",
			boxFront: "#4a4e56",
			slats: "#8f8d87",
			ceiling: "#26272b",
			tunnelWall: "#1b1c20",
			steel: "#a7a39a",
		},
	},
	// The Schottenstein Center in Columbus (Ohio State, its reference pictures:
	// 1-mega-schott): three rings of seats on one plan, five short flats to each
	// corner, a ring of suites, the press in the near side's last rows; on the floor
	// rows pulled out along the sides and a stand of grey chairs behind each basket.
	schott: {
		v: 2,
		tier: 1,
		board: "convex",
		homeBench: "left",
		colors: {
			concrete: "#5a5a5c",
			tread: "#847a6d",
			riserL: "#8d8375",
			concreteL: "#a89e8f",
			tunnelFloor: "#565554",
			slab: "#d3d1cd",
			cream: "#a89d8b",
			panel: "#b3aa9b",
			suiteWall: "#7c5a3c",
			suiteAccent: "#c2a883",
			boxFront: "#4a4e56",
			slats: "#8f8d87",
			ceiling: "#232326",
			tunnelWall: "#1c1b1b",
			steel: "#4a4845",
		},
	},
	// Carver-Hawkeye Arena in Iowa City (Iowa, its reference pictures:
	// 3-large-carver): one smooth oval of seats sunk in the ground up to an open
	// walk, black chairs pulled out on the floor along the sides, the students' own
	// stand behind one basket; a roof of eight sides hung from white trusses, two
	// cloths let into its middle, round ducts at its corners.
	carver: {
		v: 1,
		tier: 3,
		board: "facet",
		homeBench: "right",
		colors: {
			concrete: "#77766f",
			tread: "#66675f",
			riserL: "#6f7068",
			concreteL: "#7c7d74",
			slab: "#8d8a82",
			cream: "#d9d3c2",
			panel: "#cfcabb",
			boxFront: "#4a4e56",
			slats: "#b9b4a4",
			ceiling: "#8c897f",
			plaster: "#54585e",
			tunnelWall: "#2a2c30",
			steel: "#d5d0c0",
		},
	},
	// Matthew Knight Arena in Eugene (Oregon, its reference pictures:
	// 4-bowl-knight): eight straight sides in bare concrete and black chairs, one
	// end the students' benches on a wall with a long wall slanting down each side
	// of it, a loge under the upper deck everywhere else; the board an open ring
	// with a big O standing in it.
	knight: {
		v: 1,
		tier: 4,
		board: "hollow",
		homeBench: "right",
		colors: {
			concrete: "#5c5b58",
			tread: "#6c6b68",
			riserL: "#77756f",
			concreteL: "#8a8884",
			tunnelFloor: "#4c4d51",
			cream: "#c9bfa6",
			boxFront: "#4a4e56",
			woodLight: "#c9b58e",
			suiteCeil: "#a39e92",
			tunnelWall: "#1c1b1b",
			suiteAccent: "#7d7b78",
			steel: "#3e4148",
		},
	},
	// Hinkle Fieldhouse in Indianapolis (Butler, its reference pictures:
	// 5-mid-hinkle): a hall of 1928 on ten steel arches, a stand down each side
	// in three flights with a walk between them, a balcony over each end with
	// bleachers in under it, windows high in the brick and two rows of them up
	// the roof; one board, round at its corners, the hall's name on its cap.
	// (The balconies' fronts are a school's own color, SchoolArena paint.)
	hinkle: {
		v: 1,
		tier: 5,
		board: "cameo",
		homeBench: "left",
		colors: {
			concrete: "#7d7b76",
			tread: "#8a8883",
			riserL: "#7f7d78",
			concreteL: "#8d8a84",
			slab: "#5c5d60",
			tunnelFloor: "#77746e",
			tunnelWall: "#1b1c20",
			cream: "#4b483f",
			ceiling: "#b5ab9a",
			plaster: "#46566a",
			brick: "#54402f",
			alum: "#a8abae",
			wood: "#5d4a35",
			woodLight: "#b09a72",
			woodDark: "#5a3524",
			steel: "#4a463d",
			boxFront: "#4a4e56",
		},
	},
	// Minnesota, The Barn. Keep the raised-floor building out of the
	// rotating pool so existing schools keep their assigned venues.
	barn: {
		v: 7,
		tier: 3,
		homeBench: "left",
		board: "barn",
		// Edge of the wood from barn_deck.py. Courtside people still use z = 0.
		floor: { side: 7.5, end: 7.5, color: "#646467" },
		colors: {
			steel: "#646c77",
			cream: "#b9aa97",
			tread: "#84817d",
			ceiling: "#515862",
		},
	},
};
export const collegeBowlKey = (
	seats: number | undefined,
	sid?: number,
): string => {
	const entries = Object.entries(COLLEGE_BOWLS).filter(
		([key, b]) => key !== "barn" && (seats ?? 0) >= (b.from ?? 0),
	);
	const domes = entries.filter(([, b]) => b.from !== undefined);
	if (domes.length > 0) {
		return domes[(sid ?? 0) % domes.length]![0];
	}
	const tier = collegeArenaTier(seats);
	// (A size not built yet, one built on each side of it: the bigger.)
	const off = (b: { tier: number }) =>
		Math.abs(b.tier - tier) + (b.tier > tier ? 0.5 : 0);
	const d = Math.min(...entries.map(([, b]) => off(b)));
	const nearest = entries.filter(([, b]) => off(b) === d);
	return nearest.length > 0
		? nearest[(sid ?? 0) % nearest.length]![0]
		: DEFAULT_ARENA;
};

// A school's own building from School Info (see SchoolArena): the game's
// building it is - under a key of its own when the file has its branded
// copy or only its paint (the game's copy of the building, in its colors),
// what the file has kept by it - or undefined, a building the game doesn't
// have.
const OWN_FILES = new Map<
	string,
	{
		files?: { bin: string; light: string };
		paint?: SchoolArena["paint"];
	}
>();
export const ownBowlKey = (own: SchoolArena): string | undefined => {
	if (!Object.hasOwn(COLLEGE_BOWLS, own.building)) {
		return undefined;
	}
	const { bin, light, paint } = own;
	const files = bin && light ? { bin, light } : undefined;
	if (!files && !paint) {
		return own.building;
	}
	const key = `${own.building}|${files?.bin ?? `paint:${JSON.stringify(paint)}`}`;
	OWN_FILES.set(key, { files, paint });
	return key;
};
// The floor a building has round the court, where it is its own.
export const buildingFloor = (key: string): OwnFloor | undefined =>
	ARENA_BOWLS[key]?.floor ?? collegeBuilding(key)?.floor;
// Whether a building is from before there were screens (see ArenaBowl.old).
export const isOldBuilding = (key: string): boolean => !!ARENA_BOWLS[key]?.old;
export const oldFronts = (key: string): OldFronts | undefined =>
	ARENA_BOWLS[key]?.fronts;
// Whose files a building is drawn from: its own - or, the same one in other
// years, that one's (and a school's own copy, the building's).
// Read once per page. The mesh, lightmap and furniture must never
// switch independently while a game or a cached bowl is loaded.
export const barnDeckFor = (key: string | undefined) =>
	raisedBarn && key === "barn" ? { side: 7.5, end: 7.5, drop: 2 } : undefined;

export const builtAs = (key: string): string => {
	const building = key.split("|")[0]!;
	return ARENA_BOWLS[building]?.file ?? building;
};
// The board a building has of its own, whoever plays there.
export const buildingBoard = (
	key: string,
): BoardStyle | BuildingBoard | undefined =>
	ARENA_BOWLS[key]?.board ?? collegeBuilding(key)?.board;
// (What it is painted, in a school's own copy of it the school's own first.)
export const buildingColors = (key: string): ArenaBowl["colors"] => {
	const colors = ARENA_BOWLS[key]?.colors ?? collegeBuilding(key)?.colors;
	const paint = OWN_FILES.get(key)?.paint;
	return paint ? { ...colors, ...paint } : colors;
};
// Whether the home team's bench is the left one there (see geometry.ts) - or,
// not a building of the game's (a team without one of its own), in the one
// it plays in instead.
export const homeBenchLeft = (key: string): boolean =>
	(ARENA_BOWLS[key] ?? collegeBuilding(key) ?? ARENA_BOWLS[DEFAULT_ARENA]!)
		.homeBench === "left";
// The college building a key is (a school's own copy of one, that one).
export const collegeBuilding = (key: string) =>
	COLLEGE_BOWLS[key.split("|")[0]!];

// Whether a building is this team's own, whatever the season.
export const isHomeOf = (
	key: string,
	home: { abbrev?: string; region?: string } | undefined,
): boolean =>
	!!ARENA_BOWLS[key]?.homes.some(
		(h) => h.abbrev === home?.abbrev && h.region === home.region,
	);

// A team's own building in a season: the one it played in then or, before
// any of its built ones opened, the first of them to. (Its own by its town
// too: a team that moved doesn't take the new town's back with it. And none
// it has moved out of.)
export const ownArena = (
	arenas: Record<string, Pick<ArenaBowl, "homes">>,
	home: { abbrev?: string; region?: string },
	season = Infinity,
): string | undefined => {
	let then: { key: string; from: number } | undefined;
	let next: { key: string; from: number } | undefined;
	for (const [key, { homes }] of Object.entries(arenas)) {
		for (const { abbrev, region, from, to = Infinity } of homes) {
			if (abbrev !== home.abbrev || region !== home.region || season > to) {
				continue;
			}
			if (from <= season) {
				if (!then || from > then.from) {
					then = { key, from };
				}
			} else if (!next || from < next.from) {
				next = { key, from };
			}
		}
	}
	return (then ?? next)?.key;
};

export const arenaBowlKey = (
	home: { abbrev?: string; region?: string } | undefined,
	season: number | undefined,
	// A school's (see collegeBowlKey): its seats that night, its sid, its
	// own building if School Info gives it one.
	school?: { seats: number | undefined; sid?: number; own?: SchoolArena },
): string => {
	if (school) {
		if (!school.own && atPanAm(home, school.sid, season)) return "college4";
		if (!school.own && atKohl(home, school.sid, season)) return "college2";
		if (!school.own && atMackey(home, school.sid, season)) return "college3";
		if (!school.own && atRupp(home, school.sid, season)) return "college1";
		if (
			!school.own && season === 2027 && home?.abbrev === "WAS" &&
			(home.region === "Washington" || home.region === "Georgetown") &&
			school.sid !== undefined && BUILT_IN_ABBREVS[school.sid] === "WAS"
		) {
			return "washington";
		}
		if (
			!school.own && season === 2026 && home?.region === "Memphis" &&
			home.abbrev === "MEM" && school.sid !== undefined &&
			BUILT_IN_ABBREVS[school.sid] === "MEM"
		) {
			return "memphis";
		}
		// Marquette shares the Bucks' measured bowl and centerhung.
		// Keep the school out of the capacity lottery and the pro home list.
		if (
			!school.own &&
			season === 2026 &&
			home?.abbrev === "MIL" &&
			(home.region === "Marquette" ||
				(home.region === "Milwaukee" && school.sid !== undefined &&
					BUILT_IN_ABBREVS[school.sid] === "MIL"))
		) {
			return "milwaukee";
		}
		return (
			(school.own ? ownBowlKey(school.own) : undefined) ??
			(home?.abbrev === "MIN" &&
			(school.seats === 14625 ||
				// A league exhibition may have no season row for capacity.
				// Require both identifiers when the seat count is missing.
				(school.seats === undefined &&
					!school.own &&
					(home.region === "Minnesota" ||
						(home.region === "Minneapolis" &&
							school.sid !== undefined &&
							BUILT_IN_ABBREVS[school.sid] === home.abbrev))))
				? "barn"
				: collegeBowlKey(school.seats, school.sid))
		);
	}
	return (home && ownArena(ARENA_BOWLS, home, season)) ?? DEFAULT_ARENA;
};
const urlsOf = (asked: string | undefined) => {
	const own = asked ? OWN_FILES.get(asked)?.files : undefined;
	if (own) {
		return own;
	}
	if (barnDeckFor(asked)) {
		return {
			bin: "/img/arena/bowl-barn-deck.bin?v=3",
			light: "/img/arena/bowl-barn-deck-light.webp?v=3",
		};
	}
	const key = asked && builtAs(asked);
	const college = key ? COLLEGE_BOWLS[key] : undefined;
	const a = key
		? (ARENA_BOWLS[key] ?? (college ? { v: college.v, homes: [] } : undefined))
		: undefined;
	return a
		? {
				bin: `/img/arena/bowl-${key}.bin?v=${a.v}`,
				light: `/img/arena/bowl-${key}-light.webp?v=${a.v}`,
			}
		: { bin: URL, light: LIGHT_URL };
};

// How low a building's ceiling comes over the court (feet): a camera may be
// stood higher than that, in a low one.
const CEILINGS = new Set([
	BOWL_MATERIALS.indexOf("roof"),
	BOWL_MATERIALS.indexOf("ceiling"),
]);
export const ceilingOver = (
	bowl: Pick<Bowl, "points" | "unit" | "pos" | "lightMat">,
): number => {
	let low = Infinity;
	for (let i = 0; i < bowl.points; i++) {
		if (!CEILINGS.has(bowl.lightMat[i * 4 + 3]!)) {
			continue;
		}
		const x = bowl.pos[i * 3]! * bowl.unit;
		const y = bowl.pos[i * 3 + 1]! * bowl.unit;
		if (x >= 0 && x <= COURT_W && y >= 0 && y <= COURT_H) {
			low = Math.min(low, bowl.pos[i * 3 + 2]! * bowl.unit);
		}
	}
	return low;
};
// Whether a camera this high up is over it: down through it he sees the floor,
// so its faces turned the other way aren't drawn, nor what is hung under it
// (see bowlChunks.ts roofFrom). (It falls away on the way out to the walls.)
const CEILING_FALLS = 6;
export const overCeiling = (z: number, ceiling: number) =>
	z > ceiling - CEILING_FALLS;

// And out over its stands, where a roof comes down toward the walls (Hinkle
// Fieldhouse's, the cloth over its balconies: 60 ft up over the floor's ends,
// under 40 at the walls): how high the ceiling is over each place there, by
// squares so many feet across, each with its own slope - none (Infinity) where it has no ceiling, or
// seats up over it: the underside of another deck.
// (And so far down from it, too: its battens, and what a camera right at it
// would see of nothing else.)
const ROOF_CELL = 6;
const ROOF_THICK = 2;
export const roofOver = (
	bowl: Pick<
		Bowl,
		"index" | "opaque" | "unit" | "pos" | "lightMat" | "seat" | "seats"
	>,
): ((x: number, y: number) => number) => {
	const { index, pos, unit: u, lightMat, seat } = bowl;
	const cells = new Map<number, { z: number; x: number; y: number }>();
	const cellOf = (x: number, y: number) =>
		Math.floor(x / ROOF_CELL) * 4096 + Math.floor(y / ROOF_CELL);
	for (let t = 0; t < bowl.opaque; t += 3) {
		const [a, b, c] = [index[t]!, index[t + 1]!, index[t + 2]!];
		if (!CEILINGS.has(lightMat[a * 4 + 3]!)) {
			continue;
		}
		const [ax, ay, az] = [pos[a * 3]!, pos[a * 3 + 1]!, pos[a * 3 + 2]!];
		const [bx, by, bz] = [pos[b * 3]!, pos[b * 3 + 1]!, pos[b * 3 + 2]!];
		const [cx, cy, cz] = [pos[c * 3]!, pos[c * 3 + 1]!, pos[c * 3 + 2]!];
		const all = (by - cy) * (ax - cx) + (cx - bx) * (ay - cy);
		if (all === 0) {
			continue;
		}
		const from = (p: number, q: number, r: number) =>
			Math.floor((Math.min(p, q, r) * u) / ROOF_CELL);
		const to = (p: number, q: number, r: number) =>
			Math.floor((Math.max(p, q, r) * u) / ROOF_CELL);
		for (let i = from(ax, bx, cx); i <= to(ax, bx, cx); i++) {
			for (let j = from(ay, by, cy); j <= to(ay, by, cy); j++) {
				// (By the middle of the square.)
				const x = ((i + 0.5) * ROOF_CELL) / u;
				const y = ((j + 0.5) * ROOF_CELL) / u;
				const p = ((by - cy) * (x - cx) + (cx - bx) * (y - cy)) / all;
				const q = ((cy - ay) * (x - cx) + (ax - cx) * (y - cy)) / all;
				if (p < 0 || q < 0 || p + q > 1) {
					continue;
				}
				const cell = i * 4096 + j;
				const z = (p * az + q * bz + (1 - p - q) * cz) * u;
				if (z > (cells.get(cell)?.z ?? -Infinity)) {
					cells.set(cell, {
						z,
						x: ((by - cy) * (az - cz) + (cy - ay) * (bz - cz)) / all,
						y: ((cx - bx) * (az - cz) + (ax - cx) * (bz - cz)) / all,
					});
				}
			}
		}
	}
	for (let i = 0; i < bowl.seats * 4; i += 4) {
		const cell = cellOf(seat[i]! * u, seat[i + 1]! * u);
		if (seat[i + 2]! * u > (cells.get(cell)?.z ?? Infinity)) {
			cells.delete(cell);
		}
	}
	return (x, y) => {
		const cell = cells.get(cellOf(x, y));
		if (!cell) {
			return Infinity;
		}
		const off = (v: number) =>
			v - (Math.floor(v / ROOF_CELL) + 0.5) * ROOF_CELL;
		return cell.z - ROOF_THICK + off(x) * cell.x + off(y) * cell.y;
	};
};

// ITS FILES FETCHED AHEAD, nothing of them kept here: while a game is built
// before there is a court on the page, say (see Court3D's useBuiltFirst). A few
// MB, the one thing in a game's 3D that is another game's - on a poor
// connection as long as all the rest of its start - and the court, once it
// asks, has them from this device: its own store of them (see public/sw.js),
// or the browser's.
const aheadOf = new Set<string>();
export const fetchBowlAhead = (key: string) => {
	if (typeof fetch === "undefined" || loadingKey === key || aheadOf.has(key)) {
		return;
	}
	aheadOf.add(key);
	const { bin, light } = urlsOf(key);
	void Promise.all(
		[bin, light].map(async (url) => {
			const reader = (await fetch(url)).body?.getReader();
			while (reader && !(await reader.read()).done) {
				// (Let go of as it comes.)
			}
		}),
	)
		.catch(() => {
			// (The court asks again.)
		})
		.then(() => {
			aheadOf.delete(key);
		});
};

// One building kept at a time (each is a few MB): the one last asked for.
let loadingKey: string | undefined;
let loading: Promise<Bowl | undefined> | undefined;
let loaded: Bowl | undefined;
export const loadBowl = (key?: string): Promise<Bowl | undefined> => {
	if (loading && loadingKey === key) {
		return loading;
	}
	const fetchBowl = (from: string | undefined) => {
		const { bin, light } = urlsOf(from);
		// (A school's own copy: in the building's own light.)
		const building = from ? builtAs(from) : "";
		return fetch(bin)
			.then((r) => (r.ok ? r.arrayBuffer() : Promise.reject(new Error("none"))))
			.then((buf) => {
				const b = parseBowl(buf);
				return {
					...b,
					house: houseLight(b, STANDS_ON_TV[building]),
					down: downLight(FLOOR_ON_TV[building]),
					key,
					homeLeft: homeBenchLeft(key ?? DEFAULT_ARENA),
					light,
				};
			});
	};
	loadingKey = key;
	loaded = undefined;
	// (A real building that won't load: the made-up one in its place - a
	// school's own copy, the game's copy of it first.)
	const p: Promise<Bowl | undefined> = fetchBowl(key)
		.catch(() =>
			key && OWN_FILES.has(key)
				? fetchBowl(key.split("|")[0])
				: Promise.reject(),
		)
		.catch(() => (key ? fetchBowl(undefined) : Promise.reject()))
		.then((b) => {
			if (loading === p) {
				loaded = b;
			}
			return b;
		})
		.catch(() => undefined);
	loading = p;
	return p;
};
// ITS SEATS ALONE, for the chart of them (see SeatPicker.tsx): the court may
// have the building on a thread of its own - and all the rest of it is
// megabytes.
export const loadBowlSeats = async (
	key?: string,
): Promise<Pick<Bowl, "seats" | "seat" | "unit" | "homeLeft">> => {
	const here = bowlLoaded(key);
	if (here) {
		return here;
	}
	const from = (bin: string) =>
		fetch(bin).then((r) =>
			r.ok ? r.arrayBuffer() : Promise.reject(new Error(`${r.status}`)),
		);
	// (A school's own copy: that file, or the game's copy of it.)
	const [building, own] = key?.split("|") ?? [];
	const game = () => from(urlsOf(building).bin);
	const file = own?.startsWith("paint:") ? undefined : own;
	const buf = await (file ? from(file).catch(game) : game());
	const parts = bowlParts(buf);
	return {
		unit: parts.unit,
		...seatsIn(buf, parts),
		homeLeft: homeBenchLeft(key ?? DEFAULT_ARENA),
	};
};
// (Done with, not to be shown again on this device: see stillTaker.ts.)
export const bowlLetGo = () => {
	loadingKey = undefined;
	loading = undefined;
	loaded = undefined;
};
export const bowlLoaded = (key?: string): Bowl | undefined =>
	loaded && loaded.key === key ? loaded : undefined;

// THE CAMERA AS THE CARD TAKES IT: a 4 x 4 matrix (column by column) from
// the world's feet to the card's clip space, the same picture project
// (camera.ts) makes - upright or not - with how far off as its depth, so
// what is nearer covers what is behind it, and what is behind the camera
// is cut off rather than flung across the picture.
export const BOWL_NEAR = 1;
export const BOWL_FAR = 3000;
export const bowlMatrix = (cam: Camera): Float32Array => {
	const { pos, right, up, fwd, f, cx, cy, viewW: W, viewH: H, upright } = cam;
	// Each of the camera's sums as a row: [x, y, z, 1] -> a number. Upright,
	// what is measured is the spot on the floor under the point - and its
	// height is added straight up the picture (see project).
	const row = (v: { x: number; y: number; z: number }, z: number) => [
		v.x,
		v.y,
		z,
		-(v.x * pos.x + v.y * pos.y + v.z * pos.z),
	];
	const w = row(fwd, upright ? 0 : fwd.z);
	const r = row(right, upright ? 0 : right.z);
	const u = row(up, upright ? 1 : up.z);
	const A = (BOWL_FAR + BOWL_NEAR) / (BOWL_FAR - BOWL_NEAR);
	const B = (-2 * BOWL_FAR * BOWL_NEAR) / (BOWL_FAR - BOWL_NEAR);
	const ax = 2 * (cx / W) - 1;
	const ay = 1 - 2 * (cy / H);
	const m = new Float32Array(16);
	for (let k = 0; k < 4; k++) {
		const clipX = ax * w[k]! + ((2 * f) / W) * r[k]!;
		const clipY = ay * w[k]! + ((2 * f) / H) * u[k]!;
		const clipZ = A * w[k]! + (k === 3 ? B : 0);
		m[k * 4] = clipX;
		m[k * 4 + 1] = clipY;
		m[k * 4 + 2] = clipZ;
		m[k * 4 + 3] = w[k]!;
	}
	return m;
};

// Where a point comes out on the picture by that matrix (for the tests):
// x, y in the picture's px, and how far off.
export const bowlProject = (
	m: Float32Array,
	cam: Camera,
	p: { x: number; y: number; z: number },
) => {
	const c = [0, 1, 2, 3].map(
		(i) => m[i]! * p.x + m[4 + i]! * p.y + m[8 + i]! * p.z + m[12 + i]!,
	);
	const w = c[3]!;
	return {
		x: ((c[0]! / w + 1) / 2) * cam.viewW,
		y: ((1 - c[1]! / w) / 2) * cam.viewH,
		depth: w,
	};
};
