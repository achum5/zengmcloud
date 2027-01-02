import {
	sourceDecoded,
	loadSource,
	type PicSource,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "../canvases.ts";
import { coarseHere } from "../here.ts";
import { KEEP_MS, letGoOf, unusedFor } from "../letGo.ts";
import { SCREEN_GLSL } from "../screenLight.ts";
import { TONE_N, toneTexture } from "../toneTable.ts";
import type { Camera } from "../camera.ts";
import { COURT_H, COURT_W } from "../geometry.ts";
import type { BoardPic } from "../jumbotron.ts";
import type { VenueName } from "../../../../../common/types.ts";
import { buffer, compileSoon, css, type Prog } from "./gl.ts";
import { PerGame, putOn } from "./turns.ts";

// THE BOARD OVER CENTER COURT, BUILT IN BLENDER (see
// tools/court3d-arena/scoreboard.py) - its housing, the bezels round its
// screens, the speakers hung round it, the deck on top and the cables up to
// the catwalk, their light baked by Cycles under the bowl's court lights -
// drawn on the card with its screens live: each a region of one picture
// (the atlas), painted by the page when what it shows changes (the score,
// the clock, the building's shows - see jumbotron.ts boardPicture) and sent
// up that region alone. The screens give off their own light: an LED's
// pixels up close, dimmer seen from off to the side.
//
// The file, little-endian:
//   header: "BORD", version, points, indices (u32 each); feet a unit of
//     position, the brightest light (f32 each); bytes an index, the
//     lightmap's size, bytes of the note (u32 each)
//   the note: JSON - the atlas's size, its regions, the box round it all
//   points: x, y, z (i16 each, in units) and a pad; u, v (u16 each: a
//     screen's place in the atlas); its place in the lightmap (u16 each);
//     its material and which way it faces (x, y, z: 0-255 for -1 to 1)
//     (u8 each)
//   indices: the triangles, padded to 4

export const BOARD_STYLES = ["cube", "tower", "halo", "ring", "wide"] as const;
export type BoardStyle = (typeof BOARD_STYLES)[number];
// One building's own (see bowlData.ts buildingBoard): Chaifetz Arena's four
// boards over the bowl's corners (scoreboard.py's build_corners); Cleveland's
// four big screens leaning in, in an open frame (its build_lean);
// Charlotte's eight-sided ones, honeycombs between them (its build_comb);
// Boston's four leaning screens under two round rings, the building's name on
// top (its build_garden); New
// York's, its faces bowed, a ring with the name on it over them (its
// build_drum); Los Angeles's one screen right round, the name's ring over it,
// two big ones over an end (its build_round); San Francisco's four bowed ones
// under a ring, more out over the stands (its build_bay); Miami's two
// rings over four curved screens, a ball of them in the middle (its
// build_rings); Philadelphia's two long ones bent in, two bands bent out over
// them (its build_bow); Chicago's four big ones round a drum of screen
// between two rings, the name at each end of the stands (its build_loop);
// Dallas's four bowed ones over a strip of them, more inside, one over each
// end (its build_skirt); Denver's two long ones between two end slabs, a band
// round the top (its build_wedge); Phoenix's four bowed ones edge to edge, more
// along the sides and over the ends (its build_quad); San Antonio's four
// leaning ones, a band over them, more under it facing in, one out over each
// corner (its build_tilt); Milwaukee's four alike
// leaning out, narrow ones between them (its build_flare); Oklahoma City's four
// edge to edge under a band out over their tops, more under them facing in,
// one over each end (its build_wrap); Houston's one screen right round a box
// with round corners, another round its inside (its build_sweep); Minnesota's
// four between open towers of steel, under a round band and a wider ring of truss
// with the name on it (its build_hoop);
// Detroit's four tall ones edge to edge, four more in under them (its
// build_block); Indiana's long one, six more over the ends (its build_vault);
// Atlanta's one bowed screen right round, open under, boards over all four
// corners (its build_barrel); Orlando's one right round an oval, another round
// its inside, a long one bent round each corner (its build_oval); Brooklyn's
// four leaning in at their feet under four more and a ring with the name
// standing on it (its build_crown); Washington's three rings of screen, the
// name round the top one, a round one under them, a flat one over each corner
// (its build_tiers); Memphis's one right round a square with bowed sides, two
// more inside it (its build_cushion);
// New Orleans's two wide ones set deep in between two end slabs, a band right
// round over them (its build_brow); Utah's eight leaning in at their feet, the
// name under the big ones, four small ones tipped down under them, a long one
// over each corner (its build_lantern);
// Sacramento's four leaning in at their feet under a long ring whose sides bend
// in, a tall one either side of each wide one, the name standing on it (its
// build_waist);
// Los Angeles's other one, a ring round the whole floor, a screen right round
// its outside and another round its inside, the name under it (its build_egg);
// Portland's four bowed out a little with the score along their feet, a ring
// and four more under them, one bent along the wall over each corner and a
// long low one across each end (its build_bulge);
// Foster Pavilion's none over the floor, a wide one with a gabled top before
// each end wall (its build_gable); the Dean Dome's none over the floor, a long
// one out over each corner (its build_quarters); the Spanos Center's none over the floor either,
// one on the wall over three of its corners' doors (its build_lodge);
// the Robins Center's low drum with a round sheet under it, a big screen
// between two signs over each corner (its build_disc); the Reilly Center's two
// back to back, together at their feet, one of the score on each end wall (its
// build_fold); Reese Court's none over the floor, a row of them flat on each
// end's wall (its build_wall); the Smith Center's four leaning in at their feet
// under a black hood on its low ceiling, the score on a ring under them, a small
// one on the wall by two corners (its build_hood); Gersten Pavilion's two back to
// back, upright, each the picture between a panel per team over the score, a
// small one on an end's wall (its build_slab); Levien Gymnasium's none over the
// floor, two big screens on one end's wall and an old scoreboard of bulbs on the
// other's (its build_gym); Hammel Court's none either, a scoreboard of bulbs on
// each end's wall, the one longer than the other (its build_bulbs); Kirby Sports
// Center's a small box of four leaning in at their feet, the score along the foot
// of each, a mark on its black corners and under it, two old ones on an end's
// wall (its build_cant); Allen Fieldhouse's four over a painted case of digits,
// the team's name in letters standing on top, four more in under it, a wide one on
// the walls across two of the upper corners (its build_marquee); Assembly Hall's
// two long ones and two short held apart on bare trusses, a panel per team beside
// each picture, the name standing on it (its build_trestle); McKale Center's
// four leaning in at their feet between two round rings, the name along the sill
// under each, a long low one over each end (its build_tub); the Breslin Center's
// four bowed out, sharp corners between them, a lit line over and under (its
// build_swell); the JMA Wireless Dome's four 62 ft wide over the middle of its
// football field, a ring round their inside, one on each end's wall, one across a
// corner and the score on the back of the stand across the field (its
// build_stadium); Pauley Pavilion's four
// leaning out over their feet, the panels between them narrower down, under a
// crown with the building's name on it, over a ring and a drum, a long one low
// on the wall across each of the floor's corners (its build_taper); Bud Walton
// Arena's four leaning out the same way under a head of lit letters, black
// corners narrower down between them, six hangs of speakers round it (its
// build_trunk); Gampel Pavilion's none over the floor, a wall of screen 120 ft
// wide over each end (the score, a panel per team and the picture side by side),
// the team's name in letters on top (its build_billboard); the Finneran
// Pavilion's one low ring, a mark under it, and a screen over each corner of the
// floor's stands (its build_hoopla); the State Farm Center's four leaning out
// under a square ring with its name in letters on top, over a round one, a
// long one over either side's upper seats (its build_visor); the Fertitta
// Center's none over the floor, a long low one on the wall over each end, off to
// one side of it (its build_letterbox); the Moody Center's four leaning out,
// the building's name in lights over each, bare black steel between them, a
// square ring under them (its build_prow); the Crisler Center's eight upright
// ones round its top, the building's name round under a ring of them, four
// leaning in at their feet (its build_turret); Neville Arena's one round
// screen in four, a band over them and one under, narrower, a mark on its foot
// (its build_keg); Hilton Coliseum's one right round a square with round
// corners, the name standing on it, two more inside facing in (its
// build_sleeve); Coleman Coliseum's square with round corners, a mark under it
// between four more facing in (its build_cowl); United Supermarkets Arena's four
// leaning out round a black box, the team's mark tall round each of its corners,
// a ring under them let down in the middle of each side (its build_pendant);
// the Marriott Center's four with ribs of steel in the corners between them round
// a mark that faces the floor, a wide ring over them with the names on (its
// build_ribs); John Paul Jones Arena's four leaning in at their feet, posts of
// screen narrower down between them, the score's ring under them and a wide lit one
// over them, both square with bowed sides, two more in under it tipped down (its
// build_brim); the CHI Health Center's one screen right round a bowed square with
// very round corners, a lit band under it, four small ones in under that and the
// building's name standing on its top (its build_pillow); the O'Connell Center's
// four leaning in at their feet under a square box of the score, a round ring under
// them, the name standing round its top (its build_hopper); the Xfinity Center's
// loop of screen round a box with round corners, the score under it and the
// names over it, four in under that and the building's name on its top (its
// build_pillow too); Carver-Hawkeye Arena's four leaning in at their feet, a
// painted badge in each corner between them, a round mark under it, a long one over
// each side's upper seats and each end's (its build_facet).
// "hollow" is Matthew Knight Arena's: a round frame open in the middle with a big
// O standing in it each way, four screens leaning in under its top ring, the
// score's ring at its foot with a flat O under that; and a board over each corner
// (its build_hollow).
// Before there were screens: the Boston Garden's funnel of digits between two painted signs, 1970
// to 1995 (its build_funnel), and the four panels of dials it had till then, a
// clock with the time of day standing on each (its build_dials); Chicago
// Stadium's three: the same dials hung lower, a red face of bulbs over a clock
// (its build_keystone), four of colored lamps in a red case (its build_matrix);
// the Forum's bowed face of bulbs, without and with four signs hung over it (its
// build_arch), and the violet one of eight sides after that (its build_octagon);
// the Spectrum's bulbs in a cream rim (its build_rim) and the six screens over a
// box of scores that came after it (its build_vision); the Oakland Coliseum
// Arena's drum (its build_saucer), and the two it had once it was rebuilt: four
// leaning screens under a ring (build_diadem), a big one of four curved sides
// between two (build_goblet); the Palace of Auburn Hills's three: a black box
// between four tall posts (build_mast), four screens between two rings (dark at first) under a box
// of scores (build_collar), four great ones round an engine (build_piston);
// Arco Arena's two pictures in the same case, with its corners' boards and the
// lit signs along its upper level (build_arco);
// KeyArena's eight sides, four screens and four of digits (build_key_eight), and
// the two of the Seattle Center Coliseum before it: a small dark box
// (build_coliseum_box), four faces of lamps (build_coliseum_lamps);
// Memorial Coliseum's two: a grey box (build_memorial_box), a cube of screens with
// the men's numbers up at an end (build_memorial_cube).
// The four-sided one again, at a college's
// sizes: a big building's, Rupp Arena's, Cameron Indoor's (its CUBES).
export const BUILDING_BOARDS = [
	"corners",
	"lean",
	"comb",
	"garden",
	"drum",
	"round",
	"bay",
	"rings",
	"bow",
	"loop",
	"skirt",
	"wedge",
	"belt",
	"quad",
	"tilt",
	"flare",
	"wrap",
	"sweep",
	"hoop",
	"block",
	"vault",
	"barrel",
	"oval",
	"tiers",
	"cushion",
	"crown",
	"brow",
	"lantern",
	"egg",
	"bulge",
	"waist",
	"gable",
	"quarters",
	"lodge",
	"disc",
	"fold",
	"wall",
	"hood",
	"slab",
	"gym",
	"bulbs",
	"cant",
	"marquee",
	"trestle",
	"tub",
	"swell",
	"stadium",
	"hoopla",
	"visor",
	"prow",
	"turret",
	"keg",
	"sleeve",
	"cowl",
	"pendant",
	"ribs",
	"brim",
	"pillow",
	"hopper",
	"bolster",
	"convex",
	"facet",
	"hollow",
	"cameo",
	"barn",
	"sails",
	"taper",
	"billow",
	"billboard",
	"letterbox",
	"frame",
	"trunk",
	"kohl",
	"mackey",
	"campus",
	"campusLarge",
	"campusMid",
	"campusSmall",
	"funnel",
	"dials",
	"timer",
	"keystone",
	"matrix",
	"arch",
	"archSigns",
	"octagon",
	"rim",
	"vision",
	"saucer",
	"diadem",
	"goblet",
	"mast",
	"collarBare",
	"collar",
	"piston",
	"arcoTwo",
	"arcoLcd",
	"arcoLed",
	"keyEight",
	"coliseumBox",
	"coliseumLamps",
	"memorialBox",
	"memorialCube",
	"reunionLamps",
	"reunionVideo",
	"marketLamps",
	"marketVideo",
	"summitLamps",
	"summitVideo",
	"compaqVideo",
	"meccaCube",
	"meccaCorner",
	"richfieldFront",
	"richfieldCube",
	"mcnicholsLamps",
	"mcnicholsVideo",
	"mcnicholsPost",
	"hemisfairPair",
	"hemisfairLamps",
	"hemisfairVideo",
	"charlotteEight",
	"saltLamps",
	"miamiCube",
	"sunsPlain",
	"sunsCube",
	"sunsEnds",
	"omniCube",
	"omniEight",
	"omniDrapes",
	"telscreen",
] as const;
export type BuildingBoard = (typeof BUILDING_BOARDS)[number];
// The ones that list the five men on the floor.
export const LISTS_MEN: ReadonlySet<string | undefined> =
	new Set<BuildingBoard>([
		"mackey",
		"matrix",
		"octagon",
		"mast",
		"arcoTwo",
		"arcoLcd",
		"arcoLed",
		"keyEight",
		"coliseumLamps",
		"memorialCube",
		"reunionLamps",
		"reunionVideo",
		"marketVideo",
		"summitLamps",
		"summitVideo",
		"compaqVideo",
		"meccaCube",
		"meccaCorner",
		"mcnicholsLamps",
		"mcnicholsVideo",
		"mcnicholsPost",
		"hemisfairVideo",
		"charlotteEight",
		"miamiCube",
		"sunsPlain",
		"sunsCube",
		"sunsEnds",
		"omniCube",
		"omniEight",
		"omniDrapes",
	]);
// Each file of them: a board, or the clocks on the backs of the
// stanchions (built the same way - see scoreboard.py's build_clocks).
export type BoardFile = BoardStyle | BuildingBoard | "clocks";
// A building's board shaped as the real one is, from the Team Info that names
// the building (see VenueName): scoreboard.py's export of the same style.
export type OwnBoard = NonNullable<VenueName["board"]>;

// The materials, by number (as scoreboard.py's MATS has them).
export const BOARD_MATERIALS = [
	"housing",
	"trim",
	"bezel",
	"deck",
	"steel",
	"cable",
	"grille",
	"cabinet",
	"screen",
	"gold",
	"plate",
	"back",
	"truss",
	"letters",
	// (A picture painted on it, not lit up: see oldBoards.ts.)
	"paint",
	// (A case painted red.)
	"case",
	// (And one painted violet.)
	"violet",
	// (One dark red going on violet.)
	"wine",
	// (And one painted blue.)
	"azure",
] as const;
type BoardMaterial = (typeof BOARD_MATERIALS)[number];
const ALBEDO: Record<BoardMaterial, string> = {
	housing: "#16171b",
	trim: "#24262c",
	bezel: "#0a0a0c",
	deck: "#2c2e33",
	steel: "#7c8088",
	cable: "#202226",
	grille: "#121316",
	cabinet: "#1c1d21",
	screen: "#000000",
	gold: "#bcb39a",
	plate: "#a7a69f",
	back: "#5c6066",
	truss: "#e4e3dd",
	letters: "#000000",
	paint: "#000000",
	case: "#8e221c",
	violet: "#17153a",
	wine: "#3a0e1e",
	azure: "#24569c",
};
const SCREEN = BOARD_MATERIALS.indexOf("screen");
const LETTERS = BOARD_MATERIALS.indexOf("letters");
const PAINT = BOARD_MATERIALS.indexOf("paint");
const N = BOARD_MATERIALS.length;

export type BoardRegion = {
	x: number;
	y: number;
	w: number;
	h: number;
	kind: string;
	ft: [number, number];
};
export type BoardNote = {
	style: BoardFile;
	atlas: [number, number];
	regions: Record<string, BoardRegion>;
	// x0, y0, z0, x1, y1, z1 (feet).
	box: [number, number, number, number, number, number];
};
export type BoardData = BoardNote & {
	points: number;
	unit: number;
	brightest: number;
	lmSize: number;
	count: number;
	pos: Int16Array;
	uv: Uint16Array;
	lm: Uint16Array;
	mat: Uint8Array;
	index: Uint16Array | Uint32Array;
	// Whether it goes right round the floor (see goesRound).
	round: boolean;
};

// Whether a board goes right round the floor, out past its lines: seen from
// above center court, some of it whichever way one looks (Los Angeles's,
// "egg"). Boards on the walls behind the baskets, or hung over the corners,
// have the floor inside the box round them too, but leave most of the way
// round open.
const WAYS = 72;
const goesRound = ({
	unit,
	pos,
	index,
}: Pick<BoardData, "unit" | "pos" | "index">): boolean => {
	const seen = new Set<number>();
	const [cx, cy] = [COURT_W / 2, COURT_H / 2];
	for (let i = 0; i < index.length; i += 3) {
		const at = [0, 1, 2].map((k) => {
			const v = index[i + k]! * 4;
			return [pos[v]! * unit, pos[v + 1]! * unit] as const;
		});
		if (at.some(([x, y]) => x >= 0 && x <= COURT_W && y >= 0 && y <= COURT_H)) {
			continue;
		}
		const [a, b, c] = at.map(
			([x, y]) => (Math.atan2(y - cy, x - cx) * WAYS) / (2 * Math.PI),
		) as [number, number, number];
		// (The short way round from its first corner.)
		const turn = (to: number) => to - a - WAYS * Math.round((to - a) / WAYS);
		const last = a + Math.max(0, turn(b), turn(c));
		for (
			let k = Math.floor(a + Math.min(0, turn(b), turn(c)));
			k <= last;
			k++
		) {
			seen.add((k + 2 * WAYS) % WAYS);
		}
	}
	return seen.size === WAYS;
};

export const parseBoard = (buf: ArrayBuffer): BoardData => {
	const dv = new DataView(buf);
	const magic = String.fromCharCode(
		dv.getUint8(0),
		dv.getUint8(1),
		dv.getUint8(2),
		dv.getUint8(3),
	);
	if (magic !== "BORD" || dv.getUint32(4, true) !== 1) {
		throw new Error("not the board");
	}
	const points = dv.getUint32(8, true);
	const count = dv.getUint32(12, true);
	const unit = dv.getFloat32(16, true);
	const brightest = dv.getFloat32(20, true);
	const indexBytes = dv.getUint32(24, true);
	const lmSize = dv.getUint32(28, true);
	const noteBytes = dv.getUint32(32, true);
	let at = 36;
	const note = JSON.parse(
		new TextDecoder().decode(new Uint8Array(buf, at, noteBytes)),
	) as BoardNote;
	at += noteBytes;
	const pos = new Int16Array(buf.slice(at, at + points * 8));
	at += points * 8;
	const uv = new Uint16Array(buf.slice(at, at + points * 4));
	at += points * 4;
	const lm = new Uint16Array(buf.slice(at, at + points * 4));
	at += points * 4;
	const mat = new Uint8Array(buf.slice(at, at + points * 4));
	at += points * 4;
	const index =
		indexBytes === 4
			? new Uint32Array(buf.slice(at, at + count * 4))
			: new Uint16Array(buf.slice(at, at + count * 2));
	return {
		...note,
		points,
		unit,
		brightest,
		lmSize,
		count,
		pos,
		uv,
		lm,
		mat,
		index,
		round: goesRound({ unit, pos, index }),
	};
};

// Each style's file (and its light beside it), fetched once a visit (bump
// its v when scoreboard.py's export is run again: the browser keeps the old
// one otherwise).
const FILES: Record<BoardFile, number> = {
	cube: 3,
	tower: 3,
	halo: 3,
	ring: 3,
	wide: 3,
	corners: 1,
	lean: 2,
	comb: 3,
	garden: 2,
	drum: 1,
	round: 2,
	bay: 1,
	rings: 2,
	bow: 1,
	loop: 1,
	skirt: 1,
	wedge: 2,
	belt: 1,
	quad: 1,
	tilt: 1,
	flare: 1,
	wrap: 1,
	sweep: 1,
	vault: 1,
	crown: 2,
	brow: 2,
	lantern: 1,
	egg: 1,
	bulge: 1,
	waist: 1,
	gable: 1,
	quarters: 1,
	lodge: 1,
	disc: 2,
	fold: 1,
	wall: 1,
	hood: 2,
	slab: 1,
	gym: 1,
	bulbs: 1,
	cant: 2,
	clocks: 1,
	hoop: 1,
	barrel: 2,
	block: 2,
	oval: 1,
	tiers: 2,
	cushion: 1,
	kohl: 1,
	mackey: 4,
	campus: 2,
	campusLarge: 2,
	campusMid: 1,
	campusSmall: 2,
	marquee: 3,
	trestle: 1,
	tub: 1,
	swell: 1,
	stadium: 1,
	hoopla: 1,
	visor: 1,
	prow: 1,
	turret: 1,
	keg: 1,
	sleeve: 1,
	cowl: 1,
	pendant: 1,
	ribs: 1,
	brim: 1,
	pillow: 1,
	hopper: 1,
	bolster: 1,
	convex: 2,
	facet: 1,
	hollow: 1,
	cameo: 1,
	barn: 2,
	sails: 1,
	taper: 1,
	billow: 1,
	billboard: 1,
	letterbox: 1,
	frame: 1,
	trunk: 1,
	funnel: 1,
	dials: 1,
	timer: 1,
	keystone: 1,
	matrix: 1,
	arch: 1,
	archSigns: 1,
	octagon: 1,
	rim: 1,
	vision: 1,
	saucer: 1,
	diadem: 1,
	goblet: 1,
	mast: 1,
	collarBare: 1,
	collar: 1,
	piston: 1,
	arcoTwo: 1,
	arcoLcd: 1,
	arcoLed: 1,
	keyEight: 1,
	coliseumBox: 1,
	coliseumLamps: 1,
	memorialBox: 1,
	memorialCube: 1,
	reunionLamps: 1,
	reunionVideo: 1,
	marketLamps: 1,
	marketVideo: 1,
	summitLamps: 1,
	summitVideo: 1,
	compaqVideo: 1,
	meccaCube: 1,
	meccaCorner: 1,
	richfieldFront: 1,
	richfieldCube: 1,
	mcnicholsLamps: 1,
	mcnicholsVideo: 1,
	mcnicholsPost: 1,
	hemisfairPair: 1,
	hemisfairLamps: 1,
	hemisfairVideo: 1,
	charlotteEight: 1,
	saltLamps: 1,
	miamiCube: 1,
	sunsPlain: 1,
	sunsCube: 1,
	sunsEnds: 1,
	omniCube: 1,
	omniEight: 1,
	omniDrapes: 1,
	telscreen: 1,
};
type Loaded = { data: BoardData; light: PicSource };
type Load = {
	loading?: Promise<Loaded | undefined>;
	loaded?: Loaded;
	failed?: number;
	// (Wanted by a card now: let go of once none has wanted it for a while, and
	// fetched again for the next one - see letGo.ts.)
	wanted?: () => void;
};
// (By its style; a building's own file, by its address.)
const loads = new Map<string, Load>();
const RETRY_MS = 30_000;
const load = (style: BoardFile, own?: OwnBoard) => {
	const key = own?.bin ?? style;
	let l = loads.get(key);
	if (!l) {
		l = {};
		loads.set(key, l);
	}
	const at = l;
	if (
		!l.loading &&
		l.failed !== undefined &&
		performance.now() - l.failed < RETRY_MS
	) {
		return undefined;
	}
	const v = FILES[style];
	const files = own ?? {
		bin: `/img/arena/board-${style}.bin?v=${v}`,
		light: `/img/arena/board-${style}-light.png?v=${v}`,
	};
	at.loading ??= (async () => {
		try {
			const [buf, light] = await Promise.all([
				fetch(files.bin).then((r) =>
					r.ok ? r.arrayBuffer() : Promise.reject(new Error("none")),
				),
				loadSource(files.light, { raw: true }),
			]);
			await sourceDecoded(light);
			const data = parseBoard(buf);
			if (data.style !== style) {
				throw new Error("another building's board");
			}
			at.loaded = { data, light };
			at.wanted = unusedFor(KEEP_MS, () => {
				letGoOf(light);
				at.loading = undefined;
				at.loaded = undefined;
			});
			at.wanted();
			return at.loaded;
		} catch {
			at.loading = undefined;
			at.failed = performance.now();
			return undefined;
		}
	})();
	return at.loading;
};
// (Fetched ahead, before the game asks for it - its building known.)
export const boardFetch = (style: BoardFile, own?: OwnBoard) => {
	void load(style, own);
};

// HOW IT LOOKS NOW: what each region shows (see jumbotron.ts boardPicture),
// asked for by name and its length in feet.
export type BoardLook = {
	// Fill blank regions while out of sight without refreshing live feeds.
	primeOnly?: boolean;
	pic: (name: string, ft: number) => BoardPic;
	// Whose pictures (a new one - its logos or sponsors in - all of them
	// painted again).
	owner: object;
};

const EXPOSURE = 2 ** -0.3;
const TONE_LO = -12.47393;
const TONE_HI = 4.026069;
// The housing's sheen at a glancing look (linear light).
const SHEEN = [0.022, 0.023, 0.026];
// How bright what is painted on a board is, up where the lights are.
const PAINT_LIT = 0.62;
// The screens' black: lit a little by the building, never quite black.
const BLACK = [0.004, 0.0045, 0.0055];

const VERT = `#version 300 es
in vec3 aPos;
in vec2 aUv;
in vec2 aLm;
in vec4 aMat;
uniform mat4 uM;
uniform float uUnit;
uniform vec4 uLower;
uniform vec4 uFeed;
out vec2 vUv;
out vec2 vLm;
out vec3 vN;
out vec3 vW;
flat out int vMat;
void main() {
	vec3 w = aPos * uUnit;
	gl_Position = uM * vec4(w, 1.0);
	vUv = aUv;
	vLm = aLm;
	vW = w;
	vN = aMat.yzw / 127.5 - 1.0;
	vMat = int(aMat.x + 0.5);
	// The four runs of the Blender drum share UVs. Route the two
	// sideline-facing runs to the existing live atlas, without a second upload.
	if (uLower.z > 0.0 && vMat == ${SCREEN} && abs(vN.y) > abs(vN.x)) {
		vec2 p = (aUv - uLower.xy) / uLower.zw;
		if (all(greaterThanEqual(p, vec2(-0.001))) && all(lessThanEqual(p, vec2(1.001)))) {
			vUv = uFeed.xy + clamp(p, 0.0, 1.0) * uFeed.zw;
		}
	}
}`;
const FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
in vec2 vLm;
in vec3 vN;
in vec3 vW;
flat in int vMat;
uniform sampler2D uLight;
uniform sampler2D uAtlas;
uniform highp sampler3D uTone;
uniform vec3 uAlbedo[${N}];
uniform float uBright;
uniform float uHalf;
uniform vec3 uEye;
uniform vec2 uPx;
out vec4 o;
vec3 tone(vec3 c) {
	vec3 t = clamp((log2(max(c * ${EXPOSURE.toFixed(6)}, vec3(1e-9))) - (${TONE_LO.toFixed(5)})) / ${(TONE_HI - TONE_LO).toFixed(5)}, 0.0, 1.0);
	return texture(uTone, t * ${((TONE_N - 1) / TONE_N).toFixed(6)} + ${(0.5 / TONE_N).toFixed(6)}).rgb;
}
${SCREEN_GLSL}
void main() {
	vec3 c;
	if (vMat == ${PAINT}) {
		if (dot(vN, uEye - vW) < 0.0) {
			discard;
		}
		o = vec4(screenLit(texture(uAtlas, vUv).rgb * ${PAINT_LIT}), 1.0);
		return;
	}
	if (vMat == ${SCREEN} || vMat == ${LETTERS}) {
		// (Nothing from behind: one on a wall of the near side's stands, when
		// those aren't drawn.)
		if (vMat == ${SCREEN} && dot(vN, uEye - vW) < 0.0) {
			discard;
		}
		c = texture(uAtlas, vUv).rgb;
		if (vMat == ${LETTERS}) {
			// (Letters on their own: seen through round them, from behind
			// their dark backs.)
			if (max(c.r, max(c.g, c.b)) < 0.22) {
				discard;
			}
			if (dot(vN, uEye - vW) < 0.0) {
				o = vec4(vec3(0.02), 1.0);
				return;
			}
		}
		// Its LEDs: each pixel of the picture a lit dot with dark between,
		// seen only where a pixel is several of the screen's across.
		vec2 px = vUv * uPx;
		vec2 f = abs(fract(px) - 0.5) * 2.0;
		float lamp = (1.0 - smoothstep(0.5, 0.95, f.x)) * (1.0 - smoothstep(0.5, 0.95, f.y));
		vec2 fw = fwidth(px);
		float near = 1.0 - smoothstep(0.18, 0.5, max(fw.x, fw.y));
		c *= mix(1.0, 0.3 + 1.1 * lamp, near * 0.65);
		// Dimmer seen from off to its side.
		float face = max(dot(normalize(vN), normalize(uEye - vW)), 0.0);
		c *= mix(0.4, 1.0, smoothstep(0.0, 0.55, face));
		// (Its own light, not toned as what the building lights is: see
		// screenLight.ts.)
		o = vec4(screenLit(c + vec3(${BLACK.join(", ")})), 1.0);
		return;
	} else {
		vec3 b = texture(uLight, clamp(vLm, uHalf, 1.0 - uHalf)).rgb;
		c = uAlbedo[vMat] * b * b * uBright;
		// Its black metal's sheen, the building's lights caught off it at a
		// glancing look (the bake's light is its diffuse alone).
		float g = 1.0 - max(dot(normalize(vN), normalize(uEye - vW)), 0.0);
		c += vec3(${SHEEN.join(", ")}) * (g * g * g) * (0.35 + 0.65 * min(b.g * 2.0, 1.0));
	}
	o = vec4(tone(c), 1.0);
}`;

type Region = BoardRegion & { name: string; key?: string; still?: string };
export type BoardGl = {
	prog: Prog;
	vao: WebGLVertexArrayObject;
	data: BoardData;
	light: WebGLTexture;
	// What each game on the card has on its screens.
	screens: PerGame<Screens>;
	lost: boolean;
};
type Screens = {
	// (How many of its pixels to each it was laid out at: see ATLAS_PER_FT.)
	fine: number;
	atlas: WebGLTexture;
	regions: Region[];
	// What each region is painted on before it is sent up: one for all of them,
	// as big as the biggest (one each, 2.7 MB of a phone's, till 2027-01-01).
	scratch?: PicCanvas;
	// And each one's clock's box, painted by itself (see boardPaint).
	boxes: Map<string, PicCanvas>;
	// Mipmaps to be made again (something sent up since).
	stale: boolean;
	owner?: object;
};

type Shared = {
	prog: () => Prog | null | undefined;
	tone?: WebGLTexture;
	sent: number;
};
const shared = new WeakMap<WebGL2RenderingContext, Shared>();
const sharedOf = (gl: WebGL2RenderingContext): Shared => {
	let s = shared.get(gl);
	if (!s) {
		s = { prog: compileSoon(gl, VERT, FRAG), sent: -Infinity };
		shared.set(gl, s);
	}
	return s;
};
// (Not sent up in the same frame as anything else of the arena's - see
// props.ts.)
const ONE_A_FRAME_MS = 40;

const toneOf = (gl: WebGL2RenderingContext): WebGLTexture | undefined => {
	const s = sharedOf(gl);
	s.tone ??= toneTexture(gl);
	return s.tone;
};

const levels = (w: number, h: number) =>
	Math.floor(Math.log2(Math.max(w, h))) + 1;

const start = (
	gl: WebGL2RenderingContext,
	loaded: Loaded,
	prog: Prog,
): BoardGl => {
	const { data } = loaded;
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const at = (
		name: string,
		arr: ArrayBufferView,
		size: number,
		type: number,
		normalized: boolean,
		stride: number,
	) => {
		const loc = gl.getAttribLocation(prog.p, name);
		const b = buffer(gl, arr);
		if (loc >= 0) {
			gl.bindBuffer(gl.ARRAY_BUFFER, b);
			gl.enableVertexAttribArray(loc);
			gl.vertexAttribPointer(loc, size, type, normalized, stride, 0);
		}
	};
	at("aPos", data.pos, 3, gl.SHORT, false, 8);
	at("aUv", data.uv, 2, gl.UNSIGNED_SHORT, true, 4);
	at("aLm", data.lm, 2, gl.UNSIGNED_SHORT, true, 4);
	at("aMat", data.mat, 4, gl.UNSIGNED_BYTE, false, 4);
	buffer(gl, data.index, gl.ELEMENT_ARRAY_BUFFER);
	gl.bindVertexArray(null);

	const light = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, light);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	gl.pixelStorei(gl.UNPACK_COLORSPACE_CONVERSION_WEBGL, gl.NONE);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGB,
		gl.RGB,
		gl.UNSIGNED_BYTE,
		loaded.light,
	);
	gl.pixelStorei(
		gl.UNPACK_COLORSPACE_CONVERSION_WEBGL,
		gl.BROWSER_DEFAULT_WEBGL,
	);
	const b: BoardGl = {
		prog,
		vao,
		data,
		light,
		screens: new PerGame(),
		lost: false,
	};
	gl.canvas.addEventListener?.("webglcontextlost", () => {
		b.lost = true;
	});
	return b;
};

// A PHONE'S, AS FINE AS ITS PICTURE SHOWS THEM: the biggest screens at so
// many pixels a foot - a phone's picture has a foot of the board at 14 or so
// across the building, and is never brought close to it. (At 20, as most were
// laid out, they were the biggest picture a phone's game kept, 5.6 MB of the
// card's and 4 of the page's, all painted again and sent up at every basket:
// Alex, 2026-12-23, better for less.)
const ATLAS_PER_FT = 15;
export const atlasFine = (data: BoardNote, phone: boolean): number => {
	if (!phone) {
		return 1;
	}
	const main =
		data.regions.mainLong ?? data.regions.wrap ?? data.regions.digitsLong;
	const perFt = main ? main.w / main.ft[0] : ATLAS_PER_FT;
	// (A whole number of pixels across and down.)
	return Math.min(
		1,
		Math.max(0.5, Math.ceil((ATLAS_PER_FT / perFt) * 16) / 16),
	);
};
// (A box of the atlas as laid out, on one so fine: the pixels it is on, all of
// them or - `inside` - only those all of them in it.)
export const atlasBox = (
	fine: number,
	x: number,
	y: number,
	w: number,
	h: number,
	inside = false,
) => {
	const [from, to] = inside ? [Math.ceil, Math.floor] : [Math.floor, Math.ceil];
	const x0 = from(x * fine);
	const y0 = from(y * fine);
	return {
		x: x0,
		y: y0,
		w: Math.max(0, to((x + w) * fine) - x0),
		h: Math.max(0, to((y + h) * fine) - y0),
	};
};

// The atlas: room on the card for all its pictures at once, black till
// each is painted (its colors read back as light: sRGB).
const screensOnto = (gl: WebGL2RenderingContext, data: BoardData): Screens => {
	const fine = atlasFine(data, coarseHere());
	const [aw, ah] = data.atlas.map((n) => Math.round(n * fine)) as [
		number,
		number,
	];
	const atlas = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, atlas);
	gl.texStorage2D(gl.TEXTURE_2D, levels(aw, ah), gl.SRGB8_ALPHA8, aw, ah);
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	putOn(gl, () => gl.deleteTexture(atlas));
	return {
		fine,
		atlas,
		// (The score's first: what is seen to be behind soonest.)
		regions: Object.entries(data.regions)
			.map(([name, r]) => ({ ...r, name }))
			.sort((a, c) => Number(c.kind === "bar") - Number(a.kind === "bar")),
		boxes: new Map(),
		stale: false,
	};
};
const screensOf = (gl: WebGL2RenderingContext, b: BoardGl): Screens =>
	b.screens.get(gl) ?? b.screens.set(gl, screensOnto(gl, b.data));

const cards = new WeakMap<
	WebGL2RenderingContext,
	Map<string, BoardGl | null>
>();

// The board ready to be drawn on this card, or not yet (fetched the first
// time it is asked for; undefined meanwhile, or where it can't be). The
// building's own file, where it has one - the game's of its style where that
// can't be had.
export const boardReady = (
	gl: WebGL2RenderingContext,
	style: BoardFile,
	own?: OwnBoard,
): BoardGl | undefined => {
	if (
		own &&
		(cards.get(gl)?.get(own.bin) === null ||
			loads.get(own.bin)?.failed !== undefined)
	) {
		return boardReady(gl, style);
	}
	const key = own?.bin ?? style;
	let on = cards.get(gl);
	if (!on) {
		on = new Map();
		cards.set(gl, on);
	}
	let b = on.get(key);
	if (b === undefined) {
		const s = sharedOf(gl);
		const l = loads.get(key);
		const loaded = l?.loaded;
		if (!loaded) {
			void load(style, own);
			return undefined;
		}
		l?.wanted?.();
		const prog = s.prog();
		const now = performance.now();
		if (prog === undefined || now - s.sent < ONE_A_FRAME_MS) {
			return undefined;
		}
		s.sent = now;
		try {
			b = prog ? start(gl, loaded, prog) : null;
		} catch {
			b = null;
		}
		on.set(key, b);
		return undefined;
	}
	if (!b || b.lost || !toneOf(gl)) {
		return undefined;
	}
	return b;
};

// Whether any of it can be in the picture: its box's corners all off one
// edge of it, or behind the camera, it can't.
export const boardInSight = (m: Float32Array, b: BoardGl): boolean => {
	const [x0, y0, z0, x1, y1, z1] = b.data.box;
	let left = 0;
	let right = 0;
	let below = 0;
	let above = 0;
	let behind = 0;
	for (const x of [x0, x1]) {
		for (const y of [y0, y1]) {
			for (const z of [z0, z1]) {
				const cx = m[0]! * x + m[4]! * y + m[8]! * z + m[12]!;
				const cy = m[1]! * x + m[5]! * y + m[9]! * z + m[13]!;
				const cw = m[3]! * x + m[7]! * y + m[11]! * z + m[15]!;
				left += cx < -cw ? 1 : 0;
				right += cx > cw ? 1 : 0;
				below += cy < -cw ? 1 : 0;
				above += cy > cw ? 1 : 0;
				behind += cw <= 0 ? 1 : 0;
			}
		}
	}
	return Math.max(left, right, below, above, behind) < 8;
};

// A board hung right round the floor (Los Angeles's, "egg") between a camera
// put up over it, out past it, and the floor it looks down on: nothing of the
// game could be seen through it. (One over center court hides only what is
// behind it, and those on the walls nothing.)
export const boardInTheWay = (
	{ pos, fwd }: Pick<Camera, "pos" | "fwd">,
	{ box: [x0, y0, z0, x1, y1], round }: Pick<BoardData, "box" | "round">,
): boolean => {
	const over = pos.x > x0 && pos.x < x1 && pos.y > y0 && pos.y < y1;
	if (!round || over || pos.z < z0 || fwd.z >= 0) {
		return false;
	}
	const far = -pos.z / fwd.z;
	const x = pos.x + fwd.x * far;
	const y = pos.y + fwd.y * far;
	return x > 0 && x < COURT_W && y > 0 && y < COURT_H;
};

// THE SCREENS BROUGHT UP TO DATE (while it is in the picture): each region
// whose picture has changed painted again and sent up - so many a frame at
// most, the rest the next time round, the score's first - and the atlas's
// smaller sizes made again from it, then and there: ahead of the picture,
// not in the middle of it (a phone's card puts the picture away half drawn
// for that and fetches it back - all of it, each pixel four times over).
// Where only the clock has changed since, only the clock's box painted and
// sent up, every screen's in the one frame: a tenth of the pixels, and
// none of the logos and colors painted again ten times a second. (Alex's
// iPhone, 2026-12-04: a frame late twice as often just after the screens
// were sent up - a third of all those late, the clock running.)
// Painted on pictures the page keeps in its own memory (not the card's),
// and sent up as their bytes: the browser's own card process not asked to
// finish a picture of its own and copy it across, between frames.
const SENT_MOST = 2;
const sendUp = (
	gl: WebGL2RenderingContext,
	b: Screens,
	ctx: PicPen,
	x: number,
	y: number,
	w: number,
	h: number,
) => {
	const px = ctx.getImageData(0, 0, w, h).data;
	gl.bindTexture(gl.TEXTURE_2D, b.atlas);
	gl.texSubImage2D(
		gl.TEXTURE_2D,
		0,
		x,
		y,
		w,
		h,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		new Uint8Array(px.buffer, px.byteOffset, px.byteLength),
	);
};
const boardMips = (gl: WebGL2RenderingContext, b: Screens) => {
	gl.bindTexture(gl.TEXTURE_2D, b.atlas);
	gl.generateMipmap(gl.TEXTURE_2D);
	b.stale = false;
};
export const boardPaint = (
	gl: WebGL2RenderingContext,
	board: BoardGl,
	look: BoardLook,
): number => {
	const b = screensOf(gl, board);
	let sent = 0;
	if (b.owner !== look.owner) {
		b.owner = look.owner;
		for (const r of b.regions) {
			r.key = undefined;
			r.still = undefined;
		}
	}
	let boxes = 0;
	for (const r of b.regions) {
		if (look.primeOnly && r.key !== undefined) {
			continue;
		}
		const pic = look.pic(r.name, r.ft[0]);
		if (pic.key === r.key) {
			continue;
		}
		const clock =
			pic.clock && r.still !== undefined && pic.clock.still === r.still
				? pic.clock
				: undefined;
		if (clock) {
			const [bx, by, bw, bh] = clock.box(r.w, r.h);
			// (Only the pixels all of them the clock's: one half in it is half
			// what is beside it.)
			const { x, y, w, h } = atlasBox(b.fine, r.x + bx, r.y + by, bw, bh, true);
			if (w > 0 && h > 0) {
				let c = b.boxes.get(r.name);
				if (!c || c.width !== w || c.height !== h) {
					c = makeCanvas();
					c.width = w;
					c.height = h;
					b.boxes.set(r.name, c);
				}
				const ctx = pen2d(c, { willReadFrequently: true })!;
				ctx.save();
				ctx.fillStyle = "#000";
				ctx.fillRect(0, 0, w, h);
				ctx.translate(r.x * b.fine - x, r.y * b.fine - y);
				ctx.scale(b.fine, b.fine);
				clock.paint(ctx, r.w, r.h);
				ctx.restore();
				sendUp(gl, b, ctx, x, y, w, h);
				b.stale = true;
				boxes += 1;
			}
			r.key = pic.key;
			continue;
		}
		if (sent >= SENT_MOST) {
			continue;
		}
		const { x, y, w, h } = atlasBox(b.fine, r.x, r.y, r.w, r.h);
		const c = (b.scratch ??= makeCanvas(1, 1));
		if (c.width < w || c.height < h) {
			c.width = Math.max(c.width, w);
			c.height = Math.max(c.height, h);
		}
		const ctx = pen2d(c, { willReadFrequently: true })!;
		ctx.clearRect(0, 0, w, h);
		ctx.fillStyle = "#000";
		ctx.fillRect(0, 0, w, h);
		ctx.save();
		ctx.translate(r.x * b.fine - x, r.y * b.fine - y);
		ctx.scale(b.fine, b.fine);
		pic.paint(ctx, r.w, r.h);
		ctx.restore();
		// (Painted over black, nothing in it to see through: its bytes sent
		// as they are.)
		sendUp(gl, b, ctx, x, y, w, h);
		r.key = pic.key;
		r.still = pic.clock?.still;
		b.stale = true;
		sent += 1;
	}
	if (b.stale) {
		boardMips(gl, b);
	}
	return sent + boxes;
};

const linear = (c: string): [number, number, number] => {
	const [r, g, bl] = css(c).map((v) =>
		v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4,
	);
	return [r!, g!, bl!];
};
const ALBEDO_LINEAR = new Float32Array(
	BOARD_MATERIALS.flatMap((name) => linear(ALBEDO[name])),
);

// DRAWN: solid, each point as near as it is.
export const boardDraw = (
	gl: WebGL2RenderingContext,
	b: BoardGl,
	m: Float32Array,
	cam: Camera,
	splitLower = false,
) => {
	const { data, prog } = b;
	const screens = screensOf(gl, b);
	if (screens.stale) {
		boardMips(gl, screens);
	}
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(true);
	gl.disable(gl.CULL_FACE);
	gl.disable(gl.BLEND);
	gl.useProgram(prog.p);
	gl.uniformMatrix4fv(prog.u("uM"), false, m);
	gl.uniform1f(prog.u("uUnit"), data.unit);
	const { lower, mainLong } = data.regions;
	if (splitLower && lower && mainLong) {
		const [w, h] = data.atlas;
		gl.uniform4f(prog.u("uLower"), lower.x / w, lower.y / h, lower.w / w, lower.h / h);
		gl.uniform4f(prog.u("uFeed"), (mainLong.x + 0.5) / w, (mainLong.y + 0.5) / h,
			(mainLong.w - 1) / w, (mainLong.h - 1) / h);
	} else {
		gl.uniform4f(prog.u("uLower"), 0, 0, 0, 0);
	}
	gl.uniform1f(prog.u("uBright"), data.brightest);
	gl.uniform1f(prog.u("uHalf"), 0.5 / data.lmSize);
	gl.uniform3f(prog.u("uEye"), cam.pos.x, cam.pos.y, cam.pos.z);
	gl.uniform2f(prog.u("uPx"), data.atlas[0], data.atlas[1]);
	gl.uniform3fv(prog.u("uAlbedo"), ALBEDO_LINEAR);
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_3D, sharedOf(gl).tone!);
	gl.uniform1i(prog.u("uTone"), 0);
	gl.activeTexture(gl.TEXTURE1);
	gl.bindTexture(gl.TEXTURE_2D, b.light);
	gl.uniform1i(prog.u("uLight"), 1);
	gl.activeTexture(gl.TEXTURE2);
	gl.bindTexture(gl.TEXTURE_2D, screens.atlas);
	gl.uniform1i(prog.u("uAtlas"), 2);
	gl.bindVertexArray(b.vao);
	gl.drawElements(
		gl.TRIANGLES,
		data.count,
		data.index instanceof Uint32Array ? gl.UNSIGNED_INT : gl.UNSIGNED_SHORT,
		0,
	);
	gl.bindVertexArray(null);
	gl.activeTexture(gl.TEXTURE0);
};
