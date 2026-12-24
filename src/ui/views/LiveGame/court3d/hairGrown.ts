import type { CutShape } from "./hairMass.ts";
import type { Strap } from "./headStrap.ts";

// HIS HAIR, REAL HAIR GROWN OUT OF HIS HEAD (a drawn head's - see
// headGeo.ts CARTOON), as his beard is (see beard3d.ts): not painted on
// his head, but standing off it in layers (fur shells - see
// gpu/hairGrown.ts), strand by strand, as thick as a cut of its kind is,
// combed the way it is combed, curled as tight as it curls - its edge at
// his hairline and down a fade thinning out hair by hair, his skin showing
// through, not a line drawn round it.
//
// WHERE it grows is his head as drawn - faces.js's own drawing of his hair
// in front, its outline his outline (an afro as big, a high top as tall,
// spikes as spiky: his head's shape - see headGeo.ts field), and round the
// sides and back of his head his cut as headGeo.ts paints it there (faded,
// bald on top, a strip down the middle) - so from in front he is still the
// face he always was. What a drawing cannot show - how long each hair is,
// which way it is combed, how tight it curls, how it clumps - is the real
// cut each drawing is of (CUTS), worked out by looking at each of them.

// HOW A CUT GROWS (faces.js units: his head is 400 of them crown to chin,
// as a man's is 232 mm - so 1.7 of them a millimeter):
// - `len`: how far it stands off his head (a buzz 3, a crop 8, a curly top
//   14, an afro 20);
// - `coil`: tightly coiled (1) or lying straight (0) - unset, as his own
//   hair grows (see grownOf: coiled, if his skin is dark and the cut short);
// - `lie`: how flat it lies along the way it is combed (1), or stands
//   straight out of his head (0: gelled up, spiky);
// - `whorl`: where it is combed out from (faces.js units from the middle
//   of his face - across, down, forward of his ear canal): his crown's
//   whorl, back on top; a part over his brow; his nape's middle for hair
//   hanging down;
// - `clump`: how big its locks or its curls (1 fine, 3 big ropes);
// - `fall`: how much it hangs down, whatever it is combed out from (long
//   hair);
// - `rows`: in rows of braids back over his head, so far apart (cornrows).
export type HairCut = {
	name: string;
	len: number;
	// The outer shape it is cut to (see hairMass.ts CutShape) - `len` then
	// the least of it, round the sides; and how long its hairs stand out of
	// the mass of it (see gpu/hairGrown.ts).
	shape?: CutShape;
	fuzz?: number;
	coil?: number;
	lie: number;
	whorl: readonly [number, number, number];
	clump: number;
	fall?: number;
	rows?: number;
	// How far down over his ear it comes (a big cut, over the top of it).
	over?: number;
	// Faded, from so much further down him than most fades (see SIDE).
	low?: number;
	// A strip down the middle (see SIDE), so much wider each side than most.
	wide?: number;
	// Its front edge where it is cut (a fringe), not where it grows: few
	// hairs past it.
	ends?: boolean;
	// Tied up on top of his head in a knot (a bun, his locs): what of it
	// is drawn over the top of his head a ball of it (see hairMass.ts).
	knot?: boolean;
	// Long: how far down it hangs (faces.js units, down from the middle of
	// his face - his chin is 200 down; 250 to his shoulders), and how far
	// round his head toward his face it comes (degrees from straight
	// ahead of him - 90 his ear).
	hang?: { to: number; round: number };
};
// (His crown's whorl, up on the back of his head; a part over his brow;
// his hair swept back from his forehead.)
const CROWN = [8, -170, -70] as const;
const PART = [-35, -205, 70] as const;
const MIDDLE = [0, -205, 75] as const;
const SWEPT = [0, -150, 150] as const;
const C = (
	name: string,
	len: number,
	more: Partial<HairCut> = {},
): HairCut => ({ name, len, lie: 0.85, whorl: CROWN, clump: 1, ...more });

// Each of faces.js's haircuts, the real cut it is of.
export const CUTS: Record<string, HairCut> = {
	afro: C("rounded afro", 20, {
		shape: "round",
		fuzz: 5,
		over: 24,
		coil: 1,
		clump: 2.4,
		lie: 0.15,
	}),
	afro2: C("picked-out afro, its edge ragged", 18, {
		shape: "round",
		fuzz: 6,
		over: 20,
		coil: 1,
		clump: 2.8,
		lie: 0.05,
	}),
	blowoutFade: C("curly blowout, faded sides", 14, {
		low: 45,
		shape: "round",
		coil: 1,
		clump: 2.2,
		lie: 0.15,
	}),
	cornrows: C("cornrows back over his head", 4, {
		coil: 0.6,
		lie: 1,
		whorl: SWEPT,
		rows: 23,
	}),
	crop: C("textured crop, short fringe", 9, { whorl: CROWN, clump: 1.3 }),
	"crop-fade": C("crop, skin fade at the sides", 9, { clump: 1.3 }),
	"crop-fade2": C("short crop, faded sides", 7, { clump: 1.2 }),
	curly: C("curly top", 14, { shape: "round", coil: 1, clump: 2, lie: 0.2 }),
	curly2: C("loose curls", 14, {
		shape: "round",
		coil: 0.8,
		clump: 2.4,
		lie: 0.3,
	}),
	curly3: C("tight curls", 13, {
		shape: "round",
		coil: 1,
		clump: 1.8,
		lie: 0.2,
	}),
	curlyFade1: C("curly top, faded sides", 12, {
		shape: "round",
		coil: 1,
		clump: 2,
		lie: 0.2,
	}),
	curlyFade2: C("sponge twists, faded sides", 12, {
		shape: "round",
		coil: 1,
		clump: 2.4,
		lie: 0.15,
	}),
	dreads: C("locs tied up on top", 7, {
		shape: "drawn",
		knot: true,
		coil: 0.8,
		clump: 2.6,
		lie: 0.7,
	}),
	emo: C("long side-swept fringe", 10, {
		ends: true,
		shape: "drawn",
		whorl: [70, -200, 30],
		clump: 1.8,
		lie: 0.95,
	}),
	"faux-hawk": C("faux hawk", 8, {
		shape: "ridge",
		fuzz: 4,
		lie: 0.35,
		clump: 1.8,
		whorl: SWEPT,
	}),
	"fauxhawk-fade": C("faux hawk, faded sides", 8, {
		shape: "ridge",
		fuzz: 4,
		lie: 0.35,
		clump: 1.7,
		whorl: SWEPT,
	}),
	hair: C("short, combed back", 10, {
		shape: "drawn",
		whorl: SWEPT,
		clump: 1.5,
	}),
	high: C("high top", 7, {
		shape: "box",
		fuzz: 3,
		coil: 1,
		clump: 1.4,
		lie: 0.3,
	}),
	juice: C("high top, a part shaved in", 7, {
		shape: "box",
		fuzz: 3,
		coil: 1,
		clump: 1.4,
		lie: 0.3,
	}),
	"tall-fade": C("high top fade", 7, {
		shape: "box",
		fuzz: 3,
		coil: 1,
		clump: 1.4,
		lie: 0.3,
	}),
	longHair: C("long, to his shoulders", 10, {
		whorl: MIDDLE,
		clump: 2,
		lie: 1,
		fall: 0.7,
		hang: { to: 245, round: 58 },
	}),
	messy: C("messy, tousled", 11, { shape: "drawn", lie: 0.45, clump: 1.8 }),
	"messy-short": C("short, gelled up in spikes", 9, {
		shape: "drawn",
		lie: 0.3,
		clump: 1.5,
	}),
	"middle-part": C("middle part", 10, {
		shape: "drawn",
		whorl: MIDDLE,
		clump: 1.6,
		lie: 1,
	}),
	parted: C("side part", 9, {
		shape: "drawn",
		whorl: PART,
		clump: 1.5,
		lie: 1,
	}),
	shaggy1: C("shaggy, over his ears", 11, {
		shape: "drawn",
		over: 20,
		clump: 2,
		lie: 0.75,
		fall: 0.3,
	}),
	shaggy2: C("shaggy, messy fringe", 11, {
		shape: "drawn",
		over: 14,
		clump: 2,
		lie: 0.7,
		fall: 0.3,
	}),
	short: C("short", 6, { clump: 1.1 }),
	short2: C("short, rounded", 6, { clump: 1.1 }),
	short3: C("short waves", 5, { clump: 1.1 }),
	"short-bald": C("bald on top, short round the sides", 4),
	"short-fade": C("buzz cut", 3),
	"short-fade-2": C("buzz cut, faded", 3),
	shortBangs: C("short with a fringe", 10, {
		ends: true,
		shape: "drawn",
		whorl: CROWN,
		clump: 1.5,
		lie: 1,
	}),
	spike: C("spiked up", 11, {
		shape: "drawn",
		lie: 0.15,
		clump: 1.8,
		whorl: SWEPT,
	}),
	spike2: C("short spikes", 9, {
		shape: "drawn",
		lie: 0.15,
		clump: 1.5,
		whorl: SWEPT,
	}),
	spike3: C("spiky, textured", 11, { shape: "drawn", lie: 0.2, clump: 1.8 }),
	spike4: C("spiky fringe", 10, {
		ends: true,
		shape: "drawn",
		lie: 0.3,
		clump: 1.6,
	}),
	...Object.fromEntries(
		(
			[
				[1, "long curls, a straight fringe", 255, 70],
				[2, "long and wavy, parted", 255, 70],
				[3, "long, straight, slicked back", 270, 76],
				[4, "long bob, side-swept", 205, 70],
				[5, "long waves", 265, 70],
				[6, "bob to the jaw, a fringe", 150, 66],
				[7, "long and straight, a blunt fringe", 260, 70],
				[9, "long and straight, parted", 260, 72],
				[10, "long, swept to one side", 275, 70],
				[11, "swept up, to the ears", 40, 80],
				[12, "long bob over one eye", 165, 68],
			] as const
		).map(([i, name, to, round]) => [
			`female${i}`,
			C(name, 9, {
				whorl: MIDDLE,
				clump: 2,
				lie: 1,
				fall: 0.7,
				hang: { to, round },
			}),
		]),
	),
	waves: C("360 waves, faded sides", 5, { clump: 1.1 }),
	lineup: C("short, lined up sharp", 6, { clump: 1.1 }),
	receding: C("short, his hairline gone back", 6, { clump: 1.1 }),
	"mini-afro": C("short afro, faded sides", 12, {
		shape: "round",
		fuzz: 4,
		coil: 1,
		clump: 2,
		lie: 0.15,
	}),
	frohawk: C("frohawk, a burst fade round his ears", 14, {
		wide: 62,
		shape: "ridge",
		fuzz: 5,
		coil: 1,
		clump: 2.2,
		lie: 0.15,
	}),
	"twists-fade": C("twists on top, faded sides", 14, {
		shape: "round",
		coil: 1,
		clump: 2.4,
		lie: 0.15,
	}),
	"curly-fringe": C("curls down over his brow, faded sides", 14, {
		ends: true,
		shape: "round",
		coil: 0.9,
		clump: 2.4,
		lie: 0.3,
	}),
	"slick-back": C("slicked straight back", 8, {
		shape: "drawn",
		whorl: SWEPT,
		clump: 1.5,
		lie: 1,
	}),
	quiff: C("quiff, faded sides", 12, {
		shape: "drawn",
		whorl: SWEPT,
		clump: 1.6,
	}),
	"comb-over": C("comb over, a hard part, faded sides", 9, {
		shape: "drawn",
		whorl: PART,
		clump: 1.5,
		lie: 1,
	}),
	"man-bun": C("tied back in a bun on top", 7, {
		shape: "drawn",
		knot: true,
		whorl: [0, -200, -40],
		lie: 1,
	}),
	mullet: C("mullet: short in front, long behind", 10, {
		ends: true,
		whorl: CROWN,
		clump: 2,
		lie: 0.9,
		fall: 0.6,
		hang: { to: 250, round: 110 },
	}),
	"long-curls": C("long curls", 14, {
		coil: 0.8,
		whorl: MIDDLE,
		clump: 2.4,
		lie: 0.7,
		fall: 0.6,
		hang: { to: 245, round: 62 },
	}),
	"locs-short": C("locs down to his ears and his brow", 12, {
		ends: true,
		coil: 0.8,
		clump: 2.6,
		lie: 0.7,
		over: 24,
		hang: { to: 40, round: 64 },
	}),
	"locs-long": C("long locs, a middle part", 12, {
		coil: 0.8,
		whorl: MIDDLE,
		clump: 2.6,
		lie: 0.8,
		fall: 0.7,
		hang: { to: 260, round: 64 },
	}),
	"locs-fade": C("locs on top, faded sides", 12, {
		ends: true,
		coil: 0.8,
		clump: 2.6,
		lie: 0.7,
	}),
	"braids-long": C("box braids, long", 10, {
		coil: 0.6,
		whorl: MIDDLE,
		clump: 2,
		lie: 0.9,
		fall: 0.7,
		hang: { to: 290, round: 64 },
	}),
	"cornrows-back": C("cornrows straight back", 4, {
		coil: 0.6,
		lie: 1,
		whorl: SWEPT,
		rows: 23,
	}),
	"cornrows-hanging": C("cornrows, their ends hanging behind him", 4, {
		coil: 0.6,
		lie: 1,
		whorl: SWEPT,
		rows: 23,
	}),
	"cornrows-curved": C("cornrows in curves", 4, {
		coil: 0.6,
		lie: 1,
		whorl: SWEPT,
		rows: 23,
	}),
	female8: C("pulled up in a bun", 7, {
		shape: "drawn",
		knot: true,
		whorl: [0, -120, -120],
		lie: 1,
	}),
};
// How long its hairs stand out of the mass of it (see hairMass.ts).
export const fuzzOf = (cut: HairCut) =>
	cut.fuzz ?? Math.min(6, Math.max(2, cut.len * 0.45));
export const cutOf = (id: string | undefined) =>
	id && id !== "bald" && id !== "none" ? CUTS[id] : undefined;
// (A cut of short hair with what is drawn hanging behind his head: by that,
// and by his hair, the cut that is both.)
const BEHIND: Record<string, Record<string, string>> = {
	"cornrow-braids": {
		cornrows: "cornrows-hanging",
		"cornrows-back": "cornrows-hanging",
	},
};
export const cutBehind = (
	hair: string | undefined,
	behind: string | undefined,
) => (hair && behind && BEHIND[behind]?.[hair]) || hair;

// HIS HAIR AS GROWN, on his head as made (see headGeo.ts HeadDeep
// `grown`): which cut, its color (0 - 255), coiled or not; and how it is
// cut round the sides and back of his head (see SIDE): faded, bald on
// top, a strip down the middle, long (hanging down behind his ears).
export type HeadGrown = {
	id: string;
	color: readonly [number, number, number];
	coil: number;
	fade: boolean;
	// (So much further down than most: see HairCut `low`.)
	low?: number;
	wide?: number;
	crown: boolean;
	strip: boolean;
	long: boolean;
	// Long, pulled back tight (a ponytail): round his nape as a short cut
	// is, not hair all down the back of his head.
	tied?: boolean;
	// Cut so short he is all but shaved (a buzz): grown as SIDE has it
	// all over, not as drawn (thin, all but see-through).
	thin: boolean;
	// Drawn mirrored (see faces.js hair.flip).
	flip: boolean;
	// Strapped down (see headWear.ts).
	under?: Strap[];
};

// HOW A CUT GROWS ROUND THE SIDES AND BACK OF HIS HEAD (faces.js units, as
// his head's points are: down from the middle of his face, forward of his
// ear canal), where his picture cannot say (the sides of his head are from
// in front, the back from behind: in front of his ear and behind it are
// the same of it) - as a barber cuts it: down in front of his ear to a
// sideburn (so far below the top of his ear, from so far forward of its
// front), back up to his temple further forward; round over the top of
// his ear (so far over it, unless the cut comes down over it); down
// behind his ear to his nape (so far down, so far back of his ear) - its
// edge soft over so much. Faded: from so high, down to so little of it at
// its edge (at the back of his head, by so far down: a skin fade is down
// to his skin at his nape, not at the foot of his neck). Bald on top: none over his crown, above a line round his head
// so far down in front, so far behind (soft over so much). A strip: the
// sides of it faded from so far either side of his middle, over so much.
export const SIDE = {
	overEar: 4,
	burn: { down: 42, from: 5 },
	temple: { y: -25, from: 12, to: 40 },
	brow: { y: -118, from: 45, to: 70 },
	nape: { y: 150, back: 38 },
	soft: [14, 4],
	fade: { top: -122, least: 0.02, side: -40, nape: 45, round: [85, 150] },
	crown: { front: -95, back: -45, from: 70, to: 140, soft: 10 },
	strip: { half: 26, soft: 26, least: 0.4 },
} as const;
// (His ear, where the cut goes round it: the top of it, its front and its
// back - how far round his head from straight ahead of him, degrees - and
// how far down over it the cut comes. Round his head, not forward and
// back: under the back of his skull, in over his nape, is behind his ear
// still.)
export type GrownEar = {
	top: number;
	front: number;
	back: number;
	over: number;
};
const sm = (a: number, b: number, x: number) => {
	const t = Math.max(0, Math.min(1, (x - a) / (b - a)));
	return t * t * (3 - 2 * t);
};
const mixN = (a: number, b: number, t: number) => a + (b - a) * t;
export const grownSide = (
	x: number,
	y: number,
	z: number,
	g: Pick<
		HeadGrown,
		"fade" | "low" | "wide" | "crown" | "strip" | "long" | "tied"
	>,
	ear: GrownEar,
) => {
	const top = ear.top - SIDE.overEar + ear.over;
	const long = g.long && !g.tied ? 1 : 0;
	const a = (Math.atan2(Math.abs(x), z) * 180) / Math.PI;
	let low: number;
	if (a < ear.front) {
		low = mixN(
			top,
			top + SIDE.burn.down,
			sm(ear.front + 1, ear.front - SIDE.burn.from, a),
		);
		low = mixN(
			low,
			SIDE.temple.y,
			sm(ear.front - SIDE.temple.from, ear.front - SIDE.temple.to, a),
		);
		low = mixN(
			low,
			SIDE.brow.y,
			sm(ear.front - SIDE.brow.from, ear.front - SIDE.brow.to, a),
		);
	} else if (a > ear.back) {
		low = mixN(top, SIDE.nape.y, sm(ear.back, ear.back + SIDE.nape.back, a));
		low = mixN(low, 1000, long);
	} else {
		low = mixN(top, 1000, long * sm(ear.front, ear.back, a));
	}
	let d = 1 - sm(low - SIDE.soft[0], low + SIDE.soft[1], y);
	if (g.fade) {
		d *= mixN(
			1,
			SIDE.fade.least,
			sm(
				SIDE.fade.top,
				mixN(
					SIDE.fade.side,
					SIDE.fade.nape,
					sm(SIDE.fade.round[0], SIDE.fade.round[1], a),
				),
				y - (g.low ?? 0),
			),
		);
	}
	if (g.crown) {
		const edge = mixN(
			SIDE.crown.front,
			SIDE.crown.back,
			sm(SIDE.crown.from, SIDE.crown.to, a),
		);
		d *= sm(edge - SIDE.crown.soft, edge + SIDE.crown.soft, y);
	}
	if (g.strip) {
		d *= mixN(
			SIDE.strip.least,
			1,
			1 -
				sm(
					SIDE.strip.half,
					SIDE.strip.half + SIDE.strip.soft,
					Math.abs(x) - (g.wide ?? 0),
				),
		);
	}
	return d;
};
// (How far round toward the side of his head his drawing says where his
// hair grows - how much his scalp there faces ahead, 0 - 1: from the one
// to the other; past it, round the side, the cut - see grownSide. Bald on
// top, till it faces ahead so much, no more of it than the cut has there:
// his drawing of the hair round the sides of his head is of it seen side
// on, up his outline, not where on his temple it grows.)
export const FACE_FRONT = [0.15, 0.55] as const;
export const FACE_CUT = [0.55, 0.8] as const;
// (So much: his drawing's, the cut's - see grownSide - and how much his
// scalp faces ahead there.)
export const grownFront = (
	drawn: number,
	side: number,
	face: number,
	crown: boolean,
) => {
	const cut = crown ? 1 - sm(FACE_CUT[0], FACE_CUT[1], face) : 0;
	const d = drawn + (Math.min(drawn, side) - drawn) * cut;
	return side + (d - side) * sm(FACE_FRONT[0], FACE_FRONT[1], face);
};

// HIS HAIRLINE A ZONE, NOT A LINE (Beehner 2008): his hair thinning out
// toward it over so much (faces.js units) - as thick at it as so much of
// all of it - and past it, on his skin, single hairs, fewer and fewer, so
// far out of it at most, so many of them at it. In and out unevenly along
// it, so much (of each), every so far along it - only along the edge of
// his hair so thick at least (not a lock of it drawn down his face); a
// fringe, cut, so much as far past it.
export const ZONE = {
	deep: 12,
	in: 16,
	edge: 0.5,
	out: 11,
	most: 0.44,
	ends: 0.3,
	uneven: 0.45,
	every: 9,
} as const;
// HOW MUCH HAIR HIS PICTURE SAYS GROWS AT A POINT (see headGeo.ts: a head
// bald under his hair grown out of him), from its fourth number (0 - 255):
// none under so much (cloth); from the one to the other, his hair faded
// as drawn, the least of it to all of it; then less and less of it - his
// hairline - from the one to the other (none past it: his skin).
export const PIC_GROWN = {
	cloth: 96,
	fade: [97, 128],
	line: [140, 249],
} as const;
export const picGrown = (a: number) => {
	if (a < PIC_GROWN.cloth) {
		return 0;
	}
	if (a <= PIC_GROWN.fade[1] + 0.5) {
		return sm(
			0.06,
			0.8,
			(a - PIC_GROWN.fade[0]) / (PIC_GROWN.fade[1] - PIC_GROWN.fade[0]),
		);
	}
	return Math.max(
		0,
		Math.min(
			1,
			(PIC_GROWN.line[1] - a) / (PIC_GROWN.line[1] - PIC_GROWN.line[0]),
		),
	);
};
// (The other way: the fourth number for so much hair - faded, or along
// his hairline.)
export const grownPic = (d: number, faded: boolean) => {
	if (!faded) {
		return Math.round(
			PIC_GROWN.line[1] - (PIC_GROWN.line[1] - PIC_GROWN.line[0]) * d,
		);
	}
	let best = PIC_GROWN.fade[0];
	for (let a = PIC_GROWN.fade[0]; a <= PIC_GROWN.fade[1]; a++) {
		if (Math.abs(picGrown(a) - d) < Math.abs(picGrown(best) - d)) {
			best = a;
		}
	}
	return best;
};
// (Coiled tight, whatever the cut, if his skin is so dark and his hair is
// cut so short: most such men's hair.)
const DARK = 0.42;
const COILS_UNDER = 10;
export const grownOf = (
	hairId: string | undefined,
	color: readonly [number, number, number],
	skin: readonly [number, number, number],
	style: {
		fade?: boolean;
		crown?: boolean;
		strip?: boolean;
		long?: boolean;
		tied?: boolean;
		thin?: boolean;
		flip?: boolean;
	},
): HeadGrown | undefined => {
	const cut = cutOf(hairId);
	if (!cut) {
		return;
	}
	const dark = (skin[0] * 0.3 + skin[1] * 0.59 + skin[2] * 0.11) / 255 < DARK;
	return {
		id: hairId!,
		color,
		coil: cut.coil ?? (dark && !cut.hang && cut.len <= COILS_UNDER ? 1 : 0),
		fade: !!style.fade,
		...(style.fade && cut.low && { low: cut.low }),
		...(style.strip && cut.wide && { wide: cut.wide }),
		crown: !!style.crown,
		strip: !!style.strip,
		long: !!style.long,
		...(style.long && style.tied && { tied: true }),
		thin: !!style.thin,
		flip: !!style.flip,
	};
};
