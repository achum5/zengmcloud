import { apart, apartDone } from "./apart.ts";
import type { PicCanvas } from "./canvases.ts";
import type { FaceConfig } from "facesjs";
import type { HeadCast } from "./headCast.ts";
import {
	type BeardSource,
	beardBuild,
	type BrowSource,
	browsBuild,
	type HeadBeard,
} from "./beard3d.ts";
import { stubbleOf, type Stubble } from "./stubble.ts";
import {
	cutOf,
	grownPic,
	type HeadGrown,
	PIC_GROWN,
	picGrown,
	ZONE,
} from "./hairGrown.ts";
import { type CardsKit, cardsBuild, type HairCards } from "./hairCards.ts";
import { type HairMass, massBuild, scalpOf } from "./hairMass.ts";
import {
	type Affine,
	type FaceParts,
	type PartKit,
	type PartKits,
	type PartLod,
	type PartRelief,
	partPlacements,
} from "./faceParts.ts";
import {
	closedMouthOf,
	drawnEyesOf,
	frameOf,
	type EyeSolid,
	eyeMesh,
	eyeSolidOf,
	eyeUnderOf,
	lidAt,
	type DrawnEye,
	type RealEye,
	realEyeOf,
	type ShutMouth,
} from "./faceReal.ts";
import { HINGE, LID_SAMPLES } from "./faceRest.ts";
import type { FaceRig } from "./faceRig.ts";
import type { HeadWear, HeadWorn } from "./headWear.ts";
import {
	type Laid,
	laidOn,
	type Man,
	MAN_MM,
	type ManBones,
	manOn,
} from "./manHead.ts";

// HIS HEAD WITH DEPTH, MADE FROM HIS OWN FACE'S DRAWING (a trial - see
// gpu/look.ts `head3d`): faces.js's drawing of him kept as the front of his
// head, so from in front he is the face he always was; the outline of his
// head and hair blown up into a shape with a front and a back - deep where
// it is far in from its edge, round at the edge - so an afro, a high top,
// a bun, a headband all stand off his head as they are drawn; and the back
// of his head his hair down to his nape, or his skin. Made once a face
// (see faces.ts headDeep), from the drawing's layers as plain pixels.

// THE LAYERS: `w` by `h` pixels each, `scale` of them to one of faces.js's
// units, the first at (x0, y0) of its 400 x 600 box. `pic`: all of him as
// drawn (RGBA, not premultiplied); the rest how much of each is there, a
// byte a pixel - his head (his skin), his ears, his hair in front of his
// head, his hair behind it, and what he wears round it (a headband).
export type HeadLayers = {
	w: number;
	h: number;
	x0: number;
	y0: number;
	scale: number;
	pic: Uint8ClampedArray;
	head: Uint8Array;
	ear: Uint8Array;
	hair: Uint8Array;
	hairBg: Uint8Array;
	band: Uint8Array;
	// The lines drawn on his face - creases of it, under his eyes, by his
	// mouth, across his forehead (see CREASE): not drawn on him, his face
	// creased there.
	lines?: Uint8Array;
	// His eyes as drawn, by themselves: where each is open (its white and
	// its pupil), and where it is dark - his pupils, and the lids some are
	// drawn with (see paintEyes).
	eyes?: Uint8Array;
	pupils?: Uint8Array;
	// His brows as drawn, by themselves, and their color (see paintBrows).
	brows?: Uint8Array;
	browColor?: readonly [number, number, number];
	// His mouth as drawn, by itself: which part of it each pixel is (see
	// MOUTH_PART, paintMouth).
	mouth?: Uint8Array;
	// His beard and his mustache as drawn, by themselves: where (see
	// paintBeard), and their colors (RGBA).
	facialHair?: Uint8Array;
	beard?: Uint8ClampedArray;
	// The lines on his hair as drawn, and on the hair behind his head, by
	// themselves (see HAIR_SHADE): not drawn on him, shade between its
	// locks and under its edge there.
	hairLine?: Uint8Array;
	hairBgLine?: Uint8Array;
	// Laid out as a man is (see manHead.ts laidOn): where on his drawing as
	// faces.js has it each point of it is from.
	laid?: Laid;
};
// THE PARTS OF HIS MOUTH AS DRAWN (see HeadLayers `mouth`).
export const MOUTH_PART = { lips: 1, teeth: 2, inside: 3, line: 4 } as const;
export type HeadTone = {
	// (0 - 255 each.)
	skin: readonly [number, number, number];
	hair: readonly [number, number, number];
	bald: boolean;
	// Hanging down past his neck.
	long: boolean;
	// His nose as drawn (see HeadNose): an average one, if not told.
	nose?: HeadNose;
	// His haircut round the back of his head (see faces.ts HairStyle): bald
	// on top, a fringe round the back; thin all over; faded low at the back
	// and sides; a strip down the middle, faded either side of it.
	cut?: { crown?: boolean; thin?: boolean; fade?: boolean; strip?: boolean };
	// Which of faces.js's ears his are (see EAR_SHAPES), and how big.
	ear?: string;
	earSize?: number;
	// His head sculpted (see headSculpt.ts), not his drawing blown up.
	sculpt?: boolean;
	// His face kept just as faces.js draws it, his head built round it (see
	// CARTOON): no eyes, brows, mouth or beard of its own - the drawing's, on
	// his face's own shape under it - but for his parts that are real (see
	// `parts`, faceReal.ts: his eyes).
	drawn?: boolean;
	// His irises' color, real eyes' (see faceReal.ts irisOf; 0 - 255).
	iris?: readonly [number, number, number];
	// His face's parts as faces.js has them, for a drawn head's parts of
	// their own - his nose... (see faceParts.ts, PART3D).
	parts?: FaceParts;
	// His lips so many times as tall as most (see faceReal.ts MOUTH_REST
	// `full`).
	lips?: number;
	// His beard real hair grown out of his skin (see beard3d.ts), not drawn
	// on him: which of faces.js's it is, and curled tight (his hair is).
	beard?: {
		id: string;
		longer?: number;
		coil: boolean;
		color: readonly [number, number, number];
	};
	// How dark the stubble on his face is (faces.js's own number for it, 0 -
	// 1), not drawn on it: grown where a man's beard is (see stubble.ts), and
	// his hair, his head shaved - in his hair's own color, none of it on him.
	stubble?: number;
	stubbleHair?: readonly [number, number, number];
	shaved?: boolean;
	// (His hair faded at the sides, or cut to a shade all over.)
	faded?: "all" | "fade";
	// His hair real hair grown out of his head (see hairGrown.ts): his head
	// bald under it, his skull - nothing of his hair's drawing in his shape,
	// only on his picture, where it grows (see hairMass.ts).
	grow?: HeadGrown;
	// What he wears on his head, made to fit it (see headWear.ts).
	worn?: HeadWorn;
	// Made small (see HEAD_SMALL).
	small?: boolean;
	// Made only to be cast (see headCast.ts): its cast all there is of it.
	castOnly?: boolean;
};
// HIS NOSE, A REAL ONE IN PLACE OF ITS DRAWING (faces.js units; each of
// faces.js's noses its own - see faces.ts noseOf): how far down the drawing
// its foot is and how wide it is across its wings; how big a nose it is (1
// about average: see faces.ts profileOf) and, for its kind, how far out of
// his face it stands (times an average one's), how round its tip (its
// radius), how flared its wings (times an average one's), how wide its
// bridge (half of it), a hump down its bridge (under 0, a scoop), and its
// tip turned up (under 0, down).
export type HeadNose = {
	foot: number;
	wide: number;
	big: number;
	out: number;
	tip: number;
	flare: number;
	bridge: number;
	hump: number;
	up: number;
};
export const NOSE_AVERAGE: HeadNose = {
	foot: 392,
	wide: 46,
	big: 1,
	out: 1,
	tip: 9,
	flare: 1,
	bridge: 7,
	hump: 0,
	up: 0,
};

// A point of it, in floats: where it is (faces.js units from the middle of
// his face: across the drawing, down it, and toward whoever looks at it);
// which way it faces; where on the picture its color is (0 - 1: the
// drawing's own there - at his edge, a little way in from it), where the
// back of his head's is, and how much of that it takes (the front of him
// 0; the back of him 1 and how much over that - see PIC_BEARD).
export const HEAD_POINT = 11;
export type HeadMesh = {
	// How big its cells (faces.js units).
	cell: number;
	points: Float32Array;
	idx: Uint16Array;
	// His ears, as fine (see earMesh): points as his head's are, drawn with
	// it.
	ears: { points: Float32Array; idx: Uint16Array };
};
export type HeadDeep = {
	// The picture its points are colored from: the drawing, and the back of
	// his head beside it (RGBA, all of it solid).
	pic: { w: number; h: number; data: Uint8ClampedArray };
	// His face as finely as it is shaped, finer than his meshes - in the
	// light on it: a pixel of the drawing at a time (the left `w` of the
	// picture), the way it faces there across and down (out of him -1 - 1,
	// a byte each: 128 straight out of him), and how much of it is the
	// opening of his eye (see eyes), three bytes a pixel.
	bump: { w: number; h: number; data: Uint8Array };
	// His eyeballs, in his head where his eyes are drawn (see HeadEye): the
	// picture has the whites of his eyes, open as drawn; his irises are on
	// his eyeballs, ahead of him, whichever way he is seen.
	eyes?: readonly HeadEye[];
	// The finest first.
	meshes: HeadMesh[];
	// His face's shape for it to move (see faceRig.ts): a head built round
	// his drawing, with his mouth shut on real lips.
	rig?: FaceRig;
	// Sculpted (see headSculpt.ts): its meshes as fine as it is shaped -
	// nothing of `bump`, no eyes of `eyes` (his eyeballs his own, with his
	// ears in his meshes).
	sculpted?: boolean;
	// Sculpted: drawn so much smaller than his drawing's head (see
	// headSculpt.ts HEAD_SIZE), round the foot of its neck (faces.js units:
	// down his drawing, forward), which stays where his body's neck is.
	size?: { k: number; y: number; z: number };
	// How far it reaches from the middle of his face (faces.js units).
	reach: number;
	// Made small: which of a whole head's meshes his first is as coarse as
	// (see HEAD_SMALL).
	first?: number;
	// It seen small, cast from it (see headCast.ts).
	cast?: HeadCast;
	// Only its cast here (see headCast.ts castOf): how his head as made is
	// had once he is close (see gpu/heads3d.ts nearOf) - `first`: the picture
	// about to be close on him, so ahead of everybody else's.
	close?: (first?: boolean) => Promise<HeadDeep | undefined>;
	// Never who the picture is of (the people at the back of a scene - see
	// crew.ts CrewMember `extra`), or made with no room for more:
	// drawn as a head seen small is however big he
	// is, none of his close-up parts kept (see gpu/heads3d.ts Tier).
	far?: boolean;
	// His hair drawn elsewhere, over it: his head bald (see faces.ts
	// headHair) - and, for what draws it, his face and his team's colors
	// (a band round his head in them).
	bare?: boolean;
	face?: FaceConfig;
	// Where his beard comes up to round the side of his head, toward his
	// temple: the top of it each side (faces.js Y; the drawing's left side
	// first) - none that side if it does not come out to his edge there
	// (see beardRound).
	beardTop?: readonly [number | undefined, number | undefined];
	// The stubble on his face (see stubble.ts).
	stubble?: Stubble;
	// His beard, real hair (see beard3d.ts) - and his brows.
	beard?: HeadBeard;
	brows?: HeadBeard;
	// His hair, real hair grown out of his head (see hairGrown.ts), and the
	// mass of it round his skull (see hairMass.ts).
	grown?: HeadGrown;
	mass?: HairMass;
	// His hair in cards, if his cut is groomed in them (see hairCards.ts) -
	// no mass of it then.
	cards?: HairCards;
	colors?: [string, string, string];
	// What he wears on it: a headband, goggles, a mask (see headWear.ts).
	wear?: HeadWear;
	// The cap on his head, if he is in one - a draft pick's (see capHead.ts,
	// capGeo.ts): its crown, its panels and its button (0 - 255), and his
	// team's logo for the front of its crown. (Put on him on the page: his
	// head under it built with his hair cut short, as faces.js has it under
	// a cap.)
	cap?: {
		crown: readonly number[];
		panel: readonly number[];
		trim: readonly number[];
		crest?: PicCanvas;
	};
};

// AN EYEBALL OF HIS: the middle of it in his head (his meshes' units -
// across, down, forward of the middle of his face), how big round, and
// how big round his iris on the front of it is.
export type HeadEye = {
	x: number;
	y: number;
	z: number;
	r: number;
	iris: number;
	// A real eye's (see faceReal.ts): its iris's color (0 - 255), his
	// eyeball its own mesh, round as it is - not the old drawn eye's, deeper
	// than round (see IRIS.deep).
	c?: readonly [number, number, number];
};
// The middle of his face in faces.js's box (see faces.ts).
export const HEAD_MID = { x: 200, y: 300 };
// How deep his head is in front of its middle, and how far in from its
// edge it is as deep as it gets (faces.js units: his head is 400 of them,
// crown to chin); the back of it so much deeper than half as wide as his
// head and hair are, between so much - a head a quarter longer, brow to
// back, than it is wide, as a man's is (not as deep as it is wide: thin
// side on and from behind).
const D_FRONT = 118;
const RISE = 92;
// (His chin, the front of it facing ahead, not rounded off under him: as
// deep as it gets so much nearer his edge, from so far down the drawing to
// so far - what is drawn on it, a goatee, seen from in front.)
const CHIN = { rise: 40, y0: 390, y1: 470 };
const D_BACK = { more: 82, least: 175, most: 250 };
// (The back of his head round all the way over, not flat behind or to a
// point: as deep as it gets at his middle - the furthest in from his edge
// - and no nearer his edge than so much.)
const BACK_RISE = 110;
// HIS HEAD'S SHAPE, a man's as measured (see headShapeAt): his head 400
// faces.js units crown to chin, as a man's is 232 mm (the US Army's ANSUR
// II survey: menton-sellion 123 mm of it; head length 200 mm, breadth
// 155) - and faces.js draws his brows, eyes, nose and mouth where a man's
// are on that, so only his depth is from here, his width from the drawing.
const MM = 400 / 232;
// Down the middle of him, so far down from his crown (mm), so far forward
// of his ear canal (mm) - his face as it is under his nose, lips and chin
// (see reliefAt): his forehead back over his crown; his brow (glabella)
// 100 forward, his ear canal halfway along his head (glabella to the back
// of his skull 200 - ANSUR II), his nose's bridge 96 and its foot 108 (of
// it straight back to his ear canal: Farkas's tragion-nasion 123,
// -subnasale 133 less his head's half breadth), the arch of his teeth
// under his mouth (his lips, the fold under them and his chin over it in
// relief - see reliefAt), his chin round under to its foot, 91 forward
// (tragion-gnathion 150) - a curve, not a point. From his nose's foot down,
// as far down his own drawing as his mouth and chin are drawn (see
// headLowOf).
const HEAD_FRONT: readonly (readonly [number, number])[] = [
	[0, 5],
	[3, 29],
	[8, 44],
	[15, 57],
	[25, 69],
	[40, 80],
	[55, 88],
	[75, 96],
	[99, 100],
	[109, 96],
	[130, 99],
	[150, 103],
	[165, 105.5],
	[174, 106.5],
	[186, 107.5],
	[195, 107],
	[205, 105.5],
	[214, 103.5],
	[222, 101.5],
	[226, 100.7],
	[229, 98.4],
	[231, 95.6],
	[232, 91.5],
];
// And behind: the back of his skull fullest at his brow's height, 100 back
// of his ear canal; in under it to his nape (the knob of it, the inion,
// level with his ear canal) - his skull standing out over his neck by an
// inch or more; down the back of his neck; then forward in under his jaw
// to his throat (in his neck - see the body's) and along under his chin
// (the angle at his throat a right angle and a little more - 100 degrees,
// as measured of men's profiles), all but level under its foot.
const HEAD_BACK: readonly (readonly [number, number])[] = [
	[0, 5],
	[3, -19],
	[8, -34],
	[15, -47],
	[25, -62],
	[40, -78],
	[65, -94],
	[97, -100],
	[120, -97],
	[135, -90],
	[150, -78],
	[165, -68],
	[190, -64],
	[205, -48],
	[218, -8],
	[223, 10],
	[227, 35],
	[229.5, 60],
	[231, 80],
	[232, 91.5],
];
// Where he is widest across, so far forward of his ear canal: his skull,
// just behind it, down to his ears' lobes (his ears over it there); then
// along the lower edge of his jaw - its angle 5 in front of his ear canal
// at his mouth's height, then forward and down to his chin (25 degrees, a
// man's jaw is, off level - its angle 124 degrees).
const HEAD_SIDE: readonly (readonly [number, number])[] = [
	[0, 5],
	[15, -5],
	[40, -12],
	[150, -10],
	[168, -3],
	[190, 5],
	[205, 30],
	[218, 56],
	[228, 80],
	[232, 91.5],
];
// How round each slice across him is, in front of where he is widest and
// behind it (a superellipse's: 2 round as an egg is; less, more of a
// wedge; more, squarer): his crown round, his forehead broad, his face
// wrapping round from his nose back to his cheekbones, round his mouth
// more yet (the arch of his teeth); his skull round behind.
const HEAD_ROUND: readonly (readonly [number, number, number])[] = [
	[0, 2, 2],
	[40, 2.2, 2],
	[90, 2.3, 2.1],
	[120, 2, 2.1],
	[160, 1.8, 2],
	[195, 1.65, 2],
	[225, 1.8, 2],
	[232, 2, 2],
];
// (And fullest behind, so high up - round from there over his crown and
// down to his nape, as an egg is: so much of its depth so, so tall.)
const OCCIPUT = { y: 285, ry: 240, round: 0.65 };
// (His hair as far forward as his face over his forehead, well back of it
// by his cheeks: so much of D_FRONT, from so far down the drawing to so
// far.)
const HAIR_FWD = { y0: 170, y1: 400, at0: 1.02, at1: 0.42 };
// (The back of him drawn in under his skull to his nape.)
const TUCK = { y0: 370, y1: 470, at1: 0.3 };
// What is seen past his head and the hair over it - the hair behind his
// head (a mullet, a shag down his neck): thin, and swept back along the
// side of his head, so much further back as it is out from it (from in
// front, it stands out of his head; side on, it lies along it, all of its
// shape to see) - to no further back than so much: down by his neck, not
// standing out behind it in blades, its ends seen side on.
const BEHIND = { sweep: 1.6, most: 40 };
const HAIR_BEHIND = { front: 8, back: 26, rise: 20 };
// HIS EARS, each its own (see earsOf, earMeshes): a plate standing out of
// the side of his head at an angle, an ear's shape side on (see EAR_SHAPES)
// - as tall as drawn (so much bigger, so much lower: faces.js draws them
// small, high), its rim as far out of his head as so much of how far out
// of it it is drawn (no less than so much; at the most at so steep an
// angle); its root so far in from his edge, out of his head (so much
// more, over its first so much) a bend steeper than the rest of it, so far
// back of the middle of him, and so far under his head. As thick as so
// much, thinner to nothing
// round its edge; the rim round its top and back standing out so much, so
// far in from its edge, so wide (down to its lobe); the bowl in it (so far
// along it and down it, so big - of how deep and tall it is) so deep, a
// ridge round the top and back of it (so far out from it, of its size, so
// wide; forked up top, toward its front, so much) standing out so much; a
// flap over the front of the bowl (its tragus) and a bump at the foot of
// its back (its antitragus), each so far along it and down it, so big,
// standing out so much; its lobe, from so far down it, so many times as
// thick; and its color so much darker in its hollows (see EAR_SWATCH). An
// ear so little of which is seen past his hair: under it, none. Its mesh
// so fine for each of his head's (see HEAD_CELLS): its folds seen close,
// no more than its outline from further.
const EAR3D = {
	big: 1.35,
	low: 10,
	out: 0.9,
	least: 6,
	steep: 0.65,
	sink: 4,
	lift: 9,
	z: -4,
	under: 5,
	thick: 2.4,
	rim: { up: 4.2, at: 2.8, wide: 2.1, lobe: 0.72 },
	bowl: { u: 0.27, v: 0.53, ru: 0.22, rv: 0.18, deep: 8 },
	ridge: { up: 2.6, at: 1.6, wide: 0.32, fork: 0.5 },
	tragus: { u: 0.06, v: 0.56, ru: 0.07, rv: 0.09, up: 3.4 },
	antitragus: { u: 0.36, v: 0.74, ru: 0.08, rv: 0.06, up: 2.4 },
	lobe: { from: 0.76, more: 1.8 },
	shade: 0.75,
	seen: 0.15,
	cells: [2, 5.6, 9.6, 18],
};
// An ear side on, each of faces.js's its own (of how deep it is back along
// his head and how tall, from its root and its top): the round of it up
// top and its lobe (each its middle and half its size); how deep it is, of
// how tall.
type EarShape = {
	top: readonly [number, number, number, number];
	lobe: readonly [number, number, number, number];
	deep: number;
};
const EAR_SHAPES: Record<string, EarShape> = {
	ear1: {
		top: [0.45, 0.38, 0.55, 0.4],
		lobe: [0.34, 0.8, 0.32, 0.2],
		deep: 0.6,
	},
	ear2: {
		top: [0.45, 0.4, 0.5, 0.42],
		lobe: [0.27, 0.82, 0.26, 0.18],
		deep: 0.52,
	},
	ear3: {
		top: [0.52, 0.34, 0.48, 0.36],
		lobe: [0.3, 0.76, 0.3, 0.24],
		deep: 0.6,
	},
};
// (Where it is across, side on, at so far down it: from, to - none there.)
const earAcross = (e: EarShape, v: number): [number, number] | undefined => {
	let a = Infinity;
	let b = -Infinity;
	for (const [cu, cv, ru, rv] of [e.top, e.lobe]) {
		const t = (v - cv) / rv;
		if (Math.abs(t) < 1) {
			const half = ru * Math.sqrt(1 - t * t);
			a = Math.min(a, cu - half);
			b = Math.max(b, cu + half);
		}
	}
	return b > a ? [a, b] : undefined;
};
// (His ears' color, beside the rest of his picture: his skin, darker down
// it - so many pixels across.)
export const EAR_SWATCH = 4;
// What is drawn past his head, his hair and his ears (a beard under his
// chin, the arms of his glasses): thin.
const THIN = { deep: 8, rise: 6 };
// Its drawn outline is not painted down the side of his head: near his
// edge each point takes its color from so far in.
const COLOR_IN = 9;
// The back of his head takes the front's color at his edge, its own from
// so far in.
const BACK_IN = 34;
// His hair comes down the back of his head to here (hanging long, to
// here), lower in the middle than by his ears by so much.
const NAPE = { short: 455, long: 640, dip: 45, across: 110, soft: 22 };
// (A band round his head: a row of it across so much of him.)
const BAND_ACROSS = 0.5;
// His haircut from behind, as figure.ts fillHair draws it (faces.js units):
// bald on top inside so much of the back of his head; faded from so far
// down to his nape, toward his skin (so much of it, then so much); a strip
// down the middle so wide each side, fading out over so much more.
const CROWN = { y: 120, rx: 150, ry: 130 };
const FADE = { top: 251, mid: 0.7, low: 0.9 };
const STRIP = { half: 29, soft: 41 };
// How big a cell of each mesh, the finest first (faces.js units): the
// coarsest for a head a few pixels across, as most are from the broadcast
// camera - no more of him to draw than can be seen (see gpu/heads3d.ts
// headLod).
export const HEAD_CELLS = [8, 14, 24, 40] as const;
// WHAT EACH PIXEL OF HIS PICTURE IS, in its alpha (all of it solid all
// the same): his skin or what is drawn on it, his hair, or cloth (a band
// round his head) - lit as each is (see gpu/heads3d.ts).
export const PIC_SKIN = 255;
export const PIC_HAIR = 128;
// (A head bald under his hair grown out of him - see HeadTone `grow`: his
// hair as drawn on his picture, how faded it is there from the least to the
// most of it, 0 - 1, its fourth number from the one to the other.)
export const GROWN_FADE = PIC_GROWN.fade;
export const PIC_CLOTH = 32;
// (And on the sides of his head, his beard on his skin: hair, as much as
// it is his beard - from PIC_SKIN, bare, to this, all beard - so that
// behind his ears, where the sides of his head go on round the back of
// him, it is left off: his skin there - see gpu/heads3d.ts.)
export const PIC_BEARD = 160;
// (His lips: his skin, but no stubble on them - see stubble.ts. Past where any
// hair is told: see hairGrown.ts PIC_GROWN.)
export const PIC_LIP = 250;
// HIS BEARD ON THE SIDES OF HIS HEAD (see the picture's sides, under the
// back of it): no higher than so far down the drawing by his edge, so much
// lower so far in from it (faces.js units) - softly, over so much - and
// none right at his edge, fading in over so much.
const SIDE_BEARD = { top: 300, drop: 120, forward: 28, soft: 26, rim: 8 };
// THE LINES DRAWN ON HIS FACE, creases in it instead (see HeadLayers
// `lines`): so deep, as wide as so much of a line either side, so much
// darker in them; his face's hollows darker (so much a unit deep, at the
// most so much), over so much round them.
const CREASE = { deep: 2.6, soft: 2.2, dark: 0.14 };
// DOWN IN A FOLD OF HIS SKIN (see lineRelief): its red darkened so much
// less, its blue so much more (as a power of how much its green is) - the
// light that gets into it through his skin, warm.
const FOLD = { r: 0.7, b: 1.2 };
// THE LINES ON HIS HAIR AS DRAWN, shade between its locks and under its
// edge instead (see HeadLayers `hairLine`): as wide as so much of a line
// either side, so much darker.
const HAIR_SHADE = { soft: 2.4, dark: 0.32 };
// HIS FACE'S HOLLOWS darker (see CREASE): so much a unit deep, at the most
// so much, over so much round them - from his brows down (none on his
// forehead, nor where his hair stands off it), over so much.
const HOLLOW = { dark: 0.045, most: 0.42, round: 6, from: 250, over: 30 };
// HIS EYES, real ones in place of their drawing (see paintEyes), each where
// and the shape it is drawn open (faces.js units) - as wide open as drawn,
// his face's own look: his upper lid's edge down over so much of it, so it
// is open no more than so much; the white of it, darker under his lid (so
// much at the most) and pinker at its corners (so much of its width); his
// iris as big as his pupil is drawn, a little more (no smaller than so
// much, no more than so much of how wide his eye is) and where it is
// drawn - else so big (at the most so much of how wide his eye is), tucked
// so much of it under his upper lid (its colors: see IRIS); his lashes
// along his upper lid so thick (thinner to the
// inner corner) and along his lower one so thick, so dark; the crease over
// his lid so far over it (and so much of how far his lid is down over his
// eye as drawn), so deep, so much darker, so wide; his eyeball
// standing out of its opening so much, his lids so much round it - and
// the ball of it in his head (see HeadEye), so much of how wide his eye is
// round (a man's is 24 mm across, his eye open 30), no less than so much
// of his iris.
const EYE = {
	lid: 0.06,
	open: 80,
	white: [238, 234, 226] as const,
	shade: 0.8,
	corner: 0.16,
	drawnIris: { more: 1.1, least: 3, wide: 0.45 },
	iris: 12.5,
	irisWide: 0.3,
	tuck: 0.22,
	lash: { top: 3, low: 0.9, lowK: 0.35, c: [26, 18, 14] as const },
	crease: { above: 6, lift: 0.5, deep: 0.8, dark: 0.08, wide: 2.6 },
	ball: 2.6,
	span: 6,
	lidUp: 1.6,
	globe: { wide: 0.42, iris: 1.35 },
};

// HIS IRIS on his eyeball (see HeadEye, heads3d.ts): its colors (dark, as
// faces.js draws it) - darker round its rim, from so far out - and its
// pupil, so much of it across; on his cornea, as round as a ball so much
// of his eyeball's size (a man's: 7.8 mm, his eyeball 12), seen across
// all of it (as a cornea's bending shows an iris side on); the ball of it
// so many times as deep as it is round (as an eye open as wide as drawn
// shows more of his eyeball side on than a man's); a glint of the light
// over him on it, so sharp, so bright, so white.
export const IRIS = {
	cornea: 0.65,
	deep: 2,
	c: [44, 30, 21] as const,
	ring: [16, 11, 8] as const,
	rimFrom: 0.62,
	pupilC: [10, 8, 7] as const,
	pupil: 0.55,
	glint: { sharp: 16, k: 0.6, c: [246, 242, 236] as const },
	// (The white of his eye where it is not shaded under his lid - see
	// EYE: his iris shaded there as it is.)
	white: EYE.white[0],
} as const;

// (How far ahead of the middle of his eyeball the front of his cornea is,
// before it is made deeper - see IRIS.deep - as heads3d.ts has them.)
export const corneaAhead = (r: number, iris: number) => {
	const ir = Math.min(iris, r * 0.9);
	const rc = Math.max(r * IRIS.cornea, ir * 1.08);
	return Math.sqrt(r * r - ir * ir) - Math.sqrt(rc * rc - ir * ir) + rc;
};

// HIS BROWS, hair in place of their drawing (see paintBrows): their edges
// soft over so much (faces.js units); so thick at the inner end of each,
// so much thinner at its tail; the hairs of it so far apart, so long, each
// lying so far up from along it at its inner end, along its body and at
// its tail (degrees), so much thicker or thinner each; it standing out of
// his face so much, each hair so much.
const BROW = {
	soft: 1.2,
	head: 0.5,
	tail: 0.35,
	solid: 0.95,
	hairs: { apart: 2, long: 5, rise: [62, 18, -8] as const, vary: 0.16 },
	up: 0.9,
	hairUp: 0.35,
};

// HIS BEARD AND HIS MUSTACHE, hair in place of their drawing (see
// paintBeard): their edges soft over so much (faces.js units); its hairs
// so far apart, so long, so much thicker or thinner each; so much of it
// there at its thickest; standing out of his face so much, each hair so
// much more.
const BEARD = {
	soft: 1.1,
	hairs: { apart: 1.8, long: 4, vary: 0.24 },
	solid: 0.94,
	up: 2,
	hairUp: 0.4,
};
// HIS MOUTH, real lips in place of its drawing (see paintMouth): where
// none are drawn, lips round the line of it as drawn, no wider than so
// much each side of its middle (faces.js units), his upper lip so tall in
// the middle of it (a dip in it so deep), his lower one so tall; their
// color his skin's times so much, so much of it, less so much under a
// mustache; their edges soft over so much; standing out of his face so
// much, the upper, the lower. Where it is not open, the line between them
// a crease so deep, so much darker, so wide; where it is, his teeth so
// colored, each so wide (in two rows where it is open so tall), lit so
// much at the least (at its edge, to its corners), the inside of his mouth
// so colored, its edge (the line drawn round it, so wide at the most - the
// inner half of it) so colored, all so far in; and its lips past its
// corners by so much.
const MOUTH = {
	wide: 30,
	upper: 6,
	lower: 8,
	bow: 0.18,
	lip: [0.9, 0.68, 0.66] as const,
	tint: 0.65,
	beard: 0.85,
	soft: 1.3,
	up: 1.2,
	low: 1.8,
	seam: { deep: 1.8, dark: 0.72, wide: 2.2 },
	teeth: [238, 233, 220] as const,
	tooth: 7,
	rows: 10,
	lit: { edge: 0.8, corners: 0.3 },
	inside: [72, 28, 24] as const,
	edge: { color: [48, 18, 16] as const, wide: 5 },
	sunk: 2,
	past: 2,
};

// HIS FACE IN RELIEF, over the drawing's front (faces.js units out of his
// face, under 0 into it - his forehead going back up to his hair is his
// head's shape, see HEAD_FRONT): his brow over his eyes and his eyes set in
// under it, the root of his nose in under his brow between them (a man's
// nasion a few mm deeper than his brow, his nose out of it at an angle, not
// straight on from his forehead - a broad saddle, not a pit), his cheekbones, his lips, his chin - and
// his nose (see noseAt). The big shapes of it, in his head's shape itself; the fine ones
// (see detailAt) only in the light on it.
const RELIEF = {
	brow: { y: 284, tall: 13, wide: 92, out: 6 },
	eyes: { x: 60, y: 314, wide: 28, tall: 17, back: 8 },
	nasion: { y: 300, wide: 22, tall: 10, in: 6 },
	// (The root of his nose: his nasal bones up out of his nasion between
	// his eyes, from so high down to so low, so far out, so wide - easing
	// out below into his nose itself, its own object, so his face is not
	// hollow between his eyes above it.)
	root: { y0: 300, y1: 338, below: 18, wide: 12, out: 9 },
	cheeks: { x: 80, y: 356, wide: 30, tall: 22, out: 5 },
	// (The soft of his face over the bone - an athlete's, lean, not fat: the
	// pad of his cheek under his eye beside his nose, and the fullness of
	// his cheek down toward the corner of his mouth, so his face is not
	// hollow between his nose and his cheekbone.)
	soft: [
		{ x: 40, y: 362, wide: 24, tall: 22, out: 5.5 },
		{ x: 68, y: 402, wide: 32, tall: 28, out: 4.5 },
	],
	// (His lips, the fold under them and his chin: so far up from the middle
	// of his mouth as drawn, or down, or up from his chin's foot - see
	// HeadLow - his lips standing out past a line from his nose's foot to
	// his chin by a little, the fold under them so far into it, as men's
	// profiles are measured: Legan and Burstone, Arnett.)
	upperLip: { at: -13, wide: 30, tall: 9, out: 4.6 },
	lowerLip: { at: 9, wide: 28, tall: 8, out: 3.2 },
	fold: { at: 0.45, wide: 24, tall: 8, in: 4.5 },
	chin: { up: 22, wide: 30, tall: 12, out: 3 },
} as const;
// HIS NOSE: from between his eyes (`top`) down its bridge to its tip, so
// far up from the drawing's foot (between so high and so low); so far out
// at its tip, a man's (Arnett: 17 mm out past the foot of it), more for a
// bigger nose and its kind but not as much more (a long nose drawn is not
// a beak); under its tip back in to his lip over so much of how far out it
// is; its bridge round across its top (as round as so much of a gaussian's
// - a bridge, not an edge); its wings either side of its tip, so much of
// its width out from the middle (between so much), so big and standing so
// much of the way out, rounding into his cheek, the crease round each so
// deep; his nostrils under them, so dark.
const NOSE = {
	top: 300,
	tipUp: 9,
	tip: [350, 412] as const,
	out: 30,
	under: 0.45,
	round: 0.08,
	wings: { at: 0.36, least: 10, most: 22, rx: 8, ry: 7, out: 0.4 },
	crease: 2.2,
	nostrils: { rx: 5, ry: 2.6, dark: 0.7 },
} as const;
const gauss = (v: number) => Math.exp(-v * v);
const smooth = (t: number) => {
	const u = clamp01(t);
	return u * u * (3 - 2 * u);
};
// (Where its tip is, how far out, how far under it.)
const noseFrame = (nose: HeadNose) => {
	const tipY =
		Math.min(NOSE.tip[1], Math.max(NOSE.tip[0], nose.foot - NOSE.tipUp)) -
		nose.up * 4;
	const out = NOSE.out * Math.sqrt(nose.big * nose.out);
	const tipR = nose.tip * Math.sqrt(nose.big);
	const under = Math.max(tipR * 1.1, out * NOSE.under * (1 + nose.up * 0.5));
	const wx = Math.min(
		NOSE.wings.most,
		Math.max(NOSE.wings.least, nose.wide * NOSE.wings.at),
	);
	return { tipY, out, tipR, under, wx, wy: tipY + 2 + under * 0.15 };
};
// His nose's own shape: down its bridge (a hump in it, or a scoop) to the
// round of its tip, and in under it.
export const noseAt = (dx: number, Y: number, nose: HeadNose): number => {
	const { tipY, out, tipR, under } = noseFrame(nose);
	if (Y < NOSE.top - 14 || Y > tipY + under * 1.3) {
		return 0;
	}
	let ridge = 0;
	if (Y <= tipY) {
		const t = clamp01((Y - NOSE.top) / (tipY - NOSE.top));
		const h =
			out *
			(0.14 + 0.86 * t ** 1.25 + nose.hump * 0.3 * Math.sin(Math.PI * t)) *
			smooth((Y - NOSE.top + 14) / 14);
		const u2 = (dx / (nose.bridge * (1 + 0.3 * t))) ** 2;
		ridge = h * Math.exp(-(NOSE.round * u2 + u2 * u2) / (1 + u2));
	}
	// (The round of its tip: as wide as its tip, down under it to his lip.)
	const v = (Y - tipY) / (Y < tipY ? tipR * 1.6 : under);
	const q = (dx / tipR) ** 2 + v * v;
	const bulb = q < 1 ? out * Math.sqrt(1 - q) : 0;
	return Math.max(ridge, bulb);
};
// The fine of it, over its own shape: his nose's wings standing out of his
// cheeks either side of its tip, a crease round each (units out of his face
// - over what noseAt has there); and his nostrils, how dark (0 - 1).
export const noseDetailAt = (
	dx: number,
	Y: number,
	nose: HeadNose,
): { z: number; dark: number } => {
	const { tipY, out, under, wx, wy } = noseFrame(nose);
	if (Y < tipY - 30 || Y > tipY + under * 1.6) {
		return { z: 0, dark: 0 };
	}
	const W = NOSE.wings;
	const rx = W.rx * Math.sqrt(nose.flare * nose.big);
	const ry = W.ry * Math.sqrt(nose.big);
	const u = (Math.abs(dx) - wx) / rx;
	const v = (Y - wy) / ry;
	const r2 = u * u + v * v;
	const wing =
		r2 < 1 ? Math.min(16, out * W.out * nose.flare) * (1 - r2) ** 1.5 : 0;
	const r = Math.sqrt(r2);
	// (The crease round its wing, not where it meets the tip.)
	const crease = u > -0.4 ? -NOSE.crease * gauss((r - 1.05) / 0.16) : 0;
	const N = NOSE.nostrils;
	const nx = (Math.abs(dx) - wx * 0.55) / (N.rx * Math.sqrt(nose.big));
	const ny = (Y - (tipY + under * 0.62)) / (N.ry * Math.sqrt(nose.big));
	const dark = N.dark * smooth(1.25 - Math.sqrt(nx * nx + ny * ny));
	return {
		z: Math.max(0, wing - noseAt(dx, Y, nose)) + crease,
		dark,
	};
};
export const reliefAt = (
	X: number,
	Y: number,
	nose: HeadNose,
	low: HeadLow = HEAD_LOW,
	// (What of it his face's parts of their own take the place of - see
	// faceParts.ts PartKit.replaces: none of it here.)
	skip?: ReadonlySet<string>,
): number => {
	const dx = X - HEAD_MID.x;
	const ax = Math.abs(dx);
	const R = RELIEF;
	const on = (piece: string) => !skip?.has(piece);
	let z = 0;
	if (on("brow")) {
		z +=
			R.brow.out *
			gauss((Y - R.brow.y) / R.brow.tall) *
			gauss(ax / R.brow.wide);
	}
	if (on("nasion")) {
		z -=
			R.nasion.in *
			gauss(dx / R.nasion.wide) *
			gauss((Y - R.nasion.y) / R.nasion.tall);
	}
	if (on("root")) {
		const t = clamp01((Y - R.root.y0) / (R.root.y1 - R.root.y0));
		const up =
			Y <= R.root.y1
				? t * t * (3 - 2 * t)
				: gauss((Y - R.root.y1) / R.root.below);
		z += R.root.out * up * gauss(dx / R.root.wide);
	}
	if (on("eyes")) {
		z -=
			R.eyes.back *
			gauss((ax - R.eyes.x) / R.eyes.wide) *
			gauss((Y - R.eyes.y) / R.eyes.tall);
	}
	if (on("cheeks")) {
		z +=
			R.cheeks.out *
			gauss((ax - R.cheeks.x) / R.cheeks.wide) *
			gauss((Y - R.cheeks.y) / R.cheeks.tall);
	}
	if (on("soft")) {
		for (const p of R.soft) {
			z += p.out * gauss((ax - p.x) / p.wide) * gauss((Y - p.y) / p.tall);
		}
	}
	const lip = (l: { at: number; wide: number; tall: number; out: number }) =>
		l.out * gauss(dx / l.wide) * gauss((Y - (low.mouth + l.at)) / l.tall);
	if (on("lips")) {
		z += lip(R.upperLip) + lip(R.lowerLip);
	}
	const F = R.fold;
	if (on("fold")) {
		z -=
			F.in *
			gauss(dx / F.wide) *
			gauss((Y - (low.mouth + F.at * (low.chin - low.mouth))) / F.tall);
	}
	if (on("chin")) {
		z +=
			R.chin.out *
			gauss(dx / R.chin.wide) *
			gauss((Y - (low.chin - R.chin.up)) / R.chin.tall);
	}
	return on("nose") ? z + noseAt(dx, Y, nose) : z;
};

const clamp01 = (t: number) => (t < 0 ? 0 : t > 1 ? 1 : t);
// (Along a table of points, smoothly through them - by the first number
// of each, the rest each its own curve; flat past its ends.)
const along = (
	table: readonly (readonly number[])[],
	at: number,
	k: number,
): number => {
	const last = table.length - 1;
	if (at <= table[0]![0]!) {
		return table[0]![k]!;
	}
	if (at >= table[last]![0]!) {
		return table[last]![k]!;
	}
	let i = 0;
	while (table[i + 1]![0]! < at) {
		i++;
	}
	const slope = (j: number) => {
		const a = table[Math.max(0, j - 1)]!;
		const b = table[Math.min(last, j + 1)]!;
		return (b[k]! - a[k]!) / (b[0]! - a[0]!);
	};
	const a = table[i]!;
	const b = table[i + 1]!;
	const span = b[0]! - a[0]!;
	const t = (at - a[0]!) / span;
	const t2 = t * t;
	const t3 = t2 * t;
	return (
		(2 * t3 - 3 * t2 + 1) * a[k]! +
		(t3 - 2 * t2 + t) * span * slope(i) +
		(-2 * t3 + 3 * t2) * b[k]! +
		(t3 - t2) * span * slope(i + 1)
	);
};
// WHERE HIS MOUTH AND CHIN ARE DRAWN (faces.js units down the drawing):
// the middle of his mouth, the foot of his chin - as a man's are on the
// measured head (see HEAD_FRONT) unless drawn higher or lower.
export type HeadLow = { mouth: number; chin: number };
export const HEAD_LOW: HeadLow = { mouth: 436, chin: 500 };
// (Down his head, mm from his crown: as measured down to his nose's foot,
// then from it to his mouth and from his mouth to his chin's foot as far
// as they are drawn - the measured head's lips on his, its chin on his.)
const LOW_MM = { nose: 174, mouth: 195, chin: 232 };
const mmDown = (Y: number, low: HeadLow): number => {
	const top = HEAD_MID.y - 200;
	const nose = top + LOW_MM.nose * MM;
	if (Y <= nose) {
		return (Y - top) / MM;
	}
	const chin = Math.min(545, Math.max(nose + 50, low.chin));
	const mouth = Math.min(chin - 20, Math.max(nose + 15, low.mouth));
	if (Y <= mouth) {
		return (
			LOW_MM.nose + ((Y - nose) / (mouth - nose)) * (LOW_MM.mouth - LOW_MM.nose)
		);
	}
	if (Y <= chin) {
		return (
			LOW_MM.mouth +
			((Y - mouth) / (chin - mouth)) * (LOW_MM.chin - LOW_MM.mouth)
		);
	}
	return LOW_MM.chin + (Y - chin) / MM;
};
// HIS HEAD'S SHAPE SO FAR DOWN THE DRAWING (see HEAD_FRONT): how far
// forward the front of him is down his middle, the back of him, where he is
// widest across (faces.js units, out of the drawing - his ear canal at 0),
// and how round he is across, in front of that and behind it.
// HIS HEAD BUILT ROUND HIS DRAWING (see HeadTone.drawn): as deep front to
// back as a man's (his brow 100 mm forward of his ear canal, the back of
// his skull 100 mm behind it - ANSUR II; faces.js units as headShapeAt's,
// 400 crown to chin): each an ellipse down him so long round so far down,
// meeting at his crown (his forehead back over it, the back of his skull
// fullest at his brow's height, in under it to his nape - see JAW); his
// face broad across, his forehead not to a point; and the hair behind
// him no deeper than so much.
export const CARTOON = {
	front: 172,
	back: 172,
	frontY: 290,
	frontR: 190,
	backY: 275,
	backR: 175,
	roundFront: 2.4,
	roundMid: 2.0,
	browY: 300,
	cheekY: 400,
	roundBack: 2.4,
	backMost: 185,
	// (His face's own shape under the drawing - nose, brow, lips, chin: so
	// much of a man's - see reliefAt.)
	relief: 1.6,
	// (The sides of his head: his hair down to so far, his skin under it -
	// not the drawing's front edge carried back round him. 0: as drawn.)
	sideHair: 300,
};
// HIS JAW, a man's, on his head built round his drawing (faces.js units:
// down the drawing; forward of his ear canal - as for a face 125 forward
// of it at his eyes, made as deep as CARTOON's is): the corner of his
// jaw (gonion) just in front of his ear at his mouth's height, then its
// lower edge straight forward and down to his chin (25 degrees off level,
// as a man's is) - where the front and the back of each row of his head
// meet, his outline drawn there; his face all but straight down from his
// nose to his chin (not an egg's, back away under his mouth), his chin out
// and round under to its foot; under it, all but level, back in to his
// throat, his neck behind his jaw (the body's - see sculpt.ts), the back
// of his skull in over his nape. From his mouth down, as far down as his
// mouth and chin are drawn (see headLowOf).
export const JAW = {
	// The corner: so far forward, so far below his mouth (of mouth to chin).
	cornerZ: 6,
	cornerAt: 0.05,
	// Along it to his chin: its foot so far forward, how straight (1: a line).
	chinZ: 62,
	bow: 0.9,
	// Above the corner, up behind his cheek: so far forward, from so high.
	cheekZ: 2,
	cheekY: 330,
	// His face from his nose's foot down: so far forward at his lips, at
	// the front of his chin (pogonion, of mouth to chin 0.6), round under
	// to his chin's foot.
	lips: 120,
	chin: 117,
	chinAt: 0.6,
	foot: 72,
	// Under it: his throat so far back from his chin's foot, so far up
	// (of mouth to chin) - the under side of his jaw between.
	throatZ: 0,
	throatUp: 0.42,
	// Behind: the back of his skull in under it from so far down to his nape
	// so far back, to so far down (above the corner of his jaw).
	napeY0: 360,
	napeY1: 440,
	nape: -20,
	// (His face across: rounder than his forehead's at his jaw - a horseshoe,
	// his teeth's arch.)
	roundJaw: 1.6,
	// (Its corner round, as a man's is, so far up and down it: each row of
	// his head is shaped across from his outline there, so a corner in it
	// was a crease straight across his cheek from it to his mouth - Alex,
	// 2026-12-16.)
	round: 14,
};
// (So many steps either side of a row, rounding his outline's corner.)
const JAW_STEPS = 7;
const easeT = (v: number, a: number, b: number) => smooth((v - a) / (b - a));
const cartoonShapeAt = (Y: number, low: HeadLow = HEAD_LOW) => {
	const C = CARTOON;
	const J0 = JAW;
	// (Its depths as deep as his face is.)
	const zs = C.front / 125;
	const J = {
		...J0,
		cornerZ: J0.cornerZ * zs,
		chinZ: J0.chinZ * zs,
		cheekZ: J0.cheekZ * zs,
		lips: J0.lips * zs,
		chin: J0.chin * zs,
		foot: J0.foot * zs,
		throatZ: J0.throatZ * zs,
		nape: J0.nape * zs,
	};
	const f = Math.sqrt(Math.max(0, 1 - ((Y - C.frontY) / C.frontR) ** 2));
	const b = Math.sqrt(Math.max(0, 1 - ((Y - C.backY) / C.backR) ** 2));
	const chin = Math.min(545, Math.max(380, low.chin));
	const mouth = Math.min(chin - 24, Math.max(360, low.mouth));
	const span = chin - mouth;
	const corner = mouth + J.cornerAt * span;
	// (His outline: behind his cheek, then his jaw's lower edge.)
	const outline = (y: number) => {
		let at = 0;
		if (y > J.cheekY) {
			at = J.cheekZ * easeT(y, J.cheekY, corner);
		}
		if (y > corner) {
			const t = Math.min(1, (y - corner) / (chin - corner));
			// (Straight, a little round toward his chin.)
			const s = J.bow * t + (1 - J.bow) * t * t;
			at =
				J.cheekZ +
				(J.cornerZ - J.cheekZ) * Math.min(1, t * 6) +
				(J.chinZ - J.cornerZ) * s;
		}
		return at;
	};
	// (Its corners round: as it is up and down him so far either side,
	// more of it nearer.)
	let side = 0;
	let sum = 0;
	for (let k = -JAW_STEPS; k <= JAW_STEPS; k++) {
		const wt = JAW_STEPS + 1 - Math.abs(k);
		side += wt * outline(Y + (k / JAW_STEPS) * J.round);
		sum += wt;
	}
	side /= sum;
	// (His face: the drawing's oval over his eyes, straight down below.)
	const oval = C.front * f;
	const chinFront = chin - (1 - J.chinAt) * span;
	let face: number;
	if (Y <= C.frontY) {
		face = oval;
	} else if (Y <= mouth) {
		// (Under his brow, his cheekbones, his upper jaw: all but as far
		// forward as his brow, down to his lips - not back in under it.)
		face = C.front + (J.lips - C.front) * easeT(Y, C.frontY, mouth);
	} else if (Y <= chinFront) {
		face = J.lips + (J.chin - J.lips) * easeT(Y, mouth, chinFront);
	} else {
		// (Round under, a quarter of an ellipse.)
		const u = Math.min(1, (Y - chinFront) / (chin - chinFront));
		face = J.foot + (J.chin - J.foot) * Math.sqrt(Math.max(0, 1 - u * u));
	}
	// (Behind: his skull, in over his nape, his neck behind his jaw, then
	// under his jaw from his throat to his chin's foot.)
	const skull = -C.back * b;
	let back = skull;
	if (Y > J.napeY0) {
		back =
			skull + (Math.max(skull, J.nape) - skull) * easeT(Y, J.napeY0, J.napeY1);
		back = Math.max(back, skull);
	}
	const throatY = chin - J.throatUp * span;
	if (Y > corner) {
		const neckBack = Math.max(back, J.nape);
		const t = easeT(Y, corner, throatY);
		back = neckBack + (J.throatZ - neckBack) * t;
	}
	if (Y > throatY) {
		const t = Math.min(1, (Y - throatY) / (chin - throatY));
		back = J.throatZ + (side - 2 - J.throatZ) * t;
	}
	const jaw = easeT(Y, mouth - 30, chin - 10);
	return {
		front: Math.max(face, side + 2),
		back: Math.min(back, side - 2),
		side,
		// (Broad across his forehead, round from his cheekbones down - his
		// nose standing out of it - a horseshoe at his jaw.)
		roundFront:
			C.roundFront +
			(C.roundMid - C.roundFront) * easeT(Y, C.browY, C.cheekY) +
			(J.roundJaw - C.roundMid) * jaw,
		roundBack: C.roundBack,
	};
};
export const headShapeAt = (
	Y: number,
	low: HeadLow = HEAD_LOW,
	cartoon = false,
) => {
	if (cartoon) {
		return cartoonShapeAt(Y, low);
	}
	const mm = mmDown(Y, low);
	return {
		front: along(HEAD_FRONT, mm, 1) * MM,
		back: along(HEAD_BACK, mm, 1) * MM,
		side: along(HEAD_SIDE, mm, 1) * MM,
		roundFront: along(HEAD_ROUND, mm, 1),
		roundBack: along(HEAD_ROUND, mm, 2),
	};
};
// (How far up and down his head's width across is eased, faces.js units.)
const ROW_EASE = 8;
// (So far round a superellipse's quarter, so far across it: 1 at its
// middle, none at its end - round over its middle, so much of the way
// either side of it, not to a point there, where his face is narrower
// across than round.)
const ROUND_MID = 0.06;
const roundAcross = (u: number, p: number) => {
	const v = Math.min(1, u);
	const s =
		v < ROUND_MID ? (v * v + ROUND_MID * ROUND_MID) / (2 * ROUND_MID) : v;
	return Math.max(0, 1 - s ** p) ** (1 / p);
};
const prof = (t: number) => {
	const u = 1 - clamp01(t);
	return Math.sqrt(Math.max(0, 1 - u * u));
};
const ramp = (v: number, v0: number, v1: number, a0: number, a1: number) =>
	a0 + (a1 - a0) * clamp01((v - v0) / (v1 - v0));

// How far each pixel that is `in` is from the nearest that is not (pixels;
// 0 where it is not): Felzenszwalb and Huttenlocher's, a pass down the
// columns and one along the rows.
const INF = 1e20;
export const distances = (
	inside: ArrayLike<number>,
	w: number,
	h: number,
): Float32Array => {
	const n = Math.max(w, h);
	const f = new Float64Array(n);
	const d = new Float64Array(n);
	const v = new Int32Array(n);
	const z = new Float64Array(n + 1);
	const out = new Float32Array(w * h);
	const line = (len: number) => {
		let k = 0;
		v[0] = 0;
		z[0] = -INF;
		z[1] = INF;
		for (let q = 1; q < len; q++) {
			let s: number;
			for (;;) {
				const p = v[k]!;
				s = (f[q]! + q * q - (f[p]! + p * p)) / (2 * q - 2 * p);
				if (s > z[k]!) {
					break;
				}
				k--;
			}
			k++;
			v[k] = q;
			z[k] = s;
			z[k + 1] = INF;
		}
		k = 0;
		for (let q = 0; q < len; q++) {
			while (z[k + 1]! < q) {
				k++;
			}
			const p = v[k]!;
			d[q] = (q - p) * (q - p) + f[p]!;
		}
	};
	const sq = new Float64Array(w * h);
	for (let x = 0; x < w; x++) {
		for (let y = 0; y < h; y++) {
			f[y] = inside[y * w + x] ? INF : 0;
		}
		line(h);
		for (let y = 0; y < h; y++) {
			sq[y * w + x] = d[y]!;
		}
	}
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			f[x] = sq[y * w + x]!;
		}
		line(w);
		for (let x = 0; x < w; x++) {
			// (Nothing but him in the picture: as deep in as it is big.)
			out[y * w + x] = Math.sqrt(Math.min(d[x]!, n * n));
		}
	}
	return out;
};

// A picture's numbers softened: each the mean of those round it, the
// nearer the more (`sigma` pixels).
export const softened = (
	src: Float32Array,
	w: number,
	h: number,
	sigma: number,
): Float32Array => {
	const r = Math.max(1, Math.ceil(sigma * 3));
	const kern = new Float32Array(r * 2 + 1);
	let sum = 0;
	for (let i = -r; i <= r; i++) {
		const k = Math.exp((-i * i) / (2 * sigma * sigma));
		kern[i + r] = k;
		sum += k;
	}
	for (let i = 0; i < kern.length; i++) {
		kern[i]! /= sum;
	}
	const mid = new Float32Array(w * h);
	const out = new Float32Array(w * h);
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			let a = 0;
			for (let i = -r; i <= r; i++) {
				const xx = x + i < 0 ? 0 : x + i >= w ? w - 1 : x + i;
				a += src[y * w + xx]! * kern[i + r]!;
			}
			mid[y * w + x] = a;
		}
	}
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			let a = 0;
			for (let i = -r; i <= r; i++) {
				const yy = y + i < 0 ? 0 : y + i >= h ? h - 1 : y + i;
				a += mid[yy * w + x]! * kern[i + r]!;
			}
			out[y * w + x] = a;
		}
	}
	return out;
};

// Numbers of him carried out past his edge (`steps` pixels): each pixel
// round him the mean of those of his next to it.
const carried = (
	src: Float32Array,
	known: Uint8Array,
	w: number,
	h: number,
	steps: number,
): Float32Array => {
	const out = new Float32Array(src);
	const got = new Uint8Array(known);
	for (let step = 0; step < steps; step++) {
		const now: number[] = [];
		for (let y = 0; y < h; y++) {
			for (let x = 0; x < w; x++) {
				const i = y * w + x;
				if (got[i]) {
					continue;
				}
				let sum = 0;
				let k = 0;
				for (let r = 0; r < 8; r += 2) {
					const xx = x + ROUND[r]!;
					const yy = y + ROUND[r + 1]!;
					if (xx >= 0 && yy >= 0 && xx < w && yy < h && got[yy * w + xx]) {
						sum += out[yy * w + xx]!;
						k++;
					}
				}
				if (k > 0) {
					now.push(i, sum / k);
				}
			}
		}
		for (let j = 0; j < now.length; j += 2) {
			out[now[j]!] = now[j + 1]!;
			got[now[j]!] = 1;
		}
	}
	return out;
};

// THE SHAPE OF HIM, a number a pixel - of the layers at half their size
// (his shape is smooth: worked out as fine as his drawing is, it is the
// same shape, four times the work): how far forward the front of him is
// there and how far back the back of him; how far in from his edge (under
// 0, outside him) and which way is in. And the picture his points are
// colored from.
type Field = {
	w: number;
	h: number;
	x0: number;
	y0: number;
	scale: number;
	all: Uint8Array;
	zf: Float32Array;
	zb: Float32Array;
	// Where the front of him and the back of him meet: the middle of him,
	// his ears back of it.
	zm: Float32Array;
	sdf: Float32Array;
	gx: Float32Array;
	gy: Float32Array;
	// How much of each pixel is his head, softened: his outline finer than
	// the pixels are (half where it is - see mesh `onto`).
	soft: Float32Array;
	ears: Ear[];
	// The picture: the front of him its left (the layers' own pixels), the
	// back of him beside it, from `backAt` across, at half the size; his
	// ears' color at its right (see EAR_SWATCH).
	pic: HeadDeep["pic"];
	bump: HeadDeep["bump"];
	eyes: HeadEye[];
	picScale: number;
	backAt: number;
	beardTop?: HeadDeep["beardTop"];
	stubble?: Stubble;
	// His face's parts, objects of their own (see PART3D): each where
	// faces.js puts it.
	parts?: PlacedPart[];
	// His eyes, real ones (see faceReal.ts): each as faces.js draws it, a
	// man's, and his eyeball in his head - and his face's own shape before
	// it was set back behind them, what the rest of his parts stand on.
	real?: { e: RealEye; b: EyeSolid }[];
	zface?: Float32Array;
	// (A real head's - see manHead.ts: how far forward the back edge of his
	// jaw is, each row - see JAW: his beard as far back as that.)
	jawZ?: Float32Array;
	// His beard as drawn, to grow it from (see beard3d.ts) - none of it on
	// his picture, nor in his shape; and his brows.
	beard?: BeardSource;
	brows?: BrowSource;
	// His hair grown out of his skull, not his shape (see HeadTone `grow`):
	// how it is cut, and the outline of his head and hair as drawn - how far
	// in from it (faces.js units; under 0, outside it), the way his hair's
	// mass round his skull is shaped from in front (see hairMass.ts).
	grow?: HeadGrown;
	sil?: Float32Array;
	rig?: FaceRig;
	// His ears, a real man's (see realEars).
	earKit?: PartKit;
};
// An ear of his as drawn: which side of him (-1 the drawing's left), from
// so far down the drawing, a row of it each so much further down - how far
// out from the middle of his face his head's edge is there, and where the
// ear is drawn across, from the furthest in it is drawn anywhere (faces.js
// units).
type Ear = {
	id: string;
	s: -1 | 1;
	y0: number;
	step: number;
	inmost: number;
	rows: { x: number; a0: number; a1: number }[];
	shape: EarShape;
};
const SOLID = 128;
const ROUND = [1, 0, -1, 0, 0, 1, 0, -1] as const;
// (How many times the sides of his head are smoothed - see mesh.)
const SIDE_SMOOTH = 2;
// (So much of nothing kept round him, pixels: his edge an edge on every
// side - his long hair's too, cut off at the foot of the drawing.)
const PAD = 4;
// (His outline finer than those pixels - see Field `soft`: softened so many
// of them; a point no more of them off it brought onto it.)
const SOFT = 0.8;
const ONTO = 1.6;
const MASKS = ["head", "ear", "hair", "hairBg", "band"] as const;
const SOME = [
	"lines",
	"eyes",
	"pupils",
	"brows",
	"mouth",
	"facialHair",
	"hairLine",
	"hairBgLine",
] as const;
// (The same, laid out as a man is: each pixel of it from where that is on
// the drawing - between its pixels, but for which part of his mouth it is.)
const cutLaid = (
	L: HeadLayers,
	C: HeadLayers,
	laid: Laid,
	bx0: number,
	by0: number,
	len: number,
	tall: number,
) => {
	const { w, h, scale } = L;
	const cw = C.w;
	const from = new Int32Array(len);
	const part = new Float32Array(len);
	const pairs: [
		Uint8Array | Uint8ClampedArray,
		Uint8Array | Uint8ClampedArray,
		number,
	][] = [[L.pic, C.pic, 4]];
	if (L.beard && C.beard) {
		pairs.push([L.beard, C.beard, 4]);
	}
	for (const k of [...MASKS, ...SOME]) {
		const m = L[k];
		if (m) {
			pairs.push([
				m,
				(C[k] ??= new Uint8Array(cw * C.h)),
				k === "mouth" ? 0 : 1,
			]);
		}
	}
	for (let y = 0; y < tall; y++) {
		const Y = L.y0 + (by0 + y + 0.5) / scale;
		const fy = Math.min(h - 1, Math.max(0, (laid.y(Y) - L.y0) * scale - 0.5));
		// (The run of it either side of his middle that is where it was.)
		let same0 = len;
		let same1 = -1;
		for (let x = 0; x < len; x++) {
			const X = L.x0 + (bx0 + x + 0.5) / scale;
			const dx = X - HEAD_MID.x;
			const sx = laid.x(dx, Y);
			if (sx === dx) {
				same0 = Math.min(same0, x);
				same1 = x;
				from[x] = bx0 + x;
				part[x] = 0;
				continue;
			}
			const fx = Math.min(w - 1.001, Math.max(0, bx0 + x + (sx - dx) * scale));
			from[x] = Math.floor(fx);
			part[x] = fx - from[x]!;
		}
		let y0 = Math.floor(fy + 1e-3);
		let ty = fy - y0;
		if (ty < 2e-3) {
			ty = 0;
		}
		y0 = Math.min(h - 1, y0);
		const y1 = Math.min(h - 1, y0 + 1);
		const to = (y + PAD) * cw + PAD;
		for (const [a, b, step] of pairs) {
			if (step === 0) {
				const r = Math.round(fy) * w;
				for (let x = 0; x < len; x++) {
					b[to + x] = a[r + from[x]! + (part[x]! >= 0.5 ? 1 : 0)]!;
				}
				continue;
			}
			const r0 = y0 * w;
			const r1 = y1 * w;
			// (Rounded: a byte array only cuts off.)
			const half = b instanceof Uint8Array ? 0.5 : 0;
			for (let x = 0; x < len; x++) {
				if (ty === 0 && x === same0) {
					b.set(
						a.subarray(
							(r0 + bx0 + same0) * step,
							(r0 + bx0 + same1 + 1) * step,
						),
						(to + same0) * step,
					);
					x = same1;
					continue;
				}
				const i = from[x]!;
				const tx = part[x]!;
				for (let e = 0; e < step; e++) {
					const p = (r0 + i) * step + e;
					const q = (r1 + i) * step + e;
					b[(to + x) * step + e] =
						(a[p]! * (1 - tx) + a[p + step]! * tx) * (1 - ty) +
						(a[q]! * (1 - tx) + a[q + step]! * tx) * ty +
						half;
				}
			}
		}
	}
};
// The layers cut down to him (an even number of pixels each way).
const cut = (L: HeadLayers, laid?: Laid): HeadLayers | undefined => {
	const { w, h } = L;
	let bx0 = w;
	let by0 = h;
	let bx1 = -1;
	let by1 = -1;
	const row0 = new Int32Array(h).fill(w);
	const row1 = new Int32Array(h).fill(-1);
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			const i = y * w + x;
			if (
				L.pic[i * 4 + 3]! >= SOLID ||
				(L.facialHair?.[i] ?? 0) >= SOLID ||
				L.head[i]! >= SOLID ||
				L.ear[i]! >= SOLID ||
				L.hair[i]! >= SOLID ||
				L.hairBg[i]! >= SOLID
			) {
				row0[y] = Math.min(row0[y]!, x);
				row1[y] = x;
				bx0 = Math.min(bx0, x);
				bx1 = Math.max(bx1, x);
				by0 = Math.min(by0, y);
				by1 = Math.max(by1, y);
			}
		}
	}
	if (bx1 < bx0) {
		return;
	}
	if (laid) {
		// (As wide as he is laid out, a row at a time.)
		bx0 = w - 1;
		bx1 = 0;
		for (let y = by0; y <= by1; y++) {
			const Y = L.y0 + (y + 0.5) / L.scale;
			const from = Math.round((laid.y(Y) - L.y0) * L.scale - 0.5);
			const out = laid.out(Y) * L.scale;
			if (row1[from]! >= 0) {
				bx0 = Math.min(bx0, Math.floor(row0[from]! - out) - 1);
				bx1 = Math.max(bx1, Math.ceil(row1[from]! + out) + 1);
			}
		}
		bx0 = Math.max(0, bx0);
		bx1 = Math.min(w - 1, bx1);
	}
	const len = bx1 - bx0 + 1;
	const cw = (len + PAD * 2 + 1) & ~1;
	const ch = (by1 - by0 + 1 + PAD * 2 + 1) & ~1;
	const C: HeadLayers = {
		w: cw,
		h: ch,
		x0: L.x0 + (bx0 - PAD) / L.scale,
		y0: L.y0 + (by0 - PAD) / L.scale,
		scale: L.scale,
		pic: new Uint8ClampedArray(cw * ch * 4),
		head: new Uint8Array(cw * ch),
		ear: new Uint8Array(cw * ch),
		hair: new Uint8Array(cw * ch),
		hairBg: new Uint8Array(cw * ch),
		band: new Uint8Array(cw * ch),
		...(L.browColor && { browColor: L.browColor }),
		...(L.beard && { beard: new Uint8ClampedArray(cw * ch * 4) }),
		...(laid && { laid }),
	};
	if (laid) {
		cutLaid(L, C, laid, bx0, by0, len, by1 - by0 + 1);
		return C;
	}
	for (let y = by0; y <= by1; y++) {
		const from = y * w + bx0;
		const to = (y - by0 + PAD) * cw + PAD;
		C.pic.set(L.pic.subarray(from * 4, (from + len) * 4), to * 4);
		C.beard?.set(L.beard!.subarray(from * 4, (from + len) * 4), to * 4);
		for (const k of MASKS) {
			C[k].set(L[k].subarray(from, from + len), to);
		}
		for (const k of SOME) {
			const m = L[k];
			if (m) {
				C[k] ??= new Uint8Array(cw * ch);
				C[k].set(m.subarray(from, from + len), to);
			}
		}
	}
	return C;
};
// The sides of his head on the picture (`w` by `h`, at `x0` across and
// `h` down of a picture `pw` across), carried out from what is known of
// them to the rest: each pixel the mean of those beside it that are, what
// it is the least of theirs - a few rounds, then the last of them for the
// rest.
const plainOut = (
	data: Uint8ClampedArray,
	known: Uint8Array,
	w: number,
	h: number,
	pw: number,
	x0: number,
) => {
	const at = (x: number, y: number) => ((h + y) * pw + x0 + x) * 4;
	let todo: number[] = [];
	for (let k = 0; k < w * h; k++) {
		if (!known[k]) {
			todo.push(k);
		}
	}
	for (let pass = 0; pass < 12 && todo.length > 0; pass++) {
		const got: number[] = [];
		const left: number[] = [];
		for (const k of todo) {
			const x = k % w;
			const y = (k - x) / w;
			let r = 0;
			let g = 0;
			let b = 0;
			let a = PIC_SKIN;
			let n = 0;
			for (let e = 0; e < 4; e++) {
				const xx = x + ROUND[e * 2]!;
				const yy = y + ROUND[e * 2 + 1]!;
				if (xx >= 0 && yy >= 0 && xx < w && yy < h && known[yy * w + xx]) {
					const o = at(xx, yy);
					r += data[o]!;
					g += data[o + 1]!;
					b += data[o + 2]!;
					a = Math.min(a, data[o + 3]!);
					n++;
				}
			}
			if (n > 0) {
				got.push(k, r / n, g / n, b / n, a);
			} else {
				left.push(k);
			}
		}
		for (let i = 0; i < got.length; i += 5) {
			const k = got[i]!;
			const o = at(k % w, Math.floor(k / w));
			data[o] = got[i + 1]!;
			data[o + 1] = got[i + 2]!;
			data[o + 2] = got[i + 3]!;
			data[o + 3] = got[i + 4]!;
			known[k] = 1;
		}
		todo = left;
	}
	// (Far from him: as the nearest row of him above it, or skin.)
	for (const k of todo) {
		const o = at(k % w, Math.floor(k / w));
		data[o + 3] = PIC_SKIN;
	}
};
// The sides of his head on the picture (as plainOut) softened up and down
// them, over so far each way (faces.js units): each row of them is drawn
// out back along his head (see mesh), so a hairline or a beard's edge that
// steps from row to row as drawn would be stripes down it - but not a band
// round his head, its stripes as they are.
const SIDE_SOFT = 10;
const sideSoftened = (
	data: Uint8ClampedArray,
	w: number,
	h: number,
	pw: number,
	x0: number,
	px: number,
) => {
	const R = Math.max(1, Math.round(SIDE_SOFT / px));
	const col = new Float32Array(h * 3);
	const own = new Uint8Array(h);
	for (let x = 0; x < w; x++) {
		for (let y = 0; y < h; y++) {
			const o = ((h + y) * pw + x0 + x) * 4;
			col.set([data[o]!, data[o + 1]!, data[o + 2]!], y * 3);
			own[y] = data[o + 3] === PIC_CLOTH ? 0 : 1;
		}
		for (let y = 0; y < h; y++) {
			if (!own[y]) {
				continue;
			}
			let r = 0;
			let g = 0;
			let b = 0;
			let n = 0;
			for (let d = -R; d <= R; d++) {
				const yy = Math.min(h - 1, Math.max(0, y + d));
				if (own[yy]) {
					r += col[yy * 3]!;
					g += col[yy * 3 + 1]!;
					b += col[yy * 3 + 2]!;
					n++;
				}
			}
			const o = ((h + y) * pw + x0 + x) * 4;
			data[o] = r / n;
			data[o + 1] = g / n;
			data[o + 2] = b / n;
		}
	}
};
// A curve (y = a + b x + c x x) as near as can be through these points.
const curveThrough = (xs: readonly number[], ys: readonly number[]) => {
	const m = xs.reduce((t, v) => t + v, 0) / xs.length;
	const S = [0, 0, 0, 0, 0];
	const T = [0, 0, 0];
	xs.forEach((v, i) => {
		const u = v - m;
		let p = 1;
		for (let k = 0; k < 5; k++) {
			S[k]! += p;
			if (k < 3) {
				T[k]! += p * ys[i]!;
			}
			p *= u;
		}
	});
	const det3 = (a: number[]) =>
		a[0]! * (a[4]! * a[8]! - a[5]! * a[7]!) -
		a[1]! * (a[3]! * a[8]! - a[5]! * a[6]!) +
		a[2]! * (a[3]! * a[7]! - a[4]! * a[6]!);
	const M = [S[0]!, S[1]!, S[2]!, S[1]!, S[2]!, S[3]!, S[2]!, S[3]!, S[4]!];
	const d = det3(M);
	if (Math.abs(d) < 1e-9) {
		const mean = ys.reduce((t, v) => t + v, 0) / ys.length;
		return () => mean;
	}
	const c = [0, 1, 2].map((k) => {
		const N = M.slice();
		for (let r = 0; r < 3; r++) {
			N[r * 3 + k] = T[r]!;
		}
		return det3(N) / d;
	});
	const lo = Math.min(...ys);
	const hi = Math.max(...ys);
	const give = (hi - lo) / 2 + 2;
	return (x: number) => {
		const u = x - m;
		return Math.min(
			hi + give,
			Math.max(lo - give, c[0]! + c[1]! * u + c[2]! * u * u),
		);
	};
};
// A number from 0 to 1 for each pair of whole numbers, as if at random.
const hash2 = (a: number, b: number) => {
	let h = Math.imul(a, 374761393) + Math.imul(b, 668265263);
	h = Math.imul(h ^ (h >>> 13), 1274126177);
	return ((h ^ (h >>> 16)) >>> 0) / 4294967296;
};
// HIS BROWS ON HIS FACE (see BROW): over the picture's front (`data`, `pw`
// across) where they are drawn, hair - soft at its edges, thinner at the
// inner end of each and at its tail, in hairs lying as a brow's do; and in
// the fine of his face (`z`) standing out of it. Not under his hair.
export const paintBrows = (
	L: HeadLayers,
	data: Uint8ClampedArray,
	pw: number,
	z: Float32Array,
) => {
	const drawn = L.brows;
	const c = L.browColor;
	if (!drawn || !c) {
		return;
	}
	const { w, h } = L;
	const S = L.scale;
	const m = new Float32Array(w * h);
	for (let k = 0; k < w * h; k++) {
		m[k] = drawn[k]! / 255;
	}
	const soft = softened(m, w, h, BROW.soft * S);
	const px = 1 / S;
	for (const s of [-1, 1]) {
		// (Where each is, out from the middle of his face: its inner end, its
		// tail; and the middle of it, down.)
		let o0 = Infinity;
		let o1 = -Infinity;
		let ys = 0;
		let n = 0;
		for (let y = 0; y < h; y++) {
			for (let x = 0; x < w; x++) {
				const o = s * (L.x0 + (x + 0.5) * px - HEAD_MID.x);
				if (o > 0 && drawn[y * w + x]! >= SOLID) {
					o0 = Math.min(o0, o);
					o1 = Math.max(o1, o);
					ys += L.y0 + (y + 0.5) * px;
					n++;
				}
			}
		}
		if (n === 0 || o1 - o0 < 8) {
			continue;
		}
		const ym = ys / n;
		const [r0, r1, r2] = BROW.hairs.rise;
		for (let y = 0; y < h; y++) {
			const Y = L.y0 + (y + 0.5) * px;
			for (let x = 0; x < w; x++) {
				const k = y * w + x;
				const X = L.x0 + (x + 0.5) * px;
				const o = s * (X - HEAD_MID.x);
				const f = soft[k]! * (1 - L.hair[k]! / 255);
				if (o <= 0 || f < 0.01) {
					continue;
				}
				const t = Math.min(1, Math.max(0, (o - o0) / (o1 - o0)));
				const dense =
					(BROW.head + (1 - BROW.head) * smooth(t / 0.3)) *
					(1 - BROW.tail * smooth((t - 0.7) / 0.3));
				// (Its hairs: lying out from his nose and up at its inner end,
				// along it then, down a little at its tail.)
				const rise =
					((t < 0.4
						? r0! + ((r1! - r0!) * t) / 0.4
						: r1! + ((r2! - r1!) * (t - 0.4)) / 0.6) *
						Math.PI) /
					180;
				const along = (o - o0) * Math.cos(rise) - (Y - ym) * Math.sin(rise);
				const across = (o - o0) * Math.sin(rise) + (Y - ym) * Math.cos(rise);
				const row = Math.floor(across / BROW.hairs.apart);
				const g = hash2(
					row,
					Math.floor(along / BROW.hairs.long + hash2(row, 7) * 3),
				);
				const a = Math.min(
					1,
					f * dense * (BROW.solid + BROW.hairs.vary * (g - 0.5) * 2),
				);
				const q = (y * pw + x) * 4;
				data[q] = data[q]! + (c[0] - data[q]!) * a;
				data[q + 1] = data[q + 1]! + (c[1] - data[q + 1]!) * a;
				data[q + 2] = data[q + 2]! + (c[2] - data[q + 2]!) * a;
				z[k]! += f * (BROW.up * dense + BROW.hairUp * (g - 0.5) * 2);
			}
		}
	}
};
// His beard as drawn, out to the edge of his head along each row it comes
// so near it (faces.js units): a sideburn, a beard along his jaw, on round
// the side of his head to his ear - not stopping short of his edge, his
// skin past it all down the side of his head.
const BEARD_ROUND = 42;
export const beardRound = (L: HeadLayers): HeadDeep["beardTop"] => {
	const fh = L.facialHair;
	const c = L.beard;
	if (!fh || !c) {
		return;
	}
	const { w, h } = L;
	const near = BEARD_ROUND * L.scale;
	// (In its color: the mean of it.)
	const mean = [0, 0, 0, 0];
	for (let k = 0; k < w * h; k++) {
		if (fh[k]! >= 250) {
			mean[0]! += c[k * 4]!;
			mean[1]! += c[k * 4 + 1]!;
			mean[2]! += c[k * 4 + 2]!;
			mean[3]!++;
		}
	}
	if (mean[3] === 0) {
		return;
	}
	const own = [
		mean[0]! / mean[3]!,
		mean[1]! / mean[3]!,
		mean[2]! / mean[3]!,
		255,
	];
	const top: [number | undefined, number | undefined] = [undefined, undefined];
	for (let y = 0; y < h; y++) {
		const row = y * w;
		// (From the very edge of him: the pixel half his there too, or the
		// side of his head, all made of that pixel, is half bare - see the
		// sides in field.)
		let l = -1;
		let r = -1;
		for (let x = 0; x < w; x++) {
			if (L.head[row + x]! > 0) {
				if (l < 0) {
					l = x;
				}
				r = x;
			}
		}
		if (l < 0) {
			continue;
		}
		// (Out from the outermost of it each side, if that is so near.)
		for (let s = 0; s < 2; s++) {
			const [from, to, step] = s === 0 ? [l, r, 1] : [r, l, -1];
			let b = -1;
			for (let x = from; step > 0 ? x <= to : x >= to; x += step) {
				if (fh[row + x]! >= SOLID) {
					b = x;
					break;
				}
			}
			if (b < 0 || Math.abs(b - from) > near) {
				continue;
			}
			top[s] ??= L.y0 + (y + 0.5) / L.scale;
			for (let x = from; x !== b + step; x += step) {
				fh[row + x] = 255;
				c.set(own, (row + x) * 4);
			}
		}
	}
	return top;
};
// HIS BEARD ON HIS FACE (see BEARD): over the picture's front (`data`, `pw`
// across) where it is drawn, hair - soft at its edges, in hairs growing
// down, lit as hair; and in the fine of his face (`z`) standing out of it.
// Not under the hair of his head.
export const paintBeard = (
	L: HeadLayers,
	data: Uint8ClampedArray,
	pw: number,
	z: Float32Array,
) => {
	const fh = L.facialHair;
	const c = L.beard;
	if (!fh || !c) {
		return;
	}
	const { w, h } = L;
	const S = L.scale;
	const px = 1 / S;
	const m = Float32Array.from(fh, (v) => v / 255);
	const soft = softened(m, w, h, BEARD.soft * S);
	let r = 0;
	let g = 0;
	let b = 0;
	let n = 0;
	for (let k = 0; k < w * h; k++) {
		if (fh[k]! >= 250) {
			r += c[k * 4]!;
			g += c[k * 4 + 1]!;
			b += c[k * 4 + 2]!;
			n++;
		}
	}
	if (n === 0) {
		return;
	}
	const mean = [r / n, g / n, b / n];
	for (let y = 0; y < h; y++) {
		const Y = L.y0 + (y + 0.5) * px;
		for (let x = 0; x < w; x++) {
			const k = y * w + x;
			const f = soft[k]! * (1 - L.hair[k]! / 255);
			if (f < 0.01) {
				continue;
			}
			const X = L.x0 + (x + 0.5) * px;
			const row = Math.floor(X / BEARD.hairs.apart);
			const gr = hash2(
				row,
				Math.floor(Y / BEARD.hairs.long + hash2(row, 3) * 3),
			);
			const a = Math.min(
				1,
				f * (BEARD.solid + BEARD.hairs.vary * (gr - 0.5) * 2),
			);
			const own =
				fh[k]! >= SOLID ? [c[k * 4]!, c[k * 4 + 1]!, c[k * 4 + 2]!] : mean;
			const o = (y * pw + x) * 4;
			data[o] = data[o]! + (own[0]! - data[o]!) * a;
			data[o + 1] = data[o + 1]! + (own[1]! - data[o + 1]!) * a;
			data[o + 2] = data[o + 2]! + (own[2]! - data[o + 2]!) * a;
			if (a > 0.5 && data[o + 3] === PIC_SKIN) {
				data[o + 3] = PIC_HAIR;
			}
			z[k]! += f * (BEARD.up + BEARD.hairUp * (gr - 0.5) * 2);
		}
	}
};
// HIS MOUTH ON HIS FACE (see MOUTH): over the picture's front (`data`,
// `pw` across) his lips - as drawn, or round the line of his mouth - his
// teeth and the inside of his mouth where it is open, or the crease
// between his lips where it is not; and in the fine of his face (`z`) his
// lips standing out of it, his mouth in.
const paintMouth = (
	L: HeadLayers,
	data: Uint8ClampedArray,
	pw: number,
	z: Float32Array,
	skin: readonly [number, number, number],
	// (Shut, at rest - see faceReal.ts closedMouthOf: half as wide as it
	// is, its lips so tall, faces.js units.)
	shape?: ShutMouth,
) => {
	const drawn = L.mouth;
	if (!drawn) {
		return;
	}
	const S = L.scale;
	// (Only round where it is drawn - as far past it as his lips grow out
	// of it, are softened and their crease is: the rest of his face as it
	// is.)
	let ax0 = L.w;
	let ax1 = -1;
	let ay0 = L.h;
	let ay1 = -1;
	for (let y = 0; y < L.h; y++) {
		for (let x = 0; x < L.w; x++) {
			if (drawn[y * L.w + x] !== 0) {
				ax0 = Math.min(ax0, x);
				ax1 = Math.max(ax1, x);
				ay0 = Math.min(ay0, y);
				ay1 = Math.max(ay1, y);
			}
		}
	}
	if (ax1 < 0) {
		return;
	}
	const reach =
		Math.ceil(
			S *
				(Math.max(shape?.upper ?? MOUTH.upper, shape?.lower ?? MOUTH.lower) +
					3 * Math.max(MOUTH.soft, 1.6) +
					4 +
					2.5 * MOUTH.seam.wide),
		) + 8;
	const wx = Math.max(0, ax0 - reach);
	const wy = Math.max(0, ay0 - reach);
	const w = Math.min(L.w - 1, ax1 + reach) - wx + 1;
	const h = Math.min(L.h - 1, ay1 + reach) - wy + 1;
	const cropOf = <T extends Uint8Array | Float32Array>(all: T, into: T) => {
		for (let y = 0; y < h; y++) {
			into.set(
				all.subarray((wy + y) * L.w + wx, (wy + y) * L.w + wx + w),
				y * w,
			);
		}
		return into;
	};
	const parts = cropOf(drawn, new Uint8Array(w * h));
	const fh = L.facialHair && cropOf(L.facialHair, new Uint8Array(w * h));
	const zw = cropOf(z, new Float32Array(w * h));
	const n = w * h;
	const lips = new Float32Array(n);
	const teeth = new Float32Array(n);
	const inside = new Float32Array(n);
	const line = new Float32Array(n);
	let open = false;
	let drawnLips = false;
	for (let k = 0; k < n; k++) {
		const p = parts[k]!;
		lips[k] = Number(p === MOUTH_PART.lips);
		teeth[k] = Number(p === MOUTH_PART.teeth);
		inside[k] = Number(p === MOUTH_PART.inside);
		line[k] = Number(p === MOUTH_PART.line);
		open ||= p === MOUTH_PART.teeth || p === MOUTH_PART.inside;
		drawnLips ||= p === MOUTH_PART.lips;
	}
	// (Its line drawn round where it is open: the edge of the opening out
	// to the middle of that line, as big as the shape drawn; his lips past
	// it - the line itself, out from the opening pixel by pixel as far as
	// a line drawn round it goes, not across to any other line.)
	const edge = new Float32Array(n);
	if (open) {
		let was = Uint8Array.from(teeth, (t, k) => Number(t + inside[k]! > 0));
		const steps = Math.ceil(MOUTH.edge.wide * S);
		for (let step = 0; step < steps; step++) {
			const into = step < steps / 2 ? edge : lips;
			const now = was.slice();
			for (let y = 0; y < h; y++) {
				for (let x = 0; x < w; x++) {
					const k = y * w + x;
					if (
						line[k] === 0 ||
						was[k] === 1 ||
						!(
							(x > 0 && was[k - 1] === 1) ||
							(x < w - 1 && was[k + 1] === 1) ||
							(y > 0 && was[k - w] === 1) ||
							(y < h - 1 && was[k + w] === 1)
						)
					) {
						continue;
					}
					now[k] = 1;
					into[k] = 1;
				}
			}
			was = now;
		}
	}
	// (Where his lips are drawn, how far down each column of them goes.)
	if (
		apartDone(() => {
			const lTop = new Float32Array(w).fill(Infinity);
			const lBot = new Float32Array(w).fill(-Infinity);
			for (let y = 0; y < h; y++) {
				for (let x = 0; x < w; x++) {
					if (lips[y * w + x]! > 0) {
						lTop[x] = Math.min(lTop[x]!, y);
						lBot[x] = Math.max(lBot[x]!, y + 1);
					}
				}
			}
			// (The line of his mouth: where it is open; or the line drawn - only
			// the one between his lips where they are drawn, not round them.)
			const seam = new Float32Array(n);
			for (let y = 0; y < h; y++) {
				for (let x = 0; x < w; x++) {
					const k = y * w + x;
					if (open) {
						seam[k] = Math.min(1, teeth[k]! + inside[k]! + edge[k]!);
					} else if (line[k]! > 0) {
						const tall = lBot[x]! - lTop[x]!;
						seam[k] = Number(
							!drawnLips ||
								!(tall > 0) ||
								(y + 0.5 > lTop[x]! + 0.3 * tall &&
									y + 0.5 < lBot[x]! - 0.3 * tall),
						);
					}
				}
			}
			// (Shut, the line of it as thin as a line between lips is: the middle
			// of it down each column - between its pixels, and as the columns
			// either side of it have it.)
			const crease = new Float32Array(n);
			if (!open) {
				const thin = MOUTH.seam.wide * S;
				const runs: number[][] = [];
				for (let x = 0; x < w; x++) {
					const here: number[] = [];
					for (let y = 0; y < h; y++) {
						if (seam[y * w + x] === 0) {
							continue;
						}
						let e = y;
						while (e + 1 < h && seam[(e + 1) * w + x]! > 0) {
							e++;
						}
						const at = (y + e + 1) / 2;
						for (let yy = y; yy <= e; yy++) {
							seam[yy * w + x] = Number(yy === Math.floor(at));
						}
						here.push(at);
						y = e;
					}
					runs.push(here);
				}
				for (let x = 0; x < w; x++) {
					for (const at of runs[x]!) {
						let sum = at;
						let k = 1;
						for (let j = Math.max(0, x - 2); j <= Math.min(w - 1, x + 2); j++) {
							if (j === x) {
								continue;
							}
							let best = Infinity;
							for (const b of runs[j]!) {
								if (Math.abs(b - at) < Math.abs(best - at)) {
									best = b;
								}
							}
							if (Math.abs(best - at) <= 2) {
								sum += best;
								k++;
							}
						}
						const c = sum / k;
						const r = Math.ceil(thin * 2.5);
						for (
							let yy = Math.max(0, Math.floor(c) - r);
							yy <= Math.min(h - 1, Math.floor(c) + r);
							yy++
						) {
							const i = yy * w + x;
							crease[i] = Math.max(crease[i]!, gauss((yy + 0.5 - c) / thin));
						}
					}
				}
			}
			const sTop = new Float32Array(w).fill(Infinity);
			const sBot = new Float32Array(w).fill(-Infinity);
			let sx = 0;
			let sy = 0;
			let sn = 0;
			let bx0 = w;
			let bx1 = -1;
			let by0 = h;
			let by1 = -1;
			for (let y = 0; y < h; y++) {
				for (let x = 0; x < w; x++) {
					const k = y * w + x;
					if (seam[k]! > 0) {
						sTop[x] = Math.min(sTop[x]!, y);
						sBot[x] = Math.max(sBot[x]!, y + 1);
						sx += x + 0.5;
						sy += y + 0.5;
						sn++;
					}
					if (seam[k]! > 0 || lips[k]! > 0 || line[k]! > 0) {
						bx0 = Math.min(bx0, x);
						bx1 = Math.max(bx1, x);
						by0 = Math.min(by0, y);
						by1 = Math.max(by1, y);
					}
				}
			}
			if (sn === 0 && !drawnLips) {
				return true;
			}
			const xc = sn > 0 ? sx / sn : (bx0 + bx1 + 1) / 2;
			const yc = sn > 0 ? sy / sn : (by0 + by1 + 1) / 2;
			// (Its lips no wider than so much - open, past its corners by so much.)
			let half = (shape?.half ?? MOUTH.wide) * S;
			if (open) {
				for (let x = 0; x < w; x++) {
					if (Number.isFinite(sTop[x]!)) {
						half = Math.max(half, Math.abs(x + 0.5 - xc) + MOUTH.past * S);
					}
				}
			}
			// (Lips round the line of it, where none are drawn: each as tall as it
			// is in the middle of his mouth, less to its corners.)
			if (!drawnLips) {
				for (let x = 0; x < w; x++) {
					const dx = x + 0.5 - xc;
					if (!Number.isFinite(sTop[x]!) || Math.abs(dx) >= half) {
						continue;
					}
					const prof = Math.sqrt(1 - (dx / half) ** 2);
					const up =
						(shape?.upper ?? MOUTH.upper) *
						S *
						prof *
						(1 - MOUTH.bow * gauss(dx / (5 * S)));
					const low = (shape?.lower ?? MOUTH.lower) * S * prof;
					const y0 = Math.max(0, Math.floor(sTop[x]! - up));
					const y1 = Math.min(h - 1, Math.ceil(sBot[x]! + low));
					for (let y = y0; y <= y1; y++) {
						const yy = y + 0.5;
						if (
							(yy < sTop[x]! && sTop[x]! - yy <= up) ||
							(yy > sBot[x]! && yy - sBot[x]! <= low)
						) {
							lips[y * w + x] = 1;
						}
					}
					by0 = Math.min(by0, y0);
					by1 = Math.max(by1, y1);
				}
			}
			const lipS = softened(lips, w, h, MOUTH.soft * S);
			const seamS = softened(crease, w, h, 0.45);
			const teethS = open ? softened(teeth, w, h, 0.7 * S) : undefined;
			const insideS = open ? softened(inside, w, h, 0.7 * S) : undefined;
			const edgeS = open ? softened(edge, w, h, 0.7 * S) : undefined;
			const openS = open ? softened(seam, w, h, 1.6 * S) : undefined;
			const lipC = skin.map((v, i) => v * (shape?.lip ?? MOUTH.lip)[i]!);
			const tint = shape?.tint ?? MOUTH.tint;
			const tooth = MOUTH.tooth * S;
			const pad = Math.ceil(4 * S) + 3;
			for (
				let y = Math.max(0, by0 - pad);
				y <= Math.min(h - 1, by1 + pad);
				y++
			) {
				const yy = y + 0.5;
				for (
					let x = Math.max(0, bx0 - pad);
					x <= Math.min(w - 1, bx1 + pad);
					x++
				) {
					const k = y * w + x;
					const o = ((wy + y) * pw + wx + x) * 4;
					const dx = x + 0.5 - xc;
					const across = Math.min(1, Math.abs(dx) / half);
					const mid = Number.isFinite(sTop[x]!)
						? (sTop[x]! + sBot[x]!) / 2
						: yc;
					const upper = yy < mid;
					const bare = fh ? 1 - fh[k]! / 255 : 1;
					// (His lips.)
					const l = lipS[k]!;
					if (l > 0.01) {
						const a = l * tint * (1 - MOUTH.beard * (1 - bare));
						const f = upper ? 0.94 : 1;
						data[o] = data[o]! + (lipC[0]! * f - data[o]!) * a;
						data[o + 1] = data[o + 1]! + (lipC[1]! * f - data[o + 1]!) * a;
						data[o + 2] = data[o + 2]! + (lipC[2]! * f - data[o + 2]!) * a;
						zw[k]! += (upper ? MOUTH.up : MOUTH.low) * l ** 0.7;
					}
					if (teethS && insideS && edgeS && openS) {
						// (His mouth open: his teeth - in the shade of his lips, to
						// its corners, between his upper and his lower ones, between
						// each - the inside of it and its edge; all in under his
						// lips.)
						const t = teethS[k]!;
						const i = insideS[k]!;
						const e = edgeS[k]!;
						const a = Math.min(1, (t + i + e) * 1.25);
						if (a > 0.01) {
							const tall = sBot[x]! - sTop[x]!;
							const v = tall > 0 ? (yy - sTop[x]!) / tall : 0.3;
							const rows =
								tall < MOUTH.rows * S
									? 1
									: v < 0.15
										? 0.75
										: v < 0.48
											? 1
											: v < 0.56
												? 0.72
												: 0.86;
							const u = Math.abs(dx) / (tooth * (1 - 0.35 * across));
							const d = Math.min(u % 1, 1 - (u % 1));
							const lit =
								(MOUTH.lit.edge +
									(1 - MOUTH.lit.edge) * smooth((openS[k]! - 0.35) / 0.5)) *
								(1 - MOUTH.lit.corners * across * across) *
								rows *
								(1 - 0.12 * (1 - smooth(d / 0.18)));
							const c = MOUTH.teeth.map(
								(v2, j) =>
									(v2 * lit * t +
										MOUTH.inside[j]! * i +
										MOUTH.edge.color[j]! * e) /
									(t + i + e),
							);
							data[o] = data[o]! + (c[0]! - data[o]!) * a;
							data[o + 1] = data[o + 1]! + (c[1]! - data[o + 1]!) * a;
							data[o + 2] = data[o + 2]! + (c[2]! - data[o + 2]!) * a;
						}
						zw[k]! -= MOUTH.sunk * openS[k]!;
					} else {
						// (Shut: the crease between his lips, less to its corners,
						// and less yet past them.)
						const c =
							Math.min(1, seamS[k]! * 1.15) *
							(1 - 0.45 * across * across) *
							(1 - smooth((Math.abs(dx) - half) / (0.4 * half)));
						if (c > 0.01) {
							const f = 1 - MOUTH.seam.dark * c;
							data[o] = data[o]! * f;
							data[o + 1] = data[o + 1]! * f;
							data[o + 2] = data[o + 2]! * f;
							zw[k]! -= MOUTH.seam.deep * c;
						}
					}
				}
			}
			for (let y = 0; y < h; y++) {
				z.set(zw.subarray(y * w, (y + 1) * w), (wy + y) * L.w + wx);
			}
			return false;
		})
	) {
		return;
	}
};
// HIS EYES ON HIS FACE (see EYE): over the picture's front (`data`, `pw`
// across) - his lids, lashes, the whites of his eyes; in the fine of his
// face (`z`, faces.js units) his eyeballs, his lids round them, the crease
// over each; how much of each pixel is the opening of an eye, his eyeball
// seen through it (`seen`, 0 - 1). And each eye where his iris is drawn,
// how big (faces.js units), how wide his eye is open: his eyeball, his
// iris drawn on it (see HeadEye).
const paintEyes = (
	L: HeadLayers,
	data: Uint8ClampedArray,
	pw: number,
	z: Float32Array,
	seen: Float32Array,
	skin: readonly [number, number, number],
) => {
	const drawnEyes: { X: number; Y: number; iris: number; wide: number }[] = [];
	const open = L.eyes;
	if (!open) {
		return drawnEyes;
	}
	const { w, h } = L;
	const S = L.scale;
	const dark = L.pupils ?? new Uint8Array(w * h);
	// (The white of his eye as drawn, less any sliver of it a pixel thin:
	// what shows of it round the edge of a lid drawn dark over it.)
	const drawn = (x: number, y: number) =>
		x >= 0 &&
		y >= 0 &&
		x < w &&
		y < h &&
		open[y * w + x]! >= SOLID &&
		dark[y * w + x]! < SOLID;
	const core = new Uint8Array(w * h);
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			core[y * w + x] = Number(
				drawn(x, y) &&
					drawn(x - 1, y) &&
					drawn(x + 1, y) &&
					drawn(x, y - 1) &&
					drawn(x, y + 1),
			);
		}
	}
	const whites = new Uint8Array(w * h);
	for (let y = 1; y < h - 1; y++) {
		for (let x = 1; x < w - 1; x++) {
			const k = y * w + x;
			whites[k] = Number(
				drawn(x, y) &&
					(core[k]! ||
						core[k - 1]! ||
						core[k + 1]! ||
						core[k - w]! ||
						core[k + w]!),
			);
		}
	}
	const white = (x: number, y: number) =>
		x >= 0 && y >= 0 && x < w && y < h && whites[y * w + x] === 1;
	// (Dark with the white of his eye either side of it: his pupil - not a
	// lid drawn dark along the top of it, open only under it.)
	const across = Math.round(14 * S);
	const pupils = new Uint8Array(w * h);
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			if (dark[y * w + x]! < SOLID || open[y * w + x]! < SOLID) {
				continue;
			}
			// (A run of dark along this row: his pupil if the white of his eye
			// is at both ends of it - a pixel or two of edge between - and it
			// is no wider than a pupil.)
			let e = x;
			while (e + 1 < w && dark[y * w + e + 1]! >= SOLID) {
				e++;
			}
			const ends = (a: number, d: number) =>
				white(a + d, y) || white(a + 2 * d, y);
			if (e - x + 1 <= 2 * across && ends(x, -1) && ends(e, 1)) {
				pupils.fill(1, y * w + x, y * w + e + 1);
			}
			x = e;
		}
	}
	const pupil = (x: number, y: number) => pupils[y * w + x] === 1;
	const mix = (
		c: readonly number[],
		d: readonly number[],
		t: number,
	): [number, number, number] => [
		c[0]! + (d[0]! - c[0]!) * t,
		c[1]! + (d[1]! - c[1]!) * t,
		c[2]! + (d[2]! - c[2]!) * t,
	];
	// (His skin by his eyes, as drawn there: pinker at their corners.)
	const pink = mix(skin, [205, 120, 110], 0.35);
	for (const s of [-1, 1]) {
		// (Where it is open, a column at a time.)
		let x0 = w;
		let x1 = -1;
		const top = new Float32Array(w).fill(Infinity);
		const bot = new Float32Array(w).fill(-Infinity);
		// (His pupil as drawn, a column at a time: where it is.)
		const pTop = new Float32Array(w).fill(Infinity);
		const pBot = new Float32Array(w).fill(-Infinity);
		for (let y = 0; y < h; y++) {
			for (let x = 0; x < w; x++) {
				const X = L.x0 + (x + 0.5) / S;
				if (s * (X - HEAD_MID.x) <= 0 || open[y * w + x]! < SOLID) {
					continue;
				}
				const isPupil = pupil(x, y);
				if (!isPupil && !white(x, y)) {
					continue;
				}
				x0 = Math.min(x0, x);
				x1 = Math.max(x1, x);
				if (isPupil) {
					pTop[x] = Math.min(pTop[x]!, y);
					pBot[x] = Math.max(pBot[x]!, y + 1);
				} else {
					top[x] = Math.min(top[x]!, y);
					bot[x] = Math.max(bot[x]!, y + 1);
				}
			}
		}
		if (x1 - x0 < 6 * S) {
			continue;
		}
		// (Over his pupil, its edges as either side of it show them: a curve
		// through so many columns each side - drawn round his pupil, or under
		// a lid drawn dark, they are not his eye's.)
		const across0 = (a: Float32Array, ok: (x: number) => boolean) => {
			const b = a.slice();
			for (let x = x0; x <= x1; x++) {
				if (ok(x)) {
					continue;
				}
				let e = x;
				while (e < x1 && !ok(e + 1)) {
					e++;
				}
				const l: number[] = [];
				const r: number[] = [];
				for (let j = x - 1; j >= x0 && l.length < EYE.span; j--) {
					if (ok(j)) {
						l.push(j);
					}
				}
				for (let j = e + 1; j <= x1 && r.length < EYE.span; j++) {
					if (ok(j)) {
						r.push(j);
					}
				}
				const near = [...l, ...r];
				const at =
					l.length >= 2 && r.length >= 2
						? curveThrough(
								near,
								near.map((j) => a[j]!),
							)
						: l.length + r.length > 0
							? () => a[l[0] ?? r[0]!]!
							: () => a[x]!;
				for (let j = x; j <= e; j++) {
					b[j] = at(j);
				}
				x = e;
			}
			return b;
		};
		const hasP = (x: number) => pBot[x]! > pTop[x]!;
		top.set(across0(top, (x) => Number.isFinite(top[x]!) && !hasP(x)));
		bot.set(across0(bot, (x) => Number.isFinite(bot[x]!) && !hasP(x)));
		// (Where he looks: the middle of his pupil as drawn, in his eye.)
		let px = 0;
		let py = 0;
		let pn = 0;
		for (let x = x0; x <= x1; x++) {
			for (let y = pTop[x]!; y < pBot[x]!; y++) {
				if (y >= top[x]! && y < bot[x]! && pupil(x, y)) {
					px += x + 0.5;
					py += y + 0.5;
					pn++;
				}
			}
		}
		// (Its edges as drawn smoothed across it: drawn a pixel at a time,
		// they step.)
		const sm = (a: Float32Array) => {
			const b = a.slice();
			for (let x = x0; x <= x1; x++) {
				let sum = 0;
				let n = 0;
				for (let j = Math.max(x0, x - 2); j <= Math.min(x1, x + 2); j++) {
					if (Number.isFinite(a[j]!)) {
						sum += a[j]!;
						n++;
					}
				}
				if (n > 0 && Number.isFinite(a[x]!)) {
					b[x] = sum / n;
				}
			}
			return b;
		};
		top.set(sm(top));
		bot.set(sm(bot));
		const W = x1 - x0 + 1;
		let tall = 0;
		for (let x = x0; x <= x1; x++) {
			if (bot[x]! > top[x]!) {
				tall = Math.max(tall, bot[x]! - top[x]!);
			}
		}
		// (His upper lid, a column at a time: so much of it down over his eye
		// - more on an eye drawn wide.)
		const k = Math.min(1, (EYE.open * S) / ((1 - EYE.lid) * tall));
		const lid = new Float32Array(w);
		for (let x = x0; x <= x1; x++) {
			lid[x] =
				bot[x]! > top[x]!
					? bot[x]! - (1 - EYE.lid) * (bot[x]! - top[x]!) * k
					: Infinity;
		}
		const xc = (x0 + x1 + 1) / 2;
		const D = EYE.drawnIris;
		const rI =
			pn > 0
				? Math.min(
						Math.max(Math.sqrt(pn / Math.PI) * D.more, D.least * S),
						D.wide * W,
					)
				: Math.min(EYE.iris * S, EYE.irisWide * W);
		let cx = pn > 0 ? px / pn : xc;
		cx = Math.min(x1 + 1 - rI * 0.8, Math.max(x0 + rI * 0.8, cx));
		const at = Math.round(Math.min(x1, Math.max(x0, cx - 0.5)));
		// (Where his pupil is drawn, inside his eye; none drawn: tucked under
		// his upper lid - in an eye open no more than his iris is wide, a
		// little low of the middle of it.)
		const cy =
			pn > 0
				? Math.min(Math.max(py / pn, lid[at]! + rI * 0.5), bot[at]! - rI * 0.5)
				: Math.min(
						lid[at]! + rI * (1 - EYE.tuck),
						(lid[at]! + bot[at]!) / 2 + 0.15 * (bot[at]! - lid[at]!),
					);
		drawnEyes.push({
			X: L.x0 + cx / S,
			Y: L.y0 + cy / S,
			iris: rI / S,
			wide: W / S,
		});
		const crease = EYE.crease.above * S;
		for (let x = Math.max(0, x0 - 2); x <= Math.min(w - 1, x1 + 2); x++) {
			const xx = Math.min(x1, Math.max(x0, x));
			if (!(bot[xx]! > top[xx]!)) {
				continue;
			}
			// (How far in from its corners; his outer corner, his inner.)
			const q = Math.min(x + 0.5 - x0, x1 + 1 - (x + 0.5)) / W;
			const outer = s < 0 ? x + 0.5 - x0 : x1 + 1 - (x + 0.5);
			const taper = 0.35 + 0.65 * smooth(1 - outer / W + 0.25);
			const t0 = top[xx]!;
			const nt = lid[xx]!;
			const b = bot[xx]!;
			// (Over his lid, as his lid goes - higher where more of it is
			// down over his eye - not round all of his eye as drawn.)
			const cY = nt - crease - EYE.crease.lift * (nt - t0);
			const y0 = Math.max(0, Math.floor(Math.min(t0, cY) - 3 * S));
			const y1 = Math.min(h - 1, Math.ceil(b + 3 * S));
			for (let y = y0; y <= y1; y++) {
				const k2 = y * w + x;
				const o = (y * pw + x) * 4;
				const yy = y + 0.5;
				// (The crease over his lid.)
				const cr = gauss((yy - cY) / (EYE.crease.wide * S)) * smooth(q / 0.2);
				if (cr > 0.01) {
					const f = 1 - EYE.crease.dark * cr;
					data[o] = data[o]! * f;
					data[o + 1] = data[o + 1]! * f;
					data[o + 2] = data[o + 2]! * f;
					z[k2]! -= EYE.crease.deep * cr;
				}
				// (His upper lid's edge standing out over his eye, into his face
				// over it - in or out of what is drawn of his eye.)
				if (yy < nt) {
					z[k2]! += EYE.lidUp * gauss((nt - yy) / (3 * S)) * smooth(q / 0.15);
				}
				// (Not what is drawn dark over his eye, a lid or a line, out
				// of the shape of it: his skin there.)
				const a =
					(yy < t0 || yy > b) &&
					open[k2]! >= SOLID &&
					dark[k2]! >= SOLID &&
					!pupil(x, y)
						? 0
						: open[k2]! / 255;
				if (a <= 0) {
					continue;
				}
				let c: [number, number, number];
				if (yy < nt) {
					// (His lid: his skin there - its shape in its light.)
					c = [data[o]!, data[o + 1]!, data[o + 2]!];
				} else {
					const sh =
						EYE.shade + (1 - EYE.shade) * smooth((yy - nt) / (0.6 * (b - nt)));
					// (The white of his eye - his iris on his eyeball, not here:
					// see HeadEye.)
					c = mix(EYE.white, pink, 1 - smooth(q / EYE.corner));
					c = mix([0, 0, 0], c, sh);
					// (His eyeball, rounded out of the opening.)
					const ex = (x + 0.5 - xc) / (W / 2);
					const ey = (yy - (nt + b) / 2) / ((b - nt) / 2 + 2 * S);
					z[k2]! += EYE.ball * Math.sqrt(Math.max(0, 1 - ex * ex - ey * ey));
				}
				// (His lashes, along the edge of his upper lid, and along his
				// lower.)
				const lt =
					gauss((yy - nt) / (EYE.lash.top * S * taper)) * smooth(q / 0.06);
				const lb =
					gauss((yy - b) / (EYE.lash.low * S)) *
					EYE.lash.lowK *
					smooth(q / 0.1);
				const lash = Math.min(1, 0.92 * lt + lb);
				c = mix(c, EYE.lash.c, lash);
				if (yy >= nt) {
					seen[k2] = Math.max(seen[k2]!, a * (1 - lash));
				}
				data[o] = data[o]! + (c[0] - data[o]!) * a;
				data[o + 1] = data[o + 1]! + (c[1] - data[o + 1]!) * a;
				data[o + 2] = data[o + 2]! + (c[2] - data[o + 2]!) * a;
			}
		}
	}
	return drawnEyes;
};

// His ears as drawn, each side of his head (see Ear): the one blob of each
// - none if all but so little of it is under his hair.
const earsOf = (L: HeadLayers, id: string | undefined): Ear[] => {
	const shape = EAR_SHAPES[id ?? ""] ?? EAR_SHAPES.ear1!;
	const { w, h } = L;
	const px = 1 / L.scale;
	const ears: Ear[] = [];
	for (const s of [-1, 1] as const) {
		const rows: Ear["rows"] = [];
		let y0 = 0;
		let past = 0;
		let seen = 0;
		for (let y = 0; y < h; y++) {
			let e0 = Infinity;
			let e1 = -Infinity;
			let edge = -Infinity;
			for (let x = 0; x < w; x++) {
				const o = s * (L.x0 + (x + 0.5) * px - HEAD_MID.x);
				if (o <= 0) {
					continue;
				}
				const i = y * w + x;
				const hd = L.head[i]! >= SOLID;
				if (hd) {
					edge = Math.max(edge, o);
				}
				if (L.ear[i]! >= SOLID) {
					e0 = Math.min(e0, o);
					e1 = Math.max(e1, o);
					if (!hd) {
						past++;
						if (L.hair[i]! < SOLID) {
							seen++;
						}
					}
				}
			}
			if (e1 < e0) {
				if (rows.length > 0) {
					break;
				}
				continue;
			}
			if (rows.length === 0) {
				y0 = L.y0 + (y + 0.5) * px;
			}
			const x = edge > -Infinity ? Math.min(edge, e1) : e0;
			rows.push({ x, a0: e0, a1: e1 });
		}
		if (rows.length >= 3 && past > 0 && seen >= EAR3D.seen * past) {
			let inmost = Infinity;
			for (const r of rows) {
				inmost = Math.min(inmost, r.a0);
			}
			// (His head's edge down it smoothed: as drawn, it steps a pixel at
			// a time.)
			const xs = rows.map((r) => r.x);
			const reach = Math.max(1, Math.round(6 / px));
			for (let k = 0; k < rows.length; k++) {
				let sum = 0;
				let n = 0;
				for (
					let j = Math.max(0, k - reach);
					j <= Math.min(rows.length - 1, k + reach);
					j++
				) {
					sum += xs[j]!;
					n++;
				}
				rows[k]!.x = sum / n;
			}
			for (const r of rows) {
				r.a0 -= inmost;
				r.a1 -= inmost;
			}
			ears.push({ s, y0, step: px, inmost, rows, shape, id: id ?? "ear1" });
		}
	}
	return ears;
};
// (Where his mouth and his chin are drawn - see HeadLow: the middle of his
// mouth, the foot of his chin down his middle.)
export const headLowOf = (L: HeadLayers): HeadLow => {
	const unit = 1 / L.scale;
	let n = 0;
	let sum = 0;
	if (L.mouth) {
		for (let y = 0; y < L.h; y++) {
			for (let x = 0; x < L.w; x++) {
				if (L.mouth[y * L.w + x]) {
					n++;
					sum += y;
				}
			}
		}
	}
	const x0 = Math.max(0, Math.floor((HEAD_MID.x - 25 - L.x0) * L.scale));
	const x1 = Math.min(L.w - 1, Math.ceil((HEAD_MID.x + 25 - L.x0) * L.scale));
	let foot = -1;
	for (let y = L.h - 1; y >= 0 && foot < 0; y--) {
		for (let x = x0; x <= x1; x++) {
			if (L.head[y * L.w + x]! >= SOLID) {
				foot = y;
				break;
			}
		}
	}
	return {
		mouth: n > 20 ? L.y0 + (sum / n + 0.5) * unit : HEAD_LOW.mouth,
		chin: foot >= 0 ? L.y0 + (foot + 1) * unit : HEAD_LOW.chin,
	};
};
// HIS FACE'S SHAPE FOR IT TO MOVE (see faceRig.ts), in his head's units:
// the line between his lips as laid (see faceReal.ts closedMouthOf), how
// far out of him his face is there (`z`, his face's own shape), his jaw's
// hinge a man's so far up and back from it; his eyes' openings - their
// corners, their lids' edges along them; his brows where drawn (each his
// eye's: the middle of it, half as wide), or over his eyes, a man's.
const BROW_OVER = { up: 1.5, half: 0.62 };
// HIS BROWS OVER REAL EYES: faces.js draws an eye open half again as wide as
// a man's, and his brow close over it; his lid come down to a man's (see
// faceReal.ts realEyeOf), his brow comes down with it, so much of the way -
// as near his eye as he is drawn, as stern or as startled - but no nearer
// his lid than so far (faces.js units).
const BROW_DOWN = { k: 0.9, least: 9 };
const browsDown = (
	L: HeadLayers,
	brows: Uint8Array,
	drawn: readonly DrawnEye[],
	real: readonly RealEye[],
): Uint8Array => {
	const { w, h, scale } = L;
	const out = new Uint8Array(w * h);
	const middle = (HEAD_MID.x - L.x0) * scale;
	for (const s of [-1, 1] as const) {
		const k = real.findIndex((e) => e.s === s);
		const from = s < 0 ? 0 : Math.max(0, Math.round(middle));
		const to = s < 0 ? Math.min(w, Math.round(middle)) : w;
		let foot = -1;
		for (let y = h - 1; y >= 0 && foot < 0; y--) {
			for (let x = from; x < to; x++) {
				if (brows[y * w + x]! >= 128) {
					foot = y;
					break;
				}
			}
		}
		let down = 0;
		if (k >= 0 && foot >= 0) {
			const e = real[k]!;
			const lid = (e.inner[1] + e.outer[1]) / 2 - Math.max(...e.up);
			down = Math.max(
				0,
				Math.min(
					BROW_DOWN.k * (Math.max(...drawn[k]!.up) - Math.max(...e.up)),
					lid - BROW_DOWN.least - (L.y0 + (foot + 1) / scale),
				),
			);
		}
		const by = Math.round(down * scale);
		for (let y = by; y < h; y++) {
			for (let x = from; x < to; x++) {
				out[y * w + x] = brows[(y - by) * w + x]!;
			}
		}
	}
	return out;
};
const rigOf = (
	shut: ShutMouth,
	real: readonly { e: RealEye; b: EyeSolid }[],
	L: HeadLayers,
	z: Float32Array,
	at: (f: ArrayLike<number>, X: number, Y: number) => number,
	uv: readonly [number, number],
): FaceRig => {
	const m = shut.at;
	const mz = at(z, m.x, m.y);
	const lids = real.map(({ e }) => {
		const up: number[] = [];
		const low: number[] = [];
		for (let k = 1; k <= LID_SAMPLES; k++) {
			const t = k / (LID_SAMPLES + 1);
			up.push(lidAt(e.up, t));
			low.push(lidAt(e.low, t));
		}
		return {
			inner: [e.inner[0] - HEAD_MID.x, e.inner[1] - HEAD_MID.y] as const,
			outer: [e.outer[0] - HEAD_MID.x, e.outer[1] - HEAD_MID.y] as const,
			up,
			low,
		};
	});
	// (Each pixel of his brows his nearer eye's.)
	const brows = real.map(({ e, b }) => {
		const W = Math.hypot(e.outer[0] - e.inner[0], e.outer[1] - e.inner[1]);
		return {
			x: b.c[0],
			y: b.c[1] - BROW_OVER.up * b.r,
			half: BROW_OVER.half * W,
			n: 0,
			sx: 0,
			sy: 0,
			x0: Infinity,
			x1: -Infinity,
		};
	});
	if (L.brows && brows.length > 0) {
		for (let y = 0; y < L.h; y++) {
			for (let x = 0; x < L.w; x++) {
				const a = L.brows[y * L.w + x]!;
				if (a < 128) {
					continue;
				}
				const X = L.x0 + (x + 0.5) / L.scale - HEAD_MID.x;
				const Y = L.y0 + (y + 0.5) / L.scale - HEAD_MID.y;
				let near = brows[0]!;
				for (const b of brows) {
					if (Math.abs(b.x - X) < Math.abs(near.x - X)) {
						near = b;
					}
				}
				near.n += 1;
				near.sx += X;
				near.sy += Y;
				near.x0 = Math.min(near.x0, X);
				near.x1 = Math.max(near.x1, X);
			}
		}
	}
	return {
		mouth: {
			x: m.x - HEAD_MID.x,
			y: m.y - HEAD_MID.y,
			z: mz,
			half: shut.half,
			tilt: m.tilt,
			bow: m.bow,
			grin: m.grin,
			teeth: m.teeth,
		},
		jaw: {
			y: m.y - HEAD_MID.y - HINGE.up,
			z: mz - HINGE.back,
		},
		uv,
		lids,
		brows: brows.map((b) =>
			b.n > 0
				? {
						x: b.sx / b.n,
						y: b.sy / b.n,
						half: Math.max(b.half * 0.6, (b.x1 - b.x0) / 2),
					}
				: { x: b.x, y: b.y, half: b.half },
		),
	};
};
// HIS NOSE ON HIS FACE: its foot where faces.js puts it - as far down as a
// man's is, at the most and the least - its root between his brows, where
// the sculpted man's is on him (`root`, see manHead.ts), however big it is
// drawn: a small nose small across and out of his face, not one that starts
// half way down it.
// (As big for a big one and as small for a small one as men's are: not half
// as wide.)
const NOSE_ON = { man: 388, least: 380, most: 402, lip: 26, size: 0.55 };
const noseFootOf = (placed: readonly PlacedPart[], low: HeadLow): number => {
	const p = placed.find((p) => p.pins);
	const foot = p ? p.m[3] * p.pins![2] + p.m[5] : NOSE_ON.man;
	return Math.min(
		low.mouth - NOSE_ON.lip,
		Math.max(NOSE_ON.least, Math.min(NOSE_ON.most, foot)),
	);
};
const noseOn = (p: PlacedPart, root: number, foot: number): PlacedPart => {
	const [mid, r0, f0] = p.pins!;
	const [a, , , d] = p.m;
	const k = 1 + (Math.abs(d) - 1) * NOSE_ON.size;
	const across = Math.sign(a) * k;
	const down = (foot - root) / (f0 - r0);
	return {
		...p,
		m: [across, 0, 0, down, HEAD_MID.x - across * mid, foot - down * f0],
		k,
	};
};
// HIS BONES (see manHead.ts BONES): his cheeks as full as faces.js has him
// fat, the rest his own - off what his face is made of, the same every time.
const seedOf = (parts: FaceParts | undefined) => {
	let seed = 2166136261;
	for (const f of parts?.features ?? []) {
		for (const c of `${f.part}${f.id}${f.size ?? ""}`) {
			seed = Math.imul(seed ^ c.charCodeAt(0), 16777619);
		}
	}
	return seed;
};
const bonesOf = (parts: FaceParts | undefined): ManBones => {
	const seed = seedOf(parts);
	let at = 0;
	// (Between two of them, more often than not near the middle.)
	const own = () => {
		at += 2;
		return hash2(seed & 0xffff, at) + hash2((seed >>> 16) & 0xffff, at + 1) - 1;
	};
	return {
		cheeks: 0.3 + 0.7 * clamp01(parts?.fatness ?? 0.5),
		// (No brow a shelf, no chin back under his lips.)
		brow: 0.75 * own() - 0.25,
		cheekbones: own(),
		chin: 0.3 + 0.7 * own(),
		jaw: own(),
		lips: own(),
	};
};
// HIS SKIN, not one flat color: uneven, a little darker and lighter here and
// there (so much, over so far, faces.js units); darker under his eyes. (His
// stubble is grown on him apart from it: see stubble.ts.) How much of his
// skin's color is left at (X, Y).
const COMPLEXION = {
	uneven: [
		[0.035, 22],
		[0.022, 7],
	],
	eyes: { dark: 0.1, down: 15, across: 24, tall: 9 },
} as const;
const complexionOf = (
	parts: FaceParts | undefined,
	eyes: readonly RealEye[],
) => {
	const C = COMPLEXION;
	const seed = seedOf(parts);
	const patches = (x: number, y: number, salt: number) => {
		const x0 = Math.floor(x);
		const y0 = Math.floor(y);
		const tx = smooth(x - x0);
		const ty = smooth(y - y0);
		const v = (i: number, j: number) => hash2(x0 + i + salt, y0 + j) * 2 - 1;
		return (
			(v(0, 0) * (1 - tx) + v(1, 0) * tx) * (1 - ty) +
			(v(0, 1) * (1 - tx) + v(1, 1) * tx) * ty
		);
	};
	const under = eyes.map((e) => [
		(e.inner[0] + e.outer[0]) / 2,
		(e.inner[1] + e.outer[1]) / 2 + C.eyes.down,
	]);
	return (X: number, Y: number) => {
		let f = 1;
		C.uneven.forEach(([k, over], i) => {
			f += k * patches(X / over, Y / over, (seed & 1023) + i * 57);
		});
		for (const [x, y] of under) {
			f -=
				C.eyes.dark *
				Math.exp(
					-(((X - x!) / C.eyes.across) ** 2) - ((Y - y!) / C.eyes.tall) ** 2,
				);
		}
		return f;
	};
};
// (How much of its shade is on him.)
const MAN_SHADE = 0.85;
// HIS LIPS on a real man's face (see manHead.ts): their own shape in it, so
// here only their color, a pixel at a time - and the line between them,
// thin, fainter to his mouth's corners.
const LINE = { wide: 1.5, dark: 0.5 };
const paintLip = (
	L: HeadLayers,
	data: Uint8ClampedArray,
	pw: number,
	skin: readonly [number, number, number],
	shut: ShutMouth,
	k: number,
	X: number,
	Y: number,
	lip: number,
) => {
	const m = shut.at;
	const u = (X - m.x) / shut.half;
	if (Math.abs(u) > 1.2 || Math.abs(Y - m.y) > 40) {
		return;
	}
	const line = m.y + m.tilt * (X - m.x) + m.bow * (1 - Math.min(1, u * u)) - Y;
	const x = k % L.w;
	const o = (((k - x) / L.w) * pw + x) * 4;
	const a = lip * shut.tint;
	const f = line > 0 ? 0.92 : 1;
	const c =
		LINE.dark *
		gauss(line / LINE.wide) *
		(1 - smooth((Math.abs(u) - 0.55) / 0.5));
	for (let j = 0; j < 3; j++) {
		const to = skin[j]! * shut.lip[j]! * f;
		data[o + j] = (data[o + j]! + (to - data[o + j]!) * a) * (1 - c);
	}
};
// (How his drawing is laid out as a man is: his outline off its own soft
// edge, each row as wide as the rows by it - see laidOn.)
const laidOf = (
	L: HeadLayers,
	placed: readonly PlacedPart[],
	man: Man,
): Laid | undefined => {
	const { w, h, scale } = L;
	const across = new Float32Array(h);
	let top = -1;
	for (let y = 0; y < h; y++) {
		let sum = 0;
		for (let x = 0; x < w; x++) {
			sum += L.head[y * w + x]!;
		}
		across[y] = sum / 255 / scale / 2;
		if (sum > 0 && top < 0) {
			top = y;
		}
	}
	if (top < 0) {
		return;
	}
	const low = headLowOf(L);
	const ease = Math.max(1, Math.round(LAID_EASE * scale));
	const half = (Y: number) => {
		const v = (Y - L.y0) * scale - 0.5;
		let a = 0;
		let wt = 0;
		for (let j = -ease; j <= ease; j++) {
			const f = across[Math.round(v + j)] ?? 0;
			if (f > 0) {
				const k = 1 - Math.abs(j) / (ease + 1);
				a += f * k;
				wt += k;
			}
		}
		return wt > 0 ? a / wt : 0;
	};
	return laidOn(man, {
		crown: L.y0 + top / scale,
		chin: low.chin,
		nose: noseFootOf(placed, low),
		mouth: low.mouth,
		half,
	});
};
const LAID_EASE = 6;
const field = (
	whole: HeadLayers,
	tone: HeadTone,
	kits?: PartKits,
	// (A real man's face, to lay under his drawing: see manHead.ts.)
	man?: Man,
): Field | undefined => {
	const cartoon = !!tone.drawn;
	const drawnParts = cartoon ? placeParts(tone.parts, kits) : [];
	const skip = new Set(drawnParts.flatMap((p) => p.replaces));
	const cutL = cut(
		whole,
		cartoon && man ? laidOf(whole, drawnParts, man) : undefined,
	);
	if (!cutL) {
		return;
	}
	// (His beard real hair, not drawn: what is drawn of it only where to
	// grow it - see beard3d.ts.)
	const grown =
		tone.beard && cutL.facialHair
			? ({
					id: tone.beard.id,
					longer: tone.beard.longer,
					coil: tone.beard.coil,
					color: tone.beard.color,
					mask: {
						w: cutL.w,
						h: cutL.h,
						x0: cutL.x0,
						y0: cutL.y0,
						scale: cutL.scale,
						a: cutL.facialHair,
						...(cutL.beard && { rgba: cutL.beard }),
					},
				} satisfies BeardSource)
			: undefined;
	let L0: HeadLayers = grown
		? { ...cutL, facialHair: undefined, beard: undefined }
		: cutL;
	// (His mouth shut, at rest, real lips round it - on a head built round
	// his drawing: see faceReal.ts.)
	// (His eyes as drawn - see faceReal.ts: real ones made from them, at the
	// end - and how far apart his pupils are.)
	const drawnEyes0 =
		cartoon && L0.eyes
			? drawnEyesOf(
					{
						w: L0.w,
						h: L0.h,
						x0: L0.x0,
						y0: L0.y0,
						scale: L0.scale,
						a: L0.eyes,
					},
					L0.pupils,
				)
			: [];
	const realEyes = drawnEyes0.map(realEyeOf);
	if (L0.brows && realEyes.length > 0) {
		L0 = { ...L0, brows: browsDown(L0, L0.brows, drawnEyes0, realEyes) };
	}
	const pupilsApart =
		realEyes.length === 2
			? Math.abs(
					frameOf(realEyes[1]!).P(...realEyes[1]!.irisAt)[0] -
						frameOf(realEyes[0]!).P(...realEyes[0]!.irisAt)[0],
				)
			: undefined;
	const shut =
		cartoon && L0.mouth
			? closedMouthOf(
					{
						w: L0.w,
						h: L0.h,
						scale: L0.scale,
						parts: L0.mouth,
						x0: L0.x0,
						y0: L0.y0,
					},
					pupilsApart,
					tone.lips,
				)
			: undefined;
	const L: HeadLayers = cartoon ? { ...L0, mouth: shut?.parts } : L0;
	const beardTop = beardRound(L);
	const w = L.w / 2;
	const h = L.h / 2;
	const scale = L.scale / 2;
	const n = w * h;
	const px = 1 / scale;
	// (Each of the half-size pixels: there if most of its four are.)
	const most = (a: ArrayLike<number>, x: number, y: number, step: number) => {
		const i = (y * 2 * L.w + x * 2) * step + step - 1;
		return (
			a[i]! + a[i + step]! + a[i + L.w * step]! + a[i + L.w * step + step]! >=
			SOLID * 4
		);
	};
	const head = new Uint8Array(n);
	const ear = new Uint8Array(n);
	const hairOn = new Float32Array(n);
	const vol = new Uint8Array(n);
	// (His head and the hair over it; what is seen past them, behind them.)
	const main = new Uint8Array(n);
	const offMain = new Uint8Array(n);
	const behind = new Uint8Array(n);
	const all = new Uint8Array(n);
	const out = new Uint8Array(n);
	const band = new Uint8Array(n);
	// (His hair grown out of his skull - see HeadTone `grow`: his head bald,
	// his hair as drawn only its outline, for the mass of it round him.)
	const bald = cartoon && !!tone.grow;
	const sil = bald ? new Uint8Array(n) : undefined;
	let i = 0;
	let bgLow = -1;
	apart(() => {
		for (let y = 0; y < h; y++) {
			for (let x = 0; x < w; x++, i++) {
				const hd = most(L.head, x, y, 1);
				const drawnHr = most(L.hair, x, y, 1);
				const hr = drawnHr && !bald;
				const bg = most(L.hairBg, x, y, 1);
				const v = hd || hr || bg;
				const e = !hd && most(L.ear, x, y, 1);
				head[i] = hd ? 1 : 0;
				ear[i] = e ? 1 : 0;
				hairOn[i] = hr && hd ? 1 : 0;
				vol[i] = v ? 1 : 0;
				main[i] = hd || hr ? 1 : 0;
				offMain[i] = 1 - main[i]!;
				// (His ears his own - see earsOf.)
				behind[i] = !main[i] && bg ? 1 : 0;
				if (sil) {
					sil[i] = hd || drawnHr ? 1 : 0;
				}
				// (Bald: nor his hair's lines past his head.)
				const offHead =
					bald &&
					!hd &&
					(drawnHr || (!!L.hairLine && most(L.hairLine, x, y, 1)));
				all[i] =
					v ||
					(!e &&
						!offHead &&
						(most(L.pic, x, y, 4) ||
							(!!L.facialHair && most(L.facialHair, x, y, 1))))
						? 1
						: 0;
				out[i] = 1 - all[i]!;
				band[i] = most(L.band, x, y, 1) ? 1 : 0;
				if (bg) {
					bgLow = y;
				}
			}
		}
	});
	// (Pixels to faces.js units; an edge between two pixels, not at the
	// middle of the first outside.)
	const units = (d: Float32Array) => {
		for (let k = 0; k < n; k++) {
			d[k] = Math.max(0, d[k]! - 0.5) * px;
		}
		return d;
	};
	const dHead = units(distances(head, w, h));
	const dMain = units(distances(main, w, h));
	const dBehind = units(distances(behind, w, h));
	const dAll = units(distances(all, w, h));
	const dOut = units(distances(out, w, h));
	const dOffMain = units(distances(offMain, w, h));
	let inR = 0;
	for (let k = 0; k < n; k++) {
		inR = Math.max(inR, dMain[k]!);
	}
	const back = cartoon
		? Math.min(CARTOON.backMost, inR + D_BACK.more)
		: Math.min(D_BACK.most, Math.max(D_BACK.least, inR + D_BACK.more));
	const backRise = Math.max(BACK_RISE, inR);
	const nose = tone.nose ?? NOSE_AVERAGE;
	// (His hair over his forehead, a little off it.)
	const bangs = softened(hairOn, w, h, 3 * scale);
	// (Each row of his head: his shape there - see headShapeAt - and how
	// far across it his head goes, its middle and half of it.)
	const low = headLowOf(L);
	const shapes = Array.from({ length: h }, (_, y) =>
		headShapeAt(L.y0 + (y + 0.5) * px, low, cartoon),
	);
	// (From the drawing's own soft edge, not whole pixels, and eased from
	// row to row: no rows of light across the side of his head.)
	const rowMid = new Float32Array(h);
	const rowHalf = new Float32Array(h);
	const across = new Float32Array(h);
	apart(() => {
		const acrossX = new Float32Array(h);
		for (let y = 0; y < h; y++) {
			for (let yy = y * 2; yy < y * 2 + 2; yy++) {
				for (let x = 0; x < L.w; x++) {
					const c = L.head[yy * L.w + x]! / 255;
					across[y]! += c;
					acrossX[y]! += c * (x + 0.5);
				}
			}
		}
		const ease = Math.max(1, Math.round(ROW_EASE * scale));
		for (let y = 0; y < h; y++) {
			let a = 0;
			let ax = 0;
			let wt = 0;
			for (let j = -ease; j <= ease; j++) {
				const yy = y + j;
				if (yy < 0 || yy >= h || across[yy]! <= 0) {
					continue;
				}
				const k = 1 - Math.abs(j) / (ease + 1);
				a += across[yy]! * k;
				ax += acrossX[yy]! * k;
				wt += k;
			}
			// (Two rows of the drawing's pixels, each half of one of ours.)
			rowMid[y] = a > 0 ? L.x0 + (ax / a) * (px / 2) : L.x0;
			rowHalf[y] = Math.max(px, wt > 0 ? ((a / wt) * px) / 8 : px);
		}
	});
	// (Where his skull is widest, down by his ears: where his hair is, and
	// what is behind him.)
	// (A REAL MAN'S FACE under his drawing - see manHead.ts - laid where his
	// own eyes, nose, mouth and chin are.)
	const rowOf = (f: Float32Array, Y: number) => {
		const v = Math.min(h - 1, Math.max(0, (Y - L.y0) * scale - 0.5));
		const a = Math.floor(v);
		return f[a]! + (f[Math.min(h - 1, a + 1)]! - f[a]!) * (v - a);
	};
	const noseFoot = noseFootOf(drawnParts, low);
	const face =
		cartoon && man
			? manOn(man, {
					crown: L.y0 + across.findIndex((v) => v > 0) * px,
					chin: low.chin,
					nose: noseFoot,
					mouth: shut
						? {
								x: shut.at.x - HEAD_MID.x,
								y: shut.at.y,
								half: shut.half,
								tilt: shut.at.tilt,
								bow: shut.at.bow,
								full: shut.full,
							}
						: { x: 0, y: low.mouth, half: 50, tilt: 0, bow: 0 },
					eyes: realEyes.map((e) => ({
						inner: [e.inner[0] - HEAD_MID.x, e.inner[1]],
						outer: [e.outer[0] - HEAD_MID.x, e.outer[1]],
						up: Math.max(...e.up),
						low: Math.max(...e.low),
					})),
					bones: bonesOf(tone.parts),
					half: (Y) => rowOf(rowHalf, Y),
				})
			: undefined;
	const placed = face
		? drawnParts.map((p) => (p.pins ? noseOn(p, face.noseRoot, noseFoot) : p))
		: drawnParts;
	const complexion = face ? complexionOf(tone.parts, realEyes) : undefined;
	const skullSide = face
		? face.side(HEAD_MID.y)
		: headShapeAt(HEAD_MID.y, HEAD_LOW, cartoon).side;
	// (Off his head - a beard under his chin: as far forward as his head is
	// next to it.)
	const sides = shapes.map((sh, y) =>
		face ? face.side(L.y0 + (y + 0.5) * px) : sh.side,
	);
	const sideOf = new Float32Array(n);
	for (let k = 0; k < n; k++) {
		sideOf[k] = head[k] ? sides[Math.floor(k / w)]! : skullSide;
	}
	const sideNear = carried(sideOf, head, w, h, Math.ceil(40 * scale));
	let zf: Float32Array = new Float32Array(n);
	let zb: Float32Array = new Float32Array(n);
	let zm: Float32Array = new Float32Array(n);
	const raw = new Float32Array(n);
	const shadeIn = face ? new Float32Array(n) : undefined;
	i = 0;
	apart(() => {
		for (let y = 0; y < h; y++) {
			const Y = L.y0 + (y + 0.5) * px;
			const fwd = ramp(Y, HAIR_FWD.y0, HAIR_FWD.y1, HAIR_FWD.at0, HAIR_FWD.at1);
			// (Into it smoothly: no crease across the back of his head where it
			// starts.)
			const tuck =
				1 - (1 - TUCK.at1) * smooth((Y - TUCK.y0) / (TUCK.y1 - TUCK.y0));
			for (let x = 0; x < w; x++, i++) {
				if (!all[i]) {
					raw[i] = -dOut[i]!;
					continue;
				}
				raw[i] = dAll[i]!;
				const X = L.x0 + (x + 0.5) * px;
				if (head[i]) {
					// (His head, a man's - see headShapeAt: each slice across him
					// round from where he is widest to the front of him down his
					// middle, and to the back of him; his face in relief on it,
					// none of it at his edge.)
					const sh = shapes[y]!;
					const u = Math.abs(X - rowMid[y]!) / rowHalf[y]!;
					const inside = prof(
						dHead[i]! /
							(RISE -
								(RISE - CHIN.rise) *
									smooth((Y - CHIN.y0) / (CHIN.y1 - CHIN.y0))),
					);
					const side = sides[y]!;
					zm[i] = side;
					if (face) {
						const p = face.at(X - rowMid[y]!, Y);
						zf[i] = Math.max(0, p.z - side) + bangs[i]! * 7;
						shadeIn![i] = p.shade;
					} else {
						zf[i] =
							(sh.front - side) * roundAcross(u, sh.roundFront) +
							(cartoon ? CARTOON.relief : 1) *
								reliefAt(X, Y, nose, low, skip) *
								inside +
							bangs[i]! * 7;
					}
					zb[i] = face
						? Math.min(-2, face.behind(X - rowMid[y]!, Y) - side)
						: (Math.min(sh.back, side - 2) - side) *
							roundAcross(u, sh.roundBack);
					// (His hair over it, standing off it.)
					if (hairOn[i]) {
						zf[i] = Math.max(
							zf[i]!,
							(sh.front - side) * fwd * prof(dMain[i]! / RISE),
						);
					}
				} else if (main[i]) {
					// (His hair past his head: a pillow of it, round from its edge.)
					const bx = (X - HEAD_MID.x) / 160;
					const by2 = (Y - OCCIPUT.y) / OCCIPUT.ry;
					const skullBack = Math.sqrt(Math.max(0, 1 - bx * bx - by2 * by2));
					zm[i] = skullSide;
					zf[i] =
						(cartoon ? CARTOON.front : D_FRONT) * fwd * prof(dMain[i]! / RISE);
					zb[i] =
						-back *
						prof(dMain[i]! / backRise) *
						(1 - OCCIPUT.round + OCCIPUT.round * skullBack) *
						tuck;
				} else if (behind[i]) {
					const e = prof(dBehind[i]! / HAIR_BEHIND.rise);
					zm[i] =
						skullSide - Math.min(BEHIND.most, BEHIND.sweep * dOffMain[i]!);
					zf[i] = HAIR_BEHIND.front * e;
					zb[i] = -HAIR_BEHIND.back * e;
				} else {
					const t = THIN.deep * prof(dAll[i]! / THIN.rise);
					zm[i] = sideNear[i]!;
					zf[i] = t;
					zb[i] = -t;
				}
			}
		}
	});
	// (The middle of him carried out past his edge first, so his edge is
	// where his ears are, not halfway to the middle of his head.)
	zm = softened(carried(zm, all, w, h, PAD), w, h, 2.2 * scale);
	zf = softened(zf, w, h, 2.2 * scale);
	zb = softened(zb, w, h, 2.2 * scale);
	for (let k = 0; k < n; k++) {
		zf[k]! += zm[k]!;
		zb[k]! += zm[k]!;
	}
	const sdf = softened(raw, w, h, 2 * scale);
	const part = new Float32Array(n);
	for (let y = 0, k = 0; y < h; y++) {
		for (let x = 0; x < w; x++, k++) {
			const j = y * 2 * L.w + x * 2;
			part[k] =
				(L.head[j]! +
					L.head[j + 1]! +
					L.head[j + L.w]! +
					L.head[j + L.w + 1]!) /
				1020;
		}
	}
	const soft = softened(part, w, h, SOFT);
	const gx = new Float32Array(n);
	const gy = new Float32Array(n);
	i = 0;
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++, i++) {
			const dx = sdf[x + 1 < w ? i + 1 : i]! - sdf[x > 0 ? i - 1 : i]!;
			const dy = sdf[y + 1 < h ? i + w : i]! - sdf[y > 0 ? i - w : i]!;
			const l = Math.hypot(dx, dy) || 1;
			gx[i] = dx / l;
			gy[i] = dy / l;
		}
	}

	// THE PICTURE: the drawing of him, his colors carried out past his edge
	// (so nothing of him is ever colored from the nothing round him); and
	// the back of his head beside it.
	const fw = L.w;
	const backAt = fw + 2;
	const pw = backAt + w + EAR_SWATCH;
	const ph = L.h;
	const data = new Uint8ClampedArray(pw * ph * 4);
	const known = new Uint8Array(fw * ph);
	let todo: number[] = [];
	let stained: number[] = [];
	const hairy = tone.bald ? PIC_SKIN : PIC_HAIR;
	apart(() => {
		for (let y = 0; y < ph; y++) {
			for (let x = 0; x < fw; x++) {
				const i = y * fw + x;
				const s = i * 4;
				const o = (y * pw + x) * 4;
				// (Not its soft edge, half nothing.)
				if (L.pic[s + 3]! >= 250) {
					data[o] = L.pic[s]!;
					data[o + 1] = L.pic[s + 1]!;
					data[o + 2] = L.pic[s + 2]!;
					// (As faces.js draws them: his hair over his head, his head over
					// his ears, his ears over the hair behind him.)
					data[o + 3] =
						L.band[i]! >= SOLID
							? PIC_CLOTH
							: L.hair[i]! >= SOLID ||
								  // (Bald under his hair grown out of him: its lines
								  // where it grows, not ink on his skin.)
								  (bald && (L.hairLine?.[i] ?? 0) >= SOLID / 2) ||
								  (L.hairBg[i]! >= SOLID &&
										L.head[i]! < SOLID &&
										L.ear[i]! < SOLID)
								? hairy
								: PIC_SKIN;
					// (Nor hair drawn see-through - see below.)
					if (
						bald &&
						data[o + 3] === PIC_SKIN &&
						[i, i - 1, i + 1, i - fw, i + fw].some((k) => L.hair[k]! > 0)
					) {
						stained.push(i);
					}
					known[i] = 1;
				} else {
					data[o + 3] = PIC_SKIN;
					todo.push(i);
				}
			}
		}
		// (HIS HAIR DRAWN SEE-THROUGH, HIS OWN GROWN OUT OF HIM: the shade of a buzz
		// cut down his brow, the soft edge of any - a stain on his skin past where
		// his hair grows. His skin there as it is beside it, from there in.)
		const stain = new Uint8Array(stained.length > 0 ? fw * ph : 0);
		for (const i of stained) {
			stain[i] = 1;
		}
		while (stained.length > 0) {
			const clean: number[] = [];
			const left: number[] = [];
			for (const i of stained) {
				const sum = [0, 0, 0];
				let n = 0;
				for (const k of [i - 1, i + 1, i - fw, i + fw]) {
					const o = Math.floor(k / fw) * pw * 4 + (k % fw) * 4;
					if (
						k >= 0 &&
						k < fw * ph &&
						stain[k] === 0 &&
						known[k] === 1 &&
						data[o + 3] === PIC_SKIN
					) {
						for (let e = 0; e < 3; e++) {
							sum[e]! += data[o + e]!;
						}
						n += 1;
					}
				}
				if (n === 0) {
					left.push(i);
					continue;
				}
				const o = Math.floor(i / fw) * pw * 4 + (i % fw) * 4;
				for (let e = 0; e < 3; e++) {
					data[o + e] = sum[e]! / n;
				}
				clean.push(i);
			}
			for (const i of clean) {
				stain[i] = 0;
			}
			if (clean.length === 0) {
				// (None of his skin beside it.)
				for (const i of left) {
					data.set(tone.skin, Math.floor(i / fw) * pw * 4 + (i % fw) * 4);
				}
				break;
			}
			stained = left;
		}

		for (let pass = 0; pass < 8 && todo.length > 0; pass++) {
			const got: number[] = [];
			const left: number[] = [];
			for (const at of todo) {
				const x = at % fw;
				const y = (at - x) / fw;
				let r = 0;
				let g = 0;
				let b = 0;
				let k = 0;
				// (What it is, as what it is carried from: hair over skin, cloth
				// over both.)
				let a = PIC_SKIN;
				for (let e = 0; e < 4; e++) {
					const xx = x + ROUND[e * 2]!;
					const yy = y + ROUND[e * 2 + 1]!;
					if (xx >= 0 && yy >= 0 && xx < fw && yy < ph && known[yy * fw + xx]) {
						const o = (yy * pw + xx) * 4;
						r += data[o]!;
						g += data[o + 1]!;
						b += data[o + 2]!;
						a = Math.min(a, data[o + 3]!);
						k++;
					}
				}
				if (k > 0) {
					got.push(at, r / k, g / k, b / k, a);
				} else {
					left.push(at);
				}
			}
			// (Not from one another in the same pass.)
			for (let k = 0; k < got.length; k += 5) {
				const at = got[k]!;
				const x = at % fw;
				const o = (((at - x) / fw) * pw + x) * 4;
				data[o] = got[k + 1]!;
				data[o + 1] = got[k + 2]!;
				data[o + 2] = got[k + 3]!;
				data[o + 3] = got[k + 4]!;
				known[at] = 1;
			}
			todo = left;
		}
	});
	// THE FINE OF HIS FACE, a pixel of his drawing at a time: the wings of
	// his nose, the creases where lines are drawn (see CREASE) - how steep
	// they are (see HeadDeep.bump); his face's hollows and creases darker
	// on the picture (over his head's own shape: the field's, carried
	// between its pixels), his nostrils dark.
	const fpx = 1 / L.scale;
	// (A number of the field between its pixels.)
	const atField = (f: ArrayLike<number>, X: number, Y: number) => {
		const fx = Math.min(w - 1, Math.max(0, (X - L.x0) * scale - 0.5));
		const fy = Math.min(h - 1, Math.max(0, (Y - L.y0) * scale - 0.5));
		const x0 = Math.floor(fx);
		const y0 = Math.floor(fy);
		const x1 = Math.min(w - 1, x0 + 1);
		const y1 = Math.min(h - 1, y0 + 1);
		const tx = fx - x0;
		const ty = fy - y0;
		return (
			(f[y0 * w + x0]! * (1 - tx) + f[y0 * w + x1]! * tx) * (1 - ty) +
			(f[y1 * w + x0]! * (1 - tx) + f[y1 * w + x1]! * tx) * ty
		);
	};
	const fine = fw * ph;
	const eyeZ = new Float32Array(fine);
	const eyeSeen = new Float32Array(fine);
	// (As faces.js draws them: his mouth over his beard.)
	if (!tone.drawn) {
		paintBrows(L, data, pw, eyeZ);
		paintBeard(L, data, pw, eyeZ);
		paintMouth(L, data, pw, eyeZ, tone.skin);
	} else if (shut && !face) {
		paintMouth(L, data, pw, eyeZ, tone.skin, shut);
	}
	const drawnEyes = tone.drawn
		? []
		: paintEyes(L, data, pw, eyeZ, eyeSeen, tone.skin);
	// (His eyeballs: each so big round, its iris where drawn on the front of
	// it, the front of his cornea as far forward as the furthest forward of
	// the outer half of his eye's opening - the half of it seen side on, not
	// tucked in by his nose - so all of his cornea is seen through it.)
	const eyes: HeadEye[] = drawnEyes.map((e) => {
		let front = -Infinity;
		for (let y = 0; y < ph; y++) {
			const Y = L.y0 + (y + 0.5) * fpx;
			for (let x = 0; x < fw; x++) {
				const X = L.x0 + (x + 0.5) * fpx;
				if (
					eyeSeen[y * fw + x]! >= 0.5 &&
					(X - e.X) * Math.sign(e.X - HEAD_MID.x) >= 0 &&
					Math.abs(X - e.X) <= e.wide &&
					Math.abs(Y - e.Y) <= e.wide
				) {
					front = Math.max(front, atField(zf, X, Y));
				}
			}
		}
		const r = Math.max(EYE.globe.wide * e.wide, EYE.globe.iris * e.iris);
		return {
			x: e.X - HEAD_MID.x,
			y: e.Y - HEAD_MID.y,
			z:
				(Number.isFinite(front) ? front : atField(zf, e.X, e.Y)) -
				corneaAhead(r, e.iris) * IRIS.deep,
			r,
			iris: e.iris,
		};
	});
	const detail = new Float32Array(fine);
	const dark = new Float32Array(fine);
	// (How much of his face it is: his bare skin, well in from his edge -
	// not where his ears or his hair meet his head.)
	const faceOf = new Float32Array(fine);
	const shadeOn = face ? new Float32Array(fine) : undefined;
	const lines = tone.drawn ? undefined : L.lines;
	// (The lines on his face, his skin creased there - see lineRelief.)
	const rel = cartoon ? lineRelief(tone.parts, kits, L) : undefined;
	// (Softer on a real man's face: it has its own folds under them.)
	const lined = face ? 0.6 : 1;
	const folds = rel ? new Float32Array(fine) : undefined;
	let creases: Float32Array | undefined;
	if (lines) {
		const m = new Float32Array(fine);
		for (let k = 0; k < fine; k++) {
			m[k] = lines[k]! / 255;
		}
		creases = softened(m, fw, ph, CREASE.soft * L.scale);
	}
	apart(() => {
		for (let y = 0; y < ph; y++) {
			const Y = L.y0 + (y + 0.5) * fpx;
			for (let x = 0; x < fw; x++) {
				const k = y * fw + x;
				// (His skin, where it shows: not under his hair.)
				const bare = (L.head[k]! / 255) * (1 - L.hair[k]! / 255);
				if (bare <= 0) {
					continue;
				}
				const X = L.x0 + (x + 0.5) * fpx;
				const inside = prof(atField(dHead, X, Y) / RISE);
				const nd0 = skip.has("nose")
					? { z: 0, dark: 0 }
					: noseDetailAt(X - HEAD_MID.x, Y, nose);
				const rk = cartoon ? CARTOON.relief : 1;
				const nd = { z: nd0.z * rk, dark: nd0.dark * Math.min(1, rk) };
				let z = nd.z + eyeZ[k]!;
				let d = nd.dark;
				if (creases) {
					const c = Math.min(1, creases[k]! * 2.2);
					z -= CREASE.deep * c;
					d = 1 - (1 - d) * (1 - CREASE.dark * c * inside);
				}
				if (rel && folds) {
					z += rel.z[k]! * lined;
					folds[k] = rel.d[k]! * inside * bare * lined;
				}
				if (face) {
					const p = face.at(X - rowOf(rowMid, Y), Y);
					z += p.z - atField(zf, X, Y);
					shadeOn![k] = p.shade * bare;
					const own = 1 + (complexion!(X, Y) - 1) * bare;
					const o = (y * pw + x) * 4;
					for (let c = 0; c < 3; c++) {
						data[o + c] = data[o + c]! * own;
					}
					// (No stubble on his lips: see PIC_LIP.)
					if (p.lip > 0 && data[o + 3] === PIC_SKIN) {
						data[o + 3] = Math.round(PIC_SKIN - (PIC_SKIN - PIC_LIP) * p.lip);
					}
					if (shut) {
						paintLip(L, data, pw, tone.skin, shut, k, X, Y, p.lip);
					}
				}
				detail[k] = z * inside * bare;
				dark[k] = d * bare;
				faceOf[k] = inside * bare * smooth((Y - HOLLOW.from) / HOLLOW.over);
			}
		}
	});
	// (None of it on a head only ever cast: no light so fine on it - see
	// HeadTone `castOnly`.)
	const flat = !!tone.castOnly && !!face;
	// (How steep his face's own shape is at each of the field's pixels,
	// across and down - carried between them, so it turns smoothly.)
	const zfx = new Float32Array(n);
	const zfy = new Float32Array(n);
	for (let y = 0; y < h && !flat; y++) {
		for (let x = 0; x < w; x++) {
			const i = y * w + x;
			const x0 = x > 0 ? i - 1 : i;
			const x1 = x + 1 < w ? i + 1 : i;
			const y0 = y > 0 ? i - w : i;
			const y1 = y + 1 < h ? i + w : i;
			zfx[i] = (zf[x1]! - zf[x0]!) / ((x1 - x0) * px || 1);
			zfy[i] = (zf[y1]! - zf[y0]!) / (((y1 - y0) / w) * px || 1);
		}
	}
	const bump = new Uint8Array(flat ? 0 : fine * 3);
	apart(() => {
		const solid = new Float32Array(fine);
		const facing = (v: number) => Math.round(128 + 127 * v);
		for (let y = 0; y < ph && !flat; y++) {
			const Y = L.y0 + (y + 0.5) * fpx;
			for (let x = 0; x < fw; x++) {
				const k = y * fw + x;
				const X = L.x0 + (x + 0.5) * fpx;
				solid[k] = atField(zf, X, Y) + detail[k]!;
				const sx =
					atField(zfx, X, Y) +
					(detail[x + 1 < fw ? k + 1 : k]! - detail[x > 0 ? k - 1 : k]!) /
						(2 * fpx);
				const sy =
					atField(zfy, X, Y) +
					(detail[y + 1 < ph ? k + fw : k]! - detail[y > 0 ? k - fw : k]!) /
						(2 * fpx);
				const l = Math.hypot(sx, sy, 1);
				bump[k * 3] = facing(-sx / l);
				bump[k * 3 + 1] = facing(-sy / l);
				bump[k * 3 + 2] = Math.round(255 * eyeSeen[k]!);
			}
		}
		// (Its hollows: how far in it is from the mean of it round there.)
		const round = face
			? solid
			: softened(solid, fw, ph, HOLLOW.round * L.scale);
		for (let y = 0; y < ph; y++) {
			for (let x = 0; x < fw; x++) {
				const k = y * fw + x;
				if (!known[k]) {
					continue;
				}
				const deep = Math.max(0, round[k]! - solid[k]!) * faceOf[k]!;
				const f =
					(1 - Math.min(HOLLOW.most, HOLLOW.dark * deep)) * (1 - dark[k]!);
				// (Down in a fold of his skin: the light kept out of it, what
				// gets in through his skin redder - see FOLD.)
				// (And what the rest of his face keeps the light off: his sockets
				// under his brow, his lip under his nose, his throat under his
				// chin - see manHead.ts.)
				const g =
					(folds ? 1 - folds[k]! : 1) *
					(shadeOn ? 1 - MAN_SHADE * shadeOn[k]! : 1);
				if (f < 1 || g < 1) {
					const o = (y * pw + x) * 4;
					data[o] = data[o]! * f * g ** FOLD.r;
					data[o + 1] = data[o + 1]! * f * g;
					data[o + 2] = data[o + 2]! * f * g ** FOLD.b;
				}
			}
		}
		// (The lines on his hair: shade in it, and on him under its edge - and
		// on the hair behind his head where it shows, not behind his head, his
		// ears or his hair.)
		// (Bald under his hair grown out of him: none drawn on him.)
		if (!bald && (L.hairLine || L.hairBgLine)) {
			const m = new Float32Array(fine);
			for (let k = 0; k < fine; k++) {
				const bg =
					((L.hairBgLine?.[k] ?? 0) / 255) *
					(1 - L.head[k]! / 255) *
					(1 - L.ear[k]! / 255) *
					(1 - L.hair[k]! / 255);
				m[k] = Math.max((L.hairLine?.[k] ?? 0) / 255, bg);
			}
			const shade = softened(m, fw, ph, HAIR_SHADE.soft * L.scale);
			for (let k = 0; k < fine; k++) {
				const c = Math.min(1, shade[k]! * 1.6);
				if (!known[k] || c < 0.01) {
					continue;
				}
				const f = 1 - HAIR_SHADE.dark * c;
				const o = (Math.floor(k / fw) * pw + (k % fw)) * 4;
				data[o] = data[o]! * f;
				data[o + 1] = data[o + 1]! * f;
				data[o + 2] = data[o + 2]! * f;
			}
		}
		// The back of his head: his hair down to his nape (none, bald), his
		// skin; and what he wears round his head going on round the back of it
		// - each row of it that reaches both sides of him.
		// (Down as far as the hair behind his head is drawn, if it is.)
		const nape = tone.long
			? NAPE.long
			: bgLow < 0
				? NAPE.short
				: Math.min(NAPE.long, Math.max(NAPE.short, L.y0 + (bgLow + 1) * px));
		// (Thin hair his hair over his skin; faded, more his skin.)
		const haircut = tone.cut ?? {};
		const mixed = (a: readonly number[], b: readonly number[], f: number) =>
			[0, 1, 2].map((e) => a[e]! + (b[e]! - a[e]!) * f);
		const hairAt =
			haircut.thin || haircut.crown
				? mixed(tone.skin, tone.hair, 0.6)
				: tone.hair;
		const faded = mixed(tone.skin, tone.hair, 0.3);
		// (Down to his nape, his hair - soft into his skin there.)
		apart(() => {
			const cutAt = (
				X: number,
				Y: number,
				low: number,
			): readonly number[] | undefined => {
				const dx = X - HEAD_MID.x;
				if (Y >= low) {
					return;
				}
				if (
					haircut.crown &&
					(dx / CROWN.rx) ** 2 + ((Y - CROWN.y) / CROWN.ry) ** 2 < 1
				) {
					return;
				}
				let f = 0;
				if (haircut.fade || haircut.strip) {
					const t = clamp01((Y - FADE.top) / Math.max(1, nape - FADE.top));
					f =
						t < 0.6
							? (FADE.mid * t) / 0.6
							: FADE.mid + ((FADE.low - FADE.mid) * (t - 0.6)) / 0.4;
				}
				if (haircut.strip) {
					f = Math.max(
						f,
						FADE.mid * clamp01((Math.abs(dx) - STRIP.half) / STRIP.soft),
					);
				}
				const c = f > 0 ? mixed(hairAt, faded, f) : hairAt;
				const soft = 1 - clamp01((low - Y) / NAPE.soft);
				return soft > 0 ? mixed(c, tone.skin, soft * soft) : c;
			};
			// (Bald on top: none of it over the top of his head, as drawn round his
			// outline there.)
			const baldAt = (X: number, Y: number) =>
				!!haircut.crown &&
				((X - HEAD_MID.x) / CROWN.rx) ** 2 + ((Y - CROWN.y) / CROWN.ry) ** 2 <
					1;
			const plainKnown = new Uint8Array(w * h);
			const drawn = (x: number, y: number) => {
				const s = ((y * 2 + 1) * fw + x * 2) * 4;
				return [L.pic[s]!, L.pic[s + 1]!, L.pic[s + 2]!] as const;
			};
			// (His beard round the side of his head, as drawn at his edge - a
			// sideburn on to his ear - soft at its edges, in its color.)
			let beardSoft: Float32Array | undefined;
			let beardC: readonly number[] = tone.hair;
			if (L.facialHair && L.beard) {
				const fh = L.facialHair;
				const m = new Float32Array(n);
				let r = 0;
				let g = 0;
				let b = 0;
				let c = 0;
				for (let y = 0; y < h; y++) {
					for (let x = 0; x < w; x++) {
						const i = y * 2 * fw + x * 2;
						m[y * w + x] =
							(fh[i]! + fh[i + 1]! + fh[i + fw]! + fh[i + fw + 1]!) / (4 * 255);
						if (fh[i]! >= 250) {
							r += L.beard[i * 4]!;
							g += L.beard[i * 4 + 1]!;
							b += L.beard[i * 4 + 2]!;
							c++;
						}
					}
				}
				if (c > 0) {
					beardSoft = softened(m, w, h, BEARD.soft * scale);
					beardC = [r / c, g / c, b / c];
				}
			}
			for (let y = 0; y < h; y++) {
				const Y = L.y0 + (y + 0.5) * px;
				let l = -1;
				let r = -1;
				for (let x = 0; x < w; x++) {
					if (all[y * w + x]) {
						if (l < 0) {
							l = x;
						}
						r = x;
					}
				}
				// (A row of it: across at least half of him there - not a stripe on
				// his glasses' arm.)
				let round: (readonly [number, number, number])[] | undefined;
				if (l >= 0) {
					let bl = -1;
					let br = -1;
					for (let x = l; x <= r; x++) {
						if (band[y * w + x]) {
							if (bl < 0) {
								bl = x;
							}
							br = x;
						}
					}
					if (bl >= 0 && br - bl >= BAND_ACROSS * (r - l) && br - bl >= 4) {
						round = [drawn(bl + 1, y), drawn(br - 1, y)];
					}
				}
				for (let x = 0; x < w; x++) {
					const k = y * w + x;
					const o = (y * pw + backAt + x) * 4;
					let c: readonly number[] = tone.skin;
					let a = PIC_SKIN;
					if (round) {
						const u = clamp01((x - l) / Math.max(1, r - l));
						c = [0, 1, 2].map(
							(e) => round[0]![e]! * (1 - u) + round[1]![e]! * u,
						);
						a = PIC_CLOTH;
					} else if (!tone.bald && !bald) {
						const X = L.x0 + (x + 0.5) * px;
						const side = clamp01(Math.abs(X - HEAD_MID.x) / NAPE.across);
						const on =
							vol[k] || !all[k]
								? cutAt(X, Y, nape - NAPE.dip * side * side)
								: undefined;
						if (on) {
							c = on;
							a = PIC_HAIR;
						}
					}
					data[o] = c[0]!;
					data[o + 1] = c[1]!;
					data[o + 2] = c[2]!;
					data[o + 3] = a;
					// THE SIDES OF HIS HEAD, under the back of it on the picture (see
					// plainAt): his skin, his hair - nothing drawn on them, no line of
					// his face drawn out down the side of his head as it turns away.
					const q = ((h + y) * pw + backAt + x) * 4;
					let pc: readonly number[] | undefined;
					let pa = PIC_SKIN;
					const Xs = L.x0 + (x + 0.5) * px;
					if (band[k]) {
						pc = drawn(x, y);
						pa = PIC_CLOTH;
					} else if (cartoon && CARTOON.sideHair > 0 && !tone.long && head[k]) {
						const on =
							tone.bald || bald ? undefined : cutAt(Xs, Y, CARTOON.sideHair);
						pc = on ?? tone.skin;
						pa = on ? hairy : PIC_SKIN;
					} else if (
						head[k] &&
						(!hairOn[k] || baldAt(L.x0 + (x + 0.5) * px, L.y0 + (y + 0.5) * px))
					) {
						pc = tone.skin;
					} else if (vol[k] && bald) {
						pc = tone.skin;
					} else if (vol[k]) {
						pc = tone.bald ? tone.hair : hairAt;
						pa = hairy;
					} else if (ear[k]) {
						pc = tone.skin;
					}
					// (A beard as it is on the side of a man's face: up to the top of
					// his sideburn by his ear, its top lower further forward on his
					// cheek - and soft where his face turns away, not cut off there.)
					const dIn = dHead[k]!;
					const top =
						SIDE_BEARD.top + SIDE_BEARD.drop * smooth(dIn / SIDE_BEARD.forward);
					const bs = band[k]
						? 0
						: (beardSoft?.[k] ?? 0) *
							(head[k]
								? smooth((Y - top) / SIDE_BEARD.soft + 0.5) *
									smooth(dIn / SIDE_BEARD.rim)
								: 1);
					if (bs > 0.02) {
						const bare = pc === undefined || pc === tone.skin;
						const under = pc ?? tone.skin;
						pc = [0, 1, 2].map(
							(e) => under[e]! + (beardC[e]! - under[e]!) * bs,
						);
						if (bare) {
							pa = Math.round(
								PIC_SKIN - (PIC_SKIN - PIC_BEARD) * Math.min(1, bs * 2),
							);
						} else if (bs > 0.5) {
							pa = PIC_HAIR;
						}
					}
					if (pc) {
						const g = shadeIn && head[k] ? 1 - MAN_SHADE * shadeIn[k]! : 1;
						const own =
							complexion && head[k] && pa === PIC_SKIN ? complexion(Xs, Y) : 1;
						data[q] = pc[0]! * g ** FOLD.r * own;
						data[q + 1] = pc[1]! * g * own;
						data[q + 2] = pc[2]! * g ** FOLD.b * own;
						data[q + 3] = pa;
						plainKnown[k] = 1;
					}
				}
			}
			// (And past his edge - and under what is drawn past it, a beard under
			// his chin, the arms of his glasses - the same carried out: his edge
			// is colored from just there.)
			plainOut(data, plainKnown, w, h, pw, backAt);
			sideSoftened(data, w, h, pw, backAt, px);
			// (Between the drawing and the rest, more of the drawing: nothing dark
			// beside either when the picture is drawn small.)
			for (let y = 0; y < ph; y++) {
				for (let x = fw; x < backAt; x++) {
					const o = (y * pw + x) * 4;
					const s = (y * pw + fw - 1) * 4;
					data[o] = data[s]!;
					data[o + 1] = data[s + 1]!;
					data[o + 2] = data[s + 2]!;
					data[o + 3] = data[s + 3]!;
				}
			}
			// (His ears' color: his skin, darker down it.)
			for (let y = 0; y < ph; y++) {
				const f = 1 - (EAR3D.shade * y) / Math.max(1, ph - 1);
				for (let x = pw - EAR_SWATCH; x < pw; x++) {
					const o = (y * pw + x) * 4;
					data[o] = tone.skin[0] * f;
					data[o + 1] = tone.skin[1] * f;
					data[o + 2] = tone.skin[2] * f;
					data[o + 3] = PIC_SKIN;
				}
			}
			// (Bald under his hair grown out of him: his scalp under his hair as
			// drawn - his skin carried in from just past it, as faces.js shades it
			// there - and how faded his hair is there kept in its place in the
			// picture's fourth number instead - see GROWN_FADE.)
			if (bald) {
				const near = new Int32Array(fine).fill(-1);
				const lum = (o: number) =>
					data[o]! * 0.3 + data[o + 1]! * 0.59 + data[o + 2]! * 0.11;
				const skinLum =
					tone.skin[0] * 0.3 + tone.skin[1] * 0.59 + tone.skin[2] * 0.11;
				for (let k = 0; k < fine; k++) {
					const o = (Math.floor(k / fw) * pw + (k % fw)) * 4;
					if (
						known[k] &&
						data[o + 3] === PIC_SKIN &&
						L.head[k]! >= SOLID &&
						lum(o) > skinLum * 0.6
					) {
						near[k] = k;
					}
				}
				const far2 = (k: number, j: number) => {
					const dx = (k % fw) - (j % fw);
					const dy = Math.floor(k / fw) - Math.floor(j / fw);
					return dx * dx + dy * dy;
				};
				const take = (k: number, n: number) => {
					const j = near[n]!;
					if (j >= 0 && (near[k]! < 0 || far2(k, j) < far2(k, near[k]!))) {
						near[k] = j;
					}
				};
				for (let y = 0; y < ph; y++) {
					for (let x = 0; x < fw; x++) {
						const k = y * fw + x;
						if (x > 0) {
							take(k, k - 1);
						}
						if (y > 0) {
							take(k, k - fw);
							if (x > 0) {
								take(k, k - fw - 1);
							}
							if (x + 1 < fw) {
								take(k, k - fw + 1);
							}
						}
					}
				}
				for (let y = ph - 1; y >= 0; y--) {
					for (let x = fw - 1; x >= 0; x--) {
						const k = y * fw + x;
						if (x + 1 < fw) {
							take(k, k + 1);
						}
						if (y + 1 < ph) {
							take(k, k + fw);
							if (x + 1 < fw) {
								take(k, k + fw + 1);
							}
							if (x > 0) {
								take(k, k + fw - 1);
							}
						}
					}
				}
				const hs = [0, 1, 2].map((c) => tone.hair[c]! - tone.skin[c]!);
				const hk = hs[0]! ** 2 + hs[1]! ** 2 + hs[2]! ** 2;
				const faded = !!tone.grow?.fade && hk > 0.006 * 255 * 255;
				// (His hairline a zone - see hairGrown.ts ZONE: how far each pixel
				// of his skin is from his hair as drawn, and how far in or out it
				// comes there.)
				const hairAt = new Uint8Array(fine);
				for (let k = 0; k < fine; k++) {
					hairAt[k] =
						data[(Math.floor(k / fw) * pw + (k % fw)) * 4 + 3] === hairy
							? 0
							: 1;
				}
				const toHair = distances(hairAt, fw, ph);
				// (Only along the edge of so much of his hair - not a lock of it
				// drawn down his face, thin.)
				const deep = new Uint8Array(fine);
				for (let k = 0; k < fine; k++) {
					deep[k] =
						!hairAt[k] &&
						near[k]! >= 0 &&
						Math.sqrt(far2(k, near[k]!)) * fpx >= ZONE.deep
							? 0
							: 1;
				}
				const toDeep = distances(deep, fw, ph);
				const out = ZONE.out * (cutOf(tone.grow?.id)?.ends ? ZONE.ends : 1);
				const uneven = (k: number) => {
					const u = ((k % fw) * fpx) / ZONE.every;
					const v = (Math.floor(k / fw) * fpx) / ZONE.every;
					const x0 = Math.floor(u);
					const y0 = Math.floor(v);
					const tx = smooth(u - x0);
					const ty = smooth(v - y0);
					const at = (x: number, y: number) => {
						let r = Math.imul(x * 374761393 + y * 668265263, 1274126177);
						r ^= r >>> 15;
						return ((Math.imul(r, 2246822519) >>> 0) % 1000) / 999;
					};
					const n =
						(at(x0, y0) * (1 - tx) + at(x0 + 1, y0) * tx) * (1 - ty) +
						(at(x0, y0 + 1) * (1 - tx) + at(x0 + 1, y0 + 1) * tx) * ty;
					return 1 + ZONE.uneven * (n - 0.5) * 2;
				};
				for (let k = 0; k < fine; k++) {
					const o = (Math.floor(k / fw) * pw + (k % fw)) * 4;
					const along = toDeep[k]! * fpx;
					if (near[k] === k) {
						// (His skin: single hairs past his hairline.)
						const t =
							along > ZONE.deep + out
								? 1
								: (toHair[k]! * fpx) / (out * uneven(k + 7));
						if (t < 1) {
							data[o + 3] = grownPic(ZONE.most * (1 - t) ** 1.2, false);
						}
						continue;
					}
					if (data[o + 3] !== hairy || near[k]! < 0) {
						continue;
					}
					let f = 1;
					if (
						faded &&
						Math.max(data[o]!, data[o + 1]!, data[o + 2]!) > 0.1 * 255
					) {
						let d = 0;
						for (let c = 0; c < 3; c++) {
							d += (data[o + c]! - tone.skin[c]!) * hs[c]!;
						}
						f = clamp01(d / hk);
					}
					const j = near[k]!;
					const q = (Math.floor(j / fw) * pw + (j % fw)) * 4;
					// (His hair thinning out toward his hairline.)
					const zone =
						along > ZONE.deep + 1
							? ZONE.lock
							: ZONE.edge +
								(1 - ZONE.edge) *
									smooth((Math.sqrt(far2(k, j)) * fpx) / (ZONE.in * uneven(k)));
					data[o] = data[q]!;
					data[o + 1] = data[q + 1]!;
					data[o + 2] = data[q + 2]!;
					data[o + 3] = grownPic(
						picGrown(
							GROWN_FADE[0] + Math.round((GROWN_FADE[1] - GROWN_FADE[0]) * f),
						) * zone,
						f < 0.999,
					);
				}
			}
		});
	});
	let silSd: Float32Array | undefined;
	if (sil) {
		// (Its outline's outside, over the gaps between its tufts - a
		// picked-out afro's: its shape, not its hairs - see hairMass.ts.)
		const close = (cutOf(tone.grow?.id)?.shape === "round" ? 26 : 6) * scale;
		const gap = distances(
			sil.map((v) => 1 - v),
			w,
			h,
		);
		const fat = gap.map((d) => (d <= close ? 1 : 0));
		const thin = distances(fat, w, h);
		for (let k = 0; k < n; k++) {
			sil[k] = thin[k]! > close ? 1 : sil[k]!;
		}
		const inS = units(distances(sil, w, h));
		const outS = units(
			distances(
				sil.map((v) => 1 - v),
				w,
				h,
			),
		);
		silSd = softened(
			inS.map((d, k) => (d > 0 ? d : -outS[k]!)),
			w,
			h,
			1.5 * scale,
		);
	}
	// HIS EYES, REAL ONES, on a head built round his drawing (see
	// faceReal.ts): each a man's as faces.js draws it, his eyeball in his
	// face's own shape where his iris is, out of it so much - his face set
	// back behind his eye and its lids (so his head's coarser mesh never
	// shows through them), its shape as it was kept for the rest of his
	// parts to stand on.
	const real = realEyes.map((e) => ({
		e,
		b: eyeSolidOf(e, (X, Y) => atField(zf, X, Y), !!face),
	}));
	let zface: Float32Array | undefined;
	if (real.length > 0) {
		zface = zf.slice();
		for (const { e, b } of real) {
			const u = eyeUnderOf(e, b);
			const xa = Math.max(0, Math.floor((u.x0 - L.x0) * scale));
			const xb = Math.min(w - 1, Math.ceil((u.x1 - L.x0) * scale));
			const ya = Math.max(0, Math.floor((u.y0 - L.y0) * scale));
			const yb = Math.min(h - 1, Math.ceil((u.y1 - L.y0) * scale));
			for (let y = ya; y <= yb; y++) {
				const Y = L.y0 + (y + 0.5) * px;
				for (let x = xa; x <= xb; x++) {
					const k = y * w + x;
					const z = u.at(L.x0 + (x + 0.5) * px, Y, zface[k]!);
					if (z !== undefined && z < zf[k]!) {
						zf[k] = z;
					}
				}
			}
		}
	}
	return {
		w,
		h,
		x0: L.x0,
		y0: L.y0,
		scale,
		all,
		zf,
		zb,
		zm,
		jawZ: face ? Float32Array.from(shapes, (sh) => sh.side) : undefined,
		sdf,
		gx,
		gy,
		soft,
		ears: earsOf(L, tone.ear),
		earKit: face && kits?.ear,
		pic: { w: pw, h: ph, data },
		bump: { w: fw, h: ph, data: bump },
		eyes:
			real.length > 0
				? real.map(({ b }) => ({
						x: b.c[0],
						y: b.c[1],
						z: b.c[2],
						r: b.r,
						iris: b.iris,
						...(tone.iris && { c: tone.iris }),
					}))
				: eyes,
		...(real.length > 0 && { real, zface }),
		...(shut && {
			rig: rigOf(shut, real, L, zface ?? zf, atField, [
				L.scale / pw,
				L.scale / ph,
			]),
		}),
		// (His brows real hair, on a head built round his drawing - not on
		// his picture: see faceLayers.ts.)
		...(cartoon &&
			L.brows && {
				brows: {
					color: L.browColor ?? tone.hair,
					mask: {
						w: L.w,
						h: L.h,
						x0: L.x0,
						y0: L.y0,
						scale: L.scale,
						a: L.brows,
					},
				},
			}),
		picScale: L.scale,
		backAt,
		beardTop,
		stubble: tone.parts?.woman
			? undefined
			: stubbleOf(tone, {
					foot: noseFoot - HEAD_MID.y,
					mouth: low.mouth - HEAD_MID.y,
					chin: low.chin - HEAD_MID.y,
				}),
		parts: placed,
		...(grown && {
			beard: shut
				? {
						...grown,
						lip: {
							x: shut.at.x,
							y: shut.at.y,
							half: shut.half,
							tilt: shut.at.tilt,
							bow: shut.at.bow,
						},
					}
				: grown,
		}),
		...(bald && silSd && { grow: tone.grow!, sil: silSd }),
	};
};

// (His mesh's rows closer together over the top of him - see mesh: so far
// down him, faces.js units, so much closer at his very top.)
const CROWN_ROWS = { over: 100, k: 0.65 };
const anyIn = (a: Uint8Array, from: number, n: number) => {
	for (let i = from; i < from + n; i++) {
		if (a[i]) {
			return true;
		}
	}
	return false;
};

// A MESH OF HIM: a point each corner of a grid of cells laid over the
// drawing, a face each cell that is his - once for the front of him, once
// for the back, meeting round his edge (the corners there moved onto it:
// left where the grid has them, each a little in or out of it by its own
// amount, they are a ripple down the side of his head).
const mesh = (F: Field, cell: number, lod = 0): HeadMesh => {
	const { w, h, scale, all, zf, zb, zm, sdf, gx, gy, soft } = F;
	const { pic, picScale, backAt } = F;
	// (His face facing as its own shape does, not as where it is set back
	// behind his eyes - see Field `zface`: seen small, lit by his mesh's
	// own facing, no ring round them.)
	const face = F.zface ?? zf;
	const px = 1 / scale;
	const cols = Math.ceil((w * px) / cell);
	const rows = Math.ceil((h * px) / cell);
	// (A number of the field where a point is, between its pixels.)
	const at = (f: ArrayLike<number>, X: number, Y: number) => {
		const fx = Math.min(w - 1, Math.max(0, (X - F.x0) * scale - 0.5));
		const fy = Math.min(h - 1, Math.max(0, (Y - F.y0) * scale - 0.5));
		const x0 = Math.floor(fx);
		const y0 = Math.floor(fy);
		const x1 = Math.min(w - 1, x0 + 1);
		const y1 = Math.min(h - 1, y0 + 1);
		const tx = fx - x0;
		const ty = fy - y0;
		return (
			(f[y0 * w + x0]! * (1 - tx) + f[y0 * w + x1]! * tx) * (1 - ty) +
			(f[y1 * w + x0]! * (1 - tx) + f[y1 * w + x1]! * tx) * ty
		);
	};
	// (A point by his head's outline right onto it: the shape of him is whole
	// pixels, 2 mm of him each, and laid by that alone the edge of his jaw
	// is notched all along. Left where it is by any other edge of him - his
	// hair's.)
	const onto = (X: number, Y: number): [number, number] => {
		let x = X;
		let y = Y;
		for (let k = 0; k < 3; k++) {
			const dx = (at(soft, x + px, y) - at(soft, x - px, y)) / 2;
			const dy = (at(soft, x, y + px) - at(soft, x, y - px)) / 2;
			const g = dx * dx + dy * dy;
			if (g < 0.01) {
				return [X, Y];
			}
			const by = ((at(soft, x, y) - 0.5) / g) * px;
			x -= dx * by;
			y -= dy * by;
			if (Math.hypot(x - X, y - Y) > px * ONTO) {
				return [X, Y];
			}
		}
		return [x, y];
	};
	// (Its rows closer together over the top of him, where he is all but flat -
	// every row the same tall, his crown came to a point - and further apart
	// a little way down: as many of them all told.)
	let topRow = 0;
	while (topRow < h && !anyIn(all, topRow * w, w)) {
		topRow++;
	}
	const top = (topRow * px) / cell;
	const over = CROWN_ROWS.over / cell;
	const rowY = (v: number) => {
		const t = v - top;
		const u = t / over;
		return (
			F.y0 + cell * (u <= 0 || u >= 1 ? v : v - CROWN_ROWS.k * t * (1 - u) ** 2)
		);
	};
	const inside = new Uint8Array(cols * rows);
	for (let cy = 0; cy < rows; cy++) {
		for (let cx = 0; cx < cols; cx++) {
			let k = 0;
			for (let j = 0; j < 4; j++) {
				for (let i = 0; i < 4; i++) {
					const x = Math.floor((cx + (i + 0.5) / 4) * cell * scale);
					const y = Math.floor((rowY(cy + (j + 0.5) / 4) - F.y0) * scale);
					if (x < w && y < h && all[y * w + x]) {
						k++;
					}
				}
			}
			inside[cy * cols + cx] = k > 8 ? 1 : 0;
		}
	}
	const isIn = (cx: number, cy: number) =>
		cx >= 0 &&
		cy >= 0 &&
		cx < cols &&
		cy < rows &&
		inside[cy * cols + cx] === 1;
	// (A corner: one of his if a cell round it is; at his edge if one is
	// not - or if it is outside him all the same, in a nick in his outline
	// finer than the cells: the front of him and the back of him would
	// both lie flat there, one on the other.)
	const nw = cols + 1;
	const index = new Int32Array(nw * (rows + 1)).fill(-1);
	const nodes: { x: number; y: number; edge: boolean }[] = [];
	for (let ny = 0; ny <= rows; ny++) {
		for (let nx = 0; nx <= cols; nx++) {
			const k =
				Number(isIn(nx - 1, ny - 1)) +
				Number(isIn(nx, ny - 1)) +
				Number(isIn(nx - 1, ny)) +
				Number(isIn(nx, ny));
			if (k > 0) {
				index[ny * nw + nx] = nodes.length;
				const x = F.x0 + nx * cell;
				const y = rowY(ny);
				nodes.push({ x, y, edge: k < 4 || at(sdf, x, y) <= 0 });
			}
		}
	}
	const n = nodes.length;
	const points = new Float32Array(n * 2 * HEAD_POINT);
	const fu = (X: number) => ((X - F.x0) * picScale) / pic.w;
	const fv = (Y: number) => ((Y - F.y0) * picScale) / pic.h;
	const bu = (X: number) => (backAt + (X - F.x0) * scale) / pic.w;
	const bv = (Y: number) => ((Y - F.y0) * scale) / pic.h;
	for (let i = 0; i < n; i++) {
		const nd = nodes[i]!;
		let { x, y } = nd;
		let ix = at(gx, x, y);
		let iy = at(gy, x, y);
		const il = Math.hypot(ix, iy) || 1;
		ix /= il;
		iy /= il;
		let d = at(sdf, x, y);
		if (nd.edge) {
			x -= ix * d;
			y -= iy * d;
			d = 0;
			[x, y] = onto(x, y);
		}
		// (Its color from a little way in from his edge - and the back of
		// his head's, at his edge, from the same place.)
		const inBy = Math.max(0, COLOR_IN - d);
		const rimBy = COLOR_IN - d;
		const t = clamp01(d / BACK_IN);
		for (let side = 0; side < 2; side++) {
			const o = (i + side * n) * HEAD_POINT;
			points[o] = x - HEAD_MID.x;
			points[o + 1] = y - HEAD_MID.y;
			// (His face's own shape first - see `face` - for which way it
			// faces.)
			points[o + 2] = at(nd.edge ? zm : side ? zb : face, x, y);
			points[o + 6] = fu(x + ix * (side ? rimBy : inBy));
			points[o + 7] = fv(y + iy * (side ? rimBy : inBy));
			points[o + 8] = bu(x);
			points[o + 9] = bv(y);
			// (The back of him 1 and more - how much of the back of his
			// head's picture over that - so that his beard can be left off
			// it: see PIC_BEARD.)
			points[o + 10] = side ? 1 + t * t * (3 - 2 * t) : 0;
		}
	}
	const idx: number[] = [];
	const P = (i: number, k: number) => points[i * HEAD_POINT + k]!;
	const tri = (a: number, b: number, c: number) => {
		idx.push(a, b, c);
		const ux = P(b, 0) - P(a, 0);
		const uy = P(b, 1) - P(a, 1);
		const uz = P(b, 2) - P(a, 2);
		const vx = P(c, 0) - P(a, 0);
		const vy = P(c, 1) - P(a, 1);
		const vz = P(c, 2) - P(a, 2);
		const nx = uy * vz - uz * vy;
		const ny = uz * vx - ux * vz;
		const nz = ux * vy - uy * vx;
		for (const p of [a, b, c]) {
			points[p * HEAD_POINT + 3]! += nx;
			points[p * HEAD_POINT + 4]! += ny;
			points[p * HEAD_POINT + 5]! += nz;
		}
	};
	const far2 = (a: number, b: number) =>
		(P(a, 0) - P(b, 0)) ** 2 +
		(P(a, 1) - P(b, 1)) ** 2 +
		(P(a, 2) - P(b, 2)) ** 2;
	for (let cy = 0; cy < rows; cy++) {
		for (let cx = 0; cx < cols; cx++) {
			if (!isIn(cx, cy)) {
				continue;
			}
			const a0 = index[cy * nw + cx]!;
			const b0 = index[cy * nw + cx + 1]!;
			const c0 = index[(cy + 1) * nw + cx + 1]!;
			const d0 = index[(cy + 1) * nw + cx]!;
			// (A cell all of it at his edge - an ear, a lock of his hair - is
			// a sheet: drawn once, seen from both sides.)
			const sheet =
				nodes[a0]!.edge &&
				nodes[b0]!.edge &&
				nodes[c0]!.edge &&
				nodes[d0]!.edge;
			// (Split from its one point in from his edge, where it has but one:
			// the other way left three points of his edge a flat piece on its
			// own, front and back of it the same, the outer of them facing any
			// way - bright spots down the side of his jaw. Else across its
			// shorter way.)
			const inner = [a0, b0, c0, d0].filter((i) => !nodes[i]!.edge);
			const ac =
				inner.length === 1 ? inner[0] === a0 || inner[0] === c0 : undefined;
			for (let side = 0; side < (sheet ? 1 : 2); side++) {
				const a = a0 + side * n;
				const b = b0 + side * n;
				const c = c0 + side * n;
				const d = d0 + side * n;
				// (The back of him the other way round, facing back.)
				if (ac ?? far2(a, c) <= far2(b, d)) {
					if (side === 0) {
						tri(a, b, c);
						tri(a, c, d);
					} else {
						tri(c, b, a);
						tri(d, c, a);
					}
				} else if (side === 0) {
					tri(a, b, d);
					tri(b, c, d);
				} else {
					tri(d, b, a);
					tri(d, c, b);
				}
			}
		}
	}
	// Which way each point faces: as the faces round it do - round his edge,
	// the front of him and the back of him as one.
	for (let i = 0; i < n; i++) {
		const f = i * HEAD_POINT;
		const b = (i + n) * HEAD_POINT;
		if (nodes[i]!.edge) {
			const sx = points[f + 3]! + points[b + 3]!;
			const sy = points[f + 4]! + points[b + 4]!;
			const sz = points[f + 5]! + points[b + 5]!;
			if (Math.hypot(sx, sy, sz) > 1e-9) {
				points[f + 3] = points[b + 3] = sx;
				points[f + 4] = points[b + 4] = sy;
				points[f + 5] = points[b + 5] = sz;
			}
		}
		for (const o of [f, b]) {
			const l = Math.hypot(points[o + 3]!, points[o + 4]!, points[o + 5]!);
			if (l > 0) {
				points[o + 3]! /= l;
				points[o + 4]! /= l;
				points[o + 5]! /= l;
			} else {
				points[o + 5] = o === f ? 1 : -1;
			}
		}
	}
	// (Down the sides of his head - where his edge ripples - which way each
	// point faces, as its neighbors do too: no stripes of light across it.
	// His face and the back of his head as they are.)
	for (let pass = 0; pass < SIDE_SMOOTH; pass++) {
		const was = points.slice();
		for (let ny = 0; ny <= rows; ny++) {
			for (let nx = 0; nx <= cols; nx++) {
				const i = index[ny * nw + nx]!;
				if (i < 0) {
					continue;
				}
				const edge = nodes[i]!.edge;
				for (let side = 0; side < (edge ? 1 : 2); side++) {
					const o = (i + side * n) * HEAD_POINT;
					const k = 1 - smooth((Math.abs(was[o + 5]!) - 0.45) / 0.4);
					if (k <= 0) {
						continue;
					}
					let sx = was[o + 3]!;
					let sy = was[o + 4]!;
					let sz = was[o + 5]!;
					for (let r = 0; r < 4; r++) {
						const j = index[(ny + ROUND[r * 2 + 1]!) * nw + nx + ROUND[r * 2]!];
						if (
							j === undefined ||
							j < 0 ||
							nx + ROUND[r * 2]! < 0 ||
							nx + ROUND[r * 2]! > cols
						) {
							continue;
						}
						for (const t of edge ? [0, 1] : [side]) {
							const q = (j + t * n) * HEAD_POINT;
							sx += was[q + 3]!;
							sy += was[q + 4]!;
							sz += was[q + 5]!;
						}
					}
					const l = Math.hypot(sx, sy, sz) || 1;
					let mx = was[o + 3]! + (sx / l - was[o + 3]!) * k;
					let my = was[o + 4]! + (sy / l - was[o + 4]!) * k;
					let mz = was[o + 5]! + (sz / l - was[o + 5]!) * k;
					const m = Math.hypot(mx, my, mz) || 1;
					mx /= m;
					my /= m;
					mz /= m;
					for (const t of edge ? [0, 1] : [side]) {
						const q = (i + t * n) * HEAD_POINT;
						points[q + 3] = mx;
						points[q + 4] = my;
						points[q + 5] = mz;
					}
				}
			}
		}
	}
	// (Then where it is: set back behind his eyes.)
	if (F.zface) {
		for (let i = 0; i < n; i++) {
			const nd = nodes[i]!;
			if (nd.edge) {
				continue;
			}
			const o = i * HEAD_POINT;
			const x = points[o]! + HEAD_MID.x;
			const y = points[o + 1]! + HEAD_MID.y;
			points[o + 2] = at(zf, x, y);
		}
	}
	return {
		cell,
		points,
		idx: new Uint16Array(idx),
		ears: withEyes(withParts(earMeshes(F, lod), F, lod), F, lod),
	};
};

// HIS FACE'S PARTS, OBJECTS OF THEIR OWN (a drawn head's - see
// faceParts.ts): each of his - his nose... - put where faces.js puts it,
// with faces.js's own transform for it (moved, turned, sized, mirrored -
// so much deeper as it is bigger), standing out of his face's own shape
// there (its foot sunk a little into it, so much more for a coarser mesh
// of his face) and lit as it faces on his face's slope; colored as its
// kit has it (see gpu/heads3d.ts PART_BACK). Drawn with his ears.
export const PART3D = {
	sink: [0.9, 1.6, 2.6, 4.3],
	// (So high over its sunk foot it turns from the face's way to its own.)
	foot: 2.5,
	// (A point of a part - see gpu/heads3d.ts.)
	back: -0.6,
	// (A point of a real eye's lid - a part's all the same, but moving as
	// his lids do: see faceRig.ts.)
	lid: -0.65,
	// (A point of a real eye's eyeball - see faceReal.ts eyeMesh: told
	// from his lids' by what all of each of its faces' points are, never
	// read off between them.)
	ball: -0.8,
};
type PlacedPart = {
	lods: PartLod[];
	q: number;
	m: Affine;
	// (How much deeper it is than as drawn, if not as much as it is taller.)
	k?: number;
	pins?: readonly [number, number, number];
	paint: number;
	face: boolean;
	replaces: readonly string[];
};
const placeParts = (
	parts: FaceParts | undefined,
	kits: PartKits | undefined,
): PlacedPart[] => {
	const out: PlacedPart[] = [];
	if (!parts || !kits) {
		return out;
	}
	for (const f of parts.features) {
		const kit = kits[f.part];
		const one = kit?.ids[f.id];
		if (!kit || !one || one.lods.length === 0 || kit.rest === "ear") {
			continue;
		}
		for (const m of partPlacements(f, one.bbox, parts)) {
			out.push({
				lods: one.lods,
				...(one.pins && { pins: one.pins }),
				q: kit.q,
				m,
				paint: kit.paint === "drawn" ? 1 : 0,
				face: kit.rest !== "free",
				replaces: kit.replaces,
			});
		}
	}
	return out;
};
// (A line laid out as a man's face is - see laidOf - looked for so far round
// where it is drawn, faces.js units.)
const LAID_ABOUT = 40;
// THE LINES ON HIS FACE, his skin's own relief (see faceParts.ts
// PartRelief): each where faces.js draws it (turned, sized, mirrored as
// it is), so much higher (and deeper) as it is drawn bigger; added up a pixel of his
// drawing at a time - how high his skin is over his face's own shape
// there, how shaded down in a fold of it.
const lineRelief = (
	parts: FaceParts | undefined,
	kits: PartKits | undefined,
	L: Pick<HeadLayers, "w" | "h" | "x0" | "y0" | "scale" | "laid">,
): { z: Float32Array; d: Float32Array } | undefined => {
	if (!parts || !kits) {
		return;
	}
	let z: Float32Array | undefined;
	let d: Float32Array | undefined;
	const fpx = 1 / L.scale;
	for (const f of parts.features) {
		const one = kits[f.part]?.ids[f.id];
		const r: PartRelief | undefined = one?.relief;
		if (!one || !r) {
			continue;
		}
		z ??= new Float32Array(L.w * L.h);
		d ??= new Float32Array(L.w * L.h);
		for (const [a, b, c, dd, e, ff] of partPlacements(f, one.bbox, parts)) {
			const det = a * dd - b * c;
			if (Math.abs(det) < 1e-9) {
				continue;
			}
			const k = Math.hypot(c, dd);
			// (Its box where it is on him.)
			const xs: number[] = [];
			const ys: number[] = [];
			for (const [u, v] of [
				[r.x0, r.y0],
				[r.x0 + r.w * r.res, r.y0],
				[r.x0, r.y0 + r.h * r.res],
				[r.x0 + r.w * r.res, r.y0 + r.h * r.res],
			] as const) {
				xs.push(a * u + c * v + e);
				ys.push(b * u + dd * v + ff);
			}
			// (Laid out as a man is, a little off where it is drawn: looked for
			// so far round it.)
			const { laid } = L;
			const about = laid ? LAID_ABOUT : 0;
			const px0 = Math.max(
				0,
				Math.floor((Math.min(...xs) - about - L.x0) * L.scale),
			);
			const px1 = Math.min(
				L.w - 1,
				Math.ceil((Math.max(...xs) + about - L.x0) * L.scale),
			);
			const py0 = Math.max(
				0,
				Math.floor((Math.min(...ys) - about - L.y0) * L.scale),
			);
			const py1 = Math.min(
				L.h - 1,
				Math.ceil((Math.max(...ys) + about - L.y0) * L.scale),
			);
			const lo = r.lo * k;
			const step = ((r.top - r.lo) * k) / 255;
			for (let y = py0; y <= py1; y++) {
				const Yh = L.y0 + (y + 0.5) * fpx;
				const Y = (laid ? laid.y(Yh) : Yh) - ff;
				for (let x = px0; x <= px1; x++) {
					const Xh = L.x0 + (x + 0.5) * fpx;
					const X = (laid ? HEAD_MID.x + laid.x(Xh - HEAD_MID.x, Yh) : Xh) - e;
					// (Back into the drawing's own coordinates.)
					const u = ((dd * X - c * Y) / det - r.x0) / r.res;
					const v = ((-b * X + a * Y) / det - r.y0) / r.res;
					if (u < 0 || v < 0 || u > r.w - 1 || v > r.h - 1) {
						continue;
					}
					const i0 = Math.floor(u);
					const j0 = Math.floor(v);
					const i1 = Math.min(r.w - 1, i0 + 1);
					const j1 = Math.min(r.h - 1, j0 + 1);
					const tu = u - i0;
					const tv = v - j0;
					const at = (g: Uint8Array) =>
						(g[j0 * r.w + i0]! * (1 - tu) + g[j0 * r.w + i1]! * tu) * (1 - tv) +
						(g[j1 * r.w + i0]! * (1 - tu) + g[j1 * r.w + i1]! * tu) * tv;
					const kk = y * L.w + x;
					z[kk]! += lo + at(r.z) * step;
					d[kk] = 1 - (1 - d[kk]!) * (1 - at(r.d) / 255);
				}
			}
		}
	}
	return z && d ? { z, d } : undefined;
};
const fieldAt = (F: Field, f: ArrayLike<number>, X: number, Y: number) => {
	const { w, h, scale } = F;
	const fx = Math.min(w - 1, Math.max(0, (X - F.x0) * scale - 0.5));
	const fy = Math.min(h - 1, Math.max(0, (Y - F.y0) * scale - 0.5));
	const x0 = Math.floor(fx);
	const y0 = Math.floor(fy);
	const x1 = Math.min(w - 1, x0 + 1);
	const y1 = Math.min(h - 1, y0 + 1);
	const tx = fx - x0;
	const ty = fy - y0;
	return (
		(f[y0 * w + x0]! * (1 - tx) + f[y0 * w + x1]! * tx) * (1 - ty) +
		(f[y1 * w + x0]! * (1 - tx) + f[y1 * w + x1]! * tx) * ty
	);
};
const withParts = (
	ears: HeadMesh["ears"],
	F: Field,
	lod: number,
): HeadMesh["ears"] => {
	const placed = (F.parts ?? []).flatMap((p) => {
		const m = p.lods[Math.min(lod, p.lods.length - 1)];
		return m ? [{ p, m }] : [];
	});
	if (placed.length === 0) {
		return ears;
	}
	let nv = 0;
	let ni = 0;
	for (const { m } of placed) {
		nv += m.shade.length;
		ni += m.idx.length;
	}
	let first = ears.points.length / HEAD_POINT;
	if (first + nv > 65535) {
		return ears;
	}
	const points = new Float32Array(ears.points.length + nv * HEAD_POINT);
	points.set(ears.points);
	const idx = new Uint16Array(ears.idx.length + ni);
	idx.set(ears.idx);
	let at = ears.idx.length;
	const sink = PART3D.sink[Math.min(lod, PART3D.sink.length - 1)]!;
	const { pic, picScale } = F;
	// (His face's own shape - not set back behind his eyes.)
	const face = F.zface ?? F.zf;
	for (const { p, m } of placed) {
		const [a, b, c, d, e, f] = p.m;
		const det = a * d - b * c;
		// (So much deeper as it is bigger - as tall: not as faces.js makes
		// it wider on a fat face, his head no deeper for it.)
		const k = p.k ?? Math.hypot(c, d);
		const q = 1 / p.q;
		const n = m.shade.length;
		for (let i = 0; i < n; i++) {
			const x = m.pos[i * 3]! * q;
			const y = m.pos[i * 3 + 1]! * q;
			const X = a * x + c * y + e;
			const Y = b * x + d * y + f;
			const h = k * m.pos[i * 3 + 2]! * q;
			// (Which way it faces, through the same transform: its inverse,
			// turned over.)
			const ux = m.nor[i * 3]! / 127;
			const uy = m.nor[i * 3 + 1]! / 127;
			let nx = (d * ux - b * uy) / det;
			let ny = (-c * ux + a * uy) / det;
			let nz = m.nor[i * 3 + 2]! / 127 / k;
			let z = h;
			if (p.face) {
				z += fieldAt(F, face, X, Y) - sink;
				// (On his face's slope there, across and down.)
				const fx =
					(fieldAt(F, face, X + 1, Y) - fieldAt(F, face, X - 1, Y)) / 2;
				const fy =
					(fieldAt(F, face, X, Y + 1) - fieldAt(F, face, X, Y - 1)) / 2;
				const up = Math.max(0, nz);
				nx -= fx * up;
				ny -= fy * up;
				// (Facing as his face does at its foot, no seam round it.)
				const l0 = Math.hypot(nx, ny, nz) || 1;
				const lf = Math.hypot(fx, fy, 1);
				const out = smooth((h - sink) / PART3D.foot);
				nx = (-fx / lf) * (1 - out) + (nx / l0) * out;
				ny = (-fy / lf) * (1 - out) + (ny / l0) * out;
				nz = (1 / lf) * (1 - out) + (nz / l0) * out;
			}
			const l = Math.hypot(nx, ny, nz) || 1;
			nx /= l;
			ny /= l;
			nz /= l;
			const o = (first + i) * HEAD_POINT;
			points[o] = X - HEAD_MID.x;
			points[o + 1] = Y - HEAD_MID.y;
			points[o + 2] = z;
			points[o + 3] = nx;
			points[o + 4] = ny;
			points[o + 5] = nz;
			points[o + 6] = ((X - F.x0) * picScale) / pic.w;
			points[o + 7] = ((Y - F.y0) * picScale) / pic.h;
			points[o + 8] = m.shade[i]! / 255;
			points[o + 9] = p.paint;
			points[o + 10] = PART3D.back;
		}
		// (Each face of it facing as its points do - mirrored, the other
		// way round.)
		const P = (j: number, k: number) => points[(first + j) * HEAD_POINT + k]!;
		for (let t = 0; t < m.idx.length; t += 3) {
			const i0 = m.idx[t]!;
			let i1 = m.idx[t + 1]!;
			let i2 = m.idx[t + 2]!;
			const ux = P(i1, 0) - P(i0, 0);
			const uy = P(i1, 1) - P(i0, 1);
			const uz = P(i1, 2) - P(i0, 2);
			const vx = P(i2, 0) - P(i0, 0);
			const vy = P(i2, 1) - P(i0, 1);
			const vz = P(i2, 2) - P(i0, 2);
			const along =
				(uy * vz - uz * vy) * (P(i0, 3) + P(i1, 3) + P(i2, 3)) +
				(uz * vx - ux * vz) * (P(i0, 4) + P(i1, 4) + P(i2, 4)) +
				(ux * vy - uy * vx) * (P(i0, 5) + P(i1, 5) + P(i2, 5));
			if (along < 0) {
				[i1, i2] = [i2, i1];
			}
			idx[at++] = first + i0;
			idx[at++] = first + i1;
			idx[at++] = first + i2;
		}
		first += n;
	}
	return { points, idx };
};

// HIS EYES' MESHES (see faceReal.ts eyeMesh), with his ears - points as
// his face's parts' (see PART3D), standing on his face's own shape.
const withEyes = (
	ears: HeadMesh["ears"],
	F: Field,
	lod: number,
): HeadMesh["ears"] => {
	if (!F.real?.length) {
		return ears;
	}
	const face = F.zface ?? F.zf;
	const sink = PART3D.sink[Math.min(lod, PART3D.sink.length - 1)]!;
	const faceAt = (X: number, Y: number) => fieldAt(F, face, X, Y);
	const uvAt = (X: number, Y: number) =>
		[
			((X - F.x0) * F.picScale) / F.pic.w,
			((Y - F.y0) * F.picScale) / F.pic.h,
		] as const;
	const add = F.real.map(({ e, b }) =>
		eyeMesh(e, b, lod, faceAt, uvAt, sink, PART3D.lid, PART3D.ball),
	);
	let nv = ears.points.length;
	let ni = ears.idx.length;
	for (const m of add) {
		nv += m.points.length;
		ni += m.idx.length;
	}
	if (nv / HEAD_POINT > 65535) {
		return ears;
	}
	const points = new Float32Array(nv);
	const idx = new Uint16Array(ni);
	points.set(ears.points);
	idx.set(ears.idx);
	let pAt = ears.points.length;
	let iAt = ears.idx.length;
	for (const m of add) {
		points.set(m.points, pAt);
		const first = pAt / HEAD_POINT;
		for (let t = 0; t < m.idx.length; t++) {
			idx[iAt + t] = first + m.idx[t]!;
		}
		pAt += m.points.length;
		iAt += m.idx.length;
	}
	return { points, idx };
};

// HIS EARS, A REAL MAN'S (see tools/heads/parts/ear.py): each of his the
// sculpted one of its drawing - in mm of him, back from his ear canal, down
// from its top, out from the side of his head - as tall as between how tall
// his is drawn and a man's, on the side of his head as his is drawn there.
const REAL_EAR = { tall: 61.5, drawn: 0.4, stand: 30, least: 0.75, most: 1.15 };
const realEars = (F: Field, kit: PartKit, lod: number): HeadMesh["ears"] => {
	const pts: number[] = [];
	const idx: number[] = [];
	const R = REAL_EAR;
	const su = (F.pic.w - EAR_SWATCH / 2) / F.pic.w;
	for (const ear of F.ears) {
		const one = kit.ids[ear.id] ?? kit.ids.ear1;
		const m = one?.lods[Math.min(lod, one.lods.length - 1)];
		if (!m) {
			continue;
		}
		const { s, rows } = ear;
		const drawnTall = (rows.length - 1) * ear.step;
		const man = R.tall * MAN_MM;
		const tall = man + (drawnTall * EAR3D.big - man) * R.drawn;
		const mid = ear.y0 + drawnTall / 2 + EAR3D.low;
		const k = tall / R.tall;
		let drawnOut = 0;
		for (const r of rows) {
			drawnOut = Math.max(drawnOut, (r.a1 + ear.inmost - r.x) * EAR3D.big);
		}
		const out =
			k * Math.min(R.most, Math.max(R.least, 0.5 + (0.5 * drawnOut) / R.stand));
		const first = pts.length / HEAD_POINT;
		const q = 1 / kit.q;
		for (let i = 0; i < m.shade.length; i++) {
			const back = m.pos[i * 3]! * q;
			const down = m.pos[i * 3 + 1]! * q;
			const off = m.pos[i * 3 + 2]! * q;
			const Y = mid + (down - R.tall / 2) * k;
			const f = Math.min(rows.length - 1, Math.max(0, (Y - ear.y0) / ear.step));
			const r0 = rows[Math.floor(f)]!;
			const r1 = rows[Math.min(rows.length - 1, Math.floor(f) + 1)]!;
			const x = r0.x + (r1.x - r0.x) * (f - Math.floor(f));
			// (Which way it faces: out of him, down, forward.)
			const nx = m.nor[i * 3 + 2]! / out;
			const ny = m.nor[i * 3 + 1]! / k;
			const nz = -m.nor[i * 3]! / k;
			const l = Math.hypot(nx, ny, nz) || 1;
			const c = clamp01(m.shade[i]! / 255 / EAR3D.shade);
			const v = (0.5 + c * (F.pic.h - 1)) / F.pic.h;
			pts.push(
				s * (x + off * out),
				Y - HEAD_MID.y,
				-back * k,
				(s * nx) / l,
				ny / l,
				nz / l,
				su,
				v,
				// (How much of it is his ear's, not the skin round it: see
				// gpu/heads3d.ts headRegion.)
				smooth((off - 0.5) / 4),
				v - 0.5,
				-1,
			);
		}
		// (His other ear its mirror: the other way round.)
		for (let t = 0; t < m.idx.length; t += 3) {
			const a = first + m.idx[t]!;
			const b = first + m.idx[t + 1]!;
			const c = first + m.idx[t + 2]!;
			idx.push(a, s > 0 ? b : c, s > 0 ? c : b);
		}
	}
	return { points: new Float32Array(pts), idx: new Uint16Array(idx) };
};

// HIS EARS' MESHES (see EAR3D): each a grid laid along it side on - a row
// of points across it each so far down it, from its root under his head
// (or its front, where it is clear of his head) to its rim - its outside
// and its inside, apart by how thick it is there, meeting round its edge;
// colored his skin, darker in its hollows.
const earMeshes = (F: Field, lod: number): HeadMesh["ears"] => {
	const pts: number[] = [];
	const idx: number[] = [];
	const E = EAR3D;
	const su = (F.pic.w - EAR_SWATCH / 2) / F.pic.w;
	if (F.earKit) {
		return realEars(F, F.earKit, lod);
	}
	for (const ear of F.ears) {
		const { s, rows, shape } = ear;
		const drawnTall = (rows.length - 1) * ear.step;
		const tall = drawnTall * E.big;
		const top = ear.y0 + drawnTall / 2 + E.low - tall / 2;
		const long = tall * shape.deep;
		let drawnOut = 0;
		for (const r of rows) {
			drawnOut = Math.max(drawnOut, (r.a1 + ear.inmost - r.x) * E.big);
		}
		const vt = Math.min(
			shape.top[1] - shape.top[3],
			shape.lobe[1] - shape.lobe[3],
		);
		const vb = Math.max(
			shape.top[1] + shape.top[3],
			shape.lobe[1] + shape.lobe[3],
		);
		const ec = E.cells[Math.min(lod, E.cells.length - 1)]!;
		const nr = Math.max(4, Math.ceil(tall / ec));
		const nc = Math.max(3, Math.ceil((long + E.under) / ec));
		// (Along it, out of his head and back; and the way its outside faces
		// - out from his head, a little forward.)
		const sin = Math.min(
			E.steep,
			Math.max(E.least, E.out * drawnOut) / Math.max(1, long),
		);
		const cos = Math.sqrt(1 - sin * sin);
		const tx = s * sin;
		const tz = -cos;
		const nx = s * cos;
		const nz = sin;
		const B = E.bowl;
		const first = pts.length / HEAD_POINT;
		for (let side = 0; side < 2; side++) {
			for (let j = 0; j <= nr; j++) {
				// (Just in from its very top and foot: a row of it there.)
				const v = vt + (vb - vt) * (0.002 + (0.996 * j) / nr);
				const Y = top + ((v - vt) / (vb - vt)) * tall;
				// (His head's edge there, as drawn.)
				const drawnY = (Y - top - tall / 2) / E.big + drawnTall / 2;
				const f = Math.min(rows.length - 1, Math.max(0, drawnY / ear.step));
				const r0 = rows[Math.floor(f)]!;
				const r1 = rows[Math.min(rows.length - 1, Math.floor(f) + 1)]!;
				const x = r0.x + (r1.x - r0.x) * (f - Math.floor(f));
				const [u0, u1] = earAcross(shape, v) ?? [0, 0];
				// (Its front clear of his head - its top, its lobe - or its root
				// under it: the one into the other.)
				const free = smooth((u0 - 0.02) / 0.12);
				const a1 = u1 * long;
				const a0 = -E.under + (u0 * long + E.under) * free;
				for (let i = 0; i <= nc; i++) {
					const a = a0 + (i / nc) * (a1 - a0);
					const u = a / long;
					// (How far in from its edge - its root is under his head.)
					const d = Math.min(a1 - a, a - a0 + (1 - free) * 40);
					const edge = smooth(d / 1.5);
					const thick = E.thick * smooth(d / 4);
					// (Its rim round the back of it - and its top, all of it near
					// its back - not its front.)
					const rim =
						E.rim.up *
						gauss((a1 - a - E.rim.at) / E.rim.wide) *
						(1 - smooth((v - E.rim.lobe) / 0.12));
					const q = ((u - B.u) / B.ru) ** 2 + ((v - B.v) / B.rv) ** 2;
					const bowl = q < 1 ? -B.deep * (1 - q) ** 2 : 0;
					const ridge =
						E.ridge.up *
						gauss((Math.sqrt(q) - E.ridge.at) / E.ridge.wide) *
						smooth(((B.v - v) / B.rv + (u - B.u) / B.ru + 0.4) / 0.8);
					// (Its fork: a second ridge up into the top of it, toward
					// its front.)
					const fork =
						E.ridge.up *
						E.ridge.fork *
						gauss(
							(Math.sqrt(q * 0.7) - E.ridge.at * 1.25) / (E.ridge.wide * 1.2),
						) *
						smooth(((B.v - v) / B.rv - 0.6) / 0.6) *
						smooth(((B.u - u) / B.ru + 0.6) / 0.6);
					const bump = (b: {
						u: number;
						v: number;
						ru: number;
						rv: number;
						up: number;
					}) =>
						b.up *
						Math.exp(-(((u - b.u) / b.ru) ** 2 + ((v - b.v) / b.rv) ** 2));
					const lobeK = 1 + E.lobe.more * smooth((v - E.lobe.from) / 0.12);
					const zl = side
						? -thick * lobeK + bowl * 0.8 * edge
						: thick * lobeK +
							(rim +
								bowl +
								ridge +
								fork +
								bump(E.tragus) +
								bump(E.antitragus)) *
								edge;
					// (Its hollows darker: its bowl, and in by his head.)
					const c =
						(0.2 / E.shade) *
						clamp01((-bowl / B.deep) * 0.8 + 0.6 * (1 - smooth(a / 6)));
					const lift = -E.sink + (E.sink + 2) * smooth((a + E.under) / E.lift);
					pts.push(
						s * (x + lift) + tx * a + nx * zl,
						Y - HEAD_MID.y,
						E.z + tz * a + nz * zl,
						0,
						0,
						0,
						su,
						(0.5 + c * (F.pic.h - 1)) / F.pic.h,
						su,
						(0.5 + c * (F.pic.h - 1)) / F.pic.h - 0.5,
						// (An ear: its back its own, not the front of it seen from
						// behind - see gpu/heads3d.ts.)
						-1,
					);
				}
			}
		}
		const per = (nr + 1) * (nc + 1);
		const at = (side: number, j: number, i: number) =>
			first + side * per + j * (nc + 1) + i;
		const P = (k: number, o: number) => pts[k * HEAD_POINT + o]!;
		const tri = (a: number, b: number, c: number) => {
			idx.push(a, b, c);
			const ux = P(b, 0) - P(a, 0);
			const uy = P(b, 1) - P(a, 1);
			const uz = P(b, 2) - P(a, 2);
			const vx = P(c, 0) - P(a, 0);
			const vy = P(c, 1) - P(a, 1);
			const vz = P(c, 2) - P(a, 2);
			const fx = uy * vz - uz * vy;
			const fy = uz * vx - ux * vz;
			const fz = ux * vy - uy * vx;
			for (const k of [a, b, c]) {
				pts[k * HEAD_POINT + 3]! += fx;
				pts[k * HEAD_POINT + 4]! += fy;
				pts[k * HEAD_POINT + 5]! += fz;
			}
		};
		// (Its outside facing out of it, its inside the other way: which
		// way round its corners go to do so, worked out on its middle.)
		const jm = Math.floor(nr / 2);
		const im = Math.floor(nc / 2);
		const a = at(0, jm, im);
		const b = at(0, jm, im + 1);
		const d = at(0, jm + 1, im);
		const cx =
			(P(b, 1) - P(a, 1)) * (P(d, 2) - P(a, 2)) -
			(P(b, 2) - P(a, 2)) * (P(d, 1) - P(a, 1));
		const cz =
			(P(b, 0) - P(a, 0)) * (P(d, 1) - P(a, 1)) -
			(P(b, 1) - P(a, 1)) * (P(d, 0) - P(a, 0));
		const turn = cx * nx + cz * nz > 0;
		for (let side = 0; side < 2; side++) {
			const out = turn === (side === 0);
			for (let j = 0; j < nr; j++) {
				for (let i = 0; i < nc; i++) {
					const p = at(side, j, i);
					const q = at(side, j, i + 1);
					const r = at(side, j + 1, i + 1);
					const t = at(side, j + 1, i);
					if (out) {
						tri(p, q, r);
						tri(p, r, t);
					} else {
						tri(r, q, p);
						tri(t, r, p);
					}
				}
			}
		}
	}
	const points = new Float32Array(pts);
	for (let o = 0; o < points.length; o += HEAD_POINT) {
		const l = Math.hypot(points[o + 3]!, points[o + 4]!, points[o + 5]!);
		if (l > 0) {
			points[o + 3]! /= l;
			points[o + 4]! /= l;
			points[o + 5]! /= l;
		} else {
			points[o + 3] = 1;
		}
	}
	return { points, idx: new Uint16Array(idx) };
};

// His head from his layers: his shape (`headField`), then the meshes of it
// and its picture (`headMeshes`) - two pieces of work, for two gaps between
// frames; or all at once.
//
// A HEAD MADE SMALL (see HeadTone `small`), for a phone's game: his skin's
// meshes from a whole head's third on, his hair's and his brows' from their
// second (see `first`). It is there to be cast from (see headCast.ts) and to
// be drawn itself in the few pictures close on him - or only cast (see
// HeadTone `castOnly`): then of each no more than the finest, all a cast is
// of.
export const HEAD_SMALL = { first: 2, cells: HEAD_CELLS.slice(2) };
export type HeadField = Field;
export const headField = field;
export const headMeshes = (
	F: HeadField,
	cells: readonly number[] = HEAD_CELLS,
	// His cut's cards, if it is groomed in them (see hairCards.ts).
	whole?: CardsKit,
	// (Which of a whole head's meshes the first of these is - see
	// HEAD_SMALL.)
	first = 0,
	// (No more than the first of each: see HEAD_SMALL.)
	one = false,
): HeadDeep => {
	const meshes = (one ? cells.slice(0, 1) : cells).map((cell, i) =>
		mesh(F, cell, first + i),
	);
	const cardsFrom = whole
		? Math.min(Math.max(0, first - 1), whole.lods.length - 1)
		: 0;
	const kit = whole && {
		...whole,
		lods: whole.lods.slice(cardsFrom, one ? cardsFrom + 1 : undefined),
	};
	let reach = 0;
	for (const points of [meshes[0]!.points, meshes[0]!.ears.points]) {
		for (let i = 0; i < points.length; i += HEAD_POINT) {
			reach = Math.max(
				reach,
				Math.hypot(points[i]!, points[i + 1]!, points[i + 2]!),
			);
		}
	}
	const beard = F.beard && beardBuild(F.beard, F, meshes, one);
	const face = F.zface ?? F.zf;
	const brows =
		F.brows &&
		browsBuild(
			F.brows,
			(X, Y) => fieldAt(F, face, X, Y),
			Math.max(0, first - 1),
			one,
		);
	// (His hair in cards over his skull - see hairCards.ts; or its mass
	// round it - see hairMass.ts.)
	const scalp =
		kit && F.grow && F.sil
			? scalpOf(
					{ ...F, grow: F.grow, sil: F.sil },
					meshes[0]!,
					meshes[0]!.ears.points,
					HEAD_POINT,
				)
			: undefined;
	const cards =
		scalp && kit && F.grow
			? cardsBuild(scalp, kit, F.grow.id, F.grow.flip, F.grow.under)
			: undefined;
	if (cards) {
		reach = Math.max(reach, cards.reach);
	}
	const mass =
		F.grow && F.sil && !cards && !one
			? massBuild(
					{ ...F, grow: F.grow, sil: F.sil },
					meshes[0]!,
					meshes[0]!.ears.points,
					HEAD_POINT,
				)
			: undefined;
	if (mass) {
		reach = Math.max(reach, mass.reach);
	}
	return {
		pic: F.pic,
		bump: F.bump,
		eyes: F.eyes,
		meshes,
		...(first > 0 && { first }),
		...(F.rig && { rig: F.rig }),
		reach,
		beardTop: F.beardTop,
		...(F.stubble && { stubble: F.stubble }),
		...(beard && { beard }),
		...(brows && { brows }),
		...(mass && F.grow && { mass, grown: F.grow }),
		...(cards && F.grow && { cards, grown: F.grow }),
	};
};
export const headDeep = (
	L: HeadLayers,
	tone: HeadTone,
	cells: readonly number[] = HEAD_CELLS,
): HeadDeep | undefined => {
	const F = field(L, tone);
	return F ? headMeshes(F, cells) : undefined;
};
