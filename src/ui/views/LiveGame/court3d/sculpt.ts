import { apart } from "./apart.ts";
import {
	canvasHere,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "./canvases.ts";
import { benchGrip, benchPalmOut } from "./benchHeld.ts";
import { project, type Camera } from "./camera.ts";
import {
	ART_DIGITS,
	ART_H,
	ART_JERSEY,
	ART_PANELS,
	ART_SHORTS,
	ART_W,
	artAt,
	artColor,
	artWrap,
	type ArtWrap,
	chestSizeOf,
	COURT_FIT,
	type Glyphs,
	type KitArt,
	laidPixels,
	LETTER_GAP,
} from "./kitArt.ts";
import {
	bodyPoint,
	type Placed,
	neckLook,
	oneOnRim,
	poseOf,
	type PlayerState,
} from "./evaluate.ts";
import { bowOf, underJaw } from "./figure.ts";
import { CAMERA_BODY, CAMERA_LENS, type Look } from "./dress.ts";
import { SOCK_TOP } from "./gearEra.ts";
import { HEM_TODAY, shortsFlareFor } from "./shortsEra.ts";
import {
	type ShoeArt,
	shoeArtAt,
	shoeArtFor,
	shoePainted,
	shoeTopOf,
} from "./shoeArt.ts";
import { lacesOn, shoeWing } from "./shoeLook.ts";
import {
	ballSurface,
	type BallSurface,
	facingCamera,
	HELD,
	printLevels,
	surfaceFor,
} from "./gameBall.ts";
import type { FaceTex } from "./faces.ts";
import {
	CANVAS_STRIPE,
	drawMesh,
	EYELET,
	type Lens,
	MESH_KINDS,
	meshReady,
	type BonesKept,
	bonesKept,
	poseBones,
	type Posed,
	restJoint,
	SHOE_ALONG,
	SHOE_PANEL,
	SHOE_PART,
	SHOE_TONE,
	type ShoeShape,
	shoeShapeOf,
	TEE_HEM,
} from "./meshBody.ts";
import { OWN_KIT } from "./ownKit.ts";
import { fingersOn, IN_HAND, palmDown } from "./bounce.ts";
import { armMoved, palmClear, rodClear } from "./contact.ts";
import { skinOf } from "./bodyShape.ts";
import { bonesDrawn, himAsDrawn } from "./handsOff.ts";
import { heldOwn } from "./limbWeight.ts";
import { partsBy, skinOfHim } from "./ownBody.ts";
import { HUNG_PALM } from "./hungHold.ts";
import { IN_HANDS_PALM, inHandsOf } from "./inHands.ts";
import { isJumperAnim, jumperTimingOf, type JumperAnim } from "./jumpers.ts";
import { HAND_META } from "./handMesh.meta.ts";
import type { FingersOn } from "./handRig.ts";
import {
	bodyOf,
	gripOf,
	handBy,
	JUMPER,
	MESH_BUILD,
	underPalm,
	isLaid,
	laidInto,
	isTurned,
	newTurn,
	turnInto,
	turnSums,
	type AnimName,
	type Body,
	type Limb,
	type Pose,
	type Skeleton,
	type V3,
	wristTo,
	waysOf,
} from "./poses.ts";
import {
	BRACE_TOP,
	SOCK_PIECE,
	wornAt,
	wornBy,
	type WornLimbs,
} from "./worn.ts";

// HIS BODY FROM THE MESH OF A MAN (see meshBody.ts), where his look says
// he is drawn as one (Look.real), not from masses: what he holds still
// sculpted, over it.
// (His own hands, if the mesh has them: the court's otherwise.)
const MESH_HANDS = MESH_KINDS.some((k) => k.startsWith("hand"));
// (His kit painted onto him, if the mesh has no clothes of its own.)
export const MESH_PAINTED = !MESH_KINDS.some((k) => k === "jersey");
export const MESH_KEEPS = new Set<number>(
	MESH_HANDS ? [9, 10, 11, 12] : [4, 9, 10, 11, 12, 13],
);
// (Which of the mesh's kinds of face are what he wears over him.)
export const MESH_SHELLS = MESH_KINDS.map((k) =>
	k === "shortsR" || k === "shortsL"
		? "shorts"
		: k === "shortsTorso"
			? "shortsTop"
			: k.startsWith("shoe")
				? "shoe"
				: k.startsWith("foot")
					? "foot"
					: k === "jersey" || k === "head"
						? k
						: "",
);
export const TYPICAL_BODY = bodyOf(undefined, undefined, MESH_BUILD);
// (A mesh in layers - a bare foot in a shoe, a leg in shorts - or one skin,
// his kit only painted on: nothing under it to cut it away to.)
export const MESH_LAYERED = MESH_KINDS.some((k) => k.startsWith("foot"));
export const MESH_HIDDEN = MESH_SHELLS.map((sh) => sh === "foot");
export const MESH_CUTS = MESH_SHELLS.map(
	(sh) =>
		MESH_LAYERED &&
		(sh === "shorts" || sh === "shortsTop" || sh === "shoe" || sh === "jersey"),
);
// (Where his shorts come down to: of the way from his hip to his knee - the
// step in under their hem, a hair past it - with today's shorts; his
// season's that much shorter or longer: see hemOf. All of him above it
// painted as his shorts, all below as his thigh: cut square, wherever the
// mesh's own faces of each meet.)
const MESH_HEM = HEM_TODAY + 0.004;
const MESH_UNDER_HEM = MESH_HEM;
// How far down his thighs his shorts come (see shortsEra.ts) - in his
// warm-up top too; none in trousers.
export const hemOf = (look: Look) =>
	look.outfit?.trousers ? HEM_TODAY : (look.hem ?? HEM_TODAY);
// (His shorts over him wherever the two come within an inch or so.)
export const MESH_LIFT = MESH_SHELLS.map((sh) =>
	MESH_LAYERED && (sh === "shorts" || sh === "shortsTop") ? 0.06 : 0,
);
// (And his shoes: which part of them each point is on - see SHOE_PARTS.)
export const MESH_FACED = MESH_KINDS.map(
	(name) =>
		name === "head" ||
		name === "neck" ||
		name.startsWith("shoe") ||
		name.startsWith("hand"),
);
// (Which part of him each kind of face is a mass of, and which side of him: see
// meshRig.)
type MeshPart =
	| "upper"
	| "fore"
	| "thigh"
	| "hand"
	| "shin"
	| "shorts"
	| "shoe"
	| "neck"
	| "skin"
	| "torso";
const meshPart = (name: string): MeshPart => {
	for (const part of ["upper", "fore", "thigh", "hand", "shin"] as const) {
		if (name.startsWith(part)) {
			return part;
		}
	}
	if (name === "shortsR" || name === "shortsL") {
		return "shorts";
	}
	if (name.startsWith("foot") || name.startsWith("shoe")) {
		return "shoe";
	}
	// (His neck painted as his torso is: the collar of his jersey round it
	// where it comes, not where the mesh's parts meet. His own skin, under his
	// jersey: only ever seen where the jersey is not - at his neck, through his
	// armholes.)
	if (name === "head" || (!MESH_PAINTED && name === "torso")) {
		return "skin";
	}
	return !MESH_PAINTED && name === "neck" ? "neck" : "torso";
};
const MESH_OF = MESH_KINDS.map((name) => ({
	side: name.endsWith("L") ? (1 as const) : (0 as const),
	of: meshPart(name),
}));
// (His own hands, and his forearms, among the mesh's kinds of face: see
// handInk.)
const HAND_R_KIND = MESH_KINDS.indexOf("handR");
const HAND_L_KIND = MESH_KINDS.indexOf("handL");
const FORE_R_KIND = MESH_KINDS.indexOf("foreR");
const FORE_L_KIND = MESH_KINDS.indexOf("foreL");
// His thumb's and fingers' bones at rest, in his hand's frame (four joints
// each), and which way each one's pad faces (see handMesh.meta.ts).
const HAND_CHAINS = Object.values(HAND_META.chains);

// A pinstripe (feet): how far apart, how wide - and the fewest sprite
// pixels apart they are drawn at all.
const PIN = { pitch: 0.075, line: 0.008, fewest: 5 };

// ONE PLAYER, SCULPTED - the body of his sprite (see sprite.ts).
//
// He is built out of rounded masses laid along his skeleton: a chest and a
// back, lats, a neck, the deltoid, biceps and forearm of each arm, a palm with
// its fingers and thumb, thighs, kneecaps, calves, sneakers. Every pixel of
// his sprite finds the mass nearest the camera there, and masses that meet at
// a joint melt into one another near it - shoulder into arm, wrist into hand,
// hip into shorts - so he is one body, not parts laid on parts. The light
// falls on each pixel by the slope of the surface there: two tones, the
// cartoon way.
//
// What he wears is painted on that surface, not on whole parts. Each pixel is
// taken back to the point on his body it shows, in feet in his own frame, and
// his clothes are worked out there: the tank top's armholes and V-neck, the
// trim round them, the waistband, his number wrapped round his chest, the
// stripe down his shorts, socks to mid-calf, the soles of his shoes.

// ---- colors -----------------------------------------------------------------

export type RGB = [number, number, number];
// (A shoe picture's pixel, read into - see shoeArtAt.)
const shoePx: [number, number, number, number] = [0, 0, 0, 0];
const rgbs = new Map<string, RGB>();
export const rgb = (c: string): RGB => {
	let out = rgbs.get(c);
	if (!out) {
		const m = /^#?([\da-f]{6})$/i.exec(c.trim());
		const r = /rgba?\(\s*([\d.]+)\s*,\s*([\d.]+)\s*,\s*([\d.]+)/i.exec(c);
		if (m) {
			const n = Number.parseInt(m[1]!, 16);
			out = [(n >> 16) & 255, (n >> 8) & 255, n & 255];
		} else if (r) {
			out = [Number(r[1]), Number(r[2]), Number(r[3])];
		} else {
			out = [128, 128, 128];
		}
		rgbs.set(c, out);
	}
	return out;
};
export const scaled = (c: RGB, f: number): RGB => [
	c[0] * f,
	c[1] * f,
	c[2] * f,
];

// ---- the masses -------------------------------------------------------------

// What a mass is, for painting it.
export const TORSO = 0;
export const SHORTS = 1;
export const UPPER = 2;
export const FORE = 3;
export const HAND = 4;
export const THIGH = 5;
export const SHIN = 6;
export const SHOE = 7;
export const NECK = 8;
export const BALL = 9;
export const CAM_BODY = 10;
export const CAM_LENS = 11;
export const TOWEL = 12;
export const NAIL = 13;
export const TONGUE = 14;

// What melts into what: masses in one group melt together everywhere, two
// groups only where a joint joins them.
const G_TORSO = 0;
const G_NECK = 1;
export const G_ARM = 2; // + side (0 his right, 1 his left)
const G_SHORTS = 4;
const G_LEG = 6;
const G_SHOE = 8;
export const G_BALL = 10;
const G_CAMERA = 11;
export const G_FINGER = 12; // + side * 5 + finger (4 the thumb)
export const G_HAND = 22; // + side
export const GROUPS = 24;

export type Mass = {
	// On the sprite (its pixels): from a, along d.
	ax: number;
	ay: number;
	dx: number;
	dy: number;
	l2: number;
	len: number;
	// How far from the camera each end is (feet), and the sprite's pixels to
	// a foot there.
	za: number;
	zb: number;
	k: number;
	// Its radius along it (sprite pixels), sampled.
	rad: Float32Array;
	rmax: number;
	// The same, on him (feet): from A to B.
	A: V3;
	B: V3;
	group: number;
	kind: number;
	// His right (0) or left (1).
	side: number;
	// Cut square at B, rather than rounded: a hem.
	flat?: boolean;
	x0: number;
	y0: number;
	x1: number;
	y1: number;
};

export const RS = 24;
export type Station = [t: number, r: number];
export const radiusAt = (prof: Station[], t: number): number => {
	if (t <= prof[0]![0]) {
		return prof[0]![1];
	}
	for (let i = 1; i < prof.length; i++) {
		const [t1, r1] = prof[i]!;
		const [t0, r0] = prof[i - 1]!;
		if (t <= t1) {
			const u = (t - t0) / Math.max(1e-6, t1 - t0);
			return r0 + (r1 - r0) * u * u * (3 - 2 * u);
		}
	}
	return prof.at(-1)![1];
};

export const v3 = (f: number, s: number, u: number): V3 => ({ f, s, u });
export const lerpV = (a: V3, b: V3, t: number): V3 =>
	v3(a.f + (b.f - a.f) * t, a.s + (b.s - a.s) * t, a.u + (b.u - a.u) * t);
export const addV = (a: V3, b: V3, k = 1): V3 =>
	v3(a.f + b.f * k, a.s + b.s * k, a.u + b.u * k);
export const subV = (a: V3, b: V3): V3 => v3(a.f - b.f, a.s - b.s, a.u - b.u);
export const dotV = (a: V3, b: V3) => a.f * b.f + a.s * b.s + a.u * b.u;
export const lenV = (a: V3) => Math.hypot(a.f, a.s, a.u);
export const unit = (a: V3, or: V3 = v3(1, 0, 0)): V3 => {
	const l = lenV(a);
	return l > 1e-6 ? v3(a.f / l, a.s / l, a.u / l) : or;
};
// f, s, u turn the right way round: forward x left is up.
export const cross = (a: V3, b: V3): V3 =>
	v3(a.s * b.u - a.u * b.s, a.u * b.f - a.f * b.u, a.f * b.s - a.s * b.f);
// The part of `a` square to the unit `d`.
export const square = (a: V3, d: V3): V3 => addV(a, d, -dotV(a, d));

// ---- his clothes, on him ----------------------------------------------------

// Where his lettering goes, up his torso (in torso lengths) and how big (in
// heights), and how wide it may be (in sheet half-widths): his number and
// the team's name on his chest, his name and a bigger number on his back.
export const LETTERING = {
	number: { u: 0.48, size: 0.12, maxW: 1.15 },
	wordmark: { u: 0.77, size: 0.036, maxW: 1.2 },
	backNumber: { u: 0.47, size: 0.14, maxW: 1.25 },
	name: { u: 0.85, size: 0.036, maxW: 1.25 },
} as const;
// THE JERSEY IT IS PRINTED ON sets how big all of that is, not the man in
// it: these sizes are for one this long (in his heights, the tops of his
// shoulders to his waistband); on one cut longer or shorter, all of it as
// much bigger or smaller as keeps its share of the cloth - its length and
// its width together, for letters can't be squashed one way as a picture is.
// (His legs drawn longer on 2026-12-22, his jersey came out a tenth shorter
// under numbers as tall as ever: down to his waistband, on every team.)
const JERSEY_LONG = 0.2416;
export const printedOf = (body: Body) =>
	Math.sqrt((shouldersOf(body) - tuckOf(body)) / (body.H * JERSEY_LONG));
// The team's logo on the front of a warm-up top: its middle up his torso,
// and the most it may stand tall (in heights) and wide (in half-widths).
const CREST = { u: 0.64, size: 0.11, maxW: 1.15 };
// A print all over his chest (see Look.printed): bigger, a little lower.
const PRINTED = { u: 0.6, size: 0.19, maxW: 1.5 };

// Up his spine from his hips (feet): where his jersey tucks into his shorts,
// and the tops of his shoulders.
const tuckOf = (body: Body) => body.torso * 0.2 + body.H * 0.016;
export const shouldersOf = (body: Body) => body.torso + body.depth * 0.4;
// How deep his jersey's neck is cut is set, here and on a picture (see
// kitArt.ts KitNeck), in the heights of a man whose jersey is NECK_ON of
// his height long, as every man's was till 2026-12-22 - and goes with how
// long his is: cut by his height alone, on the shorter jersey of a man long
// in the leg a V ran down into his team's name.
const NECK_ON = 0.2416;
const neckHeight = (body: Body) => (shouldersOf(body) - tuckOf(body)) / NECK_ON;
// His jersey's armholes (see Cut): on a man, fitted - his straps out over
// the tops of his shoulders, the armholes down the fronts of them to under
// his arms, his chest covered, his deltoids bare (see meshBody.ts, armOf).
const armholesOf = (body: Body, real: boolean) => ({
	strap: body.shoulderW * (real ? 0.69 : 0.62),
	side: body.shoulderW * (real ? 1.14 : 1.32),
	top: shouldersOf(body),
	pit: body.torso - body.H * (real ? 0.085 : 0.075),
});

// How a uniform's picture wraps round his jersey and his shorts (see
// kitArt.ts) - the shorts down to their hems, wherever his season's are.
export const wrapsFor = (
	body: Body,
	hem = HEM_TODAY,
): { jersey: ArtWrap; shorts: ArtWrap } => ({
	jersey: artWrap(
		body.shoulderW * 1.1,
		body.depth * 0.5,
		shouldersOf(body),
		tuckOf(body),
		ART_JERSEY,
	),
	shorts: artWrap(
		body.hipW + body.thighR * 1.15,
		body.depth * 0.5,
		tuckOf(body),
		-body.thigh * hem,
		ART_SHORTS,
	),
});

// The jersey's sheet: his number and lettering laid out flat, in feet round
// his torso - across from his right side round to his left, the chest in the
// middle and the back at the ends - for the jersey to be painted from.
type Sheet = {
	data: Uint8ClampedArray;
	w: number;
	h: number;
	// Sheet pixels to a foot; the half-width of the torso it wraps round; how
	// far up his spine its top edge is.
	ppf: number;
	aS: number;
	u0: number;
};
// Each look's sheets, a size a step: the lettering laid out once, big (see
// SHEET_BIG), and each sheet shrunk from that.
const sheets = new WeakMap<
	object,
	{
		big?: PicCanvas;
		// (Whose body it was laid out for, all of theirs one sheet: how far
		// round he is, how far up him its top is.)
		aS?: number;
		u0?: number;
		byStep: Map<number, Sheet | null>;
	}
>();
// Laying the lettering out - a font looked up, every glyph drawn at a size
// not drawn before - is most of what a new sheet cost, and a new one was
// wanted for every man each time the camera took him a step bigger or
// smaller: a dozen of them at a cut, or as the warm-ups started, in one
// frame. So it is laid out once a look, at this size (sheet pixels to a
// foot: 1.25 ** 22, about 135 - a back number some 70 of them tall, sharp
// in a close-up on a phone's screen), and each smaller sheet shrunk from
// it, smoothly; only a camera in closer still has his laid out at its own
// size. (The same sheet whatever size was wanted first - so a hand off the
// page's thread paints him exactly as the page would.)
const SHEET_BIG = 22;
// A big sheet's pixels let go once the graphics card has them (see
// sheetUploaded): its canvas kept, as what the card's copy goes by, and
// laid out again on a canvas of its own only for whatever else wants them
// after (see sheetPixels) - a phone's browser clears the page's memory the
// more often the more of it canvases hold, and thirty of these are 20 MB.
const relaid = new WeakMap<PicCanvas, () => PicCanvas | undefined>();
export const sheetPixels = (big: PicCanvas): PicCanvas | undefined =>
	big.width > 0 ? big : relaid.get(big)?.();
export const sheetUploaded = (big: PicCanvas) => {
	if (relaid.has(big)) {
		big.width = 0;
		big.height = 0;
	}
};
// How much bigger a picture's own name and number are on his back than it
// sets them. In a dozen game photos taken from straight behind, NBA and
// college (2026-12-22), a real number stands 0.35 of the back's length from
// collar to waistband (0.25 to 0.47) and 0.52 of its width under the arms
// (0.45 to 0.63), its name a third as tall as it is. His back is wider for
// its length than a real one's, so his goes between the two: 0.45 of each.
// (At 1.38 it was "goofy big", Alex 2026-12-02; at 1.17 still over half his
// back's length.)
const ON_BACK = { number: 1.05, name: 1.19 } as const;
// The widest a number is set across his back (in the sheet's radius, as
// maxW): a real two-digit number is no taller than one digit, but it is set
// narrower and fills under two thirds of the back, where at ON_BACK's size
// two wide digits ran from armhole to armhole (Alex 2026-12-02: "too big on
// some teams", Pacers 45, 42, 55; Celtics 1 "about right"). One wider is
// made this much (as a power of how much too wide it is) smaller, the rest
// narrowed - so a single digit is as big as ever, and two of them a little
// smaller and narrower.
const NUMBER_WIDEST = 0.98;
const NUMBER_GIVE = 0.5;
// The two digits a single one is set as tall as (see letterSheet): a real
// jersey's numbers are all one height, a 1 as tall as a 20 (Duke's Foster
// and Boozer, 2026-27 photos). Bigger, a single digit on his back ran from
// under his name down into his waistband (Alex 2026-12-08: "jersey numbers
// too low").
const SINGLE_AS = "20";
// A canvas to lay a sheet out on (in a worker making pictures for the page
// - see farm.ts - an offscreen one).
const sheetCanvas = (w: number, h: number) => {
	return makeCanvas(w, h);
};

// A lettered picture's lettering (the part of it from its digits down), as a
// picture to set characters from.
const GLYPHS_FROM = ART_DIGITS.y - 2;
const glyphPictures = new WeakMap<KitArt, PicCanvas | null>();
const glyphPicture = (art: KitArt): PicCanvas | undefined => {
	let cv = glyphPictures.get(art);
	if (cv === undefined) {
		cv = null;
		const W = ART_W * art.scale;
		const top = GLYPHS_FROM * art.scale;
		const h = art.data.length / 4 / W - top;
		if (h > 0 && typeof ImageData !== "undefined") {
			const made = sheetCanvas(W, h);
			const g = pen2d(made);
			if (g) {
				g.putImageData(new ImageData(art.data.slice(top * W * 4), W, h), 0, 0);
				cv = made;
			}
		}
		glyphPictures.set(art, cv);
	}
	return cv ?? undefined;
};

// How tall a digit or a capital stands, in its type's size; and how far an
// arched name rises in its middle at full arch, in its width.
const CAP = 0.72;
const ARCH = 0.12;
// The scoop of his jersey's neck behind him, under the tops of his
// shoulders, in heights. A man made from the mesh: his collar goes all but
// straight across the foot of his neck, as cloth (see tools/court3d-body/
// nape.py) - painted no lower than it is cut, so it is trimmed along its own
// edge, whatever his team's picture has there.
const BACK_NECK = { real: 0.01, plain: 0.03 } as const;
// The game's V (see Cut): this wide either side of the middle, times his
// shoulders' width, this deep, times his height.
const NECK_V = { real: 0.515, plain: 0.42, depth: 0.068 } as const;
// His jersey's neck, as cut (see Cut): the game's V, or as his team's
// picture says the real one is cut (see kitArt.ts KitNeck) - a man made
// from the mesh only.
const neckCutOf = (
	look: Look,
	body: Body,
): Pick<
	Cut,
	| "neckIn"
	| "vAt"
	| "neckRound"
	| "neckPoint"
	| "neckPointIn"
	| "backAt"
	| "neckTrim"
> => {
	const sw = body.shoulderW;
	const H = neckHeight(body);
	const neck = look.real && !look.outfit ? look.kitArt?.fit?.neck : undefined;
	if (neck) {
		const neckIn = sw * neck.width;
		return {
			neckIn,
			vAt: H * neck.depth,
			neckRound: neck.round,
			neckPoint: H * neck.point,
			neckPointIn: neckIn * Math.max(0.01, neck.pointIn),
			backAt: H * Math.min(neck.back, BACK_NECK.real),
			neckTrim: neck.trim,
		};
	}
	const neckIn = sw * (look.real ? NECK_V.real : NECK_V.plain);
	return {
		neckIn,
		vAt: H * NECK_V.depth,
		neckRound: 1,
		neckPoint: H * NECK_V.depth,
		neckPointIn: neckIn,
		backAt: H * (look.real ? BACK_NECK.real : BACK_NECK.plain),
	};
};
// HIS JERSEY'S NECK OVER HIS SHOULDERS AND BEHIND HIM: from in front it is
// where a picture says, as deep and as wide; on the tops of his shoulders
// that is so far out from his neck along the cloth (its collar's innermost
// ring: tools/court3d-body/yoke.py), and from there it goes round behind him
// at that, a little less in the middle of his back (`drop` of what a wider
// one is out over his shoulders) - one line all the way round. Never nearer
// his neck than `least`: a neck cut as narrow as his own neck is goes round
// the foot of it. Heights; `on` that far out at `at` of his shoulders'
// half-width, `per` more for each half-width more. (Along him, F, in
// sculptGl.ts torsoAt: the tops of his shoulders at `ridge`, all of his
// back's at `behind`, and in front, where its cut says, only `front` clear
// of his neck from `before` on - the cut itself taken up over `meet`, any
// corner between the two as round as `round`, feet.)
export const NECK_OUT = {
	least: 0.0075,
	on: 0.0105,
	at: 0.446,
	per: 0.125,
	drop: 0.5,
	ridge: -0.008,
	behind: -0.03,
	before: 0.012,
	front: 0.003,
	meet: [-0.013, 0.003],
	round: 0.03,
} as const;
// HOW THICK HIS JERSEY'S EDGES LOOK, close up (feet; how much darker): the
// last `roll` of it turned over, its trim's `seam`, `shade` just past it on
// him, less and less out to a few times `reach` - past his armholes from
// `arm` out (of Cut side). None of it where a pixel is `seen` of him wide.
export const CLOTH_EDGE = {
	roll: 0.009,
	turn: 0.16,
	seam: 0.09,
	sewn: 0.005,
	shade: 0.3,
	reach: 0.016,
	arm: 0.55,
	seen: 0.02,
} as const;
const neckOutOf = (
	look: Look,
	body: Body,
): Pick<Cut, "neckOut" | "neckOutBack"> => {
	const { least, on, at, per, drop } = NECK_OUT;
	const wide = neckCutOf(look, body).neckIn / body.shoulderW;
	const out = Math.max(least, on + (wide - at) * per);
	return {
		neckOut: out * body.H,
		neckOutBack: (least + (out - least) * drop) * body.H,
	};
};
// How far below the tops of his shoulders his jersey's neck is cut, `aS`
// from the middle (in front, a scoop as round as neckRound with a point
// down its middle; behind, a shallow round one), and how far out from the
// middle it is cut, `d` below them: the same edge, read across him and down
// him. (Mirrored in sculptGl.ts neckDist.)
const frontDrop = (cut: Cut, aS: number) => {
	if (aS >= cut.neckIn) {
		return 0;
	}
	const p = cut.neckRound;
	const scoop = cut.vAt * Math.max(0, 1 - (aS / cut.neckIn) ** p) ** (1 / p);
	return Math.max(scoop, cut.neckPoint * Math.max(0, 1 - aS / cut.neckPointIn));
};
const frontWidth = (cut: Cut, d: number) => {
	if (d <= 0) {
		return cut.neckIn;
	}
	const p = cut.neckRound;
	const scoop =
		d < cut.vAt
			? cut.neckIn * Math.max(0, 1 - (d / cut.vAt) ** p) ** (1 / p)
			: 0;
	const point =
		d < cut.neckPoint ? cut.neckPointIn * (1 - d / cut.neckPoint) : 0;
	return Math.max(scoop, point);
};
const backDrop = (cut: Cut, aS: number) => {
	const w = Math.min(1, aS / cut.neckIn);
	return cut.backAt * (1 - w * w);
};
const backWidth = (cut: Cut, d: number) =>
	d <= 0
		? cut.neckIn
		: d < cut.backAt
			? cut.neckIn * Math.sqrt(1 - d / cut.backAt)
			: 0;
// How far a point of his jersey is from its neck (feet; below 0, in it):
// `aS` out from his middle, `d` below the tops of his shoulders, `toFront`
// how much of its front's cut there (see neckSides). As near as the edge is
// straight up from him or across from him, the two drawn as one line
// between them - near the edge, as far from it as he is; far from it, never
// nearer than he is. (A distance read from its slope alone came out near
// nothing all down his chest under a round neck's steep sides: its trim in
// streaks down him, 2026-12-05.) Mirrored in sculptGl.ts neckDist.
const apartFrom = (a: number, b: number) =>
	a <= 0 || b <= 0 ? 0 : (a * b) / Math.sqrt(a * a + b * b);
// (Out past its top corner and down past the foot of it, the edge as if it
// went on as it came there: all of its trim's outer line one curve, or two
// straight ones to a point under a V. As far as from the corner or the foot
// itself, as it was, the two ways of telling met in a step: a notch in a
// round collar's trim either side of its foot and by each shoulder, a knob
// under a V's point - 2026-12-23.)
export const neckDist = (cut: Cut, aS: number, d: number, toFront: number) => {
	const W = cut.neckIn;
	const dropAt = (at: number) =>
		backDrop(cut, at) + (frontDrop(cut, at) - backDrop(cut, at)) * toFront;
	const widthAt = (at: number) =>
		backWidth(cut, at) + (frontWidth(cut, at) - backWidth(cut, at)) * toFront;
	if (aS >= W && d < 0) {
		// (Over the tops of his shoulders, as far as from the line up and out
		// from its corner there as steep as NECK_RISE.)
		return (NECK_RISE * (aS - W) + d) / Math.hypot(1, NECK_RISE);
	}
	const deepest =
		cut.backAt + (Math.max(cut.vAt, cut.neckPoint) - cut.backAt) * toFront;
	const drop = aS < W ? dropAt(aS) : -dropAt(Math.max(0, 2 * W - aS));
	const wd = d < deepest ? widthAt(d) : -widthAt(2 * deepest - d);
	if (d < drop) {
		return -apartFrom(drop - d, wd - aS);
	}
	const beside = apartFrom(d - drop, aS - wd);
	return aS - W > NECK_RISE * d
		? Math.min(beside, (NECK_RISE * (aS - W) + d) / Math.hypot(1, NECK_RISE))
		: beside;
};
// Its front and its back met at the sides of his neck: how much of its
// front's cut, F (feet, + in front) across him - from all its back's this
// far behind the middle of him (times the half-width of his shoulders, see
// Cut side) to all its front's as far in front. (A step there, front to
// back, cut a real jersey's round neck across his straps, 2026-12-04.)
// (Mirrored in sculptGl.ts.)
export const NECK_SIDES = 0.15;
// Over the tops of his shoulders his jersey goes up as far as the line up
// and out from its neck's corner there, this steep: as high as his
// shoulders slope up to his neck, never up the side of his neck - there,
// where it stood all but straight up, its trim was drawn up it in a spike
// beside his neck, 2026-12-05.
export const NECK_RISE = 2;
const neckSides = (cut: Cut, F: number) => {
	const t = Math.min(
		1,
		Math.max(0, (F + NECK_SIDES * cut.side) / (2 * NECK_SIDES * cut.side)),
	);
	return t * t * (3 - 2 * t);
};
// Whether a point of his jersey is in its neck's trim rather than its
// armhole's: as far into the one, for its width, as into the other or
// less. (By distance alone, where its neck's trim is wider than its
// armholes', its outer edge went in and out where the two came near -
// over his straps, and on the card, face by face down a deep neck,
// 2026-12-05.) Mirrored in sculptGl.ts torsoAt.
export const nearNeck = (
	dNeck: number,
	dArm: number,
	trimNeck: number,
	trimArm: number,
) => dNeck * trimArm <= dArm * trimNeck;
export const TRIM = 0.0085;
const UNDER_TRIM = 0.008;
// How far under the tops of his shoulders the trim round the back of his neck
// comes down (feet), it `trimWidth` times the usual.
export const collarDown = (body: Body, real: boolean, trimWidth = 1) =>
	neckHeight(body) * (real ? BACK_NECK.real : BACK_NECK.plain) +
	body.H * TRIM * trimWidth;
// The circle a real jersey's name is set round, over the number (see
// backName): its radius, in the number's heights, at the arch most teams'
// pictures have (a smaller arch, a bigger circle); the least it may be, in
// those heights; how far clear of the number the name stays, in them too;
// and the furthest round it a long name's ends come (radians from its top).
const NAME_RADIUS = 0.72;
const USUAL_ARCH = 2.27;
const NAME_RADIUS_LEAST = 0.58;
const NAME_GAP = 0.1;
const NAME_TURN = 1.85;
// How far under the middle of a name's top letters a real number's top is,
// in its heights, each tried in turn - Duke's 0.22 (Boozer, Foster, 2026-27
// photos), in game photos the Knicks' 0.31, the
// Raptors' 0.35, the Jazz's 0.46, the Hawks' (round a long name) 0.61; how
// much smaller than ON_BACK sets them a long name's letters may be, to come
// round the number; and how wide a jersey's letters are, each as wide as it
// stands tall this many times, on average (the game's own type narrowed to
// it).
const NAME_ROOMS = [0.22, 0.3, 0.4, 0.47, 0.54, 0.61];
// How far over where his jersey goes into his shorts his number's foot stays
// (heights).
const NUMBER_CLEAR = 0.007;
const NAME_SMALLER = [1, 0.93, 0.86];
// How narrowed a name's letters may be (see backName) to keep the number
// close under it, as a real one's is: a little narrower, the number no
// lower (Alex 2026-12-08: "jersey numbers too low").
const NAME_NARROWED = 0.9;
// How far under a word painted where names would go a number's top is, in
// its heights (Air Force's FALCONS, 2026-27 photos).
const WORD_GAP = 0.2;
// How far under the team's name painted on a picture's front its number's
// top is, in the number's heights (Florida's, Duke's, 2026-27 photos); and
// the least room it has over and under it, wherever something is painted
// there (Tennessee's, between its two words).
const CHEST_GAP = 0.15;
const CHEST_ROOM = 0.1;
const NAME_WIDE = 0.57;
const ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ";

const jerseySheet = (
	look: Look,
	body: Body,
	ppf0: number,
	waist: number,
): Sheet | undefined => {
	// (A warm-up top has the team's logo or name on its front, his name and
	// number on its back.)
	const warmup = look.outfit?.plain === true;
	if (
		(!look.jerseyNumber && !(warmup && (look.wordmark || look.crest))) ||
		(look.outfit && !warmup) ||
		!canvasHere()
	) {
		return undefined;
	}
	// Made at about the size he is drawn, in steps.
	const step = Math.round(Math.log(Math.max(6, ppf0)) / Math.log(1.25));
	let mine = sheets.get(look);
	if (!mine) {
		mine = { byStep: new Map() };
		sheets.set(look, mine);
	}
	const kept = mine.byStep.get(step);
	if (kept !== undefined) {
		return kept ?? undefined;
	}
	const aS = body.shoulderW * 1.1;
	const u0 = body.torso + body.H * 0.08;
	const sizeOf = (s: number) => {
		const ppf = 1.25 ** s;
		return {
			ppf,
			w: Math.max(8, Math.round(2 * Math.PI * aS * ppf)),
			h: Math.max(8, Math.round((u0 - waist) * ppf) + 2),
		};
	};
	const { ppf, w, h } = sizeOf(step);
	let g: PicPen | null;
	if (step >= SHEET_BIG) {
		// (Its own, at this size - the one the rest are shrunk from, or one
		// for a camera in closer still.)
		const cv =
			step === SHEET_BIG && mine.big
				? sheetPixels(mine.big)
				: letterSheet(look, body, sizeOf(step), aS, u0, warmup);
		g = cv ? pen2d(cv, { willReadFrequently: true }) : null;
		if (cv && step === SHEET_BIG && !mine.big) {
			mine.big = cv;
			relaid.set(cv, () =>
				letterSheet(look, body, sizeOf(SHEET_BIG), aS, u0, warmup),
			);
		}
	} else {
		if (!mine.big) {
			const cv = letterSheet(look, body, sizeOf(SHEET_BIG), aS, u0, warmup);
			if (!cv) {
				mine.byStep.set(step, null);
				return undefined;
			}
			mine.big = cv;
			relaid.set(cv, () =>
				letterSheet(look, body, sizeOf(SHEET_BIG), aS, u0, warmup),
			);
		}
		const from = sheetPixels(mine.big);
		g = from ? pen2d(sheetCanvas(w, h), { willReadFrequently: true }) : null;
		if (g && from) {
			// (All the way round his torso the same: across, to this sheet's
			// width; down, at its size.)
			g.imageSmoothingEnabled = true;
			g.imageSmoothingQuality = "high";
			g.drawImage(from, 0, 0, w, from.height * (ppf / 1.25 ** SHEET_BIG));
		}
	}
	if (!g) {
		mine.byStep.set(step, null);
		return undefined;
	}
	const sheet = {
		data: g.getImageData(0, 0, w, h).data,
		w,
		h,
		ppf,
		aS,
		u0,
	};
	mine.byStep.set(step, sheet);
	return sheet;
};

// THE BIG SHEET ITSELF (see SHEET_BIG) and what a sheet made for a man
// drawn `ppf0` sheet pixels to a foot would be shrunk from it to - for the
// graphics card, which shrinks it itself (see sculptGl.ts). Nothing, where
// jerseySheet has none.
const waistOf = (body: Body) => body.torso * 0.2;
export type BigSheet = {
	big: PicCanvas;
	// The sheet jerseySheet would make: its size, its pixels to a foot.
	w: number;
	h: number;
	ppf: number;
	bigPpf: number;
	// (The big one's height: its canvas may have let its pixels go.)
	bigH: number;
	aS: number;
	u0: number;
};
export const bigSheet = (
	look: Look,
	body: Body,
	ppf0: number,
	waist: number,
): BigSheet | undefined => {
	const own = look.outfit || look.street ? undefined : look.own;
	const warmup = look.outfit?.plain === true;
	if (
		(!look.jerseyNumber && !(warmup && (look.wordmark || look.crest))) ||
		(look.outfit && !warmup) ||
		!canvasHere()
	) {
		return undefined;
	}
	const key = look.printed ?? look;
	let mine = sheets.get(key);
	if (!mine) {
		mine = { byStep: new Map() };
		sheets.set(key, mine);
	}
	// (One laid out for another, on him: as big on him, its top at his.)
	mine.aS ??= body.shoulderW * 1.1;
	mine.u0 ??= body.torso + body.H * 0.08;
	const { aS, u0 } = mine;
	const sizeOf = (s: number) => {
		const ppf = 1.25 ** s;
		return {
			ppf,
			w: Math.max(8, Math.round(2 * Math.PI * aS * ppf)),
			h: Math.max(8, Math.round((u0 - waist) * ppf) + 2),
		};
	};
	if (!mine.big) {
		// (Another sport's uniform, lettered its own way: see ownKit.ts.)
		const lay = () =>
			own
				? OWN_KIT?.letters(
						own,
						look.jerseyNumber,
						look.lastName,
						{ ...sizeOf(SHEET_BIG), H: body.H },
						sheetCanvas,
					)
				: letterSheet(look, body, sizeOf(SHEET_BIG), aS, u0, warmup);
		const cv = lay();
		if (!cv) {
			return undefined;
		}
		mine.big = cv;
		relaid.set(cv, lay);
	}
	const step = Math.round(Math.log(Math.max(6, ppf0)) / Math.log(1.25));
	return {
		big: mine.big,
		...sizeOf(step),
		bigPpf: 1.25 ** SHEET_BIG,
		bigH: sizeOf(SHEET_BIG).h,
		aS,
		u0: body.torso + body.H * 0.08,
	};
};

// (The big sheet laid out before he is drawn - see men.ts lettersAhead.)
export const sheetAhead = (look: Look, body: Body): PicCanvas | undefined =>
	bigSheet(look, body, 1, waistOf(body))?.big;

// His number and lettering laid out on a new sheet this size.
const letterSheet = (
	look: Look,
	body: Body,
	{ ppf, w, h }: { ppf: number; w: number; h: number },
	aS: number,
	u0: number,
	warmup: boolean,
): PicCanvas | undefined => {
	const T = body.torso;
	const cv = sheetCanvas(w, h);
	const g = pen2d(cv, { willReadFrequently: true });
	if (!g) {
		return undefined;
	}
	const kit = look.kit;
	// (A warm-up top is lettered the usual way: the picture is the uniform's
	// under it.)
	const art = warmup ? undefined : look.kitArt;
	const fit = art?.fit ?? COURT_FIT;
	const glyphs = art?.glyphs;
	// (His back number may be made otherwise than his chest's: see kitArt.ts
	// ART_BACK_DIGITS.)
	const backGlyphs = art?.backGlyphs ?? glyphs;
	const glyphPic =
		art && (glyphs || backGlyphs) ? glyphPicture(art) : undefined;
	const nameGap = fit.nameGap ?? LETTER_GAP;
	g.imageSmoothingEnabled = true;
	g.imageSmoothingQuality = "high";
	// The highest the lettering on his back reaches, a row of the sheet:
	// clear of the trim round the back of his neck.
	const backTop =
		(u0 -
			shouldersOf(body) +
			collarDown(body, look.real === true, fit.trimWidth) +
			body.H * UNDER_TRIM) *
		ppf;
	// A line kept under the row `highest` (where it is given): its ends'
	// middles at row `cy`, its middle risen `A` over them by its arch, its
	// letters `px` tall. (Where it goes.)
	const placed = (cy: number, A: number, px: number, highest?: number) =>
		highest === undefined || A < 0 ? cy : Math.max(cy, highest + A + px / 2);
	// (A line's box on the sheet: its top and bottom rows, half its width.)
	type LineBox = { top: number; bottom: number; half: number };
	// A line set in the team's own lettering, if it has every character of
	// it: each as wide as it was painted, the line squeezed into `maxW` and
	// bent round the arch.
	const setLine = (
		str: string,
		x: number,
		cy: number,
		size: number,
		maxW: number,
		arch: number,
		highest: number | undefined,
		type: Glyphs | undefined,
		spaced: number,
	): LineBox | undefined => {
		if (!type || !glyphPic) {
			return undefined;
		}
		const top = GLYPHS_FROM * art!.scale;
		const boxes: (readonly [number, number, number, number] | undefined)[] = [];
		let rowH = 0;
		for (const ch of str.normalize("NFD").replaceAll(/[\u0300-\u036F]/g, "")) {
			if (ch === " ") {
				boxes.push(undefined);
				continue;
			}
			const b = type[ch];
			if (!b) {
				return undefined;
			}
			boxes.push(b);
			rowH = Math.max(rowH, b[3]);
		}
		if (rowH === 0) {
			return undefined;
		}
		const k = (size * ppf * CAP) / rowH;
		const gap = rowH * spaced;
		const space = rowH * 0.4;
		let total = -gap;
		for (const b of boxes) {
			total += (b ? b[2] : space) + gap;
		}
		const kx = k * Math.min(1, (maxW * ppf) / (total * k));
		const half = (total * kx) / 2;
		const A = arch * total * kx * ARCH;
		const y = placed(cy, A, rowH * k, highest);
		let at = x - half;
		for (const b of boxes) {
			const bw = (b ? b[2] : space) * kx;
			if (b) {
				const t = (at + bw / 2 - x) / half;
				g.save();
				g.translate(at + bw / 2, y - A * (1 - t * t));
				g.rotate(Math.atan((2 * A * t) / half));
				g.drawImage(
					glyphPic,
					b[0],
					b[1] - top,
					b[2],
					b[3],
					-bw / 2,
					(-b[3] * k) / 2,
					bw,
					b[3] * k,
				);
				g.restore();
			}
			at += bw + gap * kx;
		}
		return {
			top: y - Math.max(0, A) - (rowH * k) / 2,
			bottom: y - Math.min(0, A) + (rowH * k) / 2,
			half,
		};
	};
	// How much narrower than the game's own type (in the font set, drawn 0.92
	// as wide) a jersey's tall letters `cap` tall are, whatever type this
	// device has (see NAME_WIDE).
	const narrowFor = (cap: number) =>
		Math.min(
			1,
			(NAME_WIDE * cap * ALPHABET.length) /
				(0.92 * g.measureText(ALPHABET).width),
		);
	const text = (
		str: string,
		x: number,
		u: number,
		size: number,
		edge: boolean,
		maxW: number,
		color = kit.number,
		arch = 0,
		highest?: number,
		// (Tall: in a jersey's tall letters - see backName; in which of the
		// team's own type, and how far apart.)
		{
			tall = false,
			type = glyphs,
			spaced = LETTER_GAP,
		}: { tall?: boolean; type?: Glyphs; spaced?: number } = {},
	): LineBox | undefined => {
		// (Its box.)
		if (!str) {
			return undefined;
		}
		const cy = (u0 - u) * ppf;
		const set = setLine(str, x, cy, size, maxW, arch, highest, type, spaced);
		if (set !== undefined) {
			return set;
		}
		const px = size * ppf;
		g.save();
		g.font = `bold ${px}px "Arial Narrow", "Helvetica Neue", Arial, sans-serif`;
		// (Round the arch, a letter at a time: each one's width, the line
		// squeezed into maxW, and how far its middle rises.)
		const narrow = tall ? narrowFor(px * CAP) : 1;
		const chars = [...str];
		const widths = chars.map((ch) => g.measureText(ch).width * narrow);
		const total = widths.reduce((sum, w) => sum + w, 0);
		const squeeze = Math.min(1, (maxW * ppf) / total);
		const half = (total * squeeze) / 2;
		const A = arch === 0 ? 0 : arch * total * squeeze * ARCH;
		const y = placed(cy, A, px * CAP, highest);
		g.translate(x, y);
		g.scale(0.92, 1);
		g.textAlign = "center";
		g.textBaseline = "middle";
		g.lineJoin = "round";
		g.lineWidth = Math.max(1, px * 0.1);
		g.strokeStyle = kit.numberEdge;
		g.fillStyle = color;
		if (arch === 0) {
			g.scale(narrow, 1);
			if (edge) {
				g.strokeText(str, 0, 0, (maxW * ppf) / narrow);
			}
			g.fillText(str, 0, 0, (maxW * ppf) / narrow);
		} else {
			// A letter at a time, round the arch.
			let at = -half;
			for (const [i, ch] of chars.entries()) {
				const cw = widths[i]! * squeeze;
				const t = (at + cw / 2) / half;
				g.save();
				g.translate(at + cw / 2, -A * (1 - t * t));
				g.rotate(Math.atan((2 * A * t) / half));
				g.scale(squeeze * narrow, 1);
				if (edge) {
					g.strokeText(ch, 0, 0);
				}
				g.fillText(ch, 0, 0);
				g.restore();
				at += cw;
			}
		}
		g.restore();
		return {
			top: y - Math.max(0, A) - (px * CAP) / 2,
			bottom: y - Math.min(0, A) + (px * CAP) / 2,
			half: half * 0.92,
		};
	};
	// His name across his back, over his number, set as a real one is: round
	// a circle over the number, its middle under his collar, its letters
	// standing out from the circle's middle - a long name's ends coming down
	// either side of the number, its letters as tall and wide as ever. The
	// circle is the one the team's arch has (a straight name's, one too big to
	// see), or as near it as lets the name clear his armholes' trim and the
	// number, its ends no lower than the number's middle; only if none does
	// are its letters narrowed.
	const backName = (
		str: string,
		size: number,
		color: string,
		number: LineBox | undefined,
		numberH: number,
		yTop: number,
		bendTeam: number,
		dry = false,
	): number | undefined => {
		// Its letters: each one's middle along the line, its width, and how
		// it is drawn there (upright, narrowed `s`). (Dry: how narrowed it
		// would be, nothing drawn.)
		type Letter = { at: number; w: number; draw: (s: number) => void };
		const letters: Letter[] = [];
		let length = 0;
		let cap = 0;
		const boxes =
			glyphs && glyphPic
				? ([] as (readonly [number, number, number, number] | undefined)[])
				: undefined;
		for (const ch of boxes
			? str.normalize("NFD").replaceAll(/[\u0300-\u036F]/g, "")
			: "") {
			const b = ch === " " ? undefined : glyphs![ch];
			if (ch !== " " && !b) {
				boxes!.length = 0;
				break;
			}
			boxes!.push(b);
		}
		const rowH = Math.max(0, ...(boxes ?? []).map((b) => (b ? b[3] : 0)));
		if (boxes && boxes.length > 0 && rowH > 0) {
			// (In the team's own lettering.)
			const top = GLYPHS_FROM * art!.scale;
			const k = (size * ppf * CAP) / rowH;
			cap = rowH * k;
			for (const b of boxes) {
				const bw = (b ? b[2] : rowH * 0.4) * k;
				if (b) {
					letters.push({
						at: length + bw / 2,
						w: bw,
						draw: (s) =>
							g.drawImage(
								glyphPic!,
								b[0],
								b[1] - top,
								b[2],
								b[3],
								(-bw * s) / 2,
								(-b[3] * k) / 2,
								bw * s,
								b[3] * k,
							),
					});
				}
				length += bw + rowH * nameGap * k;
			}
			length -= rowH * nameGap * k;
		} else {
			const px = size * ppf;
			g.font = `bold ${px}px "Arial Narrow", "Helvetica Neue", Arial, sans-serif`;
			cap = px * CAP;
			const wide = 0.92 * narrowFor(cap);
			for (const ch of str) {
				const cw = g.measureText(ch).width * wide;
				if (ch !== " ") {
					letters.push({
						at: length + cw / 2,
						w: cw,
						draw: (s) => {
							g.scale(wide * s, 1);
							g.fillText(ch, 0, 0);
						},
					});
				}
				length += cw;
			}
		}
		if (letters.length === 0) {
			return undefined;
		}
		// The circle: how sharply it may bend, at most - the least circle
		// that clears the number. (The team's, and where its top is: see
		// below.)
		const gap = NAME_GAP * numberH;
		const bendMost =
			1 /
			Math.max(
				NAME_RADIUS_LEAST * numberH,
				(number ? number.half : 0) + cap / 2 + gap,
			);
		// How far out across his back a letter may come, at row y: clear of
		// the trim round his armholes by a little more than its width, every
		// way - outside each armhole grown by that all round, and as far in
		// from his side under it (on a warm-up top, as wide as a name is set).
		const hole = armholesOf(body, look.real === true);
		const clear = body.H * (TRIM * fit.trimWidth + UNDER_TRIM);
		const ea = hole.side - hole.strap + clear;
		const eb = hole.top - hole.pit + clear;
		const roomAt = (y: number) => {
			if (warmup) {
				return (aS * L.name.maxW * ppf) / 2;
			}
			const up = Math.min(0, u0 - y / ppf - hole.top) / eb;
			const room = Math.min(
				hole.side - clear,
				hole.side - ea * Math.sqrt(Math.max(0, 1 - up * up)),
			);
			return aS * Math.asin(Math.max(0, Math.min(1, room / aS))) * ppf;
		};
		// Where a letter goes: its middle, `a` along the line from the line's
		// middle, on a circle bending `bend` (from the back's middle), and how
		// far it is turned.
		const spot = (a: number, bend: number) => {
			const turn = a * bend;
			return bend > 0
				? {
						x: Math.sin(turn) / bend,
						y: yTop + (1 - Math.cos(turn)) / bend,
						turn,
					}
				: { x: a, y: yTop, turn: 0 };
		};
		// (Whether a letter turned so, its middle there, comes within `gap`
		// of the number: separate from it along no side of either.)
		const onNumber = (
			x: number,
			y: number,
			c: number,
			sn: number,
			hw: number,
			hh: number,
		) => {
			if (!number) {
				return false;
			}
			const ex = number.half + gap;
			const ey = (number.bottom - number.top) / 2 + gap;
			const dx = x;
			const dy = y - (number.top + number.bottom) / 2;
			for (const [nx, ny] of [
				[1, 0],
				[0, 1],
				[c, sn],
				[sn, -c],
			] as const) {
				const reach =
					hw * Math.abs(c * nx + sn * ny) +
					hh * Math.abs(sn * nx - c * ny) +
					ex * Math.abs(nx) +
					ey * Math.abs(ny);
				if (Math.abs(dx * nx + dy * ny) > reach) {
					return false;
				}
			}
			return true;
		};
		const fits = (bend: number, s: number) => {
			for (const l of letters) {
				const { x, y, turn } = spot((l.at - length / 2) * s, bend);
				if (Math.abs(turn) > NAME_TURN) {
					return false;
				}
				const c = Math.cos(turn);
				const sn = Math.sin(turn);
				const hw = (l.w * s) / 2;
				const hh = cap / 2;
				for (const [p, q] of [
					[1, 1],
					[1, -1],
					[-1, 1],
					[-1, -1],
				] as const) {
					const cx = x + p * hw * c + q * hh * sn;
					const cy = y + p * hw * sn - q * hh * c;
					if (
						Math.abs(cx) > roomAt(cy) ||
						(number && cy > (number.top + number.bottom) / 2)
					) {
						return false;
					}
				}
				if (onNumber(x, y, c, sn, hw, hh)) {
					return false;
				}
			}
			return true;
		};
		// The team's circle if the name fits it, else the nearest that it
		// fits; narrowed only as little as lets it fit one.
		const bends = Array.from({ length: 33 }, (_, i) => (bendMost * i) / 32);
		if (bendTeam < bendMost) {
			bends.push(bendTeam);
		}
		bends.sort((p, q) => Math.abs(p - bendTeam) - Math.abs(q - bendTeam));
		const bendFor = (s: number) => bends.find((bend) => fits(bend, s));
		// (If even its narrowest fits no circle, its length is not what keeps
		// it from fitting: it is left as wide as it is set.)
		const narrowest = 0.35;
		let s = 1;
		let bend = bendFor(1);
		if (bend === undefined && bendFor(narrowest) !== undefined) {
			let lo = narrowest;
			let hi = 1;
			for (let i = 0; i < 12; i++) {
				const mid = (lo + hi) / 2;
				if (bendFor(mid) !== undefined) {
					lo = mid;
				} else {
					hi = mid;
				}
			}
			s = lo;
			bend = bendFor(lo);
		}
		// (Dry: none at all, if it fits no circle even at its narrowest - so
		// the number is set lower for it, see letterSheet.)
		if (dry) {
			return bend === undefined ? 0 : s;
		}
		bend ??= Math.min(bendTeam, bendMost);
		g.save();
		g.textAlign = "center";
		g.textBaseline = "middle";
		g.fillStyle = color;
		for (const l of letters) {
			const { x, y, turn } = spot((l.at - length / 2) * s, bend);
			for (const x0 of [0, w]) {
				g.save();
				g.translate(x0 + x, y);
				g.rotate(turn);
				l.draw(s);
				g.restore();
			}
		}
		g.restore();
		return s;
	};
	// Where up his jersey (feet) a row of its picture is, and the other way.
	const wrap = wrapsFor(body).jersey;
	const span = wrap.top - wrap.bottom;
	const rowAt = (U: number) =>
		ART_JERSEY.y +
		Math.max(0, Math.min(1, (wrap.top - U) / span)) * (ART_JERSEY.h - 1);
	const upAt = (row: number) =>
		wrap.top - ((row - ART_JERSEY.y) / (ART_JERSEY.h - 1)) * span;
	// Which rows of a panel of its picture have something painted across the
	// middle third of it - a word, a logo: a run unlike the color most of
	// that third is.
	const paintedRows = (panel: { x: number; w: number }): boolean[] => {
		const { data, scale } = art!;
		const W = ART_W * scale;
		const from = Math.ceil(panel.x + panel.w / 3);
		const to = Math.floor(panel.x + (2 * panel.w) / 3);
		const at = (x: number, y: number) =>
			(Math.floor((y + 0.5) * scale) * W + Math.floor((x + 0.5) * scale)) * 4;
		// (Clear is the plain color too: see kitArt.ts.)
		const seen = new Map<number, { n: number; o: number }>();
		for (let y = 0; y < ART_JERSEY.h; y += 2) {
			for (let x = from; x < to; x += 2) {
				const o = at(x, ART_JERSEY.y + y);
				if (data[o + 3]! <= 200) {
					continue;
				}
				const key =
					((data[o]! >> 4) << 8) |
					((data[o + 1]! >> 4) << 4) |
					(data[o + 2]! >> 4);
				const had = seen.get(key);
				if (had) {
					had.n += 1;
				} else {
					seen.set(key, { n: 1, o });
				}
			}
		}
		let plain: { n: number; o: number } | undefined;
		for (const color of seen.values()) {
			if (!plain || color.n > plain.n) {
				plain = color;
			}
		}
		return Array.from({ length: ART_JERSEY.h }, (_, y) => {
			let n = 0;
			for (let x = from; x < to; x++) {
				const o = at(x, ART_JERSEY.y + y);
				if (
					data[o + 3]! > 200 &&
					Math.abs(data[o]! - data[plain!.o]!) +
						Math.abs(data[o + 1]! - data[plain!.o + 1]!) +
						Math.abs(data[o + 2]! - data[plain!.o + 2]!) >
						90
				) {
					n += 1;
				}
			}
			return n >= panel.w / 12;
		});
	};
	// How low on his back (in feet up it) its picture has something painted
	// across it between `top` and `bottom` (feet up it): a word where the
	// names would go (Air Force's FALCONS).
	const paintedLow = (top: number, bottom: number) => {
		if (!art) {
			return undefined;
		}
		const low = paintedRows(ART_PANELS.back).lastIndexOf(
			true,
			Math.ceil(rowAt(bottom)) - ART_JERSEY.y,
		);
		return low < Math.floor(rowAt(top)) - ART_JERSEY.y || low < 0
			? undefined
			: upAt(ART_JERSEY.y + low + 1);
	};
	// The chest: the team's name over the number - unless his uniform is a
	// picture, which has its own. A warm-up top: the team's logo alone, or
	// failing that its name.
	const L = LETTERING;
	const printed = body.H * printedOf(body);
	const crest = warmup ? look.crest : undefined;
	// (None, on a jersey with none there - see KitFit.noChestNumber.)
	if (!warmup && !fit.noChestNumber) {
		// (Across his front as the picture is: flat, so round him by asin.)
		const across = (fit.numberAcross * wrap.frontS) / aS;
		let size = printed * L.number.size * fit.numberSize;
		let u = T * (L.number.u + fit.numberUp);
		// The room it has: from whatever is painted over it on his picture
		// (under his collar), or the team's name the game letters there, down
		// to whatever is painted under it. (None said, if it is on something
		// painted - inside a logo, on a stripe - or on his side of his chest:
		// there it is as set.)
		let over: number | undefined;
		let under: number | undefined;
		let free = true;
		if (!art) {
			over = T * L.wordmark.u - (printed * L.wordmark.size * CAP) / 2;
		} else if (Math.abs(fit.numberAcross) >= 0.1) {
			free = false;
		} else {
			const painted = paintedRows(ART_PANELS.front);
			const middle = Math.round(rowAt(u)) - ART_JERSEY.y;
			free = !painted[middle];
			if (free) {
				const collar =
					rowAt(
						shouldersOf(body) -
							neckHeight(body) *
								(fit.neck
									? Math.max(fit.neck.depth, fit.neck.point)
									: NECK_V.depth) -
							body.H * (TRIM * fit.trimWidth + UNDER_TRIM),
					) - ART_JERSEY.y;
				const above = painted.lastIndexOf(true, middle);
				if (above >= collar) {
					over = upAt(ART_JERSEY.y + above + 1);
				}
				const below = painted.indexOf(true, middle);
				if (below >= 0) {
					under = upAt(ART_JERSEY.y + below);
				}
			}
		}
		if (free) {
			if (fit.drawn) {
				// (Its top where the drawing has it.)
				const top = u + (size * CAP) / 2;
				size = printed * L.number.size * chestSizeOf(fit);
				u = top - (size * CAP) / 2;
			}
			if (over !== undefined && under !== undefined) {
				size = Math.min(size, (over - under) / (1 + 2 * CHEST_ROOM) / CAP);
			}
			const tall = size * CAP;
			// (As close under the team's name as a real one's, or midway to
			// whatever is close under it; never lower than set.)
			if (over !== undefined && !fit.drawn) {
				u = Math.max(
					u,
					over -
						Math.max(
							tall * (0.5 + CHEST_GAP),
							under !== undefined && over - under < 2 * tall
								? (over - under) / 2
								: 0,
						),
				);
			}
			// (And clear of both.)
			const clear = tall * (0.5 + CHEST_ROOM);
			if (under !== undefined) {
				u = Math.max(u, under + clear);
			}
			if (over !== undefined) {
				u = Math.min(u, over - clear);
			}
		}
		text(
			look.jerseyNumber,
			w / 2 + Math.asin(Math.max(-1, Math.min(1, across))) * aS * ppf,
			u,
			size,
			true,
			aS * L.number.maxW * Math.max(1, fit.numberSize),
		);
	}
	if (crest && crest.width > 0 && crest.height > 0) {
		const on = look.printed ? PRINTED : CREST;
		const k = Math.min(
			(aS * on.maxW * ppf) / crest.width,
			(printed * on.size * ppf) / crest.height,
		);
		const cw = crest.width * k;
		const ch = crest.height * k;
		g.drawImage(crest, w / 2 - cw / 2, (u0 - T * on.u) * ppf - ch / 2, cw, ch);
	} else if (!art) {
		text(
			look.wordmark.toUpperCase(),
			w / 2,
			T * L.wordmark.u,
			printed * L.wordmark.size,
			false,
			aS * L.wordmark.maxW,
			kit.chest,
		);
	}
	// How low on his back (in feet up it) something painted in its middle
	// under his collar comes, if it starts as high as `nameTop` and ends well
	// over `numberTop` - a league's logo, on many: the middle of the back
	// unlike its two sides, they alike, for a few rows (not a stripe or a
	// pattern down it).
	const logoOver = (nameTop: number, numberTop: number) => {
		if (!art) {
			return undefined;
		}
		const W = ART_W * art.scale;
		const mid = ART_PANELS.back.x + ART_PANELS.back.w / 2;
		const at = (x: number, y: number) =>
			(Math.floor((y + 0.5) * art.scale) * W +
				Math.floor((x + 0.5) * art.scale)) *
			4;
		const unlike = (o: number, p: number) =>
			Math.abs(art.data[o]! - art.data[p]!) +
			Math.abs(art.data[o + 1]! - art.data[p + 1]!) +
			Math.abs(art.data[o + 2]! - art.data[p + 2]!);
		const painted = (y: number) => {
			const l = at(mid - 12, y);
			if (unlike(l, at(mid + 12, y)) >= 40) {
				return false;
			}
			for (let dx = -3; dx <= 3; dx++) {
				const o = at(mid + dx, y);
				if (art.data[o + 3]! > 200 && unlike(o, l) > 90) {
					return true;
				}
			}
			return false;
		};
		const longest = ((ART_JERSEY.h - 1) * body.H * 0.05) / span;
		const first = rowAt(nameTop);
		let end: number | undefined;
		let run: [number, number] | undefined;
		for (
			let y = Math.floor(rowAt(nameTop + body.H * 0.03));
			y <= Math.ceil(rowAt(numberTop));
			y++
		) {
			if (painted(y)) {
				run = run ? [run[0], y] : [y, y];
			} else if (run && y - run[1] > 2) {
				if (
					run[0] <= first &&
					run[1] - run[0] >= 2 &&
					run[1] - run[0] < longest
				) {
					end = run[1];
				}
				run = undefined;
			}
		}
		return end === undefined ? undefined : upAt(end + 1);
	};
	// The back, across the ends of the sheet: his name over a bigger number
	// (on a warm-up top, plain, in the color its front is lettered in).
	const nameU = T * (L.name.u + fit.nameUp);
	const onBack = !warmup && art?.fit ? ON_BACK : { number: 1, name: 1 };
	// (A real jersey's lettering is the one size whoever wears it: on a man
	// taller than most a little smaller for him, on a small one bigger - his
	// height against the usual, as bodyOf draws him.)
	const ofHim = (TYPICAL_BODY.H / body.H) ** 0.8;
	const nameSize = printed * L.name.size * fit.nameSize * onBack.name * ofHim;
	const nameColor = warmup ? kit.chest : kit.name;
	let numberSize =
		printed * L.backNumber.size * fit.backSize * onBack.number * ofHim;
	let numberU = T * (L.backNumber.u + fit.backUp);
	let numberW =
		aS * L.backNumber.maxW * Math.max(1, fit.backSize * onBack.number);
	if (!warmup) {
		// (Too wide - see NUMBER_WIDEST: how wide it is, off the sheet, at
		// its size and never narrowed; in the game's own type, drawn 0.92 as
		// wide as maxW is measured in.)
		const typed =
			backGlyphs !== undefined &&
			glyphPic !== undefined &&
			[...look.jerseyNumber].every((ch) => backGlyphs[ch] !== undefined);
		const most = aS * NUMBER_WIDEST;
		const smaller = (str: string) => {
			const wide = text(
				str,
				-w,
				numberU,
				numberSize,
				false,
				aS * 100,
				undefined,
				0,
				undefined,
				{ type: backGlyphs },
			);
			const across = wide ? (2 * wide.half) / ppf : 0;
			return across > most ? (most / across) ** NUMBER_GIVE : 1;
		};
		const k = smaller(look.jerseyNumber);
		if (k < 1) {
			numberSize *= k;
			numberW = Math.min(numberW, most / (typed ? 1 : 0.92));
		} else if (look.jerseyNumber.length === 1) {
			// (One digit no taller than two, as on a real jersey: as tall as
			// SINGLE_AS is set.)
			numberSize *= smaller(SINGLE_AS);
		}
	}
	// (A picture's name over the number bent the other way, as no real one
	// is, is set round the circle too - straight, if it fits.)
	const over = nameU > numberU;
	// His name over it round its circle (see backName): the row the middles
	// of its top letters are on - as high as a name of six letters on the
	// team's circle reaches, its ends where the picture sets them, under the
	// collar - and how sharply the team's circle bends (a straight name's,
	// not at all). The number under it far enough for the circle to come
	// round it, as a real one's is.
	const numberH = numberSize * CAP * ppf;
	const nameCap = nameSize * CAP * ppf;
	const bendTeam =
		fit.nameArch > 0 ? fit.nameArch / (USUAL_ARCH * NAME_RADIUS * numberH) : 0;
	const nameAt = (highest: number, cap = nameCap) =>
		Math.max(
			highest + cap / 2,
			(u0 - nameU) * ppf -
				(bendTeam > 0
					? (1 - Math.cos(Math.min(Math.PI / 2, 2.1 * cap * bendTeam))) /
						bendTeam
					: 0),
		);
	// (Under anything painted on his back where its top letters would be -
	// a league's logo under his collar.)
	const logo = over
		? logoOver(
				u0 - (nameAt(backTop) - nameCap / 2) / ppf,
				numberU + numberSize * CAP * 0.5,
			)
		: undefined;
	const highest =
		logo === undefined
			? backTop
			: Math.max(backTop, (u0 - logo + body.H * UNDER_TRIM * 0.5) * ppf);
	let nameTop = nameAt(highest);
	// His number, its middle u up his back (at x -w: off the sheet, only
	// to see where it would be).
	const numberAt = (u: number, x: number) =>
		text(
			look.jerseyNumber,
			x,
			u,
			numberSize,
			!warmup,
			numberW,
			warmup ? kit.chest : kit.number,
			0,
			backTop,
			{ type: backGlyphs },
		);
	// (None, on a jersey that has no names - see KitFit.noName.)
	const lastName = fit.noName ? "" : look.lastName.toUpperCase();
	let nameK = 1;
	if (over) {
		// As close under his name as most teams set it - or lower, as far as
		// the Hawks', if that lets a long name come round it in letters as
		// big as ever; or, failing that, the name a little smaller (no
		// smaller than names were before they grew - see ON_BACK); and only
		// then narrowed (see backName).
		let best: { u: number; top: number; k: number; s: number } | undefined;
		const numberLow = tuckOf(body) + body.H * NUMBER_CLEAR;
		search: for (const k of NAME_SMALLER) {
			for (const room of NAME_ROOMS) {
				const top = nameAt(highest, nameCap * k);
				const u = u0 - (top + numberH * (room + 0.5)) / ppf;
				// (Never so far under it that it is down in his shorts.)
				if (best && u - numberH / ppf / 2 < numberLow) {
					break;
				}
				const box = numberAt(u, -w);
				const s =
					backName(
						lastName,
						nameSize * k,
						nameColor,
						box,
						box ? box.bottom - box.top : numberH,
						top,
						bendTeam,
						true,
					) ?? 1;
				if (!best || s > best.s) {
					best = { u, top, k, s };
				}
				if (s >= NAME_NARROWED) {
					break search;
				}
			}
		}
		numberU = best!.u;
		nameTop = best!.top;
		nameK = best!.k;
		// (No names, but a word painted where they would go: the number as
		// far under it as under a name.)
		const word = fit.noName
			? paintedLow(u0 - backTop / ppf, numberU - numberH / ppf / 2)
			: undefined;
		if (word !== undefined) {
			numberU = Math.min(numberU, word - (numberH / ppf) * (WORD_GAP + 0.5));
		}
	}
	let number: LineBox | undefined;
	for (const x of [0, w]) {
		number = numberAt(numberU, x);
	}
	if (over) {
		backName(
			lastName,
			nameSize * nameK,
			nameColor,
			number,
			number ? number.bottom - number.top : numberH,
			nameTop,
			bendTeam,
		);
	} else {
		// (Under his number: as the picture has it.)
		for (const x of [0, w]) {
			text(
				lastName,
				x,
				nameU,
				nameSize,
				false,
				aS * L.name.maxW,
				nameColor,
				fit.nameArch,
				backTop,
				{ tall: true, spaced: nameGap },
			);
		}
	}
	return cv;
};

// Where the parts of his uniform start and stop, in feet on his torso: U up
// his spine from his hips, S to his left, F forward.
export type Cut = {
	waist: number;
	band: number;
	// The armholes: an ellipse round the top of each side, from the strap's
	// outer edge (strap) down to the armpit (pit), out past his side (side).
	strap: number;
	side: number;
	top: number;
	pit: number;
	// The neck: a scoop in front down to vAt below the top of his
	// shoulders, as round as neckRound (1, a V), a point down its middle to
	// neckPoint below them, its sides straight up to where they would meet
	// his shoulders neckPointIn from the middle; a shallow scoop (backAt)
	// behind; neckIn either side of the middle (see kitArt.ts KitNeck: the
	// game's V, unless his team's picture says how its neck is cut). Its
	// trim neckTrim times the armholes' (see trim).
	neckIn: number;
	vAt: number;
	neckRound: number;
	neckPoint: number;
	neckPointIn: number;
	backAt: number;
	// How far out from his neck his jersey starts (feet, along the cloth),
	// over his shoulders and behind him (see neckOutOf).
	neckOut: number;
	neckOutBack: number;
	neckTrim?: number;
	trim: number;
	// How far up his shin from his ankle his socks come, as he stands.
	sockUp: number;
	// How far up it a brace on his ankle comes (see worn.ts BRACE_TOP).
	braceUp: number;
	// How far down his thigh his shorts come (of it).
	hem: number;
	sole: number;
	// How high a sneaker comes up his ankle (the mesh's: see meshBody.ts).
	shoeTop: number;
	hipStripe: number;
	// A suit's open front, his tie down the middle of it.
	open: number;
};

// ---- what the camera sees of him ---------------------------------------------

// His frame as the camera sees it: which way on him the sprite's right, down
// and toward the camera are - and, the floor being seen from above, how much
// higher a point nearer the camera must be to stay on the same pixel.
export type Frame = { rt: V3; dn: V3; tw: V3; zs: number; kap: number };

export type Built = {
	masses: Mass[];
	joins: { a: number; b: number; x: number; y: number; reach: number }[];
	frame: Frame;
	cut: Cut;
	pel: V3;
	spine: V3;
	fwd: V3;
	sheet?: Sheet;
	// A uniform drawn from a picture: how it wraps round his jersey and
	// shorts.
	wraps?: { jersey: ArtWrap; shorts: ArtWrap };
	// Up in front of his face: these arms (and the ball), drawn over his head.
	late: boolean[];
	headDepth: number;
	head: { x: number; y: number; r: number };
	// Which way each palm faces.
	pn: [V3, V3];
	// And which way each hand points, wrist to fingers; and how each is held
	// (see handRig.ts).
	hd: [V3, V3];
	fingers: [FingersOn, FingersOn];
	// Undoing his upper body's turn (see turnUpper), by how far up his
	// torso: TURN_STEPS + 1 matrices about his hips, if he is turned.
	untwist?: Float64Array;
	// Sprite pixels to a foot, at his middle.
	k: number;
	// His skeleton as posed, and where a point of him lands on the sprite;
	// his pose (see poseOf).
	sk: Skeleton;
	P: (v: V3) => Seen;
	q: ReturnType<typeof poseOf>;
};

// How his hands are held (see handMasses).
type Grip = HandGrip;

// Running, his hands are loose fists; with the ball, spread on it; pointing,
// a finger out; strolling or standing about, relaxed, fingers a little
// curled. Otherwise open: ready for the ball, or for him.
const RELAXED = new Set<string>([
	"jog",
	"walk",
	"back",
	"drift",
	"talk",
	"interview",
	"mic",
	"micLow",
	"micOut",
	"easy",
	"hips",
	"stretch",
	"shakeOut",
	"shortsTug",
	"soleWipe",
	"crossed",
	"sit",
	"kneel",
	"kneelDown",
	"kneelLap",
	"kneelShy",
	"hurt",
	"hurtKnee",
	"hurtAnkle",
	"hurtHead",
	"hurtHand",
	"hurtArm",
	"fall",
	"follow",
	...waysOf("follow"),
	"screenWide",
]);
// How far a thigh is from upright (0, upright, to 1, level) before the leg
// of his shorts starts to hang off it, and how far (thigh widths) it hangs
// with the thigh level.
const SAG_FROM = 0.35;
const SAG = 0.9;
// A hand up at a shot or a block, or slapping a teammate's: its fingers
// spread wide, palm to it. (A low five's swung down to it.)
const SPLAY = new Set<string>([
	"contest",
	"contestTwo",
	"contestFace",
	"block",
	"blockTwo",
	"chaseDown",
	"blockSwat",
	"tipShot",
	"highFive",
	"hackHandsUp",
]);
const SPLAY_UP = 0.5;
const LOW_FIVE = [0.12, 0.62] as const;
const splayed = (st: PlayerState, which: "R" | "L", h: V3) =>
	(SPLAY.has(st.anim) && h.u > SPLAY_UP) ||
	(st.anim === "lowFive" &&
		which === "R" &&
		st.phase > LOW_FIVE[0] &&
		st.phase < LOW_FIVE[1]);
// Up for a board: both hands spread and cupped for the ball.
const REACH = new Set<string>([
	"board",
	"boardTuck",
	"boardSplit",
	"boardHigh",
	"boardOne",
	"rebound",
	"lobLayup",
	"lobLayupTwo",
]);
const REACH_UP = 0.3;
// AN OFFICIAL'S HANDS, as the signal has them: the whistle a fist straight
// up, or, no foul, his hand flat; a charge a fist punched out; a travel the
// fists rolled; a three three fingers up; a push both palms out; so many
// shots, so many fingers.
const SIGNAL_UP = 0.5;
const signalOf = (
	anim: string,
	up: number,
	which: "R" | "L",
): Grip | undefined =>
	// (And a microphone, a camera, in his hand: his fingers round it - the
	// lens cupped in the other.)
	(anim === "mic" || anim === "micLow") && which === "R"
		? "fist"
		: (anim === "kneelShoot" ||
					anim === "shootStand" ||
					anim === "kneelLap" ||
					anim === "kneelShy") &&
			  which === "R"
			? "fist"
			: anim === "kneelShoot" || anim === "shootStand"
				? "target"
				: anim === "signalCharge" || anim === "travel"
					? "fist"
					: anim === "signalUp" && up > SIGNAL_UP
						? "fist"
						: (anim === "threeUp" || anim === "signalTry") && up > SIGNAL_UP
							? "three"
							: which === "R" && SHOTS_SHOWN[anim]
								? SHOTS_SHOWN[anim]
								: anim === "signalPush"
									? "splay"
									: FLAT_HANDS.has(anim)
										? "flat"
										: undefined;
// (Open, the fingers together.)
const FLAT_HANDS: ReadonlySet<string> = new Set([
	"signalStop",
	"signalChop",
	"explain",
	"calm",
]);
// (How many at the line, on his fingers.)
const SHOTS_SHOWN: Partial<Record<string, Grip>> = {
	signalOne: "point",
	signalTwo: "two",
	signalThree: "three",
	// (A finger round in the air: to be looked at again.)
	signalReview: "point",
};
// Hung on the rim this far (see onRim): his hands hooked over it.
const HOOK_ON = 0.5;
const hooks = (st: PlayerState, which: "R" | "L"): boolean =>
	((st.dunk?.grip ?? 0) > HOOK_ON &&
		(!oneOnRim(st) || which === (st.mirror ? "L" : "R"))) ||
	((st.slam?.lip ?? 0) > HOOK_ON &&
		(gripOf(st.anim) === "two" || which === (st.mirror ? "L" : "R")));
// Hands clasped with another man's, from when to when, and which: a dap's
// right hand; both, pulling a man up off the floor or being pulled up.
const CLASP = new Map<string, readonly [number, number, "R" | "RL"]>([
	["dap", [0.28, 0.78, "R"]],
	["dapPat", [0.28, 0.78, "R"]],
	["dapHug", [0.14, 0.86, "R"]],
	["shake", [0.24, 1, "R"]],
	["shakeHeld", [-1, 2, "R"]],
	["shakeOff", [-1, 0.3, "R"]],
	["helpUp", [0.2, 0.82, "RL"]],
	["pulledUp", [0.18, 0.8, "RL"]],
]);
const clasped = (st: PlayerState, which: "R" | "L") => {
	const at = CLASP.get(st.anim);
	return (
		at !== undefined &&
		at[2].includes(which) &&
		st.phase > at[0] &&
		st.phase < at[1]
	);
};
// IN PLAY: what a man does with the ball live - on it, off it, after it -
// his hands ready for it, or for his man (open, his fingers spread), where
// nothing else says how they are held. Anything else a man does - sat, stood
// about, talking, in a room, on a stage - his hands are relaxed as a
// man's at rest are (his fingers a little curled), but thrown up over his
// shoulders: open.
const IN_PLAY = new Set<string>([
	"block",
	"blockSwat",
	"blockTwo",
	"chaseDown",
	"board",
	"boardHigh",
	"boardOne",
	"boardSplit",
	"boardTuck",
	"boxOut",
	"boxOutHigh",
	"boxOutWide",
	"bump",
	"getOver",
	"callBall",
	"carry",
	"catch",
	"catchHigh",
	"catchLow",
	"catchSide",
	"chargeDown",
	"chargeDownFold",
	"closeout",
	"contest",
	"contestFace",
	"contestTwo",
	"crossBackL",
	"crossBackR",
	"crossBackWrapL",
	"crossBackWrapR",
	"crossFrontL",
	"crossFrontR",
	"crossFrontWideL",
	"crossFrontWideR",
	"crossLegsL",
	"crossLegsLowL",
	"crossLegsLowR",
	"crossLegsR",
	"dribble",
	"dribbleHesi",
	"dribbleHesiBack",
	"dribbleIdle",
	"dribbleIdleLow",
	"dribbleIdleRock",
	"dribbleInOutBigL",
	"dribbleInOutBigR",
	"dribbleInOutL",
	"dribbleInOutR",
	"dribbleJab",
	"dribbleJabDeep",
	"dribbleRocker",
	"dribbleShake",
	"dribbleWalk",
	"dunk",
	"dunk1",
	"dunk1Wing",
	"dunk360",
	"dunkKnee",
	"dunkPump",
	"dunkPump1",
	"euroStep",
	"euroStepHigh",
	"fade",
	"fadeOne",
	"fight",
	"fingerRoll",
	"floater",
	"floaterKick",
	"guard",
	"hack",
	"hackBody",
	"hackHandsUp",
	"hackTwo",
	"heave",
	"help",
	"hold",
	"hook",
	"hookSky",
	"jab",
	"jabRip",
	"laneSet",
	"laneSetHips",
	"laneSetUp",
	"layup",
	"layupClutch",
	"layupHop",
	"lobLayup",
	"lobLayupTwo",
	"offFeet",
	"reel",
	"pass",
	"passBehind",
	"passBounce",
	"passBouncePush",
	"passBounceSide",
	"passBounceSnap",
	"passBounceWide",
	"passBounceWrap",
	"passDump",
	"passNoLook",
	"passOutlet",
	"passOverhead",
	"passPush",
	"passSide",
	"passSnap",
	"passTouch",
	"passWhip",
	"passWide",
	"passWrap",
	"pickup",
	"poke",
	"pokeChop",
	"pokeSwipe",
	"post",
	"postUp",
	"postUpSeal",
	"postUpTarget",
	"powerLayup",
	"protest",
	"protestArm",
	"protestShrug",
	"protestUp",
	"reach",
	"reachSwipe",
	"ready",
	"rebound",
	"reverseLayup",
	"scoop",
	"screen",
	"screenChest",
	"screenWide",
	"setShot",
	"shimmy",
	"shoot",
	"shootKick",
	"shootSplit",
	"shotFake",
	"shotFakeBig",
	"shuffle",
	"sideStep",
	"signalBlock",
	"signalHit",
	"signalHold",
	"signalSide",
	"signalCount",
	"slide",
	"snatch",
	"spinMove",
	"spinMoveDeep",
	"spotUp",
	"spotUpLow",
	"stance",
	"stanceDeny",
	"stanceHands",
	"stancePoint",
	"stanceWide",
	"stepBack",
	"stepBackLow",
	"strip",
	"stumble",
	"takeCharge",
	"takeChargeFold",
	"tip",
	"tipSet",
	"tipShot",
	"tomahawk",
	"tomahawkTwo",
	"toss",
	"triple",
	"tripleHigh",
	"tripleSweep",
	"waveBall",
	"windmill",
]);
// WHERE HIS POSE PUTS HIS HAND, ITS SHAPE THERE (see poses.ts): folded, his
// right round his left arm, his left tucked in under his right; laid on his
// knee, his hip, someone's back, his head - or his hands together low in
// front of him - relaxed over it; flat on his chest, over his face or eyes,
// pressed together under his chin, in the T of a timeout - flat, his
// fingers together. (Gripping something held up in front of him, as
// handAt has it.) Undefined: nothing of his pose's at it.
const PLACED_AT = 0.5;
// (Thrown up: his wrist so far over his shoulder, of his upper arm - up
// over his head, not at his chin making a point.)
const RAISED = 0.6;
// (`near`: his right hand, the pose's near side - its sides already his
// own, turned the other way round or not: see poses.ts mirror.)
const placedGrip = (q: Pose, near: boolean): Grip | undefined => {
	const own = (n: number, f: number) => (near ? n : f) > PLACED_AT;
	if (own(q.foldN, q.foldF)) {
		return near ? "clasp" : "relaxed";
	}
	if (own(q.heartN, q.heartF) || own(q.faceN, q.faceF) || own(q.teeN, q.teeF)) {
		return "flat";
	}
	if (q.hung > PLACED_AT) {
		return "fist";
	}
	if (q.clasp > PLACED_AT && q.claspGrip < PLACED_AT) {
		// (Pressed together up at his chin, the fingers up: flat. Lower, one
		// hand in the other - the near one over the other, round it.)
		return q.claspUp > -0.5 ? "flat" : near ? "clasp" : "relaxed";
	}
	if (
		own(q.onKneeN, q.onKneeF) ||
		own(q.onHipN, q.onHipF) ||
		own(q.hugN, q.hugF) ||
		own(q.onHeadN, q.onHeadF)
	) {
		return "relaxed";
	}
	return undefined;
};
// The acts with his palms turned up to the roof - asking, or lifting - and
// how far `which` of his hands is turned in one of them at the moment (0 to 1:
// over as his arms come up for it, back as they go down).
const PALMS_UP: ReadonlySet<AnimName> = new Set<AnimName>([
	"protest",
	"protestShrug",
	"armsSpread",
	"crowdUp",
]);
const palmsUp = (st: PlayerState, which: "R" | "L"): number => {
	const as = st.arm?.as;
	const on =
		as && (st.arm!.both || st.arm!.hand === which)
			? PALMS_UP.has(as.anim)
				? as.phase
				: undefined
			: PALMS_UP.has(st.anim)
				? st.phase
				: undefined;
	return on === undefined
		? 0
		: Math.min(1, Math.max(0, Math.min(on, 1 - on) / 0.18)) *
				(as ? st.arm!.w : 1);
};
const ACT_GRIP: Partial<Record<AnimName, Grip>> = {
	flex: "fist",
	fistLow: "fist",
	fingerWag: "point",
	dismiss: "relaxed",
	protestShrug: "relaxed",
	clapHard: "flat",
};
const gripFor = (
	st: PlayerState,
	which: "R" | "L",
	holding: boolean,
	q?: Pose,
	raised = false,
): Grip => {
	if (st.grips) {
		return st.grips[which === "R" ? 0 : 1];
	}
	// (With an act's arms, on the move: that act's hands - see evaluate.ts
	// ArmPose `as`.)
	const on = st.arm;
	if (on?.as && on.w > 0.5 && (on.both || on.hand === which)) {
		return (
			ACT_GRIP[on.as.anim] ?? (q && placedGrip(q, which === "R")) ?? "open"
		);
	}
	// (What that hand is saying: one arm's, or his other one's with it.)
	const said = st.arm?.hand === which ? st.arm : st.arm?.other;
	if (
		(said?.point && st.arm!.w > 0.5) ||
		(which === "R" &&
			(st.anim === "point" ||
				st.anim === "stancePoint" ||
				st.anim === "shush" ||
				st.anim === "iceVeins" ||
				(st.anim === "thanks" && st.phase > 0.15 && st.phase < 0.85)))
	) {
		return "point";
	}
	if (holding) {
		return "ball";
	}
	// (Celebrating on the run: a fist, three fingers.)
	if (said?.grip && st.arm!.w > 0.5) {
		return said.grip;
	}
	// Up for a pass on its way to him: spread wide and cupped for it.
	if ((st.target ?? 0) > 0.4) {
		return "target";
	}
	if (
		st.anim === "run" ||
		st.anim === "sprint" ||
		st.anim === "flex" ||
		st.anim === "fistPump" ||
		st.anim === "roar" ||
		st.anim === "roarUp" ||
		st.anim === "celebrateBoth" ||
		st.anim === "chestPound" ||
		st.anim === "jerseyTug" ||
		st.anim === "screen"
	) {
		return "fist";
	}
	const placed = q && placedGrip(q, which === "R");
	if (placed) {
		return placed;
	}
	// (On his dribble, the hand that hasn't got it hangs loose off his arm,
	// its fingers curled - nothing for it to be ready for.)
	if (st.dribble !== undefined && st.dribbleHand !== which && !raised) {
		return "relaxed";
	}
	// (On the bench: round his bottle, a fist, sat at rest - see
	// benchHeld.ts.)
	const bench = benchGrip(st, which);
	if (bench) {
		return bench;
	}
	if (RELAXED.has(st.anim)) {
		return "relaxed";
	}
	return IN_PLAY.has(st.anim) || isJumperAnim(st.anim) || raised
		? "open"
		: "relaxed";
};

// How much of his upper body's turn a point of his torso t up his spine
// (0 his hips, 1 his chest) takes.
export const turnShare = (t: number): number => {
	const u = Math.min(1, Math.max(0, t));
	return u * u * (3 - 2 * u);
};

// The turn undone, a matrix about his hips for each of these steps up his
// torso (for painting what he wears where it was made to sit).
export const TURN_STEPS = 16;
// (Each column: where a step along f, s or u goes, less where his hips do: as
// turnSums and turnInto have it, all of it the same up his torso but how much of
// his turn is in it.)
export const untwistTable = (q: Pose): Float64Array => {
	const out = new Float64Array((TURN_STEPS + 1) * 9);
	const rad = Math.PI / 180;
	const df = Math.sin(q.lean * rad);
	const du = Math.cos(q.lean * rad);
	for (let i = 0; i <= TURN_STEPS; i++) {
		const w = turnShare(i / TURN_STEPS) * rad;
		const ct = Math.cos(q.twist * w);
		const st = -Math.sin(q.twist * w);
		const over = (q.tilt + q.sideBend) * w;
		const cl = Math.cos(over);
		const sl = -Math.sin(over);
		// (A step along f; along s and along u, tipped back first.)
		const of = df * (1 - ct);
		const ou = du * (1 - ct);
		const o = i * 9;
		out[o] = ct + df * of;
		out[o + 3] = du * st;
		out[o + 6] = du * of;
		out[o + 1] = -du * cl * st - df * sl * ou;
		out[o + 4] = cl * ct + df * sl * st;
		out[o + 7] = -sl * ct + df * cl * st - du * sl * ou;
		out[o + 2] = -du * sl * st + df * cl * ou;
		out[o + 5] = sl * ct - df * cl * st;
		out[o + 8] = cl * ct + df * sl * st + du * cl * ou;
	}
	return out;
};

const HELD_BALL_R = 0.39;
// (The middle of his palm, along his hand from his wrist: heights.)
const PALM_MID = 0.035;
// (A shooter's hand comes in onto the ball no further than this - feet -
// and off it from this much of his shot before he lets it go: see
// shotSeat.)
const SEAT_IN_MOST = 0.2;
const SEAT_OFF = 0.08;
// (Turned onto the ball so many times over: see handSet.)
// (The middle of his palm, along his hand from his wrist - heights - and
// so far round from where the ball is his hand points at the least; and how
// much the way his palm would face counts, his hand pointing at the ball.)
const PALM_AT = 0.04;
const PALM_COS_MOST = 0.9;
// (Gone further out along a shooter's hand than this - heights - it is
// rolling off his fingers: his thumb is no more than out of its way.)
const ROLLING = 0.048;
// (A shooter's palm after it is gone: so much in to his middle, and so much of it the
// way his wrist has folded, next to out in front of him.)
const FLICK_IN = 0.15;
const FLICK_FOLDS = 3;
// How much this hand is still the one he shot it with, up there after it (0 to 1):
// off the floor (see moves/follow.ts), and at the line (LINE_HELD in poses.ts), let go
// of as that arm comes down.
const LINE_DOWN = [0.72, 0.88] as const;
const afterShot = (st: PlayerState, which: "L" | "R"): number => {
	const f = st.follows;
	if (f && f.holds > 0) {
		return which === (f.left ? "L" : "R") ? f.holds : 0;
	}
	if (!st.anim.startsWith("follow") || which !== (st.mirror ? "L" : "R")) {
		return 0;
	}
	const [a, b] = LINE_DOWN;
	return Math.max(0, Math.min(1, (b - st.phase) / (b - a)));
};
// The same of a pass: thrown with both, his palms go over and out from each other, his
// thumbs down; with the one, over to the floor. (That much out, next to down.)
const SENT_OUT = 0.8;
const afterPass = (st: PlayerState, which: "L" | "R"): number => {
	const sent = st.moved?.sent;
	return sent && (sent.hand ?? which) === which ? sent.w : 0;
};
const PALM_TURN_BACK = 0.35;
// (His skin no further than this from the middle of his palm for any of his
// fingers to get to it, and from a finger for that one to: feet - see hisOwn.)
const BY_HAND = 0.45;
const BY_FINGER = 0.35;
// (His forearm, kept out of the ball too: so much of it up from his wrist,
// as thick as so much of how thick it is at its thickest.)
const WRIST_ROD = 0.35;
const WRIST_THICK = 0.8;
// How far each joint of a finger bends (radians) - the knuckle, the middle
// joint, the end one - back (a little past straight) and forward.
export const BEND_LO = [-0.3, 0, -0.15];
// A ball not his, this near (of his height, past its own surface) the middle
// of his hand: his hand on it.
const MEET_REACH = 0.05;
// Fingertips this wide (pixels, the radius) and more show their nails.
const NAIL_PX = 2.2;
// A hand: how long, of his height, wrist to knuckles and on; each finger's
// length of that (first finger to little finger); each of a finger's three
// bones' share of it, from the knuckle out.
export const HAND_L = 0.118;
export const FINGER_LENS = [0.4, 0.44, 0.41, 0.33] as const;
export const FINGER_BONES = [0.47, 0.3, 0.23] as const;
export const BEND_HI = [1.6, 1.9, 1.3];

// A finger on a ball: the bend at a joint - at (x, y) in the finger's plane,
// heading phi - that first brings the end of the next bone (l long) round
// to the ball, cut through in that plane (round (cu, cv), rho across), and
// no further: the bone laid on it. Already into it without bending, bent
// back - a fingertip pressed flat on the ball - as far as keeps it on the
// surface (PRESS_MOST past its stop at the most); out of its reach, as it
// rests.
export const PRESS_MOST = 0.35;
export const wrapBend = (
	x: number,
	y: number,
	phi: number,
	l: number,
	cu: number,
	cv: number,
	rho: number,
	lo: number,
	hi: number,
	rest: number,
): number => {
	const qx = cu - x;
	const qy = cv - y;
	const D = Math.hypot(qx, qy);
	const K = (l * l + D * D - rho * rho) / (2 * l);
	const meets = D > 1e-6 && Math.abs(K) <= D;
	const tq = Math.atan2(qy, qx);
	const ac = meets ? Math.acos(K / D) : 0;
	const into =
		Math.hypot(
			x + l * Math.cos(phi + lo) - cu,
			y + l * Math.sin(phi + lo) - cv,
		) <= rho;
	if (into) {
		if (!meets) {
			return lo;
		}
		let back = -Infinity;
		for (const psi of [tq - ac, tq + ac]) {
			let a = psi - phi;
			a -= 2 * Math.PI * Math.ceil((a - lo) / (2 * Math.PI));
			back = Math.max(back, a);
		}
		return Math.max(lo - PRESS_MOST, back);
	}
	if (!meets) {
		return Math.min(hi, Math.max(lo, rest));
	}
	let best = Infinity;
	for (const psi of [tq - ac, tq + ac]) {
		let a = psi - phi;
		a -= 2 * Math.PI * Math.floor((a - lo) / (2 * Math.PI));
		if (a <= hi && a < best) {
			best = a;
		}
	}
	return best < Infinity ? best : Math.min(hi, Math.max(lo, rest));
};
// How far down from the top of his shoulders a quarter-zip's zip runs, as a
// share of the torso.
export const T_ZIP = 0.22;
// How far up the surface of his shoe's instep faces (0 level, 1 straight
// up) where its laces run.
export const TONGUE_UP = 0.62;
// Where his face is drawn, a little above the true middle of his head (see
// figure.ts).
export const FACE_LIFT = 0.15;

// THE GROUNDWORK OF A FIGURE, any sport's (see each sport's build).

// Where a point on him (his own frame, feet - see bodyPoint) lands in his
// sprite, seen by `cam` from where he stands: in the sprite's pixels (`px`
// screen pixels each, from `ox`, `oy`), how far off, and how many of the
// sprite's pixels a foot is there.
export type Seen = { x: number; y: number; depth: number; k: number };
export const seerOf =
	(cam: Camera, at: Placed, px: number, ox: number, oy: number) =>
	(v: V3): Seen => {
		const p = project(cam, bodyPoint(at, v));
		return {
			x: (p.x - ox) / px,
			y: (p.y - oy) / px,
			depth: p.depth,
			k: p.k / px,
		};
	};

// The same, as numbers worked out once for the whole of him (see
// meshBody.ts Lens): each of the camera's forward, right and up as a sum
// over a point of him (with his height off the floor, upright), then where
// the picture's middle is on the sprite, the lens and the sprite's pixel.
export const lensOf = (
	cam: Camera,
	at: Placed,
	px: number,
	ox: number,
	oy: number,
): Lens => {
	const c = Math.cos(at.yaw);
	const sn = Math.sin(at.yaw);
	const dx = at.x - cam.pos.x;
	const dy = at.y - cam.pos.y;
	// (Upright, his height goes straight up the screen - see project.)
	const dz = cam.upright ? -cam.pos.z : at.z - cam.pos.z;
	const form = (V: { x: number; y: number; z: number }, up: number) => [
		dx * V.x + dy * V.y + dz * V.z + up * at.z,
		c * V.x + sn * V.y,
		sn * V.x - c * V.y,
		cam.upright ? up : V.z,
	];
	return Float64Array.from([
		...form(cam.fwd, 0),
		...form(cam.right, 0),
		...form(cam.up, cam.upright ? 1 : 0),
		cam.cx - ox,
		cam.cy - oy,
		cam.f,
		px,
	]);
};

// The masses he is sculpted from, laid one at a time (`add`): from A to B,
// as thick along it as `prof` has it (feet), of a `kind` and in a `group`
// (each sport's own), on a `side` (0 his right, 1 his left); `flat`, cloth
// lying flat on him (see shade); `least`, the thinnest it may be drawn
// (sprite pixels) - a facemask's bars still there from up in the stands.
// (In the order laid: the first of two as near wins a pixel.)
export type AddMass = (
	A: V3,
	B: V3,
	prof: Station[],
	kind: number,
	group: number,
	side?: number,
	flat?: boolean,
	least?: number,
) => void;
export const massesFor = (
	P: (v: V3) => Seen,
	// (Only these kinds, if said: the rest not wanted.)
	keep?: ReadonlySet<number>,
): {
	masses: Mass[];
	add: AddMass;
	// (Whether masses of this kind are kept: what makes none not worked out.)
	wants: (kind: number) => boolean;
} => {
	const masses: Mass[] = [];
	const add: AddMass = (
		A,
		B,
		prof,
		kind,
		group,
		side = 0,
		flat = false,
		least = 0,
	) => {
		if (keep && !keep.has(kind)) {
			return;
		}
		const a = P(A);
		const b = P(B);
		const k = (a.k + b.k) / 2;
		const rad = new Float32Array(RS + 1);
		let rmax = 0;
		for (let i = 0; i <= RS; i++) {
			const r = radiusAt(prof, i / RS) * k;
			rad[i] = least > 0 ? Math.max(least, r) : r;
			rmax = Math.max(rmax, rad[i]!);
		}
		const dx = b.x - a.x;
		const dy = b.y - a.y;
		masses.push({
			ax: a.x,
			ay: a.y,
			dx,
			dy,
			l2: dx * dx + dy * dy,
			len: Math.hypot(dx, dy),
			za: a.depth,
			zb: b.depth,
			k,
			rad,
			rmax,
			A,
			B,
			group,
			kind,
			side,
			flat,
			x0: Math.min(a.x, b.x) - rmax,
			x1: Math.max(a.x, b.x) + rmax,
			y0: Math.min(a.y, b.y) - rmax,
			y1: Math.max(a.y, b.y) + rmax,
		});
	};
	return { masses, add, wants: (kind) => !keep || keep.has(kind) };
};

// His torso's own frame: up his spine from his hips (`pel`) at his lean,
// and forward of it - and `up`, a point on his torso, t up the spine, s to
// his left, f forward, turned on his hips as far up him as it is (see
// turnUpper).
const UP_TURN = newTurn();
export const torsoOf = (body: Body, q: Pose, pel: V3) => {
	const T = body.torso;
	const lean = (q.lean * Math.PI) / 180;
	const spine = v3(Math.sin(lean), 0, Math.cos(lean));
	const fwdT = v3(spine.u, 0, -spine.f);
	const turned = isTurned(q);
	const laid = isLaid(q);
	const [sF, sU] = [spine.f * T, spine.u * T];
	const [fF, fU] = [fwdT.f, fwdT.u];
	const up = (t: number, s: number, f = 0): V3 => {
		const p = v3(pel.f + sF * t + fF * f, pel.s + s, pel.u + sU * t + fU * f);
		// (Turned where it is: it is his alone.)
		if (turned && turnSums(q, T * t, turnShare(t), false, UP_TURN)) {
			turnInto(pel, UP_TURN, false, p.f, p.s, p.u, p);
		}
		return laid ? laidInto(q, pel, p) : p;
	};
	if (laid) {
		laidInto(q, v3(0, 0, 0), spine);
		laidInto(q, v3(0, 0, 0), fwdT);
	}
	return { T, spine, fwdT, turned, up };
};

// The camera's frame, in his - for a man facing `yaw`.
export const frameOf = (cam: Camera, yaw: number): Frame => {
	const cy = Math.cos(yaw);
	const sy = Math.sin(yaw);
	const toBody = (wx: number, wy: number): V3 =>
		v3(wx * cy + wy * sy, wx * sy - wy * cy, 0);
	const fh = Math.hypot(cam.fwd.x, cam.fwd.y) || 1;
	return {
		rt: toBody(cam.right.x, cam.right.y),
		dn: v3(0, 0, -1),
		tw: toBody(-cam.fwd.x / fh, -cam.fwd.y / fh),
		zs: fh,
		kap: (cam.fwd.x * cam.up.x + cam.fwd.y * cam.up.y) / fh,
	};
};

// HIS ARM, any sport's: the deltoid, narrowing to the elbow; the biceps in
// front of it, bunching up as the elbow bends; the point of the elbow
// behind; the forearm, swelling below the elbow and slimming to the wrist -
// as thick along it as a sport builds them (`b`), of its `upper` and `fore`
// kinds, in `group`. The way the forearm points, for the hand.
export type ArmBuild = {
	// The deltoid, of the upper arm's radius, a fifth and half way down it -
	// and of the forearm's at the elbow.
	delt: [number, number, number];
	// The biceps at its ends and middle, straight (of the upper arm's).
	biceps: [number, number, number];
	// The point of the elbow, and the forearm down from it (of its own).
	elbow: number;
	fore: [number, number, number, number];
};
export const ARM: ArmBuild = {
	delt: [1.16, 0.96, 0.9],
	biceps: [0.62, 0.76, 0.56],
	elbow: 0.62,
	// (Down to a wrist as wide as a wrist is: his hand is on the end of
	// his arm, not a mitten on a stick.)
	fore: [0.92, 1.08, 0.78, 0.68],
};
// (A lean man's, and a strong one's - see buildsOf.)
const ARM_LEAN: ArmBuild = {
	delt: [1.06, 0.9, 0.88],
	biceps: [0.58, 0.68, 0.54],
	elbow: 0.62,
	fore: [0.9, 1, 0.78, 0.68],
};
const ARM_STRONG: ArmBuild = {
	delt: [1.26, 1.02, 0.92],
	biceps: [0.66, 0.86, 0.58],
	elbow: 0.62,
	fore: [0.94, 1.16, 0.78, 0.68],
};
const FWD = v3(1, 0, 0);
const UP_V = v3(0, 0, 1);
export const armMasses = (
	add: AddMass,
	body: Body,
	limb: Limb,
	side: 0 | 1,
	group: number,
	upper: number,
	fore: number,
	b: ArmBuild,
): V3 => {
	const a = unit(subV(limb.mid, limb.root));
	const c = unit(subV(limb.end, limb.mid));
	// The inside of the elbow: the way the forearm bends from the upper arm
	// (forward, for an arm hanging straight).
	const bend = square(c, a);
	const inside = lenV(bend) > 0.08 ? unit(bend) : unit(square(FWD, a), UP_V);
	add(
		limb.root,
		limb.mid,
		[
			[0, body.upperR * 1.2],
			[0.2, body.upperR * b.delt[0]],
			[0.5, body.upperR * b.delt[1]],
			[1, body.foreR * b.delt[2]],
		],
		upper,
		group,
		side,
	);
	// (As the elbow bends, the biceps bunch up: thicker, shorter, gathered
	// toward the middle of the upper arm - straight, long and flat to it.)
	const flexed = Math.acos(Math.max(-1, Math.min(1, dotV(a, c))));
	const bunch = Math.max(0, Math.min(1, (flexed - 0.5) / 1.4));
	const bulge = bunch * bunch * (3 - 2 * bunch);
	add(
		addV(
			lerpV(limb.root, limb.mid, 0.36 + 0.06 * bulge),
			inside,
			body.upperR * (0.32 + 0.1 * bulge),
		),
		addV(
			lerpV(limb.root, limb.mid, 0.78 - 0.1 * bulge),
			inside,
			body.upperR * (0.28 + 0.08 * bulge),
		),
		[
			[0, body.upperR * (b.biceps[0] + 0.06 * bulge)],
			[0.5, body.upperR * (b.biceps[1] + 0.22 * bulge)],
			[1, body.upperR * (b.biceps[2] + 0.04 * bulge)],
		],
		upper,
		group,
		side,
	);
	add(
		addV(limb.mid, inside, -body.foreR * 0.36),
		addV(limb.mid, inside, -body.foreR * 0.36),
		[[0, body.foreR * b.elbow]],
		fore,
		group,
		side,
	);
	add(
		limb.mid,
		limb.end,
		[
			[0, body.foreR * b.fore[0]],
			[0.22, body.foreR * b.fore[1]],
			[0.7, body.foreR * b.fore[2]],
			[1, body.foreR * b.fore[3]],
		],
		fore,
		group,
		side,
	);
	return c;
};

// HIS HAND, any sport's: the palm out of the wrist (along `h`, facing
// `palmN`, his thumb's side `ts`), broad across and thin through; four
// fingers of three bones each, each joint bent the way the grip calls for -
// nearly straight (open), curled a little, the little finger most
// (relaxed), folded into the palm (a fist) - or, `onto` a ball, each joint
// bent just as far as keeps the next bone on its surface, the pads of his
// fingers on it, spread wide; the thumb, out from the heel of the palm on
// its side, two bones - across the fingers in a fist, round the side of
// the ball on it; and the ball of his thumb. As a real hand is, a touch over
// life so it reads: as long as a ninth of him, its palm about as wide as
// half its length, the fingers slim enough to stand apart - as each sport
// builds it (`b`, shares of his height). `nail`: the kind of the nails on
// the backs of his fingertips, where they are big enough to see (none, a
// glove on). Where his knuckles and his thumb grow from.
export type HandGrip =
	| "open"
	| "relaxed"
	| "flat"
	| "fist"
	| "point"
	| "ball"
	| "target"
	| "dribble"
	| "splay"
	| "clasp"
	| "hook"
	| "two"
	| "three";
export type HandBuild = {
	halfW: number;
	palmR: number;
	fingerR: number;
	// The thumb's, as laid and as drawn.
	thumb: [number, number];
	// How far apart his fingers are on the ball.
	ballSpread: number;
	// A palm as thin through as a real one: three masses across it, each
	// this thick (none: two, `palmR` thick - a mitten, close up).
	thin?: number;
};
export const HAND_BUILD: HandBuild = {
	halfW: 0.0125,
	palmR: 0.0148,
	thin: 0.0095,
	fingerR: 0.006,
	thumb: [0.0076, 0.0084],
	ballSpread: 0.22,
};
// A joint's bend (k, the bone out from it), the finger so far `x` along and
// `y` in toward the palm at `phi`, the next bone `l` long - instead of
// `rest`, its bend at rest.
export type Bend = (
	x: number,
	y: number,
	phi: number,
	l: number,
	k: number,
	rest: number,
) => number;
export const handMasses = ({
	add,
	H,
	kMid,
	wrist,
	h,
	palmN,
	ts,
	side,
	group,
	fingers,
	kind,
	nail,
	grip,
	b,
	onto,
	wants,
}: {
	add: AddMass;
	H: number;
	// Sprite pixels to a foot, about him.
	kMid: number;
	wrist: V3;
	h: V3;
	palmN: V3;
	ts: V3;
	side: 0 | 1;
	// The hand's group, and the first of its fingers' five.
	group: number;
	fingers: number;
	kind: number;
	nail: number | undefined;
	grip: HandGrip;
	b: HandBuild;
	// Laid on a ball: the bend that keeps a finger from `base`, along `d`,
	// `r` thick, on it (none, it does not reach).
	onto?: (base: V3, d: V3, r: number) => Bend | undefined;
	// (Whether masses of a kind are kept - see massesFor: none of the
	// hand's, only where his knuckles and thumb grow from worked out.)
	wants?: (kind: number) => boolean;
}): { knuckles: V3; thumb: V3 } => {
	const L = H * HAND_L;
	const halfW = H * b.halfW;
	const palmR = H * b.palmR;
	const thin = b.thin === undefined ? undefined : H * b.thin;
	// The palm: two masses side by side - or, thin through as a real one
	// is (see HandBuild), three, narrower out of the wrist.
	const knuckles = addV(wrist, h, L * 0.5);
	if (wants && !wants(kind) && (nail === undefined || !wants(nail))) {
		return {
			knuckles,
			thumb: addV(addV(wrist, h, L * 0.16), ts, halfW * 1.05),
		};
	}
	for (const o of thin === undefined ? [-1, 1] : [-1, 0, 1]) {
		add(
			addV(addV(wrist, h, L * 0.1), ts, o * halfW * (thin ? 0.7 : 0.8)),
			addV(knuckles, ts, o * halfW * (thin ? 1.05 : 1)),
			[
				[0, (thin ?? palmR) * 0.92],
				[1, thin ?? palmR],
			],
			kind,
			group,
			side,
		);
	}
	const fingerR = H * b.fingerR;
	const lens = FINGER_LENS;
	// The joints of a finger (or the thumb) from base, set off along d: each
	// bone's length, its bend at rest, and how far it bends back and forward
	// - on the ball, as far as lays it on the ball instead.
	const lay = (
		base: V3,
		d: V3,
		bones: number[],
		rest: number[],
		r: number,
	): V3[] => {
		const pts = [base];
		const bend = onto?.(base, d, r);
		let x = 0;
		let y = 0;
		let phi = 0;
		bones.forEach((l, k) => {
			const a = bend ? bend(x, y, phi, l, k, rest[k]!) : rest[k]!;
			phi += a;
			x += l * Math.cos(phi);
			y += l * Math.sin(phi);
			pts.push(addV(addV(base, d, x), palmN, y));
		});
		return pts;
	};
	// Bone by bone, each a little slimmer than the last, melted into one.
	const bones = (pts: V3[], r: number, g: number) => {
		for (let k = 1; k < pts.length; k++) {
			const r0 = r * (1 - 0.07 * (k - 1));
			add(
				pts[k - 1]!,
				pts[k]!,
				[
					[0, r0],
					[1, r0 * (k === pts.length - 1 ? 0.84 : 0.95)],
				],
				kind,
				g,
				side,
			);
			// Big enough to see: the nail on the back of its tip.
			if (k === pts.length - 1 && r0 * kMid >= NAIL_PX && nail !== undefined) {
				const u = unit(subV(pts[k]!, pts[k - 1]!), h);
				const back = unit(square(palmN, u), palmN);
				const out = (t: number, o: number) =>
					addV(lerpV(pts[k - 1]!, pts[k]!, t), back, -r0 * o);
				add(
					out(0.48, 0.42),
					out(0.9, 0.36),
					[
						[0, r0 * 0.52],
						[1, r0 * 0.5],
					],
					nail,
					g,
					side,
				);
			}
		}
	};
	const restOf = (i: number): number[] =>
		grip === "fist" ||
		(grip === "point" && i > 0) ||
		(grip === "two" && i > 1) ||
		(grip === "three" && i > 2)
			? [1.45, 1.75, 1.05]
			: grip === "point" || grip === "two" || grip === "three"
				? [0.02, 0.04, 0.02]
				: grip === "relaxed"
					? [0.24 + 0.06 * i, 0.5 + 0.08 * i, 0.32 + 0.05 * i]
					: grip === "ball"
						? [0.2, 0.35, 0.25]
						: grip === "target"
							? [0.14, 0.26, 0.16]
							: grip === "dribble"
								? [0.18, 0.3, 0.2]
								: grip === "splay"
									? [-0.08, 0.03, 0.02]
									: grip === "clasp"
										? [0.5 + 0.05 * i, 0.8, 0.55]
										: grip === "hook"
											? [0.75, 1.05, 0.7]
											: [0.12 + 0.03 * i, 0.22 + 0.03 * i, 0.14];
	const spread =
		grip === "ball"
			? b.ballSpread
			: grip === "target"
				? 0.22
				: grip === "dribble"
					? 0.17
					: grip === "splay"
						? 0.5
						: grip === "open"
							? 0.1
							: grip === "relaxed"
								? 0.05
								: 0.02;
	if (
		fingerR * kMid < 0.9 &&
		grip !== "point" &&
		grip !== "two" &&
		grip !== "three" &&
		!onto
	) {
		// Too small to tell apart: the four as one, flat like the palm, bent
		// as the middle two are.
		for (const o of [-1, 1]) {
			const pts = lay(
				addV(knuckles, ts, o * halfW * 0.85),
				h,
				FINGER_BONES.map((k) => k * L * 0.42),
				restOf(1),
				palmR * 0.8,
			);
			bones(pts, palmR * 0.88, fingers);
		}
	} else {
		for (let i = 0; i < 4; i++) {
			const across = (1.5 - i) / 1.5;
			// (The knuckles in an arc: the middle one furthest out.)
			const base = addV(
				addV(knuckles, ts, across * halfW * 1.2),
				h,
				L * [0.0, 0.025, 0.005, -0.04][i]!,
			);
			const len = L * lens[i]!;
			const pts = lay(
				base,
				unit(addV(h, ts, across * spread)),
				FINGER_BONES.map((k) => k * len),
				restOf(i),
				fingerR,
			);
			bones(pts, fingerR, fingers + i);
		}
	}
	const tBase = addV(addV(wrist, h, L * 0.16), ts, halfW * 1.05);
	const tLen = L * 0.36;
	const thumb =
		grip === "fist" ||
		grip === "point" ||
		grip === "two" ||
		grip === "three" ||
		grip === "clasp" ||
		grip === "hook"
			? (() => {
					const tip = addV(addV(knuckles, palmN, H * 0.016), ts, halfW * 0.1);
					const mid = addV(lerpV(tBase, tip, 0.5), palmN, H * 0.006);
					return [tBase, mid, tip];
				})()
			: lay(
					tBase,
					unit(
						addV(
							h,
							ts,
							grip === "splay"
								? 1.35
								: grip === "ball" || grip === "target"
									? 1.1
									: grip === "open"
										? 0.85
										: 0.6,
						),
					),
					[tLen * 0.55, tLen * 0.45],
					grip === "relaxed"
						? [0.3, 0.35]
						: grip === "ball"
							? [0.2, 0.2]
							: [0.1, 0.12],
					H * b.thumb[0],
				);
	bones(thumb, H * b.thumb[1], fingers + 4);
	// The ball of his thumb: the muscle of the palm on its side, swelling out
	// to where the thumb leaves it.
	// (Thin, out on the palm's side of it.)
	add(
		addV(
			addV(addV(wrist, h, L * 0.1), ts, halfW * 0.55),
			palmN,
			(thin ?? 0) * 0.35,
		),
		addV(
			addV(addV(wrist, h, L * 0.3), ts, halfW * 0.95),
			palmN,
			(thin ?? 0) * 0.3,
		),
		[
			[0, thin ? thin * 0.85 : palmR * 0.72],
			[1, thin ? thin * 0.75 : palmR * 0.66],
		],
		kind,
		group,
		side,
	);
	return { knuckles, thumb: tBase };
};

// HIS LEG, any sport's: the thigh down to the knee; the shin, the calf
// swelling behind it; the shoe, heel to toe along the ground, and a collar
// round the ankle - as thick along it as a sport builds them (`b`, of the
// body's own radii there), of its kinds and groups. Whatever a sport has
// on it besides, laid in their places: at the knee (`knee`, with which way
// is in front of it) and over the thigh after the calf (`over`).
export type LegBuild = {
	// How far down from his hip the thigh starts, and its profile.
	thighFrom: number;
	thigh: [number, number, number];
	shin: [number, number, number, number];
	calf: [number, number, number];
	// How far out past the toe of his foot the shoe goes; the heel's and the
	// toe's height off the ground (of the ankle's radius) - at least, and
	// below the bone; and how thick it is along it, and its collar.
	toe: number;
	heel: [number, number];
	toeUp: [number, number];
	shoe: [number, number, number];
	collar: [number, number];
	// A HIGH-TOP, where a sport's shoe is one: the instep, sloping from the
	// front of his ankle down to the toe box - where along his foot it
	// starts and stops, how high over the toe it ends (of the ankle's
	// radius) and how thick it is at each end - laced; and the collar on up
	// his ankle - how far (of the ankle's radius), how thick at the bottom
	// and the top.
	instep?: [number, number, number, number, number];
	high?: [number, number, number];
};
export const LEG: LegBuild = {
	thighFrom: 0.35,
	// (Into the knee as wide as the knee is, and the calf out wider than it
	// below: a leg, not two rods and a ball between them.)
	thigh: [1, 1.02, 1.12],
	shin: [1.02, 1.08, 1.1, 1],
	calf: [0.86, 1, 0.6],
	// (A basketball shoe: low and narrow at the toe, built up over the
	// instep, and on up round the ankle.)
	toe: 1.02,
	heel: [1, 0.15],
	toeUp: [0.8, 0.25],
	shoe: [1.2, 1.3, 0.98],
	collar: [1.12, 1.2],
	instep: [0.06, 0.6, 0.45, 1.18, 0.82],
	high: [2, 1.3, 1.2],
};
const LEG_LEAN: LegBuild = {
	...LEG,
	thigh: [0.96, 0.96, 1.1],
	shin: [1.02, 1.02, 1.1, 1],
	calf: [0.82, 0.92, 0.6],
};
const LEG_STRONG: LegBuild = {
	...LEG,
	thigh: [1.04, 1.08, 1.14],
	shin: [1.02, 1.14, 1.1, 1],
	calf: [0.9, 1.08, 0.6],
};
export const legMasses = (
	add: AddMass,
	body: Body,
	limb: Limb,
	side: 0 | 1,
	{
		thigh,
		shin,
		shoe,
		tongue = shoe,
	}: { thigh: number; shin: number; shoe: number; tongue?: number },
	group: number,
	shoeGroup: number,
	b: LegBuild,
	knee?: (front: V3) => void,
	over?: () => void,
) => {
	add(
		lerpV(limb.root, limb.mid, b.thighFrom),
		limb.mid,
		[
			[0, body.thighR * b.thigh[0]],
			[0.4, body.thighR * b.thigh[1]],
			[1, body.kneeR * b.thigh[2]],
		],
		thigh,
		group,
		side,
	);
	const shinDir = unit(subV(limb.end, limb.mid));
	const front = unit(square(FWD, shinDir), v3(1, 0, 0));
	knee?.(front);
	add(
		limb.mid,
		limb.end,
		[
			[0, body.kneeR * b.shin[0]],
			[0.3, body.calfR * b.shin[1]],
			[0.8, body.ankleR * b.shin[2]],
			[1, body.ankleR * b.shin[3]],
		],
		shin,
		group,
		side,
	);
	add(
		addV(lerpV(limb.mid, limb.end, 0.12), front, -body.calfR * 0.3),
		addV(lerpV(limb.mid, limb.end, 0.56), front, -body.calfR * 0.16),
		[
			[0, body.calfR * b.calf[0]],
			[0.4, body.calfR * b.calf[1]],
			[1, body.calfR * b.calf[2]],
		],
		shin,
		group,
		side,
	);
	over?.();
	const tip = limb.tip ?? limb.end;
	const heel = lerpV(limb.end, tip, -0.32);
	const toe = lerpV(limb.end, tip, b.toe);
	add(
		v3(
			heel.f,
			heel.s,
			Math.max(body.ankleR * b.heel[0], heel.u - body.ankleR * b.heel[1]),
		),
		v3(
			toe.f,
			toe.s,
			Math.max(body.ankleR * b.toeUp[0], toe.u - body.ankleR * b.toeUp[1]),
		),
		[
			[0, body.ankleR * b.shoe[0]],
			[0.5, body.ankleR * b.shoe[1]],
			[1, body.ankleR * b.shoe[2]],
		],
		shoe,
		shoeGroup,
		side,
	);
	// (Round his ankle from a little under the joint of it: a shoe's collar
	// comes up to the bones of it, not over them.)
	const ankle = addV(limb.end, shinDir, body.ankleR);
	const collar = lerpV(ankle, tip, 0.25);
	add(
		lerpV(ankle, tip, -0.12),
		v3(collar.f, collar.s, ankle.u - body.ankleR * 0.2),
		[
			[0, body.ankleR * b.collar[0]],
			[1, body.ankleR * b.collar[1]],
		],
		shoe,
		shoeGroup,
		side,
	);
	if (b.instep) {
		const [from, to, over, r0, r1] = b.instep;
		const A = lerpV(ankle, tip, from);
		const B = lerpV(ankle, tip, to);
		add(
			v3(A.f, A.s, ankle.u + body.ankleR * 0.1),
			v3(
				B.f,
				B.s,
				Math.max(body.ankleR * b.toeUp[0], toe.u - body.ankleR * b.toeUp[1]) +
					body.ankleR * over,
			),
			[
				[0, body.ankleR * r0],
				[1, body.ankleR * r1],
			],
			tongue,
			shoeGroup,
			side,
		);
	}
	if (b.high) {
		const [up, r0, r1] = b.high;
		const shinLen = lenV(subV(limb.mid, limb.end)) || 1;
		add(
			ankle,
			addV(ankle, shinDir, -Math.min(shinLen * 0.45, body.ankleR * up)),
			[
				[0, body.ankleR * r0],
				[1, body.ankleR * r1],
			],
			shoe,
			shoeGroup,
			side,
			true,
		);
	}
};

// WHERE HIS MASSES MELT INTO ONE ANOTHER, any sport's: two groups (`a`,
// `b`) at `at`, as far round it as `reachFt` (see shade) - his own at his
// shoulders, his hips, between his legs, his neck, and each finger and his
// thumb into his palm, as each sport has his groups and their reach; and,
// `wrists`, his hands onto his forearms.
export type BodyJoins = {
	torso: number;
	neck: number;
	// The first of each side's two (his right, his left).
	arm: number;
	leg: number;
	hand: number;
	// The first of his right hand's five (four fingers, then his thumb), his
	// left's after them.
	finger: number;
	// The reach at his shoulders (of his upper arm's radius), his hips (of
	// his thigh's) and his neck (of his shoulders' width).
	shoulder: number;
	hip: number;
	neckReach: number;
	wrists: boolean;
};
export const joinsFor = (P: (v: V3) => Seen) => {
	const joins: Join[] = [];
	const join = (a: number, b: number, at: V3, reachFt: number) => {
		const p = P(at);
		joins.push({ a, b, x: p.x, y: p.y, reach: reachFt * p.k });
	};
	return { joins, join };
};
export const joinBody = (
	join: (a: number, b: number, at: V3, reachFt: number) => void,
	g: BodyJoins,
	sk: Skeleton,
	body: Body,
	up: (t: number, s: number, f?: number) => V3,
	knuckleAt: V3[],
	thumbAt: V3[],
) => {
	const H = body.H;
	join(g.torso, g.arm, sk.armR.root, body.upperR * g.shoulder);
	join(g.torso, g.arm + 1, sk.armL.root, body.upperR * g.shoulder);
	join(g.torso, g.leg, sk.legR.root, body.thighR * g.hip);
	join(g.torso, g.leg + 1, sk.legL.root, body.thighR * g.hip);
	join(g.leg, g.leg + 1, up(-0.1, 0), body.thighR * 2.2);
	join(g.torso, g.neck, up(0.95, 0), body.shoulderW * g.neckReach);
	for (const side of [0, 1]) {
		for (let i = 0; i < 4; i++) {
			join(g.hand + side, g.finger + side * 5 + i, knuckleAt[side]!, H * 0.04);
		}
		join(g.hand + side, g.finger + side * 5 + 4, thumbAt[side]!, H * 0.035);
		if (g.wrists) {
			join(
				g.arm + side,
				g.hand + side,
				side === 0 ? sk.armR.end : sk.armL.end,
				H * 0.03,
			);
		}
	}
};

// HIS TORSO, any sport's: belly and back; the chest out in front; the lats,
// widening a little up to his armpits; across the top of him, his
// shoulders (`shoulders`: each sport's - its pads, say); hips and seat - as
// a sport builds them (`b`: how far up him, how wide - of his shoulders' -
// and how far forward, and how thick, of his depth), on `up` (see torsoOf).
export type TorsoBuild = {
	// The belly's top, and how thick it is up it.
	belly: number;
	bellyR: [number, number, number];
	// How far up his chest is, how wide, how far forward, how thick.
	chest: [number, number, number];
	chestR: [number, number, number];
	// The lats: how wide at his waist, how far up to his armpits and how
	// wide there, and how thick.
	lats: [number, number, number];
	latsR: [number, number];
};
export const TORSO_BUILD: TorsoBuild = {
	belly: 0.9,
	bellyR: [0.41, 0.4, 0.46],
	chest: [0.68, 0.42, 0.062],
	chestR: [0.37, 0.4, 0.37],
	lats: [0.38, 0.76, 0.58],
	latsR: [0.34, 0.37],
};
const TORSO_LEAN: TorsoBuild = {
	...TORSO_BUILD,
	chest: [0.68, 0.42, 0.05],
	chestR: [0.355, 0.38, 0.355],
	lats: [0.38, 0.76, 0.54],
};
const TORSO_STRONG: TorsoBuild = {
	...TORSO_BUILD,
	chest: [0.68, 0.42, 0.075],
	chestR: [0.385, 0.42, 0.385],
	lats: [0.38, 0.76, 0.62],
};

// HIS OWN ARMS, LEGS AND TORSO: built for the muscle on him (see Body's
// `muscle`) - between a lean man's and a strong one's, the ordinary man's
// half way - where it is known; the ordinary man's where it is not.
type Builds = { arm: ArmBuild; leg: LegBuild; torso: TorsoBuild };
const ORDINARY: Builds = { arm: ARM, leg: LEG, torso: TORSO_BUILD };
const between = <T>(lo: T, hi: T, t: number): T => {
	if (typeof lo === "number" && typeof hi === "number") {
		return (lo + (hi - lo) * t) as T;
	}
	if (Array.isArray(lo) && Array.isArray(hi)) {
		return lo.map((x, i) => between(x, hi[i], t)) as T;
	}
	const out: Record<string, unknown> = {};
	for (const k of Object.keys(lo as object)) {
		out[k] = between(
			(lo as Record<string, unknown>)[k],
			(hi as Record<string, unknown>)[k],
			t,
		);
	}
	return out as T;
};
const builds = new WeakMap<Body, Builds>();
const buildsOf = (body: Body): Builds => {
	if (body.muscle === undefined) {
		return ORDINARY;
	}
	let b = builds.get(body);
	if (!b) {
		const t = Math.min(1, Math.max(0, body.muscle));
		b = {
			arm: between(ARM_LEAN, ARM_STRONG, t),
			leg: between(LEG_LEAN, LEG_STRONG, t),
			torso: between(TORSO_LEAN, TORSO_STRONG, t),
		};
		builds.set(body, b);
	}
	return b;
};
export const torsoMasses = (
	torso: (A: V3, B: V3, prof: Station[]) => void,
	up: (t: number, s: number, f?: number) => V3,
	body: Body,
	b: TorsoBuild,
	shoulders: () => void,
) => {
	const sw = body.shoulderW;
	const dp = body.depth;
	// (His middle as thick for his chest as his own build has it.)
	const mid = body.belly ?? 1;
	torso(up(0.04, 0), up(b.belly, 0, -dp * 0.04), [
		[0, dp * b.bellyR[0] * mid],
		[0.45, dp * b.bellyR[1] * mid],
		[1, dp * b.bellyR[2] * Math.sqrt(mid)],
	]);
	torso(
		up(b.chest[0], -sw * b.chest[1], dp * b.chest[2]),
		up(b.chest[0], sw * b.chest[1], dp * b.chest[2]),
		[
			[0, dp * b.chestR[0]],
			[0.5, dp * b.chestR[1]],
			[1, dp * b.chestR[2]],
		],
	);
	for (const sd of [-1, 1]) {
		torso(up(0.2, sd * sw * b.lats[0]), up(b.lats[1], sd * sw * b.lats[2]), [
			[0, dp * b.latsR[0]],
			[1, dp * b.latsR[1]],
		]);
	}
	shoulders();
	torso(up(0, -body.hipW), up(0, body.hipW), [
		[0, body.thighR * 1.15],
		[1, body.thighR * 1.15],
	]);
	torso(
		up(0.1, -body.hipW * 0.55, -dp * 0.1),
		up(0.1, body.hipW * 0.55, -dp * 0.1),
		[
			[0, body.thighR * 1.08],
			[1, body.thighR * 1.08],
		],
	);
};

// A microphone this far from his own mouth (feet) is held out to somebody
// else's.
const MIC_OWN = 1.1;
// (His fist round it this far out from his wrist, shares of his height -
// see handMasses; its handle through the fist this far in front of his
// knuckles and back from them; and out of it this far below and above,
// feet. Out to somebody else, it goes out and up, tipped from square across
// his hand this far toward that.)
const MIC_FIST = 0.118 * 0.45;
const MIC_IN = 0.012;
const MIC_BACK = 0.004;
const MIC_DOWN = 0.16;
const MIC_UP = 0.3;
const MIC_OUT = v3(0.55, 0, 0.83);
const MIC_TIP = 0.45;
// (`noSheet`: his lettering not laid out as pixels - whoever asked paints it
// from the big sheet itself, see bigSheet. `keep`: only the masses of these
// kinds - see MESH_KEEPS, what is sculpted of a man drawn from the mesh.)
export const build = (
	cam: Camera,
	st: PlayerState,
	body: Body,
	look: Look,
	px: number,
	ox: number,
	oy: number,
	noSheet = false,
	keep?: ReadonlySet<number>,
): Built => {
	const q = poseOf(st);
	// (Just let go of it, his hands come off where it was.)
	const held = heldOwn(st, body, q);
	let sk = bonesDrawn(st, body, q, held);
	const P = seerOf(cam, st, px, ox, oy);
	const { masses, add, wants } = massesFor(P, keep);
	const sw = body.shoulderW;
	const dp = body.depth;
	const H = body.H;
	// (His hands' own: see handBy.)
	const handH = handBy(body);
	const pel = sk.pelvis;
	// His torso as it would stand untwisted, up his spine from his hips (see
	// torsoOf).
	const { T, spine, fwdT, turned, up } = torsoOf(body, q, pel);

	// The torso: belly and back, the chest out in front, the lats widening a
	// little up to his armpits, across the tops of his shoulders; hips and
	// seat.
	const torso = (A: V3, B: V3, prof: Station[]) =>
		add(A, B, prof, TORSO, G_TORSO);
	const mine = buildsOf(body);
	if (wants(TORSO)) {
		torsoMasses(torso, up, body, mine.torso, () => {
			torso(up(0.86, -sw * 0.6), up(0.86, sw * 0.6), [
				[0, dp * 0.38],
				[0.5, dp * 0.42],
				[1, dp * 0.38],
			]);
		});
	}
	// The neck, thick at the base, up into his head - wherever his head is,
	// tipped to one side or turned with his shoulders as well (his head drawn
	// there - see figure.ts - never off the top of his neck); the traps
	// sloping up either side of it from his shoulders. Into his head the way
	// it goes from his shoulders - bent right over, in at the back of it -
	// not on round under his chin, a long neck out in front of him.
	if (wants(NECK) || wants(TORSO)) {
		const neckFrom = up(0.9, 0, -dp * 0.05);
		const toHead = v3(
			sk.head.f - neckFrom.f,
			sk.head.s - neckFrom.s,
			sk.head.u - neckFrom.u,
		);
		const neckLong = Math.hypot(toHead.f, toHead.s, toHead.u) || 1;
		const intoHead = (body.headR * 0.6) / neckLong;
		add(
			neckFrom,
			v3(
				sk.head.f - toHead.f * intoHead,
				sk.head.s - toHead.s * intoHead,
				sk.head.u - toHead.u * intoHead,
			),
			[
				[0, sw * 0.43],
				[0.5, sw * 0.35],
				[1, sw * 0.33],
			],
			NECK,
			G_NECK,
		);
		for (const sd of [-1, 1]) {
			torso(
				up(1.02, sd * sw * 0.14, -dp * 0.12),
				up(0.88, sd * sw * 0.64, -dp * 0.04),
				[
					[0, dp * 0.3],
					[1, dp * 0.4],
				],
			);
		}
	}

	const fwd = v3(1, 0, 0);
	const upV = v3(0, 0, 1);
	const kMid = P(pel).k;
	// Which way each palm faces (his right, his left), and where its fingers
	// and thumb grow from.
	const pn: [V3, V3] = [v3(0, 1, 0), v3(0, -1, 0)];
	const hd: [V3, V3] = [v3(0, 0, -1), v3(0, 0, -1)];
	// (And how each is held, for his own hands - see handRig.ts.)
	const fingers: [FingersOn, FingersOn] = [
		{ grip: "relaxed" },
		{ grip: "relaxed" },
	];
	const knuckleAt: V3[] = [];
	const thumbAt: V3[] = [];
	// A MICROPHONE in his right hand (see look.outfit.mic): his fist round
	// its handle, his thumb up it the way it points - at his own mouth, held
	// up at his chin; or, far from it, out and up at somebody else's. (Where
	// his fist is, from the wrist; which way the microphone goes, and the
	// way across his hand its handle does.)
	const mouth = v3(
		sk.head.f + body.headR * 1.25,
		sk.head.s,
		sk.head.u - body.headR * 0.45,
	);
	const micWay = (wrist: V3, h: V3) => {
		const fist = addV(wrist, h, handH * MIC_FIST);
		const toMouth = subV(mouth, fist);
		const far = lenV(toMouth) > MIC_OWN;
		const at = far ? unit(MIC_OUT) : unit(toMouth, upV);
		return { far, at, across: unit(square(at, h), upV) };
	};
	const arm = (limb0: Limb, side: 0 | 1) => {
		const limb = seated(limb0, side);
		if (limb !== limb0) {
			sk = side ? { ...sk, armL: limb } : { ...sk, armR: limb };
		}
		hand(
			limb,
			side,
			wants(UPPER) || wants(FORE)
				? armMasses(add, body, limb, side, G_ARM + side, UPPER, FORE, mine.arm)
				: // (Which way his forearm goes, as armMasses has it.)
					unit(subV(limb.end, limb.mid)),
		);
	};

	// (In a jump shot: the hand he shoots it with, and whether it has gone.)
	const shot = st.goes?.shot;
	const filmed = shot && shot.on > 0 ? shot : undefined;
	const shootsWith = filmed
		? filmed.left
			? "L"
			: "R"
		: gripOf(st.anim) === "shot"
			? st.mirror
				? "L"
				: "R"
			: undefined;
	const letGo = filmed ? filmed.free : q.free > 0.5;
	// The hand: a palm out of the wrist, four fingers and a thumb, held the
	// way the moment calls for - a cartoon's, a little bigger than life and
	// broader than the wrist, so it reads.
	// (How it is held, and which way it is turned: worked out first for
	// where his hand is to go on the ball - see seated - and again as it is
	// drawn.)
	const handSet = (limb: Limb, side: 0 | 1, foreDir: V3) => {
		const which = side === 0 ? "R" : "L";
		const sgn = side === 0 ? -1 : 1;
		// (A jumper's guide hand, once it has come off the ball, is open.)
		const off = shootsWith !== undefined && which !== shootsWith && letGo;
		// Dribbling: how much this hand is the one on the ball, its palm down
		// over it - taken across, the one it leaves and then the one it goes
		// to - and how much his fingers are laid on it (see bounce.ts).
		const ph = held ? undefined : st.dribble;
		const inHand = st.inHand ?? IN_HAND;
		const across = st.dribbleFrom !== undefined;
		const leaves = st.dribbleFrom === which;
		const down =
			ph === undefined || (!across && st.dribbleHand !== which)
				? 0
				: across
					? palmDown(ph, inHand, leaves)
					: 1;
		const dribbling = down > 0.5;
		const touch =
			down > 0 && !(across && leaves === ph! > (inHand[0] + inHand[1]) / 2)
				? fingersOn(ph!, inHand)
				: 0;
		// (Between, his hand loose and spread over where it comes back up
		// to - and a shooter's, the ball gone off it, loose off his snapped
		// wrist.)
		const through = held
			? 0
			: which === shootsWith && letGo
				? 1
				: afterShot(st, which);
		const flick = through > 0.5;
		const sent = held ? 0 : afterPass(st, which);
		const wrist = limb.end;
		const tip = limb.tip ?? limb.end;
		let h = lenV(subV(tip, wrist)) > 1e-3 ? unit(subV(tip, wrist)) : foreDir;
		const mic =
			look.outfit?.mic === true && which === "R" ? micWay(wrist, h) : undefined;
		// A ball he isn't holding, at this hand - a rebound, a tip, a block,
		// a pass come into his hands, another man's ball he has a hand on: his
		// palm onto it, his fingers laid on it where they reach it (open and
		// flat on it, another man's: a reach at it, not a hold of it).
		const by = st.ballBy;
		const loose =
			!held && !dribbling && by
				? v3(
						by.x * Math.cos(st.yaw) + by.y * Math.sin(st.yaw),
						by.x * Math.sin(st.yaw) - by.y * Math.cos(st.yaw),
						by.z,
					)
				: undefined;
		const meets =
			loose !== undefined &&
			lenV(subV(loose, addV(wrist, h, handH * 0.062))) <
				HELD_BALL_R + handH * MEET_REACH;
		const grip: Grip = mic
			? "fist"
			: touch > 0
				? "dribble"
				: meets && !by?.held
					? "ball"
					: meets
						? "open"
						: dribbling
							? "dribble"
							: flick
								? "relaxed"
								: !held && st.palmOn?.[which]
									? "open"
									: held
										? gripFor(st, which, !off, q)
										: // Hung on the rim: fingers hooked over the iron
											// (the hand on it).
											hooks(st, which)
											? "hook"
											: splayed(st, which, h)
												? "splay"
												: clasped(st, which)
													? "clasp"
													: REACH.has(st.anim) && h.u > REACH_UP
														? "target"
														: (signalOf(st.anim, h.u, which) ??
															gripFor(
																st,
																which,
																false,
																q,
																wrist.u > limb.root.u + body.upper * RAISED,
															));
		// The ball his hand is on, if it is.
		const cup =
			held && grip === "ball"
				? held.ball
				: touch > 0
					? underPalm(limb, st.round?.[which === "R" ? 0 : 1])
					: meets
						? loose
						: undefined;
		// Which way the palm faces: hanging, in toward his middle and a little
		// back - the back of the hand turned out to the camera, the way a
		// cartoon shows it; raised, toward what is in front of him; on the
		// ball, onto the ball.
		const inward = v3(0, -sgn, 0);
		let rolling = false;
		let palmN = unit(
			square(addV(inward, fwd, -0.75 + 1.9 * Math.max(0, h.u)), h),
			inward,
		);
		if (cup) {
			// Palm onto the ball: a jumper's shooting hand cocked back behind
			// it, fingers up its back; on his dribble, over the top of it; any
			// other, fingers up its side.
			// (Turned till the ball is over the middle of his palm, PALM_AT
			// along it from his wrist: his hand pointed as near the way his
			// move points it as that lets it - and, where that is all but at
			// the ball, turned the way his palm would face without it.)
			const shooting = which === shootsWith;
			const h0 = shooting || !held ? h : addV(h, upV, 1.4);
			const v = subV(cup, wrist);
			const L = lenV(v);
			if (L > 1e-6) {
				const vh = v3(v.f / L, v.s / L, v.u / L);
				const w = unit(
					addV(square(h0, vh), square(palmN, vh), -PALM_TURN_BACK),
					square(h, vh),
				);
				// (Going up a shooter's fingers and off them - see poses.ts
				// offFingers - over them that far along: his hand under it as
				// his move points it, not turned to keep it on his palm.)
				const far = shooting && !filmed ? dotV(v, h0) : 0;
				rolling = far > handH * ROLLING;
				const c = Math.min(PALM_COS_MOST, Math.max(handH * PALM_AT, far) / L);
				h = unit(
					addV(v3(vh.f * c, vh.s * c, vh.u * c), w, Math.sqrt(1 - c * c)),
					h,
				);
				palmN = unit(square(v, h), palmN);
			}
		} else if (down > 0) {
			palmN = unit(square(lerpV(palmN, v3(0, 0, -1), down), h), palmN);
		} else if (through > 0) {
			// His wrist through after his shot: it folds to his palm, a hinge, so
			// his palm goes over with it - from out at the hoop, his hand up, to
			// down at the floor. (It turned in to his side as his hand came over,
			// on edge: a hand held out to be shaken, no snap of a wrist.)
			const folds = (which === "R" ? q.wrN : q.wrF) < 0 ? -1 : 1;
			const over = unit(
				addV(
					square(addV(v3(fwd.f, fwd.s, fwd.u), inward, FLICK_IN), h),
					square(foreDir, h),
					folds * FLICK_FOLDS,
				),
				palmN,
			);
			palmN = unit(square(lerpV(palmN, over, through), h), over);
		} else if (sent > 0) {
			const out = st.moved?.sent?.hand ? 0 : SENT_OUT;
			const over = unit(square(v3(0, sgn * out, -1), h), palmN);
			palmN = unit(square(lerpV(palmN, over, sent), h), over);
		}
		// Up at a shot: palm to it. In a clasp, thumb up, palm to the
		// other man's.
		if (grip === "splay") {
			palmN = unit(square(fwd, h), palmN);
		} else if (grip === "clasp") {
			palmN = unit(square(addV(inward, fwd, 0.3), h), palmN);
		} else if (grip === "hook") {
			palmN = unit(square(addV(fwd, upV, -0.4), h), palmN);
		}
		// His arms folded: his palm onto the other arm, or in against his
		// side under it - back toward him, square to his chest (see poses.ts
		// foldedArm). His hands together low in front of him, one in the
		// other: so, too.
		const low = Math.min(1, Math.max(0, (-q.claspUp - 0.4) / 0.5));
		const folded = Math.max(
			which === "R" ? q.foldN : q.foldF,
			q.clasp * low * (1 - q.claspGrip),
		);
		if (folded > 0) {
			const chestFwd = unit(
				cross(subV(sk.armL.root, sk.armR.root), subV(sk.chest, sk.pelvis)),
				fwd,
			);
			palmN = unit(
				square(
					lerpV(palmN, addV(v3(0, 0, 0), chestFwd, -1), Math.min(1, folded)),
					h,
				),
				palmN,
			);
		}
		// What was that? - or up, all of you: his palms to the roof.
		const up = palmsUp(st, which);
		if (up > 0) {
			palmN = unit(square(lerpV(palmN, addV(upV, fwd, 0.25), up), h), palmN);
		}
		// A hand of his at his own face, or over his heart (see poses.ts
		// gestured): its palm onto him - not edge on to him, the way it hangs.
		const atFace = which === "R" ? q.faceN : q.faceF;
		const atHeart = which === "R" ? q.heartN : q.heartF;
		if (atFace > 0 || atHeart > 0) {
			const onto =
				atFace > atHeart
					? subV(sk.head, addV(wrist, h, handH * PALM_AT))
					: cross(subV(sk.chest, sk.pelvis), subV(sk.armL.root, sk.armR.root));
			palmN = unit(
				square(
					lerpV(palmN, unit(onto, fwd), Math.min(1, Math.max(atFace, atHeart))),
					h,
				),
				palmN,
			);
		}
		// Something held up in both hands to look at (see inHands.ts): his
		// palm up under it, to his eyes, and in round its side.
		if (q.inHands > 0) {
			const face = inHandsOf(sk).u;
			const p = IN_HANDS_PALM;
			palmN = unit(
				square(
					lerpV(
						palmN,
						unit(
							addV(
								v3(face.f * p.face, face.s * p.face, face.u * p.face),
								inward,
								p.in,
							),
						),
						Math.min(1, q.inHands),
					),
					h,
				),
				palmN,
			);
		}
		// Something hanging from his hands (see hungHold.ts): his palm behind
		// it, back at him.
		if (q.hung > 0) {
			palmN = unit(
				square(lerpV(palmN, HUNG_PALM, Math.min(1, q.hung)), h),
				palmN,
			);
		}
		// On another man - his back, his hand (see embrace.ts): palm to him.
		const onHim = st.hold?.[which];
		if (onHim) {
			palmN = unit(
				square(lerpV(palmN, onHim.palm, Math.min(1, onHim.lay ?? onHim.w)), h),
				palmN,
			);
		}
		// Slapping the next man's hand, on the bench: palm out to his.
		const slap = benchPalmOut(st, which);
		if (slap > 0) {
			palmN = unit(
				square(lerpV(palmN, addV(v3(0, sgn, 0), fwd, 0.25), slap), h),
				palmN,
			);
		}
		// A pass let go: palms out, thumbs down.
		if (
			!held &&
			(st.anim === "pass" ||
				st.anim === "passBounce" ||
				st.anim === "passSnap" ||
				st.anim === "passBounceSnap") &&
			st.phase > 0.38
		) {
			palmN = unit(square(v3(0.2, sgn, -0.45), h), palmN);
		}
		// (Round a microphone: his thumb up its handle.)
		if (mic) {
			palmN = unit(cross(mic.across, h), palmN);
		}
		// (No further round from his forearm than a wrist goes, a hand turned to
		// the ball or a man with the rest.)
		const way = v3(h.f, h.s, h.u);
		if (wristTo(way, foreDir)) {
			palmN = unit(square(palmN, way), palmN);
			h = way;
		}
		return { which, sgn, wrist, h, mic, grip, cup, palmN, touch, rolling };
	};
	// HIS HAND ON THE BALL, NOT IN IT (see contact.ts): with the ball in his
	// hands, each hand put back out of it as far as any of its palm was in
	// it - straight back off it the way his palm faces, if it is on it; out
	// from the ball's middle, if not - his elbow bending to carry it there.
	// Only ever out: a hand short of the ball is the move's own business.
	const seated = (limb: Limb, side: 0 | 1): Limb => {
		const c = held?.ball;
		if (!c) {
			return limb;
		}
		const set = handSet(limb, side, unit(subV(limb.end, limb.mid)));
		const f = set.palmN;
		const a = set.h;
		const n = set.cup
			? v3(-f.f, -f.s, -f.u)
			: unit(
					subV(addV(limb.end, a, handH * PALM_MID), c),
					v3(-f.f, -f.s, -f.u),
				);
		// (His palm, and his wrist and the end of his forearm.)
		const out = Math.max(
			palmClear(limb.end, a, f, side ? -1 : 1, handH, c, HELD_BALL_R, n),
			rodClear(
				lerpV(limb.mid, limb.end, 1 - WRIST_ROD),
				limb.end,
				body.foreR * WRIST_THICK,
				c,
				HELD_BALL_R,
				n,
			),
		);
		// (A shooter's hand under the ball comes in onto it too, if it is
		// short of it - see shotSeat.)
		const t =
			out > 0 ? out : set.cup && out > -SEAT_IN_MOST ? out * shotSeat(side) : 0;
		return t !== 0 ? armMoved(limb, v3(n.f * t, n.s * t, n.u * t)) : limb;
	};
	// HIS SHOOTING HAND ON THE BALL: the pads of his fingers and the pads
	// under them on it, as a shooter sets it - until his wrist snaps
	// through, his hand coming off it from SEAT_OFF of the shot before he
	// lets it go, the tips of his fingers the last of him on it (see
	// handRig.ts: they are laid on it, as long as he has it).
	const shotSeat = (side: 0 | 1) => {
		if (filmed) {
			return side === (filmed.left ? 1 : 0) ? filmed.on * filmed.seat : 0;
		}
		if (gripOf(st.anim) !== "shot" || side !== (st.mirror ? 1 : 0)) {
			return 0;
		}
		const rel = isJumperAnim(st.anim)
			? jumperTimingOf(st.anim.replace(/_[LR]$/, "") as JumperAnim).release
			: JUMPER.release;
		const x = Math.min(1, Math.max(0, (rel - st.phase) / SEAT_OFF));
		return x * x * (3 - 2 * x);
	};
	// HIS FINGERS OUT OF HIMSELF: his hand by his thigh, on his hip, up at his
	// face, none of them in him (see ownBody.ts, handRig.ts).
	const hisOwn = (side: 0 | 1, palm: V3) => {
		const by = partsBy(himAsDrawn(sk, st, body, q), palm, BY_HAND);
		return by === 0
			? {}
			: {
					skin: (f: number, s: number, u: number) =>
						skinOfHim(
							himAsDrawn(sk, st, body, q),
							by,
							f,
							s,
							u,
							BY_FINGER,
							side ? 1 : -1,
						),
				};
	};
	const hand = (limb: Limb, side: 0 | 1, foreDir: V3) => {
		const { which, sgn, wrist, h, mic, grip, cup, palmN, touch, rolling } =
			handSet(limb, side, foreDir);
		const thumbSide = unit(cross(palmN, h), fwd);
		const ts = v3(thumbSide.f * sgn, thumbSide.s * sgn, thumbSide.u * sgn);
		const g = G_HAND + side;
		pn[side] = palmN;
		hd[side] = h;
		// (His own fingers round what he holds: a camera, its grip in his
		// right hand, its lens up in his left palm - or his left laid over
		// it, rested on his knee; a microphone. As his pose has it, whatever
		// is drawn of it here - see gpu/gear.ts.)
		const camera = q.camera > 0.5 ? 1 : q.cameraLap > 0.5 ? 2 : 0;
		const onto = which === "R" ? st.hold?.R : st.hold?.L;
		const skin = onto?.skin;
		// (Off the ball he holds, his fingers kept out of it all the same:
		// see handRig.ts.)
		fingers[side] = cup
			? {
					grip,
					ball: cup,
					ballR: HELD_BALL_R,
					...(touch > 0 && touch < 1 ? { on: touch } : {}),
					...(rolling ? { rolling } : {}),
				}
			: {
					...(held
						? { ball: held.ball, ballR: HELD_BALL_R, near: true }
						: skin
							? {
									skin: (f: number, s: number, u: number) => {
										skinOf(skin, f, s, u);
										return true;
									},
								}
							: hisOwn(side, addV(wrist, h, handH * PALM_AT))),
					grip:
						onto?.grip && onto.w > 0.5
							? onto.grip
							: q.inHands > 0.5
								? "inHands"
								: q.hung > 0.5
									? "pinch"
									: camera > 0
										? which === "R"
											? "shutter"
											: camera === 1
												? "cradle"
												: "drape"
										: mic
											? "mic"
											: grip,
				};
		// (See handMasses: on the ball, each finger laid round it.)
		const ball = touch > 0 && touch < 0.5 ? undefined : cup;
		const made = handMasses({
			add,
			H: handH,
			kMid,
			wrist,
			h,
			palmN,
			ts,
			side,
			group: g,
			fingers: G_FINGER + side * 5,
			kind: HAND,
			nail: look.silhouette ? undefined : NAIL,
			grip,
			b: HAND_BUILD,
			wants,
			onto: ball
				? (base, d, r) => {
						const c = subV(ball, base);
						const off = dotV(c, unit(cross(d, palmN)));
						const R = HELD_BALL_R + r;
						const rho = R * R > off * off ? Math.sqrt(R * R - off * off) : 0;
						const cu = dotV(c, d);
						const cv = dotV(c, palmN);
						return rho > 0
							? (x, y, phi, l, k, rest) =>
									wrapBend(
										x,
										y,
										phi,
										l,
										cu,
										cv,
										rho,
										BEND_LO[k]!,
										BEND_HI[k]!,
										rest,
									)
							: undefined;
					}
				: undefined,
		});
		knuckleAt[side] = made.knuckles;
		thumbAt[side] = made.thumb;
	};
	arm(sk.armR, 0);
	arm(sk.armL, 1);

	// His legs (see legMasses): the kneecap in front of the knee, and over
	// the thigh his shorts' leg - loose, flaring a little, cut square above
	// the knee (or his trousers, down to his shoes).
	const trousers = look.outfit?.trousers === true;
	const hem = hemOf(look);
	const flare = shortsFlareFor(hem);
	const leg = (limb: Limb, side: 0 | 1) => {
		const gl = G_LEG + side;
		legMasses(
			add,
			body,
			limb,
			side,
			{ thigh: THIGH, shin: SHIN, shoe: SHOE, tongue: TONGUE },
			gl,
			G_SHOE + side,
			mine.leg,
			(front) => {
				add(
					addV(limb.mid, front, body.kneeR * 0.56),
					addV(limb.mid, front, body.kneeR * 0.56),
					[[0, body.kneeR * 0.5]],
					SHIN,
					gl,
					side,
				);
			},
			() => {
				if (trousers) {
					// Trousers: straight down from his hip, loose over his knee,
					// to his shoe.
					add(
						lerpV(limb.root, limb.mid, 0.16),
						limb.mid,
						[
							[0, body.thighR * 1.12],
							[1, body.kneeR * 1.5],
						],
						SHORTS,
						G_SHORTS + side,
						side,
						true,
					);
					add(
						limb.mid,
						lerpV(limb.mid, limb.end, 0.94),
						[
							[0, body.kneeR * 1.5],
							[1, body.ankleR * 1.75],
						],
						SHORTS,
						G_SHORTS + side,
						side,
						true,
					);
					return;
				}
				add(
					lerpV(limb.root, limb.mid, 0.16),
					lerpV(limb.root, limb.mid, hem),
					[
						[0, body.thighR * 1.22],
						[1, body.thighR * 1.4 * flare],
					],
					SHORTS,
					G_SHORTS + side,
					side,
					true,
				);
				// The thigh up (a knee driven up, sat down): the loose leg of
				// his shorts hangs down off it, not wrapped round it.
				const thighDir = unit(subV(limb.mid, limb.root));
				const level = 1 - Math.abs(thighDir.u);
				if (level > SAG_FROM) {
					const sag = v3(0, 0, -body.thighR * SAG * (level - SAG_FROM));
					add(
						addV(
							lerpV(limb.root, limb.mid, Math.min(0.4, hem - 0.3)),
							sag,
							0.5,
						),
						addV(lerpV(limb.root, limb.mid, hem - 0.02), sag, 1),
						[
							[0, body.thighR * 1.1],
							[1, body.thighR * 1.26 * flare],
						],
						SHORTS,
						G_SHORTS + side,
						side,
						true,
					);
				}
			},
		);
	};
	if (
		wants(THIGH) ||
		wants(SHIN) ||
		wants(SHOE) ||
		wants(TONGUE) ||
		wants(SHORTS)
	) {
		leg(sk.legR, 0);
		leg(sk.legL, 1);
	}

	// (Letting go of it, his hands are only coming off where it was: it is
	// gone from them, drawn where it is.)
	if (held && st.holding) {
		add(held.ball, held.ball, [[0, HELD_BALL_R]], BALL, G_BALL);
	}
	if (look.outfit?.camera) {
		// His camera, in both hands: the body between them, the long lens out
		// the way he faces.
		const mid = v3(
			(sk.armR.end.f + sk.armL.end.f) / 2 + 0.14,
			(sk.armR.end.s + sk.armL.end.s) / 2,
			(sk.armR.end.u + sk.armL.end.u) / 2 + 0.06,
		);
		add(
			addV(mid, v3(0, 1, 0), -0.18),
			addV(mid, v3(0, 1, 0), 0.18),
			[[0, 0.21]],
			CAM_BODY,
			G_CAMERA,
		);
		add(
			mid,
			addV(mid, fwd, 0.8),
			[
				[0, 0.17],
				[1, 0.15],
			],
			CAM_LENS,
			G_CAMERA,
		);
	}

	if (look.outfit?.towel) {
		// His towel: spread under his hands as he wipes with it, down low;
		// or hung from his right hand.
		const r = sk.armR.end;
		const l = sk.armL.end;
		const low = Math.min(r.u, l.u) < 1.7;
		if (low) {
			const mid = v3(
				(r.f + l.f) / 2 + 0.1,
				(r.s + l.s) / 2,
				Math.max(0.08, Math.min(r.u, l.u) - 0.12),
			);
			add(
				addV(mid, v3(0, 1, 0), -0.38),
				addV(mid, v3(0, 1, 0), 0.38),
				[[0, 0.2]],
				TOWEL,
				G_CAMERA,
			);
		} else {
			add(r, addV(r, v3(0, 0, 1), -0.75), [[0, 0.13]], TOWEL, G_CAMERA);
		}
	}

	if (look.outfit?.mic) {
		// His microphone, its handle through his right fist (see micWay):
		// the end of it out under his little finger, the grille on top out
		// over his thumb - tipped on the way his fingers go, as a wrist
		// cocked over to point it does.
		const h = hd[0];
		const way = micWay(sk.armR.end, h);
		const grip = addV(
			addV(knuckleAt[0] ?? sk.armR.end, pn[0], handH * MIC_IN),
			h,
			-handH * MIC_BACK,
		);
		const toward = way.far
			? unit(addV(way.across, way.at, MIC_TIP), way.at)
			: unit(subV(mouth, grip), way.at);
		const top = addV(
			grip,
			toward,
			way.far
				? MIC_UP
				: Math.max(
						MIC_UP * 0.6,
						Math.min(MIC_UP, lenV(subV(mouth, grip)) - 0.22),
					),
		);
		add(
			addV(grip, toward, -MIC_DOWN),
			top,
			[
				[0, 0.055],
				[1, 0.075],
			],
			CAM_BODY,
			G_CAMERA,
		);
		add(top, addV(top, toward, 0.1), [[0, 0.12]], CAM_LENS, G_CAMERA);
	}

	// (See joinBody: his torso into his shorts at his hips. No masses of him,
	// nothing to join.)
	const { joins, join } = joinsFor(P);
	if (masses.length > 0) {
		joinBody(
			join,
			{
				torso: G_TORSO,
				neck: G_NECK,
				arm: G_ARM,
				leg: G_SHORTS,
				hand: G_HAND,
				finger: G_FINGER,
				shoulder: 3,
				hip: 2.6,
				neckReach: 0.9,
				wrists: false,
			},
			sk,
			body,
			up,
			knuckleAt,
			thumbAt,
		);
	}

	// The camera's frame, in his.
	const frame = frameOf(cam, st.yaw);
	const cut: Cut = {
		waist: waistOf(body),
		band: H * 0.016,
		...armholesOf(body, look.real === true),
		// (Round a man's neck - the mesh's, see meshBody.ts - his collar sits
		// at the foot of his neck, on the slope of his shoulders.)
		...neckCutOf(look, body),
		...neckOutOf(look, body),
		trim: Math.max(H * TRIM, 1.2 / kMid),
		sockUp: sockUpOf(look.gear?.sockTop ?? SOCK_TOP.crew, body),
		braceUp: sockUpOf(BRACE_TOP, body),
		hem: MESH_UNDER_HEM + hemOf(look) - HEM_TODAY,
		sole: body.ankleR * 0.6,
		shoeTop: H * 0.06,
		hipStripe: body.hipW + body.thighR * 0.8,
		open: T * 0.46,
	};

	const headC = P(sk.head);
	// Up in front of his face: an arm raised past his shoulder and nearer the
	// camera than his head, and the ball held up there - and a hand up at
	// his face, over his mouth or his eyes, or held together with the other
	// under his chin.
	const late = [sk.armR, sk.armL].map((l, i) => {
		const mid = P(lerpV(l.mid, l.end, 0.5));
		const atFace =
			(i ? q.faceF : q.faceN) > 0.3 || (q.clasp > 0.3 && q.claspUp > 0.2);
		return (l.end.u > l.root.u + H * 0.08 || atFace) && mid.depth < headC.depth;
	});
	if (held && st.holding) {
		const c = P(held.ball);
		late.push(
			held.ball.u > sk.armR.root.u &&
				(c.depth < headC.depth || held.ball.u > sk.head.u),
		);
	} else {
		late.push(false);
	}
	return {
		masses,
		joins,
		frame,
		cut,
		pel,
		spine,
		fwd: fwdT,
		sk,
		P,
		q,
		...(noSheet
			? {}
			: { sheet: jerseySheet(look, body, kMid * 1.2, cut.waist) }),
		// (Its shorts under a top worn over his uniform too.)
		...(look.kitArt && (!look.outfit || look.outfit.over)
			? { wraps: wrapsFor(body, hemOf(look)) }
			: {}),
		late,
		headDepth: headC.depth - body.headR * 0.4,
		pn,
		hd,
		fingers,
		...(turned ? { untwist: untwistTable(q) } : {}),
		head: {
			x: headC.x,
			y: headC.y - body.headR * headC.k * FACE_LIFT,
			r: body.headR * headC.k,
		},
		k: kMid,
	};
};

// How far up his shin (feet) socks come whose top is so high on a real man
// (gearEra.ts SOCK_TOP, of his height). Up to a crew sock's, as high as on a
// real man: as much of them over his shoes. Higher, more and more under it,
// so that a sock to under a real man's knee is as far up ours, most of the
// way.
const UNDER_KNEE = 0.82;
export const sockUpOf = (
	top: number,
	body: Pick<Body, "H" | "ankleH" | "shin">,
) => {
	const crew = SOCK_TOP.crew * body.H;
	const high = body.ankleH + body.shin * UNDER_KNEE;
	const at =
		top <= SOCK_TOP.crew
			? top * body.H
			: crew +
				((top - SOCK_TOP.crew) / (SOCK_TOP.high - SOCK_TOP.crew)) *
					(high - crew);
	return at - body.ankleH;
};
// Stripes round the top of his socks (the tube socks of the seventies): the
// first so far under it, each so wide and so far from the next - of his
// shin's length (on a real man 6'7", an inch and a quarter under it, an inch
// wide, two thirds of an inch apart).
export const SOCK_STRIPE = { from: 0.06, width: 0.05, gap: 0.033 };
// Which of his socks' stripes (0 on) is so far under their top (of his shin),
// with so many: -1, none.
export const sockStripeAt = (down: number, n: number): number => {
	const x = down - SOCK_STRIPE.from;
	if (x < 0) {
		return -1;
	}
	const pitch = SOCK_STRIPE.width + SOCK_STRIPE.gap;
	const i = Math.floor(x / pitch);
	return i < n && x - i * pitch < SOCK_STRIPE.width ? i : -1;
};

// Tape round a finger (each a bit of GearTape fingers, first finger 1 to
// little finger 8): its two bones nearest the knuckle, all but their ends,
// white. (The rest of what he wears on his arms and legs: see worn.ts.)
// (Fingers: the thumb, 16.)
export const THUMB = 4;
// (Where his upper arm's paint gives way to his forearm's: on the mesh, a
// line round his elbow square to the way half between the two - for each
// point of either so far along it, of his upper arm, or so near the start of
// his forearm - not where the mesh's pieces of him meet, which zigzags. And
// his thigh's to his shin's, round his knee.)
export const ELBOW_NEAR = [0.7, 0.3] as const;
export const KNEE_NEAR = [0.6, 0.4] as const;
export const TAPE = { from: 0.14, to: 0.86, turn: 0.026 } as const;
export const TAPE_RGB: RGB = [242, 240, 233];
// (Of a bone of a finger, how long it is of the finger: past this, one of
// the two nearest the knuckle.)
export const TAPED_BONE = (FINGER_BONES[1] + FINGER_BONES[2]) / 2;
// Whether a finger (0 the first, 3 the little one, 4 the thumb) is taped.
export const tapedFinger = (fingers: number, i: number) =>
	i >= 0 && i <= THUMB && ((fingers >> i) & 1) === 1;

// ---- painting him -------------------------------------------------------------

// What he is made of, by part, in this light.
export type Palette = {
	jersey: RGB;
	trim: RGB;
	shorts: RGB;
	band: RGB;
	stripe: RGB;
	skin: RGB;
	palm: RGB;
	sock: RGB;
	shoe: RGB;
	sole: RGB;
	// Under the sole, the stripe down the side, the laces.
	tread: RGB;
	accent: RGB;
	laces: RGB;
	// The stripes round the top of his socks, from the top down.
	sockStripes?: RGB[];
	// His shoes' cut (see meshBody.ts ShoeShape) - and a real shoe's
	// picture over them (see shoeArt.ts): on the mesh's shoes only, in his
	// uniform.
	shoeShape: ShoeShape;
	// (Leather, not knit: see shoeLook.ts.)
	shoeLeather: boolean;
	shoeArt?: ShoeArt;
	legs: [RGB, RGB];
	upper: [RGB, RGB];
	fore: [RGB, RGB];
	// The fingers taped on each hand (see tapedFinger).
	tape: [number, number];
	// A T-shirt under his jersey (in his uniform only: on the mesh's own -
	// see meshBody.ts GARB).
	tee?: RGB;
	// The color of his tape.
	tapeColor: RGB;
	shirt?: RGB;
	tie?: RGB;
	stripes?: RGB;
	sides?: RGB;
	pin?: RGB;
	lapel?: RGB;
};

const palettes = new WeakMap<Look, Palette>();
export const paletteOf = (look: Look): Palette => {
	let p = palettes.get(look);
	if (p) {
		return p;
	}
	const kit = look.kit;
	const gear = look.gear;
	const outfit = look.outfit;
	const skin = rgb(look.skin);
	const jersey = rgb(kit.jersey);
	const both = <T>(f: (w: "R" | "L") => T): [T, T] => [f("R"), f("L")];
	// (What he wears over his uniform's bare arms and legs: see wornOn. What
	// covers them in anything else is what they are.)
	const sleeve = outfit?.sleeves
		? outfit.sleeveColor
			? rgb(outfit.sleeveColor)
			: jersey
		: skin;
	p = {
		jersey,
		trim: rgb(kit.trim),
		shorts: rgb(kit.shorts),
		band:
			outfit && !outfit.over
				? scaled(rgb(kit.shorts), 0.45)
				: scaled(rgb(kit.shorts), 0.84),
		stripe: rgb(kit.stripe),
		skin,
		palm: look.silhouette ? skin : PALM,
		sock: rgb(gear?.sock ?? kit.sock),
		shoe: rgb(gear?.shoe ?? kit.shoe),
		sole: rgb(gear?.sole ?? kit.sole),
		tread: scaled(rgb(gear?.sole ?? kit.sole), 0.55),
		accent: rgb(gear?.accent ?? kit.shoeStripe ?? gear?.sole ?? kit.sole),
		laces: lacesOn(rgb(gear?.shoe ?? kit.shoe)),
		...(gear?.sockStripes?.length && !outfit && !look.street
			? { sockStripes: gear.sockStripes.map(rgb) }
			: {}),
		shoeShape: shoeShapeOf(gear?.cut),
		shoeLeather: gear?.leather === true || !!outfit || !!look.street,
		...(gear?.shoeArt && look.real === true && !look.street && !outfit
			? { shoeArt: shoeArtFor(gear.shoeArt, shoeShapeOf(gear.cut)) }
			: {}),
		legs: both((w) =>
			(outfit || look.street) && gear?.tights?.legs.includes(w)
				? rgb(gear.tights.color)
				: skin,
		),
		upper: [sleeve, sleeve],
		fore: outfit?.sleeves === "long" ? [sleeve, sleeve] : [skin, skin],
		tapeColor: gear?.tape?.color ? rgb(gear.tape.color) : TAPE_RGB,
		...(gear?.tee && !outfit && !look.street ? { tee: rgb(gear.tee) } : {}),
		tape: both((w) =>
			gear?.tape?.hands.includes(w) && !outfit && !look.street
				? gear.tape.fingers
				: 0,
		),
		...(outfit?.shirt
			? { shirt: rgb(outfit.shirt), lapel: scaled(jersey, 0.7) }
			: {}),
		...(outfit?.tie ? { tie: rgb(outfit.tie) } : {}),
		...(outfit?.stripes ? { stripes: rgb(outfit.stripes) } : {}),
		...(outfit?.sides ? { sides: rgb(outfit.sides) } : {}),
		...(outfit?.pin ? { pin: rgb(outfit.pin) } : {}),
	};
	palettes.set(look, p);
	return p;
};

// WHAT HE WEARS ON HIS ARMS AND LEGS (see worn.ts), as he is built and his
// uniform is cut: kept as long as either is.
const wornKept = new WeakMap<Look, { key: string; limbs: WornLimbs }>();
export const wornOn = (look: Look, cut: Cut, body: Body): WornLimbs => {
	const key = `${cut.sockUp}|${cut.braceUp}|${cut.hem}|${body.shin}`;
	const was = wornKept.get(look);
	if (was?.key === key) {
		return was.limbs;
	}
	const pal = paletteOf(look);
	const limbs = wornBy(
		look.outfit || look.street ? undefined : look.gear,
		// (His skin's own color - a man all one color - nothing on him.)
		pal.sock === pal.skin ? undefined : pal.sock,
		rgb,
		{
			sock: cut.sockUp / body.shin,
			brace: cut.braceUp / body.shin,
			hem: cut.hem,
		},
	);
	wornKept.set(look, { key, limbs });
	return limbs;
};

// The palms of his hands, whatever his skin.
const PALM: RGB = [232, 186, 166];
// The ball in his hands (see gameBall.ts), at the size it is drawn.
const heldSurfaces = new Map<number, BallSurface>();
export const heldSurface = (radius: number): BallSurface => {
	const key = Math.round(radius * 2) / 2;
	let s = heldSurfaces.get(key);
	// (Made again for another print - see gameBall.ts printLevels.)
	if (!s || s.levels !== printLevels()) {
		s = surfaceFor(key);
		heldSurfaces.set(key, s);
	}
	return s;
};
const heldPx = new Float64Array(3);
export const CAM_BODY_RGB = rgb(CAMERA_BODY);
export const CAM_LENS_RGB = rgb(CAMERA_LENS);
export const TOWEL_RGB: RGB = [238, 238, 232];

// The light, from up and to the left and toward the camera (on the sprite:
// right, down, out of the picture).
export const LIGHT = (() => {
	const l = [-0.45, -0.7, 0.55];
	const n = Math.hypot(l[0]!, l[1]!, l[2]!);
	return [l[0]! / n, l[1]! / n, l[2]! / n] as const;
})();

// THE REST OF THE BUILDING'S LIGHT (a sport that asks for it - see shade's
// `rich`): a second bank of lights behind him and over the camera's right,
// catching the edge of him that is turned from the first; and, half way
// between the first and the camera, where his skin shines back at it.
const norm3 = (l: readonly number[]) => {
	const n = Math.hypot(l[0]!, l[1]!, l[2]!);
	return [l[0]! / n, l[1]! / n, l[2]! / n] as const;
};
export const BACK_LIGHT = norm3([0.75, -0.45, -0.2]);
export const SHINE_AT = norm3([LIGHT[0], LIGHT[1], LIGHT[2] + 1]);
// What it does (see shade): how far a surface turned well away from the
// lights darkens (cloth, then skin's red, green and blue); how much the
// light from behind lifts cloth and skin toward white; and the shine on
// skin.
export const RICH = {
	deepFrom: -0.3,
	deepOver: 0.32,
	deep: [0.09, 0.08, 0.1, 0.1],
	backFrom: 0.55,
	backOver: 0.4,
	back: [0.16, 0.22],
	shineFrom: 0.9,
	shineOver: 0.085,
	shine: 0.14,
	// (And the masses of one part of him - his arm's, his leg's - run
	// further into each other: one limb, not its muscles laid on it.)
	melt: 1.1,
	// Where two of his masses meet at an angle - round a muscle, in at a
	// joint - the crease between them is that much darker (cloth, skin), the
	// sharper the angle the more (`bend`: how sharp is all of it).
	groove: [0.1, 0.2],
	bend: 1.5,
} as const;

// HOW WHAT HE WEARS HANGS, AND HIS SKIN'S OWN TONES (a sport's `paint` says,
// in its ink's `tone`: so much lighter or darker there). His jersey falls
// in long folds from his chest and shoulder blades, more of them and deeper
// toward his waist and under his arms, and gathers where it tucks in; his
// shorts hang in folds down each leg, deeper toward the hem. His elbows and
// knees are a shade darker than the rest of him, and his neck in the shadow
// of his jaw.
export const CLOTH = {
	jersey: 0.11,
	// (So many folds round him, and how they wander down him.)
	drape: [6, 2.2, 2.3],
	// (Gathered into his waistband: so many round him, up so much of his
	// torso from it.)
	gather: [14, 9, 0.22],
	shorts: 0.1,
	legs: [5, 3, 2.1],
	seat: [7, 5],
	joint: 0.09,
	// (Over the last of a thigh or an upper arm into the joint, and the
	// first of the shin or forearm out of it.)
	jointSpan: 0.1,
	jaw: [0.14, 0.3, 0.95],
} as const;

// Lengths, for every pixel: Math.hypot's care over huge and tiny numbers
// is slow, and nothing here is either.
export const len2 = (a: number, b: number) => Math.sqrt(a * a + b * b);
export const len3 = (a: number, b: number, c: number) =>
	Math.sqrt(a * a + b * b + c * c);

export const smin = (a: number, b: number, k: number) => {
	const h = Math.max(k - Math.abs(a - b), 0) / k;
	return Math.min(a, b) - (h * h * k) / 4;
};

export type Sculpted = {
	img: ImageData;
	// What goes over his head once it is drawn: an arm raised in front of
	// his face, the ball held up there.
	over?: ImageData;
	head: { x: number; y: number; r: number };
	// The box round everything drawn (sprite pixels, ends included); empty
	// (x0 > x1) if nothing was.
	box: { x0: number; y0: number; x1: number; y1: number };
};

export const RUN = 8;

// What a sport paints at a point of him (see shade): the color, whether it
// is cloth (it hangs smoother over him than skin does, and takes the light
// flatter), and how glossy it is (a helmet's shell: a hard glint where it
// faces the lights).
export type Ink = {
	r: number;
	g: number;
	b: number;
	cloth: boolean;
	gloss: number;
	// So much lighter (or, below 0, darker) there: a fold of his clothes, a
	// darker patch of skin (see CLOTH) - where the sport says.
	tone?: number;
};
// Two of his parts (groups) that melt into each other round where they meet
// (sprite pixels), this far round it.
export type Join = {
	a: number;
	b: number;
	x: number;
	y: number;
	reach: number;
};

// HIM, SHADED - any sport's (see sculpt, and field3d/sculpt.ts): every pixel
// of the w x h sheet `d` finds the mass nearest the camera there, masses
// that meet at a joint melting into one another near it; the point on him
// the pixel shows is worked out (feet, his frame) and `paint` says what he
// wears there, into `ink`; and it is lit, two tones the cartoon way, with a
// fine dark line where he passes in front of himself and round what
// `outlined` says. `owner`, if given, takes each pixel's group. The box
// round everything drawn (empty, x0 > x1, if nothing was).
export const shade = (
	b: { masses: Mass[]; joins: Join[]; frame: Frame; k: number },
	groups: number,
	d: Uint8ClampedArray,
	w: number,
	h: number,
	paint: (
		fc: Mass,
		t: number,
		nx: number,
		ny: number,
		nz: number,
		r: number,
		Pf: number,
		Ps: number,
		Pu: number,
	) => void,
	ink: Ink,
	outlined: (kind: number) => boolean,
	owner?: Int8Array,
	// The rest of the building's light on him too (see RICH).
	rich = false,
	// What is already drawn on the sheet and how far each pixel of it is from
	// the camera (his body, see meshBody.ts): only what is nearer goes over it.
	under?: Float32Array,
): { x0: number; y0: number; x1: number; y1: number } => {
	const masses = b.masses;
	const n = masses.length;
	const lineW = Math.max(0.7, 0.028 * b.k);
	const margin = lineW * 3.5 + 1;
	// How far the masses of one part of him run into each other.
	const melt = rich ? RICH.melt : 0.8;
	// Which joint, if any, melts two groups together.
	const joinOf = new Int16Array(groups * groups).fill(-1);
	b.joins.forEach((j, i) => {
		joinOf[j.a * groups + j.b] = i;
		joinOf[j.b * groups + j.a] = i;
	});
	const hs = new Float64Array(n);
	const hz = new Float64Array(n);
	const hx = new Float64Array(n);
	const hy = new Float64Array(n);
	const hn = new Float64Array(n);
	const ht = new Float64Array(n);
	const hr = new Float64Array(n);
	const hi = new Int32Array(n);
	const ZT = 0.9;
	const { rt, dn, tw: tw3, zs, kap } = b.frame;
	let bx0 = w;
	let by0 = h;
	let bx1 = -1;
	let by1 = -1;

	// Row by row, each mass is asked about only along the stretch of the
	// row it can reach - no further off its axis than its widest and the
	// margin, and inside its box - and a pixel only if some mass can reach
	// it: most of the sprite is open floor round his limbs. (Taken a short
	// run of the row at a time, so each pixel asks just the few there.)
	const rowMass = new Int32Array(n);
	const rowLo = new Float64Array(n);
	const rowHi = new Float64Array(n);
	const rowDot = new Float64Array(n);
	const runMass = new Int32Array(n);
	const runLo = new Float64Array(n);
	const runHi = new Float64Array(n);
	const runDot = new Float64Array(n);
	for (let y = 0; y < h; y++) {
		const py = y + 0.5;
		let na = 0;
		let rowL = Infinity;
		let rowR = -Infinity;
		for (let i = 0; i < n; i++) {
			const c = masses[i]!;
			if (py < c.y0 - margin || py > c.y1 + margin) {
				continue;
			}
			let lo = c.x0 - margin;
			let hi = c.x1 + margin;
			if (c.dy > 1e-6 || c.dy < -1e-6) {
				const mid = c.ax + ((py - c.ay) * c.dx) / c.dy;
				// (A hair more, for rounding.)
				const half = ((c.rmax + margin) * c.len) / Math.abs(c.dy) + 0.01;
				lo = Math.max(lo, mid - half);
				hi = Math.min(hi, mid + half);
			}
			if (lo > w || hi < 0 || lo > hi) {
				continue;
			}
			rowMass[na] = i;
			rowLo[na] = lo;
			rowHi[na] = hi;
			rowDot[na] = (py - c.ay) * c.dy;
			na++;
			rowL = Math.min(rowL, lo);
			rowR = Math.max(rowR, hi);
		}
		if (na === 0) {
			continue;
		}
		const rowTo = Math.min(w - 1, Math.floor(rowR - 0.5));
		for (
			let xStart = Math.max(0, Math.ceil(rowL - 0.5));
			xStart <= rowTo;
			xStart += RUN
		) {
			const xEnd = Math.min(rowTo + 1, xStart + RUN);
			let nb = 0;
			let runL = Infinity;
			let runR = -Infinity;
			for (let k = 0; k < na; k++) {
				const lo = rowLo[k]!;
				const hi = rowHi[k]!;
				if (lo > xEnd || hi < xStart) {
					continue;
				}
				runMass[nb] = rowMass[k]!;
				runLo[nb] = lo;
				runHi[nb] = hi;
				runDot[nb] = rowDot[k]!;
				nb++;
				runL = Math.min(runL, lo);
				runR = Math.max(runR, hi);
			}
			if (nb === 0) {
				continue;
			}
			const xTo = Math.min(xEnd - 1, Math.floor(runR - 0.5));
			apart(() => {
				for (let x = Math.max(xStart, Math.ceil(runL - 0.5)); x <= xTo; x++) {
					const pxx = x + 0.5;
					let m = 0;
					let best = -1;
					let bestZ = Infinity;
					let least = -1;
					let leastS = Infinity;
					for (let k = 0; k < nb; k++) {
						if (pxx < runLo[k]! || pxx > runHi[k]!) {
							continue;
						}
						const i = runMass[k]!;
						const c = masses[i]!;
						const raw =
							c.l2 > 1e-6 ? ((pxx - c.ax) * c.dx + runDot[k]!) / c.l2 : 0;
						const t = raw < 0 ? 0 : raw > 1 ? 1 : raw;
						const ex = pxx - (c.ax + c.dx * t);
						const ey = py - (c.ay + c.dy * t);
						let dist = Math.sqrt(ex * ex + ey * ey);
						const fi = t * RS;
						const i0 = fi | 0;
						const r =
							i0 >= RS
								? c.rad[RS]!
								: c.rad[i0]! + (c.rad[i0 + 1]! - c.rad[i0]!) * (fi - i0);
						let s = dist - r;
						if (c.flat && raw > 1) {
							s = Math.max(s, (raw - 1) * c.len);
							dist = Math.min(dist, r);
						}
						if (s > margin) {
							continue;
						}
						const qn = dist < r ? dist / r : 1;
						const nz = Math.sqrt(1 - qn * qn);
						const z = c.za + (c.zb - c.za) * t - (nz * r * zs) / c.k;
						const inv = dist > 1e-6 ? qn / dist : 0;
						hs[m] = s;
						hz[m] = z;
						hx[m] = ex * inv;
						hy[m] = ey * inv;
						hn[m] = nz;
						ht[m] = t;
						hr[m] = r;
						hi[m] = i;
						if (s <= 0 && z < bestZ) {
							bestZ = z;
							best = m;
						}
						if (s < leastS) {
							leastS = s;
							least = m;
						}
						m++;
					}
					if (m === 0 || leastS > 0.5 + margin) {
						continue;
					}
					const f = best >= 0 ? best : least;
					const fc = masses[hi[f]!]!;
					let S = hs[f]!;
					let nx = hx[f]!;
					let ny = hy[f]!;
					let nzs = hn[f]!;
					let behind = false;
					let shadow = 0;
					let groove = 0;
					for (let j = 0; j < m; j++) {
						if (j === f) {
							continue;
						}
						const c = masses[hi[j]!]!;
						const dz = hz[j]! - hz[f]!;
						let K = 0;
						if (c.group === fc.group) {
							K = Math.min(hr[j]!, hr[f]!) * melt;
						} else {
							const ji = joinOf[fc.group * groups + c.group]!;
							if (ji >= 0) {
								const jn = b.joins[ji]!;
								const dj = len2(pxx - jn.x, py - jn.y);
								K = jn.reach * 0.45 * Math.max(0, 1 - dj / jn.reach);
							}
						}
						if (K > 0 && dz < ZT && dz > -ZT) {
							K *= 1 - Math.abs(dz) / ZT;
							const before = S;
							S = smin(S, hs[j]!, K);
							const wgt = 1 - Math.abs(hs[j]! - before) / K;
							if (wgt > 0) {
								nx += hx[j]! * wgt;
								ny += hy[j]! * wgt;
								nzs += hn[j]! * wgt;
								// (The crease where the two meet at an angle.)
								const bend =
									1 - (hx[j]! * hx[f]! + hy[j]! * hy[f]! + hn[j]! * hn[f]!);
								const gr = wgt * Math.min(1, bend * RICH.bend);
								if (gr > groove) {
									groove = gr;
								}
							}
						} else if (hs[j]! < 0 && dz > 0.05) {
							behind = true;
						} else if (dz < -0.05 && hs[j]! > 0) {
							// Something just in front, beside: a little of its
							// shadow.
							const sw = lineW * 3.5;
							if (hs[j]! < sw) {
								shadow = Math.max(shadow, 1 - hs[j]! / sw);
							}
						}
					}
					const cover = 0.5 - S;
					if (cover <= 0) {
						continue;
					}
					if (under && under[y * w + x]! <= hz[f]!) {
						continue;
					}
					const nl = len3(nx, ny, nzs) || 1;
					let sx = nx / nl;
					let sy = ny / nl;
					let sz = nzs / nl;
					// The point on him this pixel shows (feet, his frame).
					const t = ht[f]!;
					const rf = hr[f]! / fc.k;
					const ox3 = hx[f]! * rf;
					const oy3 = hy[f]! * rf;
					const oz3 = hn[f]! * rf;
					const Pf =
						fc.A.f +
						(fc.B.f - fc.A.f) * t +
						ox3 * rt.f +
						oy3 * dn.f +
						oz3 * tw3.f;
					const Ps =
						fc.A.s +
						(fc.B.s - fc.A.s) * t +
						ox3 * rt.s +
						oy3 * dn.s +
						oz3 * tw3.s;
					const Pu =
						fc.A.u +
						(fc.B.u - fc.A.u) * t +
						ox3 * rt.u +
						oy3 * dn.u +
						oz3 * (tw3.u + kap);
					ink.cloth = false;
					ink.gloss = 0;
					ink.tone = 0;
					paint(fc, t, hx[f]!, hy[f]!, hn[f]!, hr[f]!, Pf, Ps, Pu);
					const cloth = ink.cloth;
					const gloss = ink.gloss;
					const cr = ink.r;
					const cg = ink.g;
					const cb = ink.b;
					// Cloth hangs smoother over him than skin does.
					if (cloth) {
						sz += 0.35;
						const mm = len3(sx, sy, sz);
						sx /= mm;
						sy /= mm;
						sz /= mm;
					}
					const lam = sx * LIGHT[0] + sy * LIGHT[1] + sz * LIGHT[2];
					// Two tones, the step between them soft.
					const e = Math.min(1, Math.max(0, (lam - 0.34) / 0.16));
					const lit = e * e * (3 - 2 * e);
					const dark = 1 - 0.22 * shadow;
					// Turned well away from the lights, darker still; the edge of
					// him the lights behind catch; his skin shining.
					let deep = 0;
					let lift = 0;
					if (rich) {
						const e2 = Math.min(
							1,
							Math.max(0, (lam - RICH.deepFrom) / RICH.deepOver),
						);
						deep = 1 - e2 * e2 * (3 - 2 * e2);
						const e3 = Math.min(
							1,
							Math.max(
								0,
								(sx * BACK_LIGHT[0] +
									sy * BACK_LIGHT[1] +
									sz * BACK_LIGHT[2] -
									RICH.backFrom) /
									RICH.backOver,
							),
						);
						lift =
							e3 * e3 * (3 - 2 * e3) * (1 - lit) * RICH.back[cloth ? 0 : 1];
						if (!cloth) {
							const e4 = Math.min(
								1,
								Math.max(
									0,
									(sx * SHINE_AT[0] +
										sy * SHINE_AT[1] +
										sz * SHINE_AT[2] -
										RICH.shineFrom) /
										RICH.shineOver,
								),
							);
							lift += e4 * e4 * (3 - 2 * e4) * RICH.shine;
						}
					}
					let r: number;
					let g: number;
					let bb: number;
					if (cloth || gloss > 0) {
						const k = (0.79 + 0.21 * lit - RICH.deep[0] * deep) * dark;
						r = cr * k;
						g = cg * k;
						bb = cb * k;
					} else {
						// Skin in shadow warms.
						const k = dark;
						r = cr * (0.84 + 0.16 * lit - RICH.deep[1] * deep) * k;
						g = cg * (0.74 + 0.26 * lit - RICH.deep[2] * deep) * k;
						bb = cb * (0.72 + 0.28 * lit - RICH.deep[3] * deep) * k;
					}
					if (rich) {
						// The fold or the patch of skin there, and the crease between
						// two of his masses.
						const tone =
							1 + (ink.tone ?? 0) - groove * RICH.groove[cloth ? 0 : 1];
						r *= tone;
						g *= tone;
						bb *= tone;
					}
					if (lift > 0) {
						r += (255 - r) * lift;
						g += (255 - g) * lift;
						bb += (255 - bb) * lift;
					}
					if (gloss > 0 && lam > 0.86) {
						// A shine (a helmet's): a hard white glint where it faces the
						// lights.
						const s = Math.min(1, (lam - 0.86) / 0.06) * 0.55 * gloss;
						r += (255 - r) * s;
						g += (255 - g) * s;
						bb += (255 - bb) * s;
					}
					// A fine line where he passes in front of himself - and
					// all round his hands, so they read.
					if ((behind || outlined(fc.kind)) && S > -lineW) {
						const e = Math.min(1, (S + lineW) / lineW);
						r += (cr * 0.38 - r) * e;
						g += (cg * 0.38 - g) * e;
						bb += (cb * 0.38 - bb) * e;
					}
					const o = (y * w + x) * 4;
					if (x < bx0) {
						bx0 = x;
					}
					if (x > bx1) {
						bx1 = x;
					}
					if (y < by0) {
						by0 = y;
					}
					if (y > by1) {
						by1 = y;
					}
					if (under && d[o + 3]! > 0 && cover < 1) {
						// (Over him: blended into him at its soft edge.)
						d[o] = d[o]! + (r - d[o]!) * cover;
						d[o + 1] = d[o + 1]! + (g - d[o + 1]!) * cover;
						d[o + 2] = d[o + 2]! + (bb - d[o + 2]!) * cover;
						d[o + 3] = Math.max(d[o + 3]!, 255 * cover);
					} else {
						d[o] = r;
						d[o + 1] = g;
						d[o + 2] = bb;
						d[o + 3] = cover >= 1 ? 255 : 255 * cover;
					}
					if (owner) {
						owner[y * w + x] = fc.group;
					}
				}
			});
		}
	}

	return { x0: bx0, y0: by0, x1: bx1, y1: by1 };
};

// HIS BODY FROM THE MESH OF A MAN, ready to be drawn - here (see sculpt), or
// on the graphics card (see sculptGl.ts): his pieces posed, which way is
// toward the camera, and what each kind of the mesh's faces is painted as.
export type MeshRig = {
	posed: Posed[];
	toward: V3;
	mk: Mass[];
	mkShorts: Mass[];
	restShoes: Mass[];
};
// (`hem`: how far down his thighs his shorts come - see hemOf. `kept`: his
// rig as last made, to make it into again - see RigKept.)
export const meshRig = (
	b: Built,
	st: PlayerState,
	body: Body,
	hem = HEM_TODAY,
	kept: RigKept = rigKept(),
	// How much of his neck goes on in under his jaw (see figure.ts underJaw);
	// his face up with his eyes (radians: see faceLife.ts headTilt).
	jaw = 1,
	tilt = 0,
): MeshRig => {
	const sk = b.sk;
	// (A piece of the mesh's rig, as a mass - into his own.)
	const rigMass = (
		m: Mass,
		kind: number,
		group: number,
		side: number,
		A: V3,
		B: V3,
	) => {
		const o = m as unknown as RigMass;
		o.kind = kind;
		o.group = group;
		o.side = side;
		o.A = A;
		o.B = B;
	};
	// (Of the way from a to b, into one of his own: as lerpV has it.)
	const lerpInto = (i: number, a: V3, b: V3, t: number): V3 => {
		const o = kept.at[i]!;
		o.f = a.f + (b.f - a.f) * t;
		o.s = a.s + (b.s - a.s) * t;
		o.u = a.u + (b.u - a.u) * t;
		return o;
	};
	const mk = kept.mk;
	const mkShorts = kept.mkShorts;
	for (let i = 0; i < MESH_KINDS.length; i++) {
		const { side, of } = MESH_OF[i]!;
		const m = mk[i]!;
		const leg = side ? sk.legL : sk.legR;
		const arm = side ? sk.armL : sk.armR;
		switch (of) {
			case "upper":
				rigMass(m, UPPER, G_ARM + side, side, arm.root, arm.mid);
				break;
			case "fore":
				rigMass(m, FORE, G_ARM + side, side, arm.mid, arm.end);
				break;
			case "thigh":
				rigMass(m, THIGH, G_LEG + side, side, leg.root, leg.mid);
				break;
			case "hand":
				rigMass(m, NECK, G_HAND + side, side, arm.end, arm.tip ?? arm.end);
				break;
			case "shin":
				rigMass(m, SHIN, G_LEG + side, side, leg.mid, leg.end);
				break;
			case "shorts":
				rigMass(
					m,
					SHORTS,
					G_SHORTS + side,
					side,
					lerpInto(i * 4, leg.root, leg.mid, 0.16),
					lerpInto(i * 4 + 1, leg.root, leg.mid, MESH_HEM + hem - HEM_TODAY),
				);
				break;
			case "shoe": {
				const tip = leg.tip ?? leg.end;
				rigMass(
					m,
					SHOE,
					G_SHOE + side,
					side,
					lerpInto(i * 4, leg.end, tip, -0.32),
					lerpInto(i * 4 + 1, leg.end, tip, 1.02),
				);
				break;
			}
			case "neck":
			case "skin":
				rigMass(
					m,
					NECK,
					of === "neck" ? G_NECK : G_TORSO,
					0,
					sk.chest,
					sk.head,
				);
				break;
			default:
				rigMass(m, TORSO, G_TORSO, 0, sk.pelvis, sk.chest);
		}
		// (His shorts, painted down his thighs to their hem.)
		rigMass(
			mkShorts[i]!,
			SHORTS,
			G_SHORTS + side,
			side,
			lerpInto(i * 4 + 2, leg.root, leg.mid, 0.16),
			lerpInto(i * 4 + 3, leg.root, leg.mid, MESH_UNDER_HEM + hem - HEM_TODAY),
		);
	}
	const fr = b.frame;
	// (As unit(v3(tw.f, tw.s, tw.u + kap)) has it.)
	const tw = kept.tw;
	tw.f = fr.tw.f;
	tw.s = fr.tw.s;
	tw.u = fr.tw.u + fr.kap;
	const tl = lenV(tw);
	const toward = kept.toward;
	if (tl > 1e-6) {
		toward.f = tw.f / tl;
		toward.s = tw.s / tl;
		toward.u = tw.u / tl;
	} else {
		toward.f = 1;
		toward.s = 0;
		toward.u = 0;
	}
	const posed = poseBones(
		sk,
		body,
		TYPICAL_BODY,
		b,
		kept.bones,
		jaw,
		neckLook(st),
		bowOf(b.q, body),
		tilt,
	);
	// His shoes painted where each point is on the shoe - stood flat, as
	// the mesh was made - however his foot is pointed, not by how high
	// off the floor it is (one skin: see MESH_LAYERED). (The same for him
	// every time: made again only for a man another height.)
	if (kept.shoesH !== body.H) {
		kept.shoesH = body.H;
		kept.restShoes = [0, 1].map((side) => {
			const s = side ? "L" : "R";
			const ankle = restJoint(`ankle${s}`, body.H);
			const toe = restJoint(`toe${s}`, body.H);
			return {
				kind: SHOE,
				group: G_SHOE + side,
				side,
				A: lerpV(ankle, toe, SHOE_ALONG[0]),
				B: lerpV(ankle, toe, SHOE_ALONG[1]),
			} as unknown as Mass;
		});
	}
	const out = kept.rig;
	out.posed = posed;
	out.toward = toward;
	out.mk = mk;
	out.mkShorts = mkShorts;
	out.restShoes = kept.restShoes;
	return out;
};
// (A piece of his rig, as rigMass writes it.)
type RigMass = {
	kind: number;
	group: number;
	side: number;
	A: V3;
	B: V3;
};
// HIS RIG, KEPT: made once for a man and made again into each time (see
// meshRig) - his pieces posed (see meshBody.ts poseBones) and what each
// kind of face is painted as, nothing of it thrown away for the page to
// clear (see gpu/men.ts readyMan). Read before he is made again.
export type RigKept = {
	bones: BonesKept;
	mk: Mass[];
	mkShorts: Mass[];
	restShoes: Mass[];
	shoesH: number;
	// (The ends of the pieces worked out along others: four for each kind.)
	at: V3[];
	tw: V3;
	toward: V3;
	rig: MeshRig;
};
export const rigKept = (): RigKept => {
	// (len: seen along it, not end on - see paint's wristband. His shorts'
	// as they always were, without.)
	const mass = (): Mass =>
		({
			kind: 0,
			group: 0,
			side: 0,
			A: v3(0, 0, 0),
			B: v3(0, 0, 0),
			len: 1,
		}) as unknown as Mass;
	const shorts = (): Mass =>
		({
			kind: 0,
			group: 0,
			side: 0,
			A: v3(0, 0, 0),
			B: v3(0, 0, 0),
		}) as unknown as Mass;
	const bones = bonesKept();
	const toward = v3(1, 0, 0);
	const mk = MESH_KINDS.map(mass);
	const mkShorts = MESH_KINDS.map(shorts);
	return {
		bones,
		mk,
		mkShorts,
		restShoes: [],
		shoesH: Number.NaN,
		at: Array.from({ length: MESH_KINDS.length * 4 }, () => v3(0, 0, 0)),
		tw: v3(0, 0, 0),
		toward,
		rig: {
			posed: bones.posed,
			toward,
			mk,
			mkShorts,
			restShoes: [],
		},
	};
};

// His sprite, w x h of its pixels, each px screen pixels, its top left at
// (ox, oy) on the screen. Given `seen` (ART_W x ART_H), a uniform drawn
// from a picture also marks which of the picture's pixels show on him: 1
// where his jersey or shorts are, 2 where the trim goes over it.
export const sculpt = (
	cam: Camera,
	st: PlayerState,
	body: Body,
	look: Look,
	px: number,
	ox: number,
	oy: number,
	w: number,
	h: number,
	seen?: Uint8Array,
): Sculpted => {
	const b = build(cam, st, body, look, px, ox, oy);
	const pal = paletteOf(look);
	const trousers = look.outfit?.trousers === true;
	const shortsHem = hemOf(look);
	const shortsFlare = shortsFlareFor(shortsHem);
	// A pinstriped jacket's stripes: this far apart round him (in pitches),
	// each so much of the way across - only close enough to tell apart.
	const pinShare =
		pal.pin && b.k * PIN.pitch >= PIN.fewest
			? Math.max(PIN.line / PIN.pitch, 1 / (b.k * PIN.pitch))
			: 0;
	// The ball in his hands faces round from him as it came to him (see
	// facesTo in evaluate.ts): turned so from the way HELD has it, square
	// on to the camera.
	const heldTurn = st.yaw + (st.ballFace ?? 0) - facingCamera(cam.right);
	const heldCos = Math.cos(heldTurn);
	const heldSin = Math.sin(heldTurn);
	const img = new ImageData(w, h);
	const d = img.data;
	// (Drawn as a man whose head is in the mesh, his head is in the picture
	// with the rest of him, in front of or behind his arms as it is: nothing
	// need go over it after. The court's own head on him is drawn after his
	// body - his arms up in front of it go over it again.)
	const lateAny =
		!(look.real && meshReady() && MESH_KINDS.includes("head")) &&
		b.late.some(Boolean);
	const owner = lateAny ? new Int8Array(w * h).fill(-1) : undefined;

	const { rt, dn, tw: tw3 } = b.frame;
	const cut = b.cut;
	const worn = wornOn(look, cut, body);
	const pel = b.pel;
	const spine = b.spine;
	const fw = b.fwd;
	const sheet = b.sheet;
	const wraps = b.wraps;
	const art = look.kitArt;
	// (As laid on him: none of it along his jersey's edges, where his trim is
	// - see kitArt.ts laidPixels.)
	const laid = art && { data: laidPixels(art), scale: art.scale };
	// (As wide as its picture says, if it says: see kitArt.ts KitFit.)
	const trimW = cut.trim * (art?.fit?.trimWidth ?? 1);
	// (Round his neck, as wide as its own, if the picture says how it is
	// cut: see Cut.)
	const trimNeck = trimW * (cut.neckTrim ?? 1);
	const artXY = new Float64Array(2);
	const artPx = new Float64Array(3);
	const artRGB: RGB = [0, 0, 0];
	const mark = (v: number) => {
		const i = Math.round(artXY[1]!) * ART_W + Math.round(artXY[0]!);
		if (seen && i >= 0 && i < ART_W * ART_H && seen[i]! < v) {
			seen[i] = v;
		}
	};
	// The team's picture at a point on his jersey or shorts, over the plain
	// color c where the picture is clear.
	const artOver = (
		wrap: ArtWrap,
		U: number,
		S: number,
		F: number,
		notSide: boolean,
		c: RGB,
	): RGB => {
		artAt(wrap, U, S, F, notSide, artXY);
		mark(1);
		const a = artColor(laid!, artXY[0]!, artXY[1]!, artPx);
		if (a <= 0) {
			return c;
		}
		artRGB[0] = c[0] + (artPx[0]! - c[0]) * a;
		artRGB[1] = c[1] + (artPx[1]! - c[1]) * a;
		artRGB[2] = c[2] + (artPx[2]! - c[2]) * a;
		return artRGB;
	};
	const ink: Ink = { r: 0, g: 0, b: 0, cloth: false, gloss: 0 };

	// The jersey, shirt or jacket at a point on his torso (U, S, F): sets
	// the ink.
	// (How much darker his T-shirt is so far in from an edge of it, feet: its
	// rib or hem - see meshBody.ts TEE_HEM.)
	const teeHem = (d: number) =>
		d < TEE_HEM.width * body.H
			? -TEE_HEM.tone
			: d < (TEE_HEM.width + TEE_HEM.line) * body.H
				? -TEE_HEM.tone * 2.4
				: 0;
	const torsoAt = (U: number, S: number, F: number) => {
		ink.cloth = true;
		const outfit = look.outfit;
		let c: RGB;
		// A suit's jacket hangs on over his hips; anything else is tucked in.
		const hem = pal.shirt ? -cut.waist : cut.waist;
		// (Round him from the middle of his chest.)
		const round = Math.atan2(S, F);
		if (U < hem) {
			// The seat of his shorts, in folds.
			ink.tone =
				CLOTH.shorts *
				0.6 *
				Math.sin(round * CLOTH.seat[0] + U * CLOTH.seat[1]);
			c = pal.shorts;
			if (wraps) {
				c = artOver(wraps.shorts, U, S, F, false, c);
			} else if (!outfit && Math.abs(F) < 0.08 && Math.abs(S) > cut.hipStripe) {
				c = pal.stripe;
			}
		} else if (U < cut.waist + cut.band && !pal.shirt) {
			c = wraps ? artOver(wraps.shorts, U, S, F, false, pal.band) : pal.band;
		} else {
			const aS = Math.abs(S);
			// The neck: a V in front, a scoop behind - or a shirt's, round.
			const wN = Math.min(1, aS / cut.neckIn);
			const front = F >= 0;
			const neckOf = (crew: boolean) => {
				if (!crew) {
					return neckDist(cut, aS, cut.top - U, neckSides(cut, F));
				}
				const backSlope = (2 * cut.backAt * wN) / cut.neckIn;
				const neckDrop =
					(front ? cut.backAt * 1.2 : cut.backAt * 0.6) * (1 - wN * wN);
				const below = (cut.top - neckDrop - U) / len2(1, backSlope);
				return aS >= cut.neckIn
					? Math.max(aS - cut.neckIn, below)
					: below > 0
						? below
						: Math.max(below, aS - cut.neckIn);
			};
			const dNeck = neckOf(!!outfit);
			let dArm = Infinity;
			if (!outfit) {
				// The armholes.
				const sx = Math.min(aS, cut.side);
				const uy = Math.min(U, cut.top);
				const ea = cut.side - cut.strap;
				const eb = cut.top - cut.pit;
				const gx = (sx - cut.side) / ea;
				const gy = (uy - cut.top) / eb;
				const g = gx * gx + gy * gy - 1;
				dArm = g / (2 * len2(gx / ea, gy / eb) || 1);
			}
			// (No shirt on him: all of it him.)
			const edge = outfit?.bare ? -1 : Math.min(dArm, dNeck);
			if (edge >= 0) {
				// His top, hanging: long folds, and gathered at his waist.
				const low = Math.min(
					1,
					Math.max(0, (cut.top - U) / (cut.top - cut.waist)),
				);
				const drape =
					Math.sin(
						round * CLOTH.drape[0] +
							CLOTH.drape[1] * Math.sin(U * CLOTH.drape[2] + 0.7),
					) *
					(0.25 + 0.75 * low) *
					(0.45 + 0.55 * Math.abs(Math.sin(round)));
				const tuck = Math.min(
					1,
					Math.max(0, 1 - (U - cut.waist) / (CLOTH.gather[2] * body.torso)),
				);
				ink.tone =
					CLOTH.jersey *
					(0.7 * drape +
						0.5 *
							tuck *
							Math.sin(round * CLOTH.gather[0] + U * CLOTH.gather[1]));
			}
			// (Out of it, his T-shirt under it if he wears one, up to its round
			// neck - its rib a shade darker: see meshGl.ts GARB.tee.)
			const dTee = edge < 0 && pal.tee ? neckOf(true) : -1;
			if (dTee >= 0) {
				c = pal.tee!;
				ink.tone = teeHem(dTee);
			} else if (edge < 0) {
				c = pal.skin;
				ink.cloth = false;
			} else if (
				!outfit &&
				(nearNeck(dNeck, dArm, trimNeck, trimW)
					? dNeck < trimNeck
					: dArm < trimW)
			) {
				c = pal.trim;
				if (seen && wraps) {
					artAt(wraps.jersey, U, S, F, false, artXY);
					mark(2);
				}
			} else {
				c = pal.jersey;
				if (pinShare > 0) {
					const th = Math.atan2(S / (cut.side * 0.8), F / (cut.side * 0.4));
					const across = (th * cut.side * 0.8) / PIN.pitch;
					if (across - Math.floor(across) < pinShare) {
						c = pal.pin!;
					}
				}
				if (outfit?.stripes && pal.stripes) {
					const th = Math.atan2(S / (cut.side * 0.8), F / (cut.side * 0.4));
					if (Math.floor((th * cut.side * 0.8) / 0.17 + 100) % 2 === 0) {
						c = pal.stripes;
					}
					// (A panel down each side, under the arm.)
					if (pal.sides && Math.abs(Math.abs(th) - Math.PI / 2) < 0.32) {
						c = pal.sides;
					}
				}
				if (pal.shirt && front) {
					// A suit: his shirt in the open front, his tie down it.
					const depth = cut.top - U;
					const halfOpen = cut.neckIn * Math.max(0, 1 - depth / cut.open);
					if (aS < halfOpen) {
						c =
							aS < cut.neckIn * 0.16 + depth * 0.06 && pal.tie
								? pal.tie
								: pal.shirt;
					} else if (aS < halfOpen + cut.trim * 1.6) {
						c = pal.lapel!;
					}
				} else if (
					outfit &&
					!outfit.shirt &&
					!outfit.plain &&
					outfit.sleeves === "long" &&
					front &&
					aS < cut.trim * 0.6 &&
					U > cut.top - T_ZIP * cut.top
				) {
					// A quarter-zip's zip.
					c = pal.trim;
				}
				if (wraps && !outfit && c === pal.jersey) {
					c = artOver(wraps.jersey, U, S, F, false, c);
				}
				if (sheet && (c === pal.jersey || c === artRGB)) {
					// His number and lettering.
					// Round his torso by how far across it the point is, not by how
					// far forward his chest stands there - which would bend the
					// uprights of his lettering over the curve of his chest.
					const across = Math.max(-1, Math.min(1, S / sheet.aS));
					const th =
						F >= 0
							? Math.asin(across)
							: (across < 0 ? -Math.PI : Math.PI) - Math.asin(across);
					let x = sheet.w / 2 + th * sheet.aS * sheet.ppf;
					x = ((x % sheet.w) + sheet.w) % sheet.w;
					const y = (sheet.u0 - U) * sheet.ppf;
					if (y >= 0 && y < sheet.h - 1) {
						const x0 = Math.floor(x);
						const y0 = Math.floor(y);
						const fx = x - x0;
						const fy = y - y0;
						const x1 = (x0 + 1) % sheet.w;
						const sd = sheet.data;
						const sw4 = sheet.w * 4;
						const o00 = y0 * sw4 + x0 * 4;
						const o10 = y0 * sw4 + x1 * 4;
						const o01 = o00 + sw4;
						const o11 = o10 + sw4;
						const w00 = ((1 - fx) * (1 - fy) * sd[o00 + 3]!) / 255;
						const w10 = (fx * (1 - fy) * sd[o10 + 3]!) / 255;
						const w01 = ((1 - fx) * fy * sd[o01 + 3]!) / 255;
						const w11 = (fx * fy * sd[o11 + 3]!) / 255;
						const a = w00 + w10 + w01 + w11;
						if (a > 0.004) {
							const r =
								sd[o00]! * w00 +
								sd[o10]! * w10 +
								sd[o01]! * w01 +
								sd[o11]! * w11;
							const gg =
								sd[o00 + 1]! * w00 +
								sd[o10 + 1]! * w10 +
								sd[o01 + 1]! * w01 +
								sd[o11 + 1]! * w11;
							const bb =
								sd[o00 + 2]! * w00 +
								sd[o10 + 2]! * w10 +
								sd[o01 + 2]! * w01 +
								sd[o11 + 2]! * w11;
							ink.r = c[0] + (r / a - c[0]) * a;
							ink.g = c[1] + (gg / a - c[1]) * a;
							ink.b = c[2] + (bb / a - c[2]) * a;
							return;
						}
					}
				}
			}
		}
		ink.r = c[0];
		ink.g = c[1];
		ink.b = c[2];
	};

	// Which part of his shoe a point of the mesh's shoe is on, and on its
	// sole how far above the outsole's top edge (on a panel which one, on an
	// eyelet 1 at its hole) and how far up the sole (see sculptGl.ts
	// shoePart): -1, a shoe of masses.
	let shoePart = -1;
	let shoeTread = 0;
	let shoeUp = 0;
	// (Of the way to that, by so much.)
	const mixTo = (c: RGB, to: number, k: number): RGB => [
		c[0] + (to - c[0]) * k,
		c[1] + (to - c[1]) * k,
		c[2] + (to - c[2]) * k,
	];
	// The mesh's shoe, part by part (as sculptGl.ts paints it): its upper
	// (the wing up its side, none on canvas), the panels over it, the
	// midsole and the outsole under it (a canvas shoe's stripe round its
	// rubber), the lining dark inside its collar, its eyelets, laces and pull
	// tab - a real shoe's picture over all but the lining and the eyelets.
	// `fc` the shoe at rest, t along it; the point (at rest).
	const shoeOfMesh = (
		fc: Mass,
		t: number,
		Pf: number,
		Ps: number,
		Pu: number,
	) => {
		const canvas = pal.shoeShape === "canvas";
		let c = pal.shoe;
		let v = Pu / (body.H * shoeTopOf(pal.shoeShape));
		if (shoePart === SHOE_PART.sole) {
			c = shoeTread < 0 ? pal.tread : pal.sole;
			if (
				canvas &&
				shoeTread >= 0 &&
				shoeUp > CANVAS_STRIPE[0] &&
				shoeUp < CANVAS_STRIPE[1]
			) {
				c = pal.accent;
			}
		} else if (shoePart === SHOE_PART.panel) {
			const stay = shoeTread > SHOE_PANEL.stay - 0.5;
			c =
				canvas && !stay
					? pal.sole
					: scaled(c, stay ? SHOE_TONE.stay : SHOE_TONE.panel);
		} else if (shoePart === SHOE_PART.eyelet) {
			c =
				shoeTread > 0.5
					? [EYELET.hole, EYELET.hole, EYELET.hole]
					: canvas
						? [EYELET.metal, EYELET.metal, EYELET.metal]
						: mixTo(c, EYELET.dark, EYELET.ring);
		} else if (shoePart === SHOE_PART.lining) {
			c = mixTo(pal.shoe, 24, 0.45);
		} else if (shoePart === SHOE_PART.lace) {
			c = pal.laces;
			// (A real shoe's laces as its picture has them, just under its top.)
			v -= 0.07;
		} else if (shoePart === SHOE_PART.tab) {
			c = pal.accent;
		} else if (
			shoePart === SHOE_PART.upper &&
			!canvas &&
			shoeWing(t, Pu / body.H, shoeTopOf(pal.shoeShape)) >= 0
		) {
			c = pal.accent;
		}
		if (
			pal.shoeArt &&
			shoePart !== SHOE_PART.lining &&
			shoePart !== SHOE_PART.eyelet
		) {
			const a = shoeArtAt(pal.shoeArt, Math.min(1, Math.max(0, t)), v, shoePx);
			if (pal.shoeArt.paint) {
				shoePainted(a, pal.shoe, pal.accent, pal.sole);
			}
			if (a[3] > 0) {
				c = [
					c[0] + (a[0] - c[0]) * a[3],
					c[1] + (a[1] - c[1]) * a[3],
					c[2] + (a[2] - c[2]) * a[3],
				];
			}
		}
		ink.cloth = true;
		ink.r = c[0];
		ink.g = c[1];
		ink.b = c[2];
	};
	// What he wears at a point of him (see shade): the mass `fc`, t along it;
	// the surface's way there (nx, ny toward the camera's right and down, nz
	// toward it) and the mass's radius there (sprite pixels); the point (feet,
	// his frame).
	const paint = (
		fc: Mass,
		t: number,
		hxf: number,
		hyf: number,
		hnf: number,
		hrf: number,
		Pf: number,
		Ps: number,
		Pu: number,
	) => {
		const side = fc.side;
		switch (fc.kind) {
			case TORSO: {
				let rf0 = Pf - pel.f;
				let rs0 = Ps - pel.s;
				let ru0 = Pu - pel.u;
				const ut = b.untwist;
				if (ut) {
					// Where it sat before he turned.
					const up0 = (rf0 * spine.f + ru0 * spine.u) / body.torso;
					// (Between the two steps it is between, as near each as it
					// is: the nearer one's alone stepped his kit's edges across
					// him. Mirrored in sculptGl.ts paint.)
					const st = Math.min(TURN_STEPS, Math.max(0, up0 * TURN_STEPS));
					const s0 = Math.min(Math.floor(st), TURN_STEPS - 1);
					const t = st - s0;
					const k = s0 * 9;
					const at = (i: number) =>
						ut[k + i]! + (ut[k + 9 + i]! - ut[k + i]!) * t;
					const nf = at(0) * rf0 + at(1) * rs0 + at(2) * ru0;
					const ns = at(3) * rf0 + at(4) * rs0 + at(5) * ru0;
					const nu = at(6) * rf0 + at(7) * rs0 + at(8) * ru0;
					rf0 = nf;
					rs0 = ns;
					ru0 = nu;
				}
				torsoAt(rf0 * spine.f + ru0 * spine.u, rs0, rf0 * fw.f + ru0 * fw.u);
				break;
			}
			case SHORTS: {
				apart(() => {
					ink.cloth = true;
					// The stripe down the outside of the leg: where the
					// surface faces out from his side.
					const lf = fc.B.f - fc.A.f;
					const ls = fc.B.s - fc.A.s;
					const lu = fc.B.u - fc.A.u;
					const ll = len3(lf, ls, lu) || 1;
					let of = Pf - fc.A.f - lf * t;
					let os = Ps - fc.A.s - ls * t;
					let ou = Pu - fc.A.u - lu * t;
					const along = (of * lf + os * ls + ou * lu) / (ll * ll);
					of -= lf * along;
					os -= ls * along;
					ou -= lu * along;
					const ol = len3(of, os, ou) || 1;
					// (Hanging in folds down his leg, deeper toward the hem - his
					// trousers' the same all the way down, over his knee too.)
					ink.tone =
						CLOTH.shorts *
						Math.sin(
							Math.atan2(os, of) * CLOTH.legs[0] +
								(trousers ? 0 : t * CLOTH.legs[1]) +
								side * CLOTH.legs[2],
						) *
						(trousers ? 0.45 : 0.35 + 0.65 * t);
					let c =
						!look.outfit && (os * (side === 0 ? -1 : 1)) / ol > 0.95
							? pal.stripe
							: pal.shorts;
					if (wraps) {
						// Where this would be on him standing straight: how
						// far across him (square to his thigh) and ahead.
						const ax = lf / ll;
						const ay = ls / ll;
						const az = lu / ll;
						let xf = -ax * ay;
						let xs = 1 - ay * ay;
						let xu = -az * ay;
						const xl = len3(xf, xs, xu) || 1;
						xf /= xl;
						xs /= xl;
						xu /= xl;
						const across = of * xf + os * xs + ou * xu;
						const ahead =
							of * (ay * xu - az * xs) +
							os * (az * xf - ax * xu) +
							ou * (ax * xs - ay * xf);
						const out = side === 0 ? -1 : 1;
						c = artOver(
							wraps.shorts,
							-(0.16 + (shortsHem - 0.16) * (t + along)) * body.thigh,
							out * body.hipW + across,
							ahead,
							// The inside of his leg faces the other one, not
							// out to his side.
							across * out < 0,
							pal.shorts,
						);
					}
					ink.r = c[0];
					ink.g = c[1];
					ink.b = c[2];
				});
				break;
			}
			case UPPER:
			case FORE: {
				let c = fc.kind === UPPER ? pal.upper[side]! : pal.fore[side]!;
				const len = len3(fc.B.f - fc.A.f, fc.B.s - fc.A.s, fc.B.u - fc.A.u);
				const on = wornAt(worn.arms[side]!, fc.kind === UPPER ? t : 1 + t, len);
				if (on) {
					c = on.piece.color;
					ink.tone = on.tone;
				}
				if (look.outfit?.sleeves === "short" && fc.kind === UPPER && t > 0.55) {
					c = pal.skin;
				}
				ink.cloth = c !== pal.skin;
				if (!ink.cloth) {
					// (His elbow, a shade darker.)
					const into = fc.kind === UPPER ? 1 - t : t;
					if (into < CLOTH.jointSpan) {
						ink.tone = -CLOTH.joint * (1 - into / CLOTH.jointSpan);
					}
				}
				ink.r = c[0];
				ink.g = c[1];
				ink.b = c[2];
				break;
			}
			case THIGH:
			case SHIN: {
				let c = pal.legs[side]!;
				const into = fc.kind === THIGH ? 1 - t : t;
				const s = fc.kind === THIGH ? t : 1 + t;
				const on = wornAt(
					worn.legs[side]!,
					s,
					len3(fc.B.f - fc.A.f, fc.B.s - fc.A.s, fc.B.u - fc.A.u),
				);
				if (on) {
					c = on.piece.color;
					ink.tone = on.tone;
					const stripes = pal.sockStripes;
					if (stripes && on.piece === worn.legs[side]![SOCK_PIECE]) {
						const i = sockStripeAt(s - on.piece.from, stripes.length);
						c = stripes[i] ?? c;
					}
				}
				ink.cloth = c !== pal.skin;
				if (!ink.cloth) {
					// (His knee, a shade darker.)
					if (into < CLOTH.jointSpan) {
						ink.tone = -CLOTH.joint * (1 - into / CLOTH.jointSpan);
					}
				}
				ink.r = c[0];
				ink.g = c[1];
				ink.b = c[2];
				break;
			}
			case SHOE: {
				if (shoePart >= 0) {
					shoeOfMesh(fc, t, Pf, Ps, Pu);
					break;
				}
				let c = Pu < cut.sole ? pal.sole : pal.shoe;
				if (Pu < cut.sole * 0.35) {
					c = pal.tread;
				} else if (c === pal.shoe) {
					// Round the shoe from its axis: up its side, or
					// over the top of it - on the shoe itself, heel to
					// toe, not the collar round his ankle.
					const lf = fc.B.f - fc.A.f;
					const ls = fc.B.s - fc.A.s;
					const lu = fc.B.u - fc.A.u;
					const ll = len3(lf, ls, lu) || 1;
					if (ll > body.ankleR * 4) {
						const of = Pf - fc.A.f - lf * t;
						const os = Ps - fc.A.s - ls * t;
						const ou = Pu - fc.A.u - lu * t;
						const ol = len3(of, os, ou) || 1;
						const up = ou / ol;
						const out = Math.abs(of * ls - os * lf) / (ll * ol);
						// The stripe sweeps up from the toe to the heel,
						// widest in the middle.
						const mid = 0.42 - (0.5 * (t - 0.15)) / 0.7;
						const wide = 0.28 * (1 - Math.abs(t - 0.5) * 1.6);
						if (
							out > 0.5 &&
							t > 0.15 &&
							t < 0.85 &&
							Math.abs(up - mid) < wide
						) {
							c = pal.accent;
						} else if (up > 0.78 && t > 0.38 && t < 0.72) {
							c = pal.laces;
						}
					}
				}
				if (pal.shoeArt) {
					const a = shoeArtAt(
						pal.shoeArt,
						Math.min(1, Math.max(0, t)),
						Pu / (body.H * shoeTopOf(pal.shoeShape)),
						shoePx,
					);
					if (pal.shoeArt.paint) {
						shoePainted(a, pal.shoe, pal.accent, pal.sole);
					}
					if (a[3] > 0) {
						c = [
							c[0] + (a[0] - c[0]) * a[3],
							c[1] + (a[1] - c[1]) * a[3],
							c[2] + (a[2] - c[2]) * a[3],
						];
					}
				}
				ink.cloth = true;
				ink.r = c[0];
				ink.g = c[1];
				ink.b = c[2];
				break;
			}
			case TONGUE: {
				// The instep of his shoe: laced up the top of it.
				const lf = fc.B.f - fc.A.f;
				const ls = fc.B.s - fc.A.s;
				const lu = fc.B.u - fc.A.u;
				const of = Pf - fc.A.f - lf * t;
				const os = Ps - fc.A.s - ls * t;
				const ou = Pu - fc.A.u - lu * t;
				const ol = len3(of, os, ou) || 1;
				const c =
					ou / ol > TONGUE_UP && t > 0.12 && t < 0.92 ? pal.laces : pal.shoe;
				ink.cloth = true;
				ink.r = c[0];
				ink.g = c[1];
				ink.b = c[2];
				break;
			}
			case BALL: {
				// The game ball, as it sits in his hands - its
				// channels and its print (see gameBall.ts).
				// (Turned round with him, the way it faces.)
				const nz = hnf;
				const nx = hxf * heldCos - nz * heldSin;
				const ny = -hyf;
				const nt = nz * heldCos + hxf * heldSin;
				const rad = hrf;
				ballSurface(
					heldSurface(rad),
					nx * HELD[0][0] + ny * HELD[0][1] + nt * HELD[0][2],
					nx * HELD[1][0] + ny * HELD[1][1] + nt * HELD[1][2],
					nx * HELD[2][0] + ny * HELD[2][1] + nt * HELD[2][2],
					1 / (rad * Math.max(0.3, Math.sqrt(nz))),
					heldPx,
				);
				ink.r = heldPx[0]!;
				ink.g = heldPx[1]!;
				ink.b = heldPx[2]!;
				break;
			}
			case CAM_BODY:
			case CAM_LENS:
			case TOWEL: {
				const c =
					fc.kind === CAM_BODY
						? CAM_BODY_RGB
						: fc.kind === TOWEL
							? TOWEL_RGB
							: CAM_LENS_RGB;
				ink.r = c[0];
				ink.g = c[1];
				ink.b = c[2];
				break;
			}
			case NAIL: {
				// Paler than his skin, a little pink.
				const c = pal.skin;
				ink.r = c[0] + (pal.palm[0] - c[0]) * 0.62 + 6;
				ink.g = c[1] + (pal.palm[1] - c[1]) * 0.62;
				ink.b = c[2] + (pal.palm[2] - c[2]) * 0.62;
				break;
			}
			case HAND: {
				// His palm, and the inside of his fingers, paler
				// than the back of his hand.
				const p = b.pn[side]!;
				const nbf = hxf * rt.f + hyf * dn.f + hnf * tw3.f;
				const nbs = hxf * rt.s + hyf * dn.s + hnf * tw3.s;
				const nbu = hxf * rt.u + hyf * dn.u + hnf * tw3.u;
				const inPalm = nbf * p.f + nbs * p.s + nbu * p.u;
				const c = pal.skin;
				const e =
					inPalm > 0.15 ? Math.min(1, (inPalm - 0.15) / 0.25) * 0.42 : 0;
				ink.r = c[0] + (pal.palm[0] - c[0]) * e;
				ink.g = c[1] + (pal.palm[1] - c[1]) * e;
				ink.b = c[2] + (pal.palm[2] - c[2]) * e;
				// Tape round a finger.
				const finger = fc.group - G_FINGER - side * 5;
				if (
					tapedFinger(pal.tape[side]!, finger) &&
					t > TAPE.from &&
					t < TAPE.to &&
					(finger === THUMB ||
						Math.hypot(fc.B.f - fc.A.f, fc.B.s - fc.A.s, fc.B.u - fc.A.u) >
							handBy(body) * HAND_L * FINGER_LENS[finger]! * TAPED_BONE)
				) {
					ink.r = pal.tapeColor[0];
					ink.g = pal.tapeColor[1];
					ink.b = pal.tapeColor[2];
					ink.cloth = true;
				}
				break;
			}
			default: {
				if (fc.kind === NECK) {
					// (His neck, in the shadow of his jaw.)
					const e = Math.min(
						1,
						Math.max(0, (t - CLOTH.jaw[1]) / (CLOTH.jaw[2] - CLOTH.jaw[1])),
					);
					ink.tone = -CLOTH.jaw[0] * e * e * (3 - 2 * e);
				}
				ink.r = pal.skin[0];
				ink.g = pal.skin[1];
				ink.b = pal.skin[2];
			}
		}
	};

	let box: { x0: number; y0: number; x1: number; y1: number };
	if (look.real && meshReady()) {
		// HIS BODY A MAN'S (see meshBody.ts): drawn first; then his hands,
		// and whatever is in them, over it where they are nearer.
		const sk = b.sk;
		const { posed, toward, mk, mkShorts, restShoes } = meshRig(
			b,
			st,
			body,
			shortsHem,
			undefined,
			underJaw(look),
		);
		const headKind = MESH_KINDS.indexOf("head");
		const torsoMass = mk[MESH_KINDS.indexOf("torso")] ?? mk[0]!;
		const upperR = mk[MESH_KINDS.indexOf("upperR")] ?? torsoMass;
		const upperL = mk[MESH_KINDS.indexOf("upperL")] ?? torsoMass;
		// What a point of him is painted as, and how far along it (into
		// `along`).
		let along = 0;
		const shortsR = mk[MESH_KINDS.indexOf("shortsR")];
		const shortsL = mk[MESH_KINDS.indexOf("shortsL")];
		const thighR = mk[MESH_KINDS.indexOf("thighR")];
		const thighL = mk[MESH_KINDS.indexOf("thighL")];
		const shinR = mk[MESH_KINDS.indexOf("shinR")];
		const shinL = mk[MESH_KINDS.indexOf("shinL")];
		const foreR = mk[FORE_R_KIND];
		const foreL = mk[FORE_L_KIND];
		const massAt = (
			k: number,
			Pf: number,
			Ps: number,
			Pu: number,
			arm: number,
		) => {
			let fc = mk[k]!;
			// (His shorts over his hips: as down his legs, below the waistband -
			// one cloth.)
			if (MESH_SHELLS[k] === "shortsTop" && shortsR && shortsL) {
				const U = (Pf - pel.f) * spine.f + (Pu - pel.u) * spine.u;
				if (U < cut.waist) {
					fc = Ps > 0 ? shortsL : shortsR;
					const lf = fc.B.f - fc.A.f;
					const ls = fc.B.s - fc.A.s;
					const lu = fc.B.u - fc.A.u;
					along =
						((Pf - fc.A.f) * lf + (Ps - fc.A.s) * ls + (Pu - fc.A.u) * lu) /
						(lf * lf + ls * ls + lu * lu || 1);
					return fc;
				}
			}
			// (Where his jersey ends - round his neck, his armholes - as the
			// jersey is cut, not where the mesh's pieces of him meet: all of his
			// body from his neck to his arms painted as his torso is, his arms
			// as his arms.)
			if (
				MESH_PAINTED &&
				(fc.kind === UPPER || fc.kind === TORSO || fc.kind === NECK) &&
				k !== headKind
			) {
				fc = arm < 0.5 ? torsoMass : Ps > 0 ? upperL : upperR;
			}
			const raw = (m: Mass) => {
				const lf = m.B.f - m.A.f;
				const ls = m.B.s - m.A.s;
				const lu = m.B.u - m.A.u;
				const l2 = lf * lf + ls * ls + lu * lu || 1;
				return ((Pf - m.A.f) * lf + (Ps - m.A.s) * ls + (Pu - m.A.u) * lu) / l2;
			};
			// (His upper arm and forearm painted to a line round his elbow, his
			// thigh and shin round his knee: see ELBOW_NEAR.)
			const overJoint = (up: Mass, fo: Mass) => {
				const uf = up.B.f - up.A.f;
				const us = up.B.s - up.A.s;
				const uu = up.B.u - up.A.u;
				const ul = Math.hypot(uf, us, uu) || 1;
				const ff = fo.B.f - fo.A.f;
				const fs = fo.B.s - fo.A.s;
				const fu = fo.B.u - fo.A.u;
				const fl = Math.hypot(ff, fs, fu) || 1;
				const d =
					(Pf - fo.A.f) * (uf / ul + ff / fl) +
					(Ps - fo.A.s) * (us / ul + fs / fl) +
					(Pu - fo.A.u) * (uu / ul + fu / fl);
				return d > 0 ? fo : up;
			};
			if (
				MESH_PAINTED &&
				(fc.kind === UPPER || fc.kind === FORE) &&
				foreR &&
				foreL &&
				(fc.kind === UPPER ? raw(fc) > ELBOW_NEAR[0] : raw(fc) < ELBOW_NEAR[1])
			) {
				fc = overJoint(fc.side ? upperL : upperR, fc.side ? foreL : foreR);
			}
			if (
				MESH_PAINTED &&
				MESH_SHELLS[k] === "" &&
				(fc.kind === THIGH || fc.kind === SHIN) &&
				thighR &&
				thighL &&
				shinR &&
				shinL &&
				(fc.kind === THIGH ? raw(fc) > KNEE_NEAR[0] : raw(fc) < KNEE_NEAR[1])
			) {
				fc = overJoint(fc.side ? thighL : thighR, fc.side ? shinL : shinR);
			}
			// (His shorts, painted down his thighs to their hem - his trousers
			// all one cloth to his shoes - and none of them past it.)
			if (
				MESH_PAINTED &&
				MESH_SHELLS[k] === "shorts" &&
				!trousers &&
				thighR &&
				thighL
			) {
				const r = raw(fc);
				if (r > 1) {
					fc = fc.side ? thighL : thighR;
				}
			}
			if (MESH_PAINTED && fc.kind === THIGH && !trousers) {
				const sh = mkShorts[k]!;
				const r = raw(sh);
				if (r <= 1) {
					along = r;
					return sh;
				}
			}
			along = raw(fc);
			return fc;
		};
		// HIS FACE ON HIS HEAD (see faces.ts): faces.js's drawing of it, put
		// on as if from in front; round the sides and back of his head, his
		// haircut.
		const tex = look.faceTex ?? look.head?.tex;
		const neckKind = MESH_KINDS.indexOf("neck");
		const faceAt = new Float32Array(4);
		const texRGBA = new Float64Array(4);
		const sample = (
			data: Uint8ClampedArray,
			t: FaceTex,
			fx: number,
			fy: number,
		) => {
			const px = (fx - t.x0) * t.scale - 0.5;
			const py = (fy - t.y0) * t.scale - 0.5;
			const x0 = Math.floor(px);
			const y0 = Math.floor(py);
			const ax = px - x0;
			const ay = py - y0;
			texRGBA.fill(0);
			for (let j = 0; j < 2; j++) {
				for (let i = 0; i < 2; i++) {
					const x = x0 + i;
					const y = y0 + j;
					if (x < 0 || y < 0 || x >= t.w || y >= t.h) {
						continue;
					}
					const wt = (i ? ax : 1 - ax) * (j ? ay : 1 - ay);
					const o = (y * t.w + x) * 4;
					const al = (data[o + 3]! / 255) * wt;
					texRGBA[0] = texRGBA[0]! + data[o]! * al;
					texRGBA[1] = texRGBA[1]! + data[o + 1]! * al;
					texRGBA[2] = texRGBA[2]! + data[o + 2]! * al;
					texRGBA[3] = texRGBA[3]! + al;
				}
			}
			return texRGBA[3]!;
		};
		// (How much of his hair is there: a byte a pixel.)
		const sampleA = (
			data: Uint8ClampedArray,
			t: FaceTex,
			fx: number,
			fy: number,
		) => {
			const px = (fx - t.x0) * t.scale - 0.5;
			const py = (fy - t.y0) * t.scale - 0.5;
			const x0 = Math.floor(px);
			const y0 = Math.floor(py);
			const ax = px - x0;
			const ay = py - y0;
			let a = 0;
			for (let j = 0; j < 2; j++) {
				for (let i = 0; i < 2; i++) {
					const x = x0 + i;
					const y = y0 + j;
					if (x >= 0 && y >= 0 && x < t.w && y < t.h) {
						a +=
							(data[y * t.w + x]! / 255) *
							(i ? ax : 1 - ax) *
							(j ? ay : 1 - ay);
					}
				}
			}
			return a;
		};
		const hairRGB = rgb(look.hair);
		const smooth = (a: number, z: number, x: number) => {
			const q = Math.min(1, Math.max(0, (x - a) / (z - a)));
			return q * q * (3 - 2 * q);
		};
		const over = (r: number, g: number, bl: number, a: number) => {
			ink.r += (r - ink.r) * a;
			ink.g += (g - ink.g) * a;
			ink.b += (bl - ink.b) * a;
		};
		const faceOn = (t: FaceTex, at: Float32Array) => {
			const fx = at[0]!;
			const fy = at[1]!;
			const nf = at[2]!;
			const ct = at[3]!;
			// (How much of the picture shows there: all of it on the front of
			// his face, none round the side.)
			const front = smooth(0.25, 0.6, nf);
			if (front > 0) {
				const a = sample(t.feat, t, fx, fy);
				if (a > 0.01) {
					over(
						texRGBA[0]! / a,
						texRGBA[1]! / a,
						texRGBA[2]! / a,
						Math.min(1, a) * front,
					);
				}
			}
			const cutOf = look.cut ?? "short";
			if (cutOf === "bald") {
				return;
			}
			// His hair: as drawn, from in front; round the sides and the back,
			// down to his temples, then the nape of his neck (further, long).
			let hairA = 0;
			let fromPic = 0;
			if (front > 0) {
				fromPic = sampleA(t.hair, t, fx, fy);
				hairA = Math.min(1, fromPic) * front;
			}
			if (front < 1) {
				// (Short at the sides, whatever hangs there from in front: above
				// his ears.)
				const side = t.hairSide > 0 ? Math.min(300, t.hairSide) : 290;
				const fore = t.hairFront > 0 ? t.hairFront : 170;
				const back = cutOf === "long" ? 640 : cutOf === "big" ? 485 : 455;
				const line =
					ct >= 0
						? side + (fore - side) * ct
						: side + (back - side) * Math.min(1, -ct * 1.25);
				hairA += (1 - front) * smooth(line + 6, line - 6, fy);
			}
			if (hairA > 0.01) {
				// (His hair's own color: not the lines faces.js draws round it.)
				over(hairRGB[0], hairRGB[1], hairRGB[2], Math.min(1, hairA));
				if (hairA > 0.5) {
					ink.cloth = true;
				}
			}
		};
		const under = new Float32Array(w * h).fill(Infinity);
		const fr = b.frame;
		const shoeAt = (k: number, f: number, s: number, u: number) => {
			const m = restShoes[MESH_KINDS[k]!.endsWith("L") ? 1 : 0]!;
			const lf = m.B.f - m.A.f;
			const ls = m.B.s - m.A.s;
			const lu = m.B.u - m.A.u;
			along =
				((f - m.A.f) * lf + (s - m.A.s) * ls + (u - m.A.u) * lu) /
				(lf * lf + ls * ls + lu * lu || 1);
			return m;
		};
		// HIS OWN HAND (see meshBody.ts withHands), as meshGl.ts handPaint
		// paints it: each point where it is on the hand at rest (faceAt: along
		// it from his wrist, out of his palm, to his thumb's side) - his palm
		// and the inside of his fingers lighter, his nails, tape round his
		// fingers.
		const ramp = (a: number, z: number, x: number) => {
			const t = Math.min(1, Math.max(0, (x - a) / (z - a)));
			return t * t * (3 - 2 * t);
		};
		const handInk = (side: number) => {
			const rx = faceAt[1]! * 0.001;
			const ry = faceAt[2]! * 0.0025;
			const rz = faceAt[3]! * 0.0025;
			// (The bone of his thumb or a finger it is nearest, how far along
			// that - 0 where it leaves his palm, 1 its next joint ... 3 its tip -
			// and which way off it.)
			let best = 1e9;
			let u = 0;
			let fc = 0;
			let ox = 0;
			let oy = 1;
			let oz = 0;
			for (let c = 0; c < 5; c++) {
				const J = HAND_CHAINS[c]!.joints;
				for (let k = 0; k < 3; k++) {
					const a = J[k]!;
					const z = J[k + 1]!;
					const abx = z[0] - a[0];
					const aby = z[1] - a[1];
					const abz = z[2] - a[2];
					const t = Math.min(
						k === 2 ? 1.4 : 1,
						Math.max(
							k === 0 ? -0.6 : 0,
							((rx - a[0]) * abx + (ry - a[1]) * aby + (rz - a[2]) * abz) /
								(abx * abx + aby * aby + abz * abz),
						),
					);
					const dx = rx - (a[0] + abx * t);
					const dy = ry - (a[1] + aby * t);
					const dz = rz - (a[2] + abz * t);
					const l = dx * dx + dy * dy + dz * dz;
					if (l < best) {
						best = l;
						u = k + t;
						fc = c;
						ox = dx;
						oy = dy;
						oz = dz;
					}
				}
			}
			const ol = Math.hypot(ox, oy + 1e-6, oz) || 1;
			const P = HAND_CHAINS[fc]!.pad;
			const pad = (ox * P[0] + (oy + 1e-6) * P[1] + oz * P[2]) / ol;
			const inPalm = ramp(0, 0.006, ry) * ramp(-0.004, 0.014, rx);
			const palmOf = ramp(0.1, 0.6, pad);
			const w = fc === 0 ? ramp(0.6, 1, u) : ramp(0.15, 0.45, u);
			const e = (inPalm + (palmOf - inPalm) * w) * 0.42;
			const c = pal.skin;
			ink.r = c[0] + (pal.palm[0] - c[0]) * e;
			ink.g = c[1] + (pal.palm[1] - c[1]) * e;
			ink.b = c[2] + (pal.palm[2] - c[2]) * e;
			ink.tone = 0;
			ink.cloth = false;
			// His nail: on the back of his last bone, from a little before its
			// middle out to its end.
			const nail = ramp(2.38, 2.46, u) * ramp(-0.45, -0.6, pad);
			if (nail > 0) {
				ink.r += (c[0] + (pal.palm[0] - c[0]) * 0.62 + 6 - ink.r) * nail;
				ink.g += (c[1] + (pal.palm[1] - c[1]) * 0.62 - ink.g) * nail;
				ink.b += (c[2] + (pal.palm[2] - c[2]) * 0.62 - ink.b) * nail;
			}
			// Tape round a finger: its two bones nearest his palm, the joints
			// left bare (his thumb's two past his palm).
			const finger = fc === 0 ? THUMB : fc - 1;
			const bone = fc === 0 ? u - 1 : u;
			const inBone = bone - Math.floor(bone);
			if (
				tapedFinger(pal.tape[side]!, finger) &&
				bone >= 0 &&
				bone < 2 &&
				inBone > TAPE.from &&
				inBone < TAPE.to
			) {
				ink.r = pal.tapeColor[0];
				ink.g = pal.tapeColor[1];
				ink.b = pal.tapeColor[2];
				ink.cloth = true;
			}
		};
		const mb = drawMesh(
			posed,
			body.H,
			{
				see: b.P,
				lens: lensOf(cam, st, px, ox, oy),
				rt: fr.rt,
				dn: fr.dn,
				toward,
				w,
				h,
				paint: (k, Pf, Ps, Pu, arm, Tf, Ts, Tu) => {
					if (!MESH_LAYERED && MESH_SHELLS[k] === "shoe") {
						// (Where it is on his shoe stood flat: see meshBody.ts
						// meshTrunkOf.)
						const m = shoeAt(k, Tf, Ts, Tu);
						ink.cloth = false;
						ink.gloss = 0;
						shoePart = Math.round(faceAt[0]!);
						shoeTread = faceAt[2]!;
						shoeUp = faceAt[3]!;
						paint(m, Math.min(1, Math.max(0, along)), 0, 0, 1, 1, Tf, Ts, Tu);
						shoePart = -1;
						return m.group;
					}
					// (The sleeve of his hand over his wrist painted as his forearm
					// is: its band, his sleeve.)
					const hand = k === HAND_R_KIND || k === HAND_L_KIND;
					const sleeve = hand && faceAt[1]! < -1;
					let fc = massAt(
						sleeve ? (k === HAND_R_KIND ? FORE_R_KIND : FORE_L_KIND) : k,
						Pf,
						Ps,
						Pu,
						arm,
					);
					// (His kit on his torso painted where it is on his torso: an
					// arm raised doesn't drag his jersey up with it.)
					if (fc === torsoMass) {
						fc = massAt(k, Tf, Ts, Tu, arm);
						Pf = Tf;
						Ps = Ts;
						Pu = Tu;
					}
					ink.cloth = false;
					ink.gloss = 0;
					paint(fc, Math.min(1, Math.max(0, along)), 0, 0, 1, 1, Pf, Ps, Pu);
					if (hand && !sleeve) {
						handInk(k === HAND_L_KIND ? 1 : 0);
					}
					if (tex && (k === headKind || k === neckKind)) {
						faceOn(tex, faceAt);
					}
					return fc.group;
				},
				faced: MESH_FACED,
				faceAt,
				hem: shortsHem,
				flare: shortsFlare,
				shoe: shoeShapeOf(look.gear?.cut),
				hidden: MESH_HIDDEN,
				cuts: MESH_CUTS,
				lift: MESH_LIFT,
				keep: (k, Pf, Ps, Pu, arm) => {
					const fc = massAt(k, Pf, Ps, Pu, arm);
					const shell = MESH_SHELLS[k];
					// (The hem of his shorts cut square, and the top of each shoe
					// round his ankle: not along the mesh's own edges.)
					if (shell === "shorts") {
						return !trousers && along <= 1;
					}
					// (And up to the top of their waistband, over his jersey.)
					if (shell === "shortsTop") {
						const U = (Pf - pel.f) * spine.f + (Pu - pel.u) * spine.u;
						return U <= cut.waist + cut.band;
					}
					if (shell === "shoe") {
						return (
							Pu - (fc.side ? sk.legL : sk.legR).end.u + body.ankleH <=
							cut.shoeTop
						);
					}
					// (His jersey, hanging loose: its sleeves off, where it goes with
					// his arm; and where the cut of it is skin - his neck, his
					// armholes - none of it there.)
					if (arm > 0.5) {
						return false;
					}
					ink.cloth = false;
					paint(fc, Math.min(1, Math.max(0, along)), 0, 0, 1, 1, Pf, Ps, Pu);
					return ink.cloth;
				},
				ink,
			},
			d,
			under,
			owner,
		);
		const kept = b.masses.filter((c) => MESH_KEEPS.has(c.kind));
		const hb = shade(
			{ ...b, masses: kept },
			GROUPS,
			d,
			w,
			h,
			paint,
			ink,
			(kind) => kind === HAND || kind === NAIL,
			owner,
			true,
			under,
		);
		box = {
			x0: Math.min(mb.x0, hb.x0),
			y0: Math.min(mb.y0, hb.y0),
			x1: Math.max(mb.x1, hb.x1),
			y1: Math.max(mb.y1, hb.y1),
		};
	} else {
		box = shade(
			b,
			GROUPS,
			d,
			w,
			h,
			paint,
			ink,
			(kind) => kind === HAND || kind === NAIL,
			owner,
			true,
		);
	}

	let over: ImageData | undefined;
	if (owner) {
		over = new ImageData(w, h);
		const od = over.data;
		let any = false;
		for (let i = 0; i < w * h; i++) {
			const g = owner[i]!;
			if (g < 0) {
				continue;
			}
			const side =
				g === G_ARM || g === G_HAND || (g >= G_FINGER && g < G_FINGER + 5)
					? 0
					: g === G_ARM + 1 ||
						  g === G_HAND + 1 ||
						  (g >= G_FINGER + 5 && g < G_FINGER + 10)
						? 1
						: -1;
			if ((side >= 0 && b.late[side]) || (g === G_BALL && b.late[2])) {
				od[i * 4] = d[i * 4]!;
				od[i * 4 + 1] = d[i * 4 + 1]!;
				od[i * 4 + 2] = d[i * 4 + 2]!;
				od[i * 4 + 3] = d[i * 4 + 3]!;
				any = true;
			}
		}
		if (!any) {
			over = undefined;
		}
	}
	return {
		img,
		...(over ? { over } : {}),
		head: b.head,
		box,
	};
};
