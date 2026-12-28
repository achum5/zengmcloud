import type { HeadDeep } from "./headGeo.ts";
import { type PicCanvas, type PicPen } from "./canvases.ts";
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
import { project, type Camera, type Projected } from "./camera.ts";
import { bodyPoint, neckLook, poseOf, type PlayerState } from "./evaluate.ts";
import type {
	FaceTex,
	HairCut,
	HairStyle,
	HeadSprite,
	Profile,
} from "./faces.ts";
import type { KitArt } from "./kitArt.ts";
import type { OwnFit } from "./ownKit.ts";
import { capBack, capSide, type Cap } from "./cap.ts";
import { cutTo, type Cut } from "./cut.ts";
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
import { neckOf } from "./neck.ts";
import { bowed, skeleton, type Body, type Pose, type V3 } from "./poses.ts";
import { LOOK as GL_LOOK } from "./gpu/look.ts";

// WHAT HE LOOKS LIKE - and his head (see sprite.ts).
//
// What a player wears - his team's uniform, his own gear - or an official, a
// coach or a photographer his clothes; his skin, his hair. His body is
// sculpted from it (see sculpt.ts); his head is drawn here: his BBGM face
// when it turns to the camera, his head in profile side on, the back of his
// head facing away.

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

type P2 = { x: number; y: number };

// Round his head - centered at x, y, `r` its radius - all that is drawn on
// it, his hair standing up off it the highest it goes (see cutTo).
type Near = { x: number; y: number; reach: number };
const nearHead = (x: number, y: number, r: number): Near => ({
	x,
	y,
	reach: r * 3.5,
});

// His face is drawn a little above the true middle of his head (in head
// radii): from the camera up in the stands his chin would hide his neck, and
// a cartoon shows it.
const FACE_LIFT = 0.15;

// What is dark on his face, in this.
const INK = "#17120f";

const lerp2 = (a: P2, b: P2, f: number): P2 => ({
	x: a.x + (b.x - a.x) * f,
	y: a.y + (b.y - a.y) * f,
});

// A closed shape through points, smoothed - for cloth.
const softPoly = (pts: P2[]): Path2D => {
	const p = new Path2D();
	const n = pts.length;
	const mid = (i: number) => lerp2(pts[i % n]!, pts[(i + 1) % n]!, 0.5);
	const m0 = mid(0);
	p.moveTo(m0.x, m0.y);
	for (let i = 1; i <= n; i++) {
		const c = pts[i % n]!;
		const m = mid(i);
		p.quadraticCurveTo(c.x, c.y, m.x, m.y);
	}
	p.closePath();
	return p;
};

const parse = (c: string): [number, number, number] => {
	const m = /^#?([\da-f]{6})$/i.exec(c.trim());
	if (m) {
		const n = Number.parseInt(m[1]!, 16);
		return [(n >> 16) & 255, (n >> 8) & 255, n & 255];
	}
	const r = /rgba?\(\s*([\d.]+)\s*,\s*([\d.]+)\s*,\s*([\d.]+)/i.exec(c);
	if (r) {
		return [Number(r[1]), Number(r[2]), Number(r[3])];
	}
	return [128, 128, 128];
};

// A color's red, green and blue (0 - 255).
export const rgbOf = (c: string): [number, number, number] => parse(c);

// A color a little darker (f < 0) or lighter (f > 0).
const shades = new Map<string, string>();
// How light a color is, 0 (black) to 1 (white).
export const lightness = (c: string): number => {
	const [r, g, b] = parse(c);
	return (0.2126 * r + 0.7152 * g + 0.0722 * b) / 255;
};

export const shade = (c: string, f: number): string => {
	const key = `${c}|${f}`;
	let out = shades.get(key);
	if (out === undefined) {
		const [r, g, b] = parse(c);
		const t = f < 0 ? 0 : 255;
		const k = Math.abs(f);
		const mix = (v: number) => Math.round(v + (t - v) * k);
		out = `rgb(${mix(r)}, ${mix(g)}, ${mix(b)})`;
		shades.set(key, out);
	}
	return out;
};

// HIS HEAD WITH DEPTH AS IT IS NOW: his own, or what stands in for it till it is
// made (see faces.ts loadHead).
export const deepNow = ({ head }: Look): HeadDeep | undefined =>
	head?.deep ?? head?.plain;
// WHETHER HE IS DRAWN WITH IT (see gpu/heads3d.ts) - in his cap if he wears
// one - or flat over him (see drawHeadAt).
export const headWithDepth = (look: Look): boolean => {
	const deep = deepNow(look);
	return (
		GL_LOOK.head3d && !!deep && (!look.cap || !!deep.cap) && !look.silhouette
	);
};
// HOW BIG HIS HEAD IS DRAWN, its radius (feet): with depth, as his skeleton
// has it; drawn flat, bigger (see poses.ts Proportions `drawnHead`).
export const headRadius = (body: Body, look: Look): number =>
	headWithDepth(look) ? body.headR : (body.drawnR ?? body.headR);
// HOW MUCH OF HIS NECK GOES ON IN UNDER HIS JAW, out to his chin (see neck.ts
// neckPieces): all of it, his head with depth to have it in; a picture of a
// head only hides what is behind it.
export const underJaw = (look: Look): number => (headWithDepth(look) ? 1 : 0.7);
// Where the middle of a head drawn flat is (`head`: his own head's, as
// headOf has it): bigger than his own, its chin where his is - crown to chin
// 2.45 radii, its middle FACE_LIFT of one over the head's.
const CHIN_UNDER = 2.45 / 2 - FACE_LIFT;
export const drawnMiddle = (body: Body, head: V3): V3 => {
	const grow = (body.drawnR ?? body.headR) - body.headR;
	return grow === 0
		? head
		: { f: head.f, s: head.s, u: head.u + grow * CHIN_UNDER };
};

// His head's picture, to draw from - or none, never painted for a man with his
// head with depth (see faces.ts loadHead): wanted all the same (no card to draw
// him with it), painted now.
const pictured = (sprite: HeadSprite | undefined): HeadSprite | undefined => {
	if (sprite?.img.width === 0) {
		sprite.again?.(sprite);
		return undefined;
	}
	return sprite;
};

// His head on its own, for a sprite to draw over his body (drawn flat - see
// drawnMiddle).
export const drawHeadAt = (
	ctx: PicPen,
	cam: Camera,
	st: PlayerState,
	body: Body,
	look: Look,
	// Where his head is on his body (see headOf), and his pose, if already
	// known.
	head?: V3,
	pose?: PoseNow,
) => {
	const q = pose ?? poseOf(st);
	head = drawnMiddle(body, head ?? headOf(st, body, q));
	const at = (v: V3): Projected => project(cam, bodyPoint(st, v));
	const toCamX = cam.pos.x - st.x;
	const toCamY = cam.pos.y - st.y;
	const toCamL = Math.hypot(toCamX, toCamY) || 1;
	// (Turned on his neck to see the ball - see lookAt.)
	const turned = ((st.look ?? 0) * Math.PI) / 180;
	const front =
		(Math.cos(st.yaw + turned) * toCamX + Math.sin(st.yaw + turned) * toCamY) /
		toCamL;
	const headC = at(head);
	drawHead(
		ctx,
		headC,
		(body.drawnR ?? body.headR) * headC.k,
		look,
		front,
		at,
		head,
		turned,
		Math.max(yellOf(st), q.yell),
		whistleOf(st),
		bowOf(q, body),
		q.grin,
	);
};
// What his head as drawHeadAt draws it comes out as, but for where it is on
// the picture and just how big: how big to within a step (HEAD_SIZES), which
// way round (the picture's px across his head each way from its middle), how
// far round to the camera he is, turned on his neck, his mouth, his head
// bowed, his grin - each to what moves what is drawn a quarter of a px, at
// that step's size. The same, and it is the same picture of his head moved
// over and stretched to his size (`r`, his head's radius on the picture, px
// - see gpu/scene.ts heads).
export const HEAD_SIZES = 24;
export const headKey = (
	cam: Camera,
	st: PlayerState,
	body: Body,
	q: PoseNow = poseOf(st),
	own = headOf(st, body, q),
): { key: number[]; r: number } => {
	const at = (v: V3): Projected => project(cam, bodyPoint(st, v));
	const head = drawnMiddle(body, own);
	const c = at(head);
	const R = body.drawnR ?? body.headR;
	const r = R * c.k;
	const size = Math.round(Math.log2(Math.max(r, 1e-3)) * HEAD_SIZES);
	// (Each to a quarter of a px, at that size.)
	const px = 4 * 2 ** (size / HEAD_SIZES);
	const out: number[] = [size];
	for (const d of [
		{ f: R, s: 0, u: 0 },
		{ f: 0, s: R, u: 0 },
		{ f: 0, s: 0, u: R },
	]) {
		const p = at({ f: head.f + d.f, s: head.s + d.s, u: head.u + d.u });
		out.push(
			Math.round(((p.x - c.x) / r) * px * 0.5),
			Math.round(((p.y - c.y) / r) * px * 0.5),
		);
	}
	const toCamX = cam.pos.x - st.x;
	const toCamY = cam.pos.y - st.y;
	const toCamL = Math.hypot(toCamX, toCamY) || 1;
	const turned = ((st.look ?? 0) * Math.PI) / 180;
	const front =
		(Math.cos(st.yaw + turned) * toCamX + Math.sin(st.yaw + turned) * toCamY) /
		toCamL;
	out.push(
		Math.round(front * px),
		Math.round(turned * px),
		Math.round(Math.max(yellOf(st), q.yell) * px * 0.4),
		whistleOf(st) ? 1 : 0,
		Math.round(bowOf(q, body) * px),
		Math.round(q.grin * px * 0.4),
	);
	return { key: out, r };
};
// How far his head is bowed for his face (see poses.ts bowed).
export const bowOf = (q: Pose, body: Body): number =>
	bowed(q, skeleton(body, q));
// (Bowed right down, his face so much shorter and so far down - head radii;
// tipped back, the same.)
const BOW_FROM = 0.3;
const BOW_SQUASH = 0.32;
const BOW_DROP = 0.3;
const TIP_SQUASH = 0.16;
const TIP_LIFT = 0.12;
// Where his head is on his body, in his pose, on his neck as it is (see
// neck.ts): the middle of it.
export const headOf = (
	st: PlayerState,
	body: Body,
	q: PoseNow = poseOf(st),
): V3 =>
	neckOf(skeleton(body, q), body.H, body.headR, neckLook(st), bowOf(q, body))
		.middle;
// (His pose, as poseOf has it.)
type PoseNow = ReturnType<typeof poseOf>;

// How far round to the camera he is (1 facing it, -1 away) when his head
// shows in profile, and when his face does instead. (Drawn in sixteen turns,
// he shows his profile square on and a turn either side of it toward the
// camera, his face from two turns on.) One or the other, never both: his
// face faded in over his profile is the two blended into one smear.
const PROFILE_FROM = -0.3;
const FACE_FROM = 0.5;

// THE SHAPE OF HIS HAIR, side on and from behind (see HairStyle): round a
// skull centered at (cx, cy), rx across and ry tall, it stands off his head
// - the more the nearer the top - cut flat or curly or spiky at its edge, or
// only in a strip down the middle. `fwd` is which way he faces on screen (0
// from behind): spikes sweep back from it. `side` (0 to 1) is how side on he
// is: a strip down the middle of his head is all of the top of it side on.
// `big`: full round his head, out past his ears.
const hairOutline = (
	cx: number,
	cy: number,
	rx: number,
	ry: number,
	style: HairStyle,
	fwd: number,
	side: number,
	big: boolean,
): Path2D => {
	const N = 96;
	const h = style.height;
	// (A flat top goes straight up from the sides of his head.)
	const k = style.top === "flat" ? 0.12 : style.top === "smooth" ? 1.2 : 1;
	// The top of a flat top.
	const flat = cy - ry * (1.04 + h * 0.8);
	const band = 0.5 + side * 2;
	const pts: P2[] = [];
	for (let i = 0; i < N; i++) {
		const a = (i / N) * Math.PI * 2;
		const up = Math.max(0, -Math.sin(a));
		let grow = 1.04 + (big ? 0.14 * Math.max(0, 0.4 + 0.6 * up) : 0);
		let lift = h * up ** k;
		if (style.strip) {
			lift *= Math.max(0, 1 - (Math.cos(a) / band) ** 2) * (0.6 + 0.4 * side);
		}
		if (style.top === "curly") {
			grow += 0.07 * Math.abs(Math.sin(a * 9)) * up ** 0.5;
		} else if (style.top === "spiky") {
			// Spikes, swept back the way he isn't facing (from behind,
			// standing straight up).
			const t = (a * 7) / Math.PI;
			const saw = fwd === 0 ? Math.abs((t % 2) - 1) : (t * Math.sign(fwd)) % 1;
			lift += (0.12 + h * 0.3) * Math.abs(saw) * up ** 0.6;
		}
		const x = cx + rx * grow * Math.cos(a);
		let y = cy + ry * grow * Math.sin(a) - lift * ry;
		if (style.top === "flat") {
			y = Math.max(y, flat);
		}
		pts.push({ x, y });
	}
	return softPoly(pts);
};

// A color part way to another.
const mix = (a: string, b: string, f: number): string => {
	const [r0, g0, b0] = parse(a);
	const [r1, g1, b1] = parse(b);
	const c = (x: number, y: number) =>
		Math.round(x + (y - x) * f)
			.toString(16)
			.padStart(2, "0");
	return `#${c(r0, r1)}${c(g0, g1)}${c(b0, b1)}`;
};

// His hair, filled in `hair` (its outline, over his skull) where `cap` lets
// it (above his hairline): in his hair color - thin all over, or faded low at
// the sides and back toward his skin from `fadeTop` down to `fadeBottom`;
// for a strip down the middle, faded outside `strip` (x0 to x1) as well;
// bald on top, inside `crown`.
const fillHair = (
	ctx: PicPen,
	near: Near,
	hair: Path2D,
	cap: Path2D,
	look: Look,
	style: HairStyle | undefined,
	fadeTop: number,
	fadeBottom: number,
	crown: { x: number; y: number; rx: number; ry: number },
	strip?: { x0: number; x1: number },
) => {
	const cuts: Cut[] = [cap, hair];
	if (style?.crown) {
		const bald = new Path2D();
		bald.rect(-1e4, -1e4, 2e4, 2e4);
		bald.ellipse(crown.x, crown.y, crown.rx, crown.ry, 0, 0, Math.PI * 2);
		cuts.push([bald, "evenodd"]);
	}
	cutTo(ctx, cuts, near, (g) => {
		g.fillStyle =
			style?.thin || style?.crown ? mix(look.skin, look.hair, 0.6) : look.hair;
		g.fill(cap);
		const skin = mix(look.skin, look.hair, 0.3);
		if (style?.fade || style?.strip) {
			const fade = g.createLinearGradient(0, fadeTop, 0, fadeBottom);
			fade.addColorStop(0, `${skin}00`);
			fade.addColorStop(0.6, `${skin}b3`);
			fade.addColorStop(1, `${skin}d9`);
			g.fillStyle = fade;
			g.fill(cap);
		}
		if (style?.strip && strip) {
			// (Fading off either side of it.)
			const soft = (strip.x1 - strip.x0) * 0.7;
			const fade = g.createLinearGradient(
				strip.x0 - soft,
				0,
				strip.x1 + soft,
				0,
			);
			const f = soft / (strip.x1 - strip.x0 + 2 * soft);
			fade.addColorStop(0, `${skin}b3`);
			fade.addColorStop(f, `${skin}00`);
			fade.addColorStop(1 - f, `${skin}00`);
			fade.addColorStop(1, `${skin}b3`);
			g.fillStyle = fade;
			g.fill(cap);
		}
	});
};

// The rest of his hair, over what fillHair has done: the partings between
// rows of it (cornrows) - `rows` drawn in them, inside `hair` - and a bun
// (centered at `bun`).
const hairExtras = (
	ctx: PicPen,
	near: Near,
	hair: Path2D,
	cap: Path2D,
	look: Look,
	style: HairStyle | undefined,
	r: number,
	rows: (p: Path2D) => void,
	bun: P2,
) => {
	if (style?.rows) {
		const p = new Path2D();
		rows(p);
		cutTo(ctx, [cap, hair], near, (g) => {
			g.strokeStyle = mix(look.skin, look.hair, 0.35);
			g.lineWidth = Math.max(0.6, r * 0.08);
			g.lineCap = "round";
			g.stroke(p);
		});
	}
	if (style?.bun) {
		const p = new Path2D();
		p.ellipse(bun.x, bun.y, r * 0.34, r * 0.3, 0, 0, Math.PI * 2);
		ctx.fillStyle = look.hair;
		ctx.fill(p);
	}
};

// A headband, side on: how high (head radii above the middle of his face) its
// top edge sits at his brow and at the back of his head, and how wide it is.
const BAND_FRONT = -0.58;
const BAND_BACK = -0.2;
const BAND_WIDE = 0.24;

// His head side on: the line of his brow, nose, lips and chin, an eye, his
// ear, and his hair - and beard, headband - as they sit on his skull, in his
// own skin and hair. `turn` is the way his nose points on screen.
const profileHead = (
	ctx: PicPen,
	c: P2,
	r: number,
	turn: 1 | -1,
	look: Look,
	// His mouth open (0 to 1): a yell, slamming it home, swatting it away,
	// flexing after (see yellOf).
	yell = 0,
	// An official's whistle in his mouth, blowing it (see whistleOf).
	whistle = false,
) => {
	const P = (u: number, v: number): P2 => ({
		x: c.x + turn * u * r,
		y: c.y + v * r,
	});
	const near = nearHead(c.x, c.y, r);
	const cut = look.cut ?? "short";
	const hairy = cut !== "bald" && look.hair !== look.skin;
	const pro = look.profile ?? {};
	// His nose out from his face, as big as his face has it; his jaw and
	// chin fuller, lower, the fuller his face.
	const nose = Math.min(1.5, Math.max(0.7, pro.nose ?? 1));
	const N = (u: number, v: number) => P(0.9 + (u - 0.9) * nose, v);
	const full = Math.min(1, Math.max(0, pro.full ?? 0.5)) - 0.5;
	// Skull, brow, the bridge of his nose and its tip, lips, chin, the line
	// of his jaw, and round the back of his head.
	const head = softPoly([
		P(-0.14, -1.06),
		P(0.46, -1.0),
		P(0.78, -0.66),
		P(0.86, -0.32),
		P(0.92, -0.14),
		P(0.8, -0.03),
		N(0.92, 0.06),
		N(1.06, 0.17),
		N(1.12, 0.24),
		N(1.04, 0.3),
		N(0.93, 0.31),
		P(0.9, 0.34),
		P(0.94, 0.4),
		P(0.84 - 0.1 * yell, 0.47 + 0.05 * yell),
		P(0.92 - 0.02 * yell, 0.54 + 0.16 * yell),
		P(0.8, 0.64 + 0.14 * yell),
		P(0.9 + full * 0.04, 0.78 + full * 0.06 + 0.13 * yell),
		P(0.7, 0.92 + full * 0.1 + 0.11 * yell),
		P(0.26, 0.86 + full * 0.16 + 0.06 * yell),
		P(-0.08, 0.64 + full * 0.14),
		P(-0.58, 0.5),
		P(-1.0, 0.1),
		P(-0.9, -0.62),
	]);
	// A little bigger, for what grows on it.
	const grown = softPoly([
		P(-0.15, -1.12),
		P(0.5, -1.06),
		P(0.84, -0.68),
		P(0.92, -0.32),
		P(0.98, 0.0),
		P(1.0, 0.5),
		P(0.96, 0.82),
		P(0.72, 0.98),
		P(0.24, 0.92),
		P(-0.1, 0.7),
		P(-0.62, 0.56),
		P(-1.07, 0.12),
		P(-0.96, -0.66),
	]);
	const earK = 0.8 + 0.2 * Math.min(1.5, Math.max(0.5, pro.ear ?? 1));
	// His ear: the rim round from the top of it, fuller up top, down to the
	// lobe and in under it to his cheek; and the fold inside it.
	const E = (u: number, v: number) => P(-0.1 + u * earK, 0.08 + v * earK);
	const ear = softPoly([
		E(0.08, -0.26),
		E(-0.12, -0.27),
		E(-0.2, -0.12),
		E(-0.16, 0.06),
		E(-0.1, 0.2),
		E(-0.02, 0.29),
		E(0.08, 0.27),
		E(0.12, 0.14),
		E(0.14, -0.1),
	]);
	const fold = new Path2D();
	{
		const a = E(0.06, -0.17);
		const b = E(-0.1, -0.12);
		const c2 = E(-0.06, 0.12);
		const d = E(0.05, 0.17);
		fold.moveTo(a.x, a.y);
		fold.bezierCurveTo(b.x, b.y, c2.x, c2.y, d.x, d.y);
	}
	// Where his hair ends: across his forehead, back over his ear, and down
	// to the nape of his neck - lower at the back the more there is of it.
	const nape = cut === "long" ? 1.25 : cut === "big" ? 0.62 : 0.46;
	const line = [
		P(0.74, -0.66),
		P(0.4, -0.56),
		P(0.1, -0.4),
		P(-0.2, -0.12),
		P(-0.36, 0.26),
		P(-0.56, nape),
		P(-1.6, nape + 0.2),
	];
	const above = new Path2D();
	above.moveTo(line[0]!.x, line[0]!.y);
	for (const q of line.slice(1)) {
		above.lineTo(q.x, q.y);
	}
	for (const q of [P(-1.6, -1.8), P(1.6, -1.8), P(1.6, -0.66)]) {
		above.lineTo(q.x, q.y);
	}
	above.closePath();
	const style = look.style;
	const m = P(-0.04, -0.08);
	const hair = new Path2D();
	if (cut !== "long" && style) {
		hair.addPath(
			hairOutline(m.x, m.y, r, r * 1.04, style, turn, 1, cut === "big"),
		);
	} else if (cut === "big") {
		const h = P(-0.16, -0.34);
		hair.ellipse(h.x, h.y, r * 1.14, r * 1.02, 0, 0, Math.PI * 2);
	} else if (cut === "long") {
		hair.addPath(
			softPoly([
				P(-0.15, -1.12),
				P(0.52, -1.06),
				P(0.86, -0.68),
				P(0.4, 0.0),
				P(-0.4, 1.3),
				P(-0.9, 1.3),
				P(-1.1, 0.2),
				P(-0.98, -0.68),
			]),
		);
	} else {
		hair.addPath(grown);
	}
	ctx.fillStyle = look.skin;
	ctx.fill(head);
	const shadow = shade(look.skin, -0.18);
	// Light from in front of him and above: the back of his jaw and the
	// underside of it in shade, his cheek round from it lit.
	cutTo(ctx, [head], near, (g) => {
		g.fillStyle = shade(look.skin, -0.1);
		g.fill(
			softPoly([
				P(-0.04, 0.36),
				P(0.28, 0.62),
				P(0.64, 0.78),
				P(0.86, 0.84),
				P(0.8, 1.1),
				P(0.2, 1.05),
				P(-0.36, 0.7),
				P(-0.3, 0.4),
			]),
		);
	});
	// His beard, on his jaw, his chin, his lip - and by his ear.
	const whiskers = new Path2D();
	if (pro.jaw) {
		whiskers.addPath(
			softPoly([
				P(-0.1, 0.12),
				P(0.3, 0.3),
				P(0.66, 0.4),
				P(0.86, 0.5),
				P(1.0, 0.7),
				P(0.8, 1.02),
				P(0.2, 0.98),
				P(-0.2, 0.62),
			]),
		);
	}
	if (pro.chin) {
		whiskers.addPath(
			softPoly([P(0.6, 0.54), P(0.98, 0.54), P(0.98, 0.98), P(0.56, 0.98)]),
		);
	}
	if (pro.lip) {
		whiskers.addPath(
			softPoly([P(0.6, 0.3), P(0.98, 0.32), P(0.94, 0.42), P(0.62, 0.4)]),
		);
	}
	if (pro.burns) {
		whiskers.addPath(
			softPoly([P(0.02, -0.22), P(0.13, -0.2), P(0.12, 0.3), P(0.03, 0.28)]),
		);
	}
	if (pro.jaw || pro.chin || pro.lip || pro.burns) {
		cutTo(ctx, [head], near, (g) => {
			g.fillStyle = cut === "bald" ? shade(look.skin, -0.55) : look.hair;
			g.fill(whiskers);
		});
	}
	ctx.fillStyle = look.skin;
	ctx.fill(ear);
	ctx.strokeStyle = shadow;
	ctx.lineWidth = Math.max(0.6, r * 0.045);
	ctx.lineCap = "round";
	ctx.stroke(fold);
	if (hairy) {
		// (Side on, a strip down the middle of his head is the whole top of
		// it: faded below its crest.)
		fillHair(
			ctx,
			near,
			hair,
			above,
			look,
			style,
			c.y + r * (style?.strip ? -1.0 : -0.5),
			c.y + r * (style?.strip ? -0.45 : 0.3),
			// (Bald from his brow back over the top of his head.)
			{ ...P(0.3, -0.72), rx: r * 0.95, ry: r * 0.62 },
		);
		hairExtras(
			ctx,
			near,
			hair,
			above,
			look,
			style,
			r,
			(p) => {
				// Back over his skull, front to back, a row above the next.
				for (const dv of [0.3, 0.62]) {
					p.moveTo(m.x + turn * r, m.y + dv * r);
					p.ellipse(
						m.x,
						m.y + dv * r,
						r,
						r * 1.04,
						0,
						turn > 0 ? 0 : Math.PI,
						turn > 0 ? -Math.PI : 0,
						turn > 0,
					);
				}
			},
			P(-0.46, -1.1 - (style?.height ?? 0)),
		);
	}
	if (pro.band) {
		// Round his head at his brow (or up over his hair), his team's
		// colors - high on his forehead, sloping down over the tops of his
		// ears to the back of his head, bowed a little where it rounds his
		// skull toward the camera.
		const lift = pro.band.high ? -0.32 : 0;
		const edge = (v: number) => {
			const a = P(0.98, BAND_FRONT + v + lift);
			const m = P(-0.1, (BAND_FRONT + BAND_BACK) / 2 + v + lift + 0.06);
			const b = P(-1.2, BAND_BACK + v + lift);
			return { a, m, b };
		};
		const top = edge(0);
		const bottom = edge(BAND_WIDE);
		const band = new Path2D();
		band.moveTo(top.a.x, top.a.y);
		band.quadraticCurveTo(top.m.x, top.m.y, top.b.x, top.b.y);
		band.lineTo(bottom.b.x, bottom.b.y);
		band.quadraticCurveTo(bottom.m.x, bottom.m.y, bottom.a.x, bottom.a.y);
		band.closePath();
		const { color, stripe } = pro.band;
		const mid = edge(BAND_WIDE / 2);
		cutTo(ctx, [grown], near, (g) => {
			g.fillStyle = color;
			g.fill(band);
			g.strokeStyle = stripe;
			g.lineWidth = r * 0.05;
			g.beginPath();
			g.moveTo(mid.a.x, mid.a.y);
			g.quadraticCurveTo(mid.m.x, mid.m.y, mid.b.x, mid.b.y);
			g.stroke();
		});
	}
	if (look.silhouette) {
		return;
	}
	// His eye side on: a wedge of white back from the front of it, the
	// iris a sliver at its front edge, under the line of his upper lid -
	// lashes out at its front - set in a little under his brow.
	ctx.fillStyle = "#f6f2ec";
	ctx.fill(
		softPoly([P(0.57, -0.06), P(0.72, -0.11), P(0.77, -0.05), P(0.7, -0.01)]),
	);
	ctx.fillStyle = INK;
	ctx.beginPath();
	const iris = P(0.72, -0.06);
	ctx.ellipse(iris.x, iris.y, r * 0.03, r * 0.055, 0, 0, Math.PI * 2);
	ctx.fill();
	ctx.strokeStyle = INK;
	ctx.lineCap = "round";
	ctx.lineWidth = Math.max(0.6, r * 0.05);
	ctx.beginPath();
	const lid0 = P(0.56, -0.07);
	const lid1 = P(0.79, -0.08);
	ctx.moveTo(lid0.x, lid0.y);
	ctx.quadraticCurveTo(P(0.68, -0.15).x, P(0.68, -0.15).y, lid1.x, lid1.y);
	ctx.stroke();
	ctx.strokeStyle =
		cut === "bald" || !hairy ? shade(look.skin, -0.5) : shade(look.hair, -0.1);
	ctx.lineWidth = Math.max(0.8, r * 0.09);
	ctx.beginPath();
	// (Yelling, knit: down over his eye toward his nose.)
	const brow0 = P(0.48, -0.24);
	const brow1 = P(0.84, -0.22 + 0.07 * yell);
	ctx.moveTo(brow0.x, brow0.y);
	const browMid = P(0.66, -0.3 + 0.05 * yell);
	ctx.quadraticCurveTo(browMid.x, browMid.y, brow1.x, brow1.y);
	ctx.stroke();
	if (pro.eyeBlack) {
		ctx.fillStyle = INK;
		ctx.fill(
			softPoly([P(0.5, 0.04), P(0.78, 0.04), P(0.76, 0.13), P(0.52, 0.13)]),
		);
	}
	// His nostril and the line of his mouth.
	ctx.strokeStyle = shade(look.skin, -0.45);
	ctx.lineWidth = Math.max(0.6, r * 0.045);
	ctx.beginPath();
	// (The wing of his nostril, round from the tip to his cheek.)
	const n0 = N(0.95, 0.29);
	ctx.moveTo(n0.x, n0.y);
	ctx.bezierCurveTo(
		N(0.86, 0.3).x,
		N(0.86, 0.3).y,
		N(0.84, 0.21).x,
		N(0.84, 0.21).y,
		N(0.93, 0.2).x,
		N(0.93, 0.2).y,
	);
	ctx.stroke();
	if (!pro.lip) {
		cutTo(ctx, [head], near, (g) => {
			g.fillStyle = shade(look.skin, -0.14);
			g.fill(
				softPoly([P(0.8, 0.37), P(0.99, 0.39), P(0.99, 0.55), P(0.82, 0.55)]),
			);
		});
	}
	ctx.strokeStyle = shade(look.skin, -0.6);
	if (yell > 0.05) {
		// Open: dark inside, between his lips, back to the corner of it.
		ctx.fillStyle = "#3a1416";
		ctx.fill(
			softPoly([
				P(0.95, 0.42),
				P(0.74 - 0.08 * yell, 0.46 + 0.07 * yell),
				P(0.93 - 0.02 * yell, 0.5 + 0.17 * yell),
			]),
		);
		// (His top teeth, along the top of it.)
		if (yell > 0.3) {
			ctx.fillStyle = "#f4efe6";
			ctx.fill(
				softPoly([
					P(0.94, 0.425),
					P(0.8, 0.46),
					P(0.81, 0.49),
					P(0.935, 0.465),
				]),
			);
		}
	} else {
		ctx.beginPath();
		const m0 = P(0.9, 0.47);
		ctx.moveTo(m0.x, m0.y);
		ctx.quadraticCurveTo(
			P(0.82, 0.48).x,
			P(0.82, 0.48).y,
			P(0.77, 0.46).x,
			P(0.77, 0.46).y,
		);
		ctx.stroke();
	}
	if (whistle) {
		// Out past his lips, a lanyard down from it.
		ctx.fillStyle = INK;
		ctx.fill(softPoly([P(0.9, 0.41), P(1.2, 0.4), P(1.22, 0.52), P(0.9, 0.5)]));
	}
	ctx.lineCap = "butt";
};
// An official blowing his whistle: as his hand goes up to stop the clock,
// and through the first of whatever call he makes.
const WHISTLES = new Set(["waveOff", "travel"]);
export const whistleOf = (st: { anim: string; phase: number }): boolean =>
	((st.anim === "signalUp" || st.anim === "signalStop") && st.phase < 0.6) ||
	(WHISTLES.has(st.anim) && st.phase < 0.35);
// How far his mouth is open (0 to 1), by what he is doing: through the
// slam of a dunk, the swat of a block, a flex or a roar after - and, less
// open, having words with an official over a call, a coach calling out to
// his players, the bench up cheering (each time round, a loop).
const YELLS: Partial<Record<string, [number, number, number?]>> = {
	protest: [0.1, 0.9, 0.55],
	talk: [0.1, 0.55, 0.45],
	// (The bench up on its feet for a big play, and a man clapping and
	// calling out to his teammates.)
	cheer: [0.05, 0.7, 0.8],
	clapCall: [0.1, 0.5, 0.5],
	// (And gritted, part open: up for a board, fighting for position,
	// boxing out.)
	board: [0.2, 0.8, 0.6],
	boardTuck: [0.2, 0.8, 0.6],
	boardSplit: [0.2, 0.8, 0.6],
	boardHigh: [0.2, 0.8, 0.6],
	fight: [0.05, 0.95, 0.4],
	boxOut: [0, 1, 0.3],
	boxOutHigh: [0, 1, 0.3],
	boxOutWide: [0, 1, 0.3],
	dunk: [0.35, 0.95],
	dunkKnee: [0.35, 0.95],
	dunk1: [0.35, 0.95],
	dunk1Wing: [0.35, 0.95],
	dunkPump: [0.35, 0.95],
	dunkPump1: [0.35, 0.95],
	tomahawk: [0.35, 0.95],
	tomahawkTwo: [0.35, 0.95],
	windmill: [0.4, 0.95],
	dunk360: [0.4, 0.95],
	block: [0.3, 0.85],
	blockTwo: [0.3, 0.85],
	chaseDown: [0.3, 0.9],
	blockSwat: [0.3, 0.85],
	flex: [0.05, 0.95],
	fistPump: [0.05, 0.95],
	armsWide: [0.05, 0.95],
	skyPoint: [0.05, 0.95],
	roar: [0.05, 0.95],
	roarUp: [0.05, 0.95],
	chestPound: [0.1, 0.9],
	jerseyTug: [0.15, 0.9],
	tooSmall: [0.1, 0.9],
	raiseRoof: [0.1, 0.9],
	chestBump: [0.2, 0.8],
	celebrate: [0.15, 0.85],
	celebrateBoth: [0.15, 0.85],
	joyLeap: [0.05, 0.95],
	linkLeap: [0.05, 0.95],
	reachIn: [0.1, 0.9],
	trophyLift: [0.4, 1],
	trophyHigh: [0, 1],
};
export const yellOf = (st: {
	anim: string;
	phase: number;
	// (Or letting it out with an arm on the run - see ArmPose.)
	arm?: { w: number; yell?: number };
}): number => {
	const arm = st.arm?.yell ? st.arm.yell * Math.min(1, st.arm.w) : 0;
	const w = YELLS[st.anim];
	if (!w) {
		return arm;
	}
	// (A loop's phase runs on: the yell each time round.)
	const u = st.phase > 1 ? st.phase % 1 : st.phase;
	const k = Math.min((u - w[0]) / 0.08, (w[1] - u) / 0.08, 1);
	return Math.max(arm, k <= 0 ? 0 : k * k * (3 - 2 * k) * (w[2] ?? 1));
};

const drawHead = (
	ctx: PicPen,
	middle: Projected,
	r: number,
	look: Look,
	front: number,
	at: (v: V3) => Projected,
	head: V3,
	// How far it is turned from the way the rest of him faces (radians,
	// the way his yaw turns: his left is his body's -s).
	turned = 0,
	// His mouth open (see yellOf).
	yell = 0,
	// An official's whistle in his mouth (see whistleOf).
	whistle = false,
	// His head bowed (to 1: right down) or tipped back (to -1).
	bow = 0,
	// Grinning (0 to 1).
	grin = 0,
) => {
	const c = { x: middle.x, y: middle.y - r * FACE_LIFT };
	// Which way his nose points on screen.
	const ahead = at({
		f: head.f + Math.cos(turned),
		s: head.s - Math.sin(turned),
		u: head.u,
	});
	const turn = Math.sign(ahead.x - c.x) || 1;
	const sprite = pictured(look.head);
	const cut = look.cut ?? "short";
	const hairy = cut !== "bald" && look.hair !== look.skin;
	// The back of his head, sized to the face that turns into it: his skull,
	// his hair over it down to the nape of his neck, his ears. `side` (0 to
	// 1) is how side on he is: from behind, the hairline runs straight across
	// and both ears show; side on, it rises toward his ear - the one on his
	// face, just in front - so the hair is a cap on his skull, not a curtain
	// hanging down behind his face.
	const back = (dx = 0, side = 0) => {
		const x = c.x + dx;
		const near = nearHead(x, c.y, r);
		const skull = new Path2D();
		// Side on, the back of his skull rounds off above the nape and into
		// his neck, rather than bulging down behind his jaw.
		const top = c.y - r * (0.08 + 0.14 * side);
		const tall = r * (1.1 - 0.14 * side);
		skull.ellipse(x, top, r * 0.95, tall, 0, 0, Math.PI * 2);
		const ears: { outer: Path2D; inner: Path2D }[] = [];
		if (side < 0.5 && cut !== "big" && cut !== "long") {
			for (const s of [-1, 1]) {
				const ex = x + s * r * 0.93;
				const outer = new Path2D();
				outer.ellipse(
					ex,
					c.y + r * 0.04,
					r * 0.16,
					r * 0.27,
					0,
					0,
					Math.PI * 2,
				);
				const inner = new Path2D();
				inner.ellipse(
					ex + s * r * 0.03,
					c.y + r * 0.04,
					r * 0.08,
					r * 0.17,
					0,
					0,
					Math.PI * 2,
				);
				ears.push({ outer, inner });
			}
		}
		// Where his hair ends. From behind it comes down to the nape; side on
		// - today's cut, short or faded at the sides and back - it stops above
		// his ear, skin below it, so it reads as a man's haircut and not hair
		// down to his jaw. (Long, it hangs past his neck either way.)
		const nape =
			c.y +
			r *
				(cut === "long"
					? 1.15
					: (cut === "big" ? 0.66 : 0.72) -
						side * (cut === "big" ? 0.52 : 0.78));
		const over = c.y - r * (cut === "long" ? 0.2 : 0.3);
		const xBack = x - turn * r * 0.95;
		const xEar = x + turn * r * 0.6;
		const hairline = (px: number) => {
			const u = Math.min(1, Math.max(0, (px - xBack) / (xEar - xBack)));
			// (Seen from behind, it dips a little in the middle of his neck.)
			const w = Math.max(0, 1 - ((px - x) / (r * 0.95)) ** 2);
			return (
				nape +
				(over - nape) * side * u * u * (3 - 2 * u) +
				r * 0.07 * (1 - side) * w
			);
		};
		const cap = new Path2D();
		const x0 = x - r * 1.5;
		const x1 = x + r * 1.5;
		cap.moveTo(x0, c.y - r * 2.5);
		for (let k = 0; k <= 24; k++) {
			const px = x0 + ((x1 - x0) * k) / 24;
			cap.lineTo(px, hairline(px));
		}
		cap.lineTo(x1, c.y - r * 2.5);
		cap.closePath();
		// Cropped close it hugs his skull; with some to it, it stands off it.
		const style = look.style;
		const hair = new Path2D();
		if (cut !== "long" && style) {
			hair.addPath(
				hairOutline(
					x,
					top - r * 0.02,
					r * 0.95,
					tall,
					style,
					turn * side,
					side,
					cut === "big",
				),
			);
		} else if (cut === "big") {
			hair.ellipse(
				x - turn * r * 0.1 * side,
				c.y - r * 0.24,
				r * 1.12,
				r * 1.14,
				0,
				0,
				Math.PI * 2,
			);
		} else if (cut === "long") {
			hair.ellipse(x, c.y + r * 0.1, r * 1.0, r * 1.32, 0, 0, Math.PI * 2);
		} else {
			hair.ellipse(
				x,
				top - r * 0.02,
				r * 0.99,
				tall + r * 0.03,
				0,
				0,
				Math.PI * 2,
			);
		}
		ctx.fillStyle = look.skin;
		ctx.fill(skull);
		for (const e of ears) {
			ctx.fillStyle = look.skin;
			ctx.fill(e.outer);
			ctx.fillStyle = shade(look.skin, -0.18);
			ctx.fill(e.inner);
		}
		if (hairy) {
			const w = r * (0.18 + side * 1.2);
			fillHair(
				ctx,
				near,
				hair,
				cap,
				look,
				style,
				c.y - r * 0.3,
				nape,
				{ x, y: top - tall * 0.62, rx: r * 0.86, ry: tall * 0.62 },
				{ x0: x - w, x1: x + w },
			);
			hairExtras(
				ctx,
				near,
				hair,
				cap,
				look,
				style,
				r,
				(p) => {
					// Down the back of his head to the nape of his neck.
					for (const k of [-0.55, -0.18, 0.18, 0.55]) {
						p.moveTo(x + k * r * 0.9, top - tall);
						p.quadraticCurveTo(x + k * r * 1.15, c.y, x + k * r * 0.5, nape);
					}
				},
				{ x, y: top - tall * (1 + (style?.height ?? 0)) },
			);
		}
		// Round, not flat: the light from above on the crown of his head,
		// falling off down the back of it and round its sides - and the
		// hair's edge a shade over the skin of his neck below it.
		const solid = new Path2D();
		solid.addPath(skull);
		if (hairy) {
			solid.addPath(hair);
		}
		cutTo(ctx, [solid], near, (g) => {
			const lit = g.createRadialGradient(
				x - r * 0.25,
				top - tall * 0.55,
				r * 0.08,
				x,
				top - tall * 0.1,
				r * 1.25,
			);
			// (Bald, nothing over it to break it up: shaded deeper round
			// its sides and down to the nape - a pale skull under the lights
			// otherwise reads as a blank egg, not the back of a head.)
			const bald = !hairy;
			// (Hair hardly shines: a lamp's spot on it is a bowling ball's.)
			lit.addColorStop(
				0,
				bald ? "rgba(255, 255, 255, 0.2)" : "rgba(255, 255, 255, 0.07)",
			);
			lit.addColorStop(bald ? 0.45 : 0.7, "rgba(255, 255, 255, 0)");
			lit.addColorStop(
				bald ? 0.7 : 0.8,
				bald ? "rgba(0, 0, 0, 0.16)" : "rgba(0, 0, 0, 0.1)",
			);
			lit.addColorStop(1, bald ? "rgba(0, 0, 0, 0.42)" : "rgba(0, 0, 0, 0.3)");
			g.fillStyle = lit;
			g.fillRect(x - r * 1.6, top - tall * 1.8, r * 3.2, tall * 3.2);
			if (bald) {
				// The folds of his neck under it.
				const fold = g.createLinearGradient(
					0,
					c.y + r * 0.45,
					0,
					c.y + r * 1.05,
				);
				fold.addColorStop(0, "rgba(0, 0, 0, 0)");
				fold.addColorStop(1, "rgba(0, 0, 0, 0.26)");
				g.fillStyle = fold;
				g.fillRect(x - r * 1.2, c.y + r * 0.45, r * 2.4, r * 0.6);
			}
			if (hairy && cut !== "long") {
				const under = g.createLinearGradient(0, nape, 0, nape + r * 0.16);
				under.addColorStop(0, "rgba(0, 0, 0, 0.22)");
				under.addColorStop(1, "rgba(0, 0, 0, 0)");
				g.fillStyle = under;
				g.fillRect(x - r * 1.2, nape, r * 2.4, r * 0.16);
			}
		});
		const band = look.profile?.band;
		if (band) {
			// His headband, round the back of his head as high as it sits at
			// the side - dipping a little in the middle, seen from above.
			const lift = band.high ? -0.32 : 0;
			const y0 = c.y + r * (BAND_BACK + 0.04 + lift);
			const y1 = y0 + r * BAND_WIDE;
			const sag = r * 0.12;
			const strip = new Path2D();
			strip.moveTo(x - r * 1.3, y0);
			strip.quadraticCurveTo(x, y0 + sag, x + r * 1.3, y0);
			strip.lineTo(x + r * 1.3, y1);
			strip.quadraticCurveTo(x, y1 + sag, x - r * 1.3, y1);
			strip.closePath();
			const head = new Path2D();
			head.addPath(skull);
			if (hairy) {
				head.addPath(hair);
			}
			const mid = (y0 + y1) / 2;
			cutTo(ctx, [head], near, (g) => {
				g.fillStyle = band.color;
				g.fill(strip);
				g.strokeStyle = band.stripe;
				g.lineWidth = r * 0.05;
				g.beginPath();
				g.moveTo(x - r * 1.3, mid);
				g.quadraticCurveTo(x, mid + sag, x + r * 1.3, mid);
				g.stroke();
			});
		}
		if (look.cap) {
			capBack(ctx, x, c.y, r, look.cap, side, turn);
		}
	};
	// Facing away: the back of his head. Side on: his head in profile - not
	// his face turned to the camera over the back of his skull - and, as he
	// comes round to the camera, his face in place of it.
	if (front < PROFILE_FROM) {
		back();
		return;
	}
	if (front < FACE_FROM) {
		profileHead(ctx, c, r, turn as 1 | -1, look, yell, whistle);
		if (look.cap) {
			capSide(ctx, c, r, turn as 1 | -1, look.cap);
		}
	}
	const vis = sprite && front >= FACE_FROM ? 1 : 0;
	if (!sprite || vis <= 0) {
		if (!sprite && front >= FACE_FROM) {
			back();
		}
		return;
	}
	// Round to the camera: his face, cheated toward it the way a cartoon's
	// is - shifted a little the way he looks. (Only his face: no skull or
	// hair of the back of his head drawn round it on the far side, and the
	// face not squeezed narrow - a face slid over a skull reads as the two
	// of them blended into one, his profile smeared, on the move.)
	const squash = 0.82 + 0.18 * Math.max(0, front);
	const shift = turn * (1 - Math.max(0, front)) * r * 0.14;
	const scale = (r * 2.45) / sprite.h;
	// Bowed, the crown of his head toward the camera - his hair over the
	// top of it - and his face tipped down under it, foreshortened; tipped
	// back, his face up under his hair, his jaw.
	// (A little way down, his face as it is: only bowed right down does the
	// crown of his head show over it.)
	// (In his cap, the cap on his face is all there is over it: not the back
	// of another one.)
	const down = Math.max(0, (bow - BOW_FROM) / (1 - BOW_FROM));
	const up = Math.max(0, -bow);
	if (down > 0.05 && !look.cap) {
		back();
	}
	const tall = 1 - BOW_SQUASH * down - TIP_SQUASH * up;
	const drop = BOW_DROP * down * (look.cap ? 0.5 : 1);
	ctx.save();
	ctx.globalAlpha *= vis;
	ctx.translate(c.x + shift, c.y + r * (drop - TIP_LIFT * up));
	ctx.scale(scale * squash, scale * tall);
	ctx.drawImage(sprite.img, -sprite.cx, -sprite.cy);
	if (whistle) {
		// His whistle in his mouth, over the one he has (where faces.js puts
		// it).
		const h = sprite.h;
		ctx.fillStyle = INK;
		ctx.beginPath();
		ctx.ellipse(0, 0.355 * h, h * 0.045, h * 0.03, 0, 0, Math.PI * 2);
		ctx.fill();
	} else if (grin > 0.05 && grin >= yell) {
		// Grinning: a wide smile over the one he has - its corners turned up,
		// his top teeth filling most of it.
		const h = sprite.h;
		const y = 0.34 * h;
		const half = h * (0.075 + 0.03 * grin);
		const deep = h * (0.024 + 0.03 * grin);
		const lift = deep * 0.55;
		const mouth = new Path2D();
		mouth.moveTo(-half, y - lift);
		mouth.quadraticCurveTo(0, y + deep * 0.25, half, y - lift);
		mouth.quadraticCurveTo(half * 0.8, y + deep * 1.15, 0, y + deep * 1.15);
		mouth.quadraticCurveTo(-half * 0.8, y + deep * 1.15, -half, y - lift);
		mouth.closePath();
		ctx.fillStyle = "#3a1416";
		ctx.strokeStyle = INK;
		ctx.lineWidth = Math.max(1, h * 0.01);
		ctx.fill(mouth);
		const teeth = new Path2D();
		teeth.moveTo(-half, y - lift - deep);
		teeth.lineTo(half, y - lift - deep);
		teeth.lineTo(half, y - lift * 0.15);
		teeth.quadraticCurveTo(0, y + deep * 0.95, -half, y - lift * 0.15);
		teeth.closePath();
		cutTo(ctx, [mouth], { x: 0, y, reach: half + 2 * deep }, (g) => {
			g.fillStyle = "#f4efe6";
			g.fill(teeth);
		});
		ctx.stroke(mouth);
	} else if (yell > 0.05) {
		// Yelling: his mouth open over the one he has - where faces.js puts
		// it, a third of the way down from the middle of his face - his top
		// teeth showing, his jaw down a touch with it.
		const h = sprite.h;
		const y = (0.35 + 0.02 * yell) * h;
		const ry = (0.014 + 0.05 * yell) * h;
		ctx.fillStyle = "#3a1416";
		ctx.strokeStyle = INK;
		ctx.lineWidth = Math.max(1, h * 0.012);
		ctx.beginPath();
		ctx.ellipse(0, y, h * 0.075, ry, 0, 0, Math.PI * 2);
		ctx.fill();
		ctx.stroke();
		if (yell > 0.3) {
			ctx.fillStyle = "#f4efe6";
			ctx.beginPath();
			ctx.ellipse(0, y - ry * 0.55, h * 0.06, ry * 0.32, 0, 0, Math.PI * 2);
			ctx.fill();
		}
	}
	ctx.restore();
};

const luminance = (c: string): number => {
	const [r, g, b] = parse(c);
	return (0.2126 * r + 0.7152 * g + 0.0722 * b) / 255;
};

const contrast = (a: string, b: string) =>
	Math.abs(luminance(a) - luminance(b));

// A team's two uniforms: at home, white with its main color on it; on the
// road, its main color (or its darkest, if the main one is light) with white
// on it.
export type Edition = "home" | "road";

const WHITE = "#f4f1ea";
const INK_DARK = "#1b1b20";

const uniform = (colors: [string, string, string], edition: Edition): Kit => {
	const darkest = [...colors].sort((x, y) => luminance(x) - luminance(y))[0]!;
	const main = luminance(colors[0]) < 0.6 ? colors[0] : darkest;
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
	if (luminance(base) >= 0.6 !== (edition === "home")) {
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
	const lum = luminance(kit.jersey);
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
