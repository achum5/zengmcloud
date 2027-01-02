import { SCREEN_GLSL } from "./screenLight.ts";
import {
	HOUSE_GLSL,
	houseShellGlsl,
	houseTold,
	LEAST_GLSL,
	leastSeen,
} from "./standsLight.ts";
import { TONE_N, toneTexture } from "./toneTable.ts";
import {
	cardCanvas,
	type Fetched,
	fetchSource,
	gl2Of,
	type PicCanvas,
	type PicPen,
	type PicSource,
	sourceSize,
} from "./canvases.ts";
import type { Camera } from "./camera.ts";
import {
	buildingColors,
	type Bowl,
	BOWL_MATERIALS,
	type BowlAnchors,
	type BowlMaterial,
	bowlMatrix,
	LIGHT_URL,
	ceilingOver,
	overCeiling,
	roofOver,
} from "./bowlData.ts";
import { boxInSight } from "./bowlChunks.ts";
import { onTheCard, toHand } from "./forCard.ts";
import {
	mixOf,
	seatDrawn,
	seatParts,
	seatsAlong,
	type SeatParts,
	type SeatRun,
} from "./bowlSeats.ts";
import { CROWD_BLOCKS, CROWD_LAG_N, FAN_PACE } from "./crowdLag.ts";
import { FAN_MODELS, FAN_PARTS, FAN_SHEET } from "./bowlFanModels.ts";
import { FAN_EDGES, FAN_SHEET_SMALL } from "./bowlFanSmall.ts";
import { detailNow } from "./detail.ts";
import {
	type CardPic,
	fetchedAgain,
	pictureMostTop,
	sendPicture,
} from "./gpu/cardSize.ts";
import {
	FAN_CELL,
	FAN_PALETTE_W,
	FAN_POSES,
	type FanPool,
	type SeatedCrowd,
	shareAt,
	takenAt,
} from "./bowlFans.ts";
import { FAN_SOFT, paintedFansForced } from "./fanPictures.ts";
import { benchStep } from "./gpu/bench.ts";
import {
	compile,
	compileSoon,
	css,
	DrawnFrom,
	type Prog,
	type ProgSoon,
} from "./gpu/gl.ts";
import { ManyDraws } from "./gpu/manyDraws.ts";
import { COURT_W } from "./geometry.ts";
import {
	ROW_LIGHT_GLSL,
	type RowsLight,
	rowDim,
	rowsLight,
} from "./nearRows.ts";
import { BANNER_GUTTER, BANNER_SWATCH, type BannerSheet } from "./arena.ts";
import {
	type BannerModel,
	type BannerRun,
	type Banners,
	bannersModel,
	CLOTH_STRIDE,
	HARD_STRIDE,
	hangBanners,
} from "./bannerData.ts";
import { glForced } from "./cardAsked.ts";
import {
	ByMaker,
	doneWith,
	type OnCard,
	PerGame,
	putOn,
	turnOn,
} from "./gpu/turns.ts";
import {
	canPaintAgain,
	drawableNow,
	KEEP_MS,
	onCard,
	sentToCard,
	unusedFor,
} from "./letGo.ts";

// THE BOWL ON THE GRAPHICS CARD (see bowlData.ts): drawn each frame into a
// picture of its own the size of the game's, and that laid down first, under
// everything the page draws - the floor, the court, the people on it.
//
// - Its shell: each point's own color for what it is made of, times the
//   light baked into it in Blender - or, for what gives off light (the suite
//   lights, the tunnels' ends, the step lights), that light. The LED wall
//   and the ribbon boards show the game's own pictures of them.
// - Its seats, each in the light baked at it, and a fan in each that is
//   taken (see bowlFans.ts): a picture of him stood up in it, turned to the
//   camera - sat, up, waving or clapping as the crowd is. Each a real 3D
//   person rendered in Blender (bowlFanModels.ts), in his own colors - or,
//   till those pictures are in, painted.
// - The glass of the suites and the rails last, seen through.
// - Every color as Blender's camera makes it (AgX, its contrast - see
//   bowl.py export_tone): a table of them, looked up.
//
// Where there is no WebGL2, or it is lost, or the table isn't in yet: not
// drawn (false) - and the page draws today's stands instead (see scene.ts).

// The colors of what it is made of (as bowl.py's MATS: sRGB), and what
// gives off light (its light, linear).
const ALBEDO: Partial<Record<BowlMaterial, string>> = {
	concrete: "#3a3b40",
	tread: "#2b2c31",
	riser: "#1c1d21",
	black: "#0d0e11",
	fascia: "#15161a",
	seat: "#24262c",
	suiteWall: "#b89a74",
	suiteFloor: "#6a5847",
	suiteCeil: "#d8d0c4",
	mullion: "#1a1b1f",
	floor: "#241e18",
	apron: "#1d2a44",
	tunnelWall: "#24221f",
	roof: "#141519",
	steel: "#3e4148",
	banner0: "#1f2a44",
	banner1: "#1aa39a",
	tunnelFloor: "#3a3b40",
	suiteAccent: "#7a2b25",
	counter: "#3b2a20",
	counterTop: "#cfc8bb",
	ceiling: "#4b4e54",
	// (A real building's own - see arenas.py: TD Garden's.)
	boxFront: "#8a4a34",
	column: "#7d776c",
	green: "#1f4a2e",
	pilaster: "#b08a5c",
	slats: "#b9a27a",
	tanEdge: "#cdb98f",
	leather: "#6e3b22",
	brick: "#56524c",
	panel: "#d8d5cf",
	// (The home school's color in its building - see BowlLook.trimColor.)
	trim: "#b0101e",
	alum: "#a9adb2",
	// (Mackey's: the floor round the court; its steps light concrete.)
	slab: "#6e6d69",
	treadL: "#8e8b85",
	riserL: "#77746e",
	concreteL: "#85827c",
	wood: "#9a6a3a",
	woodDark: "#4a3424",
	woodLight: "#c1915a",
	plaster: "#a8946f",
	cream: "#c4ab82",
	gold: "#c08a1c",
};
const TRIM = BOWL_MATERIALS.indexOf("trim");
const EMIT: Partial<Record<BowlMaterial, [number, number, number, number]>> = {
	suiteLight: [1, 0.72, 0.45, 9],
	stepLight: [1, 0.78, 0.5, 0.45],
	tunnelLight: [1, 0.8, 0.6, 0.6],
	concourse: [1, 0.8, 0.58, 0.06],
	fixture: [1, 0.97, 0.92, 60],
	portal: [1, 0.82, 0.62, 0.8],
	tv: [0.35, 0.45, 0.6, 0.45],
	exitSign: [1, 0.05, 0.03, 2.2],
	glowWarm: [1, 0.24, 0.04, 1.6],
	glowCool: [0.06, 0.2, 1, 1.6],
	glowGold: [1, 0.4, 0.04, 0.6],
	louvre: [0.013, 0.065, 0.5, 0.5],
	glowWhite: [0.84, 0.92, 1, 1.1],
};
// The glass: mostly see-through, a little of the room's light on it.
const GLASS: Partial<Record<BowlMaterial, number>> = { glass: 0.12, rail: 0.2 };
const GLASS_COLOR = [0.6, 0.7, 0.75];
const EXPOSURE = 2 ** -0.3;
// The table of colors: 33 a side, each color in stops from 2^LO to 2^HI.
const TONE_LO = -12.47393;
const TONE_HI = 4.026069;
// The lightmap's texels to a pixel past which its light gives way to the
// corners' (all of it by twice as many).
const LM_FADE = 1.5;
// The fans: a little less light on them than the probe at their seat
// takes (their clothes are no lighter than the shell's concrete).
const FAN_LIGHT = 1.5;
// (The people rendered in Blender: their light as it is on them there, its
// brightest 1 - see fansPeople.py.)
const FAN3D_LIGHT = 1.8;
// (The seats' light, of that baked at each: an empty one in a crowd shows -
// its back catches the floor's light, as the people in the next do.)
const SEAT_LIGHT = 9;
// (And so much of their color: a camera set for the floor sees the rows up in
// the dim as grey more than as the team's.)
const SEAT_COLOR = 0.5;
// (A dark seat shows by that shine far more than by its color. A light one,
// gold or yellow, shows by its color, and shines no more for it: with a dark
// one's share of the light it would come out white. From how light a color
// is to where it is all its own, its share of the light then, and of its
// color.)
const LIGHT_SEAT = { from: 0.27, to: 0.4, light: 0.25, color: 0.95 };
// (Their clothes as a camera set for the floor sees them, up in the dimmer
// light over the stands: so much of their color - as they are put together,
// once a game.)
const FAN3D_COLOR = 0.8;
// THE CROWD'S PICTURES (see bowlFanModels.ts): as they are, or a phone's copy
// of them - as big as a phone ever has a fan, a third of the pixels to fetch,
// make ready and hold while its crowd is put together (see bowlFanSmall.ts).
// A clip's, too, on every device: up as soon as can be, gone in seconds.
export type FanSheet = typeof FAN_SHEET | typeof FAN_SHEET_SMALL;
const SHEET_FILES = new Map<FanSheet, string>([
	[FAN_SHEET, "fans"],
	[FAN_SHEET_SMALL, "fans-small"],
]);
const sheetWanted = (): FanSheet =>
	detailNow().lean || pictureMostTop() < BAKE_W ? FAN_SHEET_SMALL : FAN_SHEET;
// Each fan put together in every way he is, once a game (see bakedOf): a
// block for each - FAN_POSES, then sat (and clapping) as he is seen from
// half way round to his side and off it, his legs out in front of him - his
// cell in each as big as the biggest of his pictures in it (with his towel,
// his phone), px for px as it is there; the light in it over this.
type FanCell = (typeof FAN_SHEET.cells)[number]["cell"];
const BAKE_WAYS: {
	cell: FanCell;
	towel?: FanCell;
	phone?: FanCell;
	back?: true;
}[] = [
	{ cell: "sat", phone: "satPhone" },
	{ cell: "up", towel: "upTowel" },
	{ cell: "wave", towel: "waveTowel" },
	{ cell: "clap" },
	{ cell: "still" },
	{ cell: "sat45", phone: "satPhone45" },
	{ cell: "sat90", phone: "satPhone90" },
	{ cell: "clap45" },
	{ cell: "sat", back: true },
	{ cell: "up", back: true },
	{ cell: "still", back: true },
];
const SAT_45 = 5;
const SAT_90 = 6;
const CLAP_45 = 7;
// (And from behind - sat, up, stood still - the front of him with hair for a
// face: put together only for whoever is sat up there with them, see
// cameraView.ts seatStand.)
const BACK = 8;
const ALL_ROUND = BAKE_WAYS.filter((w) => !w.back).length;
const HEAD_BACK = { wide: 0.46, sat: 1.95, up: 3.3 } as const;
// (Turned so far from the camera - radians - he is seen from there.)
const TURN_45 = 0.42;
const TURN_90 = 1.13;
const TURN_BACK = 2.1;
const BAKE_W = 2048;
// (Left clear between them - and that much of it made smaller, for those far
// off: a phone's own small pictures of them hardly ever are, so few px are
// enough.)
const BAKE_GAP = 4;
const BAKE_GAP_SMALL = 2;
const BAKE_LEVELS_SMALL = 3;
const BAKE_RANGE = 2;
// (As wide as leaves the least of it empty at the ends of its rows, up to
// BAKE_W: that, and the gaps, 7.2 MB of a phone's card and now 5.3 -
// 2026-12-23.)
export const bakeLayout = (
	n: number,
	sheet: FanSheet = FAN_SHEET,
	back = false,
) => {
	const small = sheet === FAN_SHEET_SMALL;
	const gap = small ? BAKE_GAP_SMALL : BAKE_GAP;
	const from = back ? BAKE_WAYS : BAKE_WAYS.slice(0, ALL_ROUND);
	const ways = from.map((way) => {
		const names = [way.cell, way.towel, way.phone];
		const cells = sheet.cells.filter((c) => names.includes(c.cell));
		const bw = Math.max(...cells.map((c) => c.wPx));
		const bh = Math.max(...cells.map((c) => c.hPx));
		return { bw, bh, cells };
	});
	const at = (w: number) => {
		let y = 0;
		const blocks = ways.map((way) => {
			const cols = Math.floor((w + gap) / (way.bw + gap));
			const block = { x: 0, y, cols, ...way };
			y += Math.ceil(n / cols) * (way.bh + gap);
			return block;
		});
		return { w, h: y, blocks };
	};
	let best = at(BAKE_W);
	for (let w = BAKE_W / 4; w < BAKE_W; w += 4) {
		const one = at(w);
		if (one.h <= BAKE_W && one.w * one.h < best.w * best.h) {
			best = one;
		}
	}
	const levels = small
		? BAKE_LEVELS_SMALL
		: Math.floor(Math.log2(Math.max(best.w, best.h))) + 1;
	return { ...best, gap, levels };
};
// The banners in the rafters (see bannerData.ts): this much light on
// them, most from in front and under them (the floor's, the catwalk's) -
// the cloth's shade from its own folds as Blender baked it; the pole and
// cables never thinner on the picture than this (px).
const BANNER_LIGHT = 0.5;
const BANNER_FROM = [0, 0.86, -0.51] as const;
const ROD_MIN_PX = 0.9;
// The pipe they hang from, so far under the roof (the top of it - as
// bowl.py's BATTEN_Z and its radius).
export const BATTEN_DROP = 15.6;

// In a low bowl such as college2 the permanent poles can sit above
// the standard batten. Keep the suspension above every pole in the draw.
export const bannerCableTop = (roof: number, highestPole: number) =>
	highestPole >= roof - BATTEN_DROP ? roof : roof - BATTEN_DROP;
// (So many of each way one hangs, at most.)
const HUNG_MOST = 64;

export const linear = (color: string): [number, number, number] => {
	const [r, g, b] = css(color);
	return [r, g, b].map((v) =>
		v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4,
	) as [number, number, number];
};

// A seat's color as it is drawn: the grey the dim makes of it, or its own
// where it is a light one.
export const seatSeen = (color: string): [number, number, number] => {
	const c = linear(color);
	const grey = c[0] * 0.2126 + c[1] * 0.7152 + c[2] * 0.0722;
	const { from, to, light, color: own } = LIGHT_SEAT;
	const k = Math.min(1, Math.max(0, (grey - from) / (to - from)));
	const t = k * k * (3 - 2 * k);
	const share = SEAT_COLOR + (own - SEAT_COLOR) * t;
	return c.map((v) => (grey + (v - grey) * share) * (1 + (light - 1) * t)) as [
		number,
		number,
		number,
	];
};

const M = BOWL_MATERIALS.length;
const WALL = BOWL_MATERIALS.indexOf("wall");
const RIBBON = BOWL_MATERIALS.indexOf("ribbon");
// How much of the ribbon its picture is (see arena.ts RIBBON), over and over
// round the building.
const RIBBON_PIC_FT = 174;

// THE AIR IN IT: between the camera and the far stands, the floor's light on
// what hangs in the air - so black a hundred feet off is never black, and
// each row further back is a little paler and bluer than the one in front
// of it (how far off a crowd is, is mostly told by that). As a corner is
// drawn, not a pixel. The color it comes to in the end, given off; how far
// off (feet) most of the way to it.
const AIR = [0.0145, 0.017, 0.0215];
const AIR_FT = 170;
const AIR_AT = `
out vec3 vAir;
void airTo(float ft) {
	vAir = vec3(${AIR.join(", ")}) * (1.0 - exp(-max(ft, 0.0) * ${(1 / AIR_FT).toFixed(6)}));
}`;

const TONE = `
uniform highp sampler3D uTone;
vec3 tone(vec3 c) {
	vec3 t = clamp((log2(max(c * ${EXPOSURE.toFixed(6)}, vec3(1e-9))) - (${TONE_LO.toFixed(5)})) / ${(TONE_HI - TONE_LO).toFixed(5)}, 0.0, 1.0);
	return texture(uTone, t * ${((TONE_N - 1) / TONE_N).toFixed(6)} + ${(0.5 / TONE_N).toFixed(6)}).rgb;
}`;

const SHELL_VERT = `#version 300 es
in vec3 aPos;
in vec2 aUv;
in vec4 aLM;
in vec2 aLmUv;
uniform mat4 uM;
uniform float uUnit;
uniform float uRound;
out vec3 vRoof;
out vec2 vUv;
out vec3 vLight;
out vec3 vLm;
flat out int vMat;
${AIR_AT}
${ROW_LIGHT_GLSL}
${houseShellGlsl(BOWL_MATERIALS)}
void main() {
	vec3 p = aPos * uUnit;
	vRoof = p - vec3(47.0, 25.0, 0.0);
	gl_Position = uM * vec4(p, 1.0);
	airTo(gl_Position.w);
	vUv = aUv;
	vLight = aLM.rgb * aLM.rgb;
	vMat = int(aLM.a * 255.0 + 0.5);
	// (On none of the lightmap: 65535. And how light all of it is there: see
	// standsLight.ts, nearRows.ts rowsLight.)
	vLm = vec3(aLmUv.x > 0.99999 ? vec2(-1.0) : aLmUv, houseOn(p.z, vMat) * rowLight(p));
	// (The ribbon's picture over and over, by the feet round it.)
	if (vMat == ${RIBBON}) {
		vUv.x *= uRound;
	}
}`;
const SHELL_FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
in vec3 vLight;
in vec3 vLm;
flat in int vMat;
uniform vec3 uAlbedo[${M}];
uniform vec3 uEmit[${M}];
uniform float uGlass[${M}];
uniform sampler2D uWall;
uniform sampler2D uRibbon;
uniform sampler2D uLight;
uniform float uLmOn;
uniform bool uGardenRed;
in vec3 vRoof;
uniform int uClear;
in vec3 vAir;
out vec4 o;
${TONE}
${SCREEN_GLSL}
${LEAST_GLSL}
void main() {
	vec3 c;
	float a = 1.0;
	// The light: the lightmap's where it has this point, sharper than the
	// corners' - and theirs again as its texels get smaller than the
	// picture's pixels (the corners' are its mean, without its flicker).
	vec3 lit = vLight;
	vec2 lm = max(vLm.xy, vec2(0.0));
	vec2 big = fwidth(lm) * vec2(textureSize(uLight, 0));
	vec3 t = texture(uLight, lm).rgb;
	if (uLmOn > 0.5 && vLm.x >= 0.0) {
		float far = clamp(max(big.x, big.y) * ${(1 / LM_FADE).toFixed(4)} - 1.0, 0.0, 1.0);
		lit = mix(t * t, vLight, far);
	}
	lit = seenLight(lit * vLm.z, 1.0 / gl_FragCoord.w);
	if (vMat == ${WALL} || vMat == ${RIBBON}) {
		// (The boards: their own light - see screenLight.ts.)
		c = vMat == ${WALL} ? texture(uWall, vUv).rgb : texture(uRibbon, vUv).rgb;
		o = vec4(screenLit(c + vAir), 1.0);
		return;
	}
	c = uAlbedo[vMat] * lit + uEmit[vMat];
	// FAN in arenas.py. The red wash starts at the middle battens.
	float roofPixel = max(length(dFdx(vRoof.xy)), length(dFdy(vRoof.xy)));
	if (uGardenRed && vMat == ${BOWL_MATERIALS.indexOf("woodLight")} && vRoof.z > 70.0) {
		float radius = length(vRoof.xy);
		float panel = fract(atan(vRoof.y, vRoof.x) * (48.0 / 6.2831853));
		// Five white points per bay along the outer joint. Filter in feet
		// using the continuous position, avoiding seams at panel edges.
		float width = 0.12 + roofPixel * roofPixel;
		vec2 lamp = vec2(radius - 105.0, (fract(5.0 * panel) - 0.5) * 2.75);
		float light = exp(-dot(lamp, lamp) / width) / width;
		vec2 d = vec2((radius - 80.0) / 5.0, (panel - 0.5) * 4.0);
		c *= vec3(0.42, 0.36, 0.42);
		c += vec3(0.9, 0.96, 1.0) * light;
		c += vec3(0.42, 0.006, 0.012) * exp(-dot(d, d));
	}
	if (uClear == 1) {
		// (Glass: a little light on it, and what is behind through it.)
		a = uGlass[vMat];
		c = ${`vec3(${GLASS_COLOR.join(", ")})`} * vLight * vLm.z * a;
		o = vec4(tone(c), a);
		return;
	}
	o = vec4(tone(c + vAir), 1.0);
}`;

// A seat: its back and its pan, in feet along the row, out from its back
// toward the floor, and up - turned the way it faces. Of what kind (its
// deck's byte, see bowl.py KINDS): 3 a seat of the building's second color
// (Chaifetz's black ones at center court), 4 a bench's length of plank (no
// back, wide enough to meet the next one's), 6 one of its third (the gold
// among Miami's red ones), 7 and 8 its fourth and fifth (New Orleans's pale
// ones among its blue), 9 a plank as 4's in the seats' own color (Allen
// Fieldhouse's, blue over red), 10 none at all, a place to stand (5 too: its
// plank is in the shell).
const SEAT_VERT = `#version 300 es
in vec3 aLocal;
in float aShade;
in vec4 aSeat;
in vec4 aSeatL;
uniform mat4 uM;
uniform float uUnit;
uniform vec3 uSeat;
uniform vec3 uSeatDark;
uniform vec3 uSeatThird;
uniform vec3 uSeatUpper;
uniform vec3 uSeatFourth;
uniform vec3 uSeatFifth;
uniform vec3 uBench;
uniform vec4 uShell;
out vec3 vLight;
out vec3 vColor;
${AIR_AT}
${ROW_LIGHT_GLSL}
${HOUSE_GLSL}
void main() {
	float an = aSeat.w / 32767.0 * 3.14159265;
	vec2 f = vec2(cos(an), sin(an));
	vec2 r = vec2(-f.y, f.x);
	int kind = int(aSeatL.a * 255.0 + 0.5);
	vec3 l = aLocal;
	if (kind == 4 || kind == 9) {
		l.x *= 1.19;
		l.z = min(l.z, 0.04);
	}
	vec3 p = aSeat.xyz * uUnit + vec3(r * l.x + f * l.y, l.z);
	// (5: a place on a bleacher's bench, built with it - no chair.)
	gl_Position = kind == 5 || kind == 10 ? vec4(2.0, 2.0, 2.0, 1.0) : uM * vec4(p, 1.0);
	airTo(gl_Position.w);
	vLight = seenLight(aSeatL.rgb * aSeatL.rgb * houseAt(aSeat.z * uUnit), gl_Position.w) * aShade * ${SEAT_LIGHT.toFixed(2)} * rowLight(p);
	vColor = kind == 4 ? uBench : kind == 3 ? uSeatDark : kind == 6 ? uSeatThird : kind == 7 ? uSeatFourth : kind == 8 ? uSeatFifth : kind == 2 ? uSeatUpper : uSeat;
	// (Its shell its own color, where it has one: all of the seat but the
	// front of its back - the first of its faces, four corners each, in
	// bowl.py's seat_faces.)
	if (uShell.a > 0.5 && (kind < 3 || kind > 6 && kind < 9) && gl_VertexID > 3) {
		vColor = uShell.rgb;
	}
}`;
const SEAT_FRAG = `#version 300 es
precision highp float;
in vec3 vLight;
in vec3 vColor;
in vec3 vAir;
out vec4 o;
${TONE}
void main() {
	o = vec4(tone(vColor * vLight + vAir), 1.0);
}`;

// EACH FAN HIS OWN PERSON (see scene.ts crowdLagAt): from his seat, how
// quick he is off the mark (which of the looks back at his crowd he goes
// by), his own pace waving and clapping and where in it he starts, whether
// he jumps with the roar, which way round he is drawn. Then the way he is:
// sat (0), up arms high (1), arms out waving (2), hands together (3), up and
// still (4) - and how far off his feet.
const FAN_WAVE_S = FAN_PACE.wave;
const FAN_DISTRACT_S = FAN_PACE.distract;
const FAN_NOW_AND_THEN_S = FAN_PACE.nowAndThen;
const FAN_CLAP_HZ = FAN_PACE.clapHz;
const FAN_JUMP_FT = FAN_PACE.jump;
// (How far along his seat, feet; how far over he leans, a foot up; how much
// bigger or smaller than the next man.)
const FAN_SITS = { along: 0.22, lean: 0.09, size: 0.06 } as const;
// (How far out in front of him his knees are, feet: that near he counts, or
// the pan he sits on, out past his flat picture, cuts him in two at the lap -
// short of the seat backs of the row in front.)
const FAN_KNEES = 1.2;
// (And out to his side, from there: past the side of his seat.)
const FAN_ELBOW = 0.9;
const FAN_POSE = `
uniform vec4 uStand[${CROWD_BLOCKS * CROWD_LAG_N}];
uniform float uNow;
uint seatHash(uint h) {
	h ^= h >> 16;
	h *= 0x7feb352du;
	h ^= h >> 15;
	h *= 0x846ca68bu;
	h ^= h >> 16;
	return h;
}
float byteOf(uint h, int k) {
	return float((h >> (8 * k)) & 255u) / 255.0;
}
// (sits: how he sits in it, of his own - along it, leant to a side, how
// big he is: each -1 to 1.)
int fanPose(vec4 seat, vec4 fan, out float mirror, out float lift, out vec3 sits) {
	uvec3 u = uvec3(ivec3(seat.xyz) + 32768);
	uint h = seatHash(u.x ^ seatHash(u.y ^ seatHash(u.z)));
	uint h2 = seatHash(h);
	float quick = byteOf(h, 0);
	float pace = mix(0.8, 1.25, byteOf(h, 1));
	float when = byteOf(h, 2);
	float more = byteOf(h, 3);
	mirror = byteOf(h2, 0) < 0.5 ? -1.0 : 1.0;
	lift = 0.0;
	uint h3 = seatHash(h2);
	sits = vec3(byteOf(h2, 2), byteOf(h2, 3), byteOf(h3, 0)) * 2.0 - 1.0;
	int flags = int(fan.w + 0.5);
	int block = (flags & 8) != 0 ? 3 : (flags & 3);
	int k = min(${CROWD_LAG_N - 1}, int(pow(quick, 1.6) * ${CROWD_LAG_N.toFixed(1)}));
	vec4 st = uStand[block * ${CROWD_LAG_N} + k];
	int arms = int(round(st.y));
	bool wave = false;
	if (arms == 1 || arms == 3) {
		float per = arms == 1 ? ${FAN_WAVE_S.toFixed(3)} : ${FAN_DISTRACT_S.toFixed(3)};
		wave = fract(uNow * pace / per + when) < 0.5;
	} else if (arms == 2 || arms == 4) {
		wave = fract(uNow * pace / ${FAN_NOW_AND_THEN_S.toFixed(3)} + when) < mix(0.2, 0.4, more);
	}
	// (Who stands where there is no seat - 16, see bowlFans.ts seatCrowd - is up
	// with the rest of them and, till they are, up and still.)
	bool roused = st.x * 65535.0 > fan.z;
	if (roused || (flags & 16) != 0) {
		if (roused && arms == 1 && byteOf(h2, 1) > 0.55) {
			lift = ${FAN_JUMP_FT.toFixed(2)} * max(0.0, sin(6.2832 * (uNow * pace * 1.6 + more)));
		}
		return !roused ? 4 : wave ? 2 : arms == 4 || arms == -1 ? 4 : 1;
	}
	if ((flags & 4) != 0) {
		int hands = int(round(st.z));
		if (hands == 1) {
			return fract(uNow * pace * ${FAN_CLAP_HZ.toFixed(2)} + when) < 0.5 ? 3 : 0;
		}
		// (Along with DEFENSE: on its beat, near enough.)
		vec4 beat = uStand[block * ${CROWD_LAG_N} + min(k, 1)];
		if (int(round(beat.z)) == 2) {
			return 3;
		}
	}
	return 0;
}`;

// His edge, one pixel soft: how much of the pixel is him, by which so many of
// the card's looks at it are (alpha to coverage) - not stairs.
const FAN_EDGE = `
float edgeOf(float a) {
	return clamp((a - 0.5) / max(fwidth(a), 0.01) + 0.5, 0.0, 1.0);
}`;

// A fan: his picture stood up in his seat, square to the camera - which of
// the four of him as the crowd is in his stands (or none, his seat empty).
const FAN_VERT = `#version 300 es
in vec2 aCorner;
in vec4 aSeat;
in vec4 aSeatL;
in vec4 aFan;
uniform mat4 uM;
uniform float uUnit;
uniform vec3 uRight;
uniform vec3 uUp;
uniform float uTaken;
uniform vec4 uRound;
uniform float uPool;
uniform vec2 uGrid;
out vec2 vUv;
out vec3 vLight;
${AIR_AT}
${HOUSE_GLSL}
${FAN_POSE}
void main() {
	if (aFan.y > uTaken || distance(aSeat.xyz * uUnit, uRound.xyz) < uRound.w) {
		gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
		return;
	}
	float mirror;
	float lift;
	vec3 sits;
	float pose = float(fanPose(aSeat, aFan, mirror, lift, sits));
	float an = aSeat.w / 32767.0 * 3.14159265;
	vec2 f = vec2(cos(an), sin(an));
	vec3 at = aSeat.xyz * uUnit + vec3(f * 0.15, lift);
	// Square to the camera, up the picture - all of him as far off as
	// where he sits (so the row in front covers his legs, and he the row
	// behind, however he leans back toward it).
	float big = 1.0 + ${FAN_SITS.size} * sits.z;
	float high = (aCorner.y * ${FAN_CELL.h.toFixed(2)} - ${FAN_CELL.seat.toFixed(2)}) * big;
	vec3 p = at + uRight * (mirror * (aCorner.x - 0.5) * ${FAN_CELL.w.toFixed(2)} * big +
		${FAN_SITS.along} * sits.x + ${FAN_SITS.lean} * sits.y * high) + uUp * high;
	vec4 base = uM * vec4(at + vec3(f * ${FAN_KNEES.toFixed(2)}, 0.0), 1.0);
	vec4 clip = uM * vec4(p, 1.0);
	gl_Position = vec4(clip.xy, base.z / base.w * clip.w, clip.w);
	airTo(clip.w);
	float c = aFan.x + pose * uPool;
	float col = mod(c, uGrid.x);
	float row = floor(c / uGrid.x);
	vUv = vec2((col + aCorner.x) / uGrid.x, (row + 1.0 - aCorner.y) / uGrid.y);
	// (Down at his seat, in the shadow of the row in front.)
	vLight = seenLight(aSeatL.rgb * aSeatL.rgb * houseAt(aSeat.z * uUnit), gl_Position.w) * ${FAN_LIGHT.toFixed(2)} *
		mix(0.5, 1.0, smoothstep(0.0, 0.32, aCorner.y));
}`;
const FAN_FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
in vec3 vLight;
in vec3 vAir;
uniform sampler2D uAtlas;
out vec4 o;
${TONE}
${FAN_EDGE}
void main() {
	vec4 t = texture(uAtlas, vUv);
	float edge = edgeOf(t.a);
	if (edge <= 0.0) {
		discard;
	}
	o = vec4(tone(t.rgb / t.a * vLight + vAir), edge);
}`;

// A fan as one of the people rendered in Blender (see bowlFanModels.ts):
// his picture in the cell for the way he is - sat, up, waving, clapping,
// stood (up with his towel, waving it; sat with his phone) - each part of
// him (FAN_PARTS) in his own color, from his row of uPal (fanPalette). Put
// together once a game on the graphics card (FANBAKE: every fan in every
// way he is, into a picture of them all - see bakeLayout), then drawn from
// it as plainly as the painted fans are (FAN3D).
const FAN3D_PARTS = FAN_PARTS.length;
const FAN3D_CELLS = FAN_SHEET.cells.length;
const FAN3D_WAYS = BAKE_WAYS.length;
// (Which of FAN_SHEET's cells he is in: the way he is, or - his towel in
// his hand, up or waving it; his phone, sat - the one with it.)
const cellAt = (cell: FanCell) =>
	FAN_SHEET.cells.findIndex((c) => c.cell === cell);
const FAN3D_CELL = `
const int CELL_OF[${3 * FAN3D_WAYS}] = int[${3 * FAN3D_WAYS}](${BAKE_WAYS.flatMap(
	(w) => [w.cell, w.towel ?? w.cell, w.phone ?? w.cell].map(cellAt),
).join(", ")});
int cellOf(int way, int holds) {
	return CELL_OF[3 * way + ((holds & 1) != 0 ? 1 : (holds & 2) != 0 ? 2 : 0)];
}
// Where his picture is in the baked one (px): in his way's block, in his
// cell of it, across its middle and down at its foot.
vec2 bakedAt(int fan, int way, vec4 px, vec2 corner) {
	vec4 b = uBlock[way];
	float cols = uBlockCols[way].x;
	float gap = uBlockCols[way].y;
	float f = float(fan);
	float x = b.x + mod(f, cols) * (b.z + gap) + floor((b.z - px.z) * 0.5);
	float y = b.y + floor(f / cols) * (b.w + gap) + b.w - px.w;
	return vec2(x + corner.x * px.z, y + (1.0 - corner.y) * px.w);
}`;
const FANBAKE_VERT = `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;
in vec2 aCorner;
uniform sampler2D uPal;
uniform int uN;
// Each cell: in the pictures (px: its block's left and top, a model's
// width and height; so many models across its block).
uniform vec4 uCellPx[${FAN3D_CELLS}];
uniform float uCellCols[${FAN3D_CELLS}];
uniform vec4 uBlock[${FAN3D_WAYS}];
uniform vec2 uBlockCols[${FAN3D_WAYS}];
uniform float uGap;
uniform vec2 uSheet;
uniform vec2 uBaked;
uniform vec4 uCellFt[${FAN3D_CELLS}];
out vec2 vUv;
flat out vec3 vC[${FAN3D_PARTS}];
// (Where on him, in feet from the middle of his seat - and from how far up
// it is his head, seen from behind.)
out vec2 vOn;
flat out float vHead;
const bool BALD[${FAN_MODELS.length}] = bool[${FAN_MODELS.length}](${FAN_MODELS.map((m) => m.hair === "bald").join(", ")});
${FAN3D_CELL}
vec3 lin(vec3 c) {
	return mix(c / 12.92, pow((c + 0.055) / 1.055, vec3(2.4)), step(0.04045, c));
}
void main() {
	int fan = gl_InstanceID % uN;
	int way = gl_InstanceID / uN;
	vec4 who = texelFetch(uPal, ivec2(${FAN3D_PARTS}, fan), 0);
	int model = int(who.r * 255.0 + 0.5);
	int holds = int(who.g * 255.0 + 0.5);
	int cell = cellOf(way, holds);
	vec4 px = uCellPx[cell];
	gl_Position = vec4(bakedAt(fan, way, px, aCorner) / uBaked * 2.0 - 1.0, 0.0, 1.0);
	float m = float(model);
	float cols = uCellCols[cell];
	vUv = vec2(
		px.x + mod(m, cols) * (px.z + uGap) + aCorner.x * px.z,
		px.y + floor(m / cols) * (px.w + uGap) + (1.0 - aCorner.y) * px.w
	) / uSheet;
	vec4 ft = uCellFt[cell];
	vOn = vec2(ft.y + aCorner.x * ft.z, aCorner.y * ft.w - ft.x);
	vHead = way < ${BACK} || BALD[model] ? 1e3 : way == ${BACK} ? ${HEAD_BACK.sat.toFixed(2)} : ${HEAD_BACK.up.toFixed(2)};
	for (int k = 0; k < ${FAN3D_PARTS}; k++) {
		vC[k] = lin(texelFetch(uPal, ivec2(k, fan), 0).rgb);
	}
}`;
// (Written as light over BAKE_RANGE, his share of the pixel times it - the
// picture keeps it as people see it, finest in the dark.)
const FANBAKE_FRAG = `#version 300 es
precision highp float;
precision highp sampler2DArray;
in vec2 vUv;
flat in vec3 vC[${FAN3D_PARTS}];
in vec2 vOn;
flat in float vHead;
uniform sampler2DArray uSheets;
out vec4 o;
void main() {
	vec3 a = textureLod(uSheets, vec3(vUv, 0.0), 0.0).rgb;
	if (a.x < 0.004) {
		o = vec4(0.0);
		return;
	}
	vec3 b = textureLod(uSheets, vec3(vUv, 1.0), 0.0).rgb;
	vec3 d = textureLod(uSheets, vec3(vUv, 2.0), 0.0).rgb;
	vec3 skin = vOn.y > vHead && abs(vOn.x) < ${HEAD_BACK.wide.toFixed(2)} ? vC[${FAN_PARTS.indexOf("hair")}] : vC[0];
	vec3 c = skin * a.y + vC[1] * a.z + vC[2] * b.x + vC[3] * b.y +
		vC[4] * b.z + vC[5] * d.x + vC[6] * d.y + vC[7] * d.z;
	// (The light on him there - every part's share of it adds up to all of
	// it - its shadows softened: lit as much from all round him as the
	// stands are, not from the one side Blender lit him from.)
	float k = ${FAN_SHEET.shadeMax.toFixed(2)} / a.x;
	float l = max((a.y + a.z + b.x + b.y + b.z + d.x + d.y + d.z) * k, 1e-4);
	c = mix(vec3(dot(c, vec3(0.2126, 0.7152, 0.0722))), c, ${FAN3D_COLOR.toFixed(2)});
	vec3 lit = c * k * (pow(l, ${FAN_SOFT.toFixed(2)}) / l);
	o = vec4(min(lit / ${BAKE_RANGE.toFixed(1)}, vec3(1.0)) * a.x, a.x);
}`;
const FAN3D_VERT = `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;
// (Which of the three across him, foot to top, and which end of it.)
in vec2 aEdge;
in vec4 aSeat;
in vec4 aSeatL;
in vec4 aFan;
uniform mat4 uM;
uniform float uUnit;
uniform vec3 uRight;
uniform vec3 uUp;
uniform vec2 uEye;
uniform float uTaken;
uniform vec4 uRound;
uniform sampler2D uPal;
// Each cell: in the pictures (px: its block's left and top, a model's
// width and height), and in the building (feet: how far under his seat it
// starts, its left edge from his middle, its width, its height).
uniform vec4 uCellPx[${FAN3D_CELLS}];
uniform vec4 uCellFt[${FAN3D_CELLS}];
// How much of each there is anybody in (feet: how far up from his seat, from
// where to where) - all of him that is drawn: half of a whole picture is
// nobody, and costs the card as much a pixel as he does.
uniform vec3 uCellEdge[${3 * FAN3D_CELLS}];
uniform vec4 uBlock[${FAN3D_WAYS}];
uniform vec2 uBlockCols[${FAN3D_WAYS}];
uniform vec2 uBaked;
uniform bool uBack;
out vec2 vUv;
out vec3 vLight;
${HOUSE_GLSL}
${AIR_AT}
${FAN3D_CELL}
${FAN_POSE}
void main() {
	if (aFan.y > uTaken || distance(aSeat.xyz * uUnit, uRound.xyz) < uRound.w) {
		gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
		return;
	}
	float mirror;
	float lift;
	vec3 sits;
	int pose = fanPose(aSeat, aFan, mirror, lift, sits);
	int fan = int(aFan.x + 0.5);
	int holds = int(texelFetch(uPal, ivec2(${FAN3D_PARTS}, fan), 0).g * 255.0 + 0.5);
	float an = aSeat.w / 32767.0 * 3.14159265;
	vec2 f = vec2(cos(an), sin(an));
	vec3 at = aSeat.xyz * uUnit + vec3(f * 0.15, lift);
	// Sat, from the way round he is seen: his knees and feet out in front of
	// him, to the side the camera has them on. (Each turned a little his own
	// way: they don't all change over at once.)
	vec2 to = normalize(uEye - at.xy);
	float facing = dot(f, to);
	float turned = acos(clamp(facing, -1.0, 1.0)) + 0.2 * sits.z;
	int way = pose;
	if (uBack && turned > ${TURN_BACK.toFixed(2)}) {
		way = pose == 0 || pose == 3 ? ${BACK} : pose == 4 ? ${BACK + 2} : ${BACK + 1};
	} else if (turned > ${TURN_45.toFixed(2)} && (pose == 0 || pose == 3)) {
		way = pose == 3 ? ${CLAP_45} : turned > ${TURN_90.toFixed(2)} ? ${SAT_90} : ${SAT_45};
		mirror = dot(f, uRight.xy) < 0.0 ? 1.0 : -1.0;
	}
	int cell = cellOf(way, holds);
	vec4 ft = uCellFt[cell];
	// (Nobody dead straight in the middle of his seat, all of a size.)
	float big = 1.0 + ${FAN_SITS.size} * sits.z;
	vec3 edge = uCellEdge[3 * cell + int(aEdge.x + 0.5)];
	float over = edge.x;
	float across = aEdge.y < 0.5 ? edge.y : edge.z;
	float high = over * big;
	vec3 p = at + uRight * (mirror * across * big +
		${FAN_SITS.along} * sits.x + ${FAN_SITS.lean} * sits.y * high) + uUp * high;
	vec4 base = uM * vec4(at + vec3(
		f * ${FAN_KNEES.toFixed(2)} * max(facing, 0.0) +
		to * ${FAN_ELBOW.toFixed(2)} * sqrt(max(1.0 - facing * facing, 0.0)), 0.0), 1.0);
	vec4 clip = uM * vec4(p, 1.0);
	gl_Position = vec4(clip.xy, base.z / base.w * clip.w, clip.w);
	airTo(clip.w);
	vUv = bakedAt(fan, way, uCellPx[cell],
		vec2((across - ft.y) / ft.z, (over + ft.x) / ft.w)) / uBaked;
	// (Down at his seat, in the shadow of the row in front.)
	vLight = seenLight(aSeatL.rgb * aSeatL.rgb * houseAt(aSeat.z * uUnit), gl_Position.w) * ${FAN3D_LIGHT.toFixed(2)} *
		mix(0.35, 1.0, smoothstep(-1.9, 1.8, over));
}`;
const FAN3D_FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
in vec3 vLight;
in vec3 vAir;
uniform sampler2D uBakedFans;
out vec4 o;
${TONE}
${FAN_EDGE}
void main() {
	vec4 t = texture(uBakedFans, vUv);
	float edge = edgeOf(t.a);
	if (edge <= 0.0) {
		discard;
	}
	o = vec4(tone(t.rgb / t.a * ${BAKE_RANGE.toFixed(1)} * vLight + vAir), edge);
}`;

// A picture laid flat in the building (the score on the ribbon): given
// off (uLit 0) or lit (its light, 1).
const CARD_VERT = `#version 300 es
in vec3 aPos;
in vec2 aUv;
uniform mat4 uM;
out vec2 vUv;
void main() {
	gl_Position = uM * vec4(aPos, 1.0);
	vUv = aUv;
}`;
const CARD_FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
uniform sampler2D uPic;
out vec4 o;
${SCREEN_GLSL}
void main() {
	vec4 t = texture(uPic, vUv);
	if (t.a < 0.5) {
		discard;
	}
	o = vec4(screenLit(t.rgb / t.a), 1.0);
}`;

// The banners' cloth, each placed (aAt: where its pole's middle is, and
// how big; aTurn: the way it is turned, its cell on the sheet of faces),
// its face on the front and the field's color on the back.
const BANNER_VERT = `#version 300 es
in vec3 aPos;
in vec3 aNor;
in float aAo;
in vec2 aUv;
in vec4 aAt;
in vec2 aTurn;
uniform mat4 uM;
uniform vec4 uSheet;
uniform vec2 uSheetPx;
uniform vec2 uFace;
out vec2 vUv;
out vec2 vBack;
out vec3 vN;
out vec3 vW;
out float vAo;
void main() {
	float c = cos(aTurn.x);
	float s = sin(aTurn.x);
	vec3 p = aPos * aAt.w;
	vW = aAt.xyz + vec3(c * p.x - s * p.y, s * p.x + c * p.y, p.z);
	gl_Position = uM * vec4(vW, 1.0);
	vN = vec3(c * aNor.x - s * aNor.y, s * aNor.x + c * aNor.y, aNor.z);
	vec2 o = vec2(mod(aTurn.y, uSheet.x) * uSheet.y, floor(aTurn.y / uSheet.x) * uSheet.z) + uSheet.w;
	vUv = (o + aUv * uFace) / uSheetPx;
	// (Its back's color: the swatch beside its face.)
	vBack = (o + vec2(uFace.x + uSheet.w + ${(BANNER_SWATCH / 2).toFixed(1)}, ${(BANNER_SWATCH / 2).toFixed(1)})) / uSheetPx;
	vAo = aAo;
}`;
const BANNER_FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
in vec2 vBack;
in vec3 vN;
in vec3 vW;
in float vAo;
uniform sampler2D uPic;
uniform float uGain;
uniform vec3 uFrom;
uniform vec3 uEye;
out vec4 o;
${TONE}
void main() {
	vec4 t = texture(uPic, vUv);
	if (t.a < 0.5) {
		discard;
	}
	vec3 n = normalize(vN);
	// (Seen from behind: its back.)
	if (dot(n, uEye - vW) < 0.0) {
		t = texture(uPic, vBack);
		n = -n;
	}
	float lit = (0.55 + 0.45 * max(dot(n, uFrom), 0.0)) / (0.55 + 0.45 * uFrom.y);
	o = vec4(tone(t.rgb / max(t.a, 1e-3) * uGain * lit * mix(0.6, 1.0, vAo)), 1.0);
}`;
// The pole, its knobs and the cables, placed as the banner is - the cables'
// tops up to the pipe they hang from (uTop) - each rod at least ROD_MIN_PX
// across, as much of it showing as is there.
const ROD_VERT = `#version 300 es
in vec3 aPos;
in vec3 aCore;
in vec3 aNor;
in float aUp;
in vec4 aAt;
in vec2 aTurn;
uniform mat4 uM;
uniform float uTop;
uniform vec2 uView;
uniform vec3 uRight;
out vec3 vN;
out float vCover;
vec3 placed(vec3 q) {
	float c = cos(aTurn.x);
	float s = sin(aTurn.x);
	q *= aAt.w;
	vec3 w = aAt.xyz + vec3(c * q.x - s * q.y, s * q.x + c * q.y, q.z);
	if (aUp > 0.5) {
		w.z = uTop;
	}
	return w;
}
void main() {
	vec3 p = placed(aPos);
	vec3 core = placed(aCore);
	vec4 cc = uM * vec4(core, 1.0);
	vec4 rc = uM * vec4(core + uRight * length(p - core), 1.0);
	float px = length((rc.xy / rc.w - cc.xy / cc.w) * uView * 0.5);
	float grow = px > 1e-4 ? clamp(${ROD_MIN_PX.toFixed(2)} * 0.5 / px, 1.0, 60.0) : 1.0;
	vCover = 1.0 / grow;
	float c = cos(aTurn.x);
	float s = sin(aTurn.x);
	vN = vec3(c * aNor.x - s * aNor.y, s * aNor.x + c * aNor.y, aNor.z);
	gl_Position = uM * vec4(core + (p - core) * grow, 1.0);
}`;
const ROD_FRAG = `#version 300 es
precision highp float;
in vec3 vN;
in float vCover;
uniform float uGain;
uniform vec3 uFrom;
out vec4 o;
${TONE}
void main() {
	vec3 n = normalize(vN);
	float lit = 0.45 + 0.55 * max(dot(n, uFrom), 0.0);
	float a = clamp(vCover, 0.0, 1.0);
	o = vec4(tone(vec3(0.42, 0.42, 0.44) * uGain * lit) * a, a);
}`;

// (`kept`: each of its pictures kept on the card once it is up, the last
// KEPT_MOST of them - the boards' screens, changed over every few tenths of a
// second, each sent only once, not each time it comes round again.)
type Slot = {
	canvas?: PicCanvas;
	tex: WebGLTexture;
	kept?: Map<PicCanvas, WebGLTexture>;
	// Its pictures over and over, end to end.
	round?: boolean;
};
const KEPT_MOST = 16;
// WHAT DRAWS A BUILDING, on a card: the same for any of them, and for every
// game on the card (see gpu/turns.ts).
type Works = {
	gl: WebGL2RenderingContext;
	canvas: PicCanvas;
	// (Its programs waited for: see cardFor.)
	now: boolean;
	shell: Prog;
	seats: Prog;
	// The people rendered in Blender (unless they won't compile here):
	// each put together once a game, then drawn (see people: undefined while
	// their programs are still being made).
	people: () => boolean | undefined;
	fans3d?: Prog;
	fanBake?: Prog;
	bakeVao?: WebGLVertexArrayObject;
	// (One of them: his three across, their two ends; the triangles between.)
	edgeBuf?: WebGLBuffer;
	edgeIndex?: WebGLBuffer;
	// Painted, where those can't be drawn: made the first time they are.
	painted: () => Prog | undefined;
	card: Prog;
	cardVao: WebGLVertexArrayObject;
	cardBuf: WebGLBuffer;
	// (A quad: its corners, its two halves.)
	cornerBuf: WebGLBuffer;
	quadBuf: WebGLBuffer;
	tone?: WebGLTexture;
	// The banners, once they are in (see bannersOn).
	banners?: BannersOn | null;
	// The buildings on it, and whose colors the shell was last told; whose
	// fans, put together, those drawn were last told of.
	built: ByMaker<Bowl, Built>;
	shellFor?: Bowl;
	fansFor?: Card;
	lost: boolean;
};
// A BUILDING ON IT, whoever plays there.
type Built = {
	shellVao: WebGLVertexArrayObject;
	// The seats, from any one of them on.
	seatsFrom: DrawnFrom;
	seatBuf: WebGLBuffer;
	seatLBuf: WebGLBuffer;
	bufs: WebGLBuffer[];
	// A seat's triangles as they are drawn (see bowlSeats.ts).
	seatParts: SeatParts;
	// The lightmap, once it is in (see lightOf).
	light?: WebGLTexture;
	// How low its ceiling comes over the floor (see bowlData.ts ceilingOver).
	ceiling: number;
	// And over its stands (see roofOver).
	roof: (x: number, y: number) => number;
};
// AND A GAME'S OWN IN IT: its crowd, what is on its boards.
type Card = {
	gl: WebGL2RenderingContext;
	works: Works;
	built: Built;
	// Those in its seats, from any one of them on: painted, and as rendered.
	fansFrom?: DrawnFrom;
	fans3dFrom?: DrawnFrom;
	// Their pictures, while they are wanted (see sheetsOf); each fan's
	// colors, and whose they are; them all put together (see bakedOf), and
	// whose, and where each is in it - or that they can't be here.
	pal: WebGLTexture;
	baked?: WebGLTexture;
	bakedFor?: FanPool;
	bakedOf?: FanSheet;
	bakedBack?: boolean;
	bakedSize?: string;
	bakedLay?: { blocks: number[]; cols: number[]; w: number; h: number };
	bakeFails?: boolean;
	fanBuf: WebGLBuffer;
	slots: Record<"wall" | "ribbon" | "atlas" | "score" | "banners", Slot>;
	// The painted crowd its picture is of (see fansPainted).
	painted?: SeatedCrowd["pool"];
	// Whose bowl and crowd are on it.
	bowl: Bowl;
	crowd?: SeatedCrowd;
	// (Drawn last without the lightmap, or the fans put together, still to
	// come in: see bowlComing.)
	coming?: boolean;
	on: OnCard;
};

// (The bowl's own card, today's drawing's: see drawBowl.)
let card: { gl: WebGL2RenderingContext; canvas: PicCanvas } | null | undefined;
// (By where each is from: each building its own - see bowlData.ts
// ARENA_BOWLS.)
const lightImgs = new Map<string, { img: Fetched; used: () => void }>();
// (The crowd's pictures as they come in: which, when they were asked for.)
let sheetImgs: { of: FanSheet; at: number; pics: Fetched[] } | undefined;
// (Each let go of as soon as the card has made what it makes from it - see
// letGo.ts: the lightmap once it is on the card, the crowd's pictures once
// the last crowd of the game's start is put together from them. Or, where
// that never comes - the card gone first, say - once not asked for in a
// while.)
const letGoOfLight = (url: string) => {
	lightImgs.get(url)?.img.drop();
	lightImgs.delete(url);
};
const letGoOfSheets = () => {
	for (const img of sheetImgs?.pics ?? []) {
		img.drop();
	}
	sheetImgs = undefined;
};
const sheetsUsed = unusedFor(KEEP_MS, letGoOfSheets);

// WHAT DRAWS A BUILDING, MADE BEFORE THERE IS ONE. Its file is megabytes, its
// programs none of them: asked for as soon as a card is to have one (see
// bowlAhead), all of them handed to the card to make while it draws the rest,
// and nothing of the building drawn till they are. Made as the first of it was
// drawn, the card did nothing else till they were: under black, a longer
// black - and its file in late, on a poor connection, the game going on without
// it, stopped for a second and a half in the middle of a play.
type Programs = Record<
	"shell" | "seats" | "card" | "fans3d" | "fanBake" | "cloth" | "rod",
	ProgSoon
>;
const programsOn = new WeakMap<WebGL2RenderingContext, Programs>();
const programsOf = (gl: WebGL2RenderingContext): Programs => {
	let p = programsOn.get(gl);
	if (!p) {
		p = {
			shell: compileSoon(gl, SHELL_VERT, SHELL_FRAG),
			seats: compileSoon(gl, SEAT_VERT, SEAT_FRAG),
			card: compileSoon(gl, CARD_VERT, CARD_FRAG),
			fans3d: compileSoon(gl, FAN3D_VERT, FAN3D_FRAG),
			fanBake: compileSoon(gl, FANBAKE_VERT, FANBAKE_FRAG),
			cloth: compileSoon(gl, BANNER_VERT, BANNER_FRAG),
			rod: compileSoon(gl, ROD_VERT, ROD_FRAG),
		};
		programsOn.set(gl, p);
	}
	return p;
};
export const bowlAhead = (gl: WebGL2RenderingContext) => {
	programsOf(gl);
};

const attrib = (
	gl: WebGL2RenderingContext,
	prog: Prog,
	name: string,
	buf: WebGLBuffer,
	size: number,
	type: number,
	normalized: boolean,
	stride: number,
	offset: number,
	divisor = 0,
) => {
	const loc = gl.getAttribLocation(prog.p, name);
	if (loc < 0) {
		return;
	}
	gl.bindBuffer(gl.ARRAY_BUFFER, buf);
	gl.enableVertexAttribArray(loc);
	gl.vertexAttribPointer(loc, size, type, normalized, stride, offset);
	gl.vertexAttribDivisor(loc, divisor);
};
// (One read a seat at a time, from seat `first` on.)
const attribSeat = (
	gl: WebGL2RenderingContext,
	prog: Prog,
	name: string,
	buf: WebGLBuffer,
	type: number,
	normalized: boolean,
	stride: number,
	first: number,
) =>
	attrib(gl, prog, name, buf, 4, type, normalized, stride, first * stride, 1);

const bufferOn = (
	gl: WebGL2RenderingContext,
	data: ArrayBufferView,
	target: number = gl.ARRAY_BUFFER,
) => {
	const b = gl.createBuffer();
	gl.bindBuffer(target, b);
	gl.bufferData(target, data, gl.STATIC_DRAW);
	return b;
};

const texture2d = (gl: WebGL2RenderingContext) => {
	const t = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, t);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA,
		1,
		1,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		new Uint8Array(4),
	);
	return t;
};

// A picture onto the card (again, if it is a new one): its colors taken
// back to light (sRGB), shrunk smoothly as it goes off into the distance.
const upload = (
	gl: WebGL2RenderingContext,
	slot: Slot,
	canvas: PicCanvas,
	maxLevel = 1000,
	sharp = false,
) => {
	const kept = slot.kept?.get(canvas);
	if (kept) {
		// (The last used kept last.)
		slot.kept!.delete(canvas);
		slot.kept!.set(canvas, kept);
		slot.canvas = canvas;
		slot.tex = kept;
	}
	gl.bindTexture(gl.TEXTURE_2D, slot.tex);
	if (slot.canvas === canvas) {
		return;
	}
	slot.canvas = canvas;
	if (slot.kept) {
		if (slot.kept.size >= KEPT_MOST) {
			const [old, tex] = slot.kept.entries().next().value!;
			slot.kept.delete(old);
			gl.deleteTexture(tex);
		}
		slot.tex = texture2d(gl);
		slot.kept.set(canvas, slot.tex);
		if (slot.round) {
			gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.REPEAT);
		}
	}
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAX_LEVEL, maxLevel);
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MAG_FILTER,
		sharp ? gl.NEAREST : gl.LINEAR,
	);
	drawableNow(canvas);
	const sendIt = (pic: CardPic) => {
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
		gl.texImage2D(
			gl.TEXTURE_2D,
			0,
			gl.SRGB8_ALPHA8,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			pic,
		);
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
	};
	// (No finer than a frame here, nor than the step of detail has it - see
	// gpu/cardSize.ts - unless its pixels are drawn each as a block of
	// them.)
	if (sharp) {
		sendIt(canvas);
		gl.generateMipmap(gl.TEXTURE_2D);
	} else {
		sendPicture(gl, slot.tex, canvas, sendIt, { mips: true });
	}
	// (Of the boards' own only the card's kept: see letGo.ts paintedAgain.)
	if (slot.kept && canPaintAgain(canvas)) {
		const made = slot.tex;
		onCard(gl, canvas, () => {
			if (slot.kept!.get(canvas) === made) {
				slot.kept!.delete(canvas);
				gl.deleteTexture(made);
				if (slot.canvas === canvas) {
					slot.canvas = undefined;
				}
			}
		});
		sentToCard(canvas);
	}
};
// THE PAINTED CROWD'S PICTURE (see bowlFans.ts paintFanPool), bound: sent
// to the card once, the page's own let go of then - 12 MB of a phone's page
// it was, the biggest picture it painted, kept twice over for as long as the
// painted crowd was in the seats: all game, on a phone at its plainest. Wanted
// again (another card, the crowd put together let go of), it is painted
// again.
const fansPainted = (c: Card, pool: SeatedCrowd["pool"]) => {
	const { gl, slots } = c;
	if (c.painted === pool) {
		gl.bindTexture(gl.TEXTURE_2D, slots.atlas.tex);
		return;
	}
	upload(gl, slots.atlas, pool.atlas, 3);
	c.painted = pool;
	pool.letGoOfAtlas();
};

const start = (): typeof card => {
	if (typeof document === "undefined") {
		return null;
	}
	const canvas = cardCanvas();
	canvas.width = 1;
	canvas.height = 1;
	const gl = gl2Of(canvas, {
		alpha: false,
		antialias: true,
		depth: true,
		stencil: false,
		premultipliedAlpha: false,
		preserveDrawingBuffer: false,
		// (A card that is no card: today's stands instead - unless told to
		// use whatever there is, see sculptGl.ts glForced.)
		failIfMajorPerformanceCaveat: !glForced(),
	});
	return gl ? { gl, canvas } : null;
};
// (What draws them on a card, whoever's it is - the bowl's own, above, or the
// one the games are drawn on: see gpu/scene.ts.)
const worksOnto = (
	gl: WebGL2RenderingContext,
	canvas: PicCanvas,
	now: boolean,
): Works | null | undefined => {
	const progs = programsOf(gl);
	const [shell, seats, cardP] = [
		progs.shell(now),
		progs.seats(now),
		progs.card(now),
	];
	if (shell === null || seats === null || cardP === null) {
		return null;
	}
	if (!shell || !seats || !cardP) {
		return undefined;
	}
	gl.bindVertexArray(null);
	const cornerBuf = bufferOn(gl, new Float32Array([0, 0, 1, 0, 1, 1, 0, 1]));
	const quadBuf = bufferOn(
		gl,
		new Uint16Array([0, 1, 2, 0, 2, 3]),
		gl.ELEMENT_ARRAY_BUFFER,
	);
	// The pictures laid in it.
	const cardVao = gl.createVertexArray();
	gl.bindVertexArray(cardVao);
	const cardBuf = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, cardBuf);
	gl.bufferData(gl.ARRAY_BUFFER, 4 * 5 * 4, gl.DYNAMIC_DRAW);
	attrib(gl, cardP, "aPos", cardBuf, 3, gl.FLOAT, false, 20, 0);
	attrib(gl, cardP, "aUv", cardBuf, 2, gl.FLOAT, false, 20, 12);
	bufferOn(gl, new Uint16Array([0, 1, 2, 0, 2, 3]), gl.ELEMENT_ARRAY_BUFFER);
	gl.bindVertexArray(null);

	// What each material is.
	gl.useProgram(shell.p);
	const emit = new Float32Array(M * 3);
	const glass = new Float32Array(M);
	BOWL_MATERIALS.forEach((name, i) => {
		const e = EMIT[name];
		if (e) {
			emit.set([e[0] * e[3], e[1] * e[3], e[2] * e[3]], i * 3);
		}
		glass[i] = GLASS[name] ?? 0;
	});
	gl.uniform3fv(shell.u("uEmit"), emit);
	gl.uniform1fv(shell.u("uGlass"), glass);
	gl.uniform1i(shell.u("uTone"), 0);
	gl.uniform1i(shell.u("uWall"), 1);
	gl.uniform1i(shell.u("uRibbon"), 2);
	gl.uniform1i(shell.u("uLight"), 5);
	for (const p of [seats, cardP]) {
		gl.useProgram(p.p);
		gl.uniform1i(p.u("uTone"), 0);
	}
	gl.uniform1i(cardP.u("uPic"), 4);

	// (The painted crowd: only where the one below can't be drawn.)
	let paintedP: Prog | undefined;
	let paintedTried = false;
	const painted = () => {
		if (!paintedTried) {
			paintedTried = true;
			paintedP = compile(gl, FAN_VERT, FAN_FRAG);
			if (paintedP) {
				gl.useProgram(paintedP.p);
				gl.uniform1i(paintedP.u("uTone"), 0);
				gl.uniform1i(paintedP.u("uAtlas"), 3);
			}
		}
		return paintedP;
	};

	// THE PEOPLE RENDERED IN BLENDER, ONTO THE CARD: the first time they are
	// wanted (see paint), not before - two programs, and what each reads.
	const people = (): boolean | undefined => {
		if (works.fans3d) {
			return true;
		}
		const fans3d = progs.fans3d(now);
		const fanBake = progs.fanBake(now);
		if (fans3d === null || fanBake === null) {
			return false;
		}
		if (!fans3d || !fanBake) {
			return undefined;
		}
		const bakeVao = gl.createVertexArray();
		gl.bindVertexArray(bakeVao);
		attrib(gl, fanBake, "aCorner", cornerBuf, 2, gl.FLOAT, false, 8, 0);
		gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, quadBuf);
		gl.bindVertexArray(null);
		works.edgeBuf = bufferOn(
			gl,
			new Float32Array([0, 0, 0, 1, 1, 0, 1, 1, 2, 0, 2, 1]),
		);
		works.edgeIndex = bufferOn(
			gl,
			new Uint16Array([0, 1, 3, 0, 3, 2, 2, 3, 5, 2, 5, 4]),
			gl.ELEMENT_ARRAY_BUFFER,
		);
		gl.useProgram(fans3d.p);
		gl.uniform1i(fans3d.u("uTone"), 0);
		gl.uniform1i(fans3d.u("uBakedFans"), 6);
		gl.uniform1i(fans3d.u("uPal"), 7);
		gl.uniform3fv(
			fans3d.u("uCellEdge"),
			FAN_SHEET.cells.flatMap((c) => FAN_EDGES[c.cell].flat()),
		);
		gl.useProgram(fanBake.p);
		gl.uniform1i(fanBake.u("uSheets"), 6);
		gl.uniform1i(fanBake.u("uPal"), 7);
		works.fans3d = fans3d;
		works.fanBake = fanBake;
		works.bakeVao = bakeVao;
		return true;
	};

	const works: Works = {
		gl,
		canvas,
		now,
		shell,
		seats,
		people,
		painted,
		card: cardP,
		cardVao,
		cardBuf,
		cornerBuf,
		quadBuf,
		built: new ByMaker(),
		lost: false,
	};
	canvas.addEventListener("webglcontextlost", () => {
		works.lost = true;
	});
	return works;
};

// (What each material is of the building's, told the shell when it is
// another's: its trim's, the home team's, each frame - see paint.)
const shellColors = (w: Works, bowl: Bowl) => {
	if (w.shellFor === bowl) {
		return;
	}
	w.shellFor = bowl;
	const albedo = new Float32Array(M * 3);
	BOWL_MATERIALS.forEach((name, i) => {
		const a =
			(bowl.key ? buildingColors(bowl.key)?.[name] : undefined) ?? ALBEDO[name];
		if (a) {
			albedo.set(linear(a), i * 3);
		}
	});
	w.gl.uniform3fv(w.shell.u("uAlbedo"), albedo);
};

// A BUILDING ONTO THE CARD: its points, its seats.
const builtOf = (w: Works, bowl: Bowl): Built => {
	const { gl, shell, seats } = w;
	const had = w.built.get(gl, bowl);
	if (had) {
		return had;
	}
	toHand(bowl);
	const bufs: WebGLBuffer[] = [];
	const buffer = (data: ArrayBufferView, target?: number) => {
		const b = bufferOn(gl, data, target);
		bufs.push(b);
		return b;
	};
	// The shell.
	const shellVao = gl.createVertexArray();
	gl.bindVertexArray(shellVao);
	attrib(gl, shell, "aPos", buffer(bowl.pos), 3, gl.SHORT, false, 6, 0);
	attrib(gl, shell, "aUv", buffer(bowl.uv), 2, gl.UNSIGNED_SHORT, true, 4, 0);
	attrib(
		gl,
		shell,
		"aLM",
		buffer(bowl.lightMat),
		4,
		gl.UNSIGNED_BYTE,
		true,
		4,
		0,
	);
	if (bowl.lm) {
		attrib(
			gl,
			shell,
			"aLmUv",
			buffer(bowl.lm),
			2,
			gl.UNSIGNED_SHORT,
			true,
			4,
			0,
		);
	} else {
		// (No lightmap: every point on none of it.)
		const at = gl.getAttribLocation(shell.p, "aLmUv");
		if (at >= 0) {
			gl.disableVertexAttribArray(at);
			gl.vertexAttrib2f(at, 1, 1);
		}
	}
	buffer(bowl.index, gl.ELEMENT_ARRAY_BUFFER);
	// The seats.
	const seatBuf = buffer(bowl.seat);
	const seatLBuf = buffer(bowl.seatLight);
	gl.bindVertexArray(null);
	// (Modeled, if the bowl has it; if not, its back and its pan.)
	const hw = 0.75;
	const model = bowl.seatModel ?? {
		pos: new Float32Array([
			-hw,
			-0.55,
			0,
			hw,
			-0.55,
			0,
			hw,
			-0.55,
			1.5,
			-hw,
			-0.55,
			1.5,
			-hw,
			-0.55,
			0,
			hw,
			-0.55,
			0,
			hw,
			0.6,
			0,
			-hw,
			0.6,
			0,
		]),
		shade: new Uint8Array(8).fill(128),
		index: new Uint16Array([0, 1, 2, 0, 2, 3, 4, 5, 6, 4, 6, 7]),
	};
	const localBuf = buffer(model.pos);
	const shadeBuf = buffer(model.shade);
	const parts = seatParts(model);
	const seatIndex = buffer(parts.index, gl.ELEMENT_ARRAY_BUFFER);
	const seatsFrom = new DrawnFrom(gl, (first) => {
		attrib(gl, seats, "aLocal", localBuf, 3, gl.FLOAT, false, 12, 0);
		attrib(gl, seats, "aShade", shadeBuf, 1, gl.UNSIGNED_BYTE, true, 1, 0);
		attribSeat(gl, seats, "aSeat", seatBuf, gl.SHORT, false, 8, first);
		attribSeat(gl, seats, "aSeatL", seatLBuf, gl.UNSIGNED_BYTE, true, 4, first);
		gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, seatIndex);
	});
	const built: Built = {
		shellVao,
		seatsFrom,
		seatBuf,
		seatLBuf,
		bufs,
		seatParts: parts,
		ceiling: ceilingOver(bowl),
		roof: roofOver(bowl),
	};
	onTheCard(bowl, ["pos", "uv", "lightMat", "lm", "index"]);
	return w.built.put(gl, bowl, built, () => {
		gl.deleteVertexArray(shellVao);
		seatsFrom.drop();
		for (const b of bufs) {
			gl.deleteBuffer(b);
		}
		if (built.light) {
			gl.deleteTexture(built.light);
		}
	});
};

// (The fans in its seats, drawn by `prog`: where each sits, and who he is -
// `fanBuf`, this game's.)
const fansFrom = (
	w: Works,
	built: Built,
	fanBuf: WebGLBuffer,
	prog: Prog,
	rendered: boolean,
) => {
	const { gl } = w;
	const { seatBuf, seatLBuf } = built;
	return new DrawnFrom(gl, (first) => {
		if (rendered) {
			attrib(gl, prog, "aEdge", w.edgeBuf!, 2, gl.FLOAT, false, 8, 0);
		} else {
			attrib(gl, prog, "aCorner", w.cornerBuf, 2, gl.FLOAT, false, 8, 0);
		}
		attribSeat(gl, prog, "aSeat", seatBuf, gl.SHORT, false, 8, first);
		attribSeat(gl, prog, "aSeatL", seatLBuf, gl.UNSIGNED_BYTE, true, 4, first);
		attribSeat(gl, prog, "aFan", fanBuf, gl.UNSIGNED_SHORT, false, 8, first);
		gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, rendered ? w.edgeIndex! : w.quadBuf);
	});
};

// A GAME IN IT: its crowd's places, its boards' pictures.
const gameIn = (w: Works, bowl: Bowl): Card => {
	const { gl } = w;
	const built = builtOf(w, bowl);
	gl.bindVertexArray(null);
	const fanBuf = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, fanBuf);
	gl.bufferData(
		gl.ARRAY_BUFFER,
		new Uint16Array(bowl.seats * 4),
		gl.DYNAMIC_DRAW,
	);
	const pal = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, pal);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.NEAREST);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.NEAREST);
	const c: Card = {
		gl,
		works: w,
		built,
		pal,
		fanBuf,
		slots: {
			wall: { tex: texture2d(gl), kept: new Map() },
			ribbon: { tex: texture2d(gl), kept: new Map(), round: true },
			atlas: { tex: texture2d(gl) },
			score: { tex: texture2d(gl) },
			banners: { tex: texture2d(gl) },
		},
		bowl,
		on: putOn(gl, () => gameOut(c)),
	};
	return c;
};
const gameOut = (c: Card) => {
	const { gl } = c;
	gl.deleteBuffer(c.fanBuf);
	c.fansFrom?.drop();
	c.fans3dFrom?.drop();
	for (const slot of Object.values(c.slots)) {
		for (const tex of [slot.tex, ...(slot.kept?.values() ?? [])]) {
			gl.deleteTexture(tex);
		}
		slot.kept?.clear();
	}
	for (const tex of [c.pal, c.baked]) {
		if (tex) {
			gl.deleteTexture(tex);
		}
	}
	if (c.works.fansFor === c) {
		c.works.fansFor = undefined;
	}
};

// The table of colors, from its picture: once it is in.
const toneOf = (w: Works): WebGLTexture | undefined => {
	w.tone ??= toneTexture(w.gl);
	return w.tone;
};

// The lightmap's picture, asked for.
const lightAsked = (bowl: Bowl): { url: string; img: Fetched } => {
	const url = bowl.light ?? LIGHT_URL;
	let from = lightImgs.get(url);
	if (!from) {
		from = {
			// (A school's own building's, School Info's, is from elsewhere.)
			img: fetchSource(url, { cors: true, raw: true }),
			used: unusedFor(KEEP_MS, () => letGoOfLight(url)),
		};
		lightImgs.set(url, from);
	}
	from.used();
	return { url, img: from.img };
};
// The lightmap, from its picture: once it is in (its colors as they are -
// they are light, not a picture's colors).
const lightOf = (c: Card): WebGLTexture | undefined => {
	const { built } = c;
	if (built.light || !c.bowl.lm) {
		return built.light;
	}
	const { url, img } = lightAsked(c.bowl);
	const light = img.pic;
	if (!light) {
		return undefined;
	}
	const { gl } = c;
	const t = gl.createTexture();
	gl.activeTexture(gl.TEXTURE5);
	gl.bindTexture(gl.TEXTURE_2D, t);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	// (Light: no finer than a frame here either, nor than the step of
	// detail has it - see gpu/cardSize.ts.)
	if (t) {
		sendPicture(
			gl,
			t,
			light,
			(pic) => {
				gl.pixelStorei(gl.UNPACK_COLORSPACE_CONVERSION_WEBGL, gl.NONE);
				gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGB8, gl.RGB, gl.UNSIGNED_BYTE, pic);
				gl.pixelStorei(
					gl.UNPACK_COLORSPACE_CONVERSION_WEBGL,
					gl.BROWSER_DEFAULT_WEBGL,
				);
			},
			{ fetch: () => fetchedAgain(url, { cors: true, raw: true }) },
		);
	}
	built.light = t ?? undefined;
	// (On the card now: the page's picture of it let go of - 16 MB of a
	// phone's page through the game's start, kept a minute. Fetched again
	// for the next card, from the browser's own store as a rule.)
	if (built.light) {
		letGoOfLight(url);
	}
	return built.light;
};

// The crowd's pictures (the people rendered in Blender: see
// bowlFanModels.ts), asked for.
const sheetsAsked = (sheet: FanSheet): readonly Fetched[] => {
	if (sheetImgs?.of !== sheet) {
		letGoOfSheets();
		sheetImgs = {
			of: sheet,
			at: performance.now(),
			pics: [0, 1, 2].map((k) =>
				fetchSource(
					`/img/arena/${SHEET_FILES.get(sheet)}-${k}.webp?v=${sheet.version}`,
					{ raw: true },
				),
			),
		};
	}
	sheetsUsed();
	return sheetImgs.pics;
};
// And on the card, once all three are in - numbers, not a picture's colors, so
// as they are.
const sheetsOf = (c: Card, sheet: FanSheet): WebGLTexture | undefined => {
	const asked = sheetsAsked(sheet);
	const [w, h] = sheet.size;
	const pics: PicSource[] = [];
	for (const img of asked) {
		const pic = img.pic;
		const size = pic && sourceSize(pic);
		if (!pic || size!.w !== w || size!.h !== h) {
			return undefined;
		}
		pics.push(pic);
	}
	const { gl } = c;
	const t = gl.createTexture();
	gl.activeTexture(gl.TEXTURE6);
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, t);
	gl.texParameteri(gl.TEXTURE_2D_ARRAY, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D_ARRAY, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D_ARRAY, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D_ARRAY, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	gl.texStorage3D(gl.TEXTURE_2D_ARRAY, 1, gl.RGB8, w, h, pics.length);
	gl.pixelStorei(gl.UNPACK_COLORSPACE_CONVERSION_WEBGL, gl.NONE);
	pics.forEach((img, k) => {
		gl.texSubImage3D(
			gl.TEXTURE_2D_ARRAY,
			0,
			0,
			0,
			k,
			w,
			h,
			1,
			gl.RGB,
			gl.UNSIGNED_BYTE,
			img,
		);
	});
	gl.pixelStorei(
		gl.UNPACK_COLORSPACE_CONVERSION_WEBGL,
		gl.BROWSER_DEFAULT_WEBGL,
	);
	return t ?? undefined;
};

// Every fan put together in every way he is, in his own colors, on the
// card (FANBAKE) - once his crowd's pictures are in, and again for each
// crowd; the pictures they are made from let go of after. Undefined till
// then, or if it can't be done here.
const bakedOf = (
	c: Card,
	pool: FanPool,
	wanted: FanSheet,
	back: boolean,
): WebGLTexture | undefined => {
	// (Put together already: again only from finer pictures than it was -
	// drawn as it is till those are in.)
	const had = c.bakedFor === pool ? c.baked : undefined;
	const fine = had && (c.bakedOf === wanted || wanted === FAN_SHEET_SMALL);
	if (fine && (c.bakedBack || !back)) {
		return had;
	}
	const sheet = fine ? c.bakedOf! : wanted;
	const { gl } = c;
	const { fanBake, fans3d, bakeVao } = c.works;
	if (!fanBake || !fans3d || !bakeVao || !pool.palette || c.bakeFails) {
		return had;
	}
	const sheets = sheetsOf(c, sheet);
	if (!sheets) {
		return had;
	}
	const lay = bakeLayout(pool.n, sheet, back);
	// (His colors.)
	gl.activeTexture(gl.TEXTURE7);
	gl.bindTexture(gl.TEXTURE_2D, c.pal);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA8,
		FAN_PALETTE_W,
		pool.n,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		pool.palette,
	);
	// (The picture they go in, as big as they take - kept as people see
	// light, finest in the dark.)
	gl.activeTexture(gl.TEXTURE6);
	const size = `${lay.w}x${lay.h}`;
	if (!c.baked || c.bakedSize !== size) {
		if (c.baked) {
			gl.deleteTexture(c.baked);
		}
		const t = gl.createTexture();
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.texStorage2D(gl.TEXTURE_2D, lay.levels, gl.SRGB8_ALPHA8, lay.w, lay.h);
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		c.baked = t ?? undefined;
		c.bakedSize = size;
	}
	if (!c.baked) {
		c.bakeFails = true;
		return undefined;
	}
	gl.bindTexture(gl.TEXTURE_2D, null);
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, sheets);
	const blocks = lay.blocks.flatMap((b) => [b.x, b.y, b.bw, b.bh]);
	const blockCols = lay.blocks.flatMap((b) => [b.cols, lay.gap]);
	// (Drawn into it, whatever the card was drawing into put back after.)
	const was = {
		draw: gl.getParameter(gl.DRAW_FRAMEBUFFER_BINDING) as WebGLFramebuffer,
		read: gl.getParameter(gl.READ_FRAMEBUFFER_BINDING) as WebGLFramebuffer,
		scissor: gl.isEnabled(gl.SCISSOR_TEST),
	};
	const fb = gl.createFramebuffer();
	gl.bindFramebuffer(gl.FRAMEBUFFER, fb);
	gl.framebufferTexture2D(
		gl.FRAMEBUFFER,
		gl.COLOR_ATTACHMENT0,
		gl.TEXTURE_2D,
		c.baked,
		0,
	);
	const ok =
		gl.checkFramebufferStatus(gl.FRAMEBUFFER) === gl.FRAMEBUFFER_COMPLETE;
	if (ok) {
		gl.viewport(0, 0, lay.w, lay.h);
		gl.disable(gl.SCISSOR_TEST);
		gl.disable(gl.DEPTH_TEST);
		gl.disable(gl.BLEND);
		gl.disable(gl.CULL_FACE);
		gl.clearColor(0, 0, 0, 0);
		gl.clear(gl.COLOR_BUFFER_BIT);
		gl.useProgram(fanBake.p);
		gl.uniform1i(fanBake.u("uN"), pool.n);
		gl.uniform4fv(
			fanBake.u("uCellPx"),
			sheet.cells.flatMap((c) => [c.x, c.top, c.wPx, c.hPx]),
		);
		gl.uniform4fv(
			fanBake.u("uCellFt"),
			sheet.cells.flatMap((c) => [c.under, c.left, c.w, c.h]),
		);
		gl.uniform1fv(
			fanBake.u("uCellCols"),
			sheet.cells.map((c) => c.cols),
		);
		gl.uniform1f(fanBake.u("uGap"), sheet.gap);
		gl.uniform2f(fanBake.u("uSheet"), sheet.size[0], sheet.size[1]);
		gl.uniform4fv(fanBake.u("uBlock"), blocks);
		gl.uniform2fv(fanBake.u("uBlockCols"), blockCols);
		gl.uniform2f(fanBake.u("uBaked"), lay.w, lay.h);
		gl.bindVertexArray(bakeVao);
		gl.drawElementsInstanced(
			gl.TRIANGLES,
			6,
			gl.UNSIGNED_SHORT,
			0,
			pool.n * lay.blocks.length,
		);
	}
	gl.bindFramebuffer(gl.DRAW_FRAMEBUFFER, was.draw);
	gl.bindFramebuffer(gl.READ_FRAMEBUFFER, was.read);
	if (was.scissor) {
		gl.enable(gl.SCISSOR_TEST);
	}
	gl.deleteFramebuffer(fb);
	// (The pictures they were made from, let go of till the next crowd.)
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, null);
	gl.deleteTexture(sheets);
	if (!ok) {
		c.bakeFails = true;
		return undefined;
	}
	gl.bindTexture(gl.TEXTURE_2D, c.baked);
	gl.generateMipmap(gl.TEXTURE_2D);
	// (Where each is in it, to draw them from it: told as they are drawn.)
	c.bakedLay = { blocks, cols: blockCols, w: lay.w, h: lay.h };
	c.works.fansFor = undefined;
	c.bakedFor = pool;
	c.bakedOf = sheet;
	c.bakedBack = back;
	// (The last crowd of the game's start put together: the pictures they
	// are put together from let go of on the page too - 16 MB of a phone's
	// page, kept a minute. Kept, though, while the crowd's faces are still
	// to come: the building put up again with them, this put together
	// again - see FanPool.last.)
	if (pool.last) {
		letGoOfSheets();
	}
	return c.baked;
};

// THE GAMES ON EACH CARD, each in its building: made the first time it is
// drawn there, the last one it was in let go of.
const worksOn = new WeakMap<WebGL2RenderingContext, Works | null>();
const inBowls = new PerGame<Card | null>();
const cardIn = (
	gl: WebGL2RenderingContext,
	canvas: PicCanvas,
	bowl: Bowl,
	// (Its programs waited for, if they are still being made.)
	now = false,
): Card | undefined => {
	let c = inBowls.get(gl);
	if (c === undefined || (c && c.bowl !== bowl)) {
		let w = worksOn.get(gl);
		try {
			if (w === undefined) {
				w = worksOnto(gl, canvas, now);
				if (w === undefined) {
					return undefined;
				}
				worksOn.set(gl, w);
			}
			const next = w && gameIn(w, bowl);
			if (c) {
				doneWith(gl, c.on);
				w?.built.done(gl, c.bowl);
			}
			c = next;
		} catch {
			worksOn.set(gl, w ?? null);
			c = null;
		}
		inBowls.set(gl, c);
	}
	return c && !c.works.lost ? c : undefined;
};
// The bowl's own card, for today's drawing (`game`: whose - see drawBowl).
const cardFor = (bowl: Bowl, game: object): Card | undefined => {
	if (card === undefined) {
		try {
			card = start();
		} catch {
			card = null;
		}
	}
	if (!card) {
		return undefined;
	}
	turnOn(card.gl, game);
	return cardIn(card.gl, card.canvas, bowl, true);
};

export type BowlStand = {
	up: number;
	wave: boolean;
	clap?: boolean;
	still?: boolean;
};
export type BowlLook = {
	gardenRed?: boolean;
	crowd: SeatedCrowd;
	// The seats' own color (see ArenaSpec.stands); and the home team's,
	// for what in the building is in it (the "trim").
	seatColor: string;
	// (And its second, where it has one: see ArenaSpec.stands.)
	seatDark?: string;
	// (And its third.)
	seatThird?: string;
	// (And its upper deck's.)
	seatUpper?: string;
	// (And its fourth and fifth.)
	seatFourth?: string;
	seatFifth?: string;
	// (And its benches', where it has its own: see ArenaSpec.stands.)
	benchColor?: string;
	// (And its seats' shells': see ArenaSpec.stands.)
	seatShell?: string;
	trimColor?: string;
	// How full it is now (see seatsAt).
	full: number;
	// The crowd along the side, and behind each basket.
	stands: [BowlStand, BowlStand, BowlStand];
	// Each of those and the visitors' fans now and a moment ago, and the
	// wall clock (ms): each fan at his own pace (see FAN_POSE).
	lag: Float32Array;
	now: number;
	// Whoever is this near (feet) the seat the camera is in is not in the
	// crowd's picture: he is there himself (see nearRowPeople.ts).
	round?: number;
	wall: PicCanvas;
	ribbon: PicCanvas;
	// The score along the middle of the lower ribbon, this many feet of it
	// (its picture made only when it is in sight).
	score?: { pic: () => PicCanvas; ft: number };
	// What is on the banners in the rafters (see arena.ts paintBanners).
	banners?: BannerSheet;
};

// Whether a flat piece of the bowl is out of sight through `m` (see
// bowlMatrix): all of it off past one edge of the picture, or behind the
// camera.
export const outOfSight = (
	m: Float32Array,
	corners: readonly (readonly [number, number, number])[],
): boolean => {
	const clip = corners.map(([x, y, z]) => [
		m[0]! * x + m[4]! * y + m[8]! * z + m[12]!,
		m[1]! * x + m[5]! * y + m[9]! * z + m[13]!,
		m[2]! * x + m[6]! * y + m[10]! * z + m[14]!,
		m[3]! * x + m[7]! * y + m[11]! * z + m[15]!,
	]);
	return [0, 1, 2].some((k) =>
		[1, -1].some((sign) => clip.every((q) => sign * q[k]! > q[3]!)),
	);
};
// Where the score goes on the lower ribbon, `ft` feet of it, across from
// the benches.
export const scoreCorners = (
	bowl: Bowl,
	ft: number,
): [number, number, number][] => {
	const a = bowl.anchors;
	const y = a.y0 - a.balcony + 0.08;
	const x0 = COURT_W / 2 - ft / 2;
	const x1 = COURT_W / 2 + ft / 2;
	return [
		[x0, y, a.ribbon1Bottom],
		[x1, y, a.ribbon1Bottom],
		[x1, y, a.ribbon1Top],
		[x0, y, a.ribbon1Top],
	];
};

const quad = (
	c: Card,
	m: Float32Array,
	corners: [number, number, number][],
	pic: PicCanvas | (() => PicCanvas),
	slot: Slot,
) => {
	const { gl } = c;
	// (Out of sight: nothing sent to the card for it.)
	if (outOfSight(m, corners)) {
		return;
	}
	const uv = [
		[0, 1],
		[1, 1],
		[1, 0],
		[0, 0],
	];
	const data = new Float32Array(20);
	corners.forEach((p, i) => data.set([...p, ...uv[i]!], i * 5));
	gl.bindBuffer(gl.ARRAY_BUFFER, c.works.cardBuf);
	gl.bufferSubData(gl.ARRAY_BUFFER, 0, data);
	gl.activeTexture(gl.TEXTURE4);
	upload(gl, slot, typeof pic === "function" ? pic() : pic);
	gl.drawElements(gl.TRIANGLES, 6, gl.UNSIGNED_SHORT, 0);
};

// THE BANNERS ON THE CARD: the cloth's programs, each shape's each way one
// hangs ready to be drawn (its points, then a run of the places of those
// hung that way, HUNG_MOST of them) - the pole and cables the same.
type BannersOn = {
	model: Banners;
	cloth: Prog;
	rod: Prog;
	// Each shape's, each variant's (its place in the run of places first).
	shapes: {
		model: BannerModel;
		first: number;
		clothVaos: WebGLVertexArrayObject[];
		rodVaos: WebGLVertexArrayObject[];
	}[];
	places: WebGLBuffer;
	// Each banner's place (x, y, z, size; turn, cell), by the way it hangs.
	data: Float32Array;
};
const PLACE = 6;
const bannersOn = (c: Works): BannersOn | null | undefined => {
	if (c.banners !== undefined) {
		return c.banners;
	}
	const model = bannersModel();
	if (!model) {
		return undefined;
	}
	const { gl } = c;
	const progs = programsOf(gl);
	const [cloth, rod] = [progs.cloth(c.now), progs.rod(c.now)];
	if (cloth === null || rod === null) {
		c.banners = null;
		return null;
	}
	if (!cloth || !rod) {
		return undefined;
	}
	// (Made in the middle of the bowl's drawing, the pictures' array still
	// bound: let go of first, or the index lists made here go into it in
	// place of its own, and the score on the ribbon is drawn from the rods'
	// - a smear from the ribbon down to the floor's corner.)
	gl.bindVertexArray(null);
	const slots = model.shapes.reduce((n, m) => n + m.variants, 0);
	const data = new Float32Array(slots * HUNG_MOST * PLACE);
	const places = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, places);
	gl.bufferData(gl.ARRAY_BUFFER, data.byteLength, gl.DYNAMIC_DRAW);
	const placed = (prog: Prog, slot: number) => {
		const at = slot * HUNG_MOST * PLACE * 4;
		attrib(gl, prog, "aAt", places, 4, gl.FLOAT, false, PLACE * 4, at, 1);
		attrib(
			gl,
			prog,
			"aTurn",
			places,
			2,
			gl.FLOAT,
			false,
			PLACE * 4,
			at + 16,
			1,
		);
	};
	let first = 0;
	const shapes = model.shapes.map((sm) => {
		const clothBuf = bufferOn(gl, sm.cloth);
		const clothIdx = bufferOn(gl, sm.clothIndex, gl.ELEMENT_ARRAY_BUFFER);
		const rodBuf = bufferOn(gl, sm.hard);
		const rodIdx = bufferOn(gl, sm.hardIndex, gl.ELEMENT_ARRAY_BUFFER);
		const clothVaos: WebGLVertexArrayObject[] = [];
		const rodVaos: WebGLVertexArrayObject[] = [];
		for (let v = 0; v < sm.variants; v++) {
			const at = v * sm.points * CLOTH_STRIDE;
			const cv = gl.createVertexArray();
			gl.bindVertexArray(cv);
			attrib(gl, cloth, "aPos", clothBuf, 3, gl.FLOAT, false, CLOTH_STRIDE, at);
			attrib(
				gl,
				cloth,
				"aNor",
				clothBuf,
				3,
				gl.BYTE,
				true,
				CLOTH_STRIDE,
				at + 12,
			);
			attrib(
				gl,
				cloth,
				"aAo",
				clothBuf,
				1,
				gl.UNSIGNED_BYTE,
				true,
				CLOTH_STRIDE,
				at + 15,
			);
			attrib(
				gl,
				cloth,
				"aUv",
				clothBuf,
				2,
				gl.UNSIGNED_SHORT,
				true,
				CLOTH_STRIDE,
				at + 16,
			);
			placed(cloth, first + v);
			gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, clothIdx);
			clothVaos.push(cv);
			const rv = gl.createVertexArray();
			gl.bindVertexArray(rv);
			attrib(gl, rod, "aPos", rodBuf, 3, gl.FLOAT, false, HARD_STRIDE, 0);
			attrib(gl, rod, "aCore", rodBuf, 3, gl.FLOAT, false, HARD_STRIDE, 12);
			attrib(gl, rod, "aNor", rodBuf, 3, gl.BYTE, true, HARD_STRIDE, 24);
			attrib(
				gl,
				rod,
				"aUp",
				rodBuf,
				1,
				gl.UNSIGNED_BYTE,
				true,
				HARD_STRIDE,
				27,
			);
			placed(rod, first + v);
			gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, rodIdx);
			rodVaos.push(rv);
		}
		const out = { model: sm, first, clothVaos, rodVaos };
		first += sm.variants;
		return out;
	});
	gl.bindVertexArray(null);
	for (const p of [cloth, rod]) {
		gl.useProgram(p.p);
		gl.uniform1i(p.u("uTone"), 0);
	}
	gl.useProgram(cloth.p);
	gl.uniform1i(cloth.u("uPic"), 4);
	c.banners = { model, cloth, rod, shapes, places, data };
	return c.banners;
};

// The runs the banners hang along, from the pipe under the roof's steel
// (bowl.py's batten) over the far side's upper deck, then over the ends' -
// or, in a building that hangs them over an end, over that one first
// (see hangBanners) - each facing the floor.
const bannerRuns = (a: BowlAnchors, key: Bowl["key"]): BannerRun[] => {
	const z = a.catwalk + 10;
	const back = a.bannersBack || a.balcony + 18;
	const midY = (a.y0 + a.y1) / 2;
	const along = Math.max(30, (a.y1 - a.y0) * 0.7);
	// (Across the building at x, facing the floor's middle.)
	const across = (x: number, z: number, aside = 0): BannerRun => {
		const side = x < COURT_W / 2 ? -1 : 1;
		return {
			x,
			y: midY + aside,
			z,
			dx: 0,
			dy: side,
			length: a.bannersLong,
			yaw: (side * Math.PI) / 2,
			round: a.bannersRound,
		};
	};
	return [
		// Williams Arena player panels above the student end. The baked
		// wall is x=182 and the last tread is at 49.5 ft (barn.py).
		...(key === "barn"
			? [{ ...across(181, 70), length: 96, numbersOnly: true }]
			: []),
		...(a.bannersEnd
			? [
					{
						...across(a.bannersEnd, a.bannersEndZ || z, a.bannersAside),
						titles: !!(a.bannersNext || a.bannersZ),
					},
				]
			: []),
		...(a.bannersNext
			? [
					across(
						a.bannersNext,
						a.bannersNextZ || a.bannersEndZ || z,
						-a.bannersAside,
					),
				]
			: []),
		// (Curved round one end: round the other too.)
		...(a.bannersRound
			? [across(COURT_W - a.bannersEnd, a.bannersEndZ || z)]
			: []),
		{
			x: COURT_W / 2,
			y: a.y0 - back,
			z: a.bannersZ || z,
			dx: 1,
			dy: 0,
			length: a.bannersFar || 150,
			yaw: 0,
			titles: !!a.bannersNear,
		},
		...(a.bannersNear
			? [
					{
						x: COURT_W / 2,
						y: a.y1 + back,
						z: a.bannersZ || z,
						dx: -1,
						dy: 0,
						length: a.bannersFar || 150,
						yaw: Math.PI,
					},
				]
			: []),
		{
			x: a.x0 - back,
			y: midY,
			z,
			dx: 0,
			dy: -1,
			length: along,
			yaw: -Math.PI / 2,
		},
		{
			x: a.x1 + back,
			y: midY,
			z,
			dx: 0,
			dy: 1,
			length: along,
			yaw: Math.PI / 2,
		},
	];
};

// The banners hung in the rafters (see bannerRuns), as many as there are
// faces painted for (`sheet`), each in its shape.
const bannersDraw = (
	c: Card,
	m: Float32Array,
	cam: Camera,
	sheet: BannerSheet,
	W: number,
	H: number,
) => {
	const b = bannersOn(c.works);
	if (!b) {
		return;
	}
	const { gl } = c;
	const a = c.bowl.anchors;
	const kinds = sheet.banners.map(
		(x) =>
			b.shapes.find((s) => s.model.shape === x.shape) ??
			b.shapes.find((s) => s.model.shape === "notch") ??
			b.shapes[0]!,
	);
	const hung = hangBanners(
		kinds.map((k, i) => ({
			w: k.model.w * sheet.banners[i]!.scale,
			variants: k.model.variants,
			number: sheet.banners[i]!.number,
			mount: sheet.banners[i]!.mount,
		})),
		bannerRuns(a, c.bowl.key),
	);
	const counts = new Array<number>(b.data.length / (HUNG_MOST * PLACE)).fill(0);
	let shown = 0;
	hung.forEach((h, i) => {
		const k = kinds[i]!;
		const s = h.scale * sheet.banners[i]!.scale;
		h.z += h.scale * sheet.banners[i]!.rise;
		const half = s * (k.model.w / 2 + 0.6);
		const cos = Math.cos(h.yaw);
		const sin = Math.sin(h.yaw);
		// (Not from behind it, out past its pipe: it would hang in the way of
		// the floor.)
		if ((cam.pos.y - h.y) * cos < (cam.pos.x - h.x) * sin) {
			return;
		}
		if (
			outOfSight(m, [
				[h.x - cos * half, h.y - sin * half, h.z + 12],
				[h.x + cos * half, h.y + sin * half, h.z + 12],
				[h.x + cos * half, h.y + sin * half, h.z - s * k.model.h],
				[h.x - cos * half, h.y - sin * half, h.z - s * k.model.h],
			])
		) {
			return;
		}
		const slot = k.first + h.variant;
		const n = counts[slot]!++;
		if (n < HUNG_MOST) {
			b.data.set([h.x, h.y, h.z, s, h.yaw, i], (slot * HUNG_MOST + n) * PLACE);
			shown++;
		}
	});
	if (shown === 0) {
		return;
	}
	gl.bindBuffer(gl.ARRAY_BUFFER, b.places);
	gl.bufferSubData(gl.ARRAY_BUFFER, 0, b.data);
	// The cloth, its face from the sheet.
	gl.useProgram(b.cloth.p);
	gl.uniformMatrix4fv(b.cloth.u("uM"), false, m);
	gl.activeTexture(gl.TEXTURE4);
	upload(gl, c.slots.banners, sheet.pic);
	gl.uniform4f(
		b.cloth.u("uSheet"),
		sheet.cols,
		sheet.cellW,
		sheet.cellH,
		BANNER_GUTTER,
	);
	gl.uniform2f(b.cloth.u("uSheetPx"), sheet.pic.width, sheet.pic.height);
	gl.uniform1f(b.cloth.u("uGain"), BANNER_LIGHT);
	gl.uniform3f(b.cloth.u("uFrom"), ...BANNER_FROM);
	gl.uniform3f(b.cloth.u("uEye"), cam.pos.x, cam.pos.y, cam.pos.z);
	for (const k of b.shapes) {
		const aspect = k.model.h / k.model.w;
		gl.uniform2f(b.cloth.u("uFace"), 100 * sheet.px, 100 * aspect * sheet.px);
		for (let v = 0; v < k.model.variants; v++) {
			const n = Math.min(HUNG_MOST, counts[k.first + v]!);
			if (n > 0) {
				gl.bindVertexArray(k.clothVaos[v]!);
				gl.drawElementsInstanced(
					gl.TRIANGLES,
					k.model.clothIndex.length,
					gl.UNSIGNED_SHORT,
					0,
					n,
				);
			}
		}
	}
	// The pole and the cables, over what is behind them where they are
	// thinner than a pixel.
	gl.useProgram(b.rod.p);
	gl.uniformMatrix4fv(b.rod.u("uM"), false, m);
	gl.uniform1f(
		b.rod.u("uTop"),
		bannerCableTop(a.roof, hung.reduce((z, h) => Math.max(z, h.z), 0)),
	);
	gl.uniform2f(b.rod.u("uView"), W, H);
	gl.uniform3f(b.rod.u("uRight"), cam.right.x, cam.right.y, cam.right.z);
	gl.uniform1f(b.rod.u("uGain"), BANNER_LIGHT);
	gl.uniform3f(b.rod.u("uFrom"), ...BANNER_FROM);
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	for (const k of b.shapes) {
		for (let v = 0; v < k.model.variants; v++) {
			const n = Math.min(HUNG_MOST, counts[k.first + v]!);
			if (n > 0) {
				gl.bindVertexArray(k.rodVaos[v]!);
				gl.drawElementsInstanced(
					gl.TRIANGLES,
					k.model.hardIndex.length,
					gl.UNSIGNED_SHORT,
					0,
					n,
				);
			}
		}
	}
	gl.disable(gl.BLEND);
};

// Draws the bowl into the game's picture (all of it: it goes first) - false
// if it can't be, yet or at all.
export const drawBowl = (
	ctx: PicPen,
	cam: Camera,
	bowl: Bowl,
	look: BowlLook,
): boolean => {
	const c = cardFor(bowl, ctx.canvas);
	if (!c) {
		return false;
	}
	const { canvas } = c.works;
	const tone = toneOf(c.works);
	if (!tone) {
		return false;
	}
	const W = ctx.canvas.width;
	const H = ctx.canvas.height;
	if (canvas.width !== W || canvas.height !== H) {
		canvas.width = W;
		canvas.height = H;
	}
	paint(c, tone, cam, bowl, look, W, H);
	ctx.drawImage(canvas, 0, 0);
	return true;
};

// (Nothing kept of a card let go of: a closed card's canvas can be kept a
// while by what still points at it.)
export const bowlOffCard = (gl: WebGL2RenderingContext) => {
	worksOn.delete(gl);
	programsOn.delete(gl);
};

// THE BOWL ON THE CARD THE WHOLE GAME IS DRAWN ON (see gpu/scene.ts), first,
// into the picture `W` x `H` - false if it can't be yet.
//
// Whether the bowl last drawn on this card was without its lightmap, or
// its fans put together, still to come in (for its first frames to wait
// for them under black: see Court3D.tsx warming).
export const bowlComing = (gl: WebGL2RenderingContext): boolean =>
	!!inBowls.get(gl)?.coming;
export const paintBowlOn = (
	gl: WebGL2RenderingContext,
	cam: Camera,
	bowl: Bowl,
	look: BowlLook,
	W: number,
	H: number,
): boolean => {
	const c = cardIn(gl, gl.canvas as PicCanvas, bowl);
	if (!c) {
		return false;
	}
	const tone = toneOf(c.works);
	if (!tone) {
		return false;
	}
	// (What was on the units the fans take, put back after: the men's numbers
	// stay on theirs from their rows to their bodies - see gpu/men.ts
	// MAN_BONES_UNIT.)
	unitsKept(gl, () => {
		paint(c, tone, cam, bowl, look, W, H);
	});
	return true;
};
const unitsKept = (gl: WebGL2RenderingContext, go: () => void) => {
	const was = gl.getParameter(gl.ACTIVE_TEXTURE) as number;
	const kept = KEPT_UNITS.map((unit) => {
		gl.activeTexture(gl.TEXTURE0 + unit);
		return [
			gl.getParameter(gl.TEXTURE_BINDING_2D) as WebGLTexture | null,
			gl.getParameter(gl.TEXTURE_BINDING_2D_ARRAY) as WebGLTexture | null,
		] as const;
	});
	go();
	KEPT_UNITS.forEach((unit, k) => {
		gl.activeTexture(gl.TEXTURE0 + unit);
		gl.bindTexture(gl.TEXTURE_2D, kept[k]![0]);
		gl.bindTexture(gl.TEXTURE_2D_ARRAY, kept[k]![1]);
	});
	gl.activeTexture(was);
};
// (The fans' own: their picture, or the sheets it is made from, on 6, their
// colors on 7.)
const KEPT_UNITS = [6, 7] as const;

// A BUILDING READY BEFORE ITS GAME IS: its pictures - the light baked on it, its
// crowd's - asked for as soon as it is known which it is (`bowlPicturesAhead`);
// then, with a card for it and nothing to draw there yet, all of it put there,
// its crowd put together with it. Whether that is all: asked again till it is.
// (In the game's first frames till 2026-12-31, each waiting on the last.)
export const bowlPicturesAhead = (bowl: Bowl) => {
	if (bowl.lm) {
		lightAsked(bowl);
	}
	sheetsAsked(sheetWanted());
};
export const bowlReadyAhead = (
	gl: WebGL2RenderingContext,
	bowl: Bowl,
	pool: FanPool,
): boolean => {
	const c = cardIn(gl, gl.canvas as PicCanvas, bowl);
	if (!c || !toneOf(c.works)) {
		return false;
	}
	let ready = true;
	unitsKept(gl, () => {
		ready = !c.bowl.lm || !!lightOf(c);
		const drawable =
			!!pool.palette && !paintedFansForced() && c.works.people() !== false;
		if (drawable && !c.bakeFails) {
			ready =
				!!c.works.people() && !!bakedOf(c, pool, sheetWanted(), false) && ready;
		}
	});
	return ready;
};

// Whether the camera sees the near side's stands (past the near sideline's
// front of them): from anywhere in front of them, or from over them looking
// back at them - not from up in them looking out over the floor, where they
// would be all round it and in its way. (Sat in one of them, they are what
// he would see.)
export const nearShown = (cam: Camera, bowl: Bowl) =>
	nearIn(cam, bowl.anchors.y1);
export const nearIn = (cam: Camera, y1: number) =>
	cam.seat !== undefined || cam.pos.y < y1 + 0.5 || cam.fwd.y > -0.25;

// What of the bowl to draw, in runs (where from, how many): of its opaque
// indices, of the fans in its seats, of the seats (each run of them with the
// sides of a seat that show there: see bowlSeats.ts, on a picture `W` across)
// - the pieces of it in sight, the near side's left out if `away` (see
// nearShown), a low roof if the camera is `over` it (see bowlData.ts
// overCeiling).
const runsOf = (
	bowl: Bowl,
	m: Float32Array,
	away: boolean,
	over: boolean,
	parts: SeatParts,
	cam: Camera,
	W: number,
) => {
	const tris: number[] = [];
	const fans: number[] = [];
	const seats: SeatRun[] = [];
	const add = (runs: number[], at: number, n: number) => {
		const k = runs.length;
		if (n === 0) {
			return;
		}
		if (k > 0 && runs[k - 2]! + runs[k - 1]! === at) {
			runs[k - 1]! += n;
		} else {
			runs.push(at, n);
		}
	};
	const under = cam.pos.z < bowl.anchors.catwalk;
	for (const ch of bowl.chunks) {
		// (A low roof is over a camera under it, in nobody's way.)
		const out = ch.roof ? over || (away && ch.near && !under) : away && ch.near;
		if (out || !boxInSight(m, ch.box)) {
			continue;
		}
		add(tris, ...ch.tri);
		const [at, n] = ch.seat;
		if (n > 0 && boxInSight(m, ch.seatBox)) {
			add(fans, at, n);
			seatsAlong(parts, seats, at, n, seatDrawn(parts, bowl, at, n, cam, W));
		}
	}
	return { tris, fans, seats };
};

// (How the light goes over the near side's front rows - none of it anywhere
// else: see nearRows.ts rowsLight.)
const rowsLit = (
	gl: WebGL2RenderingContext,
	prog: Prog,
	bowl: Bowl,
	rows: Pick<RowsLight, "from" | "to"> | undefined,
) => {
	gl.uniform4fv(prog.u("uDim"), rowDim(bowl.anchors));
	gl.uniform1f(prog.u("uDimSide"), bowl.anchors.sideRound);
	gl.uniform2f(prog.u("uDimOver"), rows?.from ?? 1e5, rows?.to ?? 2e5);
};

// (Sat in it, nothing darker than this: see standsLight.ts LEAST_GLSL.)
const NO_LEAST = [0, 0] as const;
const leastFor = (bowl: Bowl, cam: Camera) =>
	cam.seat ? leastSeen(bowl) : NO_LEAST;

// The program its seats are drawn with, told how they are here, their model
// ready - and the one its shell is, and its light if it is in.
const seatsOn = (
	c: Card,
	bowl: Bowl,
	look: BowlLook,
	m: Float32Array,
	cam: Camera,
	rows?: Pick<RowsLight, "from" | "to">,
) => {
	const { gl, works } = c;
	gl.useProgram(works.seats.p);
	gl.uniformMatrix4fv(works.seats.u("uM"), false, m);
	gl.uniform1f(works.seats.u("uUnit"), bowl.unit);
	gl.uniform3fv(works.seats.u("uHouse"), houseTold(bowl));
	gl.uniform2fv(works.seats.u("uLeast"), leastFor(bowl, cam));
	rowsLit(gl, works.seats, bowl, rows);
	gl.uniform3fv(works.seats.u("uSeat"), seatSeen(look.seatColor));
	gl.uniform3fv(
		works.seats.u("uSeatDark"),
		seatSeen(look.seatDark ?? look.seatColor),
	);
	gl.uniform3fv(
		works.seats.u("uSeatThird"),
		seatSeen(look.seatThird ?? look.seatColor),
	);
	gl.uniform3fv(
		works.seats.u("uSeatUpper"),
		seatSeen(look.seatUpper ?? look.seatColor),
	);
	gl.uniform3fv(
		works.seats.u("uSeatFourth"),
		seatSeen(look.seatFourth ?? look.seatColor),
	);
	gl.uniform3fv(
		works.seats.u("uSeatFifth"),
		seatSeen(look.seatFifth ?? look.seatColor),
	);
	gl.uniform3fv(
		works.seats.u("uBench"),
		seatSeen(look.benchColor ?? look.seatColor),
	);
	gl.uniform4fv(works.seats.u("uShell"), [
		...seatSeen(look.seatShell ?? look.seatColor),
		look.seatShell && bowl.seatModel ? 1 : 0,
	]);
};
const shellOn = (
	c: Card,
	bowl: Bowl,
	look: BowlLook,
	m: Float32Array,
	cam: Camera,
	rows?: Pick<RowsLight, "from" | "to">,
) => {
	const { gl, works, built } = c;
	gl.useProgram(works.shell.p);
	shellColors(works, bowl);
	gl.uniformMatrix4fv(works.shell.u("uM"), false, m);
	gl.uniform1f(works.shell.u("uUnit"), bowl.unit);
	gl.uniform3fv(works.shell.u("uHouse"), houseTold(bowl));
	gl.uniform2fv(works.shell.u("uLeast"), leastFor(bowl, cam));
	rowsLit(gl, works.shell, bowl, rows);
	gl.uniform1f(
		works.shell.u("uRound"),
		bowl.anchors.ribbonRound ? bowl.anchors.ribbonRound / RIBBON_PIC_FT : 1,
	);
	gl.uniform1i(works.shell.u("uGardenRed"), look.gardenRed ? 1 : 0);
	gl.uniform1i(works.shell.u("uClear"), 0);
	gl.uniform3fv(
		works.shell.u(`uAlbedo[${TRIM}]`),
		linear(look.trimColor ?? ALBEDO.trim!),
	);
	gl.activeTexture(gl.TEXTURE1);
	upload(gl, c.slots.wall, look.wall);
	gl.activeTexture(gl.TEXTURE2);
	upload(gl, c.slots.ribbon, look.ribbon);
	const light = lightOf(c);
	gl.activeTexture(gl.TEXTURE5);
	gl.bindTexture(gl.TEXTURE_2D, light ?? c.slots.score.tex);
	gl.uniform1f(works.shell.u("uLmOn"), light ? 1 : 0);
	gl.bindVertexArray(built.shellVao);
	return light;
};

const SEATS_DARKER = 2.8;
// THE FRONT ROWS OF THE NEAR SIDE, for a camera up in it looking out over
// them (see nearRows.ts): the first `rows` of them, the building and its
// seats, drawn after the floor is, over it, by the frame's own camera `m` -
// once the bowl itself has been, this frame. Those in the seats are
// gpu/courtsidePeople.ts's to draw. (It leaves the card's units as it used
// them: see gpu/men.ts menUnknown.)
export const nearRowsOn = (
	gl: WebGL2RenderingContext,
	cam: Camera,
	bowl: Bowl,
	look: BowlLook,
	m: Float32Array,
	rows: number,
	W: number,
) => {
	const c = inBowls.get(gl);
	const tone = c && toneOf(c.works);
	if (!c || c.bowl !== bowl || !tone || rows < 1) {
		return;
	}
	const { built } = c;
	const mine = bowl.chunks.filter(
		(ch) => ch.rows && boxInSight(m, ch.rows.box[rows - 1]!),
	);
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_3D, tone);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(true);
	gl.disable(gl.BLEND);
	gl.disable(gl.CULL_FACE);
	const light = rowsLight(bowl.rows, rows);
	// (Their seats under them, and behind them, a row further into the dark.)
	seatsOn(c, bowl, look, m, cam, {
		from: light.from - SEATS_DARKER,
		to: light.to - SEATS_DARKER,
	});
	for (const ch of mine) {
		const n = ch.rows!.seat[rows - 1]!;
		if (n > 0) {
			const mix = seatDrawn(built.seatParts, bowl, ch.seat[0], n, cam, W);
			built.seatsFrom.bind(ch.seat[0]);
			gl.drawElementsInstanced(
				gl.TRIANGLES,
				mixOf(built.seatParts, mix),
				gl.UNSIGNED_SHORT,
				built.seatParts.at[mix]! * 2,
				n,
			);
		}
	}
	shellOn(c, bowl, look, m, cam, light);
	const wide = bowl.index instanceof Uint32Array;
	const type = wide ? gl.UNSIGNED_INT : gl.UNSIGNED_SHORT;
	for (const ch of mine) {
		const n = ch.rows!.tri[rows - 1]!;
		if (n > 0) {
			shellDrawn(gl, n, type, ch.tri[0] * (wide ? 4 : 2));
		}
	}
	shellDraws.draw(gl, type);
	gl.bindVertexArray(null);
};

// (The pictures of the people rendered in Blender not in yet, and asked for
// this long ago - or not coming at all.)
const SHEETS_LATE_MS = 2500;
const sheetsLate = (c: Card) =>
	!!c.bakeFails ||
	!sheetImgs ||
	performance.now() - sheetImgs.at > SHEETS_LATE_MS ||
	sheetImgs.pics.some((p) => p.failed);

// THE SHELL'S RUNS IN SIGHT, all of them asked for at once.
const shellDraws = new ManyDraws();
const shellDrawn = (
	gl: WebGL2RenderingContext,
	n: number,
	type: number,
	from: number,
) => {
	if (!shellDraws.add(n, from, 1)) {
		shellDraws.draw(gl, type);
		shellDraws.add(n, from, 1);
	}
};

// THE CROWD IN ITS SEATS: those in sight (`runs`: from so many of them on, so
// many), each stood up in his seat square to the camera - from the picture
// they are all put together in (`baked`), or painted.
const fansOn = (
	c: Card,
	fp: Prog,
	baked: WebGLTexture | undefined,
	m: Float32Array,
	cam: Camera,
	bowl: Bowl,
	look: BowlLook,
	runs: readonly number[],
) => {
	const { gl, works, built } = c;
	const { crowd } = look;
	gl.useProgram(fp.p);
	if (baked) {
		const lay = c.bakedLay;
		if (works.fansFor !== c && lay && c.bakedOf) {
			works.fansFor = c;
			const { cells } = c.bakedOf;
			gl.uniform4fv(
				fp.u("uCellPx"),
				cells.flatMap((c) => [c.x, c.top, c.wPx, c.hPx]),
			);
			gl.uniform4fv(
				fp.u("uCellFt"),
				cells.flatMap((c) => [c.under, c.left, c.w, c.h]),
			);
			gl.uniform4fv(fp.u("uBlock"), lay.blocks);
			gl.uniform2fv(fp.u("uBlockCols"), lay.cols);
			gl.uniform2f(fp.u("uBaked"), lay.w, lay.h);
			gl.uniform1i(fp.u("uBack"), c.bakedBack ? 1 : 0);
		}
		// (Their painted picture, sent over till they were put together,
		// let go of on the card - a phone's card kept it all game, never
		// drawn: sent over again if it is ever wanted again.)
		const { atlas } = c.slots;
		if (atlas.canvas) {
			gl.activeTexture(gl.TEXTURE3);
			gl.deleteTexture(atlas.tex);
			atlas.tex = texture2d(gl);
			atlas.canvas = undefined;
			c.painted = undefined;
		}
		// (And the page's own, painted till then, let go of too.)
		crowd.pool.letGoOfAtlas();
		gl.activeTexture(gl.TEXTURE6);
		gl.bindTexture(gl.TEXTURE_2D, baked);
		gl.activeTexture(gl.TEXTURE7);
		gl.bindTexture(gl.TEXTURE_2D, c.pal);
	} else {
		gl.activeTexture(gl.TEXTURE3);
		fansPainted(c, crowd.pool);
		gl.uniform1f(fp.u("uPool"), crowd.pool.n);
		gl.uniform2f(fp.u("uGrid"), crowd.pool.cols, crowd.pool.rows);
	}
	gl.uniformMatrix4fv(fp.u("uM"), false, m);
	gl.uniform1f(fp.u("uUnit"), bowl.unit);
	gl.uniform3fv(fp.u("uHouse"), houseTold(bowl));
	gl.uniform2fv(fp.u("uLeast"), leastFor(bowl, cam));
	const rl = Math.hypot(cam.right.x, cam.right.y) || 1;
	gl.uniform3f(fp.u("uRight"), cam.right.x / rl, cam.right.y / rl, 0);
	gl.uniform3f(fp.u("uUp"), cam.up.x, cam.up.y, cam.up.z);
	gl.uniform2f(fp.u("uEye"), cam.pos.x, cam.pos.y);
	gl.uniform1f(fp.u("uTaken"), takenAt(crowd, shareAt(crowd, look.full)));
	// (Those round the seat watched from are there themselves.)
	const { x, y, z } = cam.seat?.at ?? cam.pos;
	gl.uniform4f(fp.u("uRound"), x, y, z, cam.seat ? (look.round ?? IN_SEAT) : 0);
	gl.uniform4fv(fp.u("uStand"), look.lag);
	gl.uniform1f(fp.u("uNow"), (look.now / 1000) % 3600);
	const seated = baked
		? (c.fans3dFrom ??= fansFrom(works, built, c.fanBuf, fp, true))
		: (c.fansFrom ??= fansFrom(works, built, c.fanBuf, fp, false));
	gl.enable(gl.SAMPLE_ALPHA_TO_COVERAGE);
	for (let i = 0; i < runs.length; i += 2) {
		seated.bind(runs[i]!);
		gl.drawElementsInstanced(
			gl.TRIANGLES,
			baked ? 12 : 6,
			gl.UNSIGNED_SHORT,
			0,
			runs[i + 1]!,
		);
	}
	gl.disable(gl.SAMPLE_ALPHA_TO_COVERAGE);
};

// (Whoever has the seat watched from himself.)
const IN_SEAT = 0.5;

const paint = (
	c: Card,
	tone: WebGLTexture,
	cam: Camera,
	bowl: Bowl,
	look: BowlLook,
	W: number,
	H: number,
) => {
	const { gl, works, built } = c;
	// (The fans as the people rendered in Blender, put together first if they
	// are not yet - at every step of detail: a phone's from its own small
	// copy of their pictures, see sheetWanted. Painted where those can't be
	// drawn or are slow to come in - nobody in the seats till one or the
	// other - and under a test of the card: see gpu/bench.ts.)
	const pool = look.crowd.pool;
	const wanted =
		!!pool.palette && !paintedFansForced() && benchStep()?.cut !== "fans";
	const drawable = wanted && works.people();
	const bake = drawable !== false;
	const baked = drawable
		? bakedOf(c, pool, sheetWanted(), cam.seat !== undefined)
		: undefined;
	const painted = !baked && (!bake || sheetsLate(c)) && works.painted();
	// (In true perspective, even for the upright main camera: the floor is
	// the same either way, and the stands behind the baskets, upright, stood
	// in each other's way - see bowlMatrix.)
	const m = bowlMatrix({ ...cam, upright: false });
	// What its boards show, if it is new to the card, sent before any of the
	// picture is begun: sent in the middle of it, a phone's card puts the
	// picture away half drawn and fetches it back (all of it, each pixel four
	// times over) - the boards changing over every few seconds the first
	// time round, the score on the ribbon each second.
	gl.activeTexture(gl.TEXTURE1);
	upload(gl, c.slots.wall, look.wall);
	gl.activeTexture(gl.TEXTURE2);
	upload(gl, c.slots.ribbon, look.ribbon);
	// (None where the building has no ribbon - see bowl.py UPPER_FRONT.)
	const scoreAt =
		look.score &&
		bowl.anchors.ribbon1Top > bowl.anchors.ribbon1Bottom + 0.5 &&
		scoreCorners(bowl, look.score.ft);
	if (look.score && scoreAt && !outOfSight(m, scoreAt)) {
		gl.activeTexture(gl.TEXTURE4);
		upload(gl, c.slots.score, look.score.pic());
	}
	gl.viewport(0, 0, W, H);
	gl.clearColor(0.027, 0.024, 0.039, 1);
	gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(true);
	gl.disable(gl.BLEND);
	gl.disable(gl.CULL_FACE);
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_3D, tone);
	// What of it is drawn: all of it, but for a camera up in the near
	// side's stands looking away from them (the broadcast's) - the near side
	// all round it, between it and the floor.
	const away = !nearShown(cam, bowl);
	const clear = bowl.clear - (away ? bowl.near.clear : 0);
	// (And of that, only the pieces of it in sight - see bowlChunks.ts: so
	// many runs of them, of its triangles, of its fans, of its seats - and how
	// much of each seat, see bowlSeats.ts.)
	const over =
		!cam.seat &&
		(overCeiling(cam.pos.z, built.ceiling) ||
			cam.pos.z > built.roof(cam.pos.x, cam.pos.y));
	const { tris, fans, seats } = runsOf(
		bowl,
		m,
		away,
		over,
		built.seatParts,
		cam,
		W,
	);

	const wide = bowl.index instanceof Uint32Array;
	const type = wide ? gl.UNSIGNED_INT : gl.UNSIGNED_SHORT;

	// WHAT IS IN FRONT FIRST: the fans, the seats they are in, then the
	// building round them - each from the front row back (see bowlChunks.ts) -
	// so most of what they cover is never worked out at all. A camera down at
	// a broadcast's height has the stands for half its picture, five deep.

	// The fans in them: the people rendered in Blender, once their
	// pictures are in - painted till then.
	const crowd = look.crowd;
	if (c.crowd !== crowd) {
		c.crowd = crowd;
		gl.bindBuffer(gl.ARRAY_BUFFER, c.fanBuf);
		gl.bufferSubData(gl.ARRAY_BUFFER, 0, crowd.seat);
	}
	const fp = baked ? works.fans3d : painted || undefined;
	if (fp) {
		fansOn(c, fp, baked, m, cam, bowl, look, fans);
	}

	// The seats.
	seatsOn(c, bowl, look, m, cam);
	for (const { at, n, mix } of seats) {
		built.seatsFrom.bind(at);
		gl.drawElementsInstanced(
			gl.TRIANGLES,
			mixOf(built.seatParts, mix),
			gl.UNSIGNED_SHORT,
			built.seatParts.at[mix]! * 2,
			n,
		);
	}

	// The shell.
	const light = shellOn(c, bowl, look, m, cam);
	c.coming = (!!c.bowl.lm && !light) || (bake && !baked && !c.bakeFails);
	// (From over a low building's ceiling, down through it: its faces turned
	// the other way not drawn.)
	if (over) {
		gl.enable(gl.CULL_FACE);
		// (Wound the other way round: y goes toward the camera.)
		gl.cullFace(gl.FRONT);
	}
	for (let i = 0; i < tris.length; i += 2) {
		shellDrawn(gl, tris[i + 1]!, type, tris[i]! * (wide ? 4 : 2));
	}
	shellDraws.draw(gl, type);
	if (over) {
		gl.disable(gl.CULL_FACE);
	}

	// The pictures laid in it: the score on the ribbon.
	gl.useProgram(works.card.p);
	gl.uniformMatrix4fv(works.card.u("uM"), false, m);
	gl.bindVertexArray(works.cardVao);
	if (look.score && scoreAt) {
		quad(c, m, scoreAt, look.score.pic, c.slots.score);
	}
	// The banners, built in Blender, hung in the rafters.
	if (look.banners) {
		bannersDraw(c, m, cam, look.banners, W, H);
	}

	// The glass, seen through.
	if (clear > 0) {
		gl.useProgram(works.shell.p);
		gl.uniform1i(works.shell.u("uClear"), 1);
		gl.bindVertexArray(built.shellVao);
		gl.enable(gl.BLEND);
		gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
		gl.depthMask(false);
		gl.drawElements(gl.TRIANGLES, clear, type, bowl.opaque * (wide ? 4 : 2));
		gl.depthMask(true);
		gl.disable(gl.BLEND);
	}
	gl.bindVertexArray(null);
};

// (For the tests and whoever looks into it: the poses, in the atlas's
// order.)
export const BOWL_POSES = FAN_POSES;
