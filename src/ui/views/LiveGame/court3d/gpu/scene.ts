import { atBenchHeight } from "../courtsideLayout.ts";
import { sideWith } from "../crewSide.ts";
import { floorQuadVertices } from "../floorQuad.ts";
import { apart } from "../apart.ts";
import { detailNow, detailTop } from "../detail.ts";
import { butFor } from "../nearRowPeople.ts";
import { cardHow } from "../far/cardWire.ts";
import { farOf } from "../far/farOf.ts";
import { coarseHere } from "../here.ts";
import {
	type Fetched,
	fetchSource,
	gl2Of,
	type PicCanvas,
	type PicPen,
	type PicSource,
} from "../canvases.ts";
import {
	type BoardScreen,
	FLOOR_EDGE,
	hoopRing,
	stanchionClockPicture,
} from "../arena.ts";
import { COURT_W, RIM_Z } from "../geometry.ts";
import { netKnots } from "../netShape.ts";
import {
	type Camera,
	depthAt,
	project,
	type Projected,
	projectTo,
} from "../camera.ts";
import {
	BOWL_FAR,
	bowlEndsBack,
	bowlMatrix,
	floorCorner,
} from "../bowlData.ts";
import { nearInSight } from "../bowlChunks.ts";
import {
	bowlAhead,
	bowlComing,
	bowlOffCard,
	bowlReadyAhead,
	nearIn,
	nearRowsOn,
	nearShown,
	paintBowlOn,
} from "../bowlGl.ts";
import { nearRowsInView, rowsLight } from "../nearRows.ts";
import { onFloor, WHOLE_QUAD } from "./onFloor.ts";
import { stillDraw, stillFront } from "./still.ts";
import { shareAt, takenAt } from "../bowlFans.ts";
import {
	deepNow,
	drawHeadAt,
	drawnMiddle,
	headKey,
	headOf,
	headWithDepth,
} from "../figure.ts";
import type { Look } from "../dress.ts";
import { boardAlt, type BoardMan, boardPicture, gardenScreens } from "../jumbotron.ts";
import { floorShade, type FloorRect } from "../floorAround.ts";
import { bodyPoint, type PlayerState } from "../evaluate.ts";
import type { Body, V3 } from "../poses.ts";
import { atTable, isOfficial } from "../crewWho.ts";
import { BENCH_SAT, BENCH_WATCHING } from "../benchLife.ts";
import {
	HOLDING,
	heldBy,
	TOWEL_WHITE,
	towelInHand,
	wornBy,
	CAP_PIECES,
	capBy,
} from "../benchHeld.ts";
import {
	type ArenaPaint,
	benchStates,
	boardsNow,
	bowlLookOf,
	confettiOf,
	drawStands,
	courtsideNow,
	dressFloor,
	type Frame,
	type FrameItem,
	hoopFxOf,
	hoopsAndBalls,
	overlays,
	propsLookOf,
	courtsideLookOf,
	extrasLookOf,
	floorScreens,
	tableLookOf,
	tablePeopleOf,
} from "../scene.ts";
import { warmupLook } from "../warmup.ts";
import { FACE_LIFT } from "../sculpt.ts";
import { CARD_LOOK_MS, lookAfter } from "../resolution.ts";
import { type Lamps, LIT_FACE } from "../lamps.ts";
import { keyWay } from "../keyLight.ts";
import { OWN_KIT } from "../ownKit.ts";
import { BufRing } from "./bufRing.ts";
import { glForced } from "../cardAsked.ts";
import { CAST_ALPHA, CASTS, OUTLINE, SOLID } from "../sprite.ts";
import {
	floorDraw,
	type FloorGl,
	floorOnto,
	floorPainter,
	floorPools,
	itemsDraw,
	itemsPut,
	linesDraw,
	type PageSheet,
	type Put,
	sheetBegin,
	SHEET_GAP,
	sheetCopy,
	sheetOnto,
	sheetPaint,
	sheetPut,
	sheetSend,
	sheetWay,
	floorSent,
} from "./floor.ts";
import {
	type Atlas,
	atlasOf,
	sideFor,
	type Slot,
	slotIn,
	slotOut,
} from "./headAtlas.ts";
import { confettiDraw, confettiReady } from "./confetti.ts";
import {
	titleSetReady,
	titleStageDraw,
	trophyDraw,
	type TitleSet,
} from "./titleSet.ts";
import { houseDown, stageGround } from "../titleStage.ts";
import { trophyPlace } from "../trophyHold.ts";
import { benchStep, benchTick, BUSY_MS, busyFor } from "./bench.ts";
import { cardSpeed } from "./cardSpeed.ts";
import { fetchedAgain, sendPicture } from "./cardSize.ts";
import { countOf, heldIn } from "./glCount.ts";
import {
	Pen,
	penBegin,
	penDraw,
	type PenGl,
	penOnto,
	penPut,
	penSend,
} from "./pen.ts";
import {
	attrib,
	buffer,
	compile,
	css,
	type Prog,
	readAslant,
	stillMaking,
} from "./gl.ts";
import {
	propsDraw,
	propsDrawn,
	propsFetch,
	propsReady,
	propsSend,
	RIM_MIN_CSS,
} from "./props.ts";
import {
	everybody,
	peopleDraw,
	peopleFetch,
	peopleReady,
	peopleTaken,
} from "./courtsidePeople.ts";
import { CORD_MIN_CSS, MAX_KNOTS, netDraw, netFetch, netReady } from "./net.ts";
import {
	boardDraw,
	boardInSight,
	boardInTheWay,
	boardFetch,
	boardPaint,
	boardReady,
	LISTS_MEN,
} from "./scoreboard.ts";
import {
	floorGearOf,
	type GearOne,
	gearDraw,
	gearReady,
	heldAt,
	heldPiece,
	isPhotographer,
	PER_ONE,
} from "./gear.ts";
import {
	aroundStrip,
	FLOOR_FRAG,
	FLOOR_SHEEN,
	FLOOR_VERT,
} from "./floorLit.ts";
import { qualityHere } from "../quality.ts";
import { LOOK } from "./look.ts";
import { freeCard, keepTrackOf, keptOn } from "./cardFree.ts";
import { toldOnce } from "./toldOnce.ts";
import { leaveCard, putOn, turnOn } from "./turns.ts";
import {
	headsCloseLetGo,
	headsAhead,
	headsCloseReady,
	headsDeepDraw,
	deepDrawable,
	headsFineLetGo,
	headsOnto,
	offPose,
	PHONE_HEADS,
	headsCloseIn,
	type HeadDrawn,
	type HeadsGl,
} from "./heads3d.ts";
import type { HeadDeep } from "../headGeo.ts";
import { HAIR3D } from "../hair3d.ts";
import { heatNow } from "../skin.ts";
import { faceFrame } from "../faceLife.ts";
import { hairDraw, type HairGl, hairOnto } from "./hair3d.ts";
import {
	farCasts,
	farDraw,
	farDrop,
	type FarFrame,
	type FarGl,
	farOnto,
	farSend,
	farTaken,
	FAR_FINER,
} from "./farMen.ts";
import {
	drawAllHands,
	drawCast,
	drawCasts,
	drawEdges,
	drawMan,
	drawMen,
	type ManNumbers,
	type ManReady,
	numbersBetween,
	numbersOf,
	wentFrom,
	menCamera,
	lettersAhead,
	menFineLetGo,
	marksOn,
	menOnto,
	menOnTheWay,
	type MenGl,
	menPaint,
	menTint,
	MEN_ROWS,
	menRows,
	BLURRED_FACES,
	BLURRED_HEADS,
	CAST_SHEET,
	PHONE_FACES,
	lodAt,
	shareFaces,
	STAGE_FACES,
	menUnknown,
	menWork,
	headTurned,
	readyMan,
} from "./men.ts";

// THE GAME DRAWN ON THE GRAPHICS CARD, ALL OF IT IN ONE PICTURE (Global
// Settings, "3D Drawing": a test of it): the bowl (see bowlGl.ts), the floor
// and the court, the men on it - each one mesh bent and painted on the card
// (see men.ts) - his head as today's court draws it (see figure.ts), the
// ball. What stands in front of what, the card works out. None of today's
// pictures of the men (see sprite.ts), nor the floor cut into pieces (see
// planes.ts).

// The men's shadows, drawn small (see softOf), laid over the floor soft -
// each pixel of them the mean of four round it, a little apart - not in
// the steps of their small pixels, sharp as the rest of the picture now is.
const SOFT_FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
uniform sampler2D uPic;
out vec4 o;
void main() {
	vec2 t = 0.75 / vec2(textureSize(uPic, 0));
	o = 0.25 * (
		texture(uPic, vUv + vec2(t.x, t.y)) + texture(uPic, vUv + vec2(-t.x, t.y)) +
		texture(uPic, vUv + vec2(t.x, -t.y)) + texture(uPic, vUv - t)
	);
}`;

// A head: today's, drawn on a sheet of them (see heads), stood up where his
// head is - its front as near the camera as the front of his head, round
// to its edge (so his own arm up in front of his face is in front of it).
// (All of them drawn at once, each from what is sent for it - see
// headsDraw: HEAD_VECS a head, so many at most a draw.)
const HEAD_VECS = 4;
const HEADS_AT_ONCE = 192;
const HEADS_BINDING = 1;
const HEAD_BUFS = 3;
// How much darker the picture of his head goes as it turns from the lights
// over him: 1 as it faces the camera, as it is painted.
const HEAD_TURN = 0.34;
const HEAD_VERT = `#version 300 es
in vec2 aCorner;
// Each head's: where it is on the picture (px), and on its texture (0 - 1);
// his head's middle on the picture and its radius (px), how near the camera
// its middle is; how near its front is, and the way to the light on him from
// where the camera sees him (its right, down, toward it), as long as it is
// light there (see headsDraw). The picture's size; where this draw's heads
// begin.
layout(std140) uniform Heads {
	vec4 uH[${HEADS_AT_ONCE * HEAD_VECS}];
};
uniform vec2 uSize;
uniform int uFirst;
out vec2 vUv;
out vec2 vPx;
flat out vec3 vC;
flat out vec2 vZ;
// The light on him: so much by which way a point of him faces, and so much
// all round - worked out here once for all of him, next to nothing a pixel.
uniform float uTurn;
flat out vec4 vLit;
void main() {
	int i = (uFirst + gl_InstanceID) * ${HEAD_VECS};
	vec4 box = uH[i];
	vec4 uv = uH[i + 1];
	vec4 c = uH[i + 2];
	vec4 e = uH[i + 3];
	vPx = mix(box.xy, box.zw, aCorner);
	vUv = mix(uv.xy, uv.zw, aCorner);
	vC = c.xyz;
	vZ = vec2(c.w, e.x);
	vec3 key = e.yzw * uTurn;
	vLit = vec4(key, length(e.yzw) - key.z);
	gl_Position = vec4(
		vPx.x / uSize.x * 2.0 - 1.0,
		1.0 - vPx.y / uSize.y * 2.0,
		c.w,
		1.0
	);
}`;
// (His head taken to be a ball this many times his head's radius, lit - see
// HEAD_FRAG.)
const HEAD_BALL = 1.25;
const HEAD_FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
in vec2 vPx;
uniform sampler2D uPic;
flat in vec3 vC;
flat in vec2 vZ;
// The light where he is (see men.ts menTint).
uniform vec3 uTint;
// The dark rim round him, or none (see look.ts).
uniform float uRim;
// The light on him (see HEAD_VERT).
flat in vec4 vLit;
out vec4 o;
const float SOLID = ${SOLID / 255};
const vec3 RIM = vec3(${OUTLINE.map((c) => (c / 255).toFixed(4)).join(", ")});
void main() {
	o = texture(uPic, vUv);
	vec2 d = (vPx - vC.xy) / vC.z;
	if (uRim > 0.5 && o.a < SOLID) {
		// The dark rim round him (see sprite.ts rim): a pixel wide, under the
		// edge's own soft pixels - as far back as the back of his head, so his
		// own neck in front of it is not rimmed.
		vec2 t = 1.0 / vec2(textureSize(uPic, 0));
		float n = max(
			max(texture(uPic, vUv + vec2(t.x, 0.0)).a, texture(uPic, vUv - vec2(t.x, 0.0)).a),
			max(texture(uPic, vUv + vec2(0.0, t.y)).a, texture(uPic, vUv - vec2(0.0, t.y)).a)
		);
		if (n >= SOLID) {
			o = vec4(o.rgb + RIM * (1.0 - o.a), 1.0);
			gl_FragDepth = (2.0 * vZ.x - vZ.y) * 0.5 + 0.5;
			return;
		}
	}
	if (o.a < 0.004) {
		discard;
	}
	// (His head a ball - a little bigger than his skull, his hair and his jaw
	// on it, round the middle of his face: each point of his picture as light
	// as that point of the ball is, next to its middle.)
	vec2 q = (d + vec2(0.0, ${FACE_LIFT})) / ${HEAD_BALL};
	float lit = vLit.w + dot(vLit.xyz, vec3(q, sqrt(max(0.0, 1.0 - dot(q, q)))));
	o.rgb = min(o.rgb * lit, o.a) * uTint;
	// (Below the middle of his face - his jaw, his chin - as near as the
	// front of his face is that far across, round only side to side: not
	// on round under him as far back as the middle of his head, behind his
	// own neck and the top of his chest there, his chin hidden behind them
	// - above all seen from above, leant on toward the camera. As the
	// page draws him: his head over all of him but an arm, or the ball, in
	// front of his face.)
	float fr = d.y > 0.0 ? 1.0 - d.x * d.x : 1.0 - dot(d, d);
	float z = mix(vZ.x, vZ.y, sqrt(max(0.0, fr)));
	gl_FragDepth = z * 0.5 + 0.5;
}`;

// Which of his faces are left out: his back ones (the mesh's faces go
// round clockwise seen from outside him, on the card's picture), his front
// ones for the dark edge round him, and his reflection's - upside down, so
// the other way round.
const BODY_CULL = WebGL2RenderingContext.BACK;
const WHITE = [1, 1, 1] as const;
// The thinnest a piece of confetti is drawn, from its middle to its edge
// (the page's px).
const PAPER_MIN_CSS = 0.55;
// (Each net's knots where they are, made again each frame.)
const KNOTS_AT = [
	new Float32Array(MAX_KNOTS * 3),
	new Float32Array(MAX_KNOTS * 3),
] as const;
const EDGE_CULL = WebGL2RenderingContext.FRONT;
const MIRRORED_CULL = WebGL2RenderingContext.FRONT;
// The floor is polished: everybody on it shows in it this faintly (see
// scene.ts SHINE).
const SHINE = 0.24;
// (Soft in it, as a render has them - see look.ts.)
const SHINE_SOFT = 0.24;
// (As many men as the card has rows for - see men.ts menRows.)
const MEN_MAX = MEN_ROWS;

// WHAT DRAWS THE GAMES ON A CARD: the same for all of them, on it once (see
// turns.ts).
type Works = {
	gl: WebGL2RenderingContext;
	// The canvas the card draws on - a game's own, shown, while it is the
	// only one; else a sheet each game's picture is drawn on in its turn,
	// from its lower left corner, and shown from there (see gameShown).
	canvas: PicCanvas;
	// The games on it, and the size each is drawn at.
	games: Map<Scene, { w: number; h: number }>;
	flat: Prog;
	soften: Prog;
	flatVao: WebGLVertexArrayObject;
	flatBuf: WebGLBuffer;
	// The light on the floor baked in Blender (see floorLightOn), once it
	// is on the card.
	light: WebGLTexture;
	lightIn: boolean;
	men?: MenGl;
	// What is laid round the court (see floor.ts) - null if the card can't.
	floor?: FloorGl | null;
	head: Prog;
	headVao: WebGLVertexArrayObject;
	headStep: number;
	// The heads with depth (see heads3d.ts) - undefined until wanted, null
	// if the card can't.
	deep?: HeadsGl | null;
	// Their hair over them (see hair3d.ts), once wanted.
	hair?: HairGl;
	// What the card draws of what the page would (see pen.ts) - undefined
	// until wanted, null if the card can't.
	penGl?: PenGl | null;
	lost: boolean;
	// (Its canvas's listener taken off: see dropGpu.)
	unlisten: () => void;
};
// A GAME ON IT: what is its own.
type Scene = {
	gl: WebGL2RenderingContext;
	on: Works;
	court: WebGLTexture;
	courtOf?: PicCanvas;
	// The floor round the court, its outline (see floorFan) and its pictures
	// - its colors, the shade toward the stands - as last put on the card.
	fanVao: WebGLVertexArrayObject;
	fanBuf: WebGLBuffer;
	fanN: number;
	fanOf?: string;
	fanAs: number;
	around: WebGLTexture;
	aroundOf?: PicSource;
	shade: WebGLTexture;
	shadeOf?: PicSource;
	// The heads with depth whose close-up parts are kept on the card (see
	// heads3d.ts HeadsGl hold) - the lead-in's men it cuts in close on, while
	// it is on.
	holdClose?: readonly HeadDeep[];
	// What the page draws for the picture each frame (see floor.ts
	// PageSheet), and each man's head on the card (see headsPut), by pid.
	sheet: PageSheet;
	headPics: Map<number, HeadPic>;
	// Most of their pictures on one texture (see headAtlas.ts) - undefined
	// until wanted; and what each is drawn with, sent for all of them at
	// once (see headsDraw): a few of those taken in turn, so as not to
	// write over one the card may still be drawing from.
	headAtlas?: { tex: WebGLTexture; a: Atlas; clear: Uint8Array };
	headBufs: BufRing;
	headData: Float32Array;
	// How long each man's head took the page to draw, the last time (ms).
	headCost: Map<number, number>;
	// Frames drawn, and the last the heads were drawn again in (see
	// headsPut).
	frame: number;
	headsAt: number;
	// What the card draws of what the page would (see pen.ts).
	pen: Pen;
	// The shadows the men cast, drawn small (see softOf).
	// Where the frame is drawn, if not on the canvas: a picture of its own
	// (the lead-in's headshots - see leadInHeads.ts).
	target?: WebGLFramebuffer | null;
	// (And what for, its times told apart in the frame's under that name -
	// see prepGpu `side`.)
	targetFor?: string;
	soft?: Soft;
	// Those far off, each a picture of himself (see farMen.ts) - and those
	// drawn for theirs, made ready one after another in the same few.
	far?: FarGl;
	farReady: ManReady[];
	// Each man as last made ready, by pid (see readied) - and those of a
	// close-up's man drawn apart, his own (see Frame.apart).
	ready: Map<number, Readied>;
	readyApart?: Map<number, Readied>;
	// (And a picture's taken off them - see Frame.shot.)
	readyShot?: Map<number, Readied>;
	// The time the last frame spent on each part of it (ms - for the frame
	// rate meter: see meter.ts).
	ms: Record<string, number>;
	// And the faces drawn in each, with the meter on (see glCount.ts).
	faces: Record<string, number>;
	// The men made ready this frame, and those in sight (for the meter) -
	// and of those made ready, the ones new to it: never made ready before,
	// or in a look new to him (a man's pictures are kept by his look - see
	// Court3D's appearance: his head come in, all of them made again).
	menCount: { made: number; seen: number; fresh: number };
	// How long the card took over each part of a frame once it was handed
	// over (ms - one pixel read back after each: only once the card has
	// drawn all of it), now and then - for the meter: how much of a frame
	// goes on the card itself, which the page's own time says nothing about.
	card?: Record<string, number>;
	cardAt: number;
	// The card's own time on a whole frame, now and then - waited for once,
	// all of it handed over - and the picture's pixels then, and when (see
	// resolution.ts adjustCard: how fine a picture the card has time for).
	whole?: { ms: number; px: number; at: number };
	// (Wanted every CARD_LOOK_MS for now, not every CARD_EVERY.)
	soon: boolean;
	// (Never waited for, to time it, on a page it must never slow - the
	// roster's Team Day picture: each wait the page's own thread stopped
	// till the card is done, 400 ms on Alex's Mac, 2026-12-02.)
	waits: boolean;
	// (Times looked at so far, and of those, the ones at this many pixels:
	// each further from the next - see lookAfter. Frames drawn under test:
	// every BENCH_CARD_EVERYth looked at.)
	looks: number;
	looked: { px: number; n: number };
	tested: number;
	// (This frame's waits for it, if it was waited for: not the page's own
	// time.)
	waited: number;
	// (Its first frames, under black - see Frame.warm: how many men left
	// to be made ready the next, so many a frame.)
	behind: number;
	// (Its frames shown by a thread of their own, nobody waiting on this one for
	// anything else - see far/aheadOfScreen.ts Screen.apart.)
	apart: boolean;
	// (And what of the arena it wanted it didn't have yet, if anything - for
	// them to wait for that too, if not for long: see Court3D.tsx warming.)
	coming: string | undefined;
	// (The log on: see speedMs.)
	logged: boolean;
	// (And with each whole frame timed, the log on, the same sums timed on
	// the card - its own speed: see cardSpeed.ts.)
	speedMs?: number;
	// (And the board's screens and the shot clocks painted again and sent
	// up this frame - see scoreboard.ts boardPaint.)
	boardSent: number;
	clocksSent: number;
};
// (Its first frames, under black: the page's time on them for the men made
// ready for the first time, ms - see prepGpu.)
const WARM_MEN_MS = 6;
// (On a thread of the court's own, that nobody waits on for anything else: most
// of its time - all of a frame still in well before it would be a late one, see
// courtFrames.ts WARM_GAP_MS.)
const WARM_MEN_FAR_MS = 45;
// (For the log, once a game: the card waited for after each part of a frame
// as well, at this look.)
const CARD_PARTS_AT = 2;
const BENCH_CARD_EVERY = 6;
// (Round the seat it is watched from, so many people at most themselves, none
// further off than so many feet: see nearRowPeople.ts peopleRound.)
const ROUND_SEAT = { far: 38, most: 300 } as const;
const ROUND_SEAT_LEAN = { far: 18, most: 70 } as const;
export type GpuScene = Scene;

// A card, on the canvas the game is shown on - undefined if there is none to
// be had (today's drawing, then).
const worksOnto = (canvas: PicCanvas): Works | undefined => {
	const gl = gl2Of(canvas, cardHow(glForced()));
	if (!gl) {
		return undefined;
	}
	toldOnce(gl);
	// (All it is given noted, to be let go of when done with: see dropGpu.)
	keepTrackOf(gl);
	const flat = compile(gl, FLOOR_VERT, FLOOR_FRAG);
	const head = compile(gl, HEAD_VERT, HEAD_FRAG);
	if (!flat || !head) {
		return undefined;
	}
	gl.uniformBlockBinding(
		head.p,
		gl.getUniformBlockIndex(head.p, "Heads"),
		HEADS_BINDING,
	);
	// (Each draw's heads from a whole step into what is sent: see headsDraw.)
	const align =
		Number(gl.getParameter(gl.UNIFORM_BUFFER_OFFSET_ALIGNMENT)) || 256;
	const headStep = Math.ceil((HEADS_AT_ONCE * HEAD_VECS * 16) / align) * align;
	// (Its inputs where the flat one's are, so the same vertex array serves.)
	const at: string[] = [];
	for (const name of ["aPos", "aUv"]) {
		const loc = gl.getAttribLocation(flat.p, name);
		if (loc >= 0) {
			at[loc] = name;
		}
	}
	const soften = compile(
		gl,
		FLOOR_VERT,
		SOFT_FRAG,
		Array.from(at, (name, i) => name ?? `unused${i}`),
	);
	if (!soften) {
		return undefined;
	}
	const flatVao = gl.createVertexArray();
	gl.bindVertexArray(flatVao);
	const flatBuf = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, flatBuf);
	gl.bufferData(gl.ARRAY_BUFFER, 4 * 5 * 4, gl.DYNAMIC_DRAW);
	attrib(gl, flat, "aPos", flatBuf, 3, 20, 0);
	attrib(gl, flat, "aUv", flatBuf, 2, 20, 12);
	buffer(gl, new Uint16Array([0, 1, 2, 0, 2, 3]), gl.ELEMENT_ARRAY_BUFFER);
	const headVao = gl.createVertexArray();
	gl.bindVertexArray(headVao);
	attrib(
		gl,
		head,
		"aCorner",
		buffer(gl, new Float32Array([0, 0, 1, 0, 1, 1, 0, 1])),
		2,
		8,
		0,
	);
	buffer(gl, new Uint16Array([0, 1, 2, 0, 2, 3]), gl.ELEMENT_ARRAY_BUFFER);
	gl.bindVertexArray(null);
	const works: Works = {
		gl,
		canvas,
		games: new Map(),
		flat,
		soften,
		flatVao,
		flatBuf,
		light: gl.createTexture(),
		lightIn: false,
		head,
		headVao,
		headStep,
		lost: false,
		unlisten: () => {
			canvas.removeEventListener("webglcontextlost", onLost);
		},
	};
	const onLost = () => {
		works.lost = true;
	};
	canvas.addEventListener("webglcontextlost", onLost);
	return works;
};

// (The card the games up now are on.)
let shared: Works | undefined;

// A GAME'S PLACE ON THE CARD: on the one the games up now are on, if there is
// one - all that draws them there already - or a card of its own, on
// `canvas`. (`alone`: never shared - a picture of its own on the page, see
// studio.ts.) Undefined if there is none to be had.
export const gpuScene = (
	canvas: PicCanvas,
	alone = false,
): GpuScene | undefined => {
	const here =
		!alone && shared && !shared.lost && !shared.gl.isContextLost()
			? shared
			: undefined;
	const on = here ?? worksOnto(canvas);
	if (!on) {
		return undefined;
	}
	if (!alone) {
		shared = on;
	}
	const sc = sceneOn(on);
	on.games.set(sc, { w: 0, h: 0 });
	return sc;
};
// THE GAMES' OWN CARD, BEFORE THERE IS A GAME ON IT (see courtReady.ts): all
// that is made there whatever the game - the men, and every program that draws
// them, their heads, the floor and the building; and what stands in every
// arena, once its files are in. Whether that is all of it: asked again every so
// often till it is, a thing at a time and the next only once the card has made
// the last - it has the lead-in's film to draw meanwhile. (`early`: with a second
// and more to go before any of it is wanted, all their files asked for at once.)
export const cardAhead = (canvas: PicCanvas, early = false): boolean => {
	const on = (shared ??= worksOnto(canvas));
	if (!on || on.lost) {
		return true;
	}
	if (early && !filesAsked && qualityHere().arena === "all") {
		filesAsked = true;
		filesAhead();
	}
	const { gl } = on;
	return AHEAD.every((made) => made(on, gl) && !stillMaking(gl));
};
// (Their files all asked for with the first of them: each took its turn on the
// card and only then asked for its own, one behind another, a second and more of
// it.)
let filesAsked = false;
const filesAhead = () => {
	for (const set of ["baskets", "sideline", "courtside", "extras"] as const) {
		propsFetch(set);
	}
	netFetch();
	boardFetch("clocks");
	peopleFetch();
	floorLightFetch();
};
const AHEAD: ((on: Works, gl: WebGL2RenderingContext) => boolean)[] = [
	(on, gl) => {
		// (A little at a time till then: see men.ts menAhead.)
		if (!menOnTheWay()) {
			on.men ??= menOnto(gl);
		}
		return true;
	},
	(on, gl) => {
		if (on.floor === undefined) {
			on.floor = floorOnto(gl) ?? null;
		}
		return true;
	},
	(on, gl) => {
		if (LOOK.head3d && on.deep === undefined) {
			on.deep = headsOnto(gl) ?? null;
		}
		return true;
	},
	(on, gl) => {
		if (HAIR3D.on) {
			on.hair ??= hairOnto(gl);
		}
		return true;
	},
	...(
		[
			(gl) => {
				bowlAhead(gl);
				return true;
			},
			(gl) => !!propsReady(gl),
			(gl) => !!netReady(gl),
			(gl) => !!propsReady(gl, "sideline"),
			(gl) => !!propsReady(gl, "courtside"),
			(gl) => !!propsReady(gl, "extras"),
			(gl) => !!boardReady(gl, "clocks"),
			(gl) => peopleReady(gl, true) !== undefined,
		] satisfies ((gl: WebGL2RenderingContext) => boolean)[]
	).map(
		(made) => (_: Works, gl: WebGL2RenderingContext) =>
			qualityHere().arena !== "all" || made(gl),
	),
	(on) => qualityHere().arena !== "all" || floorLightOn(on),
	(on) => !!on.men,
];
// And what is there for one game: its building, its crowd in it, its board -
// known before there is any of the game to draw. (Whether that is all, asked
// again till it is.)
export const gameAhead = (
	sc: GpuScene,
	{
		bowl,
		bowlSoon,
		jumbotron,
	}: Pick<ArenaPaint, "bowl" | "bowlSoon" | "jumbotron">,
): boolean => {
	if (qualityHere().arena !== "all" || gpuLost(sc)) {
		return true;
	}
	const { gl } = sc;
	turnOn(gl, sc);
	const board = jumbotron?.board;
	const boarded = !board || !!boardReady(gl, board, jumbotron.own);
	const built = bowl
		? bowlReadyAhead(gl, bowl.data, bowl.crowd.pool)
		: !bowlSoon;
	return built && boarded;
};
// A SECOND ONE BESIDE A GAME'S, on the same card, never shown: for a picture
// taken of the game's arena with things it has no more use for once it is taken
// (see stillTaker.ts) - all of them off the card as this one goes (see dropGpu).
export const gpuSceneBeside = (sc: GpuScene): GpuScene => sceneOn(sc.on);
const sceneOn = (on: Works): GpuScene => {
	const { gl, flat } = on;
	const fanVao = gl.createVertexArray();
	gl.bindVertexArray(fanVao);
	const fanBuf = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, fanBuf);
	attrib(gl, flat, "aPos", fanBuf, 3, 20, 0);
	attrib(gl, flat, "aUv", fanBuf, 2, 20, 12);
	gl.bindVertexArray(null);
	const sc: Scene = {
		gl,
		on,
		court: gl.createTexture(),
		fanVao,
		fanBuf,
		fanN: 0,
		fanAs: gl.TRIANGLE_FAN,
		around: gl.createTexture(),
		shade: gl.createTexture(),
		sheet: sheetOnto(gl),
		headPics: new Map(),
		headBufs: new BufRing(HEAD_BUFS),
		headData: new Float32Array(0),
		headCost: new Map(),
		frame: 0,
		headsAt: -Infinity,
		pen: new Pen(),
		ready: new Map(),
		farReady: [],
		ms: {},
		faces: {},
		menCount: { made: 0, seen: 0, fresh: 0 },
		cardAt: -Infinity,
		soon: false,
		waits: true,
		looks: 0,
		looked: { px: 0, n: 0 },
		tested: 0,
		waited: 0,
		behind: 0,
		apart: false,
		coming: undefined,
		logged: false,
		boardSent: 0,
		clocksSent: 0,
	};
	turnOn(gl, sc);
	putOn(gl, () => ownOff(sc));
	return sc;
};
// (What was put on the card here for a game, let go of.)
// (A pair home first, as a scoreboard has it: the road side first.)
const homeLast = <T>([home, road]: readonly [T, T]): [T, T] => [road, home];

const ownOff = (sc: Scene) => {
	const { gl, sheet, soft, headAtlas } = sc;
	for (const tex of [
		sc.court,
		sc.around,
		sc.shade,
		sheet.tex,
		soft?.tex,
		headAtlas?.tex,
		...[...sc.headPics.values()].map((pic) => pic.tex),
	]) {
		if (tex) {
			gl.deleteTexture(tex);
		}
	}
	gl.deleteVertexArray(sc.fanVao);
	gl.deleteBuffer(sc.fanBuf);
	sc.headBufs.drop(gl);
	gl.deleteFramebuffer(sheet.fbo);
	if (soft) {
		gl.deleteFramebuffer(soft.fb);
		gl.deleteRenderbuffer(soft.stencil);
	}
	if (sc.far) {
		farDrop(gl, sc.far);
	}
};
export const gpuLost = (sc: GpuScene): boolean =>
	sc.on.lost || sc.gl.isContextLost();

// WHERE A GAME IS SHOWN FROM: the card's own canvas, on the page where
// `canvas` is, while it is the only one there. With others on the card -
// or where that canvas was a game's gone since - from a canvas of the
// page's own, its picture copied onto it as soon as it is drawn (see
// gameShown).
export const shownDirect = (sc: GpuScene, canvas: PicCanvas | null): boolean =>
	sc.on.games.size === 1 && sc.on.canvas === canvas;
// (Its picture's size: the card's canvas as big as the biggest of them.)
export const gameSized = (sc: GpuScene, w: number, h: number) => {
	const { canvas, games } = sc.on;
	const own = games.get(sc);
	if (!own) {
		return;
	}
	own.w = w;
	own.h = h;
	let wide = 1;
	let tall = 1;
	for (const g of games.values()) {
		wide = Math.max(wide, g.w);
		tall = Math.max(tall, g.h);
	}
	if (canvas.width !== wide || canvas.height !== tall) {
		canvas.width = wide;
		canvas.height = tall;
	}
};
// Its picture just drawn - `w` x `h` - onto the page's own canvas: a copy on
// the card itself, before the next game is drawn over it.
export const gameShown = (sc: GpuScene, ctx: PicPen, w: number, h: number) => {
	const { canvas } = sc.on;
	ctx.save();
	ctx.setTransform(1, 0, 0, 1, 0, 0);
	ctx.globalAlpha = 1;
	ctx.globalCompositeOperation = "copy";
	ctx.imageSmoothingEnabled = false;
	ctx.drawImage(canvas, 0, canvas.height - h, w, h, 0, 0, w, h);
	ctx.restore();
};

// The card let go of, the game done with it: what was only its own off it,
// the others playing on - and with the last of them everything on it - the
// men, the floor, the bowl and its boards, every picture - freed now, not
// whenever the browser gets round to collecting the canvas. A phone kept a
// game's worth of it on into the next game watched - losing the context
// alone frees none of it in Safari (see cardFree.ts). How many things on it
// were let go of.
//
// And the canvas's listener taken off first: it held the whole scene - every
// man's face and head, the lettering, the court's pictures, through them the
// page's own lists of the game - and a canvas outlives its page as long as
// the browser keeps it (Chromium kept a closed game's for good, 47 MB of
// the page's memory and 50 MB of pictures with it, into the next game).
// The canvas let go of whenever, the game goes with the page.
export const dropGpu = (sc: GpuScene): number => {
	const { gl, on } = sc;
	const had = keptOn(gl);
	on.games.delete(sc);
	leaveCard(sc);
	if (on.games.size > 0) {
		return had - keptOn(gl);
	}
	if (shared === on) {
		shared = undefined;
	}
	on.unlisten();
	bowlOffCard(gl);
	freeCard(gl);
	return had;
};

// What was kept whole only for men seen close - their lettering, their
// hair at its finest - let go of all at once (see men.ts menFineLetGo):
// once the lead-in's close-ups are over - and their heads' close-up parts,
// those not close now (see heads3d.ts headsCloseLetGo). (How many sheets,
// how many heads of hair, how many heads' close-up parts.)
export const fineLetGo = (sc: GpuScene): [number, number, number] => [
	sc.on.men ? menFineLetGo(sc.gl, sc.on.men) : 0,
	sc.on.deep ? headsFineLetGo(sc.gl, sc.on.deep) : 0,
	sc.on.deep ? headsCloseLetGo(sc.gl, sc.on.deep) : 0,
];
// (A man's name and number ready before he is in the picture: see men.ts
// lettersAhead.)
export const letteredAhead = (sc: GpuScene, look: Look, body: Body): boolean =>
	!!sc.on.men && lettersAhead(sc.on.men, look, body);
// Whether these heads have all their close-up parts on the card, for a
// picture of them taken once (see heads3d.ts headsCloseReady) - those
// still to come asked for.
export const headsReady = (sc: GpuScene, deeps: readonly HeadDeep[]) => {
	if (!sc.on.deep) {
		return true;
	}
	const ready = headsCloseReady(sc.gl, sc.on.deep, deeps);
	if (sc.on.men) {
		menUnknown(sc.on.men, true);
	}
	return ready;
};

const flatQuad = (
	sc: Scene,
	rect: FloorRect,
	deck?: FloorRect,
	color?: [number, number, number],
) => {
	const { gl } = sc;
	const { flat } = sc.on;
	const d = floorQuadVertices(rect, deck);
	if (!d) {
		return;
	}
	gl.bindBuffer(gl.ARRAY_BUFFER, sc.on.flatBuf);
	gl.bufferSubData(gl.ARRAY_BUFFER, 0, d);
	gl.uniform1f(flat.u("uPicOn"), color ? 0 : 1);
	if (color) {
		gl.uniform4f(flat.u("uColor"), color[0], color[1], color[2], 1);
	}
	gl.drawElements(gl.TRIANGLES, 6, gl.UNSIGNED_SHORT, 0);
};

// THE FLOOR ROUND THE COURT, out to the stands (see FLOOR_EDGE): its
// outline, its corners rounded `corner` feet (as the bowl's stands are), in
// to `hole` - what the court's picture lies over is not drawn under it too
// (see floorLit.ts aroundStrip) - or all of it. Each point where it lies on
// a picture of all of it. In `color`, or the picture on the card's first
// texture.
const floorFan = (
	sc: Scene,
	corner: number,
	hole: { x0: number; y0: number; x1: number; y1: number } | undefined,
	color?: [number, number, number],
) => {
	const { gl } = sc;
	const { flat } = sc.on;
	gl.bindVertexArray(sc.fanVao);
	const of = `${corner} ${hole ? [hole.x0, hole.y0, hole.x1, hole.y1].join(" ") : ""}`;
	if (sc.fanOf !== of) {
		sc.fanOf = of;
		const E = FLOOR_EDGE;
		const { pts, fan } = aroundStrip(corner, hole);
		const d = new Float32Array(pts.length * 5);
		pts.forEach((p, i) => {
			d.set(
				[
					p.x,
					p.y,
					0,
					(p.x - E.x0) / (E.x1 - E.x0),
					(p.y - E.y0) / (E.y1 - E.y0),
				],
				i * 5,
			);
		});
		gl.bindBuffer(gl.ARRAY_BUFFER, sc.fanBuf);
		gl.bufferData(gl.ARRAY_BUFFER, d, gl.STATIC_DRAW);
		sc.fanN = pts.length;
		sc.fanAs = fan ? gl.TRIANGLE_FAN : gl.TRIANGLE_STRIP;
	}
	gl.uniform1f(flat.u("uPicOn"), color ? 0 : 1);
	if (color) {
		gl.uniform4f(flat.u("uColor"), color[0], color[1], color[2], 1);
	}
	gl.drawArrays(sc.fanAs, 0, sc.fanN);
	gl.bindVertexArray(sc.on.flatVao);
};

// A picture of the floor onto the card's first texture (again, if it is a
// new one).
const floorPic = (sc: Scene, which: "around" | "shade", pic: PicSource) => {
	const { gl } = sc;
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, sc[which]);
	const of = which === "around" ? "aroundOf" : "shadeOf";
	if (sc[of] === pic) {
		return;
	}
	sc[of] = pic;
	gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, pic);
	// (Smooth, and small: no smaller copies of it needed.)
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
};

// The light on the floor round the court and on it, baked in Blender (see
// props.py bake_floor): over arena.ts FLOOR_EDGE, its top row the far
// side's - on this card once it is in (a picture of its own there, not
// sharing the shade's). The page's own picture of it let go of then (see
// letGo.ts) - kept by the page for good till 2026-12-11 - and fetched again
// for the next card, from the browser's own store as a rule.
const FLOOR_LIGHT_URL = "/img/arena/floor-light.webp?v=1";
let floorLightImg: Fetched | undefined;
const floorLightFetch = (): Fetched =>
	(floorLightImg ??= fetchSource(FLOOR_LIGHT_URL));
const floorLightOn = (on: Works): boolean => {
	if (on.lightIn) {
		return true;
	}
	const img = floorLightFetch();
	const light = img.pic;
	if (!light) {
		return false;
	}
	const { gl } = on;
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, on.light);
	// (Light, as smooth as it is: as coarse as the step of detail has the
	// pictures round the game - see cardSize.ts.)
	sendPicture(
		gl,
		on.light,
		light,
		(pic) => {
			gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, pic);
		},
		{ fetch: () => fetchedAgain(FLOOR_LIGHT_URL) },
	);
	// (As the shade is: smooth, and small - no smaller copies of it needed.)
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	on.lightIn = true;
	img.drop();
	floorLightImg = undefined;
	return true;
};

// (Which of the card's units it is on as the floor is drawn: the floor's
// own picture on the first.)
const FLOOR_LIGHT_UNIT = 1;

// (Whose pictures the stanchions' clocks show: always the same.)
const STANCHION_CLOCKS = {};

// The court's picture onto the card (again, if it is a new one).
const courtPic = (sc: Scene, pic: PicCanvas) => {
	const { gl } = sc;
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, sc.court);
	if (sc.courtOf === pic) {
		return;
	}
	sc.courtOf = pic;
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	readAslant(gl, detailTop().aslant);
	// (No finer than a frame here: see cardSize.ts - in plain sight, at any
	// step of detail.)
	sendPicture(
		gl,
		sc.court,
		pic,
		(sent) => {
			gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, sent);
		},
		{ plain: true, mips: true },
	);
};

// THE FRAME, as scene.ts drawFrame has it - onto the card's canvas, `W` x
// `H`: all the page's own work on it now (the men's poses, what the card
// is to draw for the baskets, the heads on the page's sheet), the card's
// drawing of it when what this gives back is called - in the frame itself,
// the page's part perhaps worked out ahead, just after the frame before
// (see Court3D.tsx), while the card draws that. False from that if it
// can't be (the card lost): today's drawing, then.
export const prepGpu = (
	sc: GpuScene,
	f: Frame,
	fullW: number,
	fullH: number,
): (() => boolean) => {
	const { gl } = sc;
	// (This game's turn on the card: see turns.ts.)
	turnOn(gl, sc);
	// (Put to the test, a part of it left out - see bench.ts. A quarter of
	// the pixels: all of it squeezed into a corner.)
	const step = benchStep();
	const timing = !!step && !step.free;
	const cut = step?.cut;
	const W = cut === "pixels" ? Math.ceil(fullW / 2) : fullW;
	const H = cut === "pixels" ? Math.ceil(fullH / 2) : fullH;
	if (gpuLost(sc)) {
		return () => false;
	}
	const { cam } = f;
	// A pass drawn to a picture of its own (see Scene.target: the lead-in's
	// headshots, a close-up's building made soft) is a part of the frame on
	// screen, not a frame of its own: its time and what it drew go into that
	// frame's, and what that frame told of itself - what it still wants
	// (Scene.coming, behind), the card timed or asked after - is left as
	// that frame had it. (Taken for the frame's: under black, a headshot
	// drawn after it, the arena not in it, read as all of the arena in - and
	// the picture up out of black with the baskets, the table, the seats
	// still to come, each a freeze in sight. And the card waited for, to time
	// it, in the middle of the headshots' first drawing.)
	// (Not the picture taken of the building: a scene of its own, all of it told of
	// itself - see stillTaker.ts. The baskets not in it: they are drawn as they
	// are over the court it goes round.)
	const stilled = sc.targetFor === "still";
	const side = !!sc.target && !stilled;
	const tag = side ? `${sc.targetFor ?? "apart"} ` : "";
	const ms: Record<string, number> = side ? sc.ms : {};
	sc.ms = ms;
	if (!side) {
		sc.waited = 0;
	}
	let from = performance.now();
	const counted = countOf(gl);
	const faces: Record<string, number> = side ? sc.faces : {};
	sc.faces = faces;
	let facesAt = counted?.faces ?? 0;
	// Now and then (see resolution.ts lookAfter), the card waited for at the end of the frame:
	// how long it took over all of it - or after each part as well: how long
	// it took over each, the page's own time apart.
	let probe: "whole" | "parts" | undefined;
	const card: Record<string, number> = {};
	const waitCard = () => {
		gl.readPixels(0, 0, 1, 1, gl.RGBA, gl.UNSIGNED_BYTE, ONE_PIXEL);
		const done = performance.now();
		sc.waited += done - from;
		return done;
	};
	// (`cardPart`: the card's time on it told apart more finely.)
	const lap = (part: string, cardPart = part) => {
		const now = performance.now();
		ms[tag + part] = (ms[tag + part] ?? 0) + now - from;
		from = now;
		if (counted) {
			// (Counted from 0 again after each frame shown - see meter.ts.)
			const more =
				counted.faces >= facesAt ? counted.faces - facesAt : counted.faces;
			if (more > 0) {
				faces[cardPart] = (faces[cardPart] ?? 0) + more;
			}
			facesAt = counted.faces;
			heldIn(gl, cardPart);
		}
		if (probe === "parts") {
			const done = waitCard();
			card[cardPart] = (card[cardPart] ?? 0) + done - now;
			from = done;
		}
	};
	if (f.black && !f.warm) {
		return () => {
			gl.viewport(0, 0, W, H);
			gl.clearColor(0.027, 0.024, 0.039, 1);
			gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
			return true;
		};
	}
	if (step?.busy === "in") {
		busyFor(BUSY_MS);
	}
	// (Under test: the frame before finished first, and this one waited
	// for - all of it.)
	const began = timing && !side ? waitCard() : 0;
	from = timing && !side ? began : from;
	const m = bowlMatrix(cam);
	if (sc.on.floor === undefined) {
		sc.on.floor = floorOnto(gl) ?? null;
	}
	const fl = sc.on.floor;
	// The men: each one worked out (the page's own work), then drawn,
	// nearest first.
	sc.on.men ??= menOnto(gl);
	// (Under black, its first frames - see Frame.warm: the programs of the
	// heads with depth made too, all of them, before any such head is in -
	// see heads3d.ts headsOnto. Not the first time one is in sight.)
	if (f.warm && LOOK.head3d) {
		if (sc.on.deep === undefined) {
			sc.on.deep = headsOnto(gl) ?? null;
		}
		if (HAIR3D.on) {
			sc.on.hair ??= hairOnto(gl);
		}
	}
	const men: ManReady[] = [];
	// (Those made ready in this picture before, kept for it: a close-up's man
	// drawn apart over the rest each frame has his own - in one list with
	// the rest, each forgot the other's every frame, all of them made ready
	// again from nothing every frame of a long lens's close-up.)
	const ready = f.shot
		? (sc.readyShot ??= new Map())
		: f.apart
			? (sc.readyApart ??= new Map())
			: sc.ready;
	// The photographers' gear built in Blender, once it is in (see gear.ts):
	// the camera in his hands drawn by it, not by the sculptor (see
	// heldOff). (Not under test without the baskets, table and seats.)
	const gearGl =
		sc.on.men && fl && cut !== "sheet" && cut !== "props"
			? gearReady(gl)
			: undefined;
	// (The court with nothing round it: see arenaNone.ts COURT_ALONE.)
	const alone = !!f.venue?.court && !f.venue.room;
	const still = alone && cut !== "bowl" ? f.arena.still : undefined;
	// (A phone's game, drawn plainly: see detail.ts `plain`.)
	const plain = (!f.venue || alone) && detailNow().plain;
	// (No cameras in anybody's hands then - but those of the men taking
	// pictures of a trophy, right in front of it: the lighter ones.)
	const bareHands = plain && !f.title?.on;
	// Who shows in the floor (his shadows, his reflection) - not a man sat
	// down, nor the four at the table - and who has a pool of shadow round
	// his feet (not those four).
	const open = f.venue?.casts;
	const matte = !!f.venue?.room && !f.venue.court && !open;
	const shines = new Set<ManReady>();
	const pooled = new Set<ManReady>();
	// (One of a scene's crowd of its own - see CrewMember.extra - whose head
	// can wait its turn.)
	const extras = new Set<ManReady>();
	// (Each man's head with depth, those out of sight too - see heads3d.ts
	// headsAhead.)
	const deeps = new Set<HeadDeep>();
	// Those far off (see farMen.ts): the near ones among the rest, the others
	// their pictures - some of them to be drawn this frame. (Not in a pass of
	// its own: their pictures are the frame's.)
	let far: FarFrame | undefined;
	const taken: ManReady[] = [];
	apart(() => {
		if (sc.on.men) {
			const players = f.moment.players;
			const onFloor = new Set(players.map((p) => p.pid));
			if (f.far && f.far.length > 0 && !side && !f.shot && !f.apart) {
				sc.far ??= farOnto(gl);
				far = sc.far.men.next(
					f.far,
					cam,
					f.moment.t,
					players.filter((st) => inSight(cam, st, f.bodyFor(st.pid), false))
						.length,
					MEN_MAX - players.length - (f.crew?.length ?? 0),
					!!f.warm,
				);
			}
			const deckFit = f.venue ? undefined : f.arena.courtside?.deck;
			const all = [
				...players.map((st) => {
					const look = f.lookFor(st.pid);
					return {
						st,
						body: f.bodyFor(st.pid),
						look: f.moment.warm ? warmupLook(look, f.warmups[st.team]) : look,
						table: false,
						slow: false,
						plays: true,
					};
				}),
				...(f.venue && !f.venue.bench
					? []
					: (f.bench ?? benchStates(f, onFloor))
				).map(({ st, warm }) => {
					const look = f.lookFor(st.pid);
					return {
						st: atBenchHeight(st, deckFit),
						body: f.bodyFor(st.pid),
						look: warm ? warmupLook(look, f.warmups[st.team]) : look,
						table: false,
						slow: true,
						plays: true,
					};
				}),
				...(f.crew ?? []).map((c) => ({
					...c,
					st: sideWith(c.st.pid) === undefined ? c.st : atBenchHeight(c.st, deckFit),
					look: gearGl ? heldOff(c.look) : c.look,
					table: atTable(c.st.pid),
					slow: !isOfficial(c.st.pid),
					plays: false,
				})),
				...(far?.near ?? []).map((man) => ({
					st: man.st(),
					body: man.body,
					look: man.look,
					table: false,
					slow: false,
					plays: false,
				})),
			];
			for (const { look } of f.crewAll?.values() ?? []) {
				const head = look.head?.deep;
				if (head) {
					deeps.add(head);
				}
			}
			// (Under test - see bench.ts: every man every frame; or none of them
			// once he is made ready.)
			const every = cut === "every" ? 1 : SLOW_EVERY;
			if (!side) {
				sc.menCount = { made: 0, seen: 0, fresh: 0 };
			}
			// (Under black, its first frames - see Frame.warm: only so many made
			// ready for the first time a frame, the rest the next - each one,
			// the first time, much of the page's work on the frame; all of them
			// at once, on a phone, a second or more of its thread.)
			const menFrom = performance.now();
			// (Shown by a thread of its own, all of them in the one: they are lettered
			// by then - see courtFrames.ts allLettered -, and each frame more is all
			// of the rest of a frame again, a second of a phone's black with a few of
			// them in each.)
			const menMost = sc.apart
				? Infinity
				: farOf(gl)
					? WARM_MEN_FAR_MS
					: WARM_MEN_MS;
			// (Nothing of anybody in the floor of a room of its own.)
			const carpet = !!f.venue?.room && !f.venue.court;
			let fresh = 0;
			let behind = 0;
			for (const one of all) {
				const deep = deepNow(one.look);
				if (deep) {
					deeps.add(deep);
					// (What draws them asked for with the first of them.)
					if (sc.on.deep === undefined && LOOK.head3d) {
						sc.on.deep = headsOnto(gl) ?? null;
					}
				}
				if (!inSight(cam, one.st, one.body, carpet)) {
					continue;
				}
				sc.menCount.seen += 1;
				if (f.warm && !ready.has(one.st.pid)) {
					if (!stilled && fresh > 0 && performance.now() - menFrom > menMost) {
						behind += 1;
						continue;
					}
					fresh += 1;
				}
				const r = readied(
					sc,
					ready,
					cam,
					one,
					cut === "held" ? Infinity : one.slow ? every : 1,
					f.posed ? undefined : f.moment.t,
					f.venue?.lamps,
					f.posed ? undefined : f.way,
				);
				if (carpet && !posedInSight(cam, r)) {
					continue;
				}
				// (On a stage, its floor under him - see scene.ts Venue.)
				r.ground = f.title?.on
					? stageGround(one.st.x, one.st.y)
					: (f.venue?.ground?.(one.st.x, one.st.y) ?? (deckFit ? Math.min(0, one.st.z) : 0));
				// (A player worked up by his game so far: see skin.ts.)
				r.heat = one.plays ? heatNow(f.tl, one.st.pid, f.moment.t) : 0;
				// (His face now, and his head tipped after his eyes: see
				// faceLife.ts.)
				if (f.posed) {
					delete r.face;
				} else if (deep && r.headR > 0) {
					r.face = faceFrame(
						r.face,
						deep,
						f.tl,
						one.st,
						f.moment.t,
						r.heat,
						r.b.q,
						f.moment.ball,
						players,
						r.here,
						r.head,
						!f.way ||
							r.headR > FACE_NEAR_PX ||
							(sc.frame + Math.abs(one.st.pid)) % FACE_EVERY === 0,
					);
				}
				men.push(r);
				if ("extra" in one && one.extra) {
					extras.add(r);
				}
				// (In a room of its own - see Venue.room - nothing of him in its
				// floor but the shade he stands or sits in: carpet. Unless the
				// court is laid in it - Venue.court.)
				if (!one.table) {
					pooled.add(r);
					// (Nor one in close, where he stands under the foot of the
					// picture: his reflection and his shadows further down yet.)
					if (
						!matte &&
						!SAT_ANIMS.has(one.st.anim) &&
						projectTo(f.cam, one.st.x, one.st.y, r.ground, AT0).y < f.cam.viewH
					) {
						shines.add(r);
					}
				}
			}
			// (Those out of sight forgotten.)
			for (const [pid, k] of ready) {
				if (k.seen !== sc.frame) {
					ready.delete(pid);
				}
			}
			if (!side) {
				sc.behind = behind;
			}
			men.sort((a, b) => a.depth - b.depth);
			men.length = Math.min(men.length, MEN_MAX);
			for (const [i, { st, body, look, cam: at, kept }] of (far?.takes ?? [])
				.slice(0, MEN_MAX - men.length)
				.entries()) {
				const deep = deepNow(look);
				if (deep) {
					deeps.add(deep);
					if (sc.on.deep === undefined && LOOK.head3d) {
						sc.on.deep = headsOnto(gl) ?? null;
					}
				}
				// (Made ready in the place of whoever was before him, nothing of that
				// one's kept: not how big he was, his cloth, his face.)
				const into = sc.farReady[i];
				if (into) {
					into.own = -1;
					into.lod = -1;
					into.castLod = -1;
					delete into.cloth;
					delete into.face;
				}
				const r = readyMan(at, st, body, look, into, undefined, f.venue?.lamps);
				sc.farReady[i] = r;
				lodAt(r, kept.k * body.H);
				r.shift = [0, 0];
				r.castA = 0;
				r.heat = 0;
				r.ground = f.venue?.ground?.(st.x, st.y) ?? (deckFit ? Math.min(0, st.z) : 0);
				placed(r, st);
				sc.menCount.made += 1;
				taken.push(r);
			}
		}
	});
	// Where each piece of the gear is: each camera in its man's hands (those
	// drawn), and what each photographer keeps on the floor behind him in
	// the arena.
	const gearOnes: GearOne[] = [];
	if (gearGl) {
		// (Each one's numbers in one of the same arrays each frame.)
		const ofOne = (): Float32Array => {
			const at = (GEAR_AT[gearOnes.length] ??= new Float32Array(PER_ONE));
			at.fill(0);
			return at;
		};
		const kOf = new Map<number, number>();
		for (const man of men) {
			// Just off the floor, a white towel round his neck - unless he
			// has it in his hand.
			const own = man.st.towel === true;
			if (own && !towelInHand(man.st)) {
				const at = ofOne();
				gearOnes.push({
					piece: wornBy(man.st, man.b.sk, man.body, TOWEL_WHITE, at),
					at,
				});
			}
			if (man.st.cap) {
				// (The cap a draft pick is handed, in his hands.)
				const { crown, panel } = man.st.cap;
				const outs = CAP_PIECES.map((piece) => {
					const at = ofOne();
					gearOnes.push({ piece, at });
					return at;
				});
				capBy(
					man.st,
					man.b.sk,
					man.body,
					[benchRgb(crown), benchRgb(panel)],
					outs,
				);
			}
			if (man.st.board || HOLDING.has(man.st.anim)) {
				// What a man on the bench has in his hand (see benchHeld.ts):
				// his bottle, his towel, in his team's color.
				const at = ofOne();
				const piece = heldBy(
					man.st,
					man.b.sk,
					man.body,
					own && towelInHand(man.st)
						? TOWEL_WHITE
						: benchRgb(f.arena.benchColors?.[man.st.team as 0 | 1]),
					at,
				);
				if (piece) {
					gearOnes.push({ piece, at });
				}
				continue;
			}
			if (!HELD.has(man.look) || bareHands) {
				continue;
			}
			const at = ofOne();
			heldAt(man.st, man.b.sk.armR.end, man.b.q, at);
			gearOnes.push({ piece: heldPiece(man.st.pid, plain ? 0 : man.b.k), at });
			kOf.set(man.st.pid, man.b.k);
		}
		if (!f.venue && !plain) {
			for (const c of f.crew ?? []) {
				if (!isPhotographer(c.st.pid)) {
					continue;
				}
				for (const it of floorGearOf(c.st.pid, c.st, kOf.get(c.st.pid))) {
					const at = ofOne();
					at[0] = it.x;
					at[1] = it.y;
					at[3] = it.yaw;
					at[8] = 1;
					at[14] = 1;
					gearOnes.push({ piece: it.piece, at });
				}
			}
		}
	}
	lap("men");
	// What the page would draw over it all: the baskets, and the ball where
	// nobody has it (in a man's hands, his: see drawHands); over all of it,
	// the board over center court, the flashes, the name tag, the lights
	// down for the lineups, the confetti... Drawn by the card itself, what
	// it can (see pen.ts); the rest, and the heads wanting drawing again,
	// painted by the page on its sheet, sent to the card once (see floor.ts
	// PageSheet) - not every frame, on a phone 2 ms however little of it
	// there is. (Sent before anything is drawn this frame: after the drawing
	// had begun, it took longer still - waiting, it seems, on what had been
	// drawn so far.) Under test (see bench.ts): none of it; or all of it on
	// the sheet, the heads every frame, as it was.
	const sheet = sc.sheet;
	const pen = sc.pen;
	const shown = !!fl && cut !== "sheet";
	const penned = cut !== "oldSheet" && sc.on.penGl !== null;
	const { main, ribbon: screen, table: low, basket } = boardsNow(f);
	// The baskets built in Blender, once they are in (see props.ts): drawn
	// by the card among the men - the rims and nets, the clocks' faces left
	// to the pen. (Not somewhere else on the floor, nor under test without
	// them.)
	const baskets =
		shown &&
		penned &&
		!stilled &&
		(!f.venue || f.venue.court) &&
		cut !== "props";
	const built = baskets ? propsReady(gl) : undefined;
	const propsView = { w: W, h: H, blurred: f.blurred };
	// Their rims' nets, built in Blender too (see net.ts): the rims with the
	// baskets, the nets' knots moved as the game has them (see netShape.ts).
	const nets = built ? netReady(gl) : undefined;
	// (In a room's light, where they stand in one - see Venue.tint: as much
	// less light on them as shows them that much dimmer.)
	const tinted = f.venue?.tint;
	const builtLook = built
		? {
				...propsLookOf(f, basket),
				rimPx: RIM_MIN_CSS * (f.cssPx ?? 1),
				...(tinted
					? { light: ((tinted[0] + tinted[1] + tinted[2]) / 3) ** 2.5 }
					: f.title?.on
						? { light: 1 - 0.65 * houseDown(f.title.stage, f.title.t) }
						: {}),
			}
		: undefined;
	// And the scorer's table, the rows behind it (see props.ts).
	const tableLook =
		shown && penned && !f.venue && cut !== "props"
			? tableLookOf(f, low)
			: undefined;
	// Select the same furniture as the seat layout, including during
	// warmup. The baskets stay on the wood in either case.
	const barn = f.arena.courtside?.furniture === "barn";
	const table = tableLook
		? propsReady(gl, barn ? "barn-sideline" : "sideline")
		: undefined;
	// And the seats on the floor: the chairs, the steps, the coolers.
	const seatsLook =
		shown && penned && !f.venue && cut !== "props"
			? courtsideLookOf(f)
			: undefined;
	// And the people in them, and at the table (see courtsidePeople.ts): the
	// seats not till they are there to sit in them - or can't be had.
	const people = seatsLook || tableLook ? peopleReady(gl, !!f.warm) : undefined;
	const seatsIn = seatsLook
		? propsReady(gl, barn ? "barn-courtside" : "courtside")
		: undefined;
	const seats = people === undefined ? undefined : seatsIn;
	// And what is on the table and round the benches: the monitors, the
	// towels, the coolers, the bottles.
	const thingsLook =
		shown && penned && !f.venue && cut !== "props"
			? extrasLookOf(f)
			: undefined;
	const things = thingsLook
		? propsReady(gl, barn ? "barn-extras" : "extras")
		: undefined;
	// The board over center court built in Blender (see scoreboard.ts), its
	// screens brought up to date. (Not under test without the stands.)
	const jb = f.arena.jumbotron;
	const boarded =
		shown &&
		penned &&
		!f.venue &&
		!!jb?.board &&
		cut !== "bowl" &&
		cut !== "board";
	const board =
		boarded && jb?.board ? boardReady(gl, jb.board, jb.own) : undefined;
	const boardSeen =
		!!board &&
		// Match the Canvas tracking view without changing perspective replays.
		!(jb?.board === "barn" && cam.upright) &&
		boardInSight(m, board) &&
		!boardInTheWay(cam, board.data);
	if (!side) {
		sc.boardSent = 0;
		sc.clocksSent = 0;
	}
	// During the Barn's tracking view, prime the hidden board a couple of
	// regions per frame so the first wide shot doesn't cut to black panels.
	if (board && jb && (boardSeen || (jb.board === "barn" && cam.upright))) {
		const live = {
			...(f.score ? { score: f.score } : {}),
			clock: f.clock ?? "",
			period: f.period ?? "",
			...(f.fouls
				? {
						fouls: homeLast(f.fouls.fouls),
						bonus: homeLast(f.fouls.bonus),
					}
				: {}),
			...(f.men && LISTS_MEN.has(jb.board)
				? {
						men: homeLast(f.men).map((five) =>
							five.map(({ pid, pf, pts, last }) => ({
								no: f.lookFor(pid)?.jerseyNumber ?? "",
								pf,
								pts,
								last,
							})),
						) as [BoardMan[], BoardMan[]],
						...(f.sums ? { sums: homeLast(f.sums) } : {}),
					}
				: {}),
		};
		const alt = boardAlt(f.moment.t);
		sc.boardSent += boardPaint(gl, board, {
			pic: (name) => boardPicture(jb, name, main, alt, live, screen),
			owner: jb,
			primeOnly: !boardSeen,
		});
	}
	// And the clocks on the backs of the stanchions (with the baskets: not
	// under test without them).
	const clocked =
		shown &&
		penned &&
		!f.venue &&
		!f.arena.bowl?.hung &&
		!stilled &&
		cut !== "props" &&
		cut !== "board";
	const clocks = clocked ? boardReady(gl, "clocks") : undefined;
	// (What of the arena it wanted it didn't have yet - see Scene.coming;
	// the bowl and the light on the floor told it as they are drawn.)
	const coming =
		baskets && !built
			? "baskets"
			: built && !nets
				? "nets"
				: tableLook && !table
					? "scorer's table"
					: seatsLook && !seats
						? people === undefined
							? "courtside people"
							: "courtside seats"
						: thingsLook && !things
							? "courtside things"
							: boarded && !board
								? "scoreboard"
								: clocked && !clocks
									? "shot clocks"
									: undefined;
	// (A pass of its own: the frame's, as it had it - see `side`.)
	const wants = (what: string) => {
		if (!side) {
			sc.coming ??= what;
		}
	};
	if (!side) {
		sc.coming = coming;
	}
	if (clocks && boardInSight(m, clocks)) {
		const game = f.clock ?? "";
		const shot = f.shotClock;
		sc.clocksSent += boardPaint(gl, clocks, {
			pic: (name) => stanchionClockPicture(name, game, shot),
			owner: STANCHION_CLOCKS,
		});
	}
	sheetBegin(sheet);
	penBegin(pen);
	// Somewhere else on the floor (draft night): the stands and its own
	// floor at the back of it all, laid down first; what stands among the
	// men drawn among them (see venueOn).
	const venue = shown && penned ? venueOn(f, pen, screen) : undefined;
	if (venue) {
		penPut(pen, cam, venue.back);
	}
	const penBack = pen.ops.length;
	const under =
		shown && !stilled
			? // (The furthest first: what is see-through over what is behind it.)
				[
					...hoopsAndBalls(f, basket, !!built, !!nets),
					...(venue?.among ?? []),
				].toSorted((a, b) => b.depth - a.depth)
			: [];
	const hoops = itemsPut(sheet, cam, penned ? penPut(pen, cam, under) : under);
	const penUnder = pen.ops.length;
	const paper = shown && penned ? confettiOf(f) : [];
	const papered = paper.length > 0 && confettiReady(gl);
	const paperView = {
		phone: coarseHere(),
		eye: cam.pos,
		right: cam.right,
		up: cam.up,
		px: cam.f,
		least: PAPER_MIN_CSS * (f.cssPx ?? 1),
		tint: f.venue?.tint ?? WHITE,
	};
	// A title won: what it is presented on, and the trophy, made ahead of it
	// - and where it is now (see titleSet.ts).
	const titled = titleOf(f, gl, men);
	const above =
		shown && !stilled ? overlays(f, main, !!board, paper.length > 0) : [];
	const over = itemsPut(sheet, cam, penned ? penPut(pen, cam, above) : above);
	lap("pen");
	// (A man whose head is a shape with depth - see heads3d.ts - has none
	// for the page to draw.)
	const hd = headsPut(
		sc,
		f,
		men.filter(({ look }) => !headWithDepth(look)),
		extras,
		cut === "sheet"
			? "none"
			: cut === "oldSheet"
				? "old"
				: hoops.length + over.length > 0
					? "sent"
					: "due",
	);
	sheetPaint(sheet);
	lap("paint");

	// THE CARD'S OWN PART.
	return () => {
		turnOn(gl, sc);
		if (gpuLost(sc)) {
			return false;
		}
		from = performance.now();
		if (!side) {
			sc.speedMs = undefined;
		}

		// Now and then (see resolution.ts lookAfter), this frame waited for once it is all
		// handed over (from now: the frame before still on the card counted
		// in it, the card's time on a frame not thought less of than it is) -
		// or the frame before finished first, and the card waited for after
		// each part of this one as well.
		let wholeFrom = from;
		if (side) {
			// (Never timed in a pass of its own - see `side`.)
		} else if (step?.free) {
			// (Under test, every so many frames: the frame before finished
			// first, and this one waited for - the card's own time on it
			// alone, each way: see bench.ts.)
			sc.tested += 1;
			if (sc.tested % BENCH_CARD_EVERY === 0) {
				probe = "whole";
				from = waitCard();
				wholeFrom = from;
			}
		} else if (
			!step &&
			!f.warm &&
			(sc.waits || farOf(gl)) &&
			from - sc.cardAt >
				(sc.soon
					? CARD_LOOK_MS
					: lookAfter(sc.looked.px === W * H ? sc.looked.n : 0))
		) {
			// (Never one of its first frames, under black: the card still
			// making its programs ready, the page made to wait them out - on a
			// phone, seconds - and nothing learned of its time on a frame.)
			sc.looks += 1;
			if (sc.looked.px !== W * H) {
				sc.looked = { px: W * H, n: 0 };
			}
			sc.looked.n += 1;
			const there = farOf(gl);
			if (there) {
				// (The card on the page's thread: timed there, told here once it
				// has been - see far/farCard.ts.)
				const px = W * H;
				sc.cardAt = from;
				there.time((took) => {
					sc.whole = { ms: took, px, at: performance.now() };
				});
			}
			// (Not each part while the picture's size is in question: the
			// whole of it, each time.)
			probe = there
				? undefined
				: !sc.soon && sc.logged && sc.looks === CARD_PARTS_AT
					? "parts"
					: "whole";
			if (probe === "parts") {
				from = waitCard();
			}
			wholeFrom = from;
		}
		sheetSend(gl, sheet);
		// (Which way it went - see floor.ts sheetWay.)
		lap(["send", "sendC", "sendP"][sheetWay(sheet)]!);
		headsKept(sc, hd);
		// (A ball has no points of its own: nothing but balls to draw counts.)
		if (pen.ops.length > 0) {
			sc.on.penGl ??= penOnto(gl) ?? null;
			if (sc.on.penGl) {
				penSend(gl, sc.on.penGl, pen);
			}
		}
		// What the boards round the floor show, the first time they show it,
		// sent to the card ahead of the picture (see bowlGl.ts paint).
		gl.activeTexture(gl.TEXTURE0);
		if (fl && !f.venue) {
			floorScreens(f.arena, low, !!(table && tableLook), (img) =>
				floorSent(gl, fl, img),
			);
		}
		propsSend(gl, built ? builtLook : undefined);
		propsSend(gl, table ? tableLook : undefined);
		propsSend(gl, seats ? seatsLook : undefined);
		propsSend(gl, things ? thingsLook : undefined);
		lap("keep");
		// The men's reflections in the floor, each over each pixel once (see
		// `once`: each a mark of his own where he is drawn, none drawn where
		// it is), blended in.
		const onceOf = () => {
			let ref = 0;
			return () => {
				ref += 1;
				if (ref > 255) {
					gl.clear(gl.STENCIL_BUFFER_BIT);
					ref = 1;
				}
				gl.stencilFunc(gl.NOTEQUAL, ref, 0xff);
			};
		};
		const shineOn = (g: MenGl, glossy: boolean, once: () => void) => {
			gl.enable(gl.STENCIL_TEST);
			gl.stencilOp(gl.KEEP, gl.KEEP, gl.REPLACE);
			gl.enable(gl.BLEND);
			gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
			gl.depthMask(false);
			gl.depthFunc(gl.ALWAYS);
			gl.enable(gl.CULL_FACE);
			gl.cullFace(MIRRORED_CULL);
			const can = menPaint(
				gl,
				g,
				3,
				(glossy ? SHINE_SOFT : SHINE) * (f.venue?.shine ?? 1),
				cut === "plain",
			);
			for (let i = can ? men.length - 1 : -1; i >= 0; i--) {
				const man = men[i]!;
				if (!shines.has(man) || cut === "shine") {
					continue;
				}
				once();
				drawMan(gl, g, man, true);
			}
			gl.disable(gl.CULL_FACE);
			gl.depthFunc(gl.LEQUAL);
			gl.disable(gl.STENCIL_TEST);
		};
		// The pictures of the people round the floor asked for last frame, taken
		// (see peoplePictures.ts).
		if (people && peopleTaken(gl, !!f.warm)) {
			gl.bindFramebuffer(gl.FRAMEBUFFER, sc.target ?? null);
			gl.viewport(0, 0, W, H);
			if (sc.on.men) {
				menUnknown(sc.on.men, true);
			}
		}
		// Their heads with depth, those that have one (see heads3d.ts). (`finer`:
		// drawn so many times as big as they are kept - see farMen.ts.)
		const headsOf = (of: readonly ManReady[], finer = 1) =>
			of.flatMap((man): HeadDrawn[] => {
				const deep = deepHere(sc, man);
				return deep && man.row >= 0
					? [
							{
								deep,
								row: man.row,
								at: man.here,
								pose: man.face?.pose ?? man.head,
								see: man.see,
								lit: man.lit,
								skin: css(man.look.skin),
								r: (man.headR * (f.blurred ? BLURRED_HEADS : 1)) / finer,
								heat: man.heat,
								marks: man.marks || undefined,
								cap: man.look.champCap || undefined,
								face: man.face?.face,
								own: man.look.own || undefined,
								off:
									man.st.offHead &&
									offPose(man.st.offHead, man.face?.pose ?? man.head),
								offHand: man.st.offHead?.hand,
							},
						]
					: [];
			});
		// (`again`: more of the same frame's - see farMen.ts. Whether all that is
		// on them is there to be drawn yet.)
		const drawHeads = (
			on: HeadsGl,
			g: MenGl,
			heads: readonly HeadDrawn[],
			view: Float32Array,
			again = false,
		): boolean => {
			on.hold = sc.holdClose;
			const tint = f.venue?.tint ?? WHITE;
			const bones = LOOK.shade && !g.unshaded ? g.bones : null;
			headsDeepDraw(
				gl,
				on,
				heads,
				view,
				tint,
				LOOK.light,
				bones,
				(marks) => marksOn(gl, g, marks),
				coarseHere()
					? PHONE_HEADS - (OWN_KIT?.facesOnHeads(heads) ?? 0)
					: Infinity,
				again,
			);
			const worn =
				OWN_KIT?.onHeads(
					gl,
					heads,
					view,
					tint,
					LOOK.light,
					bones,
					coarseHere(),
				) ?? true;
			// Their hair, for those whose heads were built bald for it (see
			// hair3d.ts).
			if (HAIR3D.on && cut !== "hair") {
				sc.on.hair ??= hairOnto(gl);
				hairDraw(gl, sc.on.hair, heads, view, tint, LOOK.light);
			}
			menUnknown(g, true);
			return worn;
		};
		// THE MEN'S PART AHEAD OF THE PICTURE: their numbers for this frame
		// sent (see menRows) and - lit as a render has them - their
		// reflections and the shadows they cast drawn on the small sheet laid
		// over the floor (see softOf), before any of the picture itself is
		// drawn: the picture begun once and drawn through to its end, not
		// put away for the sheet (or for the numbers, on a card that sends
		// them by a copy of its own) and fetched back - on a phone's card, all
		// of it each time: every pixel four times over and how near each is.
		// (Drawn between the floor and the men, as they were till 2026-12-01,
		// on Alex's iPhone: the men 11 to 16 ms of the card's time on a frame
		// of 1.2 million pixels.)
		let menAt:
			| {
					g: MenGl;
					rows: ManReady[];
					soft: Soft | undefined;
					glossy: boolean;
			  }
			| undefined;
		if (sc.on.men && cut !== "men") {
			const g = sc.on.men;
			// (Under a test of the card, drawn the old way or as they are -
			// see menVert.)
			menWork(gl, g, cut === "oldWork", step !== undefined);
			g.full = cut === "full";
			g.coarse = cut === "coarse" ? 1 : 0;
			g.unshaded = cut === "shade";
			// (The page's sheet and the heads have had the card's texture
			// units.)
			menUnknown(g, true);
			// Each man's shadows: so far across the floor and toward the camera
			// for each foot up, and so dark - none for a man sat down, nor one
			// all of his height off the floor.
			for (const man of men) {
				const lift =
					Math.max(0, man.here[2] - man.ground) / (man.body.H * 1.05);
				// (Under a room's rows of lamps, none to speak of: the pool
				// round his feet alone.)
				man.castA =
					shines.has(man) && lift < 1 && (!f.venue?.room || open)
						? (open?.alpha ?? CAST_ALPHA) * (1 - lift)
						: 0;
				for (const [k, [lean, run]] of CASTS.slice(0, 2).entries()) {
					man.cast.set(
						open?.ways[k] ?? castOf(cam, man.here, man.ground, lean, run),
						k * 2,
					);
				}
			}
			shareFaces(
				men,
				// (On a phone, a team on a stage in two pictures of the one -
				// see focus.ts focusSplit - no more of them than in one.)
				f.blurred
					? coarseHere() && f.titleParts
						? STAGE_FACES / 3
						: BLURRED_FACES
					: coarseHere()
						? // (A whole team of them on a stage, and the stage: a few less.)
							f.title?.on
							? f.titleParts && !f.titleParts.stage
								? (STAGE_FACES * 2) / 3
								: STAGE_FACES
							: PHONE_FACES
						: Infinity,
			);
			const ordered = menRows(
				gl,
				g,
				taken.length > 0 ? [...men, ...taken] : men,
				cut !== "rows",
			);
			const rows =
				taken.length > 0
					? ordered.filter((man) => !taken.includes(man))
					: ordered;
			lap("under", "rows");
			// Those far off whose pictures are to be drawn anew, drawn (see
			// farMen.ts): each as any man is, he alone.
			if (far && sc.far) {
				if (taken.length > 0) {
					menTint(gl, g, f.venue?.tint ?? WHITE);
					farTaken(gl, sc.far, far.takes.slice(0, taken.length), (i) => {
						const man = taken[i]!;
						const { cam: at, kept, on: strip } = far!.takes[i]!;
						const view = bowlMatrix(at);
						menUnknown(g, true);
						menCamera(gl, g, view);
						menPaint(gl, g, 0);
						gl.enable(gl.CULL_FACE);
						gl.cullFace(BODY_CULL);
						drawMen(gl, g, [man]);
						gl.disable(gl.CULL_FACE);
						const heads = headsOf([man], FAR_FINER);
						const on = sc.on.deep;
						const all =
							heads.length > 0 && on
								? drawHeads(on, g, heads, view, true)
								: !LOOK.head3d;
						gl.enable(gl.BLEND);
						gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
						drawAllHands(gl, g, [man], strip.w, strip.h);
						gl.disable(gl.BLEND);
						gl.bindVertexArray(null);
						if (!all) {
							// (What draws them, or his own, still to come.)
							sc.far!.men.drop(kept);
						}
					});
					gl.bindFramebuffer(gl.FRAMEBUFFER, sc.target ?? null);
					gl.viewport(0, 0, W, H);
					menUnknown(g, true);
				}
				farSend(gl, sc.far, far.n);
				lap("under", "far");
			}
			menCamera(gl, g, m);
			// What is laid over the floor under them - their reflections in it,
			// soft pools of shadow round their feet, the shadows they cast - each
			// over each pixel once (see once), blended in, behind all of them.
			// (The shadows drawn a third the size and laid over the floor drawn
			// back up, soft-edged, as a shadow is - see softOf - all at once.
			// Sharp, if that can't be: one at a time. Lit as a render has it -
			// see look.ts - their reflections on that small sheet too, under
			// the shadows: soft in the floor's polish, not a mirror's.)
			// (Not in a shot in focus on a man - see focus.ts: the floor is in
			// the soft picture laid down under him.)
			// (Nor in a room with no court in it, nothing cast on its floor or
			// shown in it: no sheet, and none laid over the picture.)
			const soft =
				cut === "casts" || f.venue?.focus || matte
					? undefined
					: softOf(sc, W, H);
			// (The sheet, made anew, was on the card's first texture unit.)
			menUnknown(g, false);
			const glossy = soft !== undefined && LOOK.light;
			if (glossy) {
				gl.bindFramebuffer(gl.FRAMEBUFFER, soft.fb);
				gl.viewport(0, 0, soft.w, soft.h);
				gl.disable(gl.SCISSOR_TEST);
				gl.clearColor(0, 0, 0, 0);
				gl.clearDepth(1);
				gl.clearStencil(0);
				// (Cleared only where the depth may be written.)
				gl.depthMask(true);
				gl.clear(
					gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT | gl.STENCIL_BUFFER_BIT,
				);
				gl.enable(gl.DEPTH_TEST);
				// (Under test, neither: see bench.ts.)
				if (cut !== "under" && !plain && shines.size > 0 && !open) {
					shineOn(g, true, onceOf());
				}
				lap("under", "shine");
				// The shadows, over their reflections.
				gl.enable(gl.BLEND);
				gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
				gl.depthMask(true);
				gl.depthFunc(gl.NOTEQUAL);
				if ((!f.venue?.room || open) && cut !== "under") {
					// (A game drawn plainly, their reflections with them.)
					drawCasts(
						gl,
						g,
						rows,
						plain && cut !== "shine" ? SHINE_SOFT * (f.venue?.shine ?? 1) : 0,
					);
				}
				if (far && sc.far && open) {
					farCasts(gl, sc.far, m, cam, open);
					menUnknown(g, true);
				}
				gl.depthFunc(gl.LEQUAL);
				gl.disable(gl.BLEND);
				gl.bindFramebuffer(gl.FRAMEBUFFER, sc.target ?? null);
				gl.viewport(0, 0, W, H);
				lap("under", "casts");
			}
			menAt = { g, rows, soft, glossy };
		}
		const look = bowlLookOf(f);
		// (Sat in one of its seats: whoever is round him there himself.)
		const round =
			look && cam.seat !== undefined && people
				? f.arena.bowl!.round?.(
						cam.seat,
						(detailNow().lean ? ROUND_SEAT_LEAN : ROUND_SEAT).far,
						(detailNow().lean ? ROUND_SEAT_LEAN : ROUND_SEAT).most,
					)
				: undefined;
		if (round) {
			look!.round = round.within;
		}
		const bowl =
			look !== undefined &&
			cut !== "bowl" &&
			paintBowlOn(gl, cam, f.arena.bowl!.data, look, W, H);
		if (look !== undefined && cut !== "bowl" && (!bowl || bowlComing(gl))) {
			wants("bowl");
		}
		// (Its file still on its way: what draws it made meanwhile.)
		if (!f.venue && f.arena.bowlSoon && cut !== "bowl") {
			bowlAhead(gl);
			wants("bowl");
		}
		const among = !!bowl && cam.seat !== undefined;
		// Or a room of its own (see Venue.room), the men to go behind what of
		// it is in front of them - a board of its own showing the game.
		f.venue?.board?.(f.score, f.clock ?? "", f.period ?? "");
		const roomed =
			!bowl &&
			cut !== "bowl" &&
			!!f.venue?.room?.(
				gl,
				cam,
				W,
				H,
				{
					court: f.arena.court,
					around: f.arena.around,
					apron: f.apron ?? f.padColor,
				},
				f.moment.t,
			);
		// (A room still coming: waited for under black.)
		apart(() => {
			if (f.venue?.room && !roomed && cut !== "bowl") {
				wants("room");
			}
			if (!bowl && !roomed) {
				gl.viewport(0, 0, W, H);
				gl.clearColor(0.027, 0.024, 0.039, 1);
				gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
				// (The building round the court alone, as one picture: see still.ts.)
				if (still) {
					stillDraw(still.of, m, still.look, nearIn(cam, still.of.shape.y1));
					lap("bowl");
				}
			}

			gl.disable(gl.BLEND);
			gl.disable(gl.CULL_FACE);
			gl.enable(gl.DEPTH_TEST);
			gl.depthMask(true);

			// Somewhere else on the floor (draft night): its stands and its own
			// floor, as the page lays them down (see venueOn) - no court.
			if (f.venue && !alone) {
				if (penBack > 0 && sc.on.penGl) {
					penDraw(gl, sc.on.penGl, pen, cam, W, H, 0, penBack, true);
				}
			} else {
				// The floor round the court and the court: over the bowl's own floor,
				// whatever it is (as the page's drawing lays them over it) - but
				// behind the floor seats past its ends, if the bowl has them, and
				// whoever sits in them (see bowl.py FLOOR SEATS), tested against
				// the bowl only (each layer of it on the last).
				const endsBack = bowlEndsBack(
					bowl ? f.arena.bowl!.data : undefined,
					FLOOR_EDGE.x0,
				);
				// From a seat in the stands, behind all that is between it and the
				// floor: the rows down in front, their heads, a rail, a deck over it.
				const behind = endsBack || among;
				gl.depthFunc(behind ? gl.LEQUAL : gl.ALWAYS);
				gl.depthMask(!behind);
				if (among) {
					gl.clearStencil(0);
					gl.clear(gl.STENCIL_BUFFER_BIT);
					gl.enable(gl.STENCIL_TEST);
					gl.stencilFunc(gl.ALWAYS, 1, 0xff);
					gl.stencilOp(gl.KEEP, gl.KEEP, gl.REPLACE);
				}
				// (Tested, it is still over the bowl's own floor where that lies
				// level with it - a gym's, Cameron Indoor's, its wood out to the
				// walls under the court too - nudged that little nearer.)
				if (behind) {
					gl.enable(gl.POLYGON_OFFSET_FILL);
					gl.polygonOffset(-2, -8);
				}
				gl.useProgram(sc.on.flat.p);
				gl.uniformMatrix4fv(sc.on.flat.u("uM"), false, m);
				gl.uniform1i(sc.on.flat.u("uPic"), 0);
				gl.bindVertexArray(sc.on.flatVao);
				// (Each side of it the color along that side of the court - see
				// floorAround.ts. In the bowl, its corners rounded as its stands
				// are.)
				const corner = floorCorner(
					bowl ? f.arena.bowl!.data : undefined,
					FLOOR_EDGE.x0,
				);
				// The light on it, baked in Blender (see props.py bake_floor): the
				// court lights' pools, the shade of what stands on it, the dark in
				// under it - in the bowl, whose floor it is, with all that stands
				// on it there to stand in its shade (dark in under each). Or, till
				// it is in or elsewhere, darker toward the foot of the stands, the
				// floor running on in under them. And the lights over it in its
				// polish, its boards (see floorLit.ts) - all in the one pass that
				// lays it down.
				// The shared lightmap contains shadows from flat-floor furniture.
				const deck = f.arena.courtside?.deckEdge;
				const lit =
					!deck && !!bowl && (!!built || stilled) && !!table && !!seats && !!things;
				const lightIn = lit && floorLightOn(sc.on);
				if (lit && !lightIn) {
					wants("floor light");
				}
				const { u } = sc.on.flat;
				const court = f.arena.court;
				gl.uniform1i(u("uLight"), FLOOR_LIGHT_UNIT);
				// WebGL validates both floating-point samplers even for a solid
				// apron or an unlit deck. Earlier passes can leave integer maps.
				gl.activeTexture(gl.TEXTURE0 + FLOOR_LIGHT_UNIT);
				gl.bindTexture(gl.TEXTURE_2D, lightIn ? sc.on.light : null);
				if (menAt) {
					menUnknown(menAt.g, true);
				}
				gl.uniform1f(
					u("uLit"),
					lightIn ? (f.arena.bowl?.data.down.floor ?? 1) : 0,
				);
				gl.uniform1f(u("uBare"), f.arena.bowl?.hung ? 1 : 0);
				gl.uniform3f(u("uEye"), cam.pos.x, cam.pos.y, cam.pos.z);
				gl.uniform1f(u("uSheen"), FLOOR_SHEEN);
				gl.uniform1f(u("uBoards"), 0);
				const around = f.arena.around;
				// (Not under the court's picture: a little in from its edge.)
				const hole = court && {
					x0: court.x + 0.5,
					y0: court.y + 0.5,
					x1: court.x + court.w - 0.5,
					y1: court.y + court.h - 0.5,
				};
				if (around) {
					floorPic(sc, "around", around.canvas);
				} else {
					gl.activeTexture(gl.TEXTURE0);
					gl.bindTexture(gl.TEXTURE_2D, null);
				}
				const apron = around ? undefined : css(f.apron ?? f.padColor);
				if (deck) {
					flatQuad(sc, FLOOR_EDGE, deck, apron && [apron[0], apron[1], apron[2]]);
				} else {
					floorFan(sc, corner, hole, apron && [apron[0], apron[1], apron[2]]);
				}
				const picture = court && {
					x0: court.x,
					y0: court.y,
					x1: court.x + court.w,
					y1: court.y + court.h,
				};
				if (court && picture) {
					courtPic(sc, court.canvas);
					gl.uniform1f(u("uBoards"), court.boards ?? 0);
					flatQuad(sc, picture, deck);
				}
				gl.uniform1f(u("uSheen"), 0);
				const shade = lightIn || deck ? undefined : floorShade(FLOOR_EDGE, corner);
				if (shade) {
					gl.enable(gl.BLEND);
					gl.blendFunc(gl.SRC_ALPHA, gl.ONE_MINUS_SRC_ALPHA);
					floorPic(sc, "shade", shade.canvas);
					floorFan(sc, corner, undefined);
					gl.disable(gl.BLEND);
				}
				gl.disable(gl.POLYGON_OFFSET_FILL);
				// (Where the floor is what he sees, it is behind all that is on it,
				// as for any camera - and only there: the rest of the building
				// stays in front of what is behind it.)
				if (among) {
					gl.stencilFunc(gl.EQUAL, 1, 0xff);
					gl.stencilOp(gl.KEEP, gl.KEEP, gl.ZERO);
					gl.colorMask(false, false, false, false);
					gl.depthFunc(gl.ALWAYS);
					gl.depthMask(true);
					gl.depthRange(1, 1);
					if (deck) {
						flatQuad(sc, FLOOR_EDGE, deck, [0, 0, 0]);
					} else {
						floorFan(sc, corner, hole, [0, 0, 0]);
						if (picture) flatQuad(sc, picture);
					}
					gl.depthRange(0, 1);
					gl.colorMask(true, true, true, true);
					gl.disable(gl.STENCIL_TEST);
				}
			}
			gl.depthFunc(gl.LEQUAL);
			gl.depthMask(true);
			// (All of that behind everything on it, as the page lays it down first:
			// what is in front of what is only among the men, the baskets and the
			// table they stand in front of - not, say, the floor in front of the
			// basket's stand, nearer than its rim, hiding the foot of it. Not a
			// room's: its seats are in front of the men in them.)
			if (!roomed && !among) {
				gl.clear(gl.DEPTH_BUFFER_BIT);
			}
			lap("bowl");
			// Round it: the table, the seats on the floor, the benches, the boards'
			// shine (as the page's drawing has them - see scene.ts dressFloor); the
			// court's lines; the lights' glints in the floor.
			if (fl && !f.venue) {
				// (The table built in Blender first, so the people at it and
				// behind it go behind what of it is in front of them.)
				const tabled = !!(table && tableLook);
				const seated = !!(seats && seatsLook);
				// (First, the front rows of the stands the camera is up in: in
				// front of all of it.)
				const stands = f.arena.bowl;
				const rows =
					bowl && look && stands && !nearShown(cam, stands.data)
						? nearRowsInView(cam, stands.data)
						: 0;
				if (rows > 0) {
					nearRowsOn(gl, cam, stands!.data, look!, m, rows, W);
				}
				propsDrawn(
					gl,
					[
						...(table && tableLook ? [[table, tableLook] as const] : []),
						...(seats && seatsLook ? [[seats, seatsLook] as const] : []),
						...(things && thingsLook ? [[things, thingsLook] as const] : []),
					],
					m,
					false,
					propsView,
				);
				if (people) {
					const here = everybody(
						seated && f.arena.courtside
							? cam.seat
								? butFor(f.arena.courtside.fans, cam.seat)
								: f.arena.courtside.fans
							: undefined,
						tabled ? tablePeopleOf(f) : undefined,
						rows > 0 ? stands!.front : round?.people,
					);
					peopleDraw(gl, people, here, m, courtsideNow(f), {
						...propsView,
						light: stands?.data.down.seats ?? 1,
						sat: among,
						rows: round ? round.people.length : rows,
						taken:
							rows > 0 || round
								? takenAt(stands!.crowd, shareAt(stands!.crowd, look!.full))
								: 0,
						lit:
							rows > 0 ? rowsLight(stands!.data.rows, rows).rows : round?.lit,
					});
					if (sc.on.men) {
						menUnknown(sc.on.men, true);
					}
				}
				if (tabled || seated) {
					lap("props");
				}
				const painter = floorPainter(gl, fl, cam);
				// (The people in the seats, where they are not to be the ones made
				// in Blender: under black, painted there and then.)
				dressFloor(
					f,
					painter,
					low,
					() => {},
					tabled,
					seated,
					seatsLook ? "never" : f.warm ? "now" : "soon",
				);
				floorDraw(gl, fl, m, tabled || seated);
				if (f.lineInk.all) {
					linesDraw(
						gl,
						fl,
						m,
						propsView,
						f.lineInk,
						f.collegeLines,
						true,
						f.arena.court?.mid,
					);
				}
			} else if (fl && (roomed || alone) && f.venue?.court && f.lineInk.all) {
				// (A room with the court in it, or the court alone - see Venue.court:
				// its lines.)
				linesDraw(
					gl,
					fl,
					m,
					propsView,
					f.lineInk,
					f.collegeLines,
					false,
					f.arena.court?.mid,
				);
			}
			// (The house lights down over all of that, and the stage: see
			// titleSet.ts. The confetti lies in the light round it.)
			if (titled) {
				titleStageDraw(gl, titled, m, cam.pos, f.titleParts);
				if (sc.on.men) {
					menUnknown(sc.on.men, true);
				}
			}
			// The confetti lying on it (see confetti.ts).
			if (papered && floorNear(cam) && !f.titleParts) {
				for (const c of paper) {
					confettiDraw(gl, m, c, "floor", paperView);
				}
			}
			lap("floor");
			// The board over center court (see scoreboard.ts), solid: after the
			// floor (laid down flat over all else), before the men (who go in
			// front of it from under it).
			if (board && boardSeen) {
				boardDraw(gl, board, m, cam, !!jb && gardenScreens(jb));
				if (sc.on.men) {
					menUnknown(sc.on.men, true);
				}
				lap("board");
			}
			if (clocks && boardInSight(m, clocks)) {
				boardDraw(gl, clocks, m, cam);
				if (sc.on.men) {
					menUnknown(sc.on.men, true);
				}
				lap("clocks");
			}
			// The baskets built in Blender (see props.ts), solid: over the men's
			// reflections and shadows on the floor, which run on in under them; in
			// front of the men behind them, behind the men in front.
			let propped = false;
			const drawBuilt = () => {
				if (propped) {
					return;
				}
				propped = true;
				let drew = false;
				// (What stands on the floor in front of the building's picture: over the
				// shadows on the floor, behind whoever is in front of it.)
				if (still) {
					stillFront(still.of, m, still.look, cam.pos);
					drew = true;
				}
				// (All of a room but its floor - see Venue.court - first: the
				// baskets stand in it.)
				if (roomed && f.venue?.roomOver) {
					f.venue.roomOver(gl, cam, W, H);
					drew = true;
				}
				if (built && builtLook) {
					propsDraw(gl, built, m, builtLook, false, propsView);
					drew = true;
				}
				if (drew) {
					if (sc.on.men) {
						menUnknown(sc.on.men, true);
					}
					lap("props");
				}
			};

			if (menAt) {
				const { g, rows, soft, glossy } = menAt;
				// (The bowl and the floor have had the card's texture units.)
				menUnknown(g, true);
				const pool = () => {
					if (fl) {
						pools(
							sc,
							fl,
							f,
							men.filter((man) => pooled.has(man)),
							m,
						);
					}
					lap("under", "pools");
					menUnknown(g, false);
				};
				if (glossy) {
					// (The pools, then the sheet over them - drawn ahead.)
					pool();
				} else {
					// (Sharp, on the picture itself - or the shadows soft on the
					// sheet still, the reflections not: the picture put away for it.)
					const once = onceOf();
					gl.clearStencil(0);
					gl.clear(gl.STENCIL_BUFFER_BIT);
					// (Not over the heads in front, if he is sat among them.)
					if (!matte && !plain && !among && !open) {
						shineOn(g, false, once);
					}
					lap("under", "shine");
					pool();
					gl.enable(gl.BLEND);
					gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
					gl.depthMask(false);
					if (cut === "casts") {
						// (Under test, none.)
					} else if (soft) {
						gl.depthMask(true);
						gl.bindFramebuffer(gl.FRAMEBUFFER, soft.fb);
						gl.viewport(0, 0, soft.w, soft.h);
						gl.clearColor(0, 0, 0, 0);
						gl.clearDepth(1);
						// (Cleared only where the depth may be written.)
						gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
						gl.depthFunc(gl.NOTEQUAL);
						if (!f.venue?.room || open) {
							drawCasts(gl, g, rows);
						}
						gl.depthMask(false);
						gl.depthFunc(gl.LEQUAL);
						gl.bindFramebuffer(gl.FRAMEBUFFER, sc.target ?? null);
						gl.viewport(0, 0, W, H);
					} else {
						gl.enable(gl.STENCIL_TEST);
						for (const man of men) {
							if (man.castA <= 0) {
								continue;
							}
							for (const k of [0, 1]) {
								once();
								drawCast(gl, g, man, k);
							}
						}
						gl.disable(gl.STENCIL_TEST);
					}
				}
				if (soft) {
					gl.disable(gl.CULL_FACE);
					gl.disable(gl.STENCIL_TEST);
					gl.enable(gl.BLEND);
					gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
					gl.depthMask(false);
					// (As far off as the floor it is on: under whoever is sat in
					// front of it. Not in a room, whose floor can be a stage.)
					const sheet = f.venue ? undefined : onFloor(m);
					gl.depthFunc(sheet ? gl.LEQUAL : gl.ALWAYS);
					gl.enable(gl.POLYGON_OFFSET_FILL);
					gl.polygonOffset(-2, -8);
					gl.useProgram(sc.on.soften.p);
					gl.uniformMatrix4fv(sc.on.soften.u("uM"), false, WHOLE);
					gl.uniform1i(sc.on.soften.u("uPic"), 0);
					gl.bindVertexArray(sc.on.flatVao);
					gl.activeTexture(gl.TEXTURE0);
					gl.bindTexture(gl.TEXTURE_2D, soft.tex);
					gl.bindBuffer(gl.ARRAY_BUFFER, sc.on.flatBuf);
					gl.bufferSubData(gl.ARRAY_BUFFER, 0, sheet ?? WHOLE_QUAD);
					gl.drawElements(gl.TRIANGLES, 6, gl.UNSIGNED_SHORT, 0);
					gl.disable(gl.POLYGON_OFFSET_FILL);
					gl.depthFunc(gl.LEQUAL);
					menUnknown(g, false);
				}
				gl.disable(gl.BLEND);
				gl.depthMask(true);
				lap("under", "casts");
				drawBuilt();
				// The photographers' gear (see gear.ts): in front of the men behind
				// it, behind the men in front.
				if (gearGl && gearOnes.length > 0) {
					const h = Math.hypot(cam.fwd.x, cam.fwd.y) || 1;
					gearDraw(
						gl,
						gearGl,
						m,
						gearOnes,
						[-cam.fwd.x / h, -cam.fwd.y / h, 0],
						[cam.right.x, cam.right.y, cam.right.z],
						f.venue?.tint ?? WHITE,
						cam.pos,
						f.venue?.lamps,
					);
					menUnknown(g, true);
					lap("gear");
				}
				// Each man's dark edge round him, then him.
				gl.enable(gl.CULL_FACE);
				gl.cullFace(EDGE_CULL);
				if (cut !== "edges" && LOOK.edge) {
					drawEdges(gl, g, rows, W, H);
				}
				gl.cullFace(BODY_CULL);
				menTint(gl, g, f.venue?.tint ?? WHITE);
				menPaint(gl, g, 0, 0, cut === "plain");
				if (cut !== "bodies") {
					drawMen(
						gl,
						g,
						men,
						cut === "pictures" ? cut : undefined,
						cut === "asMade",
					);
					// (Twice, under a test of the card: what drawing them costs
					// but for their pixels - the card paints each pixel once, for
					// the last of them drawn there.)
					if (cut === "twice") {
						gl.enable(gl.CULL_FACE);
						gl.cullFace(BODY_CULL);
						drawMen(gl, g, men);
					}
				}
				lap("bodies");
				gl.disable(gl.CULL_FACE);
				// Their heads with depth, those that have one (see heads3d.ts).
				if (LOOK.head3d && cut !== "heads") {
					const heads = headsOf(men);
					if (heads.length > 0) {
						if (sc.on.deep) {
							drawHeads(sc.on.deep, g, heads, m);
							lap("bodies", "heads");
						}
					}
				}
				// The trophy, in the hands of whoever has it (see trophyHold.ts):
				// their fingers over it.
				if (titled?.at && (!f.titleParts || f.titleParts.trophy)) {
					trophyDraw(gl, titled, m, cam.pos);
					menUnknown(g, true);
				}
				// Their hands, over them (blended in at their soft edges).
				gl.enable(gl.BLEND);
				gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
				if (cut !== "hands") {
					drawAllHands(gl, g, men, W, H);
				}
				gl.disable(gl.BLEND);
				lap("bodies", "hands");
				if (far && sc.far) {
					farDraw(gl, sc.far, m, cam);
					menUnknown(g, true);
					lap("bodies", "far");
				}
				// (Unbound, so nothing after can touch it.)
				gl.bindVertexArray(null);
				menUnknown(g, false);
			}
			drawBuilt();
		});
		// The nets (see net.ts), over whoever is behind them - their thinnest
		// cords see-through - behind whoever is in front.
		if (nets && built && builtLook) {
			const { knots, cols, rows } = nets.net;
			// (Each only in the camera's sight.)
			const rims = [
				[5.25, 25, RIM_Z],
				[COURT_W - 5.25, 25, RIM_Z],
			] as const;
			const sides = ([0, 1] as const).filter((side) => {
				const [x, y, z] = rims[side];
				return nearInSight(m, x, y, z, 3, 4, 3);
			});
			if (sides.length > 0) {
				const h = Math.hypot(cam.fwd.x, cam.fwd.y) || 1;
				netDraw(
					gl,
					nets,
					m,
					sides.map((side) => {
						const fx = hoopFxOf(f, side);
						return netKnots(
							knots,
							cols,
							rows,
							side,
							fx,
							hoopRing(fx),
							KNOTS_AT[side],
						);
					}),
					sides.map((side) => rims[side]),
					[-cam.fwd.x / h, -cam.fwd.y / h, 0],
					[cam.right.x, cam.right.y, cam.right.z],
					[W, H],
					CORD_MIN_CSS * (f.cssPx ?? 1),
					f.venue?.tint ?? WHITE,
				);
			}
		}
		// The confetti in the air, and the jets it goes up on (see
		// confetti.ts): in front of whoever is behind it.
		if (papered && (!f.titleParts || f.titleParts.trophy)) {
			for (const c of paper) {
				confettiDraw(gl, m, c, "air", paperView);
			}
			lap("over", "confetti");
		}
		// Their glass, over whoever is behind it.
		if (built && builtLook) {
			propsDraw(gl, built, m, builtLook, true, propsView);
			if (sc.on.men) {
				menUnknown(sc.on.men, true);
			}
			lap("props");
		}
		// What in a room they are seen through: a cold tub's water.
		if (roomed && f.venue?.through) {
			f.venue.through(gl, cam, W, H, f.moment.t);
			if (sc.on.men) {
				menUnknown(sc.on.men, true);
			}
			lap("props");
		}
		if (fl) {
			itemsDraw(gl, fl, m, cam, sheet, hoops);
		}
		if (sc.on.penGl) {
			penDraw(gl, sc.on.penGl, pen, cam, W, H, penBack, penUnder);
		}
		lap("hoops");
		if (cut !== "heads") {
			headsDraw(sc, f, hd.cells, m, W, H);
		}
		lap("heads");
		// (What the page draws over it all, then what the card does: the
		// flashes and the name tag, last of it all - see scene.ts overlays.)
		if (fl) {
			itemsDraw(gl, fl, m, cam, sheet, over);
		}
		if (sc.on.penGl) {
			penDraw(gl, sc.on.penGl, pen, cam, W, H, penUnder);
		}
		gl.bindVertexArray(null);
		lap("over");
		// Heads' close-up parts come in put on the card (see heads3d.ts
		// headsCloseIn): after all of it is drawn, one a frame - more under
		// black, nothing seen.
		if (sc.on.deep && LOOK.head3d) {
			if (
				headsCloseIn(gl, sc.on.deep, f.warm || f.black ? PUT_UNSEEN : 1) > 0
			) {
				gl.bindVertexArray(null);
				lap("heads");
			}
		}
		// A head not drawn yet made, its page copy let go of (see heads3d.ts
		// headsAhead): one a frame, after all of it is drawn.
		if (
			sc.on.deep &&
			LOOK.head3d &&
			deeps.size > 0 &&
			!f.apart &&
			!f.warm &&
			!f.black
		) {
			headsAhead(gl, sc.on.deep, deeps, 1);
			gl.bindVertexArray(null);
			lap("heads");
		}
		if (probe === "whole") {
			const done = waitCard();
			sc.whole = { ms: done - wholeFrom, px: W * H, at: done };
			sc.speedMs = !step && !sc.soon && sc.logged ? cardSpeed(gl) : undefined;
		} else if (probe === "parts") {
			sc.card = card;
		}
		if (probe) {
			sc.cardAt = wholeFrom;
		}
		if (timing && !side) {
			const done = waitCard();
			benchTick(done, done - began);
		} else if (step?.busy === "after") {
			setTimeout(() => busyFor(BUSY_MS), 0);
		}
		return true;
	};
};
const ONE_PIXEL = new Uint8Array(4);
const titleOf = (
	f: Frame,
	gl: WebGL2RenderingContext,
	men: readonly ManReady[],
): TitleSet | undefined => {
	const { title } = f;
	if (!title) {
		return undefined;
	}
	const [r, g, b] = css(f.teamColors?.[title.stage.side]?.[0] ?? "#808080");
	const set: TitleSet = {
		college: !!title.stage.college,
		trophy: title.trophy,
		team: [r, g, b],
		down: houseDown(title.stage, title.t),
		...(title.wall ? { wall: title.wall } : {}),
		...(title.on ? {} : { ahead: true as const }),
	};
	if (!titleSetReady(gl, set) || !title.on) {
		return undefined;
	}
	set.at = trophyPlace(title.stage, title.t, title.trophy.grip ?? 0, (pid) => {
		const man = men.find((x) => x.st.pid === pid);
		return man && { st: man.st, sk: man.b.sk };
	});
	return set;
};
// (Heads' close-up parts put on the card a frame under black: see
// headsCloseIn.)
const PUT_UNSEEN = 6;
// The shadows the men cast, drawn a third the size of the picture (on a
// sheet of their own) and laid over the floor drawn back up, so soft-edged
// (as sprite.ts darkOf has them today) - undefined if the card can't.
const SOFT = CAST_SHEET;
type Soft = {
	fb: WebGLFramebuffer;
	tex: WebGLTexture;
	stencil: WebGLRenderbuffer;
	w: number;
	h: number;
	ok: boolean;
};
const softOf = (sc: Scene, W: number, H: number): Soft | undefined => {
	const { gl } = sc;
	const w = Math.max(1, Math.ceil(W / SOFT));
	const h = Math.max(1, Math.ceil(H / SOFT));
	sc.soft ??= {
		fb: gl.createFramebuffer(),
		tex: gl.createTexture(),
		stencil: gl.createRenderbuffer(),
		w: 0,
		h: 0,
		ok: false,
	};
	const s = sc.soft;
	if (s.w !== w || s.h !== h) {
		s.w = w;
		s.h = h;
		gl.activeTexture(gl.TEXTURE0);
		gl.bindTexture(gl.TEXTURE_2D, s.tex);
		gl.texImage2D(
			gl.TEXTURE_2D,
			0,
			gl.RGBA8,
			w,
			h,
			0,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			null,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		gl.bindRenderbuffer(gl.RENDERBUFFER, s.stencil);
		gl.renderbufferStorage(gl.RENDERBUFFER, gl.DEPTH24_STENCIL8, w, h);
		gl.bindFramebuffer(gl.FRAMEBUFFER, s.fb);
		gl.framebufferTexture2D(
			gl.FRAMEBUFFER,
			gl.COLOR_ATTACHMENT0,
			gl.TEXTURE_2D,
			s.tex,
			0,
		);
		gl.framebufferRenderbuffer(
			gl.FRAMEBUFFER,
			gl.DEPTH_STENCIL_ATTACHMENT,
			gl.RENDERBUFFER,
			s.stencil,
		);
		s.ok =
			gl.checkFramebufferStatus(gl.FRAMEBUFFER) === gl.FRAMEBUFFER_COMPLETE;
		gl.bindFramebuffer(gl.FRAMEBUFFER, null);
	}
	return s.ok ? s : undefined;
};
// (The whole picture, corner to corner.)
const WHOLE = new Float32Array([
	1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1,
]);

// A MAN WHO BARELY MOVES - sat on the bench or at the table, a
// photographer knelt at the baseline, a coach stood with his arms crossed:
// his pose worked out again only every `every` frames (each on a frame of
// his own, so not all of them on the same one), his body as he was in
// between (on the card as it is now - see men.ts), his hands moved with
// the picture (see ManReady shift). Each of them the page's work, and there
// are more of them than of players: on a phone, ms a frame. Any other man,
// or one of them getting up, on his way, turning, changing what he is
// doing: every frame.
type Readied = {
	r: ManReady;
	// (How he was when last looked at; and as his body was made.)
	st: PlayerState;
	posed: PlayerState;
	// (Between two moments worked out - see Frame.way: his body's numbers at
	// the next of them, and at the one before; how far on his way they are
	// put now.)
	next?: ManNumbers;
	was?: { n: ManNumbers; st: PlayerState; at: { x: number; y: number } };
	part?: number;
	// (In so many of those he is there: see onWay.)
	span: number;
	// (Made ready every so many: see SLOW_SMALL_PX.)
	every: number;
	frame: number;
	seen: number;
	x: number;
	y: number;
	z: number;
	yaw: number;
	anim: string;
	// (Where his hands' picture was, as it was made: see shiftOf.)
	at: { x: number; y: number };
	viewW: number;
	viewH: number;
};
// (Every fourth frame, not third, since Alex's phone logs of 2026-12-02:
// men made ready the most of the page's work on a frame, and the bench,
// the table, the coaches and the photographers a third of them and more.
// Where the men are worked out every other frame and shown between - see
// poseBeat.ts -, every fourth of those moments, seven or eight a second,
// and he is on his way from the one to the next all the time between: till
// 2026-12-23 he was made twice as often, gone there in half the time and
// then held still for the other half, thirty times a second.)
const SLOW_EVERY = 4;
// (And half as often as that those no taller on the picture than this, px, where
// they are shown on their way between: a bench across the floor, the
// photographers along a baseline. A man sat there breathing is a third of a px
// off what he would have been, and they were a third of all the bodies made
// ready on a phone, 2026-12-25. One who claps, leans over or lifts an arm - who
// got further than SLOW_CALM_PX from the last time to this - is not one of
// them till he is done.)
const SLOW_SMALL_PX = 150;
const SLOW_CALM_PX = 2;
// (What is on his face, and where his eyes are, on a phone: every other frame,
// half of them on the one and half on the other - unless his head is more than
// so many px round on the picture. A face eight px round goes from one look to
// the next over a tenth of a second and more, and every one of them worked out
// sixty times a second was a twentieth of the page's work, 2026-12-25.)
const FACE_EVERY = 2;
const FACE_NEAR_PX = 40;
const SLOW_ANIMS: ReadonlySet<string> = new Set([
	"sit",
	// (Each bench man's own way of sitting watching, talking to the next
	// man - see benchLife.ts.)
	...BENCH_WATCHING,
	// (Sat at a table on draft night, and clapping there - see
	// draftGuests.ts.)
	"tableSit",
	"tableClap",
	"tableClasp",
	"chairSit",
	"kneel",
	"kneelLap",
	"kneelShy",
	"kneelShoot",
	"shootStand",
	"crossed",
	"mic",
	"micLow",
	// (A coach stood by his bench, or at the table: see crew.ts IDLE.)
	"ready",
	"crouch",
	"talk",
	// (Sat in a seat on the team's plane - see teamDay/planeScene.ts.)
	"planeRest",
	"planeSleep",
	"planePhone",
	"planeCards",
	// (Round the table in the war room - see teamDay/warRoomScene.ts.)
	"sitTalk",
	"sitListen",
	"standPhone",
	// (At the table, and stood in a row, at a press conference.)
	"sitMicListen",
	"sitMicBack",
]);
// (And stood easy by his chair, the game decided - see benchStand.ts. Out on
// the floor a man stood so has his own feet planned, and things he does.)
const SLOW_STOOD: ReadonlySet<string> = new Set(["easy", "hips"]);
const heldStill = (st: PlayerState) =>
	SLOW_ANIMS.has(st.anim) ||
	(SLOW_STOOD.has(st.anim) && !st.feet && !st.ease && !st.arm);
// Sat down - on the bench, in a chair at a table: not seen in the floor.
const SAT_ANIMS: ReadonlySet<string> = new Set([
	"sit",
	...BENCH_SAT,
	"chairSit",
	"tableSit",
	"tableClap",
	"tableClasp",
	"sitTalk",
	"sitListen",
	"sitMicTalk",
	"sitMicListen",
	"sitMicBack",
	"sitCall",
	"sitComfort",
]);
// (So far on the floor, ft, or round, radians, since: made ready again.)
const SLOW_MOVE = 0.05;
const SLOW_TURN = 0.02;
// Where each piece of the photographers' gear is drawn (see gearOnes): the
// same arrays each frame.
const GEAR_AT: Float32Array[] = [];
// A bench's team color as the gear takes it (sRGB, 0 to 1), the same array
// for the same color each frame.
const BENCH_RGB = new Map<string, [number, number, number]>();
const NO_TEAM: [number, number, number] = [0.2, 0.23, 0.27];
const benchRgb = (
	hex: string | undefined,
): readonly [number, number, number] => {
	if (!hex || !/^#[\da-f]{6}$/i.test(hex)) {
		return NO_TEAM;
	}
	let c = BENCH_RGB.get(hex);
	if (!c) {
		c = [1, 3, 5].map(
			(k) => Number.parseInt(hex.slice(k, k + 2), 16) / 255,
		) as [number, number, number];
		BENCH_RGB.set(hex, c);
	}
	return c;
};

// A photographer's look with no camera in it for the sculptor to make: his
// camera drawn by gear.ts, in his hands (the same look each time for the
// same man, so he is made ready no more often for it).
const HELD = new WeakSet<Look>();
const heldOffs = new WeakMap<Look, Look>();
const heldOff = (look: Look): Look => {
	if (!look.outfit?.camera) {
		return look;
	}
	let off = heldOffs.get(look);
	if (!off) {
		off = { ...look, outfit: { ...look.outfit, camera: false } };
		heldOffs.set(look, off);
		HELD.add(off);
	}
	return off;
};
const readied = (
	sc: Scene,
	ready: Map<number, Readied>,
	cam: Camera,
	one: { st: PlayerState; body: Body; look: Look },
	often: number,
	// (The game's time: see readyMan.)
	t: number | undefined,
	lamps: Lamps | undefined,
	// (Between two moments worked out: see Frame.way.)
	way: Frame["way"],
): ManReady => {
	const { body, look } = one;
	// (Posed as what he is on his way to: once, as that is worked out.)
	const st = one.st.next ?? one.st;
	const k = ready.get(st.pid);
	const view = !!k && k.viewW === cam.viewW && k.viewH === cam.viewH;
	const turn = way ? way.n : sc.frame;
	const every = way && k && often === SLOW_EVERY ? k.every : often;
	// (One made ready only every so often: his turn - and whether he is as he
	// was, sat or stood there, and can wait for it.)
	const hisTurn = (turn + Math.abs(st.pid)) % every === 0;
	const waits =
		!!k &&
		every > 1 &&
		k.r.look === look &&
		k.r.body === body &&
		k.anim === st.anim &&
		heldStill(st) &&
		!st.moving &&
		!st.from &&
		// (His hand on its way to another man's: see slaps.ts.)
		!st.hold &&
		Math.abs(st.x - k.x) <= SLOW_MOVE &&
		Math.abs(st.y - k.y) <= SLOW_MOVE &&
		Math.abs(st.z - k.z) <= SLOW_MOVE &&
		Math.abs(st.yaw - k.yaw) <= SLOW_TURN;
	const due =
		!k ||
		!view ||
		(every !== Infinity &&
			!(way && k.st === st && k.r.look === look && k.r.body === body) &&
			(!waits || turn - k.frame >= every * 2 || turn < k.frame || hisTurn));
	if (!due) {
		k.seen = sc.frame;
		if (k.st !== st) {
			k.st = st;
			// (His head on round with his eyes all the same - see acting.ts.)
			headTurned(k.r, st, k.next);
			// (There: no way to it.)
			if (!way || turn - k.frame >= k.span) {
				k.was = undefined;
			}
		}
		k.r.shift = shiftOf(cam, k.r.st, k.r.body, k.at);
		if (way && k.next) {
			onHisWay(cam, k, onWay(k, way));
		}
		placed(k.r, one.st);
		return k.r;
	}
	// (New to it: asked before he is made ready - his look then his own.)
	if (!k || k.r.look !== look) {
		sc.menCount.fresh += 1;
	}
	// (Not there yet, and something else already - he gets up, he turns: on
	// his way to that from how he was last shown.)
	const same = way && !!k?.next && view && turn - k.frame <= every * 2;
	const short =
		same &&
		k.was &&
		k.part !== undefined &&
		k.part < 1 &&
		turn - k.frame < k.span
			? {
					n: numbersOf(k.r, k.was.n),
					st: k.posed,
					at: placeOf(cam, k.posed, body),
				}
			: undefined;
	const r = readyMan(cam, st, body, look, k?.r, t, lamps);
	sc.menCount.made += 1;
	r.shift = [0, 0];
	const next = way ? numbersOf(r, short ? k!.next : k?.was?.n) : undefined;
	const then =
		often === SLOW_EVERY &&
		same &&
		!short &&
		waits &&
		r.b.k * body.H <= SLOW_SMALL_PX &&
		wentFrom(k!.next!, next!) * r.b.k <= SLOW_CALM_PX
			? 2 * SLOW_EVERY
			: often;
	const now: Readied = {
		r,
		st,
		frame: turn,
		seen: sc.frame,
		x: st.x,
		y: st.y,
		z: st.z,
		yaw: st.yaw,
		anim: st.anim,
		at: placeOf(cam, st, body),
		viewW: cam.viewW,
		viewH: cam.viewH,
		// (Till his next turn.)
		span: hisTurn && waits ? then - ((turn + Math.abs(st.pid)) % then) : 1,
		every: then,
		// (As he was at the last: on his way from there - if he was in the
		// picture then, and the same to look at.)
		...(way
			? {
					next,
					...(same
						? { was: short ?? { n: k.next!, st: k.posed, at: k.at } }
						: {}),
				}
			: {}),
		posed: st,
	};
	ready.set(st.pid, now);
	if (way) {
		onHisWay(cam, now, onWay(now, way));
	}
	placed(r, one.st);
	return r;
};
// (How far on his way, `part` of the way to the moment he is shown on his
// way to: all of it in one - or in as many as it is till he is made ready
// again, of those who wait their turn.)
const onWay = (k: Readied, way: NonNullable<Frame["way"]>): number =>
	Math.min(1, (way.n - k.frame + way.part) / k.span);
// (Where he is shown: there, or on his way.)
const placed = (r: ManReady, st: PlayerState) => {
	r.here[0] = st.x;
	r.here[1] = st.y;
	r.here[2] = st.z;
	r.here[3] = st.yaw;
};
// His body on its way from how it was at the last moment worked out to how
// it is at the next (see Frame.way), his hands' picture where the camera has
// gone since each.
const onHisWay = (cam: Camera, k: Readied, part: number) => {
	const { r, next, was } = k;
	if (!next) {
		return;
	}
	if (!was || part >= 1) {
		if (k.part !== 1) {
			k.part = 1;
			numbersBetween(r, next, next, 1);
		}
		return;
	}
	k.part = part;
	numbersBetween(
		r,
		was.n,
		next,
		part,
		shiftOf(cam, was.st, r.body, was.at),
		r.shift,
	);
	if (r.masses > 0) {
		// (Moved already.)
		r.shift = [0, 0];
	}
};
// (About where his hands are - on the picture, how far they have gone with
// it since they were made.)
const handsAt = (st: PlayerState, body: Body) => ({
	x: st.x,
	y: st.y,
	z: Math.max(0, st.z) + body.H * 0.45,
});
const placeOf = (cam: Camera, st: PlayerState, body: Body) => {
	const { x, y } = project(cam, handsAt(st, body));
	return { x, y };
};
const shiftOf = (
	cam: Camera,
	st: PlayerState,
	body: Body,
	at: { x: number; y: number },
): [number, number] => {
	const p = projectTo(cam, st.x, st.y, Math.max(0, st.z) + body.H * 0.45, AT0);
	return [p.x - at.x, p.y - at.y];
};

// WHETHER ANY OF HIM IS, once he is posed: where his head, his hands and
// feet and every joint between them are, and so much of him round each -
// for a room nothing of him shows in the floor of. (By how far he could
// reach alone - see inSight - a coach with his arms folded, three feet out
// of a phone's close-up of a player, was drawn whole behind the edge of it,
// his head its finest: as much as the player.)
// (Feet: his head with his hair and a cap, his trunk with his clothes, his
// limbs in their sleeves - and a hand with something in it.)
const ROUND = { head: 0.75, trunk: 0.8, limb: 0.45, held: 1.6 } as const;
const posedInSight = (cam: Camera, man: ManReady): boolean => {
	const { st } = man;
	const { sk } = man.b;
	let x0 = Infinity;
	let x1 = -Infinity;
	let y0 = Infinity;
	let y1 = -Infinity;
	const see = (p: V3 | undefined, round: number) => {
		if (!p) {
			return;
		}
		const w = bodyPoint(st, p);
		const at = projectTo(cam, w.x, w.y, w.z, AT0);
		const r = round * at.k;
		x0 = Math.min(x0, at.x - r);
		x1 = Math.max(x1, at.x + r);
		y0 = Math.min(y0, at.y - r);
		y1 = Math.max(y1, at.y + r);
	};
	see(sk.head, ROUND.head);
	see(sk.chest, ROUND.trunk);
	see(sk.pelvis, ROUND.trunk);
	const holds =
		HOLDING.has(st.anim) ||
		HELD.has(man.look) ||
		!!(st.board || st.cap || st.towel || man.ball);
	for (const arm of [sk.armR, sk.armL]) {
		see(arm.root, ROUND.limb);
		see(arm.mid, ROUND.limb);
		see(arm.end, holds ? ROUND.held : ROUND.limb);
		see(arm.tip, ROUND.limb);
	}
	for (const leg of [sk.legR, sk.legL]) {
		see(leg.mid, ROUND.limb);
		see(leg.end, ROUND.limb);
		see(leg.tip, ROUND.limb);
	}
	return x1 > 0 && x0 < cam.viewW && y1 > 0 && y0 < cam.viewH;
};

// Whether any of a man can be in the picture - all of him, arms out,
// his reflection under him, his shadows either side - or he is right up
// against the camera or behind it (as today's drawing skips him: see
// sprite.ts NEAR_FT). Worked out before anything of him is.
// (Points on the picture worked out into these, over and over every
// frame, none of them kept - see camera.ts projectTo.)
const AT0: Projected = { x: 0, y: 0, depth: 0, k: 0 };
const AT1: Projected = { x: 0, y: 0, depth: 0, k: 0 };
const AT2: Projected = { x: 0, y: 0, depth: 0, k: 0 };
const AT3: Projected = { x: 0, y: 0, depth: 0, k: 0 };
// Whether the picture has any floor near enough in it for a scrap of paper
// lying there to show: how far off its bottom edge meets the floor (feet).
const PAPER_SEEN = 60;
const floorNear = (cam: Frame["cam"]) => {
	const k = (cam.viewH - cam.cy) / cam.f;
	const z = cam.fwd.z - cam.up.z * k;
	const flat = Math.hypot(cam.fwd.x - cam.up.x * k, cam.fwd.y - cam.up.y * k);
	return cam.upright || (z < 0 && (cam.pos.z * flat) / -z < PAPER_SEEN);
};

// (`carpet`: a floor nothing of him shows in - himself alone, no wider than
// his arms reach, and no taller, sat, than he sits. A camera in among tables
// of people had half of those just out of its picture drawn, all of them.)
const REACH_FT = 3.4;
const SAT_TALL = 0.78;
const inSight = (
	cam: Camera,
	st: PlayerState,
	body: Body,
	carpet: boolean,
): boolean => {
	if (depthAt(cam, st.x, st.y, 0) < 3) {
		return false;
	}
	if (carpet) {
		const z = Math.max(0, st.z);
		const sat = SAT_ANIMS.has(st.anim) && !st.from;
		const foot = projectTo(cam, st.x, st.y, z - 0.5, AT0);
		const top = projectTo(
			cam,
			st.x,
			st.y,
			z + body.H * (sat ? SAT_TALL : 1) + (sat ? 0.4 : 1),
			AT1,
		);
		const half = REACH_FT * Math.max(foot.k, top.k);
		return (
			Math.max(foot.x, top.x) + half > 0 &&
			Math.min(foot.x, top.x) - half < cam.viewW &&
			foot.y > 0 &&
			top.y < cam.viewH
		);
	}
	const foot = projectTo(cam, st.x, st.y, 0, AT0);
	const top = projectTo(cam, st.x, st.y, Math.max(0, st.z) + body.H + 1, AT1);
	const up = foot.y - top.y;
	const half = 4 * foot.k + up;
	return (
		foot.x + half > 0 &&
		foot.x - half < cam.viewW &&
		foot.y + up > 0 &&
		top.y < cam.viewH
	);
};

// A shadow cast by the lights (see sprite.ts CASTS): today laid on the
// picture from his feet - for each pixel he is up, `lean` across it and
// `run` down it - here on the floor: so far across it (x) and toward the
// camera (y) for each foot up he is, to come out the same on the picture.
const castOf = (
	cam: Frame["cam"],
	[x, y]: readonly [number, number, ...number[]],
	// (The floor's height under him.)
	z: number,
	lean: number,
	run: number,
): [number, number] => {
	const o = projectTo(cam, x, y, z, AT0);
	const up = projectTo(cam, x, y, z + 1, AT1);
	const ax = projectTo(cam, x + 1, y, z, AT2);
	const ay = projectTo(cam, x, y + 1, z, AT3);
	const h = o.y - up.y;
	// Across the picture and down it, for a foot each way over the floor.
	const a = ax.x - o.x;
	const b = ay.x - o.x;
	const c = ax.y - o.y;
	const d = ay.y - o.y;
	const det = a * d - b * c;
	if (Math.abs(det) < 1e-9) {
		return [0, 0];
	}
	const px = lean * h;
	const py = run * h;
	return [(d * px - b * py) / det, (a * py - c * px) / det];
};

// Soft pools of shadow round their feet, shrinking as they leave the floor
// (as scene.ts lays them), and under the ball.
// WHERE A SHOE TOUCHES THE FLOOR IT IS DARKEST: the lights are all over the
// building, and right beside a sole none of them reach. So each shoe has a
// shade of its own, its own shape and a little more (SHOE_REACH, feet) -
// wider and fainter as it lifts, gone at SHOE_GONE. And the broad one under
// all of him is what his body keeps off the floor from up there, faint: as
// dark as his shoes' till 2026-12-23, it was a gray patch between two feet
// with none under either, and he hung over the floor.
const SHOE_REACH = 0.24;
const SHOE_WIDE = 0.17;
const SHOE_ENDS = 0.24;
const SHOE_DARK = 1.5;
const SHOE_GONE = 1.1;
const BODY_DARK = 0.45;
const pools = (
	sc: Scene,
	fl: FloorGl,
	f: Frame,
	men: readonly ManReady[],
	m: Float32Array,
) => {
	const list: Parameters<typeof floorPools>[2][number][] = men.map(
		({ here, ground }) => {
			const lift = Math.min(1, Math.max(0, here[2] - ground) / 4);
			return {
				x: here[0],
				y: here[1],
				z: ground,
				r: 1.35 * (1 - lift * 0.35),
				dark: BODY_DARK * (1 - lift * 0.6),
			};
		},
	);
	for (const { st, ground, body, b } of men) {
		const c = Math.cos(st.yaw);
		const s = Math.sin(st.yaw);
		for (let k = 0; k < 2; k++) {
			const leg = k === 0 ? b.sk.legR : b.sk.legL;
			const heel = leg.end;
			const toe = leg.tip ?? heel;
			const gap = Math.max(
				0,
				st.z - ground + Math.min(heel.u - body.ankleH, toe.u - body.ankleR),
			);
			if (gap >= SHOE_GONE) {
				continue;
			}
			// (Where each is on the floor, as bodyPoint has it.)
			const x0 = st.x + heel.f * c + heel.s * s;
			const y0 = st.y + heel.f * s - heel.s * c;
			const x1 = st.x + toe.f * c + toe.s * s;
			const y1 = st.y + toe.f * s - toe.s * c;
			const dx = (x1 - x0) / 2;
			const dy = (y1 - y0) / 2;
			const half = Math.hypot(dx, dy);
			const reach = SHOE_REACH + gap * 0.5;
			const long = half + SHOE_ENDS + reach;
			// (Its share of what it was on the floor: the same shade, over more
			// of it.)
			const less = SHOE_REACH / reach;
			list.push({
				x: (x0 + x1) / 2,
				y: (y0 + y1) / 2,
				z: ground,
				r: SHOE_WIDE + reach,
				dark: SHOE_DARK * less * (1 - gap / SHOE_GONE),
				along:
					half > 0.05
						? { x: (dx / half) * long, y: (dy / half) * long }
						: undefined,
			});
		}
	}
	const ball = f.moment.ball;
	list.push({
		x: ball.x,
		y: ball.y,
		z: 0,
		r: 0.45,
		dark: Math.max(0, 1 - ball.z / 14) * 0.9,
	});
	floorPools(sc.gl, fl, list);
	floorDraw(sc.gl, fl, m, true);
};

// SOMEWHERE ELSE ON THE FLOOR, ITS OWN (see scene.ts Venue - draft night):
// drawn by the card's pen as the page draws it - the stands and its floor
// at the back of everything, under everybody; what stands among the men
// (tables, the people round them), each as far off as it is. (All of it
// something the pen can draw: anything of it that weren't is left out,
// not put on the page's sheet over the men - see venue.test.ts.)
const venueOn = (
	f: Frame,
	pen: Pen,
	screen: BoardScreen,
): { back: FrameItem[]; among: FrameItem[] } | undefined => {
	const venue = f.venue;
	if (!venue) {
		return undefined;
	}
	const { cam } = f;
	const { t } = f.moment;
	const all: [number, number, number, number] = [0, 0, cam.viewW, cam.viewH];
	const ctx = pen as unknown as PicPen;
	return {
		back: [
			{
				depth: BOWL_FAR,
				pen: true,
				rect: all,
				draw: (c) => {
					// (A room of its own: no building round it - see Venue.room.)
					if (!venue.room) {
						drawStands(c, f, screen);
					}
					venue.floor(c, cam, t);
				},
			},
		],
		among: venue.items(ctx, cam, t).map((it): FrameItem => ({
			depth: it.depth,
			pen: true,
			rect: all,
			draw: (c) => {
				if (c === ctx) {
					it.draw();
				}
			},
		})),
	};
};

// Where a point is in the card's picture: its x, y (-1 to 1) and how near.
const clip = (m: Float32Array, p: { x: number; y: number; z: number }) => {
	const c = [0, 1, 2, 3].map(
		(i) => m[i]! * p.x + m[4 + i]! * p.y + m[8 + i]! * p.z + m[12 + i]!,
	);
	return { x: c[0]! / c[3]!, y: c[1]! / c[3]!, z: c[2]! / c[3]!, w: c[3]! };
};

// THE HEADS, as today's court draws them (see figure.ts drawHeadAt): each
// man's on a picture of its own on the card, drawn again only when it would
// come out different (see headKey) - a man sat still on the bench, the
// camera going by, kept as it was, moved over; each stood up where his head
// is, furthest first, over what is behind it.
type HeadPic = {
	tex: WebGLTexture;
	key: number[];
	look: ManReady["look"];
	// (And his face's picture it was drawn from: not the same once painted
	// again - see figure.ts pictured.)
	img?: PicCanvas;
	// Its corner from the middle of his face (px), its size, and his head's
	// radius on it: stretched to his size now (see figure.ts headKey). And
	// the size of the picture it is in (see HEAD_ROOM), and where in it.
	dx: number;
	dy: number;
	w: number;
	h: number;
	r: number;
	tw: number;
	th: number;
	ox: number;
	oy: number;
	// Its square of the heads' own texture (see headAtlas.ts), if it is on
	// that - or none, a texture of its own (no room left on it).
	slot?: Slot;
	// The frame it was last wanted, and drawn.
	seen: number;
	drawn: number;
};
// (The heads' own texture, so big on a side; the smallest square of it
// handed out; and round each picture in its square, left clear - so
// nothing of the next one is ever drawn in at its edge.)
// (A phone's half as tall: its heads are smaller, and are here only till they
// are in as light ones with depth - see headCasts.ts -, through the start of a
// game, when it has least room. One there is no square left for has a texture
// of its own.)
const HEAD_ATLAS = 1024;
const HEAD_HALF = coarseHere();
const HEAD_LEAST = 16;
const HEAD_CLEAR = 2;
const headAtlasOf = (sc: Scene) => {
	if (!sc.headAtlas) {
		const { gl } = sc;
		const a = atlasOf(HEAD_ATLAS, HEAD_LEAST, HEAD_HALF);
		const tex = gl.createTexture();
		gl.activeTexture(gl.TEXTURE0);
		gl.bindTexture(gl.TEXTURE_2D, tex);
		gl.texImage2D(
			gl.TEXTURE_2D,
			0,
			gl.RGBA8,
			a.side,
			a.tall,
			0,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			null,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		sc.headAtlas = {
			tex,
			a,
			clear: new Uint8Array(0),
		};
	}
	return sc.headAtlas;
};
// (Its picture let go of: its square given back, or its own texture.)
const headLetGo = (sc: Scene, pic: HeadPic) => {
	if (pic.slot) {
		slotOut(headAtlasOf(sc).a, pic.slot);
		pic.slot = undefined;
	} else {
		sc.gl.deleteTexture(pic.tex);
	}
};
// (One not wanted for so many frames is let go.)
const HEAD_KEPT = 120;
// (Drawn again only every so many frames - each time the page's sheet is
// sent - and so many then, at most, of those only a little off their
// pictures, the one kept waiting longest first, the rest the next time. One
// with no picture yet, or far off it - a cut to another camera - drawn
// whatever: further off than this, a quarter of a px each. Whenever the
// sheet goes anyway, all that want it, up to so many. As it was: so many
// every frame.)
const HEAD_EVERY = 3;
const HEAD_REDRAWS = 8;
// (No more than so long's drawing of heads a little off their pictures a
// frame - see headsPut - and of a crowd's far off, each as long as it took
// the last time, or this - ms.)
const HEAD_MS = 2.5;
const HEAD_FAR_MS = 5;
// (The biggest a head of theirs is drawn - its radius, px - see headsPut.
// Anybody's: in close, on a picture as fine as the screen, a head as big
// as a quarter of it drawn by the page - stretched to his size instead,
// soft as a close-up's would be.)
const HEAD_R_EXTRA = 36;
const HEAD_R_MOST = 64;
const HEAD_COST = 0.5;
const HEAD_FAR = 8;
const HEAD_OLD = 5;
// (Each head's picture made a little bigger than it, in steps of so many
// px - a new one only when he has grown past it, or shrunk to a quarter of
// it: each new picture on the card costs a phone more than drawing in an
// old one.)
const HEAD_STEP = 16;
const HEAD_ROOM = 1.25;
const roomFor = (n: number) =>
	Math.ceil(((n + 2) * HEAD_ROOM) / HEAD_STEP) * HEAD_STEP;
const keyOff = (a: readonly number[], b: readonly number[]) => {
	if (a.length !== b.length) {
		return Infinity;
	}
	// (Its size a step at a time - see HEAD_SIZES - each a few %.)
	let off = Math.abs(a[0]! - b[0]!) * 4;
	for (let i = 1; i < a.length; i++) {
		off = Math.max(off, Math.abs(a[i]! - b[i]!));
	}
	return off;
};
// Which heads want drawing again (see keyOff), on the page's sheet; after it
// is on the card, each copied into his own picture (headsKept); then all of
// them drawn (headsDraw).
type HeadCell = {
	man: ManReady;
	st: PlayerState;
	// His pose, as his head is drawn in it (see levelled).
	q: ManReady["b"]["q"];
	head: V3;
	mid: { x: number; y: number; z: number };
	x: number;
	y: number;
	r: number;
	key: number[];
	pic: HeadPic | undefined;
	off: number;
};
type HeadsPut = {
	cells: HeadCell[];
	// (Each drawn so much smaller than he is - see HEAD_R_EXTRA.)
	redrawn: { cell: HeadCell; put: Put; scale: number }[];
};
// (Whether the sheet goes this frame: for something else on it already -
// "sent"; only if the heads want it - "due"; never - "none"; every frame, as
// it was - "old".)
type HeadsWhen = "sent" | "due" | "none" | "old";
// OFF THE COURT - in a room (the team's plane: see Venue.room), on draft
// night's stage and at its tables (any Venue) - the camera comes down among
// them, about as high as their heads, not up in the stands: his head bowed
// (looking at his phone, over the cards, at the table) shows the crown of
// it only as far as the camera looks down on it (see figure.ts bowOf) -
// from level with him, his face as it is; from so far above him (degrees),
// all it would. (Drawn as from the stands, his face slid down under the
// back of his head read up close as a second head round his own.)
const LEVEL_FROM = 8;
const LEVEL_TO = 40;
const levelled = (
	f: Frame,
	mid: { x: number; y: number; z: number },
	q: ManReady["b"]["q"],
): ManReady["b"]["q"] => {
	if (!f.venue || f.venue.focus || q.nod <= 0) {
		return q;
	}
	const { pos } = f.cam;
	const down =
		(Math.atan2(pos.z - mid.z, Math.hypot(pos.x - mid.x, pos.y - mid.y)) *
			180) /
		Math.PI;
	const k = Math.min(
		1,
		Math.max(0, (down - LEVEL_FROM) / (LEVEL_TO - LEVEL_FROM)),
	);
	return k >= 1 ? q : { ...q, nod: q.nod * k };
};
// (Him where he is shown: there, or on his way.)
const shownAs = ({ st, here: [x, y, z, yaw] }: ManReady): PlayerState =>
	st.x === x && st.y === y && st.z === z && st.yaw === yaw
		? st
		: { ...st, x, y, z, yaw };
const headsPut = (
	sc: Scene,
	f: Frame,
	men: readonly ManReady[],
	extras: ReadonlySet<ManReady>,
	when: HeadsWhen,
): HeadsPut => {
	const { cam } = f;
	sc.frame += 1;
	const cells = men.map((man): HeadCell => {
		const { body } = man;
		const st = shownAs(man);
		// (Where today's drawing has his head - see figure.ts headOf - and
		// the middle of his face on the picture, as the sculptor has it: drawn
		// flat, bigger than his own - see figure.ts drawnMiddle.)
		const head = headOf(st, body, man.b.q);
		const mid = bodyPoint(st, drawnMiddle(body, head));
		const q = levelled(f, mid, man.b.q);
		const { key, r } = headKey(cam, st, body, q, head);
		const p = project(cam, mid);
		const pic = sc.headPics.get(st.pid);
		const off =
			pic && pic.look === man.look && pic.img === man.look.head?.img
				? keyOff(pic.key, key)
				: Infinity;
		return {
			man,
			st,
			q,
			head,
			mid,
			x: p.x,
			y: p.y - r * FACE_LIFT,
			r,
			key,
			pic,
			off,
		};
	});
	const due = cells
		.filter((c) => c.off > 0)
		.sort(
			(a, b) =>
				Number(b.off > HEAD_FAR) - Number(a.off > HEAD_FAR) ||
				(a.pic?.drawn ?? 0) - (b.pic?.drawn ?? 0),
		);
	const redrawn: HeadsPut["redrawn"] = [];
	const far = due.some((c) => c.off > HEAD_FAR);
	const go =
		when === "old" ||
		when === "sent" ||
		(when === "due" &&
			due.length > 0 &&
			(far || sc.frame - sc.headsAt >= HEAD_EVERY));
	const most = when === "old" ? HEAD_OLD : HEAD_REDRAWS;
	if (go && due.length > 0) {
		sc.headsAt = sc.frame;
	}
	// (A scene's crowd of its own - a room of people, each head turned on
	// its neck a costly one to draw, a dozen of them every frame on a phone:
	// no more than so long's worth of drawing their heads a frame, the one
	// kept waiting longest first, the rest the next - any with no picture
	// of him as he is now, whatever. And nobody's only a little off its
	// picture past that: eight at once every third frame, all through a
	// game's first seconds till the heads with depth are in, made each third
	// frame late.)
	let spent = 0;
	for (const [n, c] of (go ? due : []).entries()) {
		if (n >= most && c.off <= HEAD_FAR) {
			break;
		}
		if (c.off <= HEAD_FAR || (extras.has(c.man) && c.off !== Infinity)) {
			const cost = sc.headCost.get(c.man.st.pid) ?? HEAD_COST;
			if (
				spent > 0 &&
				spent + cost > (c.off > HEAD_FAR ? HEAD_FAR_MS : HEAD_MS)
			) {
				continue;
			}
			spent += cost;
		}
		const { body, look } = c.man;
		const { st, x, y, r } = c;
		// (One of those who barely move, big in the picture - in close on
		// somebody else, the people behind him - drawn no bigger than so
		// much, and stretched to his size on the card: soft, as they would
		// be out of focus, and a fraction of the drawing.)
		const rMost = extras.has(c.man) ? HEAD_R_EXTRA : HEAD_R_MOST;
		const scale = r > rMost ? rMost / r : 1;
		const rs = r * scale;
		const x0 = Math.floor(x - rs * 1.9) - 2;
		const y0 = Math.floor(y - rs * 2) - 2;
		const w = Math.ceil(x + rs * 1.9) + 2 - x0;
		const h = Math.ceil(y + rs * 1.6) + 2 - y0;
		const put = sheetPut(sc.sheet, x0, y0, w, h, (ctx) => {
			const from = performance.now();
			if (scale < 1) {
				ctx.translate(x, y);
				ctx.scale(scale, scale);
				ctx.translate(-x, -y);
			}
			drawHeadAt(ctx, cam, st, body, look, c.head, c.q);
			sc.headCost.set(st.pid, performance.now() - from);
		});
		if (put) {
			redrawn.push({ cell: c, put, scale });
		}
	}
	for (const c of cells) {
		if (c.pic) {
			c.pic.seen = sc.frame;
		}
	}
	return { cells, redrawn };
};
// (His head with depth as it is drawn here: his own - or, that on another card
// only (see heads3d.ts onCardIn), what stood in for it.)
const deepHere = (sc: Scene, { headR, look: { head } }: ManReady) =>
	headR > 0
		? head?.deep && deepDrawable(sc.on.deep, head.deep)
			? head.deep
			: head?.plain && deepDrawable(sc.on.deep, head.plain)
				? head.plain
				: undefined
		: undefined;
const headsKept = (sc: Scene, hd: HeadsPut) => {
	const { gl } = sc;
	// (Squares of the heads' texture handed out anew: cleared first, of
	// whoever was there before.)
	const fresh: Slot[] = [];
	// (Not one there was no room for on the sheet: his old picture kept.)
	const into = hd.redrawn
		.filter(({ put }) => put.sx >= 0)
		.map(({ cell: c, put, scale }) => {
			let pic = c.pic;
			// (In a square of the heads' texture, as big as it needs with the
			// sheet's gap after it and clear round it - kept unless it is
			// more than twice as big on a side as that.)
			const side = sideFor(
				headAtlasOf(sc).a,
				put.w + SHEET_GAP + HEAD_CLEAR * 2,
				put.h + SHEET_GAP + HEAD_CLEAR * 2,
			);
			const made = pic?.slot
				? pic.slot.side >= side && pic.slot.side <= side * 2
				: !!pic &&
					pic.tw >= put.w + 2 &&
					pic.th >= put.h + 2 &&
					pic.tw * pic.th <= 4 * roomFor(put.w) * roomFor(put.h);
			if (pic && !made) {
				headLetGo(sc, pic);
			}
			const atlas = headAtlasOf(sc);
			const slot = made ? pic!.slot : slotIn(atlas.a, side);
			if (slot && !made) {
				fresh.push(slot);
			}
			pic ??= {
				tex: atlas.tex,
				key: c.key,
				look: c.man.look,
				dx: 0,
				dy: 0,
				w: 0,
				h: 0,
				r: 1,
				tw: 0,
				th: 0,
				ox: 0,
				oy: 0,
				seen: sc.frame,
				drawn: 0,
			};
			pic.key = c.key;
			pic.look = c.man.look;
			pic.img = c.man.look.head?.img;
			pic.dx = put.x0 - c.x;
			pic.dy = put.y0 - c.y;
			pic.w = put.w;
			pic.h = put.h;
			pic.r = c.r * scale;
			pic.drawn = sc.frame;
			if (slot) {
				pic.slot = slot;
				pic.tex = atlas.tex;
				pic.tw = atlas.a.side;
				pic.th = atlas.a.tall;
				pic.ox = slot.x + HEAD_CLEAR;
				pic.oy = slot.y + HEAD_CLEAR;
			} else if (!made) {
				// (No room for it there: a texture of its own, as all of them
				// had before.)
				pic.slot = undefined;
				pic.tex = gl.createTexture();
				pic.tw = roomFor(put.w);
				pic.th = roomFor(put.h);
				pic.ox = 0;
				pic.oy = 0;
			}
			sc.headPics.set(c.man.st.pid, pic);
			c.pic = pic;
			return {
				put,
				tex: pic.tex,
				made: made || !!slot,
				w: slot ? slot.side - HEAD_CLEAR : pic.tw,
				h: slot ? slot.side - HEAD_CLEAR : pic.th,
				filter: gl.LINEAR,
				x: pic.ox,
				y: pic.oy,
			};
		});
	if (fresh.length > 0) {
		const atlas = headAtlasOf(sc);
		const most = Math.max(...fresh.map((s) => s.side));
		if (atlas.clear.length < most * most * 4) {
			atlas.clear = new Uint8Array(most * most * 4);
		}
		gl.activeTexture(gl.TEXTURE0);
		gl.bindTexture(gl.TEXTURE_2D, atlas.tex);
		for (const s of fresh) {
			gl.texSubImage2D(
				gl.TEXTURE_2D,
				0,
				s.x,
				s.y,
				s.side,
				s.side,
				gl.RGBA,
				gl.UNSIGNED_BYTE,
				atlas.clear,
			);
		}
	}
	sheetCopy(gl, sc.sheet, into);
	for (const [pid, pic] of sc.headPics) {
		if (sc.frame - pic.seen > HEAD_KEPT) {
			headLetGo(sc, pic);
			sc.headPics.delete(pid);
			sc.headCost.delete(pid);
		}
	}
	// (None drawn flat any more: their texture let go of, 4 MB of the card -
	// made again if any is.)
	if (sc.headAtlas && sc.headPics.size === 0) {
		gl.deleteTexture(sc.headAtlas.tex);
		sc.headAtlas = undefined;
	}
};
// (Its ways, as each head's are worked out: see keyWay.)
const HEAD_TOWARD = [0, 0, 1] as const;
const HEAD_RIGHT = [1, 0, 0] as const;
const HEAD_UP: [number, number, number] = [0, 0, 0];
const HEAD_KEY = [0, 0, 0];
const headsDraw = (
	sc: Scene,
	f: Frame,
	cells: readonly HeadCell[],
	m: Float32Array,
	W: number,
	H: number,
) => {
	const { gl } = sc;
	const { cam } = f;
	if (cells.length === 0) {
		return;
	}
	const toCam = (p: { x: number; y: number; z: number }, d: number) => {
		const dx = cam.pos.x - p.x;
		const dy = cam.pos.y - p.y;
		const dz = cam.pos.z - p.z;
		const l = Math.hypot(dx, dy, dz) || 1;
		return {
			x: p.x + (dx / l) * d,
			y: p.y + (dy / l) * d,
			z: p.z + (dz / l) * d,
		};
	};
	// What each is drawn with, furthest first (each over what is behind
	// it): all sent at once, and drawn so many at a time - each run of them
	// from the same texture (most of them, the heads' own), at most so many
	// a draw.
	const per = HEAD_VECS * 4;
	const room =
		(Math.floor(cells.length / HEADS_AT_ONCE) + 1) * (sc.on.headStep / 4);
	if (sc.headData.length < room) {
		sc.headData = new Float32Array(room);
	}
	const d = sc.headData;
	const runs: { tex: WebGLTexture; from: number; n: number }[] = [];
	let n = 0;
	for (let i = cells.length - 1; i >= 0; i--) {
		const c = cells[i]!;
		const { mid, pic } = c;
		if (!pic) {
			continue;
		}
		const zc = clip(m, mid).z;
		const zf = clip(m, toCam(mid, c.man.body.drawnR ?? c.man.body.headR)).z;
		// (Stretched about the middle of his face, from his size on it.)
		const k = c.r / pic.r;
		const x0 = c.x + pic.dx * k;
		const y0 = c.y + pic.dy * k;
		// (The way to the lamps over him, as his body is lit (see lamps.ts
		// litBy), from where the camera sees him - up as men.ts readyMan's
		// `see` has it - and as long as they are light on his face: in a room
		// of its own, as light or dark as its lamps have it.)
		const { see, lit } = c.man;
		HEAD_UP[0] = see[2]!;
		HEAD_UP[1] = see[5]!;
		HEAD_UP[2] = see[8]!;
		keyWay(HEAD_TOWARD, HEAD_RIGHT, HEAD_UP, HEAD_KEY, lit);
		const light = Math.min(1.04, lit[LIT_FACE]! ** (1 / 2.2));
		// (Each so many heads from a whole step on in what is sent - see
		// headStep.)
		const at =
			Math.floor(n / HEADS_AT_ONCE) * (sc.on.headStep / 4) +
			(n % HEADS_AT_ONCE) * per;
		d[at] = x0;
		d[at + 1] = y0;
		d[at + 2] = x0 + pic.w * k;
		d[at + 3] = y0 + pic.h * k;
		d[at + 4] = pic.ox / pic.tw;
		d[at + 5] = pic.oy / pic.th;
		d[at + 6] = (pic.ox + pic.w) / pic.tw;
		d[at + 7] = (pic.oy + pic.h) / pic.th;
		d[at + 8] = c.x;
		d[at + 9] = c.y;
		d[at + 10] = c.r;
		d[at + 11] = zc;
		d[at + 12] = zf;
		d[at + 13] = HEAD_KEY[0]! * light;
		d[at + 14] = HEAD_KEY[1]! * light;
		d[at + 15] = HEAD_KEY[2]! * light;
		const last = runs.at(-1);
		if (
			last &&
			last.tex === pic.tex &&
			Math.floor(last.from / HEADS_AT_ONCE) === Math.floor(n / HEADS_AT_ONCE)
		) {
			last.n += 1;
		} else {
			runs.push({ tex: pic.tex, from: n, n: 1 });
		}
		n += 1;
	}
	if (n === 0) {
		return;
	}
	// (Sent into the next of a few in turn - see Scene.headBufs.)
	const bytes =
		Math.floor((n - 1) / HEADS_AT_ONCE) * sc.on.headStep +
		HEADS_AT_ONCE * per * 4;
	const into = sc.headBufs.next(
		gl,
		gl.UNIFORM_BUFFER,
		Math.max(bytes, sc.on.headStep),
	);
	const used =
		Math.floor((n - 1) / HEADS_AT_ONCE) * (sc.on.headStep / 4) +
		(((n - 1) % HEADS_AT_ONCE) + 1) * per;
	gl.bufferSubData(gl.UNIFORM_BUFFER, 0, sc.headData, 0, used);
	gl.bindBuffer(gl.UNIFORM_BUFFER, null);
	const { head } = sc.on;
	gl.useProgram(head.p);
	gl.bindVertexArray(sc.on.headVao);
	gl.activeTexture(gl.TEXTURE0);
	gl.uniform1i(head.u("uPic"), 0);
	gl.uniform2f(head.u("uSize"), W, H);
	const tint = f.venue?.tint ?? WHITE;
	gl.uniform3f(head.u("uTint"), tint[0], tint[1], tint[2]);
	gl.uniform1f(head.u("uRim"), LOOK.edge ? 1 : 0);
	gl.uniform1f(head.u("uTurn"), LOOK.light && LOOK.head ? HEAD_TURN : 0);
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	gl.depthMask(false);
	let tex: WebGLTexture | undefined;
	let step = -1;
	let first = -1;
	for (const r of runs) {
		if (r.tex !== tex) {
			gl.bindTexture(gl.TEXTURE_2D, r.tex);
			tex = r.tex;
		}
		const s = Math.floor(r.from / HEADS_AT_ONCE);
		if (s !== step) {
			gl.bindBufferRange(
				gl.UNIFORM_BUFFER,
				HEADS_BINDING,
				into,
				s * sc.on.headStep,
				HEADS_AT_ONCE * per * 4,
			);
			step = s;
		}
		const at = r.from % HEADS_AT_ONCE;
		if (at !== first) {
			gl.uniform1i(head.u("uFirst"), at);
			first = at;
		}
		gl.drawElementsInstanced(gl.TRIANGLES, 6, gl.UNSIGNED_SHORT, 0, r.n);
	}
	gl.depthMask(true);
	gl.disable(gl.BLEND);
};
