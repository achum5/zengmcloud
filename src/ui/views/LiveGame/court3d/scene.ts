import { atBenchHeight, huddleChair } from "./courtsideLayout.ts";
import type { CourtInk } from "../../../../common/courtInks.ts";
import type { Among, Person } from "./courtsidePeople.ts";
import type { TitleStage } from "./titleTimes.ts";
import type { TrophyShape } from "./trophyShape.ts";
import type { AroundSeat } from "./nearRowPeople.ts";
import { type PicCanvas, type PicPen, makeCanvas, pen2d } from "./canvases.ts";
import {
	ballAtRim,
	benchPlane,
	clockFaceAt,
	drawBall,
	drawClockFace,
	drawGlints,
	drawHoop,
	drawShadow,
	FLOOR,
	LED_WALL,
	NEAR_RAFTERS,
	NEAR_RIBBON,
	NEAR_STANDS,
	NEAR_WALL,
	RAFTERS,
	RIBBON,
	RIBBON_SCORE,
	RIBBON_SCORE_FT,
	STANDS,
	standsPoint,
	END_STANDS,
	FLOOR_EDGE,
	END_WALL,
	COURTSIDE_NEAR,
	type CourtsidePaint,
	drawCourtside,
	drawPhotoBoxes,
	photoTape,
	TABLE_FRONT,
	TABLE_TOP,
	type BannerSheet,
	type BoardPictures,
	type BoardScreen,
	type Courtside,
	type HoopFx,
	hoopRing,
} from "./arena.ts";
import { isJumperAnim } from "./jumpers.ts";
import { lapseAt } from "./lapse.ts";
import { BENCH_UP, type LetUp } from "./letUp.ts";
import { ownTime } from "./ownTime.ts";
import type { Confetti } from "./gpu/confetti.ts";
import type { FarMan } from "./gpu/farMen.ts";
import type { PropsLook, StoodOut } from "./gpu/props.ts";
import type { Still, StillLook } from "./gpu/still.ts";
import {
	drawJumbotron,
	type Jumbotron,
	jumbotronBox,
	jumbotronShown,
	ribbonScore,
} from "./jumbotron.ts";
import type { Lamps } from "./lamps.ts";
import type { CourtPicture } from "./courtTexture.ts";
import {
	type FloorAround,
	type FloorRect,
	floorRing,
	floorShade,
	type Strip,
} from "./floorAround.ts";
import { type Bowl, floorCorner } from "./bowlData.ts";
import type { SeatedCrowd } from "./bowlFans.ts";
import { type BowlLook, drawBowl } from "./bowlGl.ts";
import {
	BASELINE_RIG,
	broadcastFocus,
	depthOf,
	MAIN_RIG,
	makeCamera,
	project,
	REPLAY_RIG,
	type Camera,
	type CourtFit,
	type Rig,
	type SeatHere,
	type Shot,
} from "./camera.ts";
import { nearInSight } from "./cameraView.ts";
import { drawCourtLines } from "./courtLines.ts";
import { CROWD_BLOCKS, CROWD_LAG_MS, CROWD_LAG_N } from "./crowdLag.ts";
import { callAt, darkAt, rowSpot } from "./intro.ts";
import { drawLights } from "./lights.ts";
import { ctxPainter, type Painter } from "./painter.ts";
import {
	drawableNow,
	isMadeFrom,
	paintedAgain,
	paintedSize,
	withPixels,
} from "./letGo.ts";
import { type AdPlan, adOn, type AdScreen } from "./arenaAds.ts";
import { AD_SECONDS } from "./clock.ts";
import { type Cut, cutsAfter } from "./afterHorn.ts";
import { type Tight, tightAt } from "./coverage.ts";
import { asksAt } from "./crew.ts";
import { atTable } from "./crewWho.ts";
import { sideWith } from "./crewSide.ts";
import { ballSpot, nextFx, smooth01 } from "./crewSense.ts";
import { slapsAlong } from "./slaps.ts";
import {
	chairsOf,
	RING_KEEP,
	ringAhead,
	ringDone,
	ringHuddle,
	ringState,
	SIT_TURN,
} from "./benchRing.ts";
import {
	atChair,
	BENCH_EASE,
	type BenchFrame,
	benchPhase,
	gettingUp,
	standsHis,
	turnTo,
	WALK_STRIDE,
} from "./benchStand.ts";
import { detailNow, detailTop } from "./detail.ts";
import {
	cameraFor,
	chaseShown,
	chaseSpan,
	type Lens,
	lookedAt,
} from "./lens.ts";
import { coarseHere } from "./here.ts";
import { lineSpan } from "./handshake.ts";
import { huddleTake } from "./huddleTakes.ts";
import { arenaTake } from "./arenaTakes.ts";
import { refTake } from "./refTakes.ts";
import { reviewAt, wordAt } from "./reviews.ts";
import { type BallDrawn, ballDrawn, ballOver } from "./ballTrue.ts";
import { handOnIt, handsRide } from "./handsRide.ts";
import { bonesFor, handsOffBodies, handsOffOver } from "./handsOff.ts";
import { weightAt } from "./limbWeight.ts";
import { SECOND_ROW_BOX } from "./farFloor.ts";
import {
	COUNTER_TOP,
	drawTableBack,
	drawTableItems,
	drawTableRow,
	type ScorersTable,
} from "./scorersTable.ts";
import { STRIP_MS } from "./timelineBits.ts";
import {
	checkingInAt,
	checkInWay,
	kneltAt,
	onWay,
	readyFrom,
} from "./checkInWalk.ts";
import type {
	ArenaShot,
	Beat,
	Chase,
	CheckIn,
	CourtTimeline,
	CrewShot,
	Fx,
	FxKind,
	SitDown,
} from "./director.ts";
import {
	arenaShotAt,
	benchLook,
	ballFaceAt,
	bodyPoint,
	frontAhead,
	frontBegun,
	frontsOver,
	nextStepAhead,
	facingAt,
	pictured,
	poseOf,
	ROOM_STEP,
	stepOf,
	ballIndexAt,
	evalBall,
	evalPlayer,
	selvesAhead,
	quickMoment,
	onFeetAt,
	handWorld,
	fromCut,
	inOnePicture,
	shownAt,
	offenseAt,
	recentFx,
	seatsAt,
	downTo,
	slammed,
	contestOnto,
	swipeOnto,
	tipOnto,
	tensionAt,
	whereIs,
	withBody,
	type BallState,
	type Blend,
	type PlayerState,
} from "./evaluate.ts";
import {
	BALL_R,
	attacks,
	COURT_H,
	COURT_W,
	PHOTO_BACK,
	PHOTO_ROW,
	STANCHION_HALF,
	RIM_Z,
	SEAT_GAP,
	seatSpot,
	CLOCK_BOX,
	STAND_BOX,
	type HungClock,
	standSpot,
	TABLE_X0,
	TABLE_X1,
	TABLE_Y,
	type Pt,
	type Pt3,
	type Side,
	benchEnd,
} from "./geometry.ts";
import { brakeFrom, fastAt, shownFast } from "./pictureSpeed.ts";
import type { Look } from "./dress.ts";
import { rgbOf, shade } from "./colors.ts";
import {
	BENCH_SAT,
	benchLife,
	type BenchPose,
	type BenchSeat,
	benchWatching,
	benchWorn,
	underEase,
} from "./benchLife.ts";
import { type NameTag, nameTag } from "./nameTag.ts";
import { tipView } from "./tipOff.ts";
import { namedAt } from "./tagged.ts";
import { warmupLook } from "./warmup.ts";
import { chairsFor, type Chairs } from "./benchChairs.ts";
import {
	isBreak,
	isFinal,
	type ManLine,
	type SideSums,
	type TeamFouls,
} from "./scoreBug.ts";
import type { CrewMember } from "./crewWho.ts";
import { officialsAhead, officialsAt } from "./officials.ts";
import type { Replay } from "./playback.ts";
import { flightAt, runAt } from "./sound/crowd.ts";
import { clipFrom } from "./withinShot.ts";
import {
	drawTexturedLayers,
	drawTexturedPlane,
	type TexturedPlane,
} from "./planes.ts";
import {
	ANIMS,
	bodyOf,
	bounceAt,
	isGait,
	skeleton,
	type AnimName,
	type Body,
	type Skeleton,
	type V3,
} from "./poses.ts";
import {
	CAST_ALPHA,
	CASTS,
	drawnAs,
	drawSprite,
	prepareSprites,
	restamp,
	startFrame,
	type Scratch,
	type SpriteCache,
} from "./sprite.ts";
import { sweepRuns } from "./runs.ts";

// (What is left out of the props, by the building: see gpu/props.ts.)
const NO_SECOND_ROW = [SECOND_ROW_BOX];
// What is on the scorer's table and on the counter behind it: monitors,
// laptops, consoles (see tools/court3d-arena/extras.py).
const TABLE_THINGS = [
	[TABLE_X0 - 0.2, TABLE_Y - 2.6, 2.55, TABLE_X1 + 0.2, TABLE_Y + 0.2, 6],
	[TABLE_X0 - 0.2, TABLE_Y - 6, 3.85, TABLE_X1 + 0.2, TABLE_Y - 3.9, 7],
] as const;
const NO_STANDS = [STAND_BOX];
const NO_CLOCKS = [STAND_BOX, CLOCK_BOX];

// ARMS ROUND SOMEONE. Each man is a picture of his own, drawn whole over
// whoever is behind him - so a man holding someone nearer the camera than
// he is has his arms round them hidden behind them, and their hands round
// his back are drawn over his front. Hugging (see poses.ts HOLD), his
// picture is drawn twice more just after theirs: just where his arms are -
// from partway down his upper arm (over their shoulder) to his fingertips,
// not over their head, which is in front of his shoulders - and just where
// their hands are, round his back: behind him, not over their own body.
const WRAPS = new Set<AnimName>([
	"embrace",
	"embraceUp",
	"embraceMan",
	"embraceManUp",
	"embraceGrin",
	"embraceManGrin",
]);
// (Held: as near as this, feet apart - and an arm only once it is this far
// round them.)
const HUG_NEAR = 2.6;
const ROUND = 0.3;
type Fig = { st: PlayerState; body: Body; look: Look };
type Capsule = [V3, V3, number];
const armsOver = (
	cam: Camera,
	figs: Fig[],
	cache: SpriteCache | undefined,
): {
	depth: number;
	fig: Fig;
	clip: (ctx: PicPen) => void;
}[] => {
	const huggers = figs.filter((a) => WRAPS.has(a.st.anim));
	if (huggers.length < 2) {
		return [];
	}
	const out: ReturnType<typeof armsOver> = [];
	for (const a of huggers) {
		let b: Fig | undefined;
		let near = HUG_NEAR;
		for (const o of huggers) {
			const d = Math.hypot(o.st.x - a.st.x, o.st.y - a.st.y);
			if (o !== a && d < near) {
				b = o;
				near = d;
			}
		}
		if (!b) {
			continue;
		}
		const depth = depthOf(cam, { x: b.st.x, y: b.st.y, z: 3 });
		if (depth >= depthOf(cam, { x: a.st.x, y: a.st.y, z: 3 })) {
			continue;
		}
		// (As their pictures have them: see drawnAs.)
		const sa = drawnAs(a.st, cache);
		const qa = poseOf(sa);
		const ka = skeleton(a.body, qa);
		const sb = drawnAs(b.st, cache);
		const qb = poseOf(sb);
		const kb = skeleton(b.body, qb);
		const round = (q: typeof qa, k: typeof ka) =>
			(
				[
					[k.armR, q.hugN],
					[k.armL, q.hugF],
				] as const
			).filter(([, w]) => w >= ROUND);
		const mine: Capsule[] = round(qa, ka).flatMap(([arm]) => [
			[part(arm.root, arm.mid, 0.3), arm.mid, a.body.upperR],
			[arm.mid, arm.end, a.body.foreR],
			[arm.end, arm.tip ?? arm.end, a.body.handR],
		]);
		const theirs: Capsule[] = round(qb, kb).flatMap(([arm]) => [
			[part(arm.mid, arm.end, 0.4), arm.end, b.body.foreR],
			[arm.end, arm.tip ?? arm.end, b.body.handR * 1.2],
		]);
		const head = { at: kb.head, r: b.body.headR * 1.3 };
		const torso = {
			from: kb.pelvis,
			to: kb.chest,
			r: b.body.shoulderW * 0.8,
		};
		for (const [caps, notOver] of [
			[mine, []],
			[theirs, [torso]],
		] as const) {
			if (caps.length === 0) {
				continue;
			}
			out.push({
				// (Just in front of them.)
				depth: depth - 0.01,
				fig: a,
				clip: (ctx) => {
					ctx.beginPath();
					for (const [p, q, r] of caps) {
						capsulePath(ctx, cam, sa, p, q, r, 1);
					}
					ctx.clip();
					// (Not over their head, nor - their hands - their own body.)
					for (const c of [
						{ from: head.at, to: head.at, r: head.r },
						...notOver,
					]) {
						ctx.beginPath();
						ctx.rect(0, 0, ctx.canvas.width, ctx.canvas.height);
						capsuleOutline(ctx, cam, sb, c.from, c.to, c.r);
						ctx.clip("evenodd");
					}
				},
			});
		}
	}
	return out;
};
const part = (p: V3, q: V3, u: number): V3 => ({
	f: p.f + (q.f - p.f) * u,
	s: p.s + (q.s - p.s) * u,
	u: p.u + (q.u - p.u) * u,
});
// A limb's piece on the picture, `r` feet round (and `pad` pixels more):
// a run of discs along it, each its own subpath.
const capsulePath = (
	ctx: PicPen,
	cam: Camera,
	st: PlayerState,
	p: V3,
	q: V3,
	r: number,
	pad: number,
) => {
	const P = project(cam, bodyPoint(st, p));
	const Q = project(cam, bodyPoint(st, q));
	const rp = r * P.k + pad;
	const rq = r * Q.k + pad;
	const n = Math.max(
		1,
		Math.ceil(
			Math.hypot(Q.x - P.x, Q.y - P.y) / Math.max(1, Math.min(rp, rq) * 0.5),
		),
	);
	for (let i = 0; i <= n; i++) {
		const u = i / n;
		const x = P.x + (Q.x - P.x) * u;
		const y = P.y + (Q.y - P.y) * u;
		const r0 = rp + (rq - rp) * u;
		ctx.moveTo(x + r0, y);
		ctx.arc(x, y, r0, 0, Math.PI * 2);
	}
};

// (And its outline, as one shape: to leave out of a clip.)
const capsuleOutline = (
	ctx: PicPen,
	cam: Camera,
	st: PlayerState,
	p: V3,
	q: V3,
	r: number,
) => {
	const P = project(cam, bodyPoint(st, p));
	const Q = project(cam, bodyPoint(st, q));
	const rp = r * P.k;
	const rq = r * Q.k;
	const l = Math.hypot(Q.x - P.x, Q.y - P.y);
	if (l < 0.5) {
		const r0 = Math.max(rp, rq);
		ctx.moveTo(P.x + r0, P.y);
		ctx.arc(P.x, P.y, r0, 0, Math.PI * 2);
		return;
	}
	// (Round the back of the one end, along the side, round the front of the
	// other.)
	const a0 = Math.atan2(Q.x - P.x, -(Q.y - P.y));
	ctx.moveTo(P.x + Math.cos(a0) * rp, P.y + Math.sin(a0) * rp);
	ctx.arc(P.x, P.y, rp, a0, a0 + Math.PI);
	ctx.arc(Q.x, Q.y, rq, a0 + Math.PI, a0 + Math.PI * 2);
	ctx.closePath();
};

// The floor is polished: everybody on it shows in it, upside down under
// his feet, this faintly.
const SHINE = 0.24;
const BALL_SHINE_Z = 8;
// And a lit board standing on it, this strongly where they meet it (from
// broadcast frames: a board's blue 0.6 as bright in a dark apron as on the
// board), all of them showing, their tops not much fainter than their feet -
// but softer the higher up them (feet of blur at the top): the light off a
// board's foot has next to no way to spread in the polish, its top's has.
const BOARD_SHINE = 0.6;
const BOARD_SHINE_TOP = 0.6;
const BOARD_SHINE_SOFT = 0.3;
// A board upright on the floor, as it shows in it: upside down under it.
export const inFloor = (p: TexturedPlane): TexturedPlane => ({
	...p,
	origin: { ...p.origin, z: -p.origin.z },
	alongX: { ...p.alongX, z: -p.alongX.z },
	alongY: { ...p.alongY, z: -p.alongY.z },
});
// A board along the court as it shows in the floor: upside down under it,
// plain at its foot, softer and fainter up it - and only as far along as there is
// floor in front of it (the wall along the far side runs on behind the
// stands round the ends, and its shine showed over them). Made once a
// picture.
const shines = new WeakMap<
	PicCanvas,
	{ plane: TexturedPlane; img: PicCanvas }
>();
export const shineOf = (
	board: TexturedPlane,
	img: PicCanvas,
): { plane: TexturedPlane; img: PicCanvas } => {
	let out = shines.get(img);
	if (!out) {
		const size = paintedSize(img);
		const k = size.w / board.w;
		const per = board.alongX.x;
		const at = (x: number) =>
			Math.max(0, Math.min(size.w, ((x - board.origin.x) / per) * k));
		const i0 = per > 0 ? Math.floor(at(FLOOR_EDGE.x0)) : 0;
		const i1 = per > 0 ? Math.ceil(at(FLOOR_EDGE.x1)) : size.w;
		const w = Math.max(1, i1 - i0);
		const h = size.h;
		const cv = makeCanvas();
		const paint = () => {
			cv.width = w;
			cv.height = h;
			const g = pen2d(cv)!;
			// (Softer up it: itself again over itself, moved so far up and
			// down as the row is high - a few strips, each its own way.)
			const most = (BOARD_SHINE_SOFT * k) / Math.abs(board.alongY.z);
			withPixels(img, () => {
				const strips = 6;
				for (let i = 0; i < strips; i++) {
					const y0 = Math.round((i / strips) * h);
					const y1 = Math.round(((i + 1) / strips) * h);
					const off = most * (1 - (i + 0.5) / strips);
					[0, -1, 1].forEach((at, n) => {
						const sy = Math.max(0, Math.min(h - (y1 - y0), y0 + at * off));
						g.globalAlpha = 1 / (n + 1);
						g.drawImage(img, i0, sy, w, y1 - y0, 0, y0, w, y1 - y0);
					});
				}
				g.globalAlpha = 1;
			});
			g.globalCompositeOperation = "destination-in";
			const fade = g.createLinearGradient(0, 0, 0, h);
			fade.addColorStop(0, `rgba(0,0,0,${BOARD_SHINE_TOP})`);
			fade.addColorStop(1, "rgba(0,0,0,1)");
			g.fillStyle = fade;
			g.fillRect(0, 0, w, h);
		};
		paint();
		paintedAgain(cv, paint);
		const u0 = i0 / k;
		const shown = inFloor(board);
		out = {
			plane: {
				...shown,
				origin: {
					x: shown.origin.x + shown.alongX.x * u0,
					y: shown.origin.y + shown.alongX.y * u0,
					z: shown.origin.z + shown.alongX.z * u0,
				},
				w: w / k,
			},
			img: cv,
		};
		shines.set(img, out);
		isMadeFrom(cv, img);
	}
	return out;
};

// ONE FRAME, AS PIXEL ART: the building and the floor laid out in
// perspective, the lines, the shadows, then the players, the two baskets and
// the ball from the back of the picture to the front - all drawn small, on a
// frame a few hundred pixels tall, for the page to blow up without smoothing.

// Everybody on the floor and the ball at time t.
export type Moment = {
	t: number;
	players: PlayerState[];
	ball: BallState;
	// More balls than the one (the warm-ups - see pregame).
	balls?: BallState[];
	// Everyone on the floor in his warm-up top (the warm-ups).
	warm?: boolean;
	// Run through too fast for anybody to be made out (see lapse.ts).
	lapse?: boolean;
};

// (`lapse`: run through far too fast for anybody to be made out - see lapse.ts.)
type Watched = { rate: number; wall: number; lapse?: boolean };
export const momentAt = (
	tl: CourtTimeline,
	t: number,
	roster: { pid: number }[],
	bodyFor: (pid: number) => Body,
	// How fast it is being shown, and the picture's own clock (ms) - see
	// fastLegs.
	look?: Watched,
	// Just cut to (see fromCut).
	cut = false,
): Moment => {
	// (Between frames: the runs not looked at a while let go of - see
	// runs.ts.)
	sweepRuns();
	if (look?.lapse) {
		return { t, lapse: true, ...lapseAt(tl, t, roster, look) };
	}
	return cut
		? fromCut(() => inOnePicture(() => momentNow(tl, t, roster, bodyFor, look)))
		: inOnePicture(() => momentNow(tl, t, roster, bodyFor, look));
};

// THE BALL ALONE AT A MOMENT nobody is worked out at (see poseBeat.ts): off
// the floor, the iron or a hand its path turns a corner between two moments a
// thirtieth of a second apart - straight from the one to the other, it would
// turn back a hand's breadth over the floor. Held, it goes with the man who
// has it (none).
export const ballAlone = (
	tl: CourtTimeline,
	t: number,
	bodyFor: (pid: number) => Body,
): BallState | undefined => {
	const seg = tl.ball[ballIndexAt(tl, t)];
	return !seg || (seg.kind === "hold" && seg.style === "hold")
		? undefined
		: inOnePicture(() => ({
				...ballDrawn(tl, t, bodyFor),
				face: ballFaceAt(tl, t),
			}));
};

// All that the frames from one moment to another read of the steps round them,
// none of it worked out yet, a little at a time: everybody at each first (see
// evaluate.ts THE FRONT) - the most of it -, how far each man's hands are drawn
// back off the men near him (see handsOff.ts), then the curves through those.
const stepsOver = (
	tl: CourtTimeline,
	pids: readonly number[],
	from: number,
	to: number,
	bodyFor: (pid: number) => Body,
): (() => void)[] => {
	const fronts = frontsOver(from, to);
	const out = [
		...frontBegun(tl, fronts[0]!),
		...fronts.flatMap((h) => frontAhead(tl, h)),
		...handsOffOver(tl, pids, from, to, bodyFor),
	];
	for (let g = stepOf(from); g <= to; g += ROOM_STEP) {
		out.push(...nextStepAhead(tl, pids, g - ROOM_STEP));
	}
	return out;
};
// OUT OF A STRETCH RUN THROUGH QUICK, the same way: through it nobody is eased
// off anybody (see evaluate.ts evalQuick), so as the picture brakes into the
// play that comes next all of that is wanted at once, and of a step of the game
// or more each frame till it is down to real speed. Worked out through the
// stretch instead. (`in`: how long till then, ms as it is watched. None: not in
// one, or it is all watched that quick.)
export const quickAhead = (
	tl: CourtTimeline,
	t: number,
	base: number,
	roster: { pid: number }[],
	bodyFor: (pid: number) => Body,
): { from: number; in: number; pieces: () => (() => void)[] } | undefined => {
	const f = shownFast(tl).findLast((x) => x[0] <= t);
	if (!f || t >= f[1] || base >= FF_ALL) {
		return undefined;
	}
	const from = f[1] - brakeFrom(FF_ALL / base);
	if (from <= t) {
		return undefined;
	}
	const step = (from - t) / QUICK_BITS;
	let left = 0;
	for (let i = 0; i < QUICK_BITS; i++) {
		left += step / (base * fastAt(tl, t + (i + 0.5) * step));
	}
	return {
		from,
		in: left,
		pieces: () =>
			stepsOver(
				tl,
				roster.filter((p) => shownAt(tl, p.pid, from)).map((p) => p.pid),
				from,
				Math.min(f[1], from + QUICK_ON),
				bodyFor,
			),
	};
};
const QUICK_BITS = 40;
// (From there on its steps are worked out ahead as any others are.)
const QUICK_ON = 400;

// A CUT WORKED OUT AHEAD, A MAN AT A TIME. Just cut to (the next of the
// key plays - see fromCut), nothing about anybody there is worked out yet:
// each man's arms off the men round him over the steps either side, his
// strides, which way he faces, all of it in the one frame - tens of
// milliseconds, every few seconds of a condensed game. Each of these works
// out one man at `t` as that frame would (or the ball), and keeps it, so
// done between the frames before the cut (see betweenFrames.ts), that frame
// finds it all there already.
// (The ball's in so many: all of it that is to be there.)
const CUT_BALL = 80;
export const cutAhead = (
	tl: CourtTimeline,
	t: number,
	roster: { pid: number }[],
	bodyFor: (pid: number) => Body,
	crew: CrewMember[] = [],
	// (How much of what comes after it, ms: more where it is run into quick.)
	over = ROOM_STEP,
): (() => void)[] => {
	const on = roster.filter((p) => shownAt(tl, p.pid, t)).map((p) => p.pid);
	return [
		// (Those who move by themselves there, before anybody asks after them.)
		...fromCut(() => selvesAhead(tl, on, t, true)),
		// (Its own step's, and the next one's.)
		...stepsOver(tl, on, t, t + over, bodyFor),
		// (Those who work it: see officials.ts.)
		...officialsAhead(tl, t, crew),
		...on.map((pid) => () => {
			inOnePicture(() => evalPlayer(tl, pid, t));
		}),
		...ballOver(tl, t, t + over, bodyFor, CUT_BALL).map((piece) => () => {
			inOnePicture(piece);
		}),
		() => {
			inOnePicture(() => {
				ballDrawn(tl, t, bodyFor);
				ballFaceAt(tl, t);
			});
		},
	].map((piece) => () => {
		fromCut(piece);
	});
};
// (Run through quick, each man only as he is himself: see evaluate.ts
// evalQuick.)
const momentNow = (
	tl: CourtTimeline,
	t: number,
	roster: { pid: number }[],
	bodyFor: (pid: number) => Body,
	look?: { rate: number; wall: number },
): Moment => {
	const quick = look !== undefined && ranQuick(look.rate);
	const worked = () => momentOf(tl, t, roster, bodyFor, look, quick);
	return quick ? quickMoment(t, worked) : worked();
};
const momentOf = (
	tl: CourtTimeline,
	t: number,
	roster: { pid: number }[],
	bodyFor: (pid: number) => Body,
	look: { rate: number; wall: number } | undefined,
	quick: boolean,
): Moment => {
	const players: PlayerState[] = [];
	for (const p of roster) {
		// (The men on the bench are drawn there from elsewhere - see
		// benchStates.)
		if (!shownAt(tl, p.pid, t)) {
			continue;
		}
		const st = evalPlayer(tl, p.pid, t);
		if (st.shown) {
			players.push(
				pictured(
					withBody(
						look && look.rate > FF_FROM ? fastLegs(st, look) : st,
						bodyFor(p.pid),
					),
				),
			);
		}
	}
	const ball: BallDrawn & { face: number } = {
		...(quick ? evalBall : ballDrawn)(tl, t, bodyFor),
		face: ballFaceAt(tl, t),
	};
	(quick ? handOnIt : handsRide)(tl, t, players, ball, bodyFor);
	// (Whoever has his hands near it, not holding it, has them on it.)
	for (const p of players) {
		if (p.pid === ball.holder) {
			p.ballFace = ball.face - p.yaw;
		}
		const dz = ball.z - p.z;
		if (
			p.pid !== ball.holder &&
			dz > BALL_BY_LOW &&
			Math.hypot(ball.x - p.x, ball.y - p.y) < BALL_BY_REACH &&
			atHand(p, bodyFor(p.pid), ball)
		) {
			p.ballBy = {
				x: ball.x - p.x,
				y: ball.y - p.y,
				z: dz,
				...(ball.holder !== undefined ? { held: true } : {}),
			};
		}
	}
	// (Bent to pick it up: his hands to where it lies.)
	for (const p of players) {
		if (!p.push) {
			Object.assign(p, downTo(tl, t, p, ball, bodyFor(p.pid)));
		}
	}
	// (Throwing it down: his hand down into the ring with it, and on the iron.)
	for (const p of players) {
		if (p.dunk) {
			Object.assign(p, slammed(tl, t, p, ball, bodyFor));
		}
	}
	const bonesOf = bonesFor(bodyFor);
	palmsOn(players, bodyFor, bonesOf);
	// (A hack, a reach, a poke: onto the ball, or the arm he goes for.)
	const all = players.map((st) => ({ st, body: bodyFor(st.pid) }));
	const teamOf = (pid: number) => players.find((q) => q.pid === pid)?.team;
	for (const { st, body } of all) {
		const tap =
			contestOnto(tl, st, body, bodyFor) ??
			tipOnto(tl, t, st, body) ??
			swipeOnto(st, body, ball, all, teamOf);
		if (tap) {
			st.tap = tap;
		}
	}
	if (!quick) {
		for (const p of players) {
			p.weight = weightAt(tl, p.pid, t, ball, ball.holder !== undefined);
		}
	}
	// (Last, with his arms where all that has them: no hand inside anybody. Run
	// through quick, as they are now alone: see evalQuick.)
	handsOffBodies(
		players,
		bodyFor,
		bonesOf,
		ball,
		quick ? undefined : { tl, t },
	);
	return { t, players, ball };
};
// A hand of his on another man's body - a hand check, an arm bar, boxing
// him out, a hand on a teammate's back - flat on him, its fingers open (see
// sculpt.ts): its middle this near the other man's torso (feet, off its
// surface), only for men this near each other across the floor, and not a
// hand busy with the ball.
const PALM_NEAR = 3.2;
const PALM_ON = 0.3;
const palmsOn = (
	players: PlayerState[],
	bodyFor: (pid: number) => Body,
	bonesOf: (q: PlayerState) => Skeleton,
) => {
	const torsos = new Map<PlayerState, { a: Pt3; b: Pt3; r: number }>();
	const torsoOf = (q: PlayerState) => {
		let o = torsos.get(q);
		if (!o) {
			const body = bodyFor(q.pid);
			const sk = bonesOf(q);
			o = {
				a: bodyPoint(q, sk.pelvis),
				b: bodyPoint(q, sk.chest),
				r: (body.shoulderW + body.depth) / 4,
			};
			torsos.set(q, o);
		}
		return o;
	};
	for (const p of players) {
		// (Nor a hand swinging past a man as he runs by him.)
		if (p.holding || p.dribble !== undefined || isGait(p.anim)) {
			continue;
		}
		const near = players.filter(
			(q) => q !== p && Math.hypot(q.x - p.x, q.y - p.y) < PALM_NEAR,
		);
		if (near.length === 0) {
			continue;
		}
		const sk = bonesOf(p);
		const on: { R?: boolean; L?: boolean } = {};
		for (const [k, arm] of [
			["R", sk.armR],
			["L", sk.armL],
		] as const) {
			const tip = arm.tip ?? arm.end;
			const h = bodyPoint(p, {
				f: (arm.end.f + tip.f) / 2,
				s: (arm.end.s + tip.s) / 2,
				u: (arm.end.u + tip.u) / 2,
			});
			for (const q of near) {
				const T = torsoOf(q);
				const dx = T.b.x - T.a.x;
				const dy = T.b.y - T.a.y;
				const dz = T.b.z - T.a.z;
				const L2 = dx * dx + dy * dy + dz * dz || 1e-9;
				const u = Math.max(
					0,
					Math.min(
						1,
						((h.x - T.a.x) * dx + (h.y - T.a.y) * dy + (h.z - T.a.z) * dz) / L2,
					),
				);
				const d = Math.hypot(
					h.x - T.a.x - dx * u,
					h.y - T.a.y - dy * u,
					h.z - T.a.z - dz * u,
				);
				if (d - T.r < PALM_ON) {
					on[k] = true;
					break;
				}
			}
		}
		if (on.R || on.L) {
			p.palmOn = on;
		}
	}
};
// How near him the ball is (feet, across the floor), and how far up off his
// feet at the least, for his hands to meet it - and how near a hand of his
// (feet, from its middle). (Only then: where it is goes into his picture,
// and nearer than that it makes no difference to it - a new one every
// frame for nothing.)
const BALL_BY_REACH = 3.2;
const BALL_BY_LOW = 1.2;
const BALL_BY_HAND = 1.05;
const atHand = (
	p: PlayerState,
	body: Body,
	ball: { x: number; y: number; z: number },
) => {
	const sk = skeleton(body, poseOf(p));
	return [sk.armR, sk.armL].some((arm) => {
		const tip = arm.tip ?? arm.end;
		const h = bodyPoint(p, {
			f: (arm.end.f + tip.f) / 2,
			s: (arm.end.s + tip.s) / 2,
			u: (arm.end.u + tip.u) / 2,
		});
		return Math.hypot(h.x - ball.x, h.y - ball.y, h.z - ball.z) < BALL_BY_HAND;
	});
};

// RUN THROUGH QUICK. Many times real speed, a frame of the picture is a good
// part of a stride on from the last - each one a different moment of it, his
// legs flickering from one to another at random. Past a few times real
// speed, a stride's legs go round on the picture's own clock instead - a
// quick, even stride as he goes - eased over from his own between FF_FROM
// and FF_ALL times real speed.
// How near the floor (feet, its bottom off it) a dribbled ball is squashed
// against it.
const BALL_HIT_Z = 0.12;
const FF_FROM = 3;
const FF_ALL = 6;
export const ranQuick = (rate: number): boolean => rate >= FF_ALL;
// One stride on the picture's clock (ms).
const FF_STRIDE_MS = 320;
const BALL_CYCLES = new Set<AnimName>([
	"dribble",
	"dribbleWalk",
	"carry",
	"post",
]);
const fastLegs = (
	st: PlayerState,
	look: { rate: number; wall: number },
): PlayerState => {
	if (ANIMS[st.anim].kind !== "cycle") {
		return st;
	}
	const u = Math.min(1, (look.rate - FF_FROM) / (FF_ALL - FF_FROM));
	const w = u * u * (3 - 2 * u);
	// (Each man on his own step.)
	const phase = look.wall / FF_STRIDE_MS + ((st.pid * 0.618034) % 1);
	// (His arms go with his legs once they are mostly on the picture's clock
	// - unless they are busy with the ball.)
	const arms = w >= 0.5 && !BALL_CYCLES.has(st.anim);
	// (His feet down on the game's clock are not the ones down on this one.)
	const lock: PlayerState["lock"] = st.lock && [
		st.lock[0] * (1 - w),
		st.lock[1] * (1 - w),
	];
	return {
		...st,
		...(arms ? { phase } : {}),
		stride: { anim: st.anim, phase, w },
		...(lock ? { lock } : {}),
		// (And the bob of it with them - not him jumping up and down at
		// random.)
		...(isGait(st.anim)
			? { z: st.z + (bounceAt(st.anim, phase) - st.z) * w }
			: {}),
	};
};

// The stands' pictures: sat, on their feet, doing the wave.
export type StandsPaint = {
	stands: PicCanvas;
	standsUp: PicCanvas;
	standsWave: PicCanvas;
	// Sat, the home crowd's hands together - the other half of a clap.
	standsClap?: PicCanvas;
	// The stands half empty (see seatsAt), side and ends.
	standsSparse?: PicCanvas;
	endStandsSparse?: PicCanvas;
	// Behind each basket (the same pictures at both ends).
	endStands?: [PicCanvas, PicCanvas, PicCanvas];
};

// The building's pictures, painted once a game.
export type ArenaPaint = {
	// The home floor, from the 2D court's drawing (see courtTexture) - until it
	// is ready, plain wood.
	court?: CourtPicture;
	// The floor round it, out to the stands (see floorAround.ts) - until it
	// is ready, the apron's one color.
	around?: FloorAround;
	// The stands' pictures - painted the first time they are drawn: never,
	// with the bowl built (below) drawn in their place.
	crowd: () => StandsPaint;
	// The seats on the floor behind each basket and in the far corners (see
	// paintCourtside).
	courtside?: Courtside;
	// The two rows behind the scorer's table (see scorersTable.ts).
	table?: ScorersTable;
	// The lit panel on the faces of the baskets' bases - and what is printed
	// on the baskets built in Blender (see arena.ts paintBasketPrint).
	stanchion?: PicCanvas;
	basketPrint?: PicCanvas;
	// What each basket's pads are colored (the left's, the right's), where it
	// isn't the home team's first color.
	basketPads?: readonly [string, string];
	// Which of the building's sponsors its boards have, and when (see
	// arenaAds.ts AdPlan) - none for a place of its own.
	adPlan?: Pick<AdPlan, "turns" | "each">;
	// Every screen the LED boards can show (see boardAt).
	boards: Record<"wall" | "ribbon", BoardPictures> &
		Partial<Record<"end" | "table" | "basket", BoardPictures>>;
	// The board over center court (see jumbotron.ts).
	jumbotron?: Jumbotron;
	// (Painted when first drawn: only where the page draws the building
	// itself, no card to - see bowlGl.ts.)
	rafters: () => PicCanvas;
	// What is on each of the banners in the rafters, for the cloth ones
	// built in Blender (see bowlGl.ts) - none where none hang.
	banners?: BannerSheet;
	tableTop: PicCanvas;
	tableFront: PicCanvas;
	bench: [PicCanvas, PicCanvas];
	// Each bench's team color (road, home: see paintBench), for its chairs
	// built in Blender.
	benchColors?: [string, string];
	// What is on the backs of the benches' chairs (see paintChairCrest).
	chairCrest?: PicCanvas;
	// The bowl built in Blender, drawn on the graphics card in place of the
	// stands' pictures (see bowlGl.ts) - and the crowd in its seats, the
	// seats' color. (`bowlSoon`: there is one, its file still on its way.)
	bowlSoon?: boolean;
	// The building as one picture, with the court alone in it (see gpu/still.ts) -
	// and how it is now.
	still?: { of: Still; look: StillLook };
	bowl?: {
		data: Bowl;
		gardenRed?: boolean;
		// Its baskets hang from the ceiling (see bowlData.ts).
		hung?: boolean;
		clock?: HungClock;
		// From before there were screens (see bowlData.ts).
		old?: boolean;
		// Its upper level's front bare: no score along it either.
		bare?: boolean;
		crowd: SeatedCrowd;
		// Those in the near side's front rows, solid (see nearRows.ts).
		front?: Person[];
		// And round a seat watched from: so many at most, none further off than
		// so many feet.
		round?: (seat: SeatHere, far: number, most: number) => AroundSeat;
		seatColor: string;
		seatDark?: string;
		seatThird?: string;
		seatUpper?: string;
		seatFourth?: string;
		seatFifth?: string;
		seatShell?: string;
		benchColor?: string;
		trimColor?: string;
	};
};

// The court picture's plane: where the picture lies, in feet - the 2D
// court's own frame, or more round it for a wide floor picture.
const courtPlane = (pic: CourtPicture): TexturedPlane => ({
	origin: { x: pic.x, y: pic.y, z: 0 },
	alongX: { x: 1, y: 0, z: 0 },
	alongY: { x: 0, y: 1, z: 0 },
	w: pic.w,
	h: pic.h,
});

export type Frame = {
	// The frame being drawn: small, a pixel-art pixel to a canvas pixel.
	ctx: PicPen;
	scratch: Scratch;
	sprites: SpriteCache;
	cam: Camera;
	moment: Moment;
	// On its way from one moment worked out to the next (see poseBeat.ts):
	// which that is, and how far - everybody's `next` in it what he is on his
	// way to. (Not said: worked out for this very frame.)
	way?: { n: number; part: number; apart?: boolean };
	tl: CourtTimeline;
	roster: { pid: number; team: Side }[];
	bodyFor: (pid: number) => Body;
	lookFor: (pid: number) => Look;
	padColor: string;
	// The home floor's line paint ("" for none: its picture has its own).
	lineInk: CourtInk;
	// A college floor's lines (see courtMarks.ts), not a pro one's.
	collegeLines?: boolean;
	// The floor round the court, past the lines (the court's apron color).
	apron?: string;
	// The warm-up tops the bench wears, by team.
	warmups: [string, string];
	shotClock: string;
	// The score [road, home], for the board over center court - as the
	// score bug has it - and its clock (or HALF, FINAL) and period.
	score?: [number, number];
	// (Each side's fouls and bonus, its men on the floor - home first: for the
	// boards that have them.)
	fouls?: TeamFouls;
	men?: [ManLine[], ManLine[]] | undefined;
	// What each side has of the rest of the box score (home first).
	sums?: [SideSums, SideSums] | undefined;
	clock?: string;
	// The boards' turn by the game's clock (see clock.ts adTurnAt).
	adTurn?: number;
	period?: string;
	arena: ArenaPaint;
	// The crowd on its feet (0..1), and which way its arms are this instant -
	// and, if either end behind a basket is doing something of its own (see
	// crowdAt), that end's.
	crowd: Crowd;
	// The crowd a moment ago, and before that, in the live game (see
	// crowdLagAt).
	crowdLag?: Float32Array;
	// (Every seat that is ever taken tonight taken: for a picture of the building
	// kept all game - see stillTaker.ts.)
	full?: true;
	// The picture's own time (ms - see show.ts livesOn), for what idles by itself -
	// the bench - rather than the game's, which races through a fast-forward and
	// jumps at a cut.
	now?: number;
	// How big a name tag is drawn, in picture pixels (see nameTag.ts tagScale).
	textScale: number;
	// How many picture pixels to a CSS pixel of the screen (about as much to
	// the eye on a phone as on a desktop): for what must stay in sight from
	// far away - the rims, the nets' cords. (1 if not told.)
	cssPx?: number;
	// What is laid over the picture - the score bug, the line over it - each
	// a box (shares of the picture: across from x0 to x1, down from y0): the
	// tag under the man with the ball goes over his head instead of behind
	// one.
	tagClear?: { x0: number; x1: number; y0: number }[];
	// Off the play: a look round the building, in on a huddle, the starting
	// lineups - or a replay of it, shown clean - nobody's name tag over it.
	away?: boolean;
	// In close on a man, a long lens's: the building behind him this far out
	// of focus (picture pixels).
	soft?: number;
	// Him alone, drawn sharp over the rest of it drawn soft (see gpu/focus.ts
	// focusSplit): a picture of its own each frame, after the rest's.
	apart?: true;
	// All of it to be made soft once it is drawn (the rest of that one):
	// no finer than shows through that (see gpu/men.ts BLURRED_FACES).
	blurred?: true;
	// Of a title being presented, what of it is in this one, where it is one
	// of two (see gpu/focus.ts focusSplit): the house lights down, the
	// stage, the trophy - and the confetti in the air with that.
	titleParts?: { house?: true; stage?: true; trophy?: true };
	// A picture taken off the game's men, never seen (the lead-in's
	// headshots - see leadInHeads.ts): its men made ready apart from the
	// game's, which are kept as they were (in the one list, every man of
	// the game not in it was forgotten, all of them made ready again from
	// nothing the next frame).
	shot?: true;
	// Its men stood for their pictures (see studio.ts): their faces at
	// rest, their eyes to the lens - no blink, nothing to look at.
	posed?: true;
	// Those on the bench, if worked out already - at a break, as they are
	// with the men in the huddle (see acting.ts); else as they sit watching
	// (see benchStates).
	bench?: BenchMan[];
	// The officials, the coaches and the photographers (see crew.ts), and
	// any of their cameras going off. (`extra`: one of a scene's crowd of
	// its own - see CrewMember.)
	crew?: { st: PlayerState; body: Body; look: Look; extra?: true }[];
	// Those far off, a hundred of them maybe (a football team's sideline),
	// each a picture of himself till he is near (see gpu/farMen.ts).
	far?: readonly FarMan[];
	// And all there are of them, out now or not (the dance team, the
	// moppers): their heads on the card ahead, not kept on the page till
	// they are first seen (see gpu/heads3d.ts headsAhead).
	crewAll?: ReadonlyMap<number, { look: Look }>;
	flashes?: Pt3[];
	// A title won, the trophy to be presented or being presented (see
	// titleStage.ts): what the trophy is, whether they are on the stage now,
	// and a college one's wall behind them.
	title?: {
		stage: TitleStage;
		t: number;
		on: boolean;
		trophy: TrophyShape;
		wall?: PicCanvas;
	};
	// Each side's colors [road, home] (main, trim), for the lights swept over
	// the floor at the starting lineups.
	teamColors?: [string, string][];
	// The picture all black (dipped between clips, held black till the men
	// in it can be drawn): none of it seen - only the new pictures of the
	// men in it made, with all the frame's time for them.
	black?: boolean;
	// Black, but on the graphics card drawn all the same, unseen: its first
	// frames, so all it is to draw is made ready on it (its programs, the
	// pictures sent it) before any of it is seen - see Court3D.tsx warming.
	warm?: boolean;
	// Not a game's floor at all (see Venue): somewhere else on it.
	venue?: Venue;
};

// THE BUILDING DRESSED FOR SOMETHING ELSE - draft night (see draftHall.ts):
// the stands, the boards and the rafters as they are, but on the floor its
// own things in place of the court, the table, the benches and the baskets.
export type Venue = {
	// The floor and all that stands at the back of it, under everybody.
	floor: (ctx: PicPen, cam: Camera, t: number) => void;
	// What stands among the people, each drawn in its place by how far off.
	items: (
		ctx: PicPen,
		cam: Camera,
		t: number,
	) => { depth: number; draw: () => void }[];
	// Over the whole picture once everybody is in it: its lights, its smoke.
	over?: (ctx: PicPen, cam: Camera, t: number) => void;
	// Stands all the way round - the near side's too, for cameras on the
	// floor looking back at it.
	round?: true;
	// Its own pictures on the building's LED boards, in place of the home
	// team's: along the front of the stands, the ribbon, round the ends.
	boards?: {
		wall: PicCanvas;
		ribbon: PicCanvas;
		end?: PicCanvas;
	};
	// How high the floor under a spot is (a stage, its steps - feet).
	ground?: (x: number, y: number) => number;
	// (Or not a room: ground in the open, everybody's shadow lying on it -
	// see `casts`: under a sun, or a stadium's banks of lamps. One or two of
	// them each: so far over the ground, x and y, for each foot up he is; and
	// how dark, both.)
	casts?: {
		ways: readonly [readonly [number, number], readonly [number, number]];
		alpha: number;
	};
	// Not in the building at all: a room of its own in place of it (the
	// team plane - see teamDay/room.ts), drawn on the graphics card first,
	// how near each of it is kept so the men go behind what is in front of
	// them - false if it can't be yet. No stands; nothing of it without the
	// card.
	room?: (
		gl: WebGL2RenderingContext,
		cam: Camera,
		W: number,
		H: number,
		floor: VenueFloor,
		// (Where the scene is: what of the room is set out then - a press
		// conference's table, through the talk alone.)
		t: number,
	) => boolean;
	// A room with the home court laid in it, its baskets stood on it (the
	// team's practice gym): `room` draws its floor alone, the court's
	// pictures on it; the court's lines, the men's shadows and what shows of
	// them in the floor go over that; then the rest of the room (`roomOver`)
	// and the baskets, the men among them.
	court?: true;
	// The game's own benches along its far sideline, as in the arena - the
	// men on them, sat and up off them, checking in (a scrimmage in the
	// team's gym: its room built with chairs where the game sits them - see
	// gymGame.ts).
	bench?: true;
	// A board of its own showing the game (a gym's on its wall - see
	// gymGame.ts): told the score [road, home], the clock and the period
	// before it is drawn.
	board?: (
		score: [number, number] | undefined,
		clock: string,
		period: string,
	) => void;
	roomOver?: (
		gl: WebGL2RenderingContext,
		cam: Camera,
		W: number,
		H: number,
	) => void;
	// What in a room the men are seen through, over them all once they are
	// drawn: a cold tub's water (see teamDay/water.ts).
	through?: (
		gl: WebGL2RenderingContext,
		cam: Camera,
		W: number,
		H: number,
		t: number,
	) => void;
	// Not a place at all: the game's own picture, out of focus behind a man
	// in close on a long lens (see gpu/focus.ts) - him as he is there.
	focus?: true;
	// The light on the people in it, over the court's (each of its colors
	// so much of it - on the graphics card): a cabin at night's, dim and
	// warm.
	tint?: readonly [number, number, number];
	// The lamps it has, the people in it lit by them, where they are (see
	// lamps.ts) - none: as under the building's.
	lamps?: Lamps;
	// How much more of everybody shows in its floor than in the arena's (a
	// gym's, polished and looked along from low down).
	shine?: number;
};

// The home floor's pictures, for a room that lays them on its own floor
// (see Venue.court): the court's, the floor round it, the apron's color
// where that isn't made.
export type VenueFloor = {
	court?: CourtPicture;
	around?: FloorAround;
	apron: string;
};

const fxLevel = (
	tl: CourtTimeline,
	t: number,
	kind: "swish" | "clank" | "dunk",
	ms: number,
	rim: Side,
): number => {
	const f = recentFx(tl, t, [kind], ms, rim);
	return f ? Math.max(0, 1 - (t - f.t) / ms) : 0;
};

// A cheap hash to a number in [0, 1), so the same flashes go off every time.
const unitHash = (a: number, b: number): number => {
	let h =
		Math.imul((a | 0) ^ 0x9e3779b9, 0x85ebca6b) ^ Math.imul(b + 1, 0xc2b2ae35);
	h ^= h >>> 15;
	h = Math.imul(h, 0x2c1b3c6d);
	h ^= h >>> 12;
	return (h >>> 0) / 2 ** 32;
};

// Cameras going off in the stands after a big dunk.
const drawFlashes = (
	ctx: PicPen,
	cam: Camera,
	tl: CourtTimeline,
	t: number,
) => {
	const fx = recentFx(tl, t, ["dunk"], 1700);
	if (!fx || !fx.big) {
		return;
	}
	const since = t - fx.t;
	for (let i = 0; i < 36; i++) {
		const fire = 60 + unitHash(fx.t, i * 3) * 1500;
		const age = since - fire;
		if (age < 0 || age > 110) {
			continue;
		}
		const p = project(
			cam,
			standsPoint(
				-30 + unitHash(fx.t, i * 3 + 1) * 154,
				1 + unitHash(fx.t, i * 3 + 2) * 26,
			),
		);
		if (
			p.x < -20 ||
			p.x > cam.viewW + 20 ||
			p.y < -20 ||
			p.y > cam.viewH + 20
		) {
			continue;
		}
		const a = 1 - age / 110;
		const r = Math.max(4, p.k * 1.4);
		const g = ctx.createRadialGradient(p.x, p.y, 0, p.x, p.y, r);
		g.addColorStop(0, `rgba(255,255,255,${a})`);
		g.addColorStop(0.25, `rgba(235,240,255,${0.6 * a})`);
		g.addColorStop(1, "rgba(220,230,255,0)");
		ctx.fillStyle = g;
		ctx.beginPath();
		ctx.arc(p.x, p.y, r, 0, Math.PI * 2);
		ctx.fill();
	}
};

// How much of the crowd is on its feet (0..1): the home crowd erupts at a
// big play of its team's - a block, nearly as much. (The road team's big
// plays it sits on its hands for: from the footage, a building goes quiet
// and still for those, it doesn't get up.)
// IN A RUN (from the footage: the Warriors' 11-0 in a minute against
// Memphis) the building sits back down between baskets, but each one is a
// bigger pop than the last: up longer for each, and from the third in a row
// even an ordinary basket brings some of it up.
const BLOCK_UP = 0.8;
const RUN_FROM = 3;
const RUN_HOLD_MS = 450;
const RUN_HOLD_MOST = 3400;
const RUN_UP = 0.35;
const RUN_UP_STEP = 0.15;
const RUN_UP_MOST = 0.75;
export const crowdUp = (tl: CourtTimeline, t: number): number => {
	const n = runAt(tl, t);
	const hold = Math.min(
		RUN_HOLD_MOST,
		HOLD_MS + RUN_HOLD_MS * Math.max(0, n - 1),
	);
	let up = 0;
	const fx = sideFx(tl, t, ["roar", "block"], hold + SIT_MS, 1);
	if (fx) {
		up = crowdLevel(t - fx.t, hold) * (fx.kind === "block" ? BLOCK_UP : 1);
	}
	if (n >= RUN_FROM) {
		const c = recentFx(tl, t, ["cheer"], hold + SIT_MS);
		if (c?.team === 1) {
			up = Math.max(
				up,
				crowdLevel(t - c.t, hold) *
					Math.min(RUN_UP_MOST, RUN_UP + RUN_UP_STEP * (n - RUN_FROM)),
			);
		}
	}
	return up;
};
// One side's last of these within the window (the home side's, 1).
const sideFx = (
	tl: CourtTimeline,
	t: number,
	kinds: FxKind[],
	windowMs: number,
	team: Side,
): Fx | undefined => {
	let at = t;
	for (;;) {
		const f = recentFx(tl, at, kinds, windowMs - (t - at));
		if (!f || f.team === team) {
			return f;
		}
		at = f.t - 0.001;
	}
};
// Up, a moment on its feet (`hold` ms from the start), and down: how much of
// it, `e` ms after.
const HOLD_MS = 1800;
const SIT_MS = 900;
const crowdLevel = (e: number, hold = HOLD_MS): number =>
	e < 260 ? e / 260 : e < hold ? 1 : Math.max(0, 1 - (e - hold) / SIT_MS);

// UP WITH THE SHOT: a home three with a run going, or any home three with
// the game on the line - and with the building on its feet for the last
// possessions, every home shot. From the footage, a beat after the ball
// leaves his hand the seats come up, arms high, while it is still in the
// air. The same whether it is going in or not, till it does or doesn't:
// then a make is the building's roar, and a miss sits it back down.
const RISE_AFTER = 350;
const RISE_MS = 400;
const RISE_HOLD = 250;
const RISE_DOWN = 800;
const RISE_RUN = 0.6;
const RISE_LATE = 0.8;
export const shotRiseAt = (tl: CourtTimeline, t: number): number => {
	const f = flightAt(tl, t);
	if (!f || f.team !== 1 || t > f.t1 + RISE_HOLD + RISE_DOWN) {
		return 0;
	}
	const level =
		onFeetAt(tl, f.t0) >= 1 || (f.three && tensionAt(tl, f.t0) >= 1)
			? RISE_LATE
			: f.three && runAt(tl, f.t0) >= 2
				? RISE_RUN
				: 0;
	if (level === 0) {
		return 0;
	}
	const e = t - f.t0 - RISE_AFTER;
	const up = e <= 0 ? 0 : Math.min(1, e / RISE_MS);
	const down =
		t <= f.t1 + RISE_HOLD
			? 1
			: Math.max(0, 1 - (t - f.t1 - RISE_HOLD) / RISE_DOWN);
	return level * Math.min(up, down);
};

// A TIMEOUT INTO A RUN (the other side stopping it, as a rule): from the
// footage, the building up and roaring into the break - and then sat for
// it.
const TIMEOUT_ROAR_MS = 5000;
const TIMEOUT_SIT_MS = 2000;
export const timeoutRoarAt = (tl: CourtTimeline, t: number): number => {
	const beat = beatAt(tl, t);
	if (beat?.type !== "timeout" || t < beat.actionStart) {
		return 0;
	}
	if (runAt(tl, beat.actionStart) < RUN_FROM) {
		return 0;
	}
	const e = t - beat.actionStart;
	return e < 300
		? e / 300
		: e < TIMEOUT_ROAR_MS
			? 1
			: Math.max(0, 1 - (e - TIMEOUT_ROAR_MS) / TIMEOUT_SIT_MS);
};

// On its feet for the last possessions of a close one (see onFeetAt).
const FEET_UP = 0.9;

// STUNNED: a road basket with the building on its feet for the last
// possessions. From the footage (Haliburton's winners in Oklahoma City and
// at the Garden), it stays up - but still: no arms, no clapping - for a few
// seconds, and if that put it away, then sits. (How long ago it went in,
// ms.)
const STUNNED_MS = 6000;
const STILL_MS = 3500;
const STILL_SIT_MS = 3000;
export const stunnedAt = (tl: CourtTimeline, t: number): number | undefined => {
	const c = recentFx(tl, t, ["cheer"], STUNNED_MS);
	return c?.team === 0 && onFeetAt(tl, c.t) >= 1 ? t - c.t : undefined;
};
// Stood there still that long, then sat down over a few seconds.
const stillUp = (since: number): number =>
	since < STILL_MS
		? FEET_UP
		: FEET_UP * Math.max(0, 1 - (since - STILL_MS) / STILL_SIT_MS);

// The final horn: who won, and how long ago (ms) - if it has gone.
const finalHorn = (
	tl: CourtTimeline,
	t: number,
): { since: number; winner: Side; big: boolean } | undefined => {
	const beat = beatAt(tl, t);
	if (beat?.type !== "gameOver" || t < beat.actionStart) {
		return undefined;
	}
	const cheer = recentFx(tl, t, ["cheer"], t - beat.actionStart + 1);
	return cheer?.team === undefined
		? undefined
		: {
				since: t - beat.actionStart,
				winner: cheer.team,
				big: cheer.big === true,
			};
};
// At the horn, a home win brings the whole building up - arms going, then
// on its feet applauding as the teams shake hands; a road win sits it down
// (but for the road fans' few seconds).
const HORN_UP_MS = 260;
const HORN_WAVE_MS = 5000;
const HORN_SETTLE_MS = 4000;
const HORN_STAY = 0.55;

// THE FANS BEHIND THE BASKET: the visitors at the line, the home fans in
// the stands behind the basket he shoots at are up, arms going, to put him
// off - from his walk to the line until the ball comes down, then sat again.
// (A home shooter they leave be.)
const FT_WAVE_FROM = 400;
const FT_WAVE_UP_MS = 300;
const FT_WAVE_DOWN_MS = 600;
const FT_WAVE_EVERY = 90;
// (`clap`: sat, the home crowd's hands together just now - see clapAt.
// `still`: those up, stood there with their arms down - some with their
// hands on their heads - not up cheering. `arms`: what has their arms going
// - the roar (1, between waves arms high), a home win settling (2, now and
// then, arms high between), putting off a visitor at the line (3), on its
// feet for a finish (4, now and then, stood still between) - and `claps`: a
// hand for a basket, or along with DEFENSE on the boards: so each fan can go
// at his own pace, not the whole building on one beat - see crowdLagAt.)
type Arms = 1 | 2 | 3 | 4;
type Stand = {
	up: number;
	wave: boolean;
	clap?: boolean;
	still?: boolean;
	arms?: Arms;
	claps?: "hand" | "chant";
};
export type Crowd = Stand & { ends?: [Stand | undefined, Stand | undefined] };
const endsAt = (tl: CourtTimeline, t: number, now: number): Crowd["ends"] => {
	const beat = beatAt(tl, t);
	if (beat?.type !== "ft" && beat?.type !== "missFt") {
		return undefined;
	}
	// Its shot: the ball going in, or off the iron, at its line.
	const shot = recentFx(
		tl,
		beat.end,
		["swish", "clank"],
		beat.end - beat.preStart,
	);
	// (The visitors' rim - the left in the first half, the right after it.)
	const rim = attacks(0);
	if (shot?.rim !== rim) {
		return undefined;
	}
	const from = beat.preStart + FT_WAVE_FROM;
	const up = Math.max(
		0,
		Math.min(1, (t - from) / FT_WAVE_UP_MS, 1 - (t - shot.t) / FT_WAVE_DOWN_MS),
	);
	if (up <= 0) {
		return undefined;
	}
	const end: Stand = {
		up,
		wave: Math.floor(now / FT_WAVE_EVERY) % 2 === 0,
		arms: 3,
	};
	return rim === 0 ? [end, undefined] : [undefined, end];
};

// THE OPENING TIP: the building on its feet for it, from a moment before
// the toss till the game is under way - and back down in its seats.
const TIP_STAND_FROM = 2200;
const TIP_STAND_UP_MS = 700;
const TIP_STAND_FOR = 3500;
const TIP_SIT_MS = 2200;
const TIP_STAND = 0.85;
const openingTip = (tl: CourtTimeline, t: number): number => {
	const b = tl.beats[0];
	if (b?.type !== "jumpBall") {
		return 0;
	}
	const from = b.actionStart - TIP_STAND_FROM;
	const sit = b.actionStart + TIP_STAND_FOR;
	if (t < from || t > sit + TIP_SIT_MS) {
		return 0;
	}
	return (
		TIP_STAND *
		Math.min(1, (t - from) / TIP_STAND_UP_MS, 1 - (t - sit) / TIP_SIT_MS)
	);
};

// The crowd at t: on its feet for a big play, arms going - and in a tight
// finish on its feet the whole way, arms going up now and then (`now` is
// the picture's own time, for the arms).
export const crowdAt = (tl: CourtTimeline, t: number, now: number): Crowd => {
	const building = buildingAt(tl, t, now);
	const ends = endsAt(tl, t, now);
	return ends ? { ...building, ends } : building;
};
const buildingAt = (tl: CourtTimeline, t: number, now: number): Stand => {
	const horn = finalHorn(tl, t);
	if (horn) {
		const e = horn.since;
		if (horn.winner === 0) {
			// A road win: the building sits down - but on its feet for the
			// finish, it stays up a few seconds first, stunned and still (see
			// STUNNED_MS).
			const stood = onFeetAt(tl, t - e - 1) >= 1;
			return stood
				? { up: stillUp(e), wave: false, still: true }
				: { up: 0, wave: false };
		}
		const level =
			e < HORN_UP_MS
				? e / HORN_UP_MS
				: e < HORN_WAVE_MS
					? 1
					: Math.max(
							HORN_STAY,
							1 - ((1 - HORN_STAY) * (e - HORN_WAVE_MS)) / HORN_SETTLE_MS,
						);
		return {
			up: level,
			wave:
				e < HORN_WAVE_MS ? Math.sin(now / 130) > 0 : Math.sin(now / 520) > 0.55,
			arms: e < HORN_WAVE_MS ? 1 : 2,
		};
	}
	const roar = Math.max(
		crowdUp(tl, t),
		// On their feet for each of the home team's starters called out.
		callAt(tl.intro, t)?.team === 1 ? 1 : 0,
		// Up and going for the camera on them, over a break (see arenaAim).
		crowdShotAt(tl, t),
		timeoutRoarAt(tl, t),
	);
	// (Arms high, not waving, as the ball goes.)
	const rise = shotRiseAt(tl, t);
	const feet = onFeetAt(tl, t) >= 1;
	const since = stunnedAt(tl, t);
	const stunned = since !== undefined;
	const tense = tensionAt(tl, t);
	const tip = openingTip(tl, t);
	const arms: Arms | undefined =
		roar > 0.3 ? 1 : feet && !stunned && rise < 0.3 ? 4 : undefined;
	const wave =
		arms === 1
			? Math.sin(now / 130) > 0
			: arms === 4 && Math.sin(now / 520) > 0.55;
	// On its feet with nothing just now to put its arms up for - the last
	// possessions between the arms going, the tip, a road basket at the
	// death: stood there, arms down.
	const still =
		!wave && roar <= 0.3 && rise < 0.3 && (stunned || feet || tip > 0);
	return {
		up: Math.max(
			roar,
			rise,
			feet ? FEET_UP : 0,
			stunned ? stillUp(since) : 0,
			tip,
		),
		wave,
		...(arms ? { arms } : {}),
		...(still ? { still: true } : {}),
		...(stunned ? {} : clapAt(tl, t, now, tense)),
	};
};
// THE HOME CROWD CLAPPING, sat in its seats: a hand for each basket of its
// team's, a few seconds of it - and with a game on the line, along with
// DEFENSE on the boards, on the beat it blinks to. (Whether their hands are
// together just now: the picture of them that way, or the other.)
const APPLAUSE_MS = 2600;
const CLAP_MS = 170;
const CHANT_FROM = 0.25;
const clapAt = (
	tl: CourtTimeline,
	t: number,
	now: number,
	tense: number,
): Pick<Stand, "clap" | "claps"> => {
	if (recentFx(tl, t, ["cheer"], APPLAUSE_MS)?.team === 1) {
		return Math.floor(now / CLAP_MS) % 2 === 1
			? { clap: true, claps: "hand" }
			: { claps: "hand" };
	}
	if (tense < CHANT_FROM) {
		return {};
	}
	const board = boardAt(tl, t);
	return board === "defense2"
		? { clap: true, claps: "chant" }
		: board === "defense"
			? { claps: "chant" }
			: {};
};

// THE VISITORS' FANS (those in their team's colors - see fanLooks): up for
// their own team's big plays, its starters called out and the horn of a road
// win, a hand for its baskets - and sat on their hands for the home team's.
// For the tip and a tight finish they are up with everybody, but still.
export const roadAt = (tl: CourtTimeline, t: number, now: number): Stand => {
	const horn = finalHorn(tl, t);
	if (horn) {
		return horn.winner === 0
			? {
					up: Math.min(1, horn.since / HORN_UP_MS),
					wave: Math.sin(now / 130) > 0,
					arms: 1,
				}
			: { up: 0, wave: false };
	}
	const fx = sideFx(tl, t, ["roar", "block"], HOLD_MS + SIT_MS, 0);
	const roar = Math.max(
		fx ? crowdLevel(t - fx.t) * (fx.kind === "block" ? BLOCK_UP : 1) : 0,
		callAt(tl.intro, t)?.team === 0 ? 1 : 0,
	);
	const feet = onFeetAt(tl, t) >= 1;
	const tip = openingTip(tl, t);
	if (roar > 0.3) {
		return {
			up: Math.max(roar, feet ? FEET_UP : 0),
			wave: Math.sin(now / 130) > 0,
			arms: 1,
		};
	}
	const up = Math.max(roar, feet ? FEET_UP : 0, tip);
	const hand = recentFx(tl, t, ["cheer"], APPLAUSE_MS)?.team === 0;
	return {
		up,
		wave: false,
		...(feet || tip > 0 ? { still: true } : {}),
		...(hand
			? Math.floor(now / CLAP_MS) % 2 === 1
				? { clap: true, claps: "hand" as const }
				: { claps: "hand" as const }
			: {}),
	};
};
// EACH FAN AT HIS OWN PACE (see bowlGl.ts FAN_POSE): the crowd as it was a
// moment ago, and a moment before that - CROWD_LAG_N looks back, CROWD_LAG_MS
// of game time apart - for each of the side, either end and the visitors'
// fans (CROWD_BLOCKS): a fan quick off the mark goes by the first, a slow
// one by a later one. Each four numbers: how far up; its arms (see Arms; -1
// up and still); its hands (1 a hand for a basket, each at his own pace; 2
// and 3 along with DEFENSE on its beat, hands together or apart). From the
// game's time, so every device has the same fans up when; only how fast
// each waves and claps goes by the picture's own time, as the bench's idling does.
export const standCode = (s: Stand, out: Float32Array, i: number) => {
	out[i] = s.up;
	out[i + 1] = s.arms ?? (s.still ? -1 : 0);
	out[i + 2] =
		s.claps === "hand" ? 1 : s.claps === "chant" ? (s.clap ? 2 : 3) : 0;
	out[i + 3] = 0;
};
// The end's crowd: its own, if it is up to more than the building is.
const endStand = (c: Crowd, side: Side): Stand => {
	const own = c.ends?.[side];
	return own && own.up > c.up ? own : c;
};
export const newCrowdLag = () =>
	new Float32Array(CROWD_BLOCKS * CROWD_LAG_N * 4);
export const crowdLagAt = (
	tl: CourtTimeline,
	t: number,
	now: number,
	out = newCrowdLag(),
): Float32Array => {
	// (Slow as he is, nobody is still up for the clip before.)
	const from = clipFrom(tl.clips, t);
	for (let k = 0; k < CROWD_LAG_N; k++) {
		const at = Math.max(from, t - k * CROWD_LAG_MS);
		const c = crowdAt(tl, at, now);
		standCode(c, out, k * 4);
		standCode(endStand(c, 0), out, (CROWD_LAG_N + k) * 4);
		standCode(endStand(c, 1), out, (2 * CROWD_LAG_N + k) * 4);
		standCode(roadAt(tl, at, now), out, (3 * CROWD_LAG_N + k) * 4);
	}
	return out;
};

// The same with no game to look back on (a scene's crowd): every fan as the
// crowd is now, the visitors' fans with the side's.
const crowdLagOf = (c: Crowd, out: Float32Array): Float32Array => {
	for (let k = 0; k < CROWD_LAG_N; k++) {
		standCode(c, out, k * 4);
		standCode(endStand(c, 0), out, (CROWD_LAG_N + k) * 4);
		standCode(endStand(c, 1), out, (2 * CROWD_LAG_N + k) * 4);
		standCode(c, out, (3 * CROWD_LAG_N + k) * 4);
	}
	return out;
};
const sceneLag = newCrowdLag();
export const stillLag = (c: Crowd) => crowdLagOf(c, newCrowdLag());

// A look round the building over a break, some of them ("crowd"): the people
// in it are up and waving at it, the way a building's crowd goes when
// it sees itself on the board - not sat still, waiting on the game.
const CROWD_SHOT_UP_MS = 350;
const crowdShotAt = (tl: CourtTimeline, t: number): number => {
	const s = arenaShotAt(tl, t);
	return s?.kind === "crowd"
		? Math.min(1, Math.max(0, (t - s.t0) / CROWD_SHOT_UP_MS))
		: 0;
};

// When each man first came on the floor (Infinity: not yet tonight).
const firstOn = new WeakMap<CourtTimeline, Map<number, number>>();
const firstOnOf = (tl: CourtTimeline, pid: number): number => {
	let m = firstOn.get(tl);
	if (!m) {
		m = new Map();
		for (const [id, tr] of tl.tracks) {
			m.set(id, tr.shown.find(([, on]) => on)?.[0] ?? Infinity);
		}
		firstOn.set(tl, m);
	}
	return m.get(pid) ?? Infinity;
};

// The check-in a man is on at t, if any.
const checkInAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): CheckIn | undefined =>
	tl.checkIns?.find((c) => c.pid === pid && c.t0 <= t && t < c.t1);

// Off the floor, a man is in his warm-up top until he has been on it - or
// has pulled it off at the scorer's table on his way on.
export const inWarmup = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): boolean => {
	if (t >= firstOnOf(tl, pid)) {
		return false;
	}
	const ci = checkInAt(tl, pid, t);
	return !ci || t < ci.strip + STRIP_MS * 0.55;
};

// Where a man checking in is at t: walking from his chair to the table, down
// onto a knee there, up off it and pulling his top off (see checkInWalk.ts).
const checkInState = (
	tl: CourtTimeline,
	ci: CheckIn,
	t: number,
	// Whether he has a top to pull off: not if he has played already.
	top: boolean,
): PlayerState => {
	const base = { pid: ci.pid, team: ci.team, shown: true, z: 0 };
	const walked = ci.path.length > 1;
	const way = walked ? checkInWay(ci.path) : undefined;
	if (way && t < ci.kneel) {
		const { x, y, yaw, phase, len } = onWay(
			way,
			((t - ci.t0) / (ci.kneel - ci.t0)) * way.ms,
		);
		// (Set off from in front of his chair, stood there.)
		const into = 1 - smooth01((t - ci.t0) / GREET_EASE);
		return {
			...base,
			x,
			y,
			yaw,
			anim: "walk",
			phase,
			moving: true,
			...(len < 1 ? { stepLen: [len, len] as [number, number] } : {}),
			...(into > 0 ? { from: { anim: "easy", phase: 0, w: into } } : {}),
		};
	}
	// (Done there, he is as the floor has him, coming round to how it has him
	// facing by the time he goes.)
	const done = top ? ci.strip + STRIP_MS : readyFrom(ci);
	if (t >= done) {
		const st = evalPlayer(tl, ci.pid, t);
		const u = (t - done) / Math.max(1, ci.t1 - done);
		return { ...st, shown: true, yaw: turnTo(Math.PI / 2, st.yaw, u) };
	}
	const still = {
		...base,
		...checkingInAt(ci, t, top),
		yaw: Math.PI / 2,
		moving: false,
	};
	// (Out of the last of his walk there, as he gets there.)
	const stop = 1 - (t - ci.kneel) / GREET_EASE;
	const last = way && stop > 0 ? onWay(way, way.ms) : undefined;
	const from: Pick<PlayerState, "from"> = last
		? {
				from: {
					anim: "walk",
					phase: last.phase,
					stepLen: [last.len, last.len],
					w: stop * stop * (3 - 2 * stop),
				},
			}
		: {};
	const knelt = kneltAt(ci, t, top);
	if (knelt >= 1) {
		return {
			...still,
			anim: "kneel",
			phase: (t / 1000) * 0.15 + ci.pid * 0.37,
		};
	}
	if (top && t >= ci.strip && t < ci.strip + STRIP_MS) {
		return { ...still, anim: "strip", phase: (t - ci.strip) / STRIP_MS };
	}
	// (Stood there otherwise: on his way down or up, or with no time for it.)
	return knelt > 0
		? { ...still, anim: "kneelDown", phase: knelt, ...from }
		: { ...still, anim: "easy", phase: 0, ...from };
};

// The players who are not in the game, sitting in order on their bench -
// up on their feet in a tight finish, out round the huddle at a break (see
// benchRing.ts) - or on their way to the table to check in.
// WHEN HE NEXT WALKS OFF FROM HIS CHAIR, if it is within BENCH_EASE of t: out
// onto the floor (into the game, or the game over - see the director's
// offBench), or over to the table to check in. He is up out of it over the
// moment before (see gettingUp).
const offChairAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): number | undefined => {
	const soon = (at: number) => at > t && at - t < BENCH_EASE;
	for (const [at, on] of tl.tracks.get(pid)?.shown ?? []) {
		if (on && soon(at)) {
			return at;
		}
	}
	return tl.checkIns?.find(
		(c) => c.pid === pid && c.path.length > 1 && soon(c.t0),
	)?.t0;
};
// THE LAST OF A GAME THAT WINS THEM THE CHAMPIONSHIP, their bench: up on its
// feet all along the side of the floor for it - and, more than one shot ahead,
// at it already as it runs out.
const TITLE_NEAR_MS = 25_000;
const TITLE_THEIRS_MS = 4500;
const titleNear = (
	tl: CourtTimeline,
	t: number,
	team: Side,
): "near" | "theirs" | undefined => {
	const over = tl.title?.side === team ? tl.beats.at(-1) : undefined;
	if (over?.type !== "gameOver" || t < over.actionStart - TITLE_NEAR_MS) {
		return undefined;
	}
	const board = tl.board?.findLast((b) => b[0] <= t);
	const ahead = board ? (board[1] - board[2]) * (team === 0 ? 1 : -1) : 0;
	return ahead > 3 && t > over.actionStart - TITLE_THEIRS_MS
		? "theirs"
		: "near";
};
// A GAME DECIDED (see letUp.ts), when the first of a bench gets up for the
// last of it, and how long till all of them have (ms).
const upForLast = (letUp: LetUp): number =>
	Math.max(letUp.t0, letUp.t1 - BENCH_UP);
const LAST_UP = 3500;
// How a bench is at t: up cheering, on its feet, or sat.
export type BenchMood = "up" | "stood" | "sat";
const benchMood = (
	tl: CourtTimeline,
	t: number,
	team: Side,
	// (Or as each man is there through the plays, his own way - see
	// benchLife.ts: sat, or on his feet for a close finish.)
	plays = true,
	// (How long after the first of them this one gets up: see letUp.ts.)
	own = 0,
): BenchMood => {
	// A big play brings the bench to its feet for a moment - a block too -
	// and so does each of its starters called out.
	const roar = recentFx(tl, t, ["roar", "block"], 1800);
	// At the final horn, the winners' bench on its feet - up and going first,
	// one worth it; the losers' sat where they are.
	const horn = finalHorn(tl, t);
	const won = horn?.winner === team;
	const near = horn ? undefined : titleNear(tl, t, team);
	// (Decided, both of them up for the last of it, and on out from there.)
	const { letUp } = tl;
	const stood =
		won ||
		near !== undefined ||
		(!horn && tensionAt(tl, t) >= 1) ||
		(letUp !== undefined && t >= upForLast(letUp) + own);
	return near === "theirs" ||
		(roar?.team === team && plays) ||
		callAt(tl.intro, t)?.team === team ||
		(won && horn.big && horn.since < HORN_WAVE_MS)
		? "up"
		: stood
			? "stood"
			: "sat";
};
// Up off the bench or sitting back down, a man gets there over a moment
// (BENCH_EASE), not in a frame: as it was at t, and if it changed lately,
// how it was before and how much of that still shows - itself, if it had
// just changed again then (the horn on a big play's heels), eased the same.
export type BenchEase = { mood: BenchMood; w: number; from?: BenchEase };
export const benchMoodAt = (
	tl: CourtTimeline,
	t: number,
	team: Side,
	depth = 2,
	plays = true,
	own = 0,
): { now: BenchMood; from?: BenchEase } => {
	const now = benchMood(tl, t, team, plays, own);
	// (Nor eased out of how it was in the clip before.)
	const back = Math.max(clipFrom(tl.clips, t), t - BENCH_EASE);
	if (depth === 0 || benchMood(tl, back, team, plays, own) === now) {
		return { now };
	}
	// (When it changed: halved down to a few ms.)
	let lo = back;
	let hi = t;
	for (let k = 0; k < 7; k++) {
		const mid = (lo + hi) / 2;
		if (benchMood(tl, mid, team, plays, own) === now) {
			hi = mid;
		} else {
			lo = mid;
		}
	}
	const w = 1 - (t - hi) / BENCH_EASE;
	const before = benchMoodAt(tl, lo, team, depth - 1, plays, own);
	return {
		now,
		from: {
			mood: before.now,
			w: w * w * (3 - 2 * w),
			...(before.from ? { from: before.from } : {}),
		},
	};
};
// How much of something a bench shows, by mood, eased the same way.
export const benchShare = (
	m: { now: BenchMood; from?: BenchEase },
	of: (mood: BenchMood) => number,
): number =>
	m.from
		? of(m.now) * (1 - m.from.w) +
			benchShare({ now: m.from.mood, from: m.from.from }, of) * m.from.w
		: of(m.now);
// THE BENCH GREETS A MAN COMING OFF: as he gets back to his chair, the man
// sat nearest it on either side (two seats along at the most) is up out of
// his and a step out in front of the next chair over, and the two slap hands
// up high - one, then the other - and they all sit back down. (Not with the
// bench already on its feet, nor with a break near: then they are all up
// anyway.)
const GREET_ALONG = 2;
// Walking over and back (feet a second); the slap (ms), the second on the
// first's heels; the first after he gets there (ms); and, the hands met,
// turned round to the next man over this long (ms).
const GREET_PACE = 4.5;
const GREET_SLAP = 800;
const GREET_FIRST = 150;
const GREET_TURN = 300;
// Two men slapping a high five stand this far apart (feet, middle to
// middle): each one's hand up in front of him, palm to palm.
const GREET_APART =
	2 *
	handWorld(
		{
			pid: 0,
			team: 0,
			shown: true,
			x: 0,
			y: 0,
			z: 0,
			yaw: 0,
			anim: "reachFive",
			phase: 0.5,
			moving: false,
		},
		bodyOf(),
		"near",
	).x;
// (So, out in front of the next chair along, this far: feet.)
const GREET_OUT = Math.sqrt(Math.max(0, GREET_APART ** 2 - SEAT_GAP ** 2));
// (Into a walk and out of one over this long, ms.)
const GREET_EASE = 220;
type Greeter = {
	pid: number;
	seat: Pt;
	spot: Pt;
	walk: number;
	// His slap: from here, for GREET_SLAP.
	slap: number;
	// Which way the man coming off faces to him there, and he to the man.
	face: number;
	toHim: number;
};
type Greet = {
	pid: number;
	team: Side;
	t: number;
	// Those in on it with him.
	with: readonly number[];
	// (All of them sat down again by then, at the latest.)
	end: number;
	// How it goes: asked for only where it is drawn. It goes by which way he faces
	// as he gets there - a man drawn in full at a moment of its own, which takes
	// tens of milliseconds and, nothing else there worked out, a second and more -
	// and all that whether the rest are free to do anything else goes by is who is
	// in on it, and when.
	how: () => Greeting;
};
type Greeting = {
	// The way he faces as he gets there.
	yaw: number;
	// How long he takes turning round to the first (ms).
	turn: number;
	seat: Pt;
	greeters: readonly Greeter[];
	end: number;
};
// (Each worked out as the play comes to it. All of a game's were at once, and
// again with every part of it put on the end: every man who ever sits down,
// drawn as he does, in the one frame.)
export type Greets = {
	// Those that may be on in a span.
	near: (a: number, b: number) => readonly Greet[];
};
// (From so long before he is at his chair; and over long before so long after.)
const GREET_BEFORE = 3000;
const GREET_OVER = 15_000;
const greetsOf = new WeakMap<CourtTimeline, Greets>();
const NOBODY_ON: ReadonlySet<number> = new Set();
const NO_GREETS: readonly Greet[] = [];
export const greetsFor = (
	tl: CourtTimeline,
	roster: { pid: number; team: Side }[],
): Greets => {
	const had = greetsOf.get(tl);
	if (had) {
		return had;
	}
	const downs = (tl.sitDowns ?? []).toSorted((a, b) => a.t - b.t);
	const made: (Greet | null | undefined)[] = [];
	const greets: Greets = {
		near: (a, b) => {
			let lo = 0;
			let hi = downs.length;
			while (lo < hi) {
				const mid = (lo + hi) >> 1;
				if (downs[mid]!.t > a - GREET_OVER) {
					hi = mid;
				} else {
					lo = mid + 1;
				}
			}
			let out: Greet[] | undefined;
			for (; lo < downs.length && downs[lo]!.t <= b + GREET_BEFORE; lo++) {
				let g = made[lo];
				if (g === undefined) {
					g = greetAt(tl, roster, downs[lo]!) ?? null;
					made[lo] = g;
				}
				if (g) {
					(out ??= []).push(g);
				}
			}
			return out ?? NO_GREETS;
		},
	};
	greetsOf.set(tl, greets);
	return greets;
};
const greetAt = (
	tl: CourtTimeline,
	roster: { pid: number; team: Side }[],
	sd: SitDown,
): Greet | undefined => {
	// (Who sits where: see benchChairs.ts.)
	const chairs = chairsFor(tl, roster, NOBODY_ON);
	const i = chairs.at(sd.pid, sd.t);
	const team = roster.find((p) => p.pid === sd.pid)?.team;
	if (i === undefined || team === undefined) {
		return undefined;
	}
	const from = sd.t - 2500;
	const to = sd.t + 3500;
	const calm = (t: number) => {
		const m = benchMoodAt(tl, t, team);
		return m.now === "sat" && !m.from;
	};
	// (Nor a huddle on, or its ring not all back in their chairs yet -
	// see ringPlan.)
	const frame = { tl, roster, now: sd.t, moment: { t: sd.t } };
	if (
		!calm(from) ||
		!calm(sd.t) ||
		!calm(to) ||
		(tl.huddles ?? []).some(
			(h) =>
				h.team === team &&
				h.called < to + 1000 &&
				(h.t1 > from - 1000 ||
					// (All of them back in their chairs by RING_KEEP after it,
					// whoever they are: only then how each went.)
					(h.t1 + RING_KEEP > from - 1000 &&
						ringDone(frame, h, chairs) > from - 1000)),
		)
	) {
		return undefined;
	}
	// Sat there all through it: not on the floor, not on his way to the
	// table or back from it, not just back himself.
	const sat = (pid: number) =>
		!shownAt(tl, pid, from) &&
		!shownAt(tl, pid, sd.t) &&
		!shownAt(tl, pid, to) &&
		!(tl.checkIns ?? []).some(
			(c) => c.pid === pid && c.t0 - BENCH_EASE < to && c.t1 > from,
		) &&
		!(tl.sitDowns ?? []).some(
			(o) => o.pid === pid && o.t > from - 2000 && o.t < to,
		);
	// (Nor those whose hand he slapped on his way along to it.)
	const had = new Set(slapsAlong(frame, chairs, sd).map((s) => s.b));
	const seat = seatSpot(team, i);
	const stood = standSpot(seat);
	const greeters: Greeter[] = [];
	for (const dir of [1, -1] as const) {
		for (let k = 1; k <= GREET_ALONG; k++) {
			const q = chairs.men[team].find(
				(pid) =>
					chairs.at(pid, sd.t) === i + dir * k && sat(pid) && !had.has(pid),
			);
			if (q === undefined) {
				continue;
			}
			const at = seatSpot(team, i + dir * k);
			const spot = {
				x: seat.x + dir * Math.min(SEAT_GAP, GREET_APART),
				y: stood.y + GREET_OUT,
			};
			const up = standSpot(at);
			const d = Math.hypot(spot.x - up.x, spot.y - up.y);
			const face = Math.atan2(spot.y - stood.y, spot.x - stood.x);
			greeters.push({
				pid: q,
				seat: at,
				spot,
				walk: (d / GREET_PACE) * 1000,
				slap: 0,
				face,
				toHim: face + Math.PI,
			});
			break;
		}
	}
	if (greeters.length === 0) {
		return undefined;
	}
	const begun = { pid: sd.pid, team, t: sd.t, seat };
	let made: Greeting | undefined;
	return {
		pid: sd.pid,
		team,
		t: sd.t,
		with: greeters.map((g) => g.pid),
		end: greetEnd(sd.t, greeters, GREET_TURN_MOST),
		how: () => (made ??= greetingOf(tl, begun, greeters)),
	};
};
// (Right round to the first of them.)
const GREET_TURN_MOST = 2 * GREET_TURN;
// (The slap of the first of them, so long after he is at his chair: not out in
// front of the bench in his way as he comes in, out once he is there.)
const firstSlap = (turn: number, first: Greeter) =>
	Math.max(GREET_FIRST, turn - 100, first.walk + GREET_TURN + 50);
// (When they are all sat down again, whichever of them is first.)
const greetEnd = (t: number, greeters: readonly Greeter[], turn: number) => {
	const walk = Math.max(...greeters.map((g) => g.walk));
	const first = Math.max(...greeters.map((g) => firstSlap(turn, g)));
	return (
		t + first + greeters.length * GREET_SLAP + Math.max(0, walk) + BENCH_EASE
	);
};
const greetingOf = (
	tl: CourtTimeline,
	{ pid, t, seat }: { pid: number; t: number; seat: Pt },
	them: readonly Greeter[],
): Greeting => {
	// The one he is facing more nearly first - round to him at the pace
	// he turns, the slap once he is. (From the way he is drawn facing as he
	// gets there, not the way he was sent in: a big turn in a small one's
	// time spun him round.)
	const yaw = evalPlayer(tl, pid, t - 1).yaw;
	const round = (g: Greeter) => Math.abs(turnTo(yaw, g.face, 1) - yaw);
	const greeters = them.toSorted((a, b) => round(a) - round(b));
	const turn = Math.max(
		GREET_TURN * 0.6,
		(round(greeters[0]!) / (Math.PI / 2)) * GREET_TURN,
	);
	const first = firstSlap(turn, greeters[0]!);
	for (const [k, g] of greeters.entries()) {
		g.slap = t + first + k * GREET_SLAP;
	}
	return {
		yaw,
		turn,
		seat,
		greeters,
		end: Math.max(
			greeters.at(-1)!.slap + GREET_SLAP + BENCH_EASE,
			...greeters.map((g) => g.slap + GREET_SLAP + g.walk + BENCH_EASE),
		),
	};
};
// Whether a man is in on a greeting over a span (from a little before the
// man coming off is back at his chair, till all sat down again).
const inGreet = (
	g: Greet,
	pid: number,
	team: Side,
	a: number,
	b: number,
): boolean =>
	g.team === team &&
	b >= g.t - GREET_BEFORE &&
	a < g.end &&
	(g.pid === pid || g.with.includes(pid));
// OFF THE FLOOR AND AT HIS CHAIR, from t0 on: into how he is there (`st`) from
// how the floor had him last, all of him and where he had got to, over a moment.
const OFF_FLOOR = 450;
// (How it had him, worked out the once.)
type LeftFloor = { t0: number; was: PlayerState; q: ReturnType<typeof poseOf> };
const leftFloor = new WeakMap<CourtTimeline, Map<number, LeftFloor>>();
const leftFloorAt = (tl: CourtTimeline, pid: number, t0: number): LeftFloor => {
	let men = leftFloor.get(tl);
	if (!men) {
		leftFloor.set(tl, (men = new Map()));
	}
	let had = men.get(pid);
	if (had?.t0 !== t0) {
		const was = evalPlayer(tl, pid, t0 - 1);
		men.set(pid, (had = { t0, was, q: poseOf(was) }));
	}
	return had!;
};
const offFloor = (
	tl: CourtTimeline,
	t0: number,
	t: number,
	st: PlayerState,
): PlayerState => {
	const u = (t - t0) / OFF_FLOOR;
	if (u >= 1) {
		return st;
	}
	const w = 1 - u * u * (3 - 2 * u);
	const { was, q } = leftFloorAt(tl, st.pid, t0);
	return {
		...st,
		x: st.x + (was.x - st.x) * w,
		y: st.y + (was.y - st.y) * w,
		...(was.moved ? { moved: { ...was.moved, w: was.moved.w * w } } : {}),
		outOf: { q, w },
	};
};
// A man in on a greeting at t - the man coming off, or a man greeting him -
// or undefined.
const greetState = (
	tl: CourtTimeline,
	greets: Greets,
	pid: number,
	team: Side,
	t: number,
	// (How he is at his chair otherwise: sat his own way, or on his feet.)
	rest: () => BenchPose,
	// (And which way his head is turned there, watching.)
	look: () => number,
): PlayerState | undefined => {
	for (const g of greets.near(t, t)) {
		if (!inGreet(g, pid, team, t, t)) {
			continue;
		}
		// (None of them up out of his chair any sooner.)
		if (t < (pid === g.pid ? g.t : g.t - BENCH_EASE)) {
			return undefined;
		}
		const how = g.how();
		if (t >= how.end) {
			continue;
		}
		const base = { pid, team, shown: true, z: 0 };
		// (Sat back down: easing out of how he stood, as much as `w`.)
		const sit = (
			at: Pt,
			yaw: number,
			w: number,
			out: Blend = { anim: "easy", phase: 0, w },
		): PlayerState => {
			const pose = w > 0 ? underEase(rest(), { ...out, w }) : rest();
			return {
				...base,
				...atChair(at, pose),
				yaw: turnTo(yaw, Math.PI / 2, 1 - w),
				...pose,
				look: look() * (1 - Math.max(0, w)),
				moving: false,
			};
		};
		const stood = (
			at: Pt,
			yaw: number,
			from?: Blend,
			slap?: { t0: number; mirror: boolean },
		): PlayerState => {
			const u = slap ? (t - slap.t0) / GREET_SLAP : -1;
			const act = u >= 0 && u < 1;
			return {
				...base,
				x: at.x,
				y: at.y,
				yaw,
				anim: act ? "reachFive" : "easy",
				phase: act ? u : 0,
				moving: false,
				...(act && slap!.mirror ? { mirror: true } : {}),
				...(from && from.w > 0 ? { from } : {}),
			};
		};
		if (pid === g.pid) {
			// Back at his chair: round to the first of them, a slap; round to
			// the next, another; then sat down.
			const done = how.greeters.at(-1)!.slap + GREET_SLAP;
			if (t >= done) {
				const last = how.greeters.at(-1)!.face;
				return sit(how.seat, last, 1 - smooth01((t - done) / BENCH_EASE));
			}
			const k = Math.min(
				how.greeters.length - 1,
				Math.max(0, Math.floor((t - how.greeters[0]!.slap) / GREET_SLAP)),
			);
			const gr = how.greeters[k]!;
			// (Turned to the next as his hand comes down from the last.)
			const next = how.greeters[k + 1];
			const after = gr.slap + GREET_SLAP - GREET_TURN;
			const yaw = next
				? t < after
					? turnTo(k === 0 ? how.yaw : gr.face, gr.face, (t - g.t) / how.turn)
					: turnTo(gr.face, next.face, (t - after) / GREET_TURN)
				: k === 0
					? turnTo(how.yaw, gr.face, (t - g.t) / how.turn)
					: gr.face;
			return offFloor(
				tl,
				g.t,
				t,
				stood(standSpot(how.seat), yaw, undefined, {
					t0: gr.slap,
					mirror: false,
				}),
			);
		}
		const gr = how.greeters.find((x) => x.pid === pid);
		if (!gr) {
			continue;
		}
		// Up out of his chair facing the floor, a step out, round to him, the
		// slap - and backed into his chair again, sat down.
		const toHim = gr.toHim;
		const arrive = gr.slap - GREET_TURN;
		const out = arrive - gr.walk;
		const up = out - BENCH_EASE;
		const back = gr.slap + GREET_SLAP;
		const home = back + gr.walk;
		if (t < up) {
			return undefined;
		}
		if (t >= home + BENCH_EASE) {
			continue;
		}
		const front = Math.PI / 2;
		const feet = standSpot(gr.seat);
		const stride = WALK_STRIDE;
		const d = Math.hypot(gr.spot.x - feet.x, gr.spot.y - feet.y);
		// (The last step of each way, to blend out of: backing up, his legs go
		// the other way round.)
		const stepped = (way: 1 | -1, w: number): Blend => ({
			anim: "walk",
			phase: (way * d) / stride,
			w,
		});
		const walking = (
			A: Pt,
			B: Pt,
			a: number,
			yaw: number,
			way: 1 | -1,
		): PlayerState => {
			const v = gr.walk > 0 ? Math.min(1, Math.max(0, (t - a) / gr.walk)) : 1;
			const w = 1 - smooth01((t - a) / GREET_EASE);
			return {
				...base,
				x: A.x + (B.x - A.x) * v,
				y: A.y + (B.y - A.y) * v,
				yaw,
				anim: "walk",
				phase: (way * v * d) / stride,
				moving: true,
				...(w > 0 ? { from: { anim: "easy", phase: 0, w } } : {}),
			};
		};
		if (t < out) {
			const from = { ...rest(), w: 1 - smooth01((t - up) / BENCH_EASE) };
			return {
				...stood(atChair(gr.seat, { anim: "easy", from }), front, from),
				look: look() * from.w,
			};
		}
		if (t < arrive) {
			return walking(feet, gr.spot, out, front, 1);
		}
		if (t < back) {
			return stood(
				gr.spot,
				turnTo(front, toHim, (t - arrive) / GREET_TURN),
				stepped(1, 1 - smooth01((t - arrive) / GREET_EASE)),
				{ t0: gr.slap, mirror: true },
			);
		}
		// (Round to the floor again as he backs up.)
		const turning = gr.walk + BENCH_EASE;
		if (t < home) {
			return walking(
				gr.spot,
				feet,
				back,
				turnTo(toHim, front, (t - back) / turning),
				-1,
			);
		}
		const w = 1 - smooth01((t - home) / BENCH_EASE);
		const got = turnTo(toHim, front, gr.walk / turning);
		return sit(gr.seat, got, w, stepped(-1, w));
	}
	return undefined;
};

// Back at his chair with nobody up to greet him: round from the way he
// came in to face the floor (SIT_TURN, ms), and sat down.
const sitDownState = (
	tl: CourtTimeline,
	chairs: Chairs,
	greets: Greets,
	pid: number,
	team: Side,
	t: number,
	// (How he is at his chair otherwise: sat his own way, or on his feet.)
	rest: () => BenchPose,
	// (And which way his head is turned there, watching.)
	look: () => number,
): PlayerState | undefined => {
	const sd = (tl.sitDowns ?? []).findLast((x) => x.pid === pid && x.t <= t);
	if (
		!sd ||
		t >= sd.t + SIT_TURN + BENCH_EASE ||
		greets.near(sd.t, sd.t).some((g) => g.pid === pid && g.t === sd.t)
	) {
		return undefined;
	}
	const k = chairs.at(pid, sd.t);
	if (k === undefined) {
		return undefined;
	}
	const seat = seatSpot(team, k);
	const base = { pid, team, shown: true, z: 0 };
	if (t < sd.t + SIT_TURN) {
		const { was } = leftFloorAt(tl, pid, sd.t);
		return offFloor(tl, sd.t, t, {
			...base,
			...standSpot(seat),
			yaw: turnTo(was.yaw, Math.PI / 2, (t - sd.t) / SIT_TURN),
			anim: "easy",
			phase: 0,
			moving: false,
		});
	}
	const w = 1 - smooth01((t - sd.t - SIT_TURN) / BENCH_EASE);
	const pose = underEase(rest(), { anim: "easy", phase: 0, w });
	return {
		...base,
		...atChair(seat, pose),
		yaw: Math.PI / 2,
		...pose,
		look: look() * (1 - w),
		moving: false,
	};
};

export type BenchMan = { st: PlayerState; warm: boolean };
// THE BENCH AS THE GAME IS RUN THROUGH (see lapse.ts): each man sat in his chair
// watching, on the picture's own clock, and nothing else of it. What they do
// there goes by what went on round them - who was sat with whom all through it,
// who came off and how he was drawn coming in -, and a frame of this is a second
// or two of the game on from the last: every greeting of a quarter was worked
// out on the way past it, a man drawn in full for each at a moment nothing else
// of was worked out. That held the picture for 0.4 to 3 seconds at a time.
const benchRunThrough = (f: BenchFrame, onFloor: Set<number>): BenchMan[] => {
	const t = f.moment.t;
	const now = f.now ?? t;
	const chairs = chairsFor(f.tl, f.roster, onFloor);
	const out: BenchMan[] = [];
	for (const { pid, team } of f.roster) {
		const i = onFloor.has(pid) ? undefined : chairs.at(pid, t);
		if (i === undefined) {
			continue;
		}
		const pose = benchWatching(pid, now, now);
		out.push({
			st: {
				pid,
				team,
				shown: true,
				...atChair(seatSpot(team, i), pose),
				z: 0,
				yaw: Math.PI / 2,
				...pose,
				moving: false,
				...(benchWorn(f.tl, pid, t) ? { towel: true } : {}),
			},
			warm: inWarmup(f.tl, pid, t),
		});
	}
	return out;
};
export const benchStates = (
	f: BenchFrame,
	onFloor: Set<number>,
): BenchMan[] => {
	if (f.moment.lapse) {
		return benchRunThrough(f, onFloor);
	}
	const out: BenchMan[] = [];
	const t = f.moment.t;
	const now = f.now ?? t;
	const tl = f.tl;
	const greets = greetsFor(tl, f.roster);
	// Who sits where (see benchChairs.ts).
	const chairs = chairsFor(tl, f.roster, onFloor);
	ringAhead(f, chairs);
	// (Sat through the plays each his own way - see benchLife.ts - but for
	// an intro call, the horn, a tight finish.)
	const moods = ([0, 1] as const).map((team) =>
		benchMoodAt(tl, t, team, 2, false),
	);
	// (Each up for the last of a game decided in his own time.)
	const since = tl.letUp ? t - upForLast(tl.letUp) : -1;
	const rising = since >= 0 && since < LAST_UP + BENCH_EASE;
	// Who is sat in each chair all through a span: nothing else on.
	const satIn = ([0, 1] as const).map((team): BenchSeat => (k, a, b) => {
		for (const pid of chairs.men[team]) {
			if (
				chairs.at(pid, a) === k &&
				chairs.at(pid, b) === k &&
				!chairs.moved(pid, a, b) &&
				benchFree(tl, greets, pid, team, a, b)
			) {
				return pid;
			}
		}
		return undefined;
	});
	for (const p of f.roster) {
		if (onFloor.has(p.pid)) {
			continue;
		}
		const warm = inWarmup(tl, p.pid, t);
		// (His towel on him wherever he is off the floor: see benchLife.ts.)
		const worn = (st: PlayerState): PlayerState =>
			benchWorn(tl, p.pid, t) ? { ...st, towel: true } : st;
		const ci = checkInAt(tl, p.pid, t);
		if (ci) {
			out.push({
				st: checkInState(tl, ci, t, firstOnOf(tl, p.pid) > ci.strip),
				warm,
			});
			continue;
		}
		// (No chair for him: not on the bench - see benchChairs.ts.)
		const i = chairs.at(p.pid, t);
		if (i === undefined) {
			continue;
		}
		const at = seatSpot(p.team, i);
		// How he is sat in his chair, his own way, at t (see benchLife.ts).
		let life: ReturnType<typeof benchLife> | undefined;
		const rest = () =>
			(life ??= benchLife(tl, p.pid, p.team, i, t, now, satIn[p.team]!));
		// And on his feet for a close finish, his own way of standing there -
		// and what he does about each play up there (see benchLife.ts).
		let up: ReturnType<typeof benchLife> | undefined;
		const standing = standsHis(p.pid, since >= 0);
		const onFeet = () =>
			(up ??= benchLife(tl, p.pid, p.team, i, t, now, satIn[p.team]!, {
				anim: standing,
				phase: benchPhase(standing, now, p.pid),
			}));
		// How he is at his chair at t, nothing else on: sat, on his feet, up
		// cheering - eased between them.
		const mood = rising
			? benchMoodAt(
					tl,
					t,
					p.team,
					2,
					false,
					ownTime(p.pid, tl.letUp!.t1, 0, LAST_UP),
				)
			: moods[p.team]!;
		const poseOf = (m: BenchMood): BenchPose => {
			if (m === "sat") {
				const { look: _, lookW: __, ...pose } = rest();
				return pose;
			}
			if (m === "stood") {
				const { look: _, lookW: __, ...pose } = onFeet();
				return pose;
			}
			return { anim: "cheer", phase: benchPhase("cheer", now, p.pid) };
		};
		const easeOf = (e: BenchEase): Blend => ({
			...(e.from ? underEase(poseOf(e.mood), easeOf(e.from)) : poseOf(e.mood)),
			w: e.w,
		});
		const there = (): BenchPose =>
			mood.from
				? underEase(poseOf(mood.now), easeOf(mood.from))
				: poseOf(mood.now);
		// (Following the play, sat or stood watching it - not up cheering -
		// or turned to the man next to him, talking or slapping hands.)
		const look = (): number => {
			const watching = benchShare(mood, (m) => (m === "up" ? 0 : 1));
			const sat = benchShare(mood, (m) => (m === "sat" ? 1 : 0));
			const standW = benchShare(mood, (m) => (m === "stood" ? 1 : 0));
			const talk = sat > 0 ? rest().lookW * sat : 0;
			const turned = standW > 0 ? onFeet().lookW * standW : 0;
			return (
				(watching > 0 ? benchLook(tl, t, at, Math.PI / 2) * watching : 0) *
					(1 - talk - turned) +
				(talk > 0 ? rest().look * talk : 0) +
				(turned > 0 ? onFeet().look * turned : 0)
			);
		};
		const ring = ringState(f, chairs, p.pid, p.team, t, there, look);
		if (ring) {
			out.push({ st: worn(ring), warm });
			continue;
		}
		const greet = greetState(tl, greets, p.pid, p.team, t, there, look);
		if (greet) {
			out.push({ st: greet, warm });
			continue;
		}
		const back = sitDownState(
			tl,
			chairs,
			greets,
			p.pid,
			p.team,
			t,
			there,
			look,
		);
		if (back) {
			out.push({ st: back, warm });
			continue;
		}
		// (About to walk off from it: up on his feet first.)
		const off = offChairAt(tl, p.pid, t);
		const pose = off === undefined ? there() : gettingUp(there(), off - t);
		const turned =
			look() *
			(off === undefined ? 1 : smooth01(Math.max(0, off - t) / BENCH_EASE));
		out.push({
			st: {
				pid: p.pid,
				team: p.team,
				shown: true,
				...atChair(at, pose),
				z: 0,
				yaw: Math.PI / 2,
				...pose,
				moving: false,
				...(turned !== 0 ? { look: turned } : {}),
				...(benchWorn(tl, p.pid, t) ? { towel: true } : {}),
			},
			warm,
		});
	}
	// (His arms and legs have their weight there as on the floor, and on from it:
	// see limbWeight.ts.)
	for (const { st } of out) {
		st.weight = weightAt(tl, st.pid, t);
	}
	return out;
};
// Whether a man is sat on his bench all through a span, nothing else on:
// not on the floor, not on his way to the table, not in on a greeting or
// up round a huddle.
const benchFree = (
	tl: CourtTimeline,
	greets: Greets,
	pid: number,
	team: Side,
	a: number,
	b: number,
): boolean =>
	!shownAt(tl, pid, a) &&
	!shownAt(tl, pid, b) &&
	!(tl.checkIns ?? []).some(
		(c) => c.pid === pid && c.t0 - BENCH_EASE < b && c.t1 > a,
	) &&
	!greets.near(a, b).some((g) => inGreet(g, pid, team, a, b)) &&
	!(tl.huddles ?? []).some(
		(h) => h.team === team && h.called < b && h.t1 + RING_KEEP > a,
	);

// The warm-up tops dropped at the table by the men who checked in, lying
// there a while.
const drawDroppedTops = (
	ctx: PicPen,
	cam: Camera,
	tl: CourtTimeline,
	t: number,
	colors: [string, string],
) => {
	for (const ci of tl.checkIns ?? []) {
		const down = ci.strip + STRIP_MS * 0.85;
		if (t < down || t > ci.t1 + 25_000 || firstOnOf(tl, ci.pid) < ci.strip) {
			continue;
		}
		const at = ci.path.at(-1)!;
		const side = benchEnd(ci.team) === 0 ? -1 : 1;
		const cx = at.x + side * 1.1;
		const cy = at.y - 0.5;
		const r = 0.75;
		ctx.fillStyle = colors[ci.team];
		ctx.beginPath();
		for (let n = 0; n < 7; n++) {
			const a = (n / 7) * Math.PI * 2 + ci.pid;
			const k = r * (0.65 + 0.35 * Math.abs(Math.sin(ci.pid * 3.1 + n * 1.7)));
			const p = project(cam, {
				x: cx + Math.cos(a) * k * 1.3,
				y: cy + Math.sin(a) * k,
				z: 0.05,
			});
			ctx.lineTo(p.x, p.y);
		}
		ctx.closePath();
		ctx.fill();
		ctx.fillStyle = "rgba(0,0,0,0.25)";
		const a = project(cam, { x: cx - 0.5, y: cy, z: 0.06 });
		const b = project(cam, { x: cx + 0.5, y: cy + 0.15, z: 0.06 });
		ctx.fillRect(
			Math.min(a.x, b.x),
			a.y,
			Math.max(1, Math.abs(b.x - a.x)),
			Math.max(1, b.k * 0.1),
		);
	}
};

// THE HUDDLE'S CHAIRS (see toHuddles): padded, black, the team's color
// across the back - each with its seat at the height of the hips of the man
// who sits in it (under his thighs), put out at the start of the break and
// cleared away at the end of it. The seat and its legs, and the back - each
// drawn in its own place among everybody else, so the back of it is behind
// him sat in it from the front, and over him from behind.
const CHAIR_PAD = "#1c1d22";
const CHAIR_EDGE = "#121316";
const CHAIR_LEG = "#3a3c42";
// (How high its seat is off the floor, feet.)
const CHAIR_SEAT = 1.55;
// The benches' own chairs that are not in their places on them at t: in
// somebody's hands, or out on the floor (see benchRing.ts). (The same ones
// handed back for as long as none of them moves: they go to the card once.)
let outWas: StoodOut[][] = [];
let outBoth: StoodOut[] = [];
const chairsOut = (f: BenchFrame): readonly StoodOut[] | undefined => {
	const { t } = f.moment;
	const lots = ([0, 1] as const).flatMap((team) => {
		const h = ringHuddle(f.tl, team, t);
		if (!h) {
			return [];
		}
		const out = chairsOf(f, h, chairsFor(f.tl, f.roster, NOBODY_ON), t);
		return out.length > 0 ? [out] : [];
	});
	if (lots.length < 2) {
		return lots[0];
	}
	if (lots.some((l, i) => l !== outWas[i])) {
		outWas = lots;
		outBoth = lots.flat();
	}
	return outBoth;
};
const drawChair = (
	ctx: PicPen,
	cam: Camera,
	c: StoodOut,
	h: number,
	trim: string,
	part: "seat" | "back",
) => {
	const ux = Math.cos(c.yaw);
	const uy = Math.sin(c.yaw);
	const at = (f: number, s: number, z: number) =>
		project(cam, {
			x: c.x + ux * f - uy * s,
			y: c.y + uy * f + ux * s,
			z: z + c.z,
		});
	const quad = (pts: { x: number; y: number }[], color: string) => {
		ctx.fillStyle = color;
		ctx.beginPath();
		for (const p of pts) {
			ctx.lineTo(p.x, p.y);
		}
		ctx.closePath();
		ctx.fill();
	};
	const line = (
		a: { x: number; y: number; k: number },
		b: { x: number; y: number },
		w: number,
	) => {
		ctx.strokeStyle = CHAIR_LEG;
		ctx.lineWidth = Math.max(1, a.k * w);
		ctx.beginPath();
		ctx.moveTo(a.x, a.y);
		ctx.lineTo(b.x, b.y);
		ctx.stroke();
	};
	const F = 0.62;
	const S = 0.68;
	if (part === "seat") {
		for (const [f, s] of [
			[0.5, 0.56],
			[0.5, -0.56],
			[-0.5, 0.56],
			[-0.5, -0.56],
		] as const) {
			line(at(f, s, 0), at(f, s, h - 0.16), 0.07);
		}
		// The front of the pad, and the top of it.
		quad(
			[at(F, -S, h - 0.18), at(F, S, h - 0.18), at(F, S, h), at(F, -S, h)],
			CHAIR_EDGE,
		);
		quad([at(-F, -S, h), at(F, -S, h), at(F, S, h), at(-F, S, h)], CHAIR_PAD);
		return;
	}
	// Its uprights, and the padded back between them, the color across it.
	const B = -F - 0.04;
	const lean = 0.14;
	for (const s of [S - 0.08, -S + 0.08]) {
		line(at(B, s, h - 0.1), at(B - lean, s, h + 1.38), 0.06);
	}
	const back = (z0: number, z1: number, color: string) =>
		quad(
			[
				at(B - (lean * (z0 - h)) / 1.4, -S, z0),
				at(B - (lean * (z0 - h)) / 1.4, S, z0),
				at(B - (lean * (z1 - h)) / 1.4, S, z1),
				at(B - (lean * (z1 - h)) / 1.4, -S, z1),
			],
			color,
		);
	back(h + 0.5, h + 1.36, CHAIR_PAD);
	back(h + 0.82, h + 1.02, trim);
};

// CONFETTI down from the rafters over the floor, the home team champions -
// fluttering as it falls, and lying where it lands: strips of paper, each
// turning over and round as it comes down, the light catching one side of
// it. Each piece is its own from the moment it was let go, so the same
// instant always looks the same.
// (How many: a phone has fewer.)
const CONFETTI = { phone: 900, computer: 2400 };
const CONFETTI_FROM = 44;
// Half as long and half as wide as a strip is (feet) - never thinner on the
// screen than this (px) - and none so near the lens as to be a sheet over
// the picture (feet).
const STRIP_LONG = 0.24;
const STRIP_WIDE = 0.1;
const STRIP_LEAST = 0.9;
const STRIP_NEAR = 11;
// Its side turned from the light.
const STRIP_DARK = -0.28;
// (Whose it is, theirs: the side the game has it for.)
export const confettiColors = (
	f: Pick<Frame, "tl" | "moment" | "teamColors">,
): string[] => {
	const side = recentFx(f.tl, f.moment.t, ["confetti"], 30 * 60_000)?.team ?? 1;
	return [
		...(f.teamColors?.[side] ?? DEFAULT_TEAM_COLORS[side]!),
		"#ffffff",
		"#f5cf4a",
	];
};
// All of it there is at the moment, as the card draws it (see
// gpu/confetti.ts): what went up, how long since. (Asked for before any of
// it has: none of it out of the cannons yet - its programs made ready.)
const CONFETTI_AHEAD_MS = 40_000;
// (Which of all that goes off in a game are: two or three of hundreds, looked
// for once each time there are more of them, not every frame.)
const confettiKept = new WeakMap<object, { of: number; at: number[] }>();
const confettiIn = (fx: CourtTimeline["fx"]): readonly number[] => {
	let kept = confettiKept.get(fx);
	if (!kept || kept.of !== fx.length) {
		kept = {
			of: fx.length,
			at: fx.flatMap((x, i) => (x.kind === "confetti" ? [i] : [])),
		};
		confettiKept.set(fx, kept);
	}
	return kept.at;
};
export const confettiOf = (
	f: Pick<Frame, "tl" | "moment" | "teamColors">,
): Confetti[] => {
	const { t } = f.moment;
	const out: Confetti[] = [];
	const all = confettiIn(f.tl.fx);
	if (all.length === 0) {
		return out;
	}
	const from = clipFrom(f.tl.clips, t);
	for (let k = all.length - 1; k >= 0; k--) {
		const i = all[k]!;
		const fx = f.tl.fx[i]!;
		if (fx.t < t - 30 * 60_000 || fx.t < from) {
			break;
		}
		if (fx.t > t + CONFETTI_AHEAD_MS) {
			continue;
		}
		const own =
			f.teamColors?.[fx.team ?? 1] ?? DEFAULT_TEAM_COLORS[fx.team ?? 1]!;
		out.push({
			t: (t - fx.t) / 1000,
			share: fx.share ?? 1,
			seed: i * 65_537,
			colors: new Float32Array(
				[own[0], "#f7f7f5", own[1], "#e9bd4b"].flatMap((c) =>
					rgbOf(c).map((x) => x / 255),
				),
			),
		});
	}
	return out;
};
const drawConfetti = (
	ctx: PicPen,
	cam: Camera,
	tl: CourtTimeline,
	t: number,
	colors: string[],
	// Those still in the air, or those on the floor.
	falling: boolean,
) => {
	const fx = recentFx(tl, t, ["confetti"], 30 * 60_000);
	if (!fx) {
		return;
	}
	const n = coarseHere() ? CONFETTI.phone : CONFETTI.computer;
	for (let k = 0; k < n; k++) {
		const dt = (t - fx.t - unitHash(k, 1) * 12_000) / 1000;
		if (dt < 0) {
			continue;
		}
		const v = 3.2 + unitHash(k, 4) * 3.2;
		const down = CONFETTI_FROM / v;
		const air = dt < down;
		if (air !== falling) {
			continue;
		}
		const u = Math.min(dt, down);
		const x =
			-8 + unitHash(k, 2) * (COURT_W + 16) + Math.sin(u * 2.3 + k) * 1.4;
		const y = -6 + unitHash(k, 3) * 62 + Math.cos(u * 1.7 + k) * 0.9;
		const z = Math.max(0, CONFETTI_FROM - v * u);
		const p = project(cam, { x, y, z });
		if (p.x < -4 || p.y < -4 || p.x > cam.viewW + 4 || p.y > cam.viewH + 4) {
			continue;
		}
		if (p.k > cam.f / STRIP_NEAR) {
			continue;
		}
		// Which way it lies, and how far over it has turned: its long way level,
		// the short way over as it falls (down on the floor, flat).
		const way = unitHash(k, 5) * Math.PI * 2 + u * 1.7;
		const over = air ? dt * (4 + unitHash(k, 6) * 5) + k : 0;
		const cw = Math.cos(way);
		const sw = Math.sin(way);
		const co = Math.cos(over);
		const so = Math.sin(over);
		const { right, up } = cam;
		const long = Math.max(STRIP_LONG * p.k, STRIP_LEAST * 1.6);
		const wide = Math.max(STRIP_WIDE * p.k, STRIP_LEAST);
		const ax = (cw * right.x + sw * right.y) * long;
		const ay = -(cw * up.x + sw * up.y) * long;
		const bx = (-sw * co * right.x + cw * co * right.y) * wide;
		const by = -(-sw * co * up.x + cw * co * up.y + so * up.z) * wide;
		const color = colors[k % colors.length]!;
		ctx.fillStyle = co * so < 0 ? shade(color, STRIP_DARK) : color;
		ctx.beginPath();
		ctx.moveTo(p.x - ax - bx, p.y - ay - by);
		ctx.lineTo(p.x + ax - bx, p.y + ay - by);
		ctx.lineTo(p.x + ax + bx, p.y + ay + by);
		ctx.lineTo(p.x - ax + bx, p.y - ay + by);
		ctx.closePath();
		ctx.fill();
	}
};

// A plain quad on the floor, in one color.
const floorQuad = (
	ctx: PicPen,
	cam: Camera,
	x0: number,
	y0: number,
	x1: number,
	y1: number,
	color: string,
	// Its corners rounded this much (feet).
	corner = 0,
) => {
	ctx.fillStyle = color;
	floorPath(ctx, cam, { x0, y0, x1, y1 }, corner);
	ctx.fill();
};
// (Its outline, as a path.)
const floorPath = (
	ctx: PicPen,
	cam: Camera,
	rect: FloorRect,
	corner: number,
) => {
	ctx.beginPath();
	// (Only what is in front of the camera: a camera down on the floor has
	// some of it behind it, which projected would be flung up over the
	// whole picture.)
	for (const p of clipInFront(cam, floorRing(rect, corner))) {
		const q = project(cam, p);
		ctx.lineTo(q.x, q.y);
	}
	ctx.closePath();
};
// Pictures laid on the floor a strip at a time (see floorAround.ts
// ringStrips), cut to the floor's outline - in pieces of six feet or so.
const floorStrips = (
	ctx: PicPen,
	cam: Camera,
	strips: Strip[],
	corner: number,
) => {
	if (strips.length === 0) {
		return;
	}
	ctx.save();
	floorPath(ctx, cam, FLOOR_EDGE, corner);
	ctx.clip();
	for (const s of strips) {
		drawTexturedPlane(
			ctx,
			cam,
			{
				origin: { x: s.x, y: s.y, z: 0 },
				alongX: { x: 1, y: 0, z: 0 },
				alongY: { x: 0, y: 1, z: 0 },
				w: s.w,
				h: s.h,
			},
			s.canvas,
			Math.max(1, Math.round(s.w / 6)),
			Math.max(1, Math.round(s.h / 6)),
		);
	}
	ctx.restore();
};

// A flat shape cut off where it goes nearer the camera than this (feet).
const IN_FRONT = 0.6;
const clipInFront = (cam: Camera, ring: Pt3[]): Pt3[] => {
	const out: Pt3[] = [];
	for (let i = 0; i < ring.length; i++) {
		const a = ring[i]!;
		const b = ring[(i + 1) % ring.length]!;
		const da = depthOf(cam, a) - IN_FRONT;
		const db = depthOf(cam, b) - IN_FRONT;
		if (da >= 0) {
			out.push(a);
		}
		if (da * db < 0) {
			const t = da / (da - db);
			out.push({
				x: a.x + (b.x - a.x) * t,
				y: a.y + (b.y - a.y) * t,
				z: a.z + (b.z - a.z) * t,
			});
		}
	}
	return out;
};

// The bowl as the frame has it (see bowlGl.ts): its crowd, its boards -
// none somewhere else on the floor, or if it isn't built.
export const bowlLookOf = (f: Frame): BowlLook | undefined => {
	const { tl, arena } = f;
	const { t } = f.moment;
	if (f.venue || arena.bowl === undefined) {
		return undefined;
	}
	const screen = boardsNow(f).ribbon;
	return {
		gardenRed: !!arena.bowl.gardenRed,
		crowd: arena.bowl.crowd,
		seatColor: arena.bowl.seatColor,
		...(arena.bowl.seatDark ? { seatDark: arena.bowl.seatDark } : {}),
		...(arena.bowl.seatThird ? { seatThird: arena.bowl.seatThird } : {}),
		...(arena.bowl.seatUpper ? { seatUpper: arena.bowl.seatUpper } : {}),
		...(arena.bowl.seatFourth ? { seatFourth: arena.bowl.seatFourth } : {}),
		...(arena.bowl.seatFifth ? { seatFifth: arena.bowl.seatFifth } : {}),
		...(arena.bowl.seatShell ? { seatShell: arena.bowl.seatShell } : {}),
		...(arena.bowl.benchColor ? { benchColor: arena.bowl.benchColor } : {}),
		trimColor: arena.bowl.trimColor,
		full: f.full ? 1 : seatsAt(tl, t),
		// (The crowd behind each basket: its own, if it is up to more than
		// the building is.)
		stands: [f.crowd, endStand(f.crowd, 0), endStand(f.crowd, 1)],
		lag: f.crowdLag ?? crowdLagOf(f.crowd, sceneLag),
		now: f.now ?? t,
		wall: arena.boards.wall(screen),
		ribbon: arena.boards.ribbon(screen),
		...(arena.jumbotron && f.score && !arena.bowl.old && !arena.bowl.bare
			? {
					score: {
						pic: () =>
							ribbonScore(arena.jumbotron!, RIBBON_SCORE.w, RIBBON_SCORE.h, {
								score: f.score!,
								clock: f.clock ?? "",
								period: f.period ?? "",
							}),
						ft: RIBBON_SCORE_FT,
					},
				}
			: {}),
		...(arena.banners ? { banners: arena.banners } : {}),
	};
};

// The front of the scorer's table as a screen has it.
const tableFrontOf = (arena: ArenaPaint, screen: BoardScreen) =>
	arena.boards.table?.(screen) ?? arena.tableFront;
// The pictures from the boards that dressFloor lays on the floor for a
// screen, each given to `send` (see gpu/scene.ts: sent to the card ahead of
// the picture): the shine of the front of the scorer's table - and, the
// table not built, its front itself.
export const floorScreens = (
	arena: ArenaPaint,
	screen: BoardScreen,
	built: boolean,
	send: (img: PicCanvas) => void,
) => {
	const front = tableFrontOf(arena, screen);
	if (!arena.courtside?.deck) {
		send(shineOf(TABLE_FRONT, front).img);
	}
	if (!built) {
		send(front);
	}
};

// Whether the home side's fans courtside, or the visitors', are giving a
// hand: for a couple of seconds after a basket by their team.
const handAt = (tl: CourtTimeline, t: number, home: boolean) => {
	const c = recentFx(tl, t, ["cheer"], 2200);
	return c?.team !== undefined && (c.team === 1) === home;
};
// (Flat out on the floor this near the line, or over it, he is in among
// them: feet.)
const AT_LINE = 1;
// Who is off his feet and in among them, or on his way: whoever is furthest
// over the line (not the teammate at his feet).
const amongThem = (f: Frame): Among | undefined => {
	let most = -AT_LINE;
	let him: PlayerState | undefined;
	for (const q of f.moment.players) {
		if (q.anim === "offFeet") {
			const past = Math.max(q.y - COURT_H, -q.y, -q.x, q.x - COURT_W);
			if (past > most) {
				most = past;
				him = q;
			}
		}
	}
	if (!him) {
		return undefined;
	}
	const { head } = skeleton(bodyOf(), poseOf(him));
	const c = Math.cos(him.yaw);
	const s = Math.sin(him.yaw);
	return {
		at: him,
		head: {
			x: him.x + head.f * c + head.s * s,
			y: him.y + head.f * s - head.s * c,
		},
	};
};
// WHAT THE PEOPLE COURTSIDE GO BY, those on the card (see
// gpu/courtsidePeople.ts PeopleNow).
export const courtsideNow = (f: Frame) => ({
	now: f.now ?? f.moment.t,
	lag: f.crowdLag ?? crowdLagOf(f.crowd, sceneLag),
	hands: [
		handAt(f.tl, f.moment.t, false),
		handAt(f.tl, f.moment.t, true),
	] as const,
	look: f.moment.ball ?? undefined,
	down: amongThem(f),
});

// WHAT IS ON THE FLOOR ROUND THE COURT, before anyone stands on it (see
// painter.ts: told the same to the page and to the graphics card - see
// gpu/floor.ts): the photographers' boxes, the lit boards' shine in the
// floor, the scorer's table and the rows behind it, the seats on the floor,
// the benches. `atTable`: the four of the game's own at the table, drawn
// where they go (behind its top and its front). `built`: the table, and
// those at it, made in Blender and drawn by the card (see gpu/props.ts,
// gpu/courtsidePeople.ts).
export const dressFloor = (
	f: Frame,
	p: Painter,
	screen: BoardScreen,
	atTable: () => void,
	built = false,
	// (The seats on the floor too, and those in them.)
	seated = false,
	// (Whether the people in them are painted: see arena.ts.)
	paint: CourtsidePaint = "now",
) => {
	const { cam, tl, arena } = f;
	const { t } = f.moment;
	// (Built with the seats, its tape: see courtsideLookOf.)
	if (!seated) {
		drawPhotoBoxes(p, cam, photoFloorOf(f));
	}
	// The lit board along the far side - the front of the scorer's table -
	// shines back off the floor in front of it (under everybody stood there):
	// its light added to the floor's, so where the board is dark the floor is
	// just the floor. (Not the wall's behind the benches: what the floor there
	// shows is the benches and the seats in front of it.)
	// A lowered board is partly hidden by the deck. The flat-floor
	// reflection would paint the entire board inside the wood.
	if (!arena.courtside?.deck) {
		const table = shineOf(TABLE_FRONT, tableFrontOf(arena, screen));
		p.plane(table.plane, table.img, 4, 1, BOARD_SHINE, true);
	}
	// Behind the scorer's table: its second row, where it has one.
	if (arena.table && !built && secondRowOf(f)) {
		drawTableBack(p, cam, arena.table);
	}
	// The seats on the floor behind the baskets and in the far corners,
	// stood on it in front of the boards.
	if (arena.courtside && !seated) {
		const standOf = (end: Side | undefined) => {
			const own = end === undefined ? undefined : f.crowd.ends?.[end];
			return own && own.up > f.crowd.up ? own : f.crowd;
		};
		drawCourtside(
			p,
			cam,
			arena.courtside,
			(end) => standOf(end).up,
			(end) => standOf(end).wave,
			f.now ?? t,
			(home) => handAt(tl, t, home),
			(end) => !!standOf(end).still,
			paint,
			f.crowdLag,
		);
	}
	// The scorer's table, the people behind it hidden from the waist down,
	// their monitors and laptops on it.
	if (arena.table && !built) {
		drawTableRow(p, cam, arena.table);
	}
	atTable();
	if (!built) {
		p.solid(true);
		const offset = arena.table?.offset;
		const placed = (plane: typeof TABLE_TOP) =>
			offset && (offset.y || offset.z)
				? { ...plane, origin: {
						x: plane.origin.x,
						y: plane.origin.y + offset.y,
						z: plane.origin.z + offset.z,
					} }
				: plane;
		p.plane(placed(TABLE_TOP), arena.tableTop, 4, 1);
		if (arena.table) {
			drawTableItems(p, cam, arena.table);
		}
		p.plane(placed(TABLE_FRONT), tableFrontOf(arena, screen), 4, 1);
		p.solid(false);
		// (The benches' chairs too: built with the table.)
		p.plane(benchPlane(0), arena.bench[0], 6, 1);
		p.plane(benchPlane(1), arena.bench[1], 6, 1);
	}
};

// (Two teams' colors, by the end each one's bench is at: what is built round
// the benches stands at an end, whoever's it is that night.)
const turnedRound = new WeakMap<[string, string], [string, string]>();
const byEnd = (teams: [string, string]): [string, string] =>
	benchEnd(0) === 0
		? teams
		: turnedRound.getOrInsertComputed(teams, ([road, home]) => [home, road]);
// How the scorer's table built in Blender looks tonight (see gpu/props.ts):
// its counter's top, its own top's picture, its face's.
const STILL_RING = { shake: 0, rock: 0, bend: 0 };
// (All of it in the light there is by the floor in this building: see
// standsLight.ts.)
const downOf = (f: Frame) => f.arena.bowl?.data.down.seats ?? 1;
// Whether it has a second row behind it in this building (see farFloor.ts),
// and who is at it.
const secondRowOf = (f: Frame) => f.arena.bowl?.data.secondRow ?? true;
export const tablePeopleOf = (f: Frame) =>
	secondRowOf(f) ? f.arena.table?.solid : f.arena.table?.solidFront;
export const tableLookOf = (
	f: Frame,
	screen: BoardScreen,
): PropsLook | undefined =>
	f.arena.table
		? {
				pad: COUNTER_TOP,
				print: f.arena.tableTop,
				screen: f.arena.boards.table?.(screen) ?? f.arena.tableFront,
				...(f.arena.chairCrest ? { crest: f.arena.chairCrest } : {}),
				rings: [STILL_RING, STILL_RING],
				out: false,
				...(f.arena.benchColors ? { teams: byEnd(f.arena.benchColors) } : {}),
				carried: f.arena.courtside?.deck
					? chairsOut(f)?.map(c => huddleChair(c, f.arena.courtside?.deck, true))
					: chairsOut(f),
				light: downOf(f),
				...(secondRowOf(f) ? {} : { without: NO_SECOND_ROW }),
			}
		: undefined;

// (Black vinyl gives back some 2 in 100 of the light on it, as the clothes of
// the people in them do - see gpu/courtsidePeople.ts DARKEST. Told #16171b it
// was 0.8, and the chairs in the rows under the camera, their backs to it,
// were holes in the picture.)
const VINYL_LEAST = 0.022;
// THE SEATS ON THE FLOOR BUILT IN BLENDER (see gpu/props.ts): the chairs in
// the building's color, the staff's behind each bench in their team's, the
// coolers in theirs - none of it at the camera, if it is in among them.
export const courtsideLookOf = (f: Frame): PropsLook | undefined => {
	const c = f.arena.courtside;
	return c
		? {
				pad: c.chair,
				padLeast: VINYL_LEAST,
				print: undefined,
				screen: undefined,
				...(f.arena.chairCrest ? { crest: f.arena.chairCrest } : {}),
				rings: [STILL_RING, STILL_RING],
				out: false,
				teams: byEnd(c.staffChairs),
				cooler: c.cooler,
				near: COURTSIDE_NEAR,
				tape: photoTape(photoFloorOf(f)),
				light: downOf(f),
			}
		: undefined;
};
// The floor the photographers' boxes are marked out on: the floor's round
// the ends.
const photoFloorOf = (f: Frame) =>
	f.arena.around?.ends ?? f.apron ?? f.padColor;

// WHAT IS ON THE TABLE AND ROUND THE BENCHES, BUILT IN BLENDER (see
// gpu/props.ts): each bench's towels' stripe, bottles' caps and its
// stand's skirt in its team's color, the coolers (and their carriers and
// cups' tube) in theirs - none of it at the camera, if it is in among
// them.
export const extrasLookOf = (f: Frame): PropsLook | undefined => {
	const c = f.arena.courtside;
	return c && f.arena.benchColors
		? {
				pad: c.chair,
				print: undefined,
				screen: undefined,
				rings: [STILL_RING, STILL_RING],
				out: false,
				teams: byEnd(f.arena.benchColors),
				cooler: c.cooler,
				near: COURTSIDE_NEAR,
				light: downOf(f),
				without: [
					...(secondRowOf(f) ? [] : NO_SECOND_ROW),
					...(f.arena.bowl?.old ? TABLE_THINGS : []),
				],
			}
		: undefined;
};

// What the lit boxes on the baskets show: the building's own, or a sponsor.
const stanchionScreen = (f: Frame, screen: BoardScreen) =>
	(screen.startsWith("ad") ? f.arena.boards.basket?.(screen) : undefined) ??
	f.arena.stanchion;

// THE BASKETS BUILT IN BLENDER, as the card draws them (see gpu/props.ts):
// each ringing as its rim does, the lights round its glass on at the horn,
// padded in the home team's color with its picture printed on the pads, its
// lit box showing what the boards do.
export const propsLookOf = (f: Frame, screen: BoardScreen): PropsLook => {
	const { tl } = f;
	const { t } = f.moment;
	const ringAt = (side: Side) =>
		hoopRing({
			swish: 0,
			clank: fxLevel(tl, t, "clank", 420, side),
			dunk: fxLevel(tl, t, "dunk", 1100, side),
			big: recentFx(tl, t, ["dunk"], 1100, side)?.big,
			t,
		});
	const [pad, padRight] = f.arena.basketPads ?? [f.padColor];
	return {
		pad,
		...(padRight ? { padRight } : {}),
		...(f.arena.bowl?.hung
			? { without: f.arena.bowl.clock ? NO_CLOCKS : NO_STANDS }
			: {}),
		print: f.arena.basketPrint,
		screen: stanchionScreen(f, screen),
		rings: [ringAt(0), ringAt(1)],
		out: isFinal(tl, t) || isBreak(tl, t),
	};
};

// THE BASKETS, AND THE BALL WHERE NOBODY HAS IT: each as far off as it is
// put among the men, drawn onto a picture (the page's, or a sheet the
// graphics card takes it from - see gpu/scene.ts), in the part of it the
// box round it in the world comes out on.
export type FrameItem = {
	depth: number;
	draw: (ctx: PicPen) => void;
	// The part of the picture it takes up: a box round it in the world, or
	// so much of the picture (px: x0, y0, x1, y1).
	box?: Pt3[];
	rect?: [number, number, number, number];
	// Drawn with nothing but shapes, pictures laid on planes and the ball -
	// so the graphics card can draw it itself (see gpu/pen.ts).
	pen?: true;
};
// The balls nobody has hold of this moment, and the rim each is at (if it
// is at one).
const looseBalls = (f: Frame) => {
	const { players, ball } = f.moment;
	const loose = [ball, ...(f.moment.balls ?? [])].filter(
		(b) =>
			b.holder === undefined ||
			!players.some((p) => p.pid === b.holder && p.holding),
	);
	return { loose, atRim: loose.map((b) => ballAtRim(b)) };
};
// What is going on at each basket this moment (see HoopFx): the net
// snapping up after a make, the iron ringing, the rim bent by a dunk, the
// ball at it.
export const hoopFxOf = (
	f: Frame,
	side: Side,
	{ loose, atRim } = looseBalls(f),
): HoopFx => {
	const { tl } = f;
	const { t } = f.moment;
	return {
		swish: fxLevel(tl, t, "swish", 520, side),
		clank: fxLevel(tl, t, "clank", 420, side),
		dunk: fxLevel(tl, t, "dunk", 1100, side),
		big: recentFx(tl, t, ["dunk"], 1100, side)?.big,
		// (The period's clock run out: the lights round both boards on.)
		out: isFinal(tl, t) || isBreak(tl, t),
		...(atRim.includes(side) ? { ball: loose[atRim.indexOf(side)]! } : {}),
		t,
	};
};
// Whether the ball, nobody's, is at the bottom of a bounce: higher a moment
// before and a moment after.
const HIT_MS = 15;
const hitsFloor = ({ tl, moment: { t, ball }, bodyFor }: Frame): boolean =>
	inOnePicture(() =>
		[t + HIT_MS, t - HIT_MS].every(
			(at) => ballDrawn(tl, at, bodyFor).z > ball.z + 0.02,
		),
	);
// (`built`: the baskets built in Blender drawn by the card - see
// gpu/props.ts - the rims, nets and clocks' faces left to these; `netted`:
// the rims and nets too - see gpu/net.ts - the ball at a rim drawn as any
// loose ball is, as far off as it is.) And the flashes.
export const hoopsAndBalls = (
	f: Frame,
	screen: BoardScreen,
	built = false,
	netted = false,
): FrameItem[] => {
	const { cam } = f;
	const venue = f.venue;
	const items: FrameItem[] = [];
	// In somebody's hands it is drawn with him (see drawSprite); at the rim,
	// with the rim (in front of its back, behind its front).
	const balls = looseBalls(f);
	const loose = balls.loose;
	const atRim = netted ? loose.map(() => undefined) : balls.atRim;
	for (const side of venue && !venue.court ? [] : ([0, 1] as const)) {
		const rx = side === 0 ? 5.25 : COURT_W - 5.25;
		const fx = hoopFxOf(f, side, balls);
		const X = (d: number) => (side === 0 ? d : COURT_W - d);
		if (built) {
			const ring = hoopRing(fx);
			const hung = f.arena.bowl?.clock;
			const face = clockFaceAt(side, ring, hung);
			items.push({
				depth: depthOf(cam, face.at),
				pen: true,
				box: face.box,
				draw: (ctx) =>
					drawClockFace(ctx, cam, side, ring, f.shotClock, f.clock, hung),
			});
			if (netted) {
				continue;
			}
		}
		items.push({
			depth: depthOf(cam, { x: rx, y: 25, z: RIM_Z }),
			pen: true,
			// (The stanchion from its base back behind the baseline, the board,
			// the clock on it, the net swinging under the rim.)
			box: built
				? [4.4, 6.6].flatMap((d) =>
						[23.6, 26.4].flatMap((y) =>
							[7.6, 10.6].map((z) => ({ x: X(d), y, z })),
						),
					)
				: [-12, 6.6].flatMap((d) =>
						[21.4, 28.6].flatMap((y) =>
							[0, 15].map((z) => ({ x: X(d), y, z })),
						),
					),
			draw: (ctx) => {
				drawHoop(
					ctx,
					cam,
					side,
					f.padColor,
					f.shotClock,
					fx,
					atRim.includes(side)
						? () => {
								loose.forEach((b, i) => {
									if (atRim[i] === side) {
										drawBall(
											ctx,
											cam,
											b,
											b.roll ?? 0,
											false,
											b.rollWay,
											b.face,
											0,
											b.turn,
										);
									}
								});
							}
						: undefined,
					stanchionScreen(f, screen),
					f.clock,
					built,
				);
			},
		});
	}
	loose.forEach((b, i) => {
		if (atRim[i] === undefined) {
			// (And its reflection, as far under the floor as it is over it.)
			const r = BALL_R * 1.6;
			items.push({
				depth: depthOf(cam, b) - 0.3,
				pen: true,
				box: [b.z, -b.z].flatMap((z) =>
					[-r, r].flatMap((dx) =>
						[-r, r].flatMap((dy) =>
							[-r, r].map((dz) => ({ x: b.x + dx, y: b.y + dy, z: z + dz })),
						),
					),
				),
				draw: (ctx) => {
					// (In the floor too, as far under it as it is over it -
					// fainter the higher it is.)
					const shine = SHINE * (venue?.shine ?? 1) * (1 - b.z / BALL_SHINE_Z);
					if (shine > 0.01) {
						ctx.globalAlpha = shine;
						drawBall(
							ctx,
							cam,
							{ ...b, z: -b.z },
							b.roll ?? 0,
							true,
							b.rollWay,
							b.face,
							0,
							b.turn,
						);
						ctx.globalAlpha = 1;
					}
					// (Bounced off the floor - on his dribble, a bounce pass, loose
					// - squashed as it hits: down there and going up again, not
					// rolling along it or lying on it.)
					const low = Math.max(0, 1 - (b.z - BALL_R) / BALL_HIT_Z);
					// (Run through too fast for anybody to be made out, it is always
					// bouncing, for show - see lapse.ts. Asked there of the game itself,
					// far on from where anything of it is worked out, it was everybody
					// round it from nothing: up to 1.4 s of a phone's thread between
					// two key plays.)
					const squash =
						low <= 0
							? 0
							: b.holder !== undefined || f.moment.lapse
								? low
								: b === f.moment.ball && !f.moment.warm && hitsFloor(f)
									? low
									: 0;
					drawBall(
						ctx,
						cam,
						b,
						b.roll ?? 0,
						false,
						b.rollWay,
						b.face,
						squash,
						b.turn,
					);
				},
			});
		}
	});
	// The photographers' flashes, each where it goes off: behind whoever is in
	// front of it - none behind the camera, or right at it (a camera in among
	// the photographers).
	for (const at of f.flashes ?? []) {
		const depth = depthOf(cam, at);
		if (depth < FLASH_NEAR) {
			continue;
		}
		const p = project(cam, at);
		const r = Math.min(cam.viewW * 0.08, Math.max(3, p.k * 1.1));
		items.push({
			// (In front of the camera it is on, and who holds it.)
			depth: depth - FLASH_OUT,
			pen: true,
			rect: [p.x - r, p.y - r, p.x + r, p.y + r],
			draw: (ctx) => {
				const g = ctx.createRadialGradient(p.x, p.y, 0, p.x, p.y, r);
				g.addColorStop(0, "rgba(255,255,255,1)");
				g.addColorStop(0.3, "rgba(240,244,255,0.7)");
				g.addColorStop(1, "rgba(220,230,255,0)");
				ctx.fillStyle = g;
				ctx.beginPath();
				ctx.arc(p.x, p.y, r, 0, Math.PI * 2);
				ctx.fill();
			},
		});
	}
	return items;
};

// WHAT IS DRAWN OVER ALL OF IT, in order: the confetti still in the air,
// the lights down for the starting lineups, the board over center court,
// the name under whoever has the ball - each with the part of the picture
// it takes up, there only when it shows.
export const overlays = (
	f: Frame,
	screen: BoardScreen,
	// (The board over center court drawn by the card - see
	// gpu/scoreboard.ts - not here.)
	boardOnCard = false,
	// (The confetti too - see gpu/confetti.ts.)
	confettiOnCard = false,
): FrameItem[] => {
	const { cam, tl, arena } = f;
	const { t, players, ball } = f.moment;
	const venue = f.venue;
	const W = cam.viewW;
	const H = cam.viewH;
	const all: [number, number, number, number] = [0, 0, W, H];
	const out: FrameItem[] = [];
	const confetti = confettiColors(f);
	if (!confettiOnCard && recentFx(tl, t, ["confetti"], 30 * 60_000)) {
		out.push({
			depth: 0,
			// (Drawn by the card: on the page's sheet, all of the picture sent
			// over each frame - 12-15 ms a frame on a phone.)
			pen: true,
			rect: all,
			draw: (ctx) => drawConfetti(ctx, cam, tl, t, confetti, true),
		});
	}
	const over = venue?.over;
	if (over) {
		out.push({
			depth: 0,
			// (Drawn by the card too - see gpu/pen.ts.)
			pen: true,
			rect: all,
			draw: (ctx) => over(ctx, cam, t),
		});
	}
	// The lights down for the starting lineups.
	if (darkAt(tl.intro, t) > 0.002) {
		out.push({
			depth: 0,
			rect: all,
			draw: (ctx) =>
				drawLights(
					ctx,
					cam,
					tl.intro,
					t,
					players,
					f.teamColors ?? DEFAULT_TEAM_COLORS,
				),
		});
	}
	// The board over center court, when the picture takes it in.
	const jumbotron = arena.jumbotron;
	if (jumbotron && !venue && !boardOnCard && jumbotronShown(cam, jumbotron)) {
		out.push({
			depth: 0,
			box: jumbotronBox(jumbotron),
			draw: (ctx) =>
				drawJumbotron(
					ctx,
					cam,
					jumbotron,
					screen,
					arena.boards.ribbon(screen),
					{ score: f.score, clock: f.clock ?? "", period: f.period ?? "" },
					t,
				),
		});
	}
	// Whoever has the ball, named under his feet - following the play, not
	// looking round the building, in on a huddle or showing it again. (And
	// the man who just shot it, till it gets to the rim; who dunked it, till
	// somebody has it again: see tagged.ts. Run through too quick for anybody
	// to be read, nobody.)
	const named =
		f.moment.warm || f.moment.lapse || f.away
			? undefined
			: namedAt(tl, t, ball.holder);
	const holder =
		named === undefined ? undefined : players.find((p) => p.pid === named);
	if (holder) {
		const look = f.lookFor(holder.pid);
		const tag = tagAt(cam, holder, look, f.textScale, f.tagClear);
		if (tag) {
			out.push({
				depth: 0,
				pen: true,
				rect: [
					tag.x,
					Math.min(tag.y - 3 * f.textScale, tag.y),
					tag.x + tag.plate.w,
					tag.y + tag.plate.h,
				],
				draw: (ctx) => paintTag(ctx, tag, f.textScale),
			});
		}
	}
	return out;
};

// THE STANDS AS PICTURES, where the bowl is not drawn (see bowlGl.ts): the
// stands (on their feet after a big play), the LED ribbon, the floor round
// the court... - somewhere else on the floor (draft night), its own boards
// on them. On the page's canvas or the card's pen (see gpu/pen.ts).
export const drawStands = (ctx: PicPen, f: Frame, screen: BoardScreen) => {
	const { cam, tl, arena } = f;
	const { t } = f.moment;
	const venueBoards = f.venue?.boards;
	const ribbon = venueBoards?.ribbon ?? arena.boards.ribbon(screen);
	const wall = venueBoards?.wall ?? arena.boards.wall(screen);
	// The building: the stands (on their feet after a big play), the LED
	// ribbon, the floor round the court, the court, the table, the benches.
	// Fewer in their seats: the half-empty stands, the full ones over them
	// as faint as the seats are empty.
	const stands = arena.crowd();
	const full = seatsAt(tl, t);
	const thin = full < 0.999 && stands.standsSparse !== undefined;
	const fill = thin ? Math.max(0, (full - 0.55) / 0.45) : 1;
	if (thin) {
		drawTexturedPlane(ctx, cam, STANDS, stands.standsSparse!, 24, 6);
	}
	if (fill > 0.01) {
		drawTexturedPlane(
			ctx,
			cam,
			STANDS,
			f.crowd.clap && stands.standsClap ? stands.standsClap : stands.stands,
			24,
			6,
			fill,
		);
	}
	if (f.crowd.up > 0.01) {
		drawTexturedPlane(
			ctx,
			cam,
			STANDS,
			f.crowd.wave ? stands.standsWave : stands.standsUp,
			24,
			6,
			f.crowd.up,
		);
	}
	// The ribbon round the upper deck and the banners over it, the boards
	// along the front of the stands.
	drawTexturedPlane(ctx, cam, RIBBON, ribbon, 24, 1);
	// (The score along the middle of it, in the game's own building.)
	if (!venueBoards && arena.jumbotron && f.score) {
		drawTexturedPlane(
			ctx,
			cam,
			RIBBON_SCORE,
			ribbonScore(arena.jumbotron, RIBBON_SCORE.w, RIBBON_SCORE.h, {
				score: f.score,
				clock: f.clock ?? "",
				period: f.period ?? "",
			}),
			6,
			1,
		);
	}
	drawTexturedPlane(ctx, cam, RAFTERS, arena.rafters(), 24, 2);
	if (drawableNow(wall)) {
		drawTexturedPlane(ctx, cam, LED_WALL, wall, 24, 1);
	}
	// (And round the near side, if the cameras look back at it - a scene's,
	// or one moved round the floor by whoever is watching.)
	if (f.venue?.round || nearInSight(cam)) {
		drawTexturedPlane(
			ctx,
			cam,
			NEAR_STANDS,
			f.crowd.up > 0.5
				? f.crowd.wave
					? stands.standsWave
					: stands.standsUp
				: f.crowd.clap && stands.standsClap
					? stands.standsClap
					: stands.stands,
			24,
			6,
		);
		drawTexturedPlane(ctx, cam, NEAR_RIBBON, ribbon, 24, 1);
		drawTexturedPlane(ctx, cam, NEAR_RAFTERS, arena.rafters(), 24, 2);
		drawTexturedPlane(ctx, cam, NEAR_WALL, wall, 24, 1);
	}
	floorQuad(
		ctx,
		cam,
		FLOOR.origin.x,
		FLOOR.origin.y,
		FLOOR.origin.x + FLOOR.w * FLOOR.alongX.x,
		FLOOR.origin.y + FLOOR.h * FLOOR.alongY.y,
		"#241e18",
	);
	// Round the ends: the stands, and the boards along their front.
	for (const side of [0, 1] as const) {
		if (stands.endStands) {
			// (This end's own, if it is up to more than the building is.)
			const own = f.crowd.ends?.[side];
			const c = own && own.up > f.crowd.up ? own : f.crowd;
			// (All at once: see drawTexturedLayers.)
			drawTexturedLayers(
				ctx,
				cam,
				END_STANDS[side],
				[
					...(thin && stands.endStandsSparse
						? [{ img: stands.endStandsSparse, alpha: 1 }]
						: []),
					{ img: stands.endStands[0], alpha: fill > 0.01 ? fill : 0 },
					{
						img: stands.endStands[c.wave ? 2 : 1],
						alpha: c.up > 0.01 ? c.up : 0,
					},
				],
				12,
				4,
			);
		}
		const end = venueBoards ? venueBoards.end : arena.boards.end?.(screen);
		if (end) {
			drawTexturedPlane(ctx, cam, END_WALL[side], end, 12, 1);
		}
	}
};

export const drawFrame = (f: Frame) => {
	const { ctx, cam, tl, arena } = f;
	const { t, players, ball } = f.moment;
	startFrame(f.sprites);
	ctx.setTransform(1, 0, 0, 1, 0, 0);
	ctx.fillStyle = "#07060a";
	ctx.fillRect(0, 0, ctx.canvas.width, ctx.canvas.height);

	const onFloor = new Set(players.map((p) => p.pid));
	const deckFit = f.venue ? undefined : arena.courtside?.deck;
	const rawBench = f.bench ?? benchStates(f, onFloor);
	const bench = deckFit
		? rawBench.map(b => ({ ...b, st: atBenchHeight(b.st, deckFit) }))
		: rawBench;
	const staff = f.crew ?? [];
	const crewAll = deckFit
		? staff.map(c => sideWith(c.st.pid) === undefined
			? c : { ...c, st: atBenchHeight(c.st, deckFit) })
		: staff;
	// Everybody drawn as a sprite, in what he wears - his new pictures made
	// before anything is drawn, the men in the game first, nearest first
	// (see prepareSprites).
	const onCourt = players.map((st) => {
		const look = f.lookFor(st.pid);
		return {
			st,
			body: f.bodyFor(st.pid),
			look: f.moment.warm ? warmupLook(look, f.warmups[st.team]) : look,
			inPlay: true,
		};
	});
	const benched = bench.map(({ st, warm }) => {
		const look = f.lookFor(st.pid);
		return {
			st,
			body: f.bodyFor(st.pid),
			look: warm ? warmupLook(look, f.warmups[st.team]) : look,
		};
	});
	f.sprites.black = f.black;
	prepareSprites(
		f.scratch,
		cam,
		[...onCourt, ...benched, ...crewAll],
		1,
		f.sprites,
	);
	if (f.black) {
		return;
	}

	// The boards round the building - showing what the moment calls for.
	const { main, ribbon: screen, table: low, basket } = boardsNow(f);
	// THE BOWL, if it is built (see bowlGl.ts) - in place of all of the
	// stands' pictures below. (Not for somewhere else on the floor: draft
	// night has its own building.)
	const look = bowlLookOf(f);
	const bowl = look !== undefined && drawBowl(ctx, cam, arena.bowl!.data, look);
	if (!bowl && !f.venue?.room) {
		drawStands(ctx, f, screen);
	}
	if (f.soft) {
		softenBehind(ctx, f.soft);
	}
	const venue = f.venue;
	if (venue) {
		venue.floor(ctx, cam, t);
	} else {
		// The apron: the court's own colors carried out past the lines all
		// the way back to the stands, each side's its own (see floorAround.ts)
		// - under the seats behind the baskets, the benches and the table
		// along the far side.
		// (In the bowl, round its corners as its stands are.)
		const corner = floorCorner(
			bowl ? arena.bowl!.data : undefined,
			FLOOR_EDGE.x0,
		);
		// Clip the apron, the court image and its strips together. The
		// exposed lower floor belongs to the baked bowl.
		const deck = arena.courtside?.deckEdge;
		if (deck) {
			ctx.save();
			floorPath(ctx, cam, deck, 0);
			ctx.clip();
		}
		floorQuad(
			ctx,
			cam,
			FLOOR_EDGE.x0,
			FLOOR_EDGE.y0,
			FLOOR_EDGE.x1,
			FLOOR_EDGE.y1,
			arena.around?.ends ?? f.apron ?? f.padColor,
			corner,
		);
		if (arena.around) {
			floorStrips(ctx, cam, arena.around.strips, corner);
		}
		if (arena.court) {
			// (In pieces of four feet or so, the 2D court's frame 26 x 12.)
			drawTexturedPlane(
				ctx,
				cam,
				courtPlane(arena.court),
				arena.court.canvas,
				Math.round(arena.court.w / 4),
				Math.round(arena.court.h / 4.6),
			);
		} else {
			floorQuad(ctx, cam, 0, 0, COURT_W, 50, "#d8a865");
		}
		// Darker toward the foot of the stands, the floor running on in under
		// them.
		if (deck) {
			ctx.restore();
		} else {
			floorStrips(ctx, cam, floorShade(FLOOR_EDGE, corner)?.strips ?? [], corner);
		}
		const painter = ctxPainter(ctx, cam);
		dressFloor(f, painter, low, () => {
			for (const c of crewAll) {
				if (atTable(c.st.pid)) {
					drawSprite(ctx, f.scratch, cam, c.st, c.body, c.look, 1, f.sprites);
				}
			}
		});
		drawFlashes(ctx, cam, tl, t);
		// (None when the floor picture has its own - see CourtStyle.floorLines.)
		if (f.lineInk.all) {
			drawCourtLines(ctx, cam, f.lineInk, f.collegeLines, f.arena.court?.mid);
		}
		// The lights over the far stands, shining back off the floor.
		drawGlints(painter, cam);
	}
	drawDroppedTops(ctx, cam, tl, t, f.warmups);
	const confetti = confettiColors(f);
	drawConfetti(ctx, cam, tl, t, confetti, false);

	const crew = crewAll.filter((c) => !atTable(c.st.pid));
	// Shadows: soft pools under the feet, shrinking as they leave the floor.
	for (const st of [
		...players,
		...bench.map((b) => b.st),
		...crew.map((c) => c.st),
	]) {
		// (On a stage, on its floor.)
		const under = venue?.ground?.(st.x, st.y) ?? (deckFit ? Math.min(0, st.z) : 0);
		const lift = Math.min(1, Math.max(0, st.z - under) / 4);
		drawShadow(
			ctx,
			cam,
			st.x,
			st.y,
			1.25 * (1 - lift * 0.35),
			1 - lift * 0.6,
			under,
		);
	}
	const out = chairsOut(f) ?? [];
	const carried = deckFit ? out.map(c => huddleChair(c, deckFit, false)) : out;
	for (const c of carried) {
		drawShadow(ctx, cam, c.x, c.y, 0.95, 0.7, deckFit && c.y < -deckFit.side ? -deckFit.drop : 0);
	}
	const balls = [ball, ...(f.moment.balls ?? [])];
	for (const b of balls) {
		const fade = Math.max(0, 1 - b.z / 14);
		drawShadow(ctx, cam, b.x, b.y, 0.45, fade * 0.9);
		// And laid across the floor by the same lights as the men's (see
		// CASTS): faint, coming away from it as it goes up.
		const c = project(cam, b);
		const under = project(cam, { x: b.x, y: b.y, z: 0 });
		const r = BALL_R * c.k;
		const up = under.y - c.y;
		ctx.fillStyle = "#000";
		for (const [lean, run] of CASTS) {
			ctx.globalAlpha = CAST_ALPHA * fade;
			ctx.beginPath();
			ctx.ellipse(
				c.x + lean * up,
				under.y + run * up,
				r,
				Math.max(0.5, r * run * 1.5),
				0,
				0,
				Math.PI * 2,
			);
			ctx.fill();
		}
		ctx.globalAlpha = 1;
	}

	type Item = { depth: number; draw: () => void };
	const items: Item[] = [];
	for (const { st, body, look } of [...onCourt, ...benched]) {
		items.push({
			depth: depthOf(cam, { x: st.x, y: st.y, z: 3 }),
			draw: () => {
				drawSprite(
					ctx,
					f.scratch,
					cam,
					st,
					body,
					look,
					1,
					f.sprites,
					// (Not a man sat in his chair.)
					BENCH_SAT.has(st.anim) ? 0 : SHINE,
				);
			},
		});
	}
	for (const c of crew) {
		items.push({
			depth: depthOf(cam, { x: c.st.x, y: c.st.y, z: 3 }),
			draw: () => {
				drawSprite(
					ctx,
					f.scratch,
					cam,
					c.st,
					c.body,
					c.look,
					1,
					f.sprites,
					SHINE,
				);
			},
		});
	}
	for (const at of carried) {
		const back = {
			x: at.x - Math.cos(at.yaw) * 0.82,
			y: at.y - Math.sin(at.yaw) * 0.82,
		};
		for (const [part, p, nudge] of [
			["seat", at, 0.05],
			["back", back, 0],
		] as const) {
			items.push({
				depth: depthOf(cam, { x: p.x, y: p.y, z: 3 }) + nudge,
				draw: () => {
					drawChair(
						ctx,
						cam,
						at,
						CHAIR_SEAT,
						f.warmups[benchEnd(at.team)],
						part,
					);
				},
			});
		}
	}
	// The baskets, and the ball where nobody has it (see hoopsAndBalls).
	for (const it of hoopsAndBalls(f, basket)) {
		items.push({ depth: it.depth, draw: () => it.draw(ctx) });
	}
	// Arms round someone nearer the camera than he is (see poses.ts HOLD):
	// his own picture again over them, just where his arms are.
	for (const hug of armsOver(cam, [...onCourt, ...crew], f.sprites)) {
		items.push({
			depth: hug.depth,
			draw: () => {
				ctx.save();
				hug.clip(ctx);
				if (f.sprites) {
					restamp(ctx, f.sprites, hug.fig.st);
				} else {
					drawSprite(
						ctx,
						f.scratch,
						cam,
						hug.fig.st,
						hug.fig.body,
						hug.fig.look,
						1,
					);
				}
				ctx.restore();
			},
		});
	}
	if (venue) {
		items.push(...venue.items(ctx, cam, t));
	}
	items.sort((a, b) => b.depth - a.depth);
	for (const it of items) {
		it.draw();
	}
	// Over all of it (see overlays).
	for (const o of overlays(f, main)) {
		o.draw(ctx);
	}
};

// (Feet.)
const FLASH_NEAR = 2.5;
const FLASH_OUT = 0.8;

// Over his head: higher than the tallest man's (feet).
const TAG_OVER = 7.6;

// Where his name goes (see overlays): undefined if he has none.
type Tag = {
	x: number;
	y: number;
	plate: NameTag;
	feet: { x: number; y: number };
};
const tagAt = (
	cam: Camera,
	st: PlayerState,
	look: Look,
	scale: number,
	clear: { x0: number; x1: number; y0: number }[] = [],
): Tag | undefined => {
	const plate = nameTag(look, scale);
	if (!plate) {
		return undefined;
	}
	const { w, h } = plate;
	const feet = project(cam, { x: st.x, y: st.y, z: 0 });
	// Kept in the picture: at its edge, along from under him; down on the
	// near sideline, up over his feet.
	const x = Math.round(
		Math.max(scale, Math.min(cam.viewW - w - scale, feet.x - w / 2)),
	);
	const under = Math.round(
		Math.min(feet.y + Math.max(5 * scale, 0.6 * feet.k), cam.viewH - h - scale),
	);
	// (Behind the score bug or the line over it, over his head instead.)
	const behind = clear.some(
		(b) =>
			x < b.x1 * cam.viewW &&
			x + w > b.x0 * cam.viewW &&
			under + h > b.y0 * cam.viewH,
	);
	const y = behind
		? Math.max(
				scale,
				Math.round(
					project(cam, { x: st.x, y: st.y, z: TAG_OVER }).y - h - 2 * scale,
				),
			)
		: under;
	return { x, y, plate, feet };
};
const paintTag = (ctx: PicPen, tag: Tag, scale: number) => {
	const { x, y, plate, feet } = tag;
	// A notch up at him, if there is room below him for it.
	if (y - 3 * scale >= feet.y) {
		ctx.fillStyle = "rgba(10, 10, 14, 0.82)";
		ctx.beginPath();
		ctx.moveTo(Math.round(feet.x) - 3 * scale, y);
		ctx.lineTo(Math.round(feet.x), y - 3 * scale);
		ctx.lineTo(Math.round(feet.x) + 3 * scale, y);
		ctx.closePath();
		ctx.fill();
	}
	ctx.drawImage(plate.pic, x, y);
};

// WHERE THE CAMERA LOOKS: mostly at the ball, pulled toward the middle of
// the ten players, and wide enough to keep them - tight on a half-court set,
// wide when the whole floor is running.
const SHOOTING = new Set([
	"shoot",
	"shootKick",
	"shootSplit",
	"setShot",
	"heave",
	"fade",
	"fadeOne",
	"hook",
	"hookSky",
	"layup",
	"fingerRoll",
	"layupClutch",
	"layupHop",
	"lobLayup",
	"lobLayupTwo",
	"floater",
	"floaterKick",
	"powerLayup",
	"scoop",
	"reverseLayup",
	"dunk",
	"dunkKnee",
	"dunk1",
	"dunk1Wing",
	"dunkPump",
	"dunkPump1",
	"tomahawk",
	"tomahawkTwo",
	"windmill",
	"dunk360",
]);

// THE HANDSHAKE LINE after a college game (see aimFor): the picture tilted
// up the floor to it - the line across the middle of it, the table and the
// benches behind - never tighter than this (feet across), and looking this
// far out on the floor from the far sideline (feet).
const LINE_W = { narrow: 46, wide: 52 };
const LINE_LOOK_Y = 10;

// Where the main camera looks - never tighter than `fit` lets it, so the
// whole floor stays in the picture, sideline to sideline.
export const aimFor = (
	m: Moment,
	narrow: boolean,
	tl: CourtTimeline,
	fit?: CourtFit,
	focus = broadcastFocus(m),
): Shot => {
	const framed = (x: number, w: number): Shot => {
		const width = Math.max(w, fit?.min ?? 0);
		return {
			x: Math.min(COURT_W + 12 - width / 2, Math.max(width / 2 - 12, x)),
			width,
			y: fit ? fit.y(width) : 24,
		};
	};
	const { ball } = m;
	// Free throws: in close on the shooter, the lane and the rim - tighter
	// than the whole floor, with nothing going on out by the sidelines (see
	// courtFit).
	const beat = beatAt(tl, m.t);
	const dead = deadBallAt(tl, m.t);
	if (dead === "line") {
		const left = ball.x < COURT_W / 2;
		const width = fit
			? Math.max(FT_MIN_W, fit.min * FT_SHARE)
			: narrow
				? FT_WIDTH_NARROW
				: FT_WIDTH;
		return {
			x: left ? FT_X : COURT_W - FT_X,
			width,
			y: fit ? fit.y(width) : 24,
		};
	}
	// The tip: in close on the circle - the two of them going up for it and
	// the men round it - till the ball has been tipped (and the picture eases
	// back out with the play).
	if (dead === "tip") {
		const width = fit
			? Math.max(TIP_MIN_W, fit.min * TIP_SHARE)
			: narrow
				? TIP_WIDTH_NARROW
				: TIP_WIDTH;
		return {
			x: nextFx(tl, beat!.preStart, "toss")?.at?.x ?? COURT_W / 2,
			width,
			y: fit ? fit.y(width) : 24,
		};
	}
	// On the ball - but once the game is over, on the players: the
	// handshakes, the bench out onto the floor, not the ball thrown up and
	// left lying under a basket.
	const on = onBall(m.t, beat);
	const loose = narrow ? 56 : 72;
	const maxW = narrow ? 68 : 88;
	// The handshake line after a college game (see handshake.ts): the line
	// in the middle of the picture, all of it as it forms up, in closer as
	// the two pass each other - not the men who were on the floor alone,
	// through it first and off, and then the ball. (All of them off the
	// floor, on whoever is still on it: the man going over for his
	// interview.)
	const span =
		tl.line && m.t >= tl.line.t0 ? lineSpan(tl.line, m.t) : undefined;
	if (span) {
		const least = narrow ? LINE_W.narrow : LINE_W.wide;
		const width = Math.min(maxW, Math.max(least, span.hi - span.lo + 18));
		// (As wide as the whole line forming up, tilted the whole floor's
		// way; in closer as it shortens, up to the line.)
		const u = Math.min(1, Math.max(0, (width - least) / (maxW - least)));
		const whole = fit ? fit.y(Math.max(width, fit.min)) : 24;
		return {
			x: Math.min(
				COURT_W + 12 - width / 2,
				Math.max(width / 2 - 12, (span.lo + span.hi) / 2),
			),
			width,
			y: LINE_LOOK_Y + (whole - LINE_LOOK_Y) * u * u * (3 - 2 * u),
			loose: true,
		};
	}
	let minX = Infinity;
	let maxX = -Infinity;
	let sum = 0;
	let n = 0;
	for (const st of m.players) {
		// (Off the floor: at his bench, or, the game over, on his way out past
		// the end of it - the picture stays with those still out there.)
		if (st.y < -1.5 || (on < 0.5 && (st.x < -1.5 || st.x > COURT_W + 1.5))) {
			continue;
		}
		minX = Math.min(minX, st.x);
		maxX = Math.max(maxX, st.x);
		sum += st.x;
		n += 1;
	}
	if (n === 0 || on > 0.5) {
		minX = Math.min(minX, ball.x);
		maxX = Math.max(maxX, ball.x);
	}
	// (Nobody left on the floor once it is over: its middle, not the ball.)
	const mid = n > 0 ? sum / n : on > 0 ? ball.x : COURT_W / 2;
	// Wide enough that the players read small on the floor, the way a
	// cartoon game shows them - in closer on them once it is over.
	const minW = loose * on + (fit?.min ?? loose) * (1 - on);
	let width = Math.min(maxW, Math.max(minW, maxX - minX + 18));
	let x = (focus.x * 0.62 + mid * 0.38) * on + mid * (1 - on);
	// Ahead of the play: on toward where the ball is going.
	if (on > 0) {
		const d = aheadX(tl, Math.min(tl.end, m.t + LEAD_MS)) - focus.x;
		x += Math.sign(d) * Math.max(0, Math.abs(d) - LEAD_FROM) * LEAD_K * on;
	}
	// A shot going up: push in on the shooter - eased in as he goes up and
	// back out as he comes down, not a jump at either end.
	const shooter = m.players.find(
		(p) => p.goes?.shot || SHOOTING.has(p.anim) || isJumperAnim(p.anim),
	);
	if (shooter) {
		const at = shooter.goes?.shot?.at ?? shooter.phase;
		const u = Math.max(0, Math.min(1, at / 0.3, (1 - at) / 0.3));
		const k = u * u * (3 - 2 * u);
		width *= 1 - 0.08 * k;
		x = x * (1 - 0.4 * k) + shooter.x * 0.4 * k;
	}
	width = Math.max(width, fit?.min ?? 0);
	// (The ball kept in the picture while the game is on.)
	const room = width / 2 - 7;
	x += (Math.min(ball.x + room, Math.max(ball.x - room, x)) - x) * on;
	return framed(x, width);
};

// LEADING THE PLAY: an operator shows where the play is going, not only
// where it is - on a break, the floor ahead of the man with the ball and
// the rim he is going to, not him out at the edge of the picture with the
// rest of it still to come into it. The camera's aim goes on toward where
// the ball will be this far (ms of the game) on - the whole game is staged
// before it is shown, so that is known - by this much of the way there.
// (On the camera's own lag behind its aim - see operate - that keeps a man
// pushing the ball up the floor a little behind the middle of the picture.)
// (Only where it is going a good way: the ball moved round the arc, or a
// dribble one way and back, not chased ahead of time.)
const LEAD_MS = 800;
const LEAD_FROM = 6;
const LEAD_K = 0.8;
// (Where the ball will be, worked out at whole steps of the game this far
// apart and eased between - not afresh every frame. And along the floor only,
// in a man's hands where he is: till 2026-12-23 he was worked out whole for
// it, posed to his fingers a second before he was wanted, some 4 ms (in a
// cloud browser) on one frame in six - for the inches from him to his hands,
// of the feet the camera goes by.)
const LEAD_STEP_MS = 100;
const leadSamples = new WeakMap<CourtTimeline, Map<number, number>>();
const aheadX = (tl: CourtTimeline, t: number): number => {
	let samples = leadSamples.get(tl);
	if (!samples) {
		samples = new Map();
		leadSamples.set(tl, samples);
	}
	const at = (k: number) => {
		let x = samples.get(k);
		if (x === undefined) {
			x = ballSpot(tl, Math.min(tl.end, k)).x;
			samples.set(k, x);
			// (Only the last few: the picture only goes on.)
			if (samples.size > 8) {
				samples.delete(samples.keys().next().value!);
			}
		}
		return x;
	};
	const k0 = Math.floor(t / LEAD_STEP_MS) * LEAD_STEP_MS;
	const u = (t - k0) / LEAD_STEP_MS;
	const x0 = at(k0);
	return u > 0 ? x0 + (at(k0 + LEAD_STEP_MS) - x0) * u : x0;
};
// Where the ball is going along the floor (as the main camera leads the
// play) - for the other cameras too (see cameraView.ts).
export const playAhead = (tl: CourtTimeline, t: number): number =>
	aheadX(tl, Math.min(tl.end, t + LEAD_MS));

// A free throw's shot: about two thirds as wide as the whole floor's (but
// never narrower than FT_MIN_W feet, and these widths without one), and
// where along the floor from the baseline - the rim and the shooter at the
// line both well in it, and the baseline and the seats behind it in the
// picture past the rim, the way the side camera has a man at the line.
const FT_SHARE = 0.66;
const TIP_SHARE = 0.78;
const TIP_MIN_W = 34;
const TIP_WIDTH = 46;
const TIP_WIDTH_NARROW = 38;
const TIP_HOLD_MS = 250;
const FT_MIN_W = 30;
const FT_WIDTH = 42;
const FT_WIDTH_NARROW = 34;
const FT_X = 10;

// How much the main camera is on the ball (0 to 1): all the way while the
// game is on, easing off it from the final buzzer - whatever is done with
// the ball then, the players are worth looking at.
const DEAD_MS = 1500;
const onBall = (t: number, beat: Beat | undefined): number => {
	if (beat?.type !== "gameOver") {
		return 1;
	}
	const u = Math.min(1, Math.max(0, (t - beat.actionStart) / DEAD_MS));
	return 1 - u * u * (3 - 2 * u);
};

// A free throw being shot, or the ball about to be tipped, at t: what the
// cameras go in closer on.
export const deadBallAt = (
	tl: CourtTimeline,
	t: number,
): "line" | "tip" | undefined => {
	const beat = beatAt(tl, t);
	return beat?.type === "ft" || beat?.type === "missFt"
		? "line"
		: beat?.type === "jumpBall" && t < beat.actionStart + TIP_HOLD_MS
			? "tip"
			: undefined;
};

// How much the main camera is on the ball at t (see onBall): none once the
// game is over - for the score bug, which it no longer keeps him out from
// behind (see Court3D's dodge).
export const ballWatchedAt = (tl: CourtTimeline, t: number): number =>
	onBall(t, beatAt(tl, t));

// The play-by-play line being played out at t.
const beatAt = (tl: CourtTimeline, t: number) => {
	let lo = 0;
	let hi = tl.beats.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (tl.beats[mid]!.preStart <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans >= 0 ? tl.beats[ans] : undefined;
};

// THE SLOW-MOTION REPLAY of a dunk, from courtside: on the man who put it
// in and the rim he went to - all of him, his feet near the foot of the
// picture and the iron near its top, as tight as that lets it be - not the
// ball off in a wide picture, half of it the crowd over the rim and the
// players along the bottom with their feet cut off. (Of a three, on him
// till the ball leaves his hands; then on the ball and the rim, as wide as
// both stay in it, closing in on the rim as it gets there.)
//
// A dunk's is seen from two angles, the way a broadcast cuts between its
// cameras: from the side through the run-up, and round under the rim, from
// the corner past the baseline, for the slam - him rising up the lane at
// the camera, the backboard square over him (see BASELINE_RIG).
//
// `aspect` is the picture's width over its height.
const SLAM_FROM = 650;
// UP CLOSE COSTS A PHONE MORE A FRAME than the game's camera does: only where
// the drawing is at its top step (see detail.ts: its card and its memory both
// have held there).
const closeHere = () => detailNow() === detailTop();
export const replayRig = (r: Replay | undefined): Rig =>
	r?.slam !== undefined && r.at >= r.slam - SLAM_FROM
		? BASELINE_RIG
		: REPLAY_RIG;
const REPLAY_ROOM = 5;
// The most of the picture's height (floor to iron) and width what has to
// be in it may take up, and how high over the floor the top of the rim is.
const REPLAY_FILL = 0.76;
// Where its middle goes (of 100, down the picture): his feet over the score
// bug along its foot, not behind it.
const REPLAY_MIDDLE = 46;
const IRON_Z = RIM_Z + 0.4;
const REVIEW_WIDE = 21;
export const replayAim = (
	m: Moment,
	r: Replay | undefined,
	aspect: number,
): Shot => {
	const { ball } = m;
	// (Looked at again by the officials: the ball, and whoever is at it.)
	if (r?.ball) {
		return {
			x: ball.x,
			y: Math.min(46, Math.max(4, ball.y)),
			z: 3.6,
			width: REVIEW_WIDE * Math.max(0.62, Math.min(1, aspect / 1.7)),
		};
	}
	const rim: Side = r?.rim ?? (ball.x < COURT_W / 2 ? 0 : 1);
	const rimX = rim === 0 ? 5.25 : COURT_W - 5.25;
	const him =
		r?.pid === undefined ? undefined : m.players.find((p) => p.pid === r.pid);
	// The ball, wherever it is - with whoever passes it to him, on its way
	// up to him at the rim - and him while it is his, or once he is on his
	// way in to the rim; not a shooter left behind out at the line once it
	// has gone.
	const onHim =
		him !== undefined &&
		(ball.holder === him.pid ||
			Math.hypot(him.x - ball.x, him.y - ball.y) < 4 ||
			Math.hypot(him.x - rimX, him.y - 25) < 17);
	// What has to be in the picture: the floor under each (at the foot of
	// it), and over each the rim, his head and the ball (at the top).
	const feet: Pt3[] = [
		{ x: rimX, y: 25, z: 0 },
		{ x: ball.x, y: ball.y, z: 0 },
	];
	const tops: Pt3[] = [
		{ x: rimX, y: 25, z: IRON_Z },
		{ ...ball, z: ball.z + 0.6 },
	];
	if (onHim) {
		feet.push({ x: him.x, y: him.y, z: 0 });
		tops.push({ x: him.x, y: him.y, z: him.z + 7.2 });
	}
	// A block's: the man who sent it back too, once he is on the play.
	const blocker =
		r?.also === undefined ? undefined : m.players.find((p) => p.pid === r.also);
	if (
		blocker &&
		(Math.hypot(blocker.x - ball.x, blocker.y - ball.y) < 6 ||
			(him && Math.hypot(blocker.x - him.x, blocker.y - him.y) < 6))
	) {
		feet.push({ x: blocker.x, y: blocker.y, z: 0 });
		tops.push({ x: blocker.x, y: blocker.y, z: blocker.z + 7.2 });
	}
	let lo = Infinity;
	let hi = -Infinity;
	let ys = 0;
	for (const p of feet) {
		lo = Math.min(lo, p.x);
		hi = Math.max(hi, p.x);
		ys += p.y;
	}
	const rig = replayRig(r);
	const side = rig === REPLAY_RIG;
	let x = (lo + hi) / 2;
	let y = Math.min(44, Math.max(6, ys / feet.length));
	// Never so tight that the floor and the iron can't both be in it.
	let width = Math.max(
		18,
		IRON_Z * aspect * 1.45,
		side ? hi - lo + 2 * REPLAY_ROOM : 0,
	);
	let z = 5;
	// Over, up or down until what has to be in it is in the middle of it,
	// and wider if it doesn't fit (the picture 100 high) - or, round under
	// the rim, as tight as it fits (it starts from no idea how wide that is).
	const w = aspect * 100;
	for (let i = 0; i < (side ? 4 : 6); i++) {
		const cam = makeCamera({ x, width, y, z }, w, 100, rig);
		let left = Infinity;
		let right = -Infinity;
		let top = Infinity;
		let bottom = -Infinity;
		for (const p of [...feet, ...tops]) {
			const q = project(cam, p);
			// (Room for a man's arms either side.)
			left = Math.min(left, q.x - 2 * q.k);
			right = Math.max(right, q.x + 2 * q.k);
			if (p.z === 0) {
				bottom = Math.max(bottom, q.y);
			} else {
				top = Math.min(top, q.y);
			}
		}
		const k = project(cam, { x, y, z }).k;
		// Across the picture: along the floor from the side; from the
		// corner, the way the camera's right is.
		const across = ((left + right) / 2 - w / 2) / k;
		x += across * (side ? 1 : cam.right.x);
		y += side ? 0 : across * cam.right.y;
		z -= ((top + bottom) / 2 - REPLAY_MIDDLE) / k;
		const over = Math.max(
			(right - left) / (w * REPLAY_FILL),
			(bottom - top) / (100 * REPLAY_FILL),
		);
		if (over > 1 || !side) {
			width *= over;
		}
	}
	return { x, width, y, z };
};

// A JUMPER SHOWN AGAIN, first the man himself: in close on him from the
// waist up, his face and his hands on the ball, till it has left them - and
// then a cut to the ball and the rim (see replayAim). Not one from in under
// the rim: that is all in the one picture.
const SHOOTER_LENS: Lens = { width: 13, z: 5, back: 19, high: 8.6 };
// (How long after it leaves his hands, ms; no look at him shorter than
// this; and how far off the rim he is, feet.)
const SHOOTER_HOLD = 280;
const SHOOTER_LEAST = 700;
const SHOOTER_OFF = 13;
// How much of his face there has to be to it (1: square to it, 0: his side).
const SHOOTER_SEEN = 0.2;
type ShooterLook = { until: number; pid: number; rig: Rig };
// (Each worked out once, whatever step the drawing goes to in it: no cut for
// that. Undefined: none.)
const shooters = new WeakMap<
	CourtTimeline,
	Map<number, ShooterLook | undefined>
>();
const shooterOf = (
	tl: CourtTimeline,
	r: Replay,
	pid: number,
): ShooterLook | undefined => {
	if (!closeHere() || r.slam !== undefined || r.also !== undefined) {
		return undefined;
	}
	const left = tl.ball.findLast(
		(b) =>
			b.t0 < r.to && b.kind === "fly" && "pid" in b.from && b.from.pid === pid,
	)?.t0;
	if (left === undefined || left + SHOOTER_HOLD - r.from < SHOOTER_LEAST) {
		return undefined;
	}
	const rim = { x: r.rim === 1 ? COURT_W - 5.25 : 5.25, y: 25 };
	const from = whereIs(tl, pid, left);
	const off = Math.hypot(rim.x - from.x, rim.y - from.y);
	if (off < SHOOTER_OFF) {
		return undefined;
	}
	const until = left + SHOOTER_HOLD;
	const best = cameraFor(
		tl,
		{
			t0: r.from,
			t1: until,
			at: (t) => whereIs(tl, pid, t),
			faces: [{ x: (rim.x - from.x) / off, y: (rim.y - from.y) / off }],
			care: 2.4,
			frame: SHOOTER_LENS,
		},
		[...tl.tracks.keys()].filter((o) => o !== pid && shownAt(tl, o, left)),
	);
	if (!best) {
		return undefined;
	}
	// (His back to every camera there is - a shot from across the way, the rim
	// on the far side of him: no look at him, better all of it.)
	const seen =
		((best.cam.x - from.x) * (rim.x - from.x) +
			(best.cam.y - from.y) * (rim.y - from.y)) /
		(off * Math.hypot(best.cam.x - from.x, best.cam.y - from.y));
	return seen < SHOOTER_SEEN
		? undefined
		: { until, pid, rig: { ...REPLAY_RIG, at: best.cam } };
};
export const shooterLook = (
	tl: CourtTimeline,
	m: Moment,
	r: Replay,
	narrow: boolean,
): { shot: Shot; rig: Rig } | undefined => {
	if (r.pid === undefined) {
		return undefined;
	}
	let known = shooters.get(tl);
	if (!known) {
		known = new Map();
		shooters.set(tl, known);
	}
	if (!known.has(r.from)) {
		known.set(r.from, shooterOf(tl, r, r.pid));
	}
	const look = known.get(r.from);
	const him =
		look && r.at < look.until
			? m.players.find((p) => p.pid === look.pid)
			: undefined;
	return look && him
		? {
				shot: {
					x: him.x,
					y: him.y,
					z: SHOOTER_LENS.z + (narrow ? CLOSE_NARROW_UP : 0) + him.z * 0.6,
					width: SHOOTER_LENS.width,
				},
				rig: look.rig,
			}
		: undefined;
};

// A MAN GONE IN AMONG THE PEOPLE ALONG THE FLOOR after a ball (see
// hustle.ts), or down along the near sideline: the game's own camera is up
// behind them. So, as every broadcast does, once he is there and the time is
// dead for it, a cut to a camera down on the floor, in close on him and the
// people he landed on; and then the play again, from the floor, on him from
// his last strides to where he ended up (see playback.ts). Where each stands
// is worked out as the shooter's is: nobody in the way.
const CHASE_LIVE: Lens = { width: 11.5, z: 3.1, back: 19, high: 5.4 };
const CHASE_AGAIN: Lens = { width: 17, z: 3.1, back: 26, high: 6.2 };
// Cut to once he has been there this long, and only for as long as this
// (ms).
const CHASE_CUT = 420;
const CHASE_LEAST = 1500;
// (The replay's angle this far round from square at the least, degrees: he
// comes across it, not away from it.)
const CHASE_ROUND = 30;
// (What stands down there at each end: the photographers, the basket.)
const FLOOR_ENDS: readonly Pt[] = [
	...PHOTO_ROW.map((y) => ({ x: PHOTO_BACK, y })),
	...[3, 6, 9].flatMap((x) =>
		[-1, 0, 1].map((k) => ({ x, y: COURT_H / 2 + k * STANCHION_HALF })),
	),
].flatMap(({ x, y }) => [
	{ x: -x, y },
	{ x: COURT_W + x, y },
]);
// (A squarer picture is that much taller for as wide: closer in.)
const CHASE_NARROW = 0.88;
type ChaseCams = { live?: Rig; again: Rig };
const chaseCams = new WeakMap<Chase, ChaseCams>();
const chaseCamsOf = (tl: CourtTimeline, c: Chase): ChaseCams => {
	const had = chaseCams.get(c);
	if (had) {
		return had;
	}
	// (Square to the line he went over.)
	const { x, y } = c.at;
	const over = [
		{ by: y - COURT_H, x: 0, y: -1 },
		{ by: -y, x: 0, y: 1 },
		{ by: -x, x: 1, y: 0 },
		{ by: x - COURT_W, x: -1, y: 0 },
	].reduce((a, b) => (b.by > a.by ? b : a));
	const others = [...tl.tracks.keys()].filter(
		(o) => o !== c.pid && shownAt(tl, o, c.t0),
	);
	const rigFor = (t0: number, t1: number, frame: Lens, least: number): Rig => {
		const best = cameraFor(
			tl,
			{
				t0,
				t1,
				at: (t) => whereIs(tl, c.pid, t),
				faces: [],
				care: 0,
				frame,
				steps: 5,
				floor: { x: over.x, y: over.y, least },
			},
			others,
			(t) => [...officialsAt(tl, t), ...FLOOR_ENDS],
		);
		return {
			...REPLAY_RIG,
			at: best?.cam ?? {
				x: x + over.x * frame.back,
				y: y + over.y * frame.back,
				z: frame.high,
			},
		};
	};
	const from = c.there + CHASE_CUT;
	const cams = {
		...(c.t1 - from >= CHASE_LEAST && closeHere()
			? { live: rigFor(from, c.t1, CHASE_LIVE, 0) }
			: {}),
		again: rigFor(...chaseSpan(c), CHASE_AGAIN, CHASE_ROUND),
	};
	chaseCams.set(c, cams);
	return cams;
};
const chaseShot = (
	m: Moment,
	c: Chase,
	lens: Lens,
	narrow: boolean,
): Shot | undefined => {
	const him = m.players.find((p) => p.pid === c.pid);
	return (
		him && {
			x: him.x,
			y: him.y,
			z: lens.z + (narrow ? CLOSE_NARROW_UP : 0),
			width: lens.width * (narrow ? CHASE_NARROW : 1),
		}
	);
};
// (Live: from when.)
const chaseLook = (
	tl: CourtTimeline,
	m: Moment,
	narrow: boolean,
): { shot: Shot; rig: Rig; from: number } | undefined => {
	const c = tl.chases?.find(
		(x) => m.t >= x.there + CHASE_CUT && m.t < x.t1 && chaseShown(x),
	);
	const rig = c && chaseCamsOf(tl, c).live;
	const shot = rig && chaseShot(m, c, CHASE_LIVE, narrow);
	return shot && { shot, rig, from: c.there + CHASE_CUT };
};
// (Shown again.)
export const chaseAgain = (
	tl: CourtTimeline,
	m: Moment,
	r: Replay,
	narrow: boolean,
): { shot: Shot; rig: Rig } | undefined => {
	const shot = r.chase && chaseShot(m, r.chase, CHASE_AGAIN, narrow);
	return shot && { shot, rig: chaseCamsOf(tl, r.chase!).again };
};

// WHAT THE BOARDS SHOW: a shout for the home side's big play, DEFENSE
// (blinking) while the road team has the ball in play, otherwise the team
// and the chants in turn - over a break, the team and the chants, and once
// the game is over, the team alone.
// (Its sponsors in turn with them, as a building's boards run.)
const AMBIENT: (BoardScreen | "ad")[] = [
	"name",
	"ad",
	"letsGo",
	"ad",
	"name",
	"ad",
	"noise",
	"ad",
];
// (`ad`: the sponsor whose turn it is - see arenaAds.ts AdPlan. `play`: with
// the ball in play and nothing to shout, that sponsor alone, not the team
// and the chants by turns with it.)
export const boardAt = (
	tl: CourtTimeline,
	t: number,
	ad: AdScreen = "name",
	play = false,
): BoardScreen => {
	// The starting lineups (see intro.ts): the building told to make some
	// noise in the dark, the visitors' names called over the home team's,
	// and then "LET'S GO" for each of its own.
	const intro = tl.intro;
	if (intro && t >= intro.t0 && t < intro.t1) {
		const call = callAt(intro, t);
		if (!call) {
			return t < (intro.calls[0]?.t0 ?? 0) ? "noise" : "name";
		}
		return call.team === 1 ? "letsGo" : "name";
	}
	const roar = recentFx(tl, t, ["roar"], 3200);
	if (roar?.team === 1 && roar.what) {
		return roar.what;
	}
	if (recentFx(tl, t, ["block"], 2400)?.team === 1) {
		return "block";
	}
	const beat = beatAt(tl, t);
	if (beat?.type === "gameOver") {
		// (A home win up in lights, the way the building puts it.)
		return finalHorn(tl, t)?.winner === 1 ? "win" : "name";
	}
	// The building told to keep it up into a timeout in a run.
	if (timeoutRoarAt(tl, t) > 0) {
		return "noise";
	}
	// (Nobody on defense till the ball is tipped.)
	const stopped =
		arenaShotAt(tl, t) !== undefined ||
		beat?.type === "endOfPeriod" ||
		beat?.type === "timeout" ||
		(beat?.type === "jumpBall" && t < beat.actionStart);
	if (!stopped && offenseAt(tl, t) === 0) {
		return Math.floor(t / 420) % 2 ? "defense2" : "defense";
	}
	// Crunch time with the ball: the building as loud as it gets.
	if (!stopped && tensionAt(tl, t) >= 0.5) {
		return Math.floor(t / 2600) % 2 ? "letsGo" : "noise";
	}
	const turn =
		play && !stopped
			? "ad"
			: AMBIENT[Math.floor(Math.max(0, t) / 8000) % AMBIENT.length]!;
	return turn === "ad" ? ad : turn;
};

// WHAT THE BOARDS DOWN AT THE FLOOR SHOW - the scorer's table, the lit
// panels on the baskets. As on every broadcast, the building's sponsors one
// after another by the game's clock, the ball in play or not (see
// arenaAds.ts AdPlan): the chants and DEFENSE are for the boards up over the
// crowd. Only the home side's big play is on them too, and a win.
const EVERYWHERE = new Set<BoardScreen>([
	"three",
	"dunk",
	"andOne",
	"block",
	"win",
]);
export const floorBoardAt = (
	tl: CourtTimeline,
	t: number,
	ad: AdScreen,
): BoardScreen => {
	const screen = boardAt(tl, t);
	return EVERYWHERE.has(screen) ? screen : ad;
};

// WHAT EVERY BOARD SHOWS THIS MOMENT: each its sponsor's turn on the game's
// clock (see clock.ts adTurnAt; none - no game being played -, the moment's
// own time), and the building's cues over it.
const NO_ADS: Pick<AdPlan, "turns" | "each"> = {
	turns: { table: ["name"], basket: ["name"], ribbon: ["name"] },
	each: { table: 1, basket: 1, ribbon: 1 },
};
export const boardsNow = (
	f: Pick<Frame, "tl" | "moment" | "adTurn" | "arena">,
) => {
	const { tl } = f;
	const { t } = f.moment;
	const plan = f.arena.adPlan ?? NO_ADS;
	const turn = f.adTurn ?? Math.max(0, t) / (AD_SECONDS * 1000);
	const over = adOn(plan, "ribbon", turn);
	return {
		// The board over center court: the score between its sponsors.
		main: boardAt(tl, t, over),
		ribbon: boardAt(tl, t, over, true),
		table: floorBoardAt(tl, t, adOn(plan, "table", turn)),
		basket: floorBoardAt(tl, t, adOn(plan, "basket", turn)),
	};
};

// THE LOOK ROUND THE BUILDING before the opening tip, over a break and once
// the game is over (see ArenaShot, arenaTakes.ts). Over most timeouts, in
// place of it: in close on the huddle of the side with the ball, drawing up
// what it will run (see huddleTakes.ts).
const GYM_PAN_LEAST = 3500;
// In a gym (a scrimmage in the team's own - see teamDay/gymGame.ts): no
// stands to look round, and nothing past its walls - the looks from in it.
// The whole of it from high in its corner, by its near wall and its doors,
// across to its far wall and the logo at its far end; and its far wall from
// in by the near one, the benches under it.
const GYM_CORNER: Rig = {
	back: 0,
	high: 0,
	slide: 0,
	upright: false,
	at: { x: -15, y: 70, z: 19 },
};
const GYM_WALL_RIG: Rig = { back: 21, high: 16, slide: 0.5, upright: false };
// THE GAME'S OPENING SHOT: the building, this long (ms) - the men walking out
// to the circle down on its floor - then a cut to them, their tip's own (see
// tipOff.ts).
const OPENS_MS = 1900;
export const opensOn = (
	tl: CourtTimeline,
	t: number,
	gym = false,
): "building" | "tip" | undefined => {
	const s = arenaShotAt(tl, t);
	return s?.kind !== "tip"
		? undefined
		: !gym && t < s.t0 + OPENS_MS
			? "building"
			: "tip";
};
// Its name up over it (see ArenaName.tsx): in once the picture is, and on over
// the first of the tip's own shot, long enough to read (ms).
const NAMED_MS = [150, 2900] as const;
export const arenaNamedAt = (
	tl: CourtTimeline,
	t: number,
	gym = false,
): boolean => {
	const s = arenaShotAt(tl, t);
	return (
		s?.kind === "tip" &&
		!gym &&
		t >= s.t0 + NAMED_MS[0] &&
		t < s.t0 + NAMED_MS[1]
	);
};
export const arenaAim = (
	tl: CourtTimeline,
	t: number,
	narrow: boolean,
	gym = false,
	// The building it is played in, if it is one built in Blender.
	bowl?: Bowl,
): { shot: Shot; rig: Rig } | undefined => {
	const s = arenaShotAt(tl, t);
	if (!s) {
		return undefined;
	}
	const opens = opensOn(tl, t, gym) === "building";
	// (The last, once the game is over, runs on past the end: all the way
	// through it by then, and held there.)
	const t1 = opens ? s.t0 + OPENS_MS : Math.min(s.t1, tl.end);
	const u = Math.min(1, Math.max(0, (t - s.t0) / Math.max(1, t1 - s.t0)));
	// The game's opening tip: down on the floor with them (see tipOff.ts).
	if (s.kind === "tip" && !opens) {
		const { at, shot } = tipView(tl, s, t, narrow);
		return { shot, rig: { ...REPLAY_RIG, at } };
	}
	// The officials' own (see refTakes.ts).
	const crew = crewShotOf(s);
	if (crew) {
		const word = crew === "word" ? wordAt(tl, s.t0) : undefined;
		const by = crew === "coach" ? reviewAt(tl, s.t0)?.by : undefined;
		return refTake(
			crew,
			word ?? {
				at: by === undefined ? undefined : asksAt(tl, by, t),
				side: by,
			},
			u,
			narrow || !richHere(s),
			narrow,
		);
	}
	const huddle = s.kind === "wide" ? huddleOf(tl, s.t0) : undefined;
	if (huddle !== undefined) {
		return huddleTake(
			huddle,
			unitHash(Math.round(s.t0), 41),
			u,
			narrow || !richHere(s),
		);
	}
	if (gym) {
		if (s.kind === "wide") {
			// (Across at no quicker than over GYM_PAN_LEAST.)
			const v = Math.min(1, (t - s.t0) / Math.max(GYM_PAN_LEAST, t1 - s.t0));
			return {
				shot: {
					x: 50 + 16 * Math.max(0, v),
					width: narrow ? 84 : 100,
					y: 10,
					z: 7,
				},
				rig: GYM_CORNER,
			};
		}
		return {
			shot: { x: 28 + 38 * u, width: narrow ? 56 : 70, y: -11, z: 8 },
			rig: GYM_WALL_RIG,
		};
	}
	return arenaTake(
		bowl,
		unitHash(Math.round(s.t0), 47),
		u,
		narrow ? "narrow" : richHere(s) ? "rich" : "plain",
		opens || s.t1 >= tl.end,
	);
};

// What the look round the building at t is, for the log (see runLog.ts):
// in close on a huddle, the building, or the men at the opening tip.
export const arenaKindAt = (
	tl: CourtTimeline,
	t: number,
	gym = false,
): "huddle" | "building" | "tip" | CrewShot | undefined => {
	const s = arenaShotAt(tl, t);
	return (
		s &&
		(opensOn(tl, t, gym) ??
			crewShotOf(s) ??
			(s.kind === "wide" && huddleOf(tl, s.t0) !== undefined
				? "huddle"
				: "building"))
	);
};

const crewShotOf = (s: ArenaShot): CrewShot | undefined =>
	s.kind === "coach" ||
	s.kind === "monitor" ||
	s.kind === "ruling" ||
	s.kind === "word"
		? s.kind
		: undefined;

// Whether this look has the richer cameras (see huddleTakes.ts): as it is
// when it opens, all through it.
const richLooks = new WeakMap<ArenaShot, boolean>();
const richHere = (s: ArenaShot): boolean => {
	const had = richLooks.get(s);
	if (had !== undefined) {
		return had;
	}
	const rich = closeHere();
	richLooks.set(s, rich);
	return rich;
};

// The huddle to go in close on for a look at t0, if it is one over a
// timeout: the side the ball goes back to (see the whistle that stopped
// play) - as often as not the one that called it. Between periods, the
// building.
const huddleOf = (tl: CourtTimeline, t0: number): Side | undefined => {
	const type = beatAt(tl, t0)?.type;
	if (type !== "timeout") {
		return undefined;
	}
	const stop = recentFx(tl, t0, ["whistle"], 20_000);
	return stop?.call === "stop" ? stop.team : undefined;
};

// THE STARTING LINEUPS (see intro.ts): in closer than the game's own
// picture, on each man as he is called - his bench and his team's line both
// in it - panning from one to the next. After the last man called, the
// game's own picture.
const DEFAULT_TEAM_COLORS: [string, string][] = [
	["#ffffff", "#ffffff"],
	["#ffffff", "#ffffff"],
];
export const introAim = (
	tl: CourtTimeline,
	m: Moment,
	narrow: boolean,
): { shot: Shot; rig: Rig } | undefined => {
	const intro = tl.intro;
	const first = intro?.calls[0];
	const last = intro?.calls.at(-1);
	if (!intro || !first || !last || m.t < intro.t0 || m.t >= last.t1) {
		return undefined;
	}
	const c = callAt(intro, m.t) ?? first;
	const st = m.players.find((p) => p.pid === c.pid);
	return {
		shot: {
			x: st ? st.x : rowSpot(c.team, 0).x,
			width: narrow ? 34 : 42,
			y: 4,
		},
		rig: MAIN_RIG,
	};
};

// IN CLOSE ON A MAN: the interview after the game (see the director's
// gameOver), from its own camera: the two of them from the chest up, this
// wide a slice across where they stand (feet). A squarer (phone) picture
// keeps the point it looks at higher up it (see COURT_FRAMING), so it looks
// this much higher, to keep his head in it. And before that, what goes on
// on the floor after the horn (see afterHorn.ts): each look its own camera,
// going in on it slowly the while.
const CLOSE_WIDTH = { narrow: 8, wide: 9.5 };
const CLOSE_NARROW_UP = 0.4;
const CLOSE_IN = 0.12;
// (A phone's a little wider: a squarer picture, its men the more to paint.)
const CUT_NARROW = 1.08;
// The looks after each game's horn, worked out once it has gone (the page's
// own - the game no different for them), where the drawing can take them at
// the horn (see closeHere) - anywhere else, the game's camera as ever.
// Settled once: never a cut to it or from it for a step on the way.
const looksAfter = new WeakMap<CourtTimeline, Cut[]>();
const cutAt = (tl: CourtTimeline, t: number): Cut | undefined => {
	const horn = finalHorn(tl, t);
	if (!horn) {
		return undefined;
	}
	let cuts = looksAfter.get(tl);
	if (!cuts) {
		cuts = closeHere() ? cutsAfter(tl, t - horn.since, horn.winner) : [];
		looksAfter.set(tl, cuts);
	}
	return cuts.find((c) => t >= c.t0 && t < c.t1);
};
// IN TIGHT OVER A DEAD BALL (see coverage.ts): one man from the waist up on a
// long lens, the camera with him wherever he goes, all behind him soft - from
// up beside the game's own camera, down over the wood, or from lower on that
// side, the seats across the way behind him. Of the men the look could be of,
// the first with nobody in front of him and his face to be seen.
const TIGHT_LENS: Record<"up" | "low", Lens> = {
	up: { width: 7.6, z: 4.95, back: 62, high: 27 },
	low: { width: 7.6, z: 4.95, back: 40, high: 12 },
};
// (How far round from square across the floor either goes, degrees: the low
// one to behind the baselines too, for a man going away from the others.)
const TIGHT_ROUND = { up: 60, low: 105 };
// (The baskets, as in the way from there as a man is.)
const TIGHT_BASKETS: readonly Pt[] = [-3, 4, COURT_W - 4, COURT_W + 3].map(
	(x) => ({ x, y: COURT_H / 2 }),
);
// (Up there, one time in so many.)
const TIGHT_UP = 0.45;
// (A squarer picture, a phone's: this much wider, and looking this much
// higher - see CLOSE_NARROW_UP.)
const TIGHT_NARROW = 0.92;
const TIGHT_FACE = 1.6;
// (Where everybody is, asked this many times through it.)
const TIGHT_STEPS = 4;
const TIGHT_FACES = [0.1, 0.4, 0.7, 0.95];
const TIGHT_BLOCKED = 0.9;
// (What it costs to go to the next man there is instead - who it is of is most
// of the point of it - or to the other lens.)
const TIGHT_OTHER = 1.2;
const TIGHT_OTHER_LENS = 0.35;
// (Going in on him slowly the while: this much of it.)
const TIGHT_IN = 0.05;
// He stays in the middle of it whatever he does: an operator with one man to
// follow is quicker after him than after the play.
const TIGHT_RATES = { pan: 11, across: 9 };
type TightCam = {
	pid: number;
	rig: Rig;
	lens: Lens;
	blocked: number;
	seen: number;
};
// (Where men are and face seconds before they get there is worked out for the
// first time here: done a man at a time, a frame each, before the picture
// cuts to it - see tightSoon.)
function* findTight(
	tl: CourtTimeline,
	on: Tight,
): Generator<undefined, TightCam | undefined> {
	// (Either will do if it sees him better: the one, all else the same.)
	const up = unitHash(Math.round(on.t0), 61) < TIGHT_UP;
	let best: (TightCam & { cost: number }) | undefined;
	// (Where everybody is through it, asked once. Not the officials: all of
	// their way to it would have to be worked out.)
	const times = lookedAt(on.t0, on.t1, TIGHT_STEPS);
	const there = new Map<number, { pid: number; at: Pt }[]>(
		times.map((t) => [t, []]),
	);
	for (const pid of tl.tracks.keys()) {
		if (!shownAt(tl, pid, on.t0)) {
			continue;
		}
		for (const [t, list] of there) {
			list.push({ pid, at: whereIs(tl, pid, t) });
			yield;
		}
	}
	const spots = (t: number) => there.get(t)!;
	for (const [n, pid] of on.pids.entries()) {
		const tr = tl.tracks.get(pid);
		if (!tr || !shownAt(tl, pid, on.t0)) {
			continue;
		}
		// (His face the way he has it through it, all of it together: turned
		// half way through, neither side is better than the other.)
		const face = { x: 0, y: 0 };
		for (const u of TIGHT_FACES) {
			const yaw = facingAt(tl, pid, on.t0 + (on.t1 - on.t0) * u);
			face.x += Math.cos(yaw) / TIGHT_FACES.length;
			face.y += Math.sin(yaw) / TIGHT_FACES.length;
			yield;
		}
		let clear = false;
		for (const kind of ["up", "low"] as const) {
			const lens = TIGHT_LENS[kind];
			const cam = cameraFor(
				tl,
				{
					t0: on.t0,
					t1: on.t1,
					at: (t) => spots(t).find((x) => x.pid === pid)!.at,
					faces: [face],
					care: TIGHT_FACE,
					frame: lens,
					stands: TIGHT_ROUND[kind],
					steps: TIGHT_STEPS,
				},
				[],
				(t) => [
					...TIGHT_BASKETS,
					...spots(t).flatMap((x) => (x.pid === pid ? [] : [x.at])),
				],
			);
			if (!cam) {
				continue;
			}
			const cost =
				cam.cost +
				n * TIGHT_OTHER +
				((kind === "up") === up ? 0 : TIGHT_OTHER_LENS);
			clear ||= cam.blocked < TIGHT_BLOCKED && cam.seen > 0;
			if (!best || cost < best.cost) {
				best = {
					pid,
					cost,
					lens,
					rig: { ...REPLAY_RIG, at: cam.cam },
					blocked: cam.blocked,
					seen: cam.seen,
				};
			}
		}
		if (clear) {
			break;
		}
	}
	return best;
}
type Finding = {
	by: ReturnType<typeof findTight>;
	done?: { cam: TightCam | undefined };
};
const findings = new WeakMap<Tight, Finding>();
// (`steps`: as much of it as that now - all that is left of it, not said.)
const tightCamOf = (
	tl: CourtTimeline,
	on: Tight,
	steps = Infinity,
): TightCam | undefined => {
	let f = findings.get(on);
	if (!f) {
		f = { by: findTight(tl, on) };
		findings.set(on, f);
	}
	for (let k = 0; !f.done && k < steps; k++) {
		const next = f.by.next();
		if (next.done) {
			f.done = { cam: next.value };
		}
	}
	return f.done?.cam;
};
// WHO IS IN TIGHT AT t, OR SOON: his head as close as it is to be seen wanted
// before the picture cuts to him - his alone (see gpu/heads3d.ts hold).
const TIGHT_SOON = 9000;
export const tightSoon = (tl: CourtTimeline, t: number): number | undefined => {
	const on = tl.tights?.find((x) => x.t1 > t);
	return on && on.t0 - t < TIGHT_SOON ? tightCamOf(tl, on, 1)?.pid : undefined;
};
const tightLook = (
	tl: CourtTimeline,
	m: Moment,
	narrow: boolean,
): CloseLook | undefined => {
	const on = tightAt(tl.tights, m.t);
	const cam = on && tightCamOf(tl, on);
	const him = cam && m.players.find((p) => p.pid === cam.pid);
	if (!him) {
		return undefined;
	}
	const u = (m.t - on.t0) / (on.t1 - on.t0);
	const { lens, rig } = cam;
	// (Looking to where he will be as the camera gets there: it trails what it
	// is sent after by so much - see followOn - and he would walk to the edge
	// of the picture.)
	const now = whereIs(tl, cam.pid, m.t);
	const x = whereIs(tl, cam.pid, m.t + 2000 / TIGHT_RATES.pan).x;
	const y = whereIs(tl, cam.pid, m.t + 2000 / TIGHT_RATES.across).y;
	return {
		shot: {
			x: him.x + x - now.x,
			y: him.y + y - now.y,
			z: lens.z + (narrow ? CLOSE_NARROW_UP : 0),
			width:
				lens.width * (narrow ? TIGHT_NARROW : 1) * (1 + TIGHT_IN * (0.5 - u)),
		},
		rig,
		from: on.t0,
		focus: cam.pid,
		rates: TIGHT_RATES,
	};
};
// (`from`: when this look began - another one, a cut. `focus`: whom the lens
// is on, all else soft; `rates`: how quick its operator is - see operate.)
export type CloseLook = {
	shot: Shot;
	rig: Rig;
	from: number;
	focus?: number;
	rates?: { pan: number; across: number };
};
export const closeUpAim = (
	tl: CourtTimeline,
	m: Moment,
	narrow: boolean,
): CloseLook | undefined => {
	const cut = cutAt(tl, m.t);
	if (cut) {
		// (On one man, with him as he goes.)
		const on =
			cut.pids.length === 1
				? m.players.find((p) => p.pid === cut.pids[0])
				: undefined;
		const u = (m.t - cut.t0) / (cut.t1 - cut.t0);
		return {
			shot: {
				x: on?.x ?? cut.aim.x,
				y: on?.y ?? cut.aim.y,
				z: cut.aim.z + (narrow ? CLOSE_NARROW_UP : 0),
				width:
					cut.width * (narrow ? CUT_NARROW : 1) * (1 + CLOSE_IN * (0.5 - u)),
			},
			rig: { ...REPLAY_RIG, at: cut.cam },
			from: cut.t0,
		};
	}
	const gone = chaseLook(tl, m, narrow) ?? tightLook(tl, m, narrow);
	if (gone) {
		return gone;
	}
	const c = tl.closeUps?.find((x) => m.t >= x.t0 && m.t < x.t1);
	const st = c && m.players.find((p) => p.pid === c.pid);
	if (!st) {
		return undefined;
	}
	const aim = c.aim ?? { x: st.x, y: st.y, z: 4.8 };
	return {
		shot: {
			x: aim.x,
			width: narrow ? CLOSE_WIDTH.narrow : CLOSE_WIDTH.wide,
			y: aim.y,
			z: aim.z + (narrow ? CLOSE_NARROW_UP : 0),
		},
		rig: { ...REPLAY_RIG, at: c.cam },
		from: c.t0,
	};
};

// The picture so far (the building, behind everything on the floor) drawn
// again over itself out of focus.
let behind: PicCanvas | undefined;
const softenBehind = (ctx: PicPen, px: number) => {
	const c = ctx.canvas;
	behind ??= makeCanvas();
	if (behind.width !== c.width || behind.height !== c.height) {
		behind.width = c.width;
		behind.height = c.height;
	}
	const bc = pen2d(behind);
	if (!bc) {
		return;
	}
	bc.setTransform(1, 0, 0, 1, 0, 0);
	bc.clearRect(0, 0, c.width, c.height);
	bc.drawImage(c, 0, 0);
	ctx.save();
	ctx.setTransform(1, 0, 0, 1, 0, 0);
	ctx.filter = `blur(${px}px)`;
	ctx.drawImage(behind, 0, 0);
	ctx.restore();
};

// Whether a point is on screen, for skipping work.
export const onScreen = (cam: Camera, x: number, y: number, z: number) => {
	const p = project(cam, { x, y, z });
	return p.x > -80 && p.x < cam.viewW + 80 && p.y > -80 && p.y < cam.viewH + 80;
};
