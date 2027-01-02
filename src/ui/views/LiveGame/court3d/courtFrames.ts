import { apart, apartDone } from "./apart.ts";
import { qualityHere } from "./quality.ts";
import { skippedIn } from "./coverage.ts";
import { besideHere, coarseHere } from "./here.ts";
import {
	detailCardLooking,
	detailCardReading,
	detailCardSlow,
	detailFrame,
	detailFromBottom,
	detailNow,
} from "./detail.ts";
import { picturesAgain } from "./gpu/cardSize.ts";
import { blobOf, type PicCanvas, pen2d } from "./canvases.ts";
import {
	broadcastFocus,
	CAM_HOLD,
	CAM_PAN,
	type Camera,
	courtFit,
	type Cover,
	dodgeFor,
	followOn,
	MAIN_RIG,
	makeCamera,
	operate,
	project,
	type Rig,
} from "./camera.ts";
import {
	adjust,
	adjustCard,
	CARD_KEEP_MS,
	cardScale,
	cardAway,
	cardBeat,
	cardHeld,
	cardLooking,
	fineNow,
	makeCardRes,
	makeFine,
	makeResolution,
	sizeCanvas,
	layAt,
	sizeCard,
} from "./resolution.ts";
import { frameTold, makeFrameLine } from "./frameLine.ts";
import { gameStepped, makeGameSteps } from "./gameSteps.ts";
import { FAST, lateNow, makeEvenPace, makePace } from "./pace.ts";
import { joinPoseBeat, makeShown } from "./poseBeat.ts";
import { makeScreenBeat, USUAL_BEAT_MS } from "./screenBeat.ts";
import { makeFarm } from "./farm.ts";
import { makeScratch, makeSpriteCache, releaseSprites } from "./sprite.ts";
import {
	finalStretchAt,
	formatGameClock,
	adTurnAt,
	gameClockAt,
	periodAt,
	shotClockAt,
} from "./clock.ts";
import { champLook } from "./champs.ts";
import type { CourtTimeline } from "./director.ts";
import { clipDipAt } from "./timelineBits.ts";
import { NO_BALL, shotOf } from "./draftStage.ts";
import {
	titleCam,
	titleFocus,
	titleCast,
	titleDipAt,
	titleOn,
	TITLE_AHEAD_MS,
} from "./titleStage.ts";
import { lapseCrew } from "./lapse.ts";
import { crewAt } from "./crew.ts";
import { type CrewMember, headCoach } from "./crewWho.ts";
import { meshReady } from "./meshBody.ts";
import { crowdFacesComing } from "./crowdFaces.ts";
import { pictureHeldOnHeads } from "./faces.ts";
import {
	cardAhead,
	dropGpu,
	gameAhead,
	gameShown,
	gameSized,
	shownDirect,
	fineLetGo,
	letteredAhead,
	type GpuScene,
	gpuScene,
	headsReady,
	prepGpu,
} from "./gpu/scene.ts";
import {
	focusIdle,
	focusOnto,
	focusSoften,
	focusSplit,
	focusVenue,
} from "./gpu/focus.ts";
import { drawVeil } from "./gpu/veil.ts";
import {
	type Band,
	bandDrop,
	bandIfDone,
	bandRows,
	type BandSoon,
	cutHead,
	headshotCamera,
	headshotFrame,
	portraitCamera,
	portraitFrame,
	portraitSize,
	cutPortrait,
	readBandSoon,
	SHOT_H,
	SHOT_W,
	type Target,
	targetDrop,
	targetOf,
} from "./leadInHeads.ts";
import { makeStillTaker } from "./stillTaker.ts";
import { benchOn, benchStep, benchTick } from "./gpu/bench.ts";
import {
	makeMeter,
	meterHeld,
	meterTick,
	type Missed,
	missedText,
} from "./gpu/meter.ts";
import { gpuHere, meterHere } from "./gpu/setting.ts";
import { glCounted } from "./gpu/glCount.ts";
import { buildingNow, countCard } from "./held.ts";
import { stillMaking } from "./gpu/gl.ts";
import {
	menAhead,
	menAheadFailed,
	menAheadLast,
	menMadeAhead,
} from "./gpu/men.ts";
import { betweenFrames, timeLeft } from "./betweenFrames.ts";
import { loadMover } from "./mover/load.ts";
import { moverHere } from "./mover/setting.ts";
import { emptyOld, forNext, type Next, nextBegun } from "./keepRound.ts";
import { cutComing, putByFar } from "./putBy.ts";
import { putByOnCard } from "./forCard.ts";
import { askReady, makeReady, makeWorth, type Ready } from "./makeReady.ts";
import { type Came, runAhead, type Screen } from "./far/aheadOfScreen.ts";
import { AS_BLACK } from "./far/cardWire.ts";
import { handsOffNext } from "./handsOff.ts";
import { COURT_W, type Side, withEnds, withEndsAt } from "./geometry.ts";
import { darkAndPace, dipOf, holdReady, runFrames } from "./broadcastFrames.ts";
import { spawnCourtWorker, stridesAhead, stridesIn } from "./stageCourt.ts";
import { goesOn, type Staged, stagedSpan } from "./parts.ts";
import { WARMUP_MS, warmupAim, warmupMoment } from "./pregame.ts";
import {
	courtShow,
	cutNear,
	makeWipe,
	onCursor,
	type Replay,
	replayDueAt,
	REPLAY_SPEED,
	stepPlay,
	wipeAt,
} from "./playback.ts";
import type { BugNow } from "./bugWriter.ts";
import { reviewSays } from "./reviews.ts";
import {
	keyOutAt,
	type KeySegment,
	reelOver,
	segmentAt,
	shownFor,
} from "./keyPlays.ts";
import {
	goesBy,
	livesOn,
	nextCut,
	type NextCut,
	runsOnTo,
	seenFrom,
} from "./show.ts";
import type { CourtGame, HeadsPlan, Sitting } from "./courtGame.ts";
import type { CourtLooks } from "./courtLooks.ts";
import { CONDENSED_IN_MS, CONDENSED_OUT_MS } from "./condensed.ts";
import {
	clockReelAt,
	clockPast,
	clockReelLeft,
	clockReelOn,
	stepClock,
	wholeOn,
	type ClockSegment,
} from "./clockReel.ts";
import { bodyOf } from "./poses.ts";
import { glReport } from "./cardAsked.ts";
import {
	type CameraSettings,
	FIRST_SEAT,
	type SeatPlace,
} from "./cameraSetting.ts";
import type { Bowl } from "./bowlData.ts";
import { houseSeats, nearestSeat, seatsNear } from "./seatMap.ts";
import { sitsUp } from "./sightLine.ts";
import { LAPSE_FROM } from "./between.ts";
import { ballSpot } from "./crewSense.ts";
import { CUT_JUMP, playInput, type Heard } from "./courtEnd.ts";
import type { CourtSays, End, PageSays } from "./wall.ts";
import {
	endFor,
	FOLLOW_RATES,
	followedAt,
	lensOf,
	ownShot,
	standCamera,
	seatStand,
	standOf,
} from "./cameraView.ts";
import {
	carryFaces,
	fromCut,
	inOnePicture,
	frontAhead,
	frontsFor,
	nextStepAhead,
	selvesAhead,
	offenseAt,
	ROOM_STEP,
	shownAt,
	stepOf,
	stepsRound,
	warmFaces,
	toBody,
} from "./evaluate.ts";
import { showWhole } from "./pictureSpeed.ts";
import { ballNext, officialsBy } from "./ballTrue.ts";
import {
	breakText,
	periodText,
	finalText,
	foulsAt,
	scoreBy,
	menAt,
	sumsAt,
	isBreak,
	isFinal,
	SHOT_LOW,
	shotClockText,
} from "./scoreBug.ts";
import { easedAt, makeActors } from "./acting.ts";
import { handsAt, handsMeet } from "./slaps.ts";
import type { PlayerState } from "./evaluate.ts";
import { holdOn } from "./embrace.ts";
import { handsOnTrophy } from "./trophyHands.ts";
import { makeFeelings } from "./feltNow.ts";
import { tagScale } from "./nameTag.ts";
import { makeFloorMoods } from "./mood.ts";
import { onCard } from "./authored.ts";
import { callAt, TITLE_MS } from "./intro.ts";
import { awayIn, logLine, noteCut } from "./runLog.ts";
import { LINE_Y, lineSpan } from "./handshake.ts";
import { warmupLook } from "./warmup.ts";
import type { Look } from "./dress.ts";
import {
	throughLean,
	tvFoot,
	type TvPlay,
	tvPlayAt,
	type TvOver,
	tvShot,
} from "./tvCamera.ts";
import {
	aimFor,
	arenaAim,
	arenaKindAt,
	ballWatchedAt,
	type BenchMan,
	benchStates,
	closeUpAim,
	tightSoon,
	crowdAt,
	crowdLagAt,
	cutAhead,
	drawFrame,
	type Frame,
	introAim,
	arenaNamedAt,
	opensOn,
	type Moment,
	ballAlone,
	momentAt,
	quickAhead,
	ranQuick,
	newCrowdLag,
	playAhead,
	replayAim,
	replayRig,
	chaseAgain,
	shooterLook,
	type ArenaPaint,
} from "./scene.ts";
import type { Follow } from "./follow.ts";

// THE COURT'S FRAMES: the game played on its clock and drawn, a frame at a
// time - each frame's moment worked out, the camera on it, the picture
// drawn (on the graphics card, or today's way), and what the page is to
// show and play round it said through the wall (see wall.ts). The lead-in's
// headshots taken off the card under its open.
//
// Step 4 of the phone overhaul (see wall.ts): the frames are a thing of
// their own here, no part of the page's component - what they go by handed
// to them in one place (CourtFeed), so that what makes each of those things
// can follow them off the page's thread, a piece at a time.

// How much of posing a man drawn as one no coarser picture makes quicker
// (see resolution.ts adjust): his points, skinned and set on the screen.
const MESH_FIXED = 0.6;
// In close on a man, the building behind him this far out of focus
// (picture pixels - see drawFrame).
const CLOSE_SOFT = 1.1;
// (Held black no longer than so far into it, a title's stage being made.)
const TITLE_MADE_MS = 1500;
// On the card, on a long lens (see gpu/focus.ts): how far it is spread, a
// share of the picture's width.
const FOCUS_SOFT = 0.012;
// (Behind a whole team, from across the floor: less.)
const TITLE_SOFT = 0.006;
// (A side's taken, given up if not back off the card in this long, ms.)
const HEADS_BACK_MS = 3000;
// The men made ahead meanwhile (see gpu/men.ts menAhead): so long after
// each frame of the page's (ms) - a sliver while the lead-in before it moves
// (see leadInFront.ts), more behind its doors, or under black.
const MEN_SLICE_OPEN_MS = 7;
const MEN_SLICE_MS = 40;
// (Waited on while they are still being made - no longer than this, ms,
// with nothing else holding the picture back and no step of them taken:
// past it, the first frame makes what is left of them, as it would have
// with no time ahead - a freeze, never a picture left black for good while
// the game goes on under it. Not from when the wait began: on a slow phone
// they took longer than that, and the first frame made all of them at once
// on top of everything else it sends the card - Alex's friend's iPhone 15,
// 2026-12-10, the page closed by the phone there, short of memory.)
const MEN_WAIT_MOST_MS = 6000;
// (And on the game itself, on a thread of the court's own, from as it began -
// longer while the lead-in is over it, its doors not opened before the game is
// in: a phone's comes a second behind its court - see stageCourt.ts ITS PICTURE
// BEGUN MEANWHILE.)
const GAME_COMES_MS = 700;
const GAME_COMES_COVERED_MS = 6000;
// (What stands on the card whatever the game, the next step of it so long after
// the one before - see cardSoon.)
const CARD_SOON_MS = 50;
// A court up, with no frame drawn on it this long (ms): told the log, with
// what holds it back - each time it has been this long again.
const NO_FRAME_SAY_MS = 5000;
// WHAT THE COURT IS DOING ON THIS DEVICE, in a line of a capture of the log
// (see syncDebugStore): how fine the picture is - its rows, the screen
// pixels to each of its own, and how many sizes coarser than the finest it
// has had to go - how long a frame takes to draw, whether poses are in
// finer steps, the pace, the pictures kept, and what became of the graphics
// card (see sculptGl.ts). A picture that looks blocky on somebody's phone
// can then be told from here: gone coarse, and why.
const doing: {
	rows?: number;
	art?: number;
	dpr?: number;
	coarser?: number;
	changes?: number;
	drawMs?: number;
	fine?: boolean;
	fps?: number;
	kept?: number;
} = {};
// (Said to the page as it changes - no more often than this, ms: a capture
// is of what it was doing lately.)
const DOING_SAY_MS = 1000;
// (The sides are the bug's own: visitors first.)
const noteAt = (tl: CourtTimeline, t: number): BugNow["note"] => {
	const n = reviewSays(tl, t);
	return n && { side: n.team, says: n.says };
};
export const doingText = () =>
	doing.rows === undefined
		? `court3d: not drawn yet; card ${glReport()}`
		: `court3d: rows=${doing.rows} art=${doing.art} dpr=${doing.dpr} coarser=${doing.coarser} (changes ${doing.changes}) drawMs=${doing.drawMs?.toFixed(1) ?? "-"} fine=${doing.fine} fps=${doing.fps} kept=${doing.kept}; card ${glReport()}; cores=${navigator.hardwareConcurrency ?? "?"}`;
// (The seat picked, in the building the game is in, and what he has to do to
// see from it: looked for once.)
let satIn:
	| { bowl: Bowl; place: SeatPlace; seat: number; up: number }
	| undefined;
const seatIn = (bowl: Bowl, place: SeatPlace) => {
	if (satIn?.bowl !== bowl || satIn.place !== place) {
		const seats = houseSeats(bowl);
		const upIn = (seat: number) =>
			sitsUp(bowl, (up) => seatStand(seats, seat, 1, up).seat!.seat.eye);
		let seat = nearestSeat(seats, place);
		let up = upIn(seat);
		if (up === undefined) {
			for (const other of seatsNear(seats, place)) {
				up = upIn(other);
				if (up !== undefined) {
					seat = other;
					break;
				}
			}
		}
		satIn = { bowl, place, seat, up: up ?? 0 };
	}
	return satIn;
};
// THE CAMERA AS WHOEVER IS WATCHING HAS IT (see cameraSetting.ts), this
// frame: where it stands, what it is asked to look at and how quickly it
// goes after it. (`key`: which camera it is - a change of it a cut.
// `s.ownEnd` kept up: the end it is at, for one that goes round to the
// ball's.)
const ownCameraAt = (
	moment: Moment,
	tl: CourtTimeline,
	s: {
		ownEnd: number;
		covers: Cover[];
		held: { of: string; half: number; over?: TvOver } | undefined;
		snapCam: boolean;
	},
	settings: CameraSettings,
	aspect: number,
	bowl: Bowl | undefined,
	// (The game run through: see lapse.ts, and tvCamera.ts.)
	through?: TvPlay["through"],
) => {
	const seat =
		settings.spot === "seat" && bowl
			? seatIn(bowl, settings.seat ?? FIRST_SEAT)
			: undefined;
	const stand =
		seat === undefined
			? standOf(settings)
			: seatStand(houseSeats(bowl!), seat.seat, lensOf(settings), seat.up);
	let f = followedAt(
		moment.players,
		moment.ball,
		settings.follow,
		playAhead(tl, moment.t),
		ballWatchedAt(tl, moment.t),
	);
	// (The handshake line after a college game: on the middle of it - see
	// handshake.ts.)
	const span =
		f.pid === undefined && tl.line && moment.t >= tl.line.t0
			? lineSpan(tl.line, moment.t)
			: undefined;
	if (span) {
		f = { ...f, x: (span.lo + span.hi) / 2, y: LINE_Y };
	}
	const him = f.pid !== undefined;
	if (through && !him) {
		const mid = COURT_W / 2;
		f = {
			...f,
			x: through.lands ?? mid + (f.x - mid) * throughLean(stand.width),
		};
	}
	if (stand.ends) {
		s.ownEnd = endFor(s.ownEnd, f.x);
	}
	const lens = lensOf(settings);
	// (How far in the man on the broadcast's camera is, kept from frame to
	// frame while it is the same camera and picture: see tvCamera.ts.)
	const tv = stand.tv && !him ? stand : undefined;
	const of = tv
		? `${tv.around} ${tv.back} ${tv.height} ${s.ownEnd} ${lens} ${aspect.toFixed(2)}`
		: "";
	const was = s.held?.of === of ? s.held : undefined;
	const tvPlay =
		tv &&
		tvPlayAt(moment, tl, span, through, s.snapCam ? undefined : was?.over);
	const tvAim =
		tvPlay &&
		tvShot(tvPlay, tv, s.ownEnd, lens, aspect, s.covers[0], was?.half);
	s.held =
		tvAim && !through ? { of, half: tvAim.half, over: tvPlay.over } : undefined;
	return {
		key: `${settings.spot} ${seat?.seat ?? ""} ${him ? f.pid : "play"} ${stand.ends ? s.ownEnd : 0}`,
		stand,
		shot: tvAim ?? ownShot(f, stand, lens),
		foot: tv && tvFoot(tv, lens, aspect, s.covers[0]),
		rates: him
			? FOLLOW_RATES.him
			: tv
				? FOLLOW_RATES.tv
				: seat === undefined
					? FOLLOW_RATES.play
					: FOLLOW_RATES.seat,
		hold: !him,
		him,
	};
};

// Drawing a frame in under this long (ms, smoothed), there is time for his
// poses in finer steps (see fineNow).
const FINE_ON_MS = 5;
// The most of a frame (ms) given to drawing players in poses not drawn
// before; over that, a man waits a frame for his new one (see sprite.ts).
const SPRITE_BUDGET_MS = 6;
// A jump in the moment shown this far on, or any back (see courtEnd.ts
// CUT_JUMP), is a cut (see fromCut): this many frames just after it worked
// out as just cut to.
const CUT_FRAMES = 3;
// WHAT A REEL LEAVES OUT RUN THROUGH (see between.ts, lapse.ts). The camera is
// on its way to where that ends from this near it (ms of the game), as many
// times as fast as at real speed.
const LANDS_SOON_MS = 14_000;
const LAPSE_PAN = 3;
// The clock and the score on the arena's boards painted again no more often
// than this (ms).
const LAPSE_BOARDS_MS = 100;
// This much of the game past the end of it worked out ahead with it: still
// slowing, a frame is more of the game than at real speed (ms).
const LANDS_OVER_MS = 480;
// (The game on from one step worked out ahead to the next by less than this,
// ms: further, cut to.)
const STEP_ON_MS = 1000;
// (The longest a stretch run through quick is, about, ms of the game.)
const QUICK_LONG = 300_000;
// (How many of the first of what is worked out through it go one a frame.)
const QUICK_ALONE = 14;
// (The next key play worked out ahead from this long before the jump to it,
// screen ms - see cutSoon - and, this one just cut to, not till this long
// after that: the pictures in hand made good first, and what was made ready
// for this one gone by (see keepRound.ts) - or that near the jump, whatever.
// (How often the page is told that the court hardly keeps up.)
const LOW_SAID_MS = 500;
// The reel held on black for it, if it is not worked out by then: no longer
// than this, ms - the frame cut to works out the rest.)
const CUT_FAR_MS = 8000;
const CUT_SETTLED_MS = 1000;
const CUT_AHEAD_MS = 1500;
const CUT_HOLD_MOST_MS = 1000;
// (All of it done this many frames before the cut: they are worked out up to
// two ahead of the one shown.)
const CUT_SPARE = 3;
// (Each piece of it, its turn come, done within so many.)
const TURN_FRAMES = 3;
// (Its strides waited for till this long before it, ms.)
const CUT_STRIDES_MS = 1000;
// (The strides of what comes after what is shown - see stridesSoon: this much
// of the time left between two frames at most, ms, but at least this share of
// the page's time, since their last turn - no longer ago than this, ms. Those
// of where the picture cuts to next: more, where there is the time - nothing
// else of it can be made ready before they are in (see cutSoon), and both left
// to the last second was more than a phone had time for (Alex's iPhone, 01-01).
// Those of what is shown, a jump into it before they were in: more. And the reel
// held on black for them: this much.)
const STRIDES_MS = 3;
const STRIDES_SHARE = 0.025;
const STRIDES_CUT_MS = 8;
const STRIDES_NOW_MS = 8;
const STRIDES_NOW_SHARE = 0.12;
const STRIDES_SINCE_MS = 400;
const STRIDES_HELD_MS = 30;
// (The men's names and numbers laid out before they come on: this far ahead,
// ms of the game, one of them this often - see lettersSoon.)
const LETTERS_AHEAD_MS = 15_000;
const LETTERS_EVERY_MS = 300;
// (These among those, as far apart as they go.)
const evenlyAmong = <T>(those: readonly T[], these: readonly T[]): T[] => {
	const out = [...those];
	for (const [i, x] of these.entries()) {
		out.splice(
			Math.floor(((i + 1) * those.length) / (these.length + 1)) + i,
			0,
			x,
		);
	}
	return out;
};
// (On into the next part of the game in the middle of play: from this long
// before it, screen ms - see seamSoon.)
const SEAM_AHEAD_MS = 3000;
// (Held where it is: gone on no further than this, ms of the game.)
const HELD_STILL_MS = 2;
// (Held no longer, once the reel has not asked in this long - ms.)
const CUT_HELD_ASKED_MS = 250;
// A frame worked out ahead (see tick): for the next, a frame's time on at
// the pace it is drawn (see pace.ts) - and not drawn if it comes this much
// later than that (ms).
const AHEAD_STALE_MS = 250;
// (How often the page's thread is looked in on between frames - see
// `other` in the frame loop.)
const OTHER_EVERY_MS = 4;
const OTHER_LATE_MS = 3;
// The card's first frames, drawn all the same under black (see
// Frame.warm): held black till this many in a row come in on time - no
// further apart than this (ms) - or at most this long after the first of
// them is shown (ms; it takes what it takes).
const WARM_ON_TIME = 2;
const WARM_GAP_MS = 100;
const WARM_MOST_MS = 1500;
// (How long all of it takes a phone, about: see clockReel.ts nearlyOver.)
const WARM_TAKES_MS = 3000;
// (Longer, if it is the crowd's faces - the building painted again with
// them.)
const WARM_FACES_MS = 3000;
// (And longest, if it is the arena still coming in: the building, the baskets,
// the chairs and the people in them. A game with none of it round it is no
// picture of one - and each, as it comes into the game, most of a second's
// freeze on a phone. Its files are on the device but for the first game in a
// building, and fetched while that one is built: see public/sw.js and
// bowlData.ts fetchBowlAhead. So only a poor connection ever waits this long,
// the lead-in's doors shut over it.)
const WARM_ARENA_MS = 10_000;
// (Longer still, if it is the heads of a scene that waits for them - see
// authored.ts headsFirst: made the first time they are wanted, and had by it
// from then on. A phone makes them one at a time, a moment's rest after each
// - see faces.ts HEAD_GAP_MS - so it comes up without the last of them that
// first time: how soon it is up is the first thing there.)
const WARM_HEADS_MS = 6000;
const WARM_HEADS_TOUCH_MS = 3000;
// (And only so often drawn till they are, nobody seeing any of it: the
// page's and the card's time is the heads'. Every frame of it drawn was 12
// seconds of the bus and all its men, whole, for nothing.)
const WARM_WAIT_MS = 250;
// THE PAGE'S START OVER (told the page, "settled": see stageCourt.ts START
// ORDER) - not with its picture up out of black, but once its frames come
// on time after that, this many in a row (no further apart than
// WARM_GAP_MS), with nothing still being made for it. The black held only
// so long (WARM_MOST_MS): what was still to be made then is made in the
// picture's first frames up out of it - all of the men not made yet in the
// first of them. Ben's iPhone 15, 12-18: up out of black with 44 of 47 men
// still to make, the game's staging begun that very moment beside them, and
// the page let go of by the phone a second later.
const SETTLED_ON_TIME = 3;

// The picture's place in the frame of the court's clock (see playback.ts
// PlayClock) and the camera's: all of it the court's own, kept from frame
// to frame.
export const makePlay = (paused: boolean, skips: number) => ({
	t: 0,
	camX: COURT_W / 2,
	camW: 60,
	// (How fast the camera is panning and zooming, feet a second.)
	camVX: 0,
	camVW: 0,
	// Off the floor's own framing (a replay): how far across the floor
	// it looks and how high, and how fast those are moving.
	camY: 25,
	camZ: 2,
	camVY: 0,
	camVZ: 0,
	// (Where it was asked to look last frame: see followOn.)
	aimX: undefined as number | undefined,
	aimW: undefined as number | undefined,
	aimY: undefined as number | undefined,
	aimZ: undefined as number | undefined,
	snapCam: true,
	// The camera as whoever is watching has it (see cameraView.ts), when
	// it is not the broadcast's on the play: which it was last frame
	// (cut to a new one), and the end of the floor it is at, for one
	// that goes round to the ball's.
	ownKey: undefined as string | undefined,
	ownEnd: 1,
	// Panned clear of the score bug (see dodgeFor): by how much (feet),
	// which way last, its box (measured now and then), and the man with
	// the ball last and when (game ms).
	dodge: 0,
	dodgeV: 0,
	dodgeAim: 0,
	dodgeSide: 0,
	covers: [] as Cover[],
	held: undefined as { of: string; half: number; over?: TvOver } | undefined,
	coversAt: -Infinity,
	heldBy: undefined as number | undefined,
	heldAt: -Infinity,
	last: undefined as number | undefined,
	readyFor: -1,
	stepping: false,
	// Key plays: the cursor the page is catching up to (-1 none), and when
	// the picture last came up out of black onto the next one (ms) - and
	// since when it has been held for the next part of the game.
	jumpTo: -1,
	keyDip: -Infinity,
	keyHold: -Infinity,
	keyWaitFrom: undefined as number | undefined,
	// On the league's clock (see clockReel.ts): the stretch of its reel the
	// picture is on, and the last of the game itself it was on (timeline ms).
	clockAt: undefined as number | undefined,
	gameT: undefined as number | undefined,
	// When the picture last went as good as black (a dip at a cut, into
	// or out of a replay, onto the next key play), and the moment drawn
	// last frame (timeline ms) - for how slowly poses come round.
	darkFrom: -Infinity,
	drawnAt: undefined as number | undefined,
	// The game moment worked out last frame, and for how many frames more
	// it is worked out as just cut to (see fromCut).
	evalAt: -Infinity,
	cutLeft: 0,
	// The timeline last drawn (the warm-ups' or the game's).
	shown: undefined as CourtTimeline | undefined,
	prevCursor: -1,
	life: 0,
	prevPaused: paused,
	prevSkips: skips,
	// Following another device's sim: where its court is estimated to be
	// (see follow.ts).
	lead: 0,
	// When playing along last cut back (see alignTo), and whether it has
	// given up on that for stepping line by line.
	slips: undefined as number[] | undefined,
	lost: false,
	// How much of the show has been played (ms): the game played through
	// at its own pace, and the replays, but none of what is cut past. Two
	// devices playing the same game the same way agree on it, so it is
	// how one plays along with the other (see follow.ts).
	w: 0,
	pace: 1,
	paceAt: -1,
	// Which of its cameras the replay showing is seen from (see
	// replayRig): a cut to the other is straight there, through a flash
	// (when it went off, and when it was last held).
	replayRig: undefined as Rig | undefined,
	flashAt: -Infinity,
	flashHold: -Infinity,
	// The dunk replay showing now, and the next dunk that would get one.
	replay: undefined as Replay | undefined,
	nextReplay: 0,
	replayDue: undefined as number | undefined,
	// The wipe into a replay and out of it, and whose play it is.
	wipe: makeWipe(),
	wipeSide: 1 as Side,
	// The starting lineups: the man being called (his place in the
	// order, -1 none), and whether they are on.
	introCall: -1,
	introOn: false,
	introTitle: false,
	// In close on a man, since when (see closeUpAim).
	closeOn: undefined as number | undefined,
	// A scene of its own (see authored.ts): the run of it showing, and
	// whether it has got to its end.
	authoredRun: undefined as number | undefined,
	authoredOver: false,
	actors: makeActors(),
	feelings: makeFeelings(),
	// (When the page was last told it hardly keeps up.)
	lowAt: -Infinity,
	// Run through too fast for anybody to be made out: see lapse.ts.
	lapse: false,
	// (And from as it was gone on into: see runsOnTo.)
	ranOn: false,
	// (How each on the floor feels: see mood.ts.)
	floorMoods: makeFloorMoods(),
	// No period on: the final horn gone, or between two (see isFinal,
	// isBreak).
	ended: false,
	// The last two minutes or overtime (see finalStretchAt).
	late: false,
	// (The game stood still for its next part: see CourtSays's `waits`.)
	waits: false,
	// The opening tip, not won yet: on the building, or on them (see
	// scene.ts opensOn) - and whether the building's name is up.
	opens: undefined as "building" | "tip" | undefined,
	named: false,
	// The crowd a moment ago, and before that: each fan at his own pace
	// (see crowdLagAt).
	crowdLag: newCrowdLag(),
});
export type Play = ReturnType<typeof makePlay>;

// The building's pictures, as painted for the game (see Court3D's
// paintBuilding): the floor and the floor round it apart, each in its own
// time.
export type Painted = {
	crowd: ArenaPaint["crowd"];
	courtside: ArenaPaint["courtside"];
	scorersTable: ArenaPaint["table"];
	stanchion: ArenaPaint["stanchion"];
	basketPrint: ArenaPaint["basketPrint"];
	basketPads: ArenaPaint["basketPads"];
	adPlan: ArenaPaint["adPlan"];
	boards: ArenaPaint["boards"];
	jumbotron: ArenaPaint["jumbotron"];
	rafters: ArenaPaint["rafters"];
	banners: ArenaPaint["banners"];
	tableTop: ArenaPaint["tableTop"];
	tableFront: ArenaPaint["tableFront"];
	bench0: PicCanvas;
	bench1: PicCanvas;
	benchColors: ArenaPaint["benchColors"];
	chairCrest?: ArenaPaint["chairCrest"];
	bowl: ArenaPaint["bowl"];
};

// (A side's being taken: over black, then over white the frame after,
// each read back once the card is through with it - never waited for
// there and then, the page's thread stood still till the card had drawn
// all it was sent.)
type HeadsTaking = {
	plan: HeadsPlan;
	gl: WebGL2RenderingContext;
	card: GpuScene;
	side: Side;
	pids: number[];
	// (A star's, for his card - see leadInHeads.ts portraitFrame.)
	portrait?: true;
	frame: Frame;
	target: Target;
	cam: Camera;
	rows: { y0: number; y1: number };
	// (Over black and over white: how many drawn, each on its
	// way back, each back.)
	taken: number;
	soon: (BandSoon | undefined)[];
	bands: (Band | undefined)[];
	from: number;
};

type Ref<T> = { current: T };

// WHAT THE FRAMES GO BY, each read as it is when a frame wants it: the
// court's end of the wall and what it has heard, its clock, the game as
// the court has it (see courtGame.ts), the pictures to draw on, how each
// man looks, the building, and the faces and heads come in. (What of it
// is the page's component's still - see Court3D.tsx: what still crosses
// from the page.)
export type CourtFeed = {
	court: End<CourtSays, PageSays>;
	heard: Heard;
	play: Ref<Play>;
	game: CourtGame;
	follow: Ref<Follow>;
	// Today's picture, and the card's.
	canvas: Ref<PicCanvas | null>;
	gpuCanvas: Ref<PicCanvas | null>;
	// (Where the picture is, as it is first drawn - see resolution.ts.)
	place: Ref<string>;
	// How the game looks: the men, the crew, the building (see
	// courtLooks.ts).
	looks: CourtLooks;
	// Off the page (see courtThread.ts): the graphics card a must, the
	// page's own court in its place without one.
	cardOnly?: boolean;
	// And its card on the page's thread still (see far/farCard.ts): each
	// frame worked out ahead of the screen, and handed over (`send`) to be
	// seen at `at`.
	ahead?: {
		screen: Screen;
		send: (at?: number, gap?: number) => void;
	};
};

// THE FRAMES, run till they are stopped (the function handed back).
export const runCourtFrames = (f: CourtFeed): (() => void) => {
	const {
		court,
		heard,
		play,
		game,
		follow: alongWith,
		canvas: canvasRef,
		gpuCanvas: gpuRef,
		place: placeRef,
		looks: lk,
	} = f;
	// THE LEAD-IN'S HEADSHOTS, a side at a time, each once all its men's 3D
	// heads are in - drawn into a picture of their own on the card, never
	// seen, before the first starters' bar is up. A man with a photo keeps
	// it.
	// (A side's being taken: over black, then over white the frame after,
	// each read back once the card is through with it - never waited for
	// there and then, the page's thread stood still till the card had drawn
	// all it was sent.)
	let headsTaking: HeadsTaking | undefined;
	const takingDrop = () => {
		const tk = headsTaking;
		if (!tk) {
			return;
		}
		headsTaking = undefined;
		for (const b of tk.soon) {
			if (b) {
				bandDrop(tk.gl, b);
			}
		}
		targetDrop(tk.gl, tk.target);
		tk.card.readyShot = undefined;
	};
	// (Who of a sitting there is to take: a man with a photo keeps it on the
	// bars; a star stands on his card as he is in the game.)
	const sat = (s: Sitting) =>
		s.portrait ? s.pids : s.pids.filter((pid) => !lk.faces.get(pid)?.imgURL);
	const shootHeads = (card: GpuScene, frame: Frame, now: number) => {
		const plan = game.headsPlan;
		const tk = headsTaking;
		if (tk) {
			if (tk.plan !== plan || tk.card !== card) {
				takingDrop();
				return;
			}
			takeHeads(tk, now);
			return;
		}
		if (!plan || now - plan.at < 250) {
			return;
		}
		// (The first sitting still to be had with all its men there: each
		// with all his head's close-up parts on the card.)
		const sitting = plan.sittings.find((s) => {
			if (s.done || game.leadInAt > s.until) {
				return false;
			}
			const men = sat(s);
			return (
				men.every(
					(pid) => lk.faces.has(pid) && lk.heads.get(pid)?.sprite?.deep,
				) &&
				headsReady(
					card,
					men.flatMap((pid) => lk.heads.get(pid)?.sprite?.deep ?? []),
				)
			);
		});
		if (!sitting) {
			return;
		}
		plan.at = now;
		sitting.done = true;
		const pids = sat(sitting);
		if (pids.length === 0) {
			return;
		}
		const { gl } = card;
		// (A star's as big as the picture it is to stand in.)
		const [w, h] = sitting.portrait
			? portraitSize(frame.cam.viewH)
			: [SHOT_W, SHOT_H];
		const target = targetOf(gl, w, h);
		if (!target) {
			return;
		}
		const cam = sitting.portrait
			? portraitCamera(w, h, lk.bodies.get(pids[0]!)?.H)
			: headshotCamera(w, h);
		headsTaking = {
			plan,
			gl,
			card,
			side: sitting.side,
			pids,
			...(sitting.portrait ? { portrait: true } : {}),
			frame,
			target,
			cam,
			rows: sitting.portrait ? { y0: 0, y1: h } : bandRows(cam, target),
			taken: 0,
			soon: [],
			bands: [],
			from: now,
		};
		takeHeads(headsTaking, now);
	};
	// (One step of a side's headshots a frame: see headsTaking.)
	const takeHeads = (tk: HeadsTaking, now: number) => {
		const { gl, card, target, rows, pids, plan, cam } = tk;
		if (tk.taken < 2) {
			const white = tk.taken === 1;
			try {
				card.target = target.fb;
				card.targetFor = "headshots";
				gl.bindFramebuffer(gl.FRAMEBUFFER, target.fb);
				const drawn = prepGpu(
					card,
					tk.portrait
						? portraitFrame(tk.frame, pids[0]!, tk.side, cam, white)
						: headshotFrame(tk.frame, pids, tk.side, cam, white),
					target.w,
					target.h,
				)();
				const soon = drawn ? readBandSoon(gl, target, rows) : undefined;
				if (soon) {
					tk.soon[tk.taken] = soon;
					tk.taken += 1;
				} else {
					takingDrop();
				}
			} catch (error) {
				logLine(`lead-in headshots failed: ${String(error)}`);
				takingDrop();
			} finally {
				card.target = undefined;
				card.targetFor = undefined;
				gl.bindFramebuffer(gl.FRAMEBUFFER, null);
			}
			return;
		}
		for (const k of [0, 1]) {
			const soon = tk.soon[k];
			if (soon && !tk.bands[k]) {
				const band = bandIfDone(gl, soon);
				if (band) {
					tk.bands[k] = band;
					tk.soon[k] = undefined;
				}
			}
		}
		const [black, white] = tk.bands;
		if (!black || !white) {
			// (Never back: none taken - the bars' own pictures instead.)
			if (now - tk.from > HEADS_BACK_MS) {
				logLine("lead-in headshots never came back off the card");
				takingDrop();
			}
			return;
		}
		takingDrop();
		// (Each man cut out and his picture made a frame apart, after: the
		// page's thread not held up all at once.)
		pids.forEach((pid, i) => {
			setTimeout(
				() => {
					const cv = tk.portrait
						? cutPortrait(black, white)
						: cutHead(
								black,
								white,
								cam,
								i,
								pids.length,
								lk.bodies.get(pid)?.headR,
							);
					void (cv ? blobOf(cv) : Promise.resolve(null)).then((blob) => {
						if (!blob || game.headsPlan !== plan) {
							return;
						}
						court.say({
							k: "headshot",
							n: plan.n,
							pid,
							blob,
							...(tk.portrait ? { portrait: true } : {}),
						});
					});
				},
				20 * (i + 1),
			);
		});
	};

	// The picture is drawn small - pixel art - and the page blows it up
	// without smoothing (see the canvas's style).
	const scratch = makeScratch();
	// All of it on the graphics card instead, if this device is to (see
	// gpu/setting.ts) and has one - and the frame rate over it.
	const drawn = gpuHere();
	let gpu = drawn && gpuRef.current ? gpuScene(gpuRef.current) : undefined;
	// (What the court says, said through its end of the wall.)
	const say = court.say;
	if (gpu && heard.controls.noCardWait) {
		gpu.waits = false;
	}
	const gpuMade = gpu;
	// (The building as one picture, on a device that only has it so.)
	const stills = gpu && makeStillTaker(gpu, lk);
	// (Off the page, handed back to the page's own court: said once, and
	// nothing more drawn here.)
	const cardOnly = !!f.cardOnly;
	let handedBack = false;
	const handBack = (why: string) => {
		if (!handedBack) {
			handedBack = true;
			logLine(`the court can't go on off the page (${why}): the page's court`);
			say({ k: "fail", why });
		}
	};
	if (drawn && !gpu) {
		if (f.cardOnly) {
			logLine("no graphics card fit to draw on here: the page's court");
			say({ k: "fail", why: "no card" });
			return () => {};
		}
		logLine("no graphics card fit to draw on: today's drawing");
	}
	// Its first frames drawn all the same under black, unseen (see
	// Frame.warm): all it is to draw made ready on it - its programs, the
	// pictures sent it - before any of it is seen. A moment more of black
	// in place of a freeze as the picture comes up out of it. (When the
	// first of them was asked for and done with, when the last was shown,
	// how many in a row since on time.)
	const begunAt = performance.now();
	// (`on`: how long it went on each of what it waited for, ms - told once
	// it is over.)
	let warming:
		| {
				from?: number;
				first?: number;
				at?: number;
				onTime: number;
				on: Map<string, number>;
		  }
		| undefined = gpu ? { onTime: 0, on: new Map() } : undefined;
	// (The lead-in before the arena still moving over them, and held up by them:
	// the page shows them itself - see tick.)
	const frontMoving = () => {
		const { cover } = heard.controls;
		return (
			(cover === "moving" || cover === "shutting") && !f.ahead?.screen.apart
		);
	};
	// (Their heads' pictures first meanwhile: see faces.ts.)
	const headsLet = pictureHeldOnHeads(() => !!warming && !frontMoving());
	// (The men made ahead in the page's spare moments, just after each
	// of its frames: a sliver of each while the lead-in moves - no more than
	// the time left before its next frame (see betweenFrames.ts) - more
	// with nothing moving: the picture held on them then,
	// their turn first.)
	const menTurns = betweenFrames(1, () => !frontMoving());
	// (This court's spare moments asked only while it is up: see menAhead.)
	const menUntil = new AbortController();
	const menIdle = (work: (left: () => number) => void) => {
		menTurns(() => {
			const from = performance.now();
			const moving = frontMoving();
			const ms = moving ? MEN_SLICE_OPEN_MS : MEN_SLICE_MS;
			work(() => {
				const left = ms - (performance.now() - from);
				return moving ? Math.min(left, timeLeft()) : left;
			});
		});
	};
	// (Waiting on the men made ahead since - see tick - and whether
	// given up on.)
	let menWaitFrom: number | undefined;
	let menWaited = false;
	let menAsked = false;
	// The last frame drawn, and when the log was last told none was
	// (see heldBack).
	let frameAt = performance.now();
	let heldSaidAt = -Infinity;
	const heldBack = (now: number, why: string) => {
		if (
			!heard.seen.hidden &&
			now - frameAt >= NO_FRAME_SAY_MS &&
			now - heldSaidAt >= NO_FRAME_SAY_MS
		) {
			heldSaidAt = now;
			logLine(
				`no frame drawn for ${((now - frameAt) / 1000).toFixed(0)} s: ${why}`,
			);
		}
	};
	// (Its picture up out of black, told the page: see onShown.)
	let saidShown = false;
	// (A clip's play itself seen: its first picture up, out of black.)
	let clipSeen = false;
	// (Then settled, told the page: see SETTLED_ON_TIME.)
	let saidSettled = false;
	let upAt = 0;
	let settledAt: number | undefined;
	let settledOnTime = 0;
	// (Since when the players' heads with depth have waited for a cut.)
	// (The stage a title is presented on last drawn, and whether any of it
	// was made ready yet.)
	let stageFor: unknown;
	let stageSeen = false;
	// (The building's photographers there are.)
	const pressHere = () =>
		lk.crew.flatMap((m) => (m.role === "photo" ? [m.pid] : []));
	// What is still being made for the picture - a program, the men (their
	// first frame on the card each, a few at a time under black: see
	// gpu/scene.ts), their heads, their faces still to come in - if
	// anything.
	const makingNow = (): string | undefined =>
		gpu && stillMaking(gpu.gl)
			? "programs"
			: gpu && gpu.behind > 0
				? "men"
				: lk.headsDue > 0 || lk.facesDue > 0
					? "heads"
					: undefined;
	const meter = meterHere() ? makeMeter() : undefined;
	// (With it, the calls to the card counted - see gpu/glCount.ts.)
	const glCount = meter && gpu ? glCounted(gpu.gl) : undefined;
	// (What it keeps on the card, for the count of what the 3D holds - see
	// held.ts.)
	const uncounted = glCount && countCard(glCount.held);
	if (gpu && meter) {
		gpu.logged = true;
	}
	// (Its picture's size there, and the canvas it is shown on, how big it is
	// laid on the page - see showOn.)
	const sheet = { width: 0, height: 0 };
	const gpuLaid = { w: 0, h: 0 };
	let shownOn: { canvas: PicCanvas; w: number; h: number } | undefined;
	// THE CANVAS THE GAME IS SHOWN ON, drawn on the card: the card's own, or -
	// others drawn on it too - today's, its picture copied there each frame
	// (see gpu/scene.ts shownDirect). Made ready as its frame is drawn:
	// another game may have come up on the card, or left it, since that was
	// worked out.
	const showOn = (
		card: GpuScene,
		canvas: PicCanvas,
		size: { w: number; h: number },
		fw: number,
		fh: number,
	): PicCanvas | undefined => {
		const gpuCanvas = gpuRef.current;
		const direct = shownDirect(card, gpuCanvas);
		gameSized(card, fw, fh);
		if (heard.cardSaid !== direct) {
			heard.cardSaid = direct;
			say({ k: "card", on: direct });
		}
		const on = direct ? gpuCanvas! : canvas;
		if (
			shownOn?.canvas !== on ||
			shownOn.w !== size.w ||
			shownOn.h !== size.h
		) {
			shownOn = { canvas: on, w: size.w, h: size.h };
			layAt(on, size.w, size.h, direct ? layCard : layToday);
			smoothly(canvas, !direct);
			if (direct) {
				// (Out of sight under it: none of its pixels kept.)
				canvas.width = 1;
				canvas.height = 1;
			}
			// (Laid afresh, if today's drawing is wanted again.)
			laid.w = 0;
			laid.h = 0;
		}
		if (direct) {
			return undefined;
		}
		if (canvas.width !== fw || canvas.height !== fh) {
			canvas.width = fw;
			canvas.height = fh;
		}
		return canvas;
	};
	// Hands off the page's own thread to make new pictures on, where the
	// device has them (see farm.ts).
	const farm =
		gpu ||
		typeof Worker === "undefined" ||
		typeof OffscreenCanvas === "undefined"
			? undefined
			: makeFarm(
					spawnCourtWorker,
					// (Two on a phone of four cores or more: a man drawn as one
					// takes a few times as long to pose as the court's own.)
					(navigator.hardwareConcurrency || 2) >= 4 ? 2 : 1,
				);
	let sprites = makeSpriteCache();
	sprites.budget = SPRITE_BUDGET_MS;
	sprites.farm = farm;
	// When finer poses were last taken up, and last given up for want of
	// time.
	const fine = makeFine();
	// How fine the picture is: as fine as this device can draw it - on the
	// card, as fine as the screen where it can (see sizeCard).
	const res = makeResolution(performance.now() + 1500);
	const touch = coarseHere();
	const cardRes = makeCardRes(
		performance.now() + 1500,
		placeRef.current,
		touch,
	);
	// (A game begun: from the bottom step of detail - see detail.ts.)
	const detailDone = detailFromBottom();
	// (When the card's last frame was shown, and when it was last timed
	// over a whole frame - see adjustCard.)
	let cardShownAt: number | undefined;
	let wholeSeen = -Infinity;
	// (When the last frame was shown, paused or not.)
	// (Men who move by themselves: see mover/men.ts.)
	if (moverHere()) {
		loadMover().catch(() => undefined);
	}
	let lastShownAt: number | undefined;
	const smoothly = (canvas: PicCanvas, on: boolean) => {
		if ("style" in canvas) {
			canvas.style.imageRendering = on ? "auto" : "pixelated";
		}
	};
	// How often everybody in it is worked out, and shown between (see
	// poseBeat.ts).
	const poses = joinPoseBeat(touch);
	const shown = makeShown<ReturnType<typeof crewAt>>();
	let shownTl: Staged | undefined;
	// (As last shown - and where the reel was held on black as it went on into
	// the next part of the game: see its cutLeft.)
	let lastShown: ReturnType<typeof shown.show> | undefined;
	let heldAt: number | undefined;
	// How often it is drawn (see pace.ts) - and whether this frame says
	// anything about how fast the device draws (not held back, paused).
	const pacing = besideHere()
		? makeEvenPace(performance.now() + 1500, qualityHere().fps)
		: makePace(performance.now() + 1500, touch, qualityHere().fps);
	const frameMs = () => 1000 / pacing.fps;
	let paceTold: number = pacing.fps;
	const screen = f.ahead?.screen;
	const beat = screen?.beat ?? makeScreenBeat();
	// (Drawn on the card, a test: at 60 whatever, for the readout to say
	// whether it keeps up.)
	pacing.fixed = gpu !== undefined && !pacing.even;
	// The size the canvas is laid on the page at (CSS px) - by the page as
	// it is told, a picture drawn off it.
	const laid = { w: 0, h: 0 };
	const layCard = (w: number, h: number) => {
		say({ k: "laid", card: true, w, h });
	};
	const layToday = (w: number, h: number) => {
		say({ k: "laid", card: false, w, h });
	};
	// (The camera the last picture was drawn from: the sound heard from
	// it - see sound/score.ts.)
	let soundCam: Camera | undefined;
	// (The frame rate over the picture, said as it changes.)
	const sayFps = (text: string) => {
		if (text !== heard.fpsSaid) {
			heard.fpsSaid = text;
			say({ k: "fps", text });
		}
	};
	// (Worked out between frames as in one: the benches and baskets as they are
	// at that moment of the game - see geometry.ts.)
	const endsAt =
		(tl: CourtTimeline, t: number, piece: () => void) => (): void => {
			withEndsAt(tl, t, piece);
		};
	const lookOf = (pid: number) => lk.looks.get(pid)!;
	const bodyOfPid = (pid: number) => lk.bodies.get(pid) ?? bodyOf();
	// THE NEXT STEP WORKED OUT AHEAD (see evaluate.ts THE FRONT, nextStepAhead):
	// once a step, a few men a piece between frames.
	// (`t`: the moment last worked out, up to two frames ahead of the one
	// shown - the next step wanted that much sooner. All of it done by the
	// time they are there, a share of it each frame: `perFrame` of the game to
	// a frame, as it goes now.)
	// (Those of the front asked for once each, and done however late: the
	// frames go on needing them for a while after. The rest let go of, if the
	// frames get there first.)
	const stepTurns = betweenFrames(undefined, undefined, inOnePicture);
	let workedTo = 0;
	let perFrame = 1000 / 60;
	let shownLast = 0;
	let stepFor: { tl: CourtTimeline; g: number; asked: Set<number> } | undefined;
	const stepSoon = (
		tl: CourtTimeline,
		shown: number,
		t: number,
		// (Just cut to: see fromCut.)
		cold: boolean,
	) => {
		const went = shown - shownLast;
		shownLast = shown;
		if (went > 0 && went < 2 * ROOM_STEP) {
			perFrame += (went - perFrame) * 0.2;
		}
		const g = stepOf(t);
		const was = stepFor;
		if (was?.tl === tl && was.g === g) {
			return;
		}
		// (On from the last, or somewhere else: cut to, or another game.)
		const on = was?.tl === tl && g > was.g && g - was.g < STEP_ON_MS;
		const asked = on ? was.asked : new Set<number>();
		const wanted = { tl, g, asked };
		stepFor = wanted;
		const ask = (
			pieces: (() => void)[],
			within: number,
			still: () => boolean,
		) => {
			for (const one of pieces) {
				const piece = endsAt(tl, t, one);
				stepTurns(cold ? () => fromCut(piece) : piece, still, within);
			}
		};
		const men = game.roster
			.filter((r) => shownAt(tl, r.pid, t))
			.map((r) => r.pid);
		ask(
			[
				// (How far each man's hands are drawn back off the men near him -
				// see handsOff.ts - and then all the rest of him.)
				...handsOffNext(tl, men, t, bodyOfPid),
				...nextStepAhead(tl, men, t),
				...ballNext(tl, t, bodyOfPid),
			],
			Math.floor((g + ROOM_STEP - t) / perFrame),
			() => stepFor === wanted,
		);
		// (Those who move by themselves, a second or two ahead: see mover/men.ts.)
		ask(
			cold ? fromCut(() => selvesAhead(tl, men, t)) : selvesAhead(tl, men, t),
			Math.ceil(ROOM_STEP / perFrame),
			() => stepFor === wanted,
		);
		// (Well on past what those read: over as many frames as a step has.)
		for (const h of frontsFor(tl, t)) {
			if (!asked.has(h)) {
				asked.add(h);
				ask(
					frontAhead(tl, h),
					Math.ceil(ROOM_STEP / perFrame),
					() => stepFor?.asked === asked,
				);
			}
		}
	};
	// (And out of a stretch run through quick - see scene.ts quickAhead: over the
	// frames till then.)
	let quickFor: { tl: CourtTimeline; from: number } | undefined;
	const quickSoon = (tl: CourtTimeline, t: number, base: number) => {
		if (
			quickFor?.tl === tl &&
			t < quickFor.from &&
			t > quickFor.from - QUICK_LONG
		) {
			return;
		}
		const on = quickAhead(tl, t, base, game.roster, bodyOfPid);
		const wanted = on && { tl, from: on.from };
		quickFor = wanted;
		if (!on) {
			return;
		}
		const within = Math.floor(on.in / frameMs()) - 1;
		const still = () => quickFor === wanted;
		// (The first of them the most work by far, with nothing there before
		// them: one a frame. Then the rest.)
		const pieces = on.pieces().map((piece) => endsAt(tl, on.from, piece));
		const alone = Math.min(QUICK_ALONE, pieces.length, within >> 1);
		const rest = () => {
			for (const piece of pieces.slice(alone)) {
				stepTurns(piece, still, within - alone);
			}
		};
		for (const [i, piece] of pieces.slice(0, alone).entries()) {
			const last = i === alone - 1;
			stepTurns(
				() => {
					piece();
					if (last) {
						rest();
					}
				},
				still,
				i + 1,
			);
		}
		if (alone === 0) {
			rest();
		}
	};
	// Those working the game as last seen, for running through what a reel leaves
	// out (see lapse.ts) - and how much of the show had been played then.
	let lapseWorks: ReturnType<typeof crewAt> | undefined;
	let lapseW = 0;
	let boards = { at: -Infinity, clock: "", shot: "" };
	let refsOf: { crew: readonly CrewMember[]; pids: Set<number> } | undefined;
	const refPids = () => {
		if (refsOf?.crew !== lk.crew) {
			refsOf = {
				crew: lk.crew,
				pids: new Set(
					lk.crew.filter((m) => m.role === "ref").map((m) => m.pid),
				),
			};
		}
		return refsOf!.pids;
	};
	// WHERE THE PICTURE CUTS TO NEXT WORKED OUT AHEAD (see scene.ts cutAhead,
	// show.ts nextCut) - the next of the key plays, a play shown again and back
	// from it, on past what is not seen of a dead ball: everybody there a piece
	// at a time between the frames before it (see betweenFrames.ts), from near
	// the start of the play shown till the cut (see makeReady.ts).
	// Not all of a key play by the end of the one
	// before (no time for it - the play cut to known only as it came, in
	// the next part of the game): the reel held on black there till it is
	// (see show.ts cutWait), its pieces first between frames meanwhile -
	// up to CUT_HOLD_MOST_MS, then the frame cut to works out the rest.
	// (A condensed game cuts every few seconds: each of those frames, all
	// of it at once, was tens of milliseconds - a frame or more dropped.
	// And a cut into a part of the game just in, a frame of a tenth of a
	// second, the cut not worked out at all - Alex's iPhone, 12-15.)
	let cutFor: ({ tl: CourtTimeline; t: number } & Ready) | undefined;
	// (How long the pieces of one take, learned as they go: see makeReady.ts.
	// And how long since the picture last cut, ms.)
	const worth = makeWorth();
	let nextPlay: Next | undefined;
	let sinceCut = 0;
	let cutAt = -Infinity;
	// (The play the reel is held on black for, since when, and when it last
	// asked - see cutReady: its pieces first between frames while it is.)
	let cutHeld: { t: number; from: number; at: number } | undefined;
	const heldNow = (now: number) =>
		!!cutHeld && now - cutHeld.at < CUT_HELD_ASKED_MS;
	const cutTurns = betweenFrames(undefined, () => heldNow(performance.now()));
	// (An even share of it every frame till then, time for it or not, as every
	// man's next step has - see betweenFrames.ts: left to the time there was
	// over, a phone building the rest of the game beside the picture had none,
	// and next to nothing of it was done by the cut. That one frame did it all:
	// up to 0.7 s - Alex's iPhone, 12-24, at most cuts of a live game. How many
	// frames there are is counted again each of them, as long as they take now:
	// `everyMs`.)
	let cutIn = Infinity;
	let everyMs = 1000 / 60;
	const framesIn = (ms: number) =>
		Math.max(1, Math.floor(ms / Math.max(everyMs, frameMs())) - CUT_SPARE);
	// HIS NAME AND NUMBER BEFORE HE IS THERE (see gpu/men.ts lettersAhead): those
	// on where the picture cuts to with the rest of it - and, a man at a time,
	// whoever comes on in the next LETTERS_AHEAD_MS of the game.
	const lettered = new WeakSet<object>();
	const letter = (pid: number, look: Look) => {
		if (gpu) {
			lettered.add(look);
			letteredAhead(gpu, look, bodyOfPid(pid));
		}
	};
	const letterOf = (pid: number) => () => {
		letter(pid, lookOf(pid));
	};
	const lettersOf = (tl: CourtTimeline, t: number) =>
		gpu
			? game.roster
					.filter(
						({ pid }) => !lettered.has(lookOf(pid)) && shownAt(tl, pid, t),
					)
					.map(({ pid }) => letterOf(pid))
			: [];
	const letterTurns = betweenFrames();
	let lettersAt = -Infinity;
	// (And while the game itself is still on its way, everybody's there is, as its
	// first picture has them: the starters', then the rest of them in their
	// warm-up tops - as many a turn as leave it quick to hear the game come. So
	// where a thread of its own shows the picture, nothing else waiting for this
	// one; elsewhere the starters', one a turn.)
	const heldTurns = betweenFrames(undefined, () => !!screen?.apart);
	const heldAsked = new WeakSet<Look>();
	// (A clip's: who is on his bench by then, and in what, only it says.)
	const allLettered = (tops: readonly [string, string], clip: boolean) => {
		const ask = (pid: number, look: Look) => {
			if (!heldAsked.has(look)) {
				heldAsked.add(look);
				heldTurns(() => {
					letter(pid, look);
				});
			}
		};
		const first = new Set(game.starters.flat());
		for (const pid of first) {
			if (lk.looks.has(pid)) {
				ask(pid, lookOf(pid));
			}
		}
		for (const { pid, team } of clip || !screen?.apart ? [] : game.roster) {
			if (!first.has(pid) && lk.looks.has(pid)) {
				ask(pid, warmupLook(lookOf(pid), tops[team as 0 | 1]));
			}
		}
	};
	const lettersSoon = (tl: CourtTimeline, t: number) => {
		const now = performance.now();
		// (Not with the frames only just in time as it is.)
		if (now - lettersAt < LETTERS_EVERY_MS || f.ahead?.screen.ready === false) {
			return;
		}
		lettersAt = now;
		const first = lettersOf(tl, t)[0] ?? lettersOf(tl, t + LETTERS_AHEAD_MS)[0];
		if (first) {
			letterTurns(first);
		}
	};
	// (Those of the one wanted whose turn has come: held on black for it, all of
	// them.)
	const cutPieces = () => {
		const wanted = cutFor!;
		askReady(wanted, heldNow(performance.now()) ? 1 : cutIn, worth, (piece) => {
			// (Not once it is cut to, or another is wanted instead.)
			cutTurns(
				piece,
				() => cutFor === wanted,
				() => (cutIn === Infinity ? Infinity : Math.min(cutIn, TURN_FRAMES)),
			);
		});
	};
	// (Nothing of it begun on, its strides not in yet.)
	let cutWaits = false;
	const cutSoon = (
		tl: CourtTimeline,
		to: Pick<NextCut, "t" | "ms"> | undefined,
	) => {
		cutWaits = !!to && !stridesIn(tl, to.t);
		// (None that soon: whatever was wanted is cut to, or not any more.)
		if (!to || (to.ms !== undefined && to.ms > CUT_FAR_MS)) {
			cutFor = undefined;
			cutComing(tl, undefined);
			return;
		}
		cutComing(tl, to.t);
		cutIn = to.ms === undefined ? Infinity : framesIn(to.ms);
		if (cutFor?.tl === tl && cutFor.t === to.t) {
			cutPieces();
			return;
		}
		// (Only just cut to where it is, and time enough.)
		if (sinceCut < CUT_SETTLED_MS && (to.ms ?? 0) > CUT_AHEAD_MS) {
			cutFor = undefined;
			return;
		}
		// (Everybody there from the strides he has there: once they are in - or
		// from what is worked out without them, the cut that soon. A game just
		// joined, or gone on into a part just in, cut to before its strides were:
		// nothing of it was done till that one frame.)
		if ((to.ms ?? Infinity) > CUT_STRIDES_MS && !stridesIn(tl, to.t)) {
			return;
		}
		// (What comes in from here on, after it - see courtGame.ts nextHeld.)
		if (tl === game.nextTl) {
			game.nextHeld = tl;
		}
		const made = nextBegun(nextPlay);
		nextPlay = made;
		cutFor = {
			tl,
			t: to.t,
			...makeReady(
				evenlyAmong(
					cutAhead(
						tl,
						to.t,
						game.roster,
						bodyOfPid,
						lk.crew,
						game.live.through ? LANDS_OVER_MS : undefined,
					),
					lettersOf(tl, to.t),
				).map((piece) => () => {
					forNext(made, () => {
						withEndsAt(tl, to.t, piece);
					});
				}),
			),
		};
		cutPieces();
	};
	// THE STRIDES OF WHAT COMES NEXT, on a phone (see stageCourt.ts's STRIDES
	// AHEAD): more of them in the time left after a frame, a piece asked for a
	// frame. The reel held on black for a play whose own are not in yet: they
	// go first.
	const stridesHeld = () =>
		heldNow(performance.now()) &&
		!!game.live.timeline &&
		!stridesIn(game.live.timeline, cutHeld!.t);
	const strideTurns = betweenFrames(1, stridesHeld);
	let stridesAsked = false;
	let stridesAt = -Infinity;
	const stridesSoon = (
		tl: CourtTimeline,
		t: number,
		plan: KeySegment[] | undefined,
	) => {
		if (stridesAsked || !stridesAhead(tl, t, plan)) {
			return;
		}
		stridesAsked = true;
		strideTurns(() => {
			stridesAsked = false;
			const now = performance.now();
			const since = Math.min(STRIDES_SINCE_MS, now - stridesAt);
			stridesAt = now;
			const held = stridesHeld();
			const shown = !stridesIn(tl, t);
			const [most, share] = shown
				? [STRIDES_NOW_MS, STRIDES_NOW_SHARE]
				: [cutWaits ? STRIDES_CUT_MS : STRIDES_MS, STRIDES_SHARE];
			stridesAhead(tl, held ? cutHeld!.t : t, plan)?.on(
				held
					? STRIDES_HELD_MS
					: Math.max(since * share, Math.min(most, timeLeft())),
			);
		});
	};
	// THE NEXT PART OF THE GAME WORKED OUT AHEAD, the same way: a new picture
	// of the game, nothing about anybody in it worked out yet, and gone on
	// into in the middle of play as often as not (see parts.ts, A LIVE JOIN)
	// - everybody there at the moment it is gone on into, a piece at a time
	// between the frames before it. (All of it in the one frame was 25 to 80
	// ms on a computer, every half a minute of play.)
	let seamFor: CourtTimeline | undefined;
	let seamReady: ({ tl: CourtTimeline } & Ready) | undefined;
	let seamIn = Infinity;
	const seamPieces = (wanted: { tl: CourtTimeline } & Ready) => {
		askReady(wanted, seamIn, worth, (piece) => {
			// (Not once it is gone on into, or the game is elsewhere.)
			cutTurns(
				piece,
				() => game.nextTl === wanted.tl,
				() => Math.min(seamIn, TURN_FRAMES),
			);
		});
	};
	const seamSoon = (
		tl: CourtTimeline,
		more: CourtTimeline,
		since: number,
		t: number,
		pace: number,
	) => {
		const ms = (since - t) / Math.max(pace, 1e-3);
		seamIn = framesIn(ms);
		if (seamReady?.tl === more) {
			seamPieces(seamReady);
		}
		if (seamFor === more || since < t || ms > SEAM_AHEAD_MS) {
			return;
		}
		seamFor = more;
		game.nextHeld = more;
		carryFaces(tl, more, since);
		seamReady = {
			tl: more,
			...makeReady(
				cutAhead(more, since, game.roster, bodyOfPid, lk.crew).map((piece) =>
					endsAt(more, since, piece),
				),
			),
		};
		seamPieces(seamReady);
	};
	// The room's time as of a frame (see common/roomClock.ts): this device's
	// frames are on a steadier clock than the time of day, so that kept as far
	// from this one as it was found to be, till it is out by more than this.
	const ROOM_OFF_MOST_MS = 300;
	let roomOff: number | undefined;
	const roomAt = (now: number) => {
		const off = Date.now() + heard.controls.clockOff - now;
		if (roomOff === undefined || Math.abs(off - roomOff) > ROOM_OFF_MOST_MS) {
			roomOff = off;
		}
		return now + roomOff;
	};
	// Whether the key play at `t` is worked out ahead to be cut to - or the
	// reel held for it long enough (see show.ts cutWait).
	heard.input.cutReady = (t: number) => {
		const c = cutFor;
		if (c && c.tl === game.live.timeline && c.t === t && c.left <= 0) {
			cutHeld = undefined;
			return true;
		}
		const now = performance.now();
		if (!cutHeld || cutHeld.t !== t || !heldNow(now)) {
			cutHeld = { t, from: now, at: now };
		}
		cutHeld.at = now;
		if (cutFor) {
			cutPieces();
		}
		return now - cutHeld.from >= CUT_HOLD_MOST_MS;
	};

	// THE NEXT FRAME WORKED OUT AHEAD, on the card: just after one frame
	// is drawn, while the card draws it, everything of the next but the
	// card's own drawing of it (see gpu/scene.ts prepGpu) - on a phone the
	// card's work on a frame and the page's after it go on side by side,
	// one before the other in the frame itself. Then in that frame only
	// the card's part (drawn, the moment it was worked out for a frame
	// ahead of this one: about as long as a frame is).
	// (And, for the log if it never is drawn - see Missed: the wait
	// before it was begun, the page's time on it, on each part of it, and
	// the men new to the card in it.)
	let ahead:
		| {
				at: number;
				draw?: (now: number) => void;
				held: number;
				spent?: number;
				evalMs?: number;
				parts?: Record<string, number>;
				men?: { fresh: number };
		  }
		| undefined;
	// (Asked for and not yet begun - and when it was asked.)
	let aheadNext: ReturnType<typeof setTimeout> | undefined;
	// (How far behind its time the moment next shown is, after a late frame,
	// ms: see pace.ts lateNow.)
	let lag = 0;
	const tally = makeFrameLine();
	const steps = makeGameSteps();
	let aheadAsked = 0;
	let aheadHeld = 0;
	// (A frame drawn without the one worked out ahead for it: what kept
	// the page's thread meanwhile - see meter.ts Missed.)
	let missed: Missed | undefined;
	// (Heads come in, all told; and as of the frame before.)
	let headsSeen = lk.headsIn;
	// (And what else kept the page's thread from the next frame worked
	// out to its turn - the page's own drawing and the browser's after
	// it, a part of the game coming in, the browser cleaning up: how
	// late a timer asked for every few ms came, the time it was kept.)
	let other = 0;
	// (And the longest of it at once.)
	let otherMost = 0;
	let otherAt = 0;
	let otherNext: ReturnType<typeof setTimeout> | undefined;
	const otherWatch = () => {
		const now = performance.now();
		const late = now - otherAt - OTHER_EVERY_MS;
		if (late > OTHER_LATE_MS) {
			other += late;
			otherMost = Math.max(otherMost, late);
		}
		otherAt = now;
		otherNext = setTimeout(otherWatch, OTHER_EVERY_MS);
	};
	let aheadOther = 0;

	// What stands on the card whatever the game (see gpu/scene.ts cardAhead), made
	// while there is nothing to draw on it yet: a step at a time, the card at each
	// meanwhile - not all at once in the first frame, its game in by then. Then
	// its own building, crowd and board (see gameAhead).
	let cardSoonAt = -Infinity;
	let cardSoonDone = false;
	let gameSoonDone = false;
	const cardSoon = (now: number) => {
		if (
			gameSoonDone ||
			!gpu ||
			!warming ||
			!gpuRef.current ||
			frontMoving() ||
			now - cardSoonAt < CARD_SOON_MS
		) {
			return;
		}
		cardSoonAt = now;
		cardSoonDone ||= cardAhead(gpuRef.current);
		gameSoonDone = cardSoonDone && (!screen?.apart || gameAhead(gpu, lk.paint));
	};

	// Each frame drawn with the baskets as they are at the moment shown:
	// switched in the second half (see geometry.ts).
	const tick = (now: number, draw: boolean, still: boolean, early = false) => {
		// (How the game looks and the game worked out again from anything
		// new since the frame before - as the page's component was drawn
		// again before it: see courtLooks.ts and courtGame.ts.)
		lk.turn();
		if (gpu) {
			gpu.apart = !!screen?.apart;
		}
		// (The warm-ups staged there with it: the benches as this building has
		// them.)
		withEnds(lk.homeLeft, false, () => {
			game.turn();
		});
		const tl = game.live.timeline;
		const s = play.current;
		withEndsAt(tl ?? lk, s.replay ? s.replay.at : s.t, () =>
			tickHere(now, draw, still, early),
		);
	};
	// (`early`: worked out ahead - drawn when `ahead` says.)
	const tickHere = (
		now: number,
		draw: boolean,
		still: boolean,
		early = false,
	) => {
		const began = performance.now();
		const p = game.live;
		// (The page's controls, as last heard - see courtEnd.ts.)
		const pc = heard.controls;
		// (Whole possessions, or on to the action - see pacing.ts.)
		showWhole(p.whole);
		// (Nothing till the players' body is here - see mesh.)
		if (lk.meshWait) {
			cardSoon(now);
			heldBack(now, "the players' body still loading");
			return;
		}
		// (Still being staged: the building in the meantime - see pregame.)
		// (On the league's clock, a long break: the two teams out warming up
		// again - see clockReel.ts.)
		const reel = p.clock;
		const room = reel ? roomAt(now) : 0;
		const onClock = reel && clockReelAt(reel, room);
		const resting = !!onClock?.seg.rest && !!p.pregame;
		const staging = !p.timeline || resting;
		const tl = resting ? p.pregame?.tl : (p.timeline ?? p.pregame?.tl);
		if (!tl) {
			heldBack(now, "nothing staged to show");
			return;
		}
		const s = play.current;
		// On into the next part of the game, played up to where the part
		// before ends (see onTl) - or, gone on past it, from the moment
		// it is in. (Cut to where the page is, if that is further on: see
		// onCursor.) The key plays: from the end of the last of them in
		// the part before, black.
		// (A part with none of the key plays in it: waited on past, for one with
		// the next of them - or the end of the game.)
		const upTo = p.timeline?.upTo ?? Infinity;
		const noneIn =
			!!p.keyMore &&
			!!p.keyPlan &&
			!!game.nextPlan &&
			game.nextTl?.upTo !== undefined &&
			pc.cursor <= upTo &&
			reelOver(game.nextPlan, p.keyPlan.at(-1)?.t1 ?? 0);
		const more = noneIn ? undefined : game.nextTl;
		const nextPlan =
			more && p.timeline && goesOn(p.timeline, more)
				? game.nextPlan
				: undefined;
		const seam =
			more && p.timeline
				? more.seams?.find((x) => x.at >= p.timeline!.end - 1)
				: undefined;
		// (From where it is gone on into.)
		const partAt = seam?.since ?? (p.timeline?.end ?? 0) - 1;
		// (On the league's clock: what is on once this is over, and whether that
		// is on the next part of the game - see clockReelOn.)
		const further = reel && (nextPlan as ClockSegment[] | undefined);
		const clockNext = reel && clockReelOn(reel, room, further, partAt);
		const reelDone =
			!!p.keyMore && !s.replay && !!p.keyPlan && reelOver(p.keyPlan, s.t);
		if (reelDone && !more && s.keyWaitFrom === undefined) {
			s.keyWaitFrom = now;
			logLine("key plays: held for the next part");
		}
		const waits =
			!staging &&
			!more &&
			!reel &&
			p.timeline?.upTo !== undefined &&
			(reelDone || s.t >= p.timeline.end - 1 || pc.cursor > p.timeline.upTo);
		if (waits !== s.waits) {
			s.waits = waits;
			say({ k: "waits", on: waits });
		}
		// (Hardly keeping up, how long what there is of it lasts: the rest of it
		// can be built the slower meanwhile - see stager.ts GIVES WAY.)
		const low = !staging && !!screen?.low.on;
		if (low ? now - s.lowAt >= LOW_SAID_MS : s.lowAt > -Infinity) {
			s.lowAt = low ? now : -Infinity;
			const last = more ?? p.timeline!;
			say({
				k: "low",
				left: !low
					? undefined
					: reel
						? clockReelLeft(further ?? reel, room)
						: shownFor(
								(more ? nextPlan : p.keyPlan) as KeySegment[] | undefined,
								s.t,
								last.end,
							) / pc.rate,
			});
		}
		// (The next of the key plays past there: gone on into before it is cut
		// to.)
		const playPast = () =>
			!!nextPlan &&
			!!p.keyPlan &&
			!s.replay &&
			!segmentAt(p.keyPlan, s.t).at &&
			!p.through &&
			(seenFrom({ show: courtShow(p.timeline!), plan: p.keyPlan }, s.t) ??
				Infinity) >= partAt;
		if (
			more &&
			!staging &&
			p.timeline &&
			goesOn(p.timeline, more) &&
			// (On the league's clock: at the next cut, or nothing on.)
			(reel
				? !onClock
					? clockNext!.onward
					: onClock.seg.startsAt !== s.clockAt &&
						!(further && wholeOn(onClock.seg, further, partAt))
				: s.t >= partAt ||
					pc.cursor > (p.timeline.upTo ?? Infinity) ||
					reelDone ||
					playPast())
		) {
			const swapFrom = performance.now();
			game.nextTl = undefined;
			// (Its reel over, on through what is next: nobody worked out from
			// here on till that is - see runsOnTo.)
			const over = p.keyPlan?.at(-1)?.t1;
			s.ranOn =
				reelDone &&
				over !== undefined &&
				!!p.through &&
				runsOnTo(
					{
						show: courtShow(more, { keyPlan: nextPlan, through: p.through }),
						plan: nextPlan,
					},
					Math.max(s.t, over),
					pc.rate,
				) !== undefined;
			carryFaces(p.timeline, more, seam?.since ?? p.timeline.end);
			s.prevCursor = Math.min(s.prevCursor, p.timeline.upTo ?? Infinity);
			p.timeline = more;
			p.staged = stagedSpan(more);
			// (Nothing held of the one gone on from: everything worked out about
			// everybody in it goes with it.)
			stepFor = undefined;
			quickFor = undefined;
			seamFor = undefined;
			seamReady = undefined;
			if (cutFor?.tl !== more) {
				cutFor = undefined;
			}
			s.floorMoods = makeFloorMoods();
			if (!reel) {
				onCursor(s, more, {
					cursor: pc.cursor,
					paused: pc.paused,
					skips: s.prevSkips,
					follower: pc.follower,
				});
			}
			// The next few frames worked out as just cut to (see fromCut):
			// nothing each man did is worked out yet on the new picture of
			// the game, and carried on from where it was, every man's strides
			// and steps since the tip would be worked out again in one frame
			// (a second and more on a phone). Here, in the break or black
			// between key plays, nothing to see of it.
			// (Or, held on black, not worked out on it at all: the men stay as
			// they were till the next play is cut to. All of them again, for
			// nobody to see, was a third of a second of the page.)
			s.cutLeft = CUT_FRAMES;
			heldAt = reelDone && !reel && !p.through ? s.t : undefined;
			cutAt = now;
			noteCut(now);
			logLine(
				`on into the next part at ${(s.t / 1000).toFixed(1)} s${s.keyWaitFrom === undefined ? "" : `, held ${((now - s.keyWaitFrom) / 1000).toFixed(1)} s`} (${Math.round(performance.now() - swapFrom)} ms)`,
			);
			s.keyWaitFrom = undefined;
			game.onTl(more);
			return;
		}
		// Up out of black onto the first picture, and onto the game from
		// the warm-ups - from this frame, before anybody in it is drawn.
		// (Not on into the next part of it.)
		if (s.shown !== tl) {
			const same = !!s.shown && goesOn(s.shown, tl);
			s.shown = tl;
			game.drawnTl = tl;
			if (!same) {
				s.keyDip = now;
				s.keyHold = -Infinity;
				logLine(
					`on screen: ${staging ? (p.authored ? "the pregame show" : "warm-ups") : "the game"}`,
				);
				game.gameOnScreen ||= !staging;
			}
		}
		// A scene of its own (see authored.ts): from the top each run of
		// it, and held where it is while paused.
		if (
			apartDone(() => {
				if (p.authored) {
					if (p.authored.run !== s.authoredRun) {
						s.authoredRun = p.authored.run;
						s.authoredOver = false;
						s.t = 0;
						s.snapCam = true;
						s.keyDip = now;
					}
					if (pc.paused) {
						s.last = now;
					}
				}
				// A CLIP OF THE GAME (a highlight, a recap's plays - see courtGame.ts
				// clip): opened on its play, never on the warm-ups. What is drawn
				// while it is staged - the card made ready on it - kept under black,
				// the picture up out of it onto the play.
				if (staging && p.clip) {
					s.keyHold = now;
				}
				// NOTHING OF IT PLAYED UNSEEN: the picture still to come up out of
				// black the first time - its first frames made ready under it, the
				// men made ahead for them (see warming) - and the clock held where it
				// is. A clip's play, the warm-ups, a scene: begun as the picture comes
				// up on them, not a second or more into them. (Not playing along with
				// another device's picture, whose time is kept - see follow.ts -, nor
				// out of sight, a game going on with nobody looking. A clip begins when
				// it is seen, though: opened below the foot of the page, it was over
				// before it was scrolled to.) Nor while the lead-in before the arena is
				// still on over it (see leadInFront.ts): on from the moment its doors
				// open.
				if (
					!pc.along &&
					!pc.follower &&
					(pc.cover ||
						(p.clip && !clipSeen) ||
						(gpu && warming && draw && (!p.authored || onCard(p.authored))))
				) {
					s.last = now;
				}
				const said = playInput(court, heard, p.timeline, p);
				said.keyIn = !!nextPlan;
				let clockSeg: ClockSegment | undefined;
				const stepOnClock = (list: ClockSegment[]) => {
					const step = stepClock(
						s,
						said,
						list,
						staging ? undefined : tl,
						now,
						room,
						heard.liveSaid,
						// (How much longer its first picture takes: see warming.)
						warming && gpu
							? Math.max(0, WARM_TAKES_MS - (now - (warming.from ?? now)))
							: undefined,
					);
					clockSeg = step.seg;
					if (!staging) {
						s.gameT = s.t;
					}
					return { ...step, cut: staging ? undefined : cutNear(tl, s.t) };
				};
				const { dt, rate, cut } = reel
					? stepOnClock(reel)
					: stepPlay(
							s,
							said,
							alongWith.current,
							tl,
							staging,
							now,
							Date.now(),
							p.authored ? Infinity : undefined,
						);
				// (What moves of itself goes by this, not by `now`: see show.ts.)
				const life = livesOn(s, said, dt, still);
				if (dt > 0) {
					everyMs += (Math.min(dt, 100) - everyMs) * 0.1;
				}
				// (On the league's clock, nothing on till the next play: the men as
				// they were till everything about it is worked out, a share a frame -
				// see cutSoon -, not all of it at once in the first of the frames under
				// black.)
				if (reel && !staging) {
					const ready =
						cutFor?.tl === tl && cutFor.t === s.t && cutFor.left <= 0;
					const same = shownTl && goesOn(shownTl, tl);
					heldAt = !clockSeg && !ready && same ? s.t : undefined;
				}
				// (The picture up and on what the clock is at - or not: the page's 2D
				// court in its place.)
				const live = !!clockSeg && !warming;
				if (live !== heard.liveSaid) {
					heard.liveSaid = live;
					if (live) {
						s.keyDip = now;
					}
					logLine(
						live
							? `on the league's clock: up${resting ? ", the teams warming up" : ` at ${(s.t / 1000).toFixed(0)} s`}`
							: "on the league's clock: nothing staged to show now",
					);
					say({ k: "live", on: live });
				}
				// (Where this court is, for anyone watching along - see follow.ts.)
				const shownHere = heard.report.current;
				if (shownHere) {
					heard.report.current = undefined;
					say({ k: "report", at: shownHere });
				}
				// (For the frame rate meter: the game stepped on.)
				const stepMs = performance.now() - began;
				const { scorer } = heard;
				if (scorer) {
					const heardNow = () =>
						scorer.frame(
							tl,
							// (A scene of its own keeps its own clock.)
							(staging && p.authored?.clock?.(s.t)) || s.t,
							rate,
							!pc.paused && !s.replay && (!reel || live),
							soundCam,
							game.roster,
						);
					// (Just cut to: his feet as his dribble comes down asked for as
					// the frame about to be worked out has them - see fromCut.)
					const cutNow =
						s.cutLeft > 0 || s.t < s.evalAt || s.t > s.evalAt + CUT_JUMP;
					say({ k: "sound", score: cutNow ? fromCut(heardNow) : heardNow() });
				}
				if (!staging && tl.clips && pc.cuts) {
					const k = tl.clips.findLastIndex((c) => c <= s.t);
					if (k !== game.cutSeen) {
						game.cutSeen = k;
						if (k >= 0) {
							say({ k: "cut", clip: k });
						}
					}
				}
				// (And held on its last moment.)
				if (p.authored && staging && s.t >= p.authored.ms) {
					s.t = p.authored.ms;
					if (!s.authoredOver) {
						s.authoredOver = true;
						if (p.authored.onEnd) {
							game.sceneEnd(p.authored);
						}
					}
				}
				if (p.authored && staging && p.authored.onTick) {
					game.sceneAt(p.authored, s.t);
				}
				// A look at the court: the warm-ups over, round again from the top. (A
				// scene of its own runs as long as it says it does.)
				if (p.preview && staging && !p.authored && s.t >= WARMUP_MS) {
					s.t = 0;
					s.snapCam = true;
					s.keyDip = now;
				}
				if (s.lost && pc.along && !heard.lostSaid) {
					heard.lostSaid = true;
					say({ k: "lost" });
				}
				// The card's first frames (under black - see warming) not begun
				// while the lead-in before it is still moving over them: each of
				// them a freeze of the page's thread, the lead-in's with it (seconds
				// of them on a phone, its city stopping and jumping). Begun once its
				// doors are shut (see leadInFront.ts coverOf), and they stay shut
				// till the picture is up. And never before the men are made
				// ahead, a little at a time meanwhile (see gpu/men.ts menAhead):
				// all at once in the first frame, a second of a phone's thread.
				// (Not waited on past MEN_WAIT_MOST_MS once nothing else holds the
				// picture, nor once they could not be made ahead at all.)
				if (gpu && warming && (!p.authored || onCard(p.authored))) {
					const moving = frontMoving();
					const menDue =
						!moving && !menWaited && !menMadeAhead() && !menAheadFailed();
					if (menDue) {
						menWaitFrom ??= now;
						if (
							now - Math.max(menWaitFrom, menAheadLast()) >=
							MEN_WAIT_MOST_MS
						) {
							menWaited = true;
							logLine(
								`men made ahead: no step of them in ${MEN_WAIT_MOST_MS / 1000} s - made in the first frame`,
							);
						}
					}
					// (A phone's clip not built yet: see stageCourt.ts A CLIP FIRST.)
					// (Or a game built before its court was on the page, on its way over
					// to it: the warm-ups made ready to be drawn instead, and nobody to
					// see them.)
					const toCome =
						staging &&
						(p.clipToCome ||
							(!!screen &&
								!p.timeline &&
								!p.preview &&
								!p.authored &&
								now - begunAt <
									(pc.cover ? GAME_COMES_COVERED_MS : GAME_COMES_MS)));
					if (toCome) {
						cardSoon(now);
						allLettered(p.warmups, !!p.clipToCome);
					}
					if (moving || toCome || (menDue && !menWaited)) {
						const going = menAhead(menIdle, menUntil.signal);
						if (!menAsked) {
							menAsked = true;
							going.catch((error: unknown) => {
								logLine(`men made ahead failed: ${String(error)}`);
							});
						}
						heldBack(
							now,
							moving
								? "the lead-in still moving over it"
								: toCome
									? "its game still to come"
									: "men made ahead",
						);
						return true;
					}
				}
				if (!draw) {
					heldBack(now, "out of sight");
					return true;
				}

				const canvas = canvasRef.current;
				const ctx = canvas ? pen2d(canvas) : null;
				if (!canvas || !ctx) {
					heldBack(now, "no canvas");
					return true;
				}
				const { w, h } = pc.size;
				if (w <= 0 || h <= 0) {
					heldBack(now, `no room on the page (${w}x${h})`);
					return true;
				}
				if (
					gpu &&
					warming?.first !== undefined &&
					warming.at !== undefined &&
					(lk.headsWait ||
						(!!gpu.coming && now - warming.first > WARM_MOST_MS)) &&
					now - warming.at < WARM_WAIT_MS
				) {
					heldBack(now, "heads with depth");
					return true;
				}
				frameAt = now;
				game.framesBegun += 1;
				// On the graphics card - the game itself, a scene of its own with
				// nothing of its own to draw (the pregame show), and draft night;
				// not a press conference (see onCard).
				const card = !p.authored || onCard(p.authored) ? gpu : undefined;
				// (Its first frames: under black - see warming.)
				const warm = card ? warming : undefined;
				if (warm) {
					warm.from ??= now;
					s.keyHold = now;
				}
				if (!card && gpuRef.current && heard.cardSaid !== false) {
					heard.cardSaid = false;
					say({ k: "card", on: false });
				}
				if (!card && shownOn) {
					shownOn = undefined;
					smoothly(canvas, false);
				}
				// The picture: fine (see resolution.ts), each of its pixels a whole
				// number of the screen's - on the card, as fine as the screen.
				const { art, dpr, fw, fh } = card
					? sizeCard(sheet, pc.size, cardRes, gpuLaid, touch)
					: sizeCanvas(canvas, pc.size, res, laid, layToday);

				const replay = s.replay;
				// Cut to (on to the next key play, back into a replay, on past
				// what is skipped): worked out afresh round there for a few
				// frames, not carried on from what was shown before (see fromCut).
				// (Not the pregame show's: never worked out from the game, nor
				// kept as the moment worked out - see evalAt - so each of its
				// frames would be a cut, and its slow ones told "after a cut".)
				const at = replay ? replay.at : s.t;
				// WHAT A REEL LEAVES OUT, run through (see between.ts) - and too fast for
				// anybody to be made out in it (see lapse.ts). Out of that, everybody is
				// worked out as just cut to.
				const reelShow = staging ? undefined : courtShow(tl, p);
				const between =
					!!reelShow?.through && !replay && !segmentAt(p.keyPlan!, s.t).at;
				// (Gone on into its next part as it was over, from there on: just in,
				// nothing about anybody is worked out on that yet, and all of it would be
				// in the one frame - for the tenth of a second till it is that fast.)
				const quick = between && pc.rate * reelShow!.fastAt(s.t) >= LAPSE_FROM;
				s.ranOn &&= between && !quick;
				const lapse = quick || s.ranOn;
				const lapsed = s.lapse && !lapse;
				s.lapse = lapse;
				if (
					!staging &&
					!lapse &&
					(lapsed ||
						at < s.evalAt ||
						at > s.evalAt + CUT_JUMP ||
						(!replay && skippedIn(tl.skips, s.evalAt, at)))
				) {
					s.cutLeft = CUT_FRAMES;
					cutAt = now;
					noteCut(now);
				}
				sinceCut = now - cutAt;
				const cold = s.cutLeft > 0;
				const evalFrom = performance.now();
				// (A scene of its own: everybody in it, as they are with each other -
				// see acting.ts.)
				const scene =
					staging && p.authored
						? s.actors.scene(p.authored, s.t, bodyOfPid)
						: undefined;
				const warmUp =
					staging && !scene && p.pregame
						? warmupMoment(p.pregame, s.t, bodyOfPid)
						: undefined;
				// Those working the game.
				const workersAt = (t: number) =>
					crewAt(tl, t, p.authored?.crew ? lk.sceneCrew : lk.crew);
				// THE GAME AT A MOMENT: everybody on the floor, those working it, the
				// bench. The final horn gone, or a break on, all of them are at their
				// ease with each other, as in a scene (see acting.ts) - back at play,
				// each out of it.
				let evalMs = 0;
				const landsT = lapse
					? reelShow!.through!.endsAt(s.t, pc.rate)
					: undefined;
				const landsSoon = landsT !== undefined && landsT - s.t < LANDS_SOON_MS;
				// (Those working it as it ends: once worked out - see cutSoon.)
				const landedCrew = () =>
					landsSoon && cutFor?.t === landsT && cutFor!.left <= 0
						? workersAt(landsT!).states
						: undefined;
				const gameAt = (t: number, wall: number, all: boolean) => {
					const from = performance.now();
					workedTo = t;
					const staged = momentAt(
						tl,
						t,
						game.roster,
						bodyOfPid,
						replay
							? undefined
							: // (On the show's own clock: stood still, so do they.)
								{ rate, wall: lapse ? s.w + (wall - life) : wall, lapse },
						cold,
					);
					// (For the frame rate meter: the moment worked out.)
					evalMs += performance.now() - from;
					// (A title won, the trophy presented: those on the stage, and
					// nobody else - see titleStage.ts.)
					const stage = replay ? undefined : titleOn(tl, staged.t);
					if (stage) {
						const on = titleCast(stage, staged.t, pressHere());
						const n = on.men.length;
						// (Arm in arm, and their hands on it.)
						const acted = handsOnTrophy(
							holdOn(
								s.actors.act(
									staged.t,
									[...on.men, ...on.crew],
									[],
									true,
									s.floorMoods(tl, staged.t, game.stake),
								),
								bodyOfPid,
							),
							stage,
							staged.t,
							lk.trophyShape.grip ?? 0,
							bodyOfPid,
						);
						const crew = acted.slice(n);
						return {
							moment: { ...staged, players: acted.slice(0, n), ball: NO_BALL },
							works: { states: crew, flashes: on.flashes },
							crew,
							bench: [],
						};
					}
					const alone = (at: number) => ballAlone(tl, at, bodyOfPid);
					if (lapse) {
						const was = lapseWorks ?? workersAt(staged.t);
						const crew = lapseCrew(
							was.states,
							(pid) => refPids().has(pid),
							staged.ball,
							s.w - lapseW,
							s.w,
							landedCrew(),
						);
						lapseW = s.w;
						lapseWorks = { states: crew, flashes: [] };
						return { moment: staged, works: lapseWorks, crew };
					}
					const works = workersAt(staged.t);
					lapseWorks = { ...works, flashes: [], ballOff: undefined };
					lapseW = s.w;
					// (The ball in an official's hands where he has it.)
					const { ballOff } = works;
					if (ballOff) {
						staged.ball = {
							...staged.ball,
							x: staged.ball.x + ballOff.x,
							y: staged.ball.y + ballOff.y,
							z: staged.ball.z + ballOff.z,
						};
						// (His hands with it as he takes it and throws it.)
						const by = officialsBy(tl, staged.t, bodyOfPid);
						const his = by && works.states.find((q) => q.holding);
						if (by && his) {
							his.withBall = {
								by: toBody({ ...his, x: 0, y: 0, z: 0 }, by),
							};
						}
					}
					const atEase = easedAt(tl, staged.t);
					const eased = atEase || s.actors.any();
					// (With the game going on, what has just happened to each of them:
					// see feltNow.ts.)
					if (!atEase) {
						staged.players = s.feelings(
							tl,
							staged.t,
							staged.players,
							works.states,
						);
					}
					// (Two of them slapping hands, a hand on a man's shoulder: see
					// slaps.ts.)
					const hands = handsAt(
						{ tl, roster: game.roster, now: wall, moment: staged },
						(team, at) =>
							workersAt(at).states.find((c) => c.pid === headCoach(team)),
					);
					if (!eased && !all && hands.length === 0) {
						return { moment: staged, works, crew: works.states };
					}
					const sat =
						p.gym && !p.gym.bench
							? []
							: benchStates(
									{ tl, roster: game.roster, now: wall, moment: staged },
									new Set(staged.players.map((q) => q.pid)),
								);
					const n = staged.players.length;
					const m = n + works.states.length;
					const everybody = [
						...staged.players,
						...works.states,
						...sat.map((q) => q.st),
					];
					const met = (men: PlayerState[]) =>
						handsMeet(men, hands, staged.t, bodyOfPid);
					if (!eased) {
						if (hands.length === 0) {
							return {
								moment: staged,
								works,
								crew: works.states,
								bench: sat,
								ballAlone: alone,
							};
						}
						const on = met(everybody);
						return {
							moment: { ...staged, players: on.slice(0, n) },
							works,
							crew: on.slice(n, m),
							bench: sat.map((q, i) => ({ ...q, st: on[m + i]! })),
							ballAlone: alone,
						};
					}
					// (And two of them in each other's arms, their arms round each other.)
					const acted = met(
						holdOn(
							s.actors.act(
								staged.t,
								everybody,
								[staged.ball],
								atEase,
								s.floorMoods(tl, staged.t, game.stake),
							),
							bodyOfPid,
						),
					);
					return {
						moment: { ...staged, players: acted.slice(0, n) },
						works,
						crew: acted.slice(n, m),
						bench: sat.map((q, i) => ({ ...q, st: acted[m + i]! })),
						ballAlone: alone,
					};
				};
				let moment: Moment;
				let working: ReturnType<typeof crewAt>;
				let bench: BenchMan[] | undefined;
				// (Shown between two of them: which it is on its way to, how far.)
				let way: Frame["way"];
				if (staging) {
					const staged = scene?.moment ?? warmUp!;
					evalMs = performance.now() - evalFrom;
					working = workersAt(staged.t);
					moment = warmUp
						? {
								// (Warming up: whoever has no ball, at his ease among the
								// rest.)
								...warmUp,
								players: s.actors.act(warmUp.t, warmUp.players, [
									warmUp.ball,
									...(warmUp.balls ?? []),
								]),
							}
						: staged;
					shown.forget();
				} else {
					// (On a phone, and with several games up, worked out every other
					// frame, ahead - and shown between: see poseBeat.ts.)
					// (Asked by the frame's own time, the same for each of them,
					// however far behind this one's moment is: see pace.ts lateNow.)
					const how = poses.at(now + lag);
					if (heldAt !== undefined && Math.abs(at - heldAt) > HELD_STILL_MS) {
						heldAt = undefined;
					}
					const asHeld =
						heldAt !== undefined && !replay ? lastShown : undefined;
					if (!asHeld && (shownTl !== tl || !card)) {
						shownTl = tl;
						shown.forget();
					}
					const fewer = how.every > 1 && !still && !!card;
					const showing =
						asHeld ??
						shown.show(
							at,
							still ? 0 : at - s.evalAt,
							{ ...how, every: fewer ? how.every : 1, cold, far: lapse },
							(t) =>
								gameAt(
									t,
									t === at ? life : life + (how.apart ? 2 : 1) * frameMs(),
									fewer,
								),
						);
					lastShown = showing;
					({ moment, bench } = showing);
					working = { ...showing.works, states: showing.crew };
					way = fewer
						? { n: showing.n, part: showing.part, apart: how.apart }
						: undefined;
					s.evalAt = at;
					if (!asHeld) {
						s.cutLeft = Math.max(0, s.cutLeft - 1);
					}
				}
				// (What is gone on into the next part with - see carryFaces.)
				const facesOn = () => {
					if (more && p.timeline && seamFor !== more) {
						seamFor = more;
						carryFaces(p.timeline, more, p.timeline.end);
					}
				};
				// (On the league's clock: that worked out ahead. Nothing on till then:
				// at once, nothing else to work out meanwhile.)
				const clockSoon = () => {
					// (Or, over a dead ball in the middle of it, past what is not seen.)
					const past = onClock && clockPast(onClock.seg, room);
					if (past && past.at - room <= CUT_FAR_MS) {
						cutSoon(p.timeline!, { t: past.t, ms: past.at - room });
						return;
					}
					const { next, onward } = clockNext!;
					const ms = next ? next.at - room : 0;
					const soon = !onward || !onClock || ms <= SEAM_AHEAD_MS;
					if (onward && soon) {
						facesOn();
					}
					cutSoon(
						onward ? more! : p.timeline!,
						next && !next.seg.rest && soon
							? { t: next.t, ms: onClock ? ms : Math.min(ms, CUT_AHEAD_MS) }
							: undefined,
					);
				};
				if (!staging && !pc.paused) {
					emptyOld();
					putByFar(tl, s.t, stepsRound);
					putByOnCard();
					lettersSoon(tl, s.t);
					// (Not run through quick, none of those steps looked at: see
					// evaluate.ts evalQuick.)
					if (lapse) {
						// (Nor any of them worked out at all.)
					} else if (replay || !ranQuick(rate)) {
						stepSoon(tl, at, workedTo, s.cutLeft > 0);
					} else {
						quickSoon(tl, s.t, pc.rate);
					}
					if (reel) {
						clockSoon();
					} else {
						// (On the game it is cut to in: the next part of it, if that is
						// gone on into there.)
						const next = nextCut(
							s,
							{ show: courtShow(tl, p), plan: p.keyPlan },
							pc.rate,
							CUT_FAR_MS,
							more && goesOn(tl, more)
								? {
										show: courtShow(more, {
											keyPlan: nextPlan,
											through: p.through,
										}),
										plan: nextPlan,
										from: partAt,
									}
								: undefined,
						);
						if (next?.onward) {
							// (Straight on into it, nothing cut past: see seamSoon.)
							if (p.keyPlan || !seam || next.t > partAt + 1) {
								// (Run on through it: as far ahead as any other - it is this
								// part that is gone on into, whatever else comes in.)
								const soon =
									(next.ms ?? 0) <= SEAM_AHEAD_MS ||
									(!!p.through && next.t > p.keyPlan!.at(-1)!.t1);
								if (soon) {
									facesOn();
								}
								cutSoon(more!, soon ? next : undefined);
							}
						} else {
							cutSoon(tl, next);
						}
						if (!replay && !p.keyPlan && more && seam && goesOn(tl, more)) {
							seamSoon(tl, more, seam.since, s.t, s.pace);
						}
					}
				}
				// (And out of a long break, onto the first play after it.)
				if (resting && reel && p.timeline) {
					clockSoon();
				}
				// Over a break, a look round the building; in close on a man at the
				// line; at the starting lineups, each man called.
				const stage = replay || staging ? undefined : titleOn(tl, moment.t);
				const stageCam = stage
					? titleCam(stage, moment.t, pc.narrow)
					: undefined;
				// (From a seat in the stands, none of TV's cuts: he is there.)
				const seated =
					heard.camera.spot === "seat" && !!card && !!lk.paint.bowl;
				const arenaView =
					replay || stage || seated || between
						? undefined
						: arenaAim(
								tl,
								s.t,
								pc.narrow,
								!!card && !!p.gym,
								lk.paint.bowl?.data,
							);
				const closeView =
					replay || arenaView || stage || seated || between
						? undefined
						: closeUpAim(tl, moment, pc.narrow);
				const view = replay
					? undefined
					: staging && p.authored
						? p.authored.aim(s.t, pc.narrow, moment, lk.paint.bowl?.data)
						: stageCam
							? shotOf(stageCam.cam)
							: (arenaView ?? closeView ?? introAim(tl, moment, pc.narrow));
				// (What the picture is on, for the log - the game's own picture
				// unsaid.)
				const shotName = staging
					? undefined
					: replay
						? "replay"
						: arenaView
							? arenaKindAt(tl, s.t, !!card && !!p.gym)
							: stage
								? "trophy"
								: closeView
									? "close-up"
									: view
										? "lineups"
										: undefined;
				// (The timeline's time: a scene of its own keeps its own clock -
				// see pregameShow's.)
				const tNow = staging && p.authored ? moment.t : s.t;
				const on = !!tl.intro && tNow >= tl.intro.t0 && tNow < tl.intro.t1;
				const called = callAt(tl.intro, tNow);
				const k = called ? tl.intro!.calls.indexOf(called) : -1;
				// The title, just before the first name.
				apart(() => {
					const firstCall = tl.intro?.calls[0]?.t0 ?? 0;
					const title =
						on &&
						tNow < firstCall &&
						tNow > firstCall - TITLE_MS &&
						tNow - tl.intro!.t0 > 250;
					if (on !== s.introOn || k !== s.introCall || title !== s.introTitle) {
						s.introOn = on;
						s.introCall = k;
						s.introTitle = title;
						// (The man called, as the game has him - none in a scene of its
						// own: it has its own card, if any.)
						const man = k >= 0 ? p.timeline?.intro?.calls[k] : undefined;
						say({
							k: "intro",
							call: k,
							on,
							title,
							pid: man?.pid,
							team: man?.team,
							big: !!p.timeline?.intro?.big,
						});
					}
					// The camera as whoever is watching has it (see cameraSetting.ts):
					// any but the broadcast's on the play, through the game itself -
					// not a replay, a look round the building, a scene of its own.
					const own =
						replay || view || staging
							? undefined
							: ownCameraAt(
									moment,
									tl,
									s,
									heard.camera,
									fw / fh,
									lk.paint.bowl?.data,
									lapse
										? { lands: landsSoon ? ballSpot(tl, landsT!).x : undefined }
										: undefined,
								);
					if (own?.key !== s.ownKey) {
						// (Onto another camera in the game itself, or back onto the
						// broadcast's: a cut.)
						if (own || (!replay && !view && !staging)) {
							s.snapCam = true;
						}
						s.ownKey = own?.key;
					}
					// Following the play, the whole floor stays in the picture.
					const fit = replay || view || own ? undefined : courtFit(fw / fh);
					const focus = broadcastFocus(moment);
					const shooter =
						replay && tl
							? (chaseAgain(tl, moment, replay, pc.narrow) ??
								shooterLook(tl, moment, replay, pc.narrow))
							: undefined;
					const aim = replay
						? (shooter?.shot ?? replayAim(moment, replay, fw / fh))
						: (view?.shot ??
							own?.shot ??
							(staging
								? warmupAim(s.t, pc.narrow, fit)
								: aimFor(moment, pc.narrow, tl, fit, focus)));
					const rigNow = replay
						? (shooter?.rig ?? replayRig(replay))
						: undefined;
					if (rigNow !== s.replayRig) {
						if (replay && s.replayRig) {
							s.snapCam = true;
							s.flashAt = now;
							s.flashHold = -Infinity;
						}
						s.replayRig = rigNow;
					}
					// (In close on a man, onto the next, and back out: straight there, a
					// cut.)
					const closeOn = stageCam?.from ?? closeView?.from;
					if (closeOn !== s.closeOn) {
						s.closeOn = closeOn;
						s.snapCam = true;
					}
					// (The tip won, onto the game's own camera: a straight cut too, and
					// the score bug in.)
					// (Before it, the building, its name over it: from that onto them, a
					// straight cut as well - its name still up a moment longer.)
					const opens =
						replay || staging || !tl
							? undefined
							: opensOn(tl, s.t, !!card && !!p.gym);
					if (opens !== s.opens) {
						if ((opens === undefined) !== (s.opens === undefined)) {
							say({ k: "tip", on: opens !== undefined });
						}
						s.opens = opens;
						s.snapCam = true;
					}
					const named =
						opens !== undefined && arenaNamedAt(tl, s.t, !!card && !!p.gym);
					if (named !== s.named) {
						s.named = named;
						say({ k: "named", on: named });
					}
					// (A scene of its own moves its cameras itself, and cuts between
					// them: straight there, every frame.)
					const snap = s.snapCam || (staging && !!p.authored);
					const secs =
						(dt / 1000) * (lapse ? LAPSE_PAN : Math.min(24, Math.max(1, rate)));
					// (Following the play, the shot held through its little moves - see
					// operate.)
					operate(
						s,
						aim,
						fit,
						secs,
						snap,
						fit || own?.hold ? s.camW * CAM_HOLD : 0,
						own?.rates ?? closeView?.rates,
					);
					s.snapCam = false;
					// (Where the score bug is, asked of the page now and then: the
					// answer in s.covers - see courtEnd.ts.)
					if (now - s.coversAt > 500) {
						s.coversAt = now;
						say({ k: "measure" });
					}
					// The man with the ball (or the ball, loose or in the air) never
					// left behind the score bug: the camera eased over off him.
					let dodge = 0;
					const block = s.covers[0];
					const framed = own?.stand.tv && !own.him ? own.stand : undefined;
					if ((fit || framed) && !staging && block) {
						const { ball } = moment;
						const who =
							(ball.holder === undefined
								? undefined
								: moment.players.find((pl) => pl.pid === ball.holder)) ?? ball;
						const plain = fit
							? makeCamera(
									{ x: s.camX, width: s.camW, y: fit.y(s.camW) },
									fw,
									fh,
									MAIN_RIG,
								)
							: standCamera(framed!, s, s.ownEnd, fw, fh);
						[dodge, s.dodgeSide] = dodgeFor(plain, who, block, s.dodgeSide);
						// (The game over, the ball is no longer what it keeps in sight.)
						dodge *= ballWatchedAt(tl, s.t);
					}
					if (snap) {
						s.dodge = dodge;
						s.dodgeV = 0;
					} else {
						[s.dodge, s.dodgeV] = followOn(
							s.dodge,
							s.dodgeV,
							s.dodgeAim,
							dodge,
							CAM_PAN,
							secs,
						);
					}
					s.dodgeAim = dodge;
					const cam = (soundCam = own?.stand
						? standCamera(
								own.stand,
								{
									camX: s.camX + s.dodge,
									camY: s.camY,
									camZ: s.camZ,
									camW: s.camW,
								},
								s.ownEnd,
								fw,
								fh,
							)
						: makeCamera(
								{
									x: s.camX + s.dodge,
									width: s.camW,
									y: s.camY,
									z: s.camZ,
									sit: view?.shot.sit,
								},
								fw,
								fh,
								rigNow ?? view?.rig ?? MAIN_RIG,
							));
					cam.foot = own?.foot;

					// While the picture is as good as black - dipped at a cut, into a
					// replay or out of it, onto the next of the key plays - whoever has
					// no picture yet is left out of it (see SpriteCache.dark), and it
					// is held black until everybody in it is ready to be drawn: a
					// moment more of black, not a freeze halfway out of it.
					// (Behind the wipe: the wipe held over all of the picture.)
					// (Or white, at a flash between a replay's angles.)
					const flash = holdReady(s, sprites, s.wipe, !!replay, s.flashAt, now);
					// The wipe: in over the picture to the cut into a replay or out of
					// it, held there while need be, then on off it.
					const sting = wipeAt(s.wipe, s, now, pc.rate, rate);
					// (Whose play it is: the man who made the one in the replay, or the
					// one it is about to show - kept through the wipe back out of it.)
					if (sting !== undefined) {
						const pid = s.replay
							? s.replay.pid
							: s.replayDue !== undefined
								? replayDueAt(tl, s.replayDue)?.pid
								: undefined;
						const team =
							pid === undefined
								? undefined
								: game.roster.find((r) => r.pid === pid)?.team;
						if (team !== undefined) {
							s.wipeSide = team;
						}
					}
					// (And between clips of a highlight reel, and the key plays: down
					// to black out of one, up out of it into the next.)
					apart(() => {
						const o = dipOf({
							replay: !!replay,
							near:
								cut === undefined || between ? Infinity : Math.abs(s.t - cut),
							keyDip: Math.max(s.keyDip, s.keyHold),
							now,
							keyOut: clockSeg
								? clockSeg.over
									? 0
									: Math.min(
											1,
											Math.max(
												0,
												1 - (clockSeg.endsAt - room) / CONDENSED_OUT_MS,
											),
										)
								: p.keyPlan &&
									  !reel &&
									  !pc.follower &&
									  !pc.paused &&
									  // (Run on through what comes after it, but for the last of them
									  // till the next part of the game is in.)
									  (!p.through ||
											(!more &&
												segmentAt(p.keyPlan, s.t).at === p.keyPlan.at(-1)))
									? keyOutAt(
											p.keyPlan,
											s.t,
											s.pace,
											p.keyMore,
											p.keyQuick ? CONDENSED_OUT_MS : undefined,
										)
									: 0,
							...(p.keyQuick ? { keyIn: CONDENSED_IN_MS } : {}),
							also:
								replay || between
									? 0
									: Math.max(clipDipAt(tl, s.t), titleDipAt(tl, s.t)),
						});
						darkAndPace(
							s,
							sprites,
							o,
							flash,
							s.wipe,
							replay ? replay.at : s.t,
							dt,
							now,
						);
						if (screen) {
							screen.dark = o >= AS_BLACK;
							screen.unseen = !!warm && screen.dark;
						}
						gameStepped(
							steps,
							now,
							replay ? replay.at : s.t,
							replay ? pc.rate * REPLAY_SPEED : s.pace,
							!still &&
								!staging &&
								!reel &&
								!warming &&
								!pc.cover &&
								o < AS_BLACK,
						);
						const ballAt = project(cam, moment.ball);
						say({
							k: "over",
							dip: o,
							flash,
							veiled: cardOnly,
							sting,
							side: s.wipeSide,
							replay: !!replay,
							ball: { x: ballAt.x / fw, y: ballAt.y / fh },
							w,
							h,
						});
						// The crowd on its feet after a big play, arms going up and out -
						// and the whole way through a tight finish.
						const crowd = crowdAt(tl, moment.t, life);
						crowdLagAt(tl, moment.t, life, s.crowdLag);

						let shotText = "";
						// (The bug's: in its last seconds, tenths - see shotClockText.)
						let bugShot = "";
						let clockText = "";
						// (Over: FINAL where the clock was, and no period; between two,
						// END Q1 - or HALF.)
						const final = !staging && isFinal(tl, s.t);
						const inBreak = resting || (!staging && !final && isBreak(tl, s.t));
						const ended = final || inBreak;
						// (Between two, the one the picture is after: the page can be on into
						// the next by then.)
						// (Or past a line the page has yet to put up: see show.ts goesBy.)
						const cursorAt = reel ? pc.cursor : goesBy(s, pc);
						const after = resting
							? onClock?.seg.rest?.period
							: (inBreak || cursorAt > pc.cursor) && p.clocks
								? periodAt(p.clocks, s.t)
								: undefined;
						const period =
							after === undefined ? pc.period : periodText(after, p.numPeriods);
						if (ended !== s.ended) {
							s.ended = ended;
							say({ k: "ended", on: ended });
						}
						// (When it is in the game, for what its teams have so far.)
						const teamGameT = resting ? s.gameT : s.t;
						const late =
							!staging &&
							!!p.clocks &&
							finalStretchAt(p.clocks, s.t, p.numPeriods);
						if (late !== s.late) {
							s.late = late;
							say({ k: "late", on: late });
						}
						if (final) {
							clockText = finalText(pc.period);
						} else if (inBreak) {
							clockText = breakText(period, p.numPeriods);
						} else if (p.clocks) {
							const game = gameClockAt(p.clocks, s.t);
							const shot = shotClockAt(p.clocks, s.t);
							const elam = p.clocks.elam;
							// (An Elam Ending: no clock - the score to play to.)
							clockText =
								elam && s.t >= elam.t
									? `TARGET ${elam.target}`
									: game === undefined || !Number.isFinite(game)
										? ""
										: formatGameClock(game);
							shotText =
								shot === undefined ? "" : String(Math.ceil(shot - 1e-6));
							bugShot = shot === undefined ? "" : shotClockText(shot);
						}
						if (onClock) {
							// (On the second, the bug's: none left between two periods, or at the
							// end - and not before - and an Elam Ending without one.)
							const elam = p.clocks?.elam;
							const left = ended
								? 0
								: p.clocks && !(elam && s.t >= elam.t)
									? gameClockAt(p.clocks, s.t)
									: undefined;
							const clock =
								left === undefined || !Number.isFinite(left)
									? ""
									: formatGameClock(
											ended
												? 0
												: left < 60
													? Math.max(0.1, Math.floor(left))
													: left,
										);
							if (heard.timeSaid !== `${period} ${clock}`) {
								heard.timeSaid = `${period} ${clock}`;
								say({ k: "time", q: period, clock });
							}
						}
						// (The arena's own boards, painted again for each: run through, not every
						// frame.)
						if (!lapse || now - boards.at >= LAPSE_BOARDS_MS) {
							boards = {
								at: now,
								clock: clockText,
								shot: lapse ? "" : shotText,
							};
						}
						// (The way the ball faces worked out a little ahead, each frame -
						// see warmFaces.)
						const warmFrom = performance.now();
						if (!staging) {
							warmFaces(tl, 1);
						}
						// (Under the pregame show already: none of them wanted yet.)
						if (!staging) {
							// (Run through, those of where that ends.)
							stridesSoon(tl, landsT ?? s.t, nextPlan ?? p.keyPlan);
						} else if (game.underShow) {
							stridesSoon(game.underShow, game.underShow.from ?? 0, undefined);
						}
						const warmMs = performance.now() - warmFrom;
						const pt = lk.paint;
						const cr = lk;
						const drawStart = performance.now();
						// (Onto the stage a title is presented on: black till those up there
						// are made ready, a few of them a frame.)
						const making =
							!!stage && !!card && moment.t - stage.t0 < TITLE_MADE_MS;
						if (making && stageFor !== stage) {
							stageFor = stage;
							stageSeen = false;
						}
						const unready = making && (!stageSeen || (gpu?.behind ?? 0) > 0);
						if (unready) {
							s.keyHold = now;
							stageSeen = true;
						}
						const black =
							o >= 0.999 || flash >= 0.999 || s.wipe.hold === now || unready;
						const building = card && stills?.now(crowd, now);
						const frame: Frame = {
							ctx,
							scratch,
							sprites,
							cam,
							moment,
							tl,
							roster: game.roster,
							bodyFor: bodyOfPid,
							// (A scene of its own changing what somebody wears as it goes -
							// a draft pick's cap put on: see authored.ts.)
							lookFor: stage
								? (pid: number) =>
										champLook(pid, lookOf(pid), lk.champs[stage.side])
								: p.authored?.lookAt
									? (pid: number) =>
											p.authored!.lookAt!(pid, moment.t, lookOf(pid))
									: lookOf,
							padColor: p.homePad,
							lineInk: p.lineInk,
							collegeLines: p.collegeLines,
							apron: p.apron,
							warmups: p.warmups,
							shotClock: boards.shot,
							score:
								staging && !resting
									? undefined
									: scoreBy(p.points, pc.score, pc.cursor, cursorAt),
							...(p.fouls && teamGameT !== undefined
								? { fouls: foulsAt(p.fouls, teamGameT) }
								: {}),
							men:
								p.men && teamGameT !== undefined
									? menAt(p.men, teamGameT)
									: undefined,
							sums:
								p.men && teamGameT !== undefined
									? sumsAt(p.men, teamGameT)
									: undefined,
							clock: boards.clock,
							adTurn: p.clocks && adTurnAt(p.clocks, s.t),
							period,
							arena: {
								court: lk.floor,
								around: lk.around,
								crowd: pt.crowd,
								courtside: pt.courtside,
								table: pt.scorersTable,
								stanchion: pt.stanchion,
								basketPrint: pt.basketPrint,
								basketPads: pt.basketPads,
								adPlan: pt.adPlan,
								boards: pt.boards,
								jumbotron: pt.jumbotron,
								rafters: pt.rafters,
								...(pt.banners ? { banners: pt.banners } : {}),
								tableTop: pt.tableTop,
								tableFront: pt.tableFront,
								bench: [pt.bench0, pt.bench1],
								benchColors: pt.benchColors,
								chairCrest: pt.chairCrest,
								...(pt.bowl ? { bowl: pt.bowl } : {}),
								...(building ? { still: building } : {}),
							},
							crowd,
							crowdLag: s.crowdLag,
							now: life,
							textScale: tagScale(cam.viewW, dpr / art),
							cssPx: dpr / art,
							tagClear: s.covers,
							away: !!view || !!replay || !!stage,
							...(closeView ||
							stageCam?.deep ||
							shooter ||
							(view as { close?: boolean } | undefined)?.close
								? { soft: CLOSE_SOFT }
								: {}),
							...(bench ? { bench } : {}),
							...(way ? { way } : {}),
							crew: [...working.states, ...(scene?.cast ?? [])].flatMap(
								(st) => {
									const c = cr.crewLooks.get(st.pid);
									return c && !c.waiting
										? [
												{
													st,
													body: c.body,
													// (The champions' coach in their shirt, as they are.)
													look:
														stage && st.pid === -11 - stage.side
															? champLook(
																	st.pid,
																	c.look,
																	lk.champs[stage.side],
																	true,
																)
															: c.look,
													...(c.extra ? { extra: true as const } : {}),
												},
											]
										: [];
								},
							),
							crewAll: cr.crewLooks,
							...(staging && p.authored?.venue
								? { venue: p.authored.venue }
								: card && p.gym
									? { venue: p.gym }
									: {}),
							flashes: p.authored?.flashes
								? [...working.flashes, ...p.authored.flashes(moment.t)]
								: working.flashes,
							teamColors: p.teamColors,
							black,
							// (Its first frames, under black: see warming. And after them, held
							// black on - a clip's court till its play is staged -, the men not
							// made ready yet made ready all the same: left till the picture came
							// up they were not only a freeze as it did, the start was never over
							// - see SETTLED_ON_TIME - and a phone's staging waited out all of
							// START_HELD_MOST_MS on them, 15 s of a recap's card.)
							...(warm || unready || (black && !!gpu && gpu.behind > 0)
								? { warm: true }
								: {}),
							...(tl.title &&
							card &&
							!staging &&
							moment.t > tl.title.t0 - TITLE_AHEAD_MS
								? {
										title: {
											stage: tl.title,
											t: moment.t,
											on: !!stage,
											trophy: lk.trophyShape,
											...(lk.titleWall
												? { wall: lk.titleWall(tl.title.side) }
												: {}),
										},
									}
								: {}),
						};
						// The step of detail (see detail.ts): a step up only at a quiet
						// moment - black, the pregame, a break, a dead ball (the game clock
						// stopped) - and the pictures on the card sent again at it.
						if (card) {
							const still =
								!!p.clocks &&
								gameClockAt(p.clocks, s.t) === gameClockAt(p.clocks, s.t + 1);
							if (detailFrame(now, frame.black || staging || ended || still)) {
								picturesAgain();
							}
						}
						// In close on a man on a long lens (the lead-in's - see leadIn.ts):
						// on the card, everything but him drawn small and made soft
						// first, him sharp over it (see gpu/focus.ts).
						if (card) {
							const soon = staging || replay ? undefined : tightSoon(tl, s.t);
							card.holdClose = [
								...game.closeOn,
								...(soon === undefined ? [] : [soon]),
							].flatMap(
								(pid) =>
									(
										lk.heads.get(pid)?.sprite ??
										lk.crewLooks.get(pid)?.look.head
									)?.deep ?? [],
							);
						}
						// (A title's stage on one: all who are on it, and those kneeling right
						// in front of it.)
						const focusOn =
							stage && stageCam
								? titleFocus(
										stage,
										stageCam.deep,
										[...moment.players, ...working.states],
										pressHere(),
									)
								: (view as { focus?: number | readonly number[] } | undefined)
										?.focus;
						let cardFrame = frame;
						if (card && focusOn !== undefined && !frame.black && !frame.warm) {
							const { gl } = card;
							const fo = focusOnto(gl, fw, fh);
							if (fo) {
								const [back, front] = focusSplit(
									frame,
									focusOn,
									fo,
									stageCam?.deep === "two",
								);
								try {
									card.target = fo.fb;
									card.targetFor = "focus";
									gl.bindFramebuffer(gl.FRAMEBUFFER, fo.fb);
									const drew = prepGpu(card, back, fo.w, fo.h)();
									card.target = undefined;
									card.targetFor = undefined;
									gl.bindFramebuffer(gl.FRAMEBUFFER, null);
									if (drew) {
										focusSoften(gl, fo, fw * (stage ? TITLE_SOFT : FOCUS_SOFT));
										cardFrame = { ...front, venue: focusVenue(fo) };
									}
								} catch (error) {
									logLine(`close-up focus failed: ${String(error)}`);
								} finally {
									card.target = undefined;
									card.targetFor = undefined;
									gl.bindFramebuffer(gl.FRAMEBUFFER, null);
								}
							}
						} else if (card) {
							focusIdle(card.gl, now);
						}
						const go = card ? prepGpu(card, cardFrame, fw, fh) : undefined;
						const prepped = performance.now();
						const show = (shownAt: number) => {
							const from = performance.now();
							// (Something the card can't take - a floor picture from a site
							// that won't let it be read back, which the card is never let
							// have: today's drawing, from this frame on.)
							let failed = false;
							let drawnOn = false;
							if (card) {
								try {
									const copied = showOn(card, canvas, pc.size, fw, fh);
									drawnOn = !!go?.();
									// (Off the page: its black and its white in the picture - see
									// gpu/veil.ts.)
									if (cardOnly && drawnOn) {
										drawVeil(card.gl, fw, fh, o, flash);
									}
									if (copied && drawnOn) {
										gameShown(card, ctx, fw, fh);
									}
								} catch (error) {
									failed = true;
									logLine(
										`graphics card can't draw it (${String(error)}): today's drawing`,
									);
								}
							}
							if (card && !drawnOn) {
								// (The card lost: today's drawing from the next frame.)
								gpu = undefined;
								if (!failed) {
									logLine("graphics card lost: today's drawing");
								}
								pacing.fixed = false;
							}
							// (Off the page: on the card or not at all - today's drawing is
							// the page's, and so is the court, from here on. As it is with
							// the card short of its own way of drawing what is laid over
							// the men (see gpu/pen.ts): what that leaves to today's drawing
							// is the page's too.)
							if (cardOnly && (!gpu || (card && card.on.penGl === null))) {
								handBack(gpu ? "no pen on the card" : "card lost");
								return;
							}
							if (!card || failed) {
								drawFrame(frame);
							}
							// The lead-in's headshots of the starters, off the 3D men -
							// before their graphic is up, never seen (see leadInHeads.ts).
							if (card && drawnOn && !failed) {
								shootHeads(card, frame, performance.now());
								stills?.step(frame, performance.now());
								if (game.fineAfterShow && !staging) {
									game.fineAfterShow = false;
									const [sheets, hair, close] = fineLetGo(card);
									if (sheets + hair + close > 0) {
										logLine(
											`the pregame show's close-ups let go of: ${sheets} lettering sheets, ${hair} heads of hair, ${close} heads' close-up parts`,
										);
									}
								}
							}
							const done = performance.now();
							// WHAT IS MADE OF IT ONCE IT IS SEEN: now - or, worked out ahead
							// of the screen, once the page says it was (`how`: what it took
							// the page, and whether it came too late - see
							// far/aheadOfScreen.ts).
							const came = (shownAt: number, how?: Parameters<Came>[1]) => {
								// (Its first frames, under black: coming in on time now? - see
								// warming.)
								if (warm && drawnOn && warming) {
									const since = shownAt - (warm.at ?? warm.from ?? shownAt);
									warm.onTime =
										warm.at !== undefined && shownAt - warm.at <= WARM_GAP_MS
											? warm.onTime + 1
											: 0;
									warm.at = shownAt;
									// (The first of them done: all it took the page, after it.)
									warm.first ??= performance.now();
									// (And nothing still being made for it - a program, the
									// men's heads, their faces still to come in, the arena -
									// drawn the first time under black too: see gl.ts
									// stillMaking, gpu/scene.ts Scene.coming.)
									// (The arena, and the crowd's faces - the building painted
									// again with them - waited for longer: see WARM_ARENA_MS.)
									// (Or, on a device that only has the building as one picture,
									// that: see stillTaker.ts.)
									const round = gpu?.coming ?? stills?.coming();
									const arena =
										round ??
										(!lk.faced && detailNow().crowd && crowdFacesComing()
											? "crowd's faces"
											: undefined);
									const making =
										makingNow() ?? (lk.headsWait ? "heads with depth" : arena);
									const on = making ?? "its frames";
									warm.on.set(on, (warm.on.get(on) ?? 0) + since);
									if (
										(warm.onTime >= WARM_ON_TIME && !making) ||
										shownAt - warm.first >=
											(lk.headsWait
												? touch
													? WARM_HEADS_TOUCH_MS
													: WARM_HEADS_MS
												: arena
													? round
														? WARM_ARENA_MS
														: WARM_FACES_MS
													: WARM_MOST_MS)
									) {
										warming = undefined;
										headsLet();
										logLine(
											`made ready on the graphics card under black in ${((shownAt - (warm.from ?? shownAt)) / 1000).toFixed(1)} s${making ? ` (${making}${arena && arena !== making ? `, ${arena}` : ""} still being made)` : ""}: ${[...warm.on].map(([on, ms]) => `${on} ${(ms / 1000).toFixed(1)}`).join(", ")}`,
										);
									}
								}
								if (!warming && !staging && !warm) {
									clipSeen = true;
								}
								if (!warming && !saidShown) {
									saidShown = true;
									upAt = shownAt;
									game.pictureUp = true;
									say({ k: "shown" });
								}
								// (And then settled: see SETTLED_ON_TIME.)
								if (saidShown && !saidSettled) {
									settledOnTime =
										settledAt !== undefined &&
										shownAt - settledAt <= WARM_GAP_MS
											? settledOnTime + 1
											: 0;
									settledAt = shownAt;
									if (settledOnTime >= SETTLED_ON_TIME && !makingNow()) {
										saidSettled = true;
										logLine(
											`the picture settled ${((shownAt - upAt) / 1000).toFixed(1)} s after it came up`,
										);
										say({ k: "settled" });
									}
								}
								// (The page's work in the frame itself.)
								const work =
									done - (early ? from : began) - (card?.waited ?? 0);
								const others = poses.others();
								poses.worked(work + (early ? prepped - began : 0));
								// On the card: its picture a size coarser if the card is what
								// keeps frames apart, finer if there is time (see adjustCard).
								// (And now and then, the card's own time on a whole frame: how
								// fine a picture it has time for.)
								const whole =
									card?.whole && card.whole.at > wholeSeen
										? card.whole
										: undefined;
								if (whole) {
									wholeSeen = whole.at;
									// (And for a step of detail on trial for the card - on the
									// frames the picture's size is judged on, not while the phone
									// wakes up: see cardAway.)
									if (
										cardRes.keep === "game" &&
										!still &&
										!warm &&
										shownAt >= cardRes.wake
									) {
										detailCardReading(shownAt, whole.ms, whole.px);
									}
								}
								// (The page out of sight since the frame before: its first frames
								// back not judged, and a step coarser just before it went undone -
								// see cardAway.)
								if (
									card &&
									lastShownAt !== undefined &&
									awayIn(lastShownAt, shownAt)
								) {
									const step = cardRes.step;
									if (
										cardAway(
											cardRes,
											shownAt,
											!!step && awayIn(step.at, step.at + CARD_KEEP_MS),
										)
									) {
										logLine(
											`picture back to ${Math.round(cardScale(cardRes) * 100)}%: the page went out of sight just after`,
										);
									}
								}
								lastShownAt = shownAt;
								if (
									card &&
									!still &&
									!warm &&
									cardShownAt !== undefined &&
									// (Nor in close on a man, more of him to paint: how the game is
									// drawn from then on not decided on a few seconds of that.)
									!closeView &&
									!shooter &&
									!benchStep() &&
									// (Nor on a computer with a game being built beside the page:
									// see resolution.ts CEIL_KEY_COMPUTER.)
									(touch || !buildingNow())
								) {
									// (The page's: its work on the frame, worked out ahead or
									// not, and the browser's own on the page after the frame
									// before - see aheadHeld. Without that, frames 19 ms apart
									// with the page on them 15 of it read as the card's, and
									// the picture went coarser for nothing: Alex's phone,
									// 2026-12-02. And the other games' on the page with it.)
									// (Worked out off the page: only what it took the page to hand
									// the card its frame - or, come too late, all of the wait.)
									const all = how
										? how.late
											? shownAt - cardShownAt
											: how.work
										: work +
											(early
												? prepped - began + Math.max(aheadHeld, others)
												: others);
									const was = cardRes.level;
									const notPixelsWas = cardRes.notPixels;
									if (
										adjustCard(
											cardRes,
											shownAt - cardShownAt,
											all,
											shownAt,
											whole,
											beat,
											frameMs(),
										)
									) {
										logLine(
											`picture ${cardRes.level > was ? "coarser" : "finer"}: ${Math.round(cardScale(cardRes) * 100)}% of the screen's pixels across (${cardRes.why})`,
										);
									}
									// (The card slow on what it draws, not its pixels: the step of
									// detail's to answer - the game's picture only, not a scene's
									// of its own - see detail.ts.)
									const np = cardRes.notPixels;
									if (np && np !== notPixelsWas && cardRes.keep === "game") {
										detailCardSlow(shownAt, np.ms, np.px);
									}
								} else if (card) {
									cardHeld(cardRes, shownAt);
								}
								cardShownAt = card && !still ? shownAt : undefined;
								// (The card's time on a frame looked at sooner while the
								// picture's size is in question - see resolution.ts trial.)
								if (card) {
									card.soon =
										cardLooking(cardRes, shownAt) ||
										(cardRes.keep === "game" && detailCardLooking(shownAt));
								}
								if (benchStep()?.free) {
									benchTick(
										shownAt,
										work,
										staging ? "pregame" : (shotName ?? "play"),
										whole?.ms,
									);
								}
								if (meter) {
									const game = drawStart - began;
									meterTick(
										meter,
										sayFps,
										shownAt,
										work,
										card
											? {
													// (Worked out ahead, all of it; the game's part: the
													// moment, the way the ball faces worked out ahead, the
													// rest.)
													...(early
														? {
																ahead: prepped - began,
																held: aheadHeld,
																other: aheadOther,
															}
														: missed
															? {
																	ahead: missed.ahead,
																	held: missed.held,
																	other: missed.other,
																}
															: {}),
													eval: evalMs,
													warm: warmMs,
													step: stepMs,
													game: game - evalMs - warmMs - stepMs,
													...card.ms,
													// (Waited for the card, to time it: see meter.ts.)
													timed: card.waited,
												}
											: { game, draw: done - drawStart },
										{
											gpu: !drawn || (gpu && !card) ? undefined : !!card,
											// (No more than the screen asks for: see screenBeat.ts.)
											fps: Math.min(pacing.fps, Math.round(1000 / beat.ms)),
											w: fw,
											h: fh,
											sheet: card?.sheet,
											card: card?.card,
											faces: card?.faces,
											men: card?.menCount,
											whole: card?.whole,
											cardSpeed: card?.speedMs,
											board: card?.boardSent,
											clocks: card?.clocksSent,
											where: `${
												staging
													? "pregame"
													: `${pc.period || "?"} at ${(s.t / 1000).toFixed(0)} s${shotName ? ` · ${shotName}` : ""}`
											}${warm ? " · under black, made ready" : ""}`,
											shot: staging ? "pregame" : shotName,
											gl: gpu ? glCount : undefined,
											still,
											gap: missed ? missedText(missed) : undefined,
											by:
												how &&
												(how.late
													? "not worked out in time"
													: how.work > 1000 / FAST
														? "the page"
														: "not the page"),
										},
									);
								}
							};
							if (screen) {
								screen.came = came;
							} else {
								came(shownAt);
							}
						};
						if (early && ahead) {
							ahead.draw = show;
							ahead.spent = prepped - began;
							ahead.evalMs = evalMs;
							ahead.parts = card?.ms;
							ahead.men = card?.menCount;
						} else {
							show(now);
						}
						if (
							!still &&
							!card &&
							adjust(
								res,
								h * dpr,
								dt,
								performance.now() - drawStart,
								now,
								sprites.spent,
								1000 / pacing.fps,
								meshReady() ? MESH_FIXED : 0,
							)
						) {
							// Sprites drawn for the old size are no use at the new one - let
							// go of now.
							releaseSprites(sprites);
							sprites = makeSpriteCache();
							sprites.budget = SPRITE_BUDGET_MS;
							sprites.farm = farm;
						}
						// (What the court is doing on this device, for a capture of the
						// log - see court3dReport.)
						doing.rows = fh;
						doing.art = Math.round(art * 100) / 100;
						doing.dpr = dpr;
						doing.coarser = card ? cardRes.level - cardRes.top : res.coarser;
						doing.changes = card ? cardRes.changes : res.changes;
						doing.drawMs = res.drawMs;
						doing.fine = sprites.fine === true;
						doing.fps = pacing.fps;
						doing.kept = sprites.kept.size;
						// Time to spare, at the finest picture: poses in finer steps.
						sprites.fine = fineNow(
							sprites.fine === true,
							fine,
							res,
							pacing.fps === FAST,
							now,
							FINE_ON_MS,
						);

						// Each side's fouls this period - or BONUS - in the bug's order,
						// visitors first (the marks are in box score order, home first).
						const f = frame.fouls;
						say({
							k: "bug",
							now: {
								clock: clockText,
								shot: bugShot,
								low: bugShot !== "" && Number(bugShot) < SHOT_LOW,
								fouls:
									f &&
									(([1, 0] as const).map((k) =>
										f.bonus[k] ? "BONUS" : `FOULS ${f.fouls[k]}`,
									) as [string, string]),
								counts: f && [f.fouls[1], f.fouls[0]],
								bonus: f && [f.bonus[1], f.bonus[0]],
								ball: offenseAt(tl, s.t),
								note: noteAt(tl, s.t),
							},
						});
					});
				});
				return false;
			})
		) {
			return;
		}
	};

	// (What it is doing, told the page as it changes.)
	let doingSaid = "";
	const sayDoing = () => {
		const text = doingText();
		if (text !== doingSaid) {
			doingSaid = text;
			say({ k: "doing", text });
		}
	};
	sayDoing();
	const doingTimer = setInterval(sayDoing, DOING_SAY_MS);
	// (Paused, under a test of the card - see bench.ts: the moment it is
	// paused on drawn at the full rate, the same for each way it is drawn.)
	const stillNow = () => {
		const s = play.current;
		return heard.controls.paused && !s.stepping && !s.replay && !benchOn();
	};
	// (The time held not a frame late: neither for the log nor for the
	// picture's size.)
	const resumed = (now: number) => {
		cardShownAt = undefined;
		if (meter) {
			meterHeld(meter, now);
		}
	};
	const beatIs = (ms: number, now: number) => {
		cardBeat(cardRes, now);
		logLine(
			ms > USUAL_BEAT_MS
				? `the phone or browser holds the screen to ${Math.round(1000 / ms)} frames a second, whatever is drawn, as Low Power Mode does: the picture's size kept`
				: "the screen back to 60 frames a second",
		);
	};
	if (screen) {
		screen.beatIs = beatIs;
	}
	const testOver = () => {
		// (The card's test over: said to the page - see gpu/bench.ts.)
		if (heard.testing && !benchOn()) {
			heard.testing = false;
			say({ k: "testing", on: false });
		}
	};
	const stopAhead =
		f.ahead &&
		runAhead({
			seen: heard.seen,
			screen: f.ahead.screen,
			pacing,
			held: () => heard.controls.held,
			resumed,
			still: stillNow,
			send: f.ahead.send,
			// (All of it one after the other: what the card is told of it is
			// only written down here, and told it when it is to be seen.)
			tick: (at, slip, draw, still) => {
				testOver();
				// (How far behind its moment is: see `lag`.)
				lag = slip;
				if (!draw || !gpu) {
					tick(at - slip, draw, still);
					return;
				}
				const a: NonNullable<typeof ahead> = { at, held: 0 };
				ahead = a;
				tick(at - slip, true, still, true);
				ahead = undefined;
				a.draw?.(at);
			},
		});
	const stop =
		stopAhead ??
		runFrames({
			seen: heard.seen,
			pacing,
			held: () => heard.controls.held,
			beat,
			beatIs,
			resumed,
			still: stillNow,
			tick: (now, draw, still) => {
				testOver();
				const a = ahead;
				ahead = undefined;
				// (Asked for after the frame before, and never begun.)
				const unbegun = aheadNext !== undefined;
				clearTimeout(aheadNext);
				aheadNext = undefined;
				clearTimeout(otherNext);
				aheadOther = other;
				other = 0;
				const most = otherMost;
				otherMost = 0;
				const heads = lk.headsIn - headsSeen;
				headsSeen = lk.headsIn;
				const step = benchStep();
				lag = 0;
				if (draw && !still && !step) {
					frameTold(tally, now, a, frameMs());
				}
				pacing.before = a?.spent;
				if (pacing.fps !== paceTold) {
					paceTold = pacing.fps;
					logLine(
						paceTold === FAST
							? "back to 60 frames a second"
							: `an even ${paceTold} frames a second: ${Math.round(100 * (pacing.even?.late ?? 0))}% of them late at 60`,
					);
				}
				if (!draw || !gpu || (step && !step.ahead)) {
					tick(now, draw, still);
					return;
				}
				// (Worked out ahead for a frame long gone - the page hidden a
				// while, say: this one worked out now - and what kept the page
				// meanwhile told with it, if it is slow.)
				if (a && now - a.at < AHEAD_STALE_MS) {
					a.draw?.(now);
					// (Come late: the next one's moment not jumped on to - see
					// pace.ts lateNow. Held still, there is nothing to jump.)
					if (!still && !step) {
						lag = lateNow(now - a.at);
					}
				} else {
					// (Not over the page out of sight: no slow frame then - see
					// meter.ts.)
					missed =
						(a || unbegun) && !awayIn(a ? a.at - frameMs() : aheadAsked, now)
							? {
									ahead: a?.spent ?? 0,
									...(a?.parts
										? { parts: { eval: a.evalMs ?? 0, ...a.parts } }
										: {}),
									fresh: a?.men?.fresh ?? 0,
									held: a ? a.held : now - aheadAsked,
									other: a ? aheadOther : 0,
									most: a ? most : 0,
									heads,
								}
							: undefined;
					tick(now, draw, still);
					missed = undefined;
				}
				const next = now + frameMs() - lag;
				// (Under test, in the frame itself: what the card is to draw
				// sent on its way first.)
				if (step?.flush) {
					gpu?.gl.flush();
					ahead = { at: next, held: 0 };
					tick(next, true, still, true);
					return;
				}
				const asked = performance.now();
				aheadAsked = asked;
				aheadNext = setTimeout(() => {
					aheadNext = undefined;
					// (How long the page's thread was kept on other things -
					// the page's own drawing, a part of the game coming in, the
					// browser cleaning up - before this frame could be begun.)
					aheadHeld = performance.now() - asked;
					ahead = { at: next, held: aheadHeld };
					tick(next, true, still, true);
					// (Only where the frame rate is looked at: see meter.ts.)
					if (meter) {
						otherAt = performance.now();
						otherNext = setTimeout(otherWatch, OTHER_EVERY_MS);
					}
				}, 0);
			},
		});
	return () => {
		clearTimeout(aheadNext);
		clearTimeout(otherNext);
		clearInterval(doingTimer);
		menUntil.abort();
		headsLet();
		stop();
		detailDone();
		poses.leave();
		releaseSprites(sprites);
		farm?.stop();
		uncounted?.();
		if (gpuMade) {
			// (How much, as near as the meter's count can tell - see
			// glCount.ts.)
			const held = () =>
				glCount ? glCount.held.pics + glCount.held.points : 0;
			const had = held();
			const { on } = gpuMade;
			stills?.drop();
			const n = dropGpu(gpuMade);
			// (Other games still on it: only what was this one's own.)
			const left = on.games.size > 0 ? held() : 0;
			logLine(
				`the card let go of ${n} things${glCount ? ` (${Math.round((had - left) / 1e6)} MB)` : ""}`,
			);
		}
	};
};
