import { blobOf, type PicCanvas } from "./canvases.ts";
import type { CourtStyle, ScoreBugStyle } from "../../../../common/types.ts";
import {
	isCollegeGid,
	isSchoolTid,
	sidOfTid,
} from "../../../../common/college.ts";
import { schoolCourtColors } from "../../../../common/courtMarks.ts";
import { schoolConfWL } from "../../../../common/collegeTypes.ts";
import { adsFor } from "./arenaAds.ts";
import {
	useCallback,
	useEffect,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
	type ReactNode,
} from "react";
import { helpers } from "../../../util/helpers.ts";
import { useLocal } from "../../../util/local.ts";
import type { ArenaLooks, ReplayLooks } from "../../../../common/types.ts";
import { weekdayName } from "../../../../common/calendarDates.ts";
import LiveCourt from "../LiveCourt.tsx";
import {
	paintBench,
	paintBoards,
	courtsideFor,
	FLOOR_EDGE,
	paintStanchionAd,
	paintStanchionPanel,
	paintBanners,
	paintRafters,
	paintStands,
	paintTable,
	teamColor,
} from "./arena.ts";
import { scorersTableFor } from "./scorersTable.ts";
import { GameSound } from "./sound/engine.ts";
import { bankBytes, forgetBank, loadBank, soundEraOf } from "./sound/bank.ts";
import { readPack } from "./sound/pack.ts";
import { setBallSeason } from "./gameBall.ts";
import { keepSoundAwake, wakeSound } from "./sound/context.ts";
import { onSoundVolume, soundVolume, useSound } from "./sound/setting.ts";
import {
	CAM_HOLD,
	CAM_PAN,
	courtFit,
	dodgeFor,
	followOn,
	makeCamera,
	MAIN_RIG,
	operate,
	project,
	zoomedOn,
	type Camera,
	type Cover,
	type Rig,
} from "./camera.ts";
import { courtTexture, type CourtPicture } from "./courtTexture.ts";
import { type FloorAround, floorAround } from "./floorAround.ts";
import { useWideFloor } from "../useWideFloor.ts";
import {
	adjust,
	adjustCard,
	cardAway,
	cardHeld,
	CARD_KEEP_MS,
	CARD_SCALES,
	cardLooking,
	fineNow,
	makeCardRes,
	makeFine,
	makeResolution,
	sizeCanvas,
	sizeCard,
} from "./resolution.ts";
import { FAST, makePace } from "./pace.ts";
import { makeFarm } from "./farm.ts";
import { shoeArtOf } from "./shoeArt.ts";
import { useShoeArts } from "./useShoeArts.ts";
import {
	glReady,
	makeScratch,
	makeSpriteCache,
	releaseSprites,
} from "./sprite.ts";
import {
	buildClocks,
	finalStretchAt,
	formatGameClock,
	gameClockAt,
	shotClockAt,
} from "./clock.ts";
import { clipDipAt, type CourtTimeline } from "./director.ts";
import { crewAt, crewBody, crewFor, type CrewMember } from "./crew.ts";
import {
	headColors,
	headsDeepMade,
	holdLaterHeads,
	loadFaceTex,
	loadHead,
	profileOf,
	type HeadSprite,
} from "./faces.ts";
import {
	loadMesh,
	MESH_KINDS,
	meshLocals,
	meshReady,
	type ShoeShape,
} from "./meshBody.ts";
import { HEM_TODAY, shortsFlareFor } from "./shortsEra.ts";
import { STAFF_ON } from "./staffWear.ts";
import { STREET_ON, STREET_THIGH } from "./streetWear.ts";

const MESH_HEAD = MESH_KINDS.includes("head");
// How much of posing a man drawn as one no coarser picture makes quicker
// (see resolution.ts adjust): his points, skinned and set on the screen.
const MESH_FIXED = 0.6;
import { arenaSpecFor } from "./arenaSpec.ts";
import {
	type NeutralHost,
	neutralBowlKey,
	neutralHost,
	siteOf,
} from "./neutralSite.ts";
import { makeJumbotron } from "./jumbotron.ts";
import {
	crowdFaces,
	crowdFacesComing,
	crowdFacesMade,
	type CrowdFace,
} from "./crowdFaces.ts";
import {
	arenaBowlKey,
	type Bowl,
	bowlLoaded,
	collegeBuilding,
	loadBowl,
} from "./bowlData.ts";
import { fanLooks, paintFanPool, seatCrowd } from "./bowlFans.ts";
import { type HouseNight, houseEnergy, houseFill } from "./houseNight.ts";
import {
	dropGpu,
	fineLetGo,
	headsReady,
	type GpuScene,
	gpuScene,
	prepGpu,
} from "./gpu/scene.ts";
import {
	focusIdle,
	focusOnto,
	focusSoften,
	focusSplit,
	focusVenue,
} from "./gpu/focus.ts";
import {
	type Band,
	type BandSoon,
	bandDrop,
	bandIfDone,
	bandRows,
	cutHead,
	headshotCamera,
	headshotFrame,
	readBandSoon,
	SHOT_H,
	SHOT_W,
	type Target,
	targetDrop,
	targetOf,
} from "./leadInHeads.ts";
import { OPEN_HOLD, STARTERS_AT } from "./leadIn.ts";
import { LOOK } from "./gpu/look.ts";
import { benchOn, benchStep, benchTick } from "./gpu/bench.ts";
import {
	makeMeter,
	meterHeld,
	meterTick,
	type Missed,
	missedText,
} from "./gpu/meter.ts";
import { boardFetch } from "./gpu/scoreboard.ts";
import { gpuHere, meterHere } from "./gpu/setting.ts";
import { inGym, practiceGymOf, useGymVenue } from "./teamDay/gymGame.ts";
import { glCounted } from "./gpu/glCount.ts";
import { stillMaking } from "./gpu/gl.ts";
import {
	menAhead,
	menAheadFailed,
	menAheadLast,
	menMadeAhead,
} from "./gpu/men.ts";
import { onBetweenFailed } from "./betweenFrames.ts";
import { betweenFrames, timeLeft } from "./betweenFrames.ts";
import { possessionSimHere } from "./possession/setting.ts";
import { switchesOf } from "./switches.ts";
import { playsHere } from "./floor/setting.ts";
import {
	gearFor,
	hemFor,
	kitsFor,
	shade,
	casualClothes,
	type Look,
} from "./figure.ts";
import type { PlayerFace } from "../../../util/playerFaces.ts";
import { headbandWorn } from "./gearEra.ts";
import { bareFace } from "./offCourt.ts";
import {
	courtRosterOf,
	courtTeamsOf,
	introKindOf,
	startersOf,
} from "./courtInput.ts";
import { dressKit } from "./kitArt.ts";
import { logoPicture } from "./logoPicture.ts";
import { toWorker } from "../../../util/toWorker.ts";
import {
	bannerLogoURLs,
	bannersWantTrophy,
	LEAGUE_TROPHY,
	loadBannerFonts,
	styledBanners,
} from "./bannerStyle.ts";
import {
	COURT_H,
	COURT_W,
	rimX,
	type Side,
	switchedAt,
	withBaskets,
} from "./geometry.ts";
import { eventsMatchRoster } from "./rosterMatch.ts";
import { Caption, Overlays } from "./Overlays.tsx";
import {
	bugTeamOf,
	GameBug,
	PictureBox,
	PictureCanvas,
	standingOf,
} from "./Picture.tsx";
import {
	boxOf,
	type Box,
	captionOf,
	darkAndPace,
	dipOf,
	NARROW_W,
	runFrames,
	holdReady,
	setOpacity,
	showCaption,
	showWipe,
	useStaged,
	useStakes,
	useAdPictures,
	useFaces,
	useKitArts,
	useViewSize,
} from "./broadcast.ts";
import {
	pacedHere,
	spawnCourtWorker,
	stageCourt,
	stagingWantsMore,
	type Wants,
} from "./stageCourt.ts";
import { goesOn, partsOf, type Staged, stagedSpan } from "./parts.ts";
import { planPicks, type RecapPick } from "./recapPlays.ts";
import {
	stageWarmup,
	WARMUP_MS,
	warmupAim,
	warmupMoment,
	type Warmup,
} from "./pregame.ts";
import {
	makeFollow,
	heardAs,
	newerBuild,
	saidAs,
	sameStaging,
	stagedFully,
	type FollowReport,
	type Shown,
} from "./follow.ts";
import { freshReload } from "../../../util/freshReload.ts";
import {
	clipStopAt,
	lastHolder,
	makeWipe,
	onCursor,
	REPLAY_AFTER,
	stepPlay,
	wipeAt,
	type Replay,
} from "./playback.ts";
import {
	keyOutAt,
	planKeyPlays,
	segmentAt,
	type KeyPlaySettings,
	type KeySegment,
} from "./keyPlays.ts";
import {
	CONDENSED_IN_MS,
	CONDENSED_OUT_MS,
	planCondensed,
} from "./condensed.ts";
import { bodyOf, MESH_BUILD, type Body } from "./poses.ts";
import { physiqueOf } from "./ratings.ts";
import { glReport } from "./sculptGl.ts";
import {
	cameraText,
	type CameraSettings,
	getCamera,
	onCamera,
} from "./cameraSetting.ts";
import { CUT_JUMP, courtHears, makeHeard, playInput } from "./courtEnd.ts";
import {
	type Controls,
	type CourtSays,
	type End,
	makeWall,
	type PageSays,
} from "./wall.ts";
import type { BugRefs } from "./ScoreBug.tsx";
import {
	endFor,
	FOLLOW_RATES,
	followedAt,
	lensOf,
	ON_HIM_WIDTH,
	ownShot,
	standCamera,
	standOf,
} from "./cameraView.ts";
import { registerCaptureExtra } from "../../../util/syncDebugStore.ts";
import {
	carryFaces,
	nextStepAhead,
	offenseAt,
	showWhole,
	shownAt,
	stepOf,
	warmFaces,
} from "./evaluate.ts";
import { usePacing } from "./pacing.ts";
import { shotSpots } from "./shotSpots.ts";
import type { ShotSpot } from "../gamecast/shots.ts";
import {
	buildFouls,
	breakText,
	finalText,
	foulsAt,
	isBreak,
	isFinal,
	SHOT_LOW,
	shotClockText,
} from "./scoreBug.ts";
import { seriesLine } from "../gamecast/seriesLine.ts";
import { bugShown, type BugShown, useBugRefs, writeBug } from "./bugWriter.ts";
import { IntroCard, IntroTitle } from "./IntroCard.tsx";
import { onCard, type Authored } from "./authored.ts";
import { callAt, TITLE_MS } from "./intro.ts";
import {
	leadInTime,
	planShow,
	showAim,
	showEndsAt,
	warmAt,
	type ShowPlan,
} from "./pregameShow.ts";
import {
	LeadIn,
	type LeadInInfo,
	type LeadInKey,
	type LeadInStarter,
	type LeadInTeam,
} from "./LeadIn.tsx";
import type { GameLeader } from "../../../../worker/views/liveGameInfo.ts";
import {
	awayIn,
	copyLog,
	logLine,
	logParts,
	logRun,
	noteCut,
} from "./runLog.ts";
import { renderBegins, renderEnds, renderLong } from "./renderTime.ts";
import { fullsSeen, watchMemory } from "./memory.ts";
import { LINE_Y, lineSpan } from "./handshake.ts";
import {
	aimFor,
	arenaAim,
	arenaKindAt,
	ballWatchedAt,
	closeUpAim,
	crowdAt,
	crowdLagAt,
	cutAhead,
	newCrowdLag,
	drawFrame,
	type Frame,
	introAim,
	type Moment,
	momentAt,
	playAhead,
	replayAim,
	replayRig,
	type StandsPaint,
} from "./scene.ts";

// THE 3D COURT: the game as a broadcast - the home team's own floor, the
// players with their faces, a camera that follows the ball - acting out the
// play-by-play, in place of the 2D court when this device has chosen it.
//
// The whole game is staged up front (see director.ts), so playback is a clock
// running along that timeline. The page's playback cursor (events consumed)
// says where the clock may run to: the moment the next line happens. When the
// clock gets there, it asks the page for that line (onReady) - so the
// animation, not a timer, sets the pace, and every line's text appears as its
// play happens on screen.

// (3D games shown on this page so far - see the log's head.)
let gamesOnPage = 0;

// In close on a man, the building behind him this far out of focus
// (picture pixels - see drawFrame).
const CLOSE_SOFT = 1.1;
// On the card, on a long lens (see gpu/focus.ts): how far it is spread, a
// share of the picture's width.
const FOCUS_SOFT = 0.012;
// The lead-in's headshots taken only this far into it (ms): before the
// first of the starters' bars is up (see shootHeads).
const HEADS_UNTIL = STARTERS_AT - 800;
// (A side's taken, given up if not back off the card in this long, ms.)
const HEADS_BACK_MS = 3000;
// The lead-in's open still from this far in (ms, its own time): both
// teams' balls down, their names and the AT up (see LeadInOpen.tsx) - the
// card's first frames, each a freeze of the page's thread, begun under it
// only then (see tick). (Before OPEN_HOLD, where it waits for them.)
const OPEN_STILL = OPEN_HOLD - 100;
// The men made ahead meanwhile (see gpu/men.ts menAhead): so long after
// each frame of the page's (ms) - a sliver while the open moves, more with
// nothing to see but black.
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
// (The later heads held no longer than this, ms, from the scene's start:
// see laterHeads.)
const START_HOLD_MOST_MS = 45_000;
// (How its start is going, told the log this often, ms, no longer than
// this: see framesBegun.)
const START_SAY_MS = 2000;
const START_SAY_MOST_MS = 60_000;
// (A phone's game staged no further than the part on the screen till its
// start is over - the game itself on the screen this long, ms, or the first
// part in this long with no game on the screen: see stagingWants.)
const START_SETTLE_MS = 8000;
const START_PARTS_MOST_MS = 60_000;
// A court up, with no frame drawn on it this long (ms): told the log, with
// what holds it back - each time it has been this long again.
const NO_FRAME_SAY_MS = 5000;
// WHAT IS OVER THE PICTURE: the score bug along its foot (see boxOf, and
// camera.ts's dodgeFor).
const bugBoxOf = (wrap: HTMLElement | null, holder: HTMLElement | null) =>
	boxOf(wrap, holder?.firstElementChild);
// The score bug: what the camera keeps the man with the ball out from
// behind, and the tag under him too (see scene.ts).
const coversOf = (
	wrap: HTMLElement | null,
	holder: HTMLElement | null,
): Cover[] => [bugBoxOf(wrap, holder)].filter((b) => b !== undefined);

// THE PAGE'S END OF THE WALL (see wall.ts): what the page does with each
// message from the court - the score bug written, the sound played, what is
// over the picture shown, the play-by-play stepped on - with the callbacks
// and the setters of its latest render (`calls`). (Made once, out here: see
// usePainted.)
type PageCalls = {
	onReady: () => void;
	onJump: ((cursor: number) => void) | undefined;
	onLost: (() => void) | undefined;
	onCut: ((k: number) => void) | undefined;
	onShown: (() => void) | undefined;
	report: { current: Shown | undefined } | undefined;
	authored: Authored | undefined;
	setIntro: (intro: { call: number; on: boolean; title: boolean }) => void;
	setEnded: (on: boolean) => void;
	setLate: (on: boolean) => void;
	setTesting: (on: boolean) => void;
};
type El = { current: HTMLDivElement | null };
const pageHears = ({
	page,
	calls,
	sound,
	bugRefs,
	bugWas,
	wrapRef,
	bugRef,
	dipRef,
	flashRef,
	stingRefs,
	replayRef,
	gpuRef,
	meterRef,
	lostSaid,
}: {
	page: End<PageSays, CourtSays>;
	calls: { current: PageCalls };
	sound: { current: GameSound | undefined };
	bugRefs: BugRefs;
	// (What the bug was last written - see writeBug.)
	bugWas: BugShown;
	wrapRef: El;
	bugRef: El;
	dipRef: El;
	flashRef: El;
	stingRefs: { current: [HTMLDivElement | null, HTMLDivElement | null] };
	replayRef: El;
	gpuRef: { current: HTMLCanvasElement | null };
	meterRef: El;
	// (Playing along given up, said to the page once - by the court, or by
	// the page itself: see onLost.)
	lostSaid: { current: boolean };
}) => {
	// (Where the caption is: measured with the score bug - see measure.)
	let caption: Box | undefined;
	return (m: CourtSays) => {
		const c = calls.current;
		switch (m.k) {
			case "bug":
				writeBug(bugRefs, bugWas, m.now);
				return;
			case "ended":
				c.setEnded(m.on);
				return;
			case "late":
				c.setLate(m.on);
				return;
			case "intro":
				c.setIntro({ call: m.call, on: m.on, title: m.title });
				return;
			case "sound":
				sound.current?.hear(m.score);
				return;
			case "over": {
				setOpacity(dipRef.current, m.dip);
				setOpacity(flashRef.current, m.flash);
				showCaption(captionOf(wrapRef.current), caption, m.ball, m.replay);
				showWipe(
					stingRefs.current,
					replayRef.current,
					m.sting,
					m.side,
					m.replay,
					m.w,
					m.h,
				);
				return;
			}
			case "measure": {
				const covers = coversOf(wrapRef.current, bugRef.current);
				caption = boxOf(wrapRef.current, captionOf(wrapRef.current));
				page.say({ k: "covers", covers });
				return;
			}
			case "card": {
				const el = gpuRef.current;
				const shown = m.on ? "visible" : "hidden";
				if (el && el.style.visibility !== shown) {
					el.style.visibility = shown;
				}
				return;
			}
			case "fps":
				if (meterRef.current) {
					meterRef.current.textContent = m.text;
				}
				return;
			case "testing":
				c.setTesting(m.on);
				return;
			case "ready":
				c.onReady();
				return;
			case "jump":
				c.onJump?.(m.cursor);
				return;
			case "cut":
				c.onCut?.(m.clip);
				return;
			case "lost":
				if (!lostSaid.current) {
					lostSaid.current = true;
					c.onLost?.();
				}
				return;
			case "shown":
				c.onShown?.();
				return;
			case "report":
				if (c.report) {
					c.report.current = m.at;
				}
				return;
			case "sceneAt":
				c.authored?.onTick?.(m.t);
				return;
			case "sceneEnd":
				c.authored?.onEnd?.();
				return;
		}
	};
};

// (Any of the page's controls changed since they were last told the court.)
const sameControls = (a: Controls | undefined, b: Controls): boolean =>
	!!a &&
	a.cursor === b.cursor &&
	a.lines === b.lines &&
	a.paused === b.paused &&
	a.rate === b.rate &&
	a.follower === b.follower &&
	a.along === b.along &&
	a.skips === b.skips &&
	a.reporting === b.reporting &&
	a.jumps === b.jumps &&
	a.cuts === b.cuts &&
	a.period === b.period &&
	a.score[0] === b.score[0] &&
	a.score[1] === b.score[1] &&
	a.size.w === b.size.w &&
	a.size.h === b.size.h &&
	a.narrow === b.narrow &&
	a.held === b.held &&
	a.noCardWait === b.noCardWait;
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
registerCaptureExtra(() =>
	doing.rows === undefined
		? `court3d: not drawn yet; card ${glReport()}`
		: `court3d: rows=${doing.rows} art=${doing.art} dpr=${doing.dpr} coarser=${doing.coarser} (changes ${doing.changes}) drawMs=${doing.drawMs?.toFixed(1) ?? "-"} fine=${doing.fine} fps=${doing.fps} kept=${doing.kept}; card ${glReport()}; cores=${navigator.hardwareConcurrency ?? "?"}`,
);

// THE CAMERA AS WHOEVER IS WATCHING HAS IT (see cameraSetting.ts), this
// frame: where it stands, what it is asked to look at and how quickly it
// goes after it - none for the broadcast's camera on the play, as it always
// was. (`key`: which camera it is - a change of it a cut. `s.ownEnd` kept
// up: the end it is at, for one that goes round to the ball's.)
const ownCameraAt = (
	moment: Moment,
	tl: CourtTimeline,
	s: { ownEnd: number },
	settings: CameraSettings,
) => {
	const stand = standOf(settings);
	if (!stand && settings.follow === undefined) {
		return undefined;
	}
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
	if (!stand && !him) {
		return undefined;
	}
	if (stand?.ends) {
		s.ownEnd = endFor(s.ownEnd, f.x);
	}
	const lens = lensOf(settings);
	return {
		key: `${settings.spot} ${him ? f.pid : "play"} ${stand?.ends ? s.ownEnd : 0}`,
		stand,
		// (The broadcast's camera in close on him: a little wider than the
		// others, from that far up.)
		shot: stand
			? ownShot(f, stand, lens)
			: { ...ownShot(f, stand, lens), width: (ON_HIM_WIDTH * 1.3) / lens },
		rates: him ? FOLLOW_RATES.him : FOLLOW_RATES.play,
		hold: !him,
	};
};

// Where the middle of the men on the floor is, across it (feet) - for a
// camera in closer than the whole floor (see zoomedOn).
const midAcross = (players: { y: number }[]): number => {
	let sum = 0;
	let n = 0;
	for (const st of players) {
		if (st.y > -1.5 && st.y < COURT_H + 1.5) {
			sum += st.y;
			n += 1;
		}
	}
	return n > 0 ? sum / n : COURT_H / 2;
};

// Drawing a frame in under this long (ms, smoothed), there is time for his
// poses in finer steps (see fineNow).
const FINE_ON_MS = 5;
// The most of a frame (ms) given to drawing players in poses not drawn
// before; over that, a man waits a frame for his new one (see sprite.ts).
const SPRITE_BUDGET_MS = 6;

// A player whose face is a photo is drawn in this, head to toe.
const SILHOUETTE = "#101012";
// The home team's color, if it has none.
const DEFAULT_PAD = "#8c1d40";
// (How long till the floor's picture is made again, each time something of
// it was not to be had - see courtTexture's missing.)
const COURT_AGAIN_MS = [2000, 5000, 15_000];

// A jump in the moment shown this far on, or any back (see courtEnd.ts
// CUT_JUMP), is a cut (see fromCut): this many frames just after it worked
// out as just cut to.
const CUT_FRAMES = 3;
// (The next key play worked out ahead from this long before the jump to it,
// screen ms - see cutSoon.)
const CUT_AHEAD_MS = 1500;
// A frame worked out ahead (see tick): for the next, about this long on
// (ms) - and not drawn if it comes this much later than that.
const FRAME_MS = 1000 / 60;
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
// (Longer, if it is the arena still coming in - the people in the seats on
// the floor to paint, the chairs, the bowl's light: each, in the game,
// most of a second's freeze on a phone as it does.)
const WARM_ARENA_MS = 3000;
// (The camera into the log once it has been left alone this long, ms.)
const CAMERA_TOLD_MS = 1500;

// This build (see tools/build/generateVersionNumber.ts).
const buildHere = (): string =>
	(window as { bbgmVersion?: string }).bbgmVersion ?? "?";

// What goes across the back of his jersey: everything after his first name.
const lastNameOf = (name: string | undefined): string => {
	const n = (name ?? "").trim();
	const i = n.indexOf(" ");
	return i < 0 ? n : n.slice(i + 1);
};

// The building's pictures together. (Put together here, not in a closure
// of Court3D's own: every function made in one of its renders shares what
// any of them uses, and React keeps some of them - an effect's clean-up, a
// memo's getter - for many renders after, so the first night's pictures,
// before the crowd's faces were in, were kept all game beside the new ones:
// about 37 MB more on a phone.)
const usePainted = <P extends object, R, N, J, B>(
	paint: P,
	rafters: R,
	banners: N,
	jumbotron: J,
	bowl: B,
) =>
	useMemo(
		() => ({ ...paint, rafters, banners, jumbotron, bowl }),
		[paint, rafters, banners, jumbotron, bowl],
	);

type Props = {
	// The game's full play-by-play, never consumed.
	events: any[] | undefined;
	// How many of those the page has shown.
	cursor: number;
	boxScore: any;
	// The broadcast picked to watch it on (see LocalBroadcasts): its score
	// bug, in place of the game's own (null, the default bug).
	scoreBug?: ScoreBugStyle | null;
	caption: ReactNode;
	// The box score team (0 home, 1 away) the caption's play belongs to, if any.
	captionT?: 0 | 1;
	paused: boolean;
	// How many times real time it plays at (1 is real time).
	rate: number;
	// A multiplayer follower is stepped by the device in charge of simming, so
	// it never asks for the next line - it only keeps up.
	follower: boolean;
	// Watching a league-mate's live sim that says where its court is: this
	// one plays the game along with it instead, a moment behind (see
	// follow.ts) - the latest word of where it is.
	along?: FollowReport;
	// Where this court is, for anyone watching along (see follow.ts).
	report?: { current: Shown | undefined };
	// How many times "next play" has been asked for: each cuts straight past
	// the play it shows, like any other skip ahead.
	skips?: number;
	// Watching only the key plays (see keyPlays.ts) - and which raw box
	// score team is the viewer's own, if either.
	keyPlays?: { settings: KeyPlaySettings; mine?: 0 | 1 };
	// Watching the condensed game instead (see condensed.ts).
	condensed?: boolean;
	onReady: () => void;
	// Key plays: on past the plays left out, the page catching up to
	// `cursor` events.
	onJump?: (cursor: number) => void;
	// The court cannot play this game: the page goes on without it.
	onFail?: () => void;
	// Playing along, the other court is not showing the same game (see
	// stagedAs): the page has this one stepped line by line instead.
	onLost?: () => void;
	// No game: the two teams warming up on the home floor, round and round -
	// a look at the court (see CourtPreview).
	preview?: boolean;
	// No game: a scene of its own, in place of the warm-ups (see authored.ts).
	authored?: Authored;
	// Not a frame drawn or stepped for now - the page round it busy (see
	// TeamDay.tsx): held where it is, on again from there.
	held?: boolean;
	// On a page it must never slow (the roster's - see TeamDay.tsx): the
	// card never waited for to time it (see GpuScene waits).
	noCardWait?: boolean;
	// Its picture up out of black the first time (its first frames made
	// ready under it - see warming): told once.
	onShown?: () => void;
	// A play the page asks to see again (a highlight tapped): the line that
	// ended at `cursor`, shown again each time `n` goes up (see askedReplay).
	replayAsk?: { n: number; cursor: number };
	// The game's shots and where each was let go from, once it is staged
	// (see shotSpots) - for the shot chart.
	onShots?: (shots: ShotSpot[]) => void;
	// The game staged and on the court - this game (its gid).
	onStaged?: (gid: number | undefined) => void;
	// A clip (a highlight played on its own - see HighlightClip): it plays
	// no further than a moment past the line before this cursor.
	until?: number;
	// A reel's cut to its next clip (the kth), as the picture gets there.
	onCut?: (k: number) => void;
	// A recap's plays of the game (see recapPlays.ts): only these shown, one
	// after another, as they happened in it - `until` one past the last's
	// last line.
	picks?: RecapPick[];
	// Staged far enough to show (a clip, through its first play): told once.
	onShowable?: () => void;
};

// Where the picture is, for how fine it is found it can be drawn there (see
// resolution.ts ceilKept): a game's - its pregame show too - or a scene's of
// its own or a look at the court, each kind by the band of made-up games it
// is given (the draft's stage, a team's day in its rooms, a headline...).
const cardPlace = (gid: number | undefined, scene: boolean) =>
	scene && gid !== undefined && gid < 0
		? `scene ${Math.floor(-gid / 100_000)}`
		: "game";

// The building's boards, painted the first time any of them is looked at:
// never, where there are none (a room of a team's day - see TeamDay.tsx).
const boardsWhenSeen = (
	paint: () => ReturnType<typeof paintBoards>,
): ReturnType<typeof paintBoards> => {
	let made: ReturnType<typeof paintBoards> | undefined;
	const of = () => (made ??= paint());
	return {
		get wall() {
			return of().wall;
		},
		get ribbon() {
			return of().ribbon;
		},
		get end() {
			return of().end;
		},
		get table() {
			return of().table;
		},
	};
};

// The building, painted once a game. (Out here, not in Court3D: what it
// hands out is kept all game - the stands, painted when first drawn, the
// boards - and anything made in a render keeps hold of everything that
// render had, the game as first staged among it: a third more for the
// browser to go through each time it clears up.)
const paintBuilding = (
	away: any,
	home: any,
	boxScore: any,
	ownAds: CourtStyle["arenaAds"],
	adPictures: Map<string, PicCanvas>,
	gid: number | undefined,
	fans: CrowdFace[] | undefined,
	// A neutral floor's building (see neutralSite.ts): its boards, table
	// staff, baskets and seats the event's - the teams keep their benches
	// and their fans.
	host?: NeutralHost,
) => {
	const a = {
		abbrev: away?.abbrev,
		name: away?.name,
		region: away?.region,
		colors: away?.colors,
	};
	const h = {
		sid:
			typeof home?.tid === "number" && isSchoolTid(home.tid)
				? sidOfTid(home.tid)
				: undefined,
		own: boxScore?.arena?.own,
		abbrev: home?.abbrev,
		name: home?.name,
		region: home?.region,
		colors: home?.colors,
	};
	const table = paintTable(h, a);
	// (Whose the building is.)
	const b = host ?? h;
	// The building's sponsors (see adsFor).
	const ads = adsFor(
		host ? `site|${host.region}` : (home?.abbrev ?? home?.name ?? ""),
		b.colors,
		ownAds,
		(url) => adPictures.get(url),
	);
	// The home building that night: as full as the gate and the team's hype
	// say (see houseNight.ts), its banners in the rafters.
	const building: ArenaLooks | undefined = boxScore?.arena;
	const crowd: HouseNight = {
		att: boxScore?.att,
		capacity: building?.capacity,
		hype: building?.hype,
		...(host ? { sold: true as const } : {}),
	};
	const nobody = boxScore?.att === 0;
	const seed = String(gid ?? 0);
	const spec = arenaSpecFor(b);
	// A playoff game: the home crowd's color-out (see paintStands) - not on
	// a neutral floor.
	const playoffs = !!boxScore?.playoffs && !host;
	// Half of them, for when the seats are emptier (see seatsAt).
	const sparse: HouseNight = {
		att: 0.5 * houseFill({ ...crowd, playoffs }),
		capacity: 1,
		hype: building?.hype,
	};
	const stands = (
		up: 0 | 1 | 2,
		seats: typeof crowd,
		end: 0 | undefined,
		clap = false,
	) => paintStands(h, a, seed, up, seats, end, fans, spec, playoffs, clap);
	// (The stands painted only once they are drawn: on the graphics card,
	// never - the bowl is drawn in their place. Nine pictures, 19 MB on a
	// phone.)
	let crowdPaint: StandsPaint | undefined;
	return {
		// (Nobody in the building, where nobody came - a shootaround: the
		// seats on the floor and the table as they stand, empty.)
		courtside: nobody
			? { ...courtsideFor(h, a, spec, fans), fans: [] }
			: courtsideFor(h, a, spec, fans),
		scorersTable: nobody
			? { ...scorersTableFor(b, fans), people: [] }
			: scorersTableFor(b, fans),
		stanchion: paintStanchionPanel(b, b?.colors?.[0] ?? "#8c1d40"),
		crowd: () =>
			(crowdPaint ??= {
				stands: stands(0, crowd, undefined),
				standsUp: stands(1, crowd, undefined),
				standsWave: stands(2, crowd, undefined),
				standsClap: stands(0, crowd, undefined, true),
				standsSparse: stands(0, sparse, undefined),
				endStandsSparse: stands(0, sparse, 0),
				endStands: [0, 1, 2].map((up) => stands(up as 0 | 1 | 2, crowd, 0)) as [
					PicCanvas,
					PicCanvas,
					PicCanvas,
				],
			}),
		boards: boardsWhenSeen(() => paintBoards(b, a, ads)),
		stanchionAds: ads.map((ad) => paintStanchionAd(ad)),
		tableTop: table.top,
		tableFront: table.front,
		bench0: paintBench(a),
		bench1: paintBench(h),
		benchColors: [teamColor(a, 0, "#333a44"), teamColor(h, 0, "#333a44")] as [
			string,
			string,
		],
	};
};

// (The league's trophy on a banner: its longer side, px.)
const TROPHY_PX = 512;

// (The log in how many parts at first - see runLog.ts PART_CHARS -, as
// last asked for on this device, and the most.)
const LOG_BUTTONS = 2;
const LOG_SPLIT_KEY = "court3dLogSplit";
const LOG_SPLIT_MOST = 30;
// (Each of the log's buttons - see runLog.ts.)
const LOG_BUTTON = {
	padding: "2px 8px",
	font: "11px/1.4 system-ui, -apple-system, sans-serif",
	fontWeight: 600,
	color: "#fff",
	background: "rgba(0,0,0,0.6)",
	border: "1px solid rgba(255,255,255,0.35)",
	borderRadius: 3,
	cursor: "pointer",
	pointerEvents: "auto",
	whiteSpace: "nowrap",
} as const;

const Court3D = ({
	events,
	cursor,
	boxScore,
	scoreBug,
	caption,
	captionT,
	paused,
	rate,
	follower,
	along,
	report,
	skips = 0,
	keyPlays,
	condensed = false,
	onReady,
	onJump,
	onFail,
	onLost,
	preview = false,
	held = false,
	noCardWait = false,
	onShown,
	authored: authoredProp,
	replayAsk,
	onShots,
	onStaged,
	until,
	onCut,
	picks,
	onShowable,
}: Props) => {
	// (Its own render timed for the frame rate meter - see renderTime.ts -
	// and how long it took, for the log: see renderLong.)
	const timed = useRef(false);
	timed.current = renderBegins();
	const rendered = useRef<number | undefined>(undefined);
	useLayoutEffect(() => {
		rendered.current = timed.current ? renderEnds() : undefined;
	});
	// THE WALL between the court and the page (see wall.ts): the court's
	// end, and what it has heard from the page (see courtEnd.ts).
	const wall = useState(makeWall)[0];
	const heard = useState(() => makeHeard(wall.court))[0];
	const onShotsRef = useRef(onShots);
	onShotsRef.current = onShots;
	// (The last cut the picture got to.)
	const cutSeen = useRef(-1);
	const onStagedRef = useRef(onStaged);
	onStagedRef.current = onStaged;
	const {
		lid,
		gender,
		mpSyncUpload,
		leagueLogo,
		collegeLeagueLogo,
		leagueName,
	} = useLocal([
		"lid",
		"gender",
		"mpSyncUpload",
		"leagueLogo",
		"collegeLeagueLogo",
		"leagueName",
	]);
	// (Into the log: the device uploading to the league while the game is on
	// - its work shares the phone with the court's.)
	const uploading = mpSyncUpload !== undefined;
	const wasUploading = useRef(false);
	useEffect(() => {
		if (uploading !== wasUploading.current) {
			wasUploading.current = uploading;
			logLine(uploading ? "uploading to the league" : "upload done");
		}
	}, [uploading]);
	const gid: number | undefined = boxScore?.gid;
	const season: number | undefined = boxScore?.season;
	// The ball that season's (see gameBall.ts BALL_ERAS) - the league's real
	// one, if it has it (see common/realBall.ts).
	setBallSeason(season, boxScore?.ball);
	// A saved replay remembers how everyone looked that night.
	const looksThen: ReplayLooks | undefined = boxScore?.replayLooks;
	const teamsNow: unknown = boxScore?.teams;
	const raw: any[] = useMemo(
		() => courtTeamsOf(teamsNow, looksThen),
		[teamsNow, looksThen],
	);
	// Display order, same as the 2D court: [away (attacks left), home].
	const away = raw[1];
	const home = raw[0];
	const schoolSid: number | undefined =
		typeof home?.tid === "number" && isSchoolTid(home.tid)
			? sidOfTid(home.tid)
			: undefined;
	// A neutral floor (a college tournament's, an event's - see
	// neutralSite.ts): the building and its floor the event's, in its city,
	// never the better seed's.
	const site = siteOf(boxScore?.arena);
	// A scrimmage in the team's own practice gym (see teamDay/gymGame.ts):
	// played there, not in its arena - drawn so on the graphics card (off
	// it, the arena as ever).
	const practiceGym: unknown = boxScore?.practiceGym;
	const ownScene = preview || !!authoredProp;
	const gym = useMemo(
		() => (ownScene ? undefined : practiceGymOf({ practiceGym })),
		[practiceGym, ownScene],
	);
	const gymVenue = useGymVenue(gym, gpuHere());
	const host = useMemo(
		() =>
			site && typeof home?.tid === "number"
				? neutralHost(home.tid, site)
				: undefined,
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[
			gid,
			site?.city,
			site?.event,
			site?.court?.floorImageURL,
			site?.court?.decals,
			home?.tid,
		],
	);
	// (Whose floor it is.)
	const floorHome = host ?? home;

	// The roster is fixed for the game - read it once.
	const roster = useMemo(
		() => courtRosterOf(away, home),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid],
	);

	// A playoff game's stakes, as they stood going into it (see stakesOf).
	const stakes = useStakes(gid, {
		playoffs: boxScore?.playoffs,
		finals: boxScore?.finals,
		numGamesToWinSeries: boxScore?.numGamesToWinSeries,
		gameOver: boxScore?.gameOver,
		won: boxScore?.won,
		teams: boxScore?.teams,
	});
	// (Whether the starting lineups are called out first - see intro.ts.)
	const introKind = introKindOf(boxScore?.playoffs);
	// How the device that simmed it stages a game, if it kept that: staged
	// that way here too (see switches.ts).
	const switches = useMemo(
		() => switchesOf(boxScore),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid],
	);
	// The game staged, off the page's thread (see stageCourt.ts and the
	// engine's useStaged) - the court on the warm-ups until it is. A part at
	// a time (see parts.ts): the first played as soon as it is in, each after
	// it as it comes (see `onTl`).
	const shotsOf = (tl: Staged) => {
		try {
			onShotsRef.current?.(tl.spots ?? shotSpots(tl));
		} catch {
			// The chart just doesn't show.
		}
	};
	// A clip's lines, first to last (see stageCourt): only the period they
	// are in staged. (Where it was when it opened: the cursor moves on as it
	// plays.)
	const clipFrom = useRef(cursor);
	// WHAT OF THE GAME TO STAGE NOW (see stageCourt.ts PACED): worked out
	// below, once the game's parts are known. Its start over (`startOver`):
	// the game itself on the screen START_SETTLE_MS.
	const stagingWants = useRef<() => Wants | undefined>(undefined);
	const startOver = useRef(false);
	const { timeline: latestTl } = useStaged<Staged>(
		events,
		roster,
		`${gid}|${gender}|${introKind}|${JSON.stringify(stakes ?? null)}|${JSON.stringify(switches ?? null)}`,
		(w) =>
			stageCourt(
				{
					events: events!,
					players: roster,
					gid,
					gender,
					intro: introKind,
					stakes,
					...switches,
				},
				w,
				until === undefined
					? undefined
					: {
							from: Math.min(clipFrom.current, until - 1),
							to: until - 1,
							// (A recap's: only the periods its plays are in.)
							...(picks
								? {
										picks: picks.map((p) => ({
											from: p.from,
											to: p.to - 1,
										})),
									}
								: {}),
						},
			),
		"court",
		onFail,
		(tl) => {
			shotsOf(tl);
			onStagedRef.current?.(gid);
		},
		shotsOf,
		() => stagingWants.current?.(),
	);
	// A clip to a line: not started till the game is staged through it. (Key
	// plays start on the first part, each part's planned as it comes in - see
	// planKeyPlays. A recap's plays, once the first of them is in.)
	const readyAt =
		until !== undefined && picks?.[0] ? Math.min(until, picks[0].to) : until;
	const stagedTl =
		latestTl &&
		(readyAt === undefined ||
			latestTl.upTo === undefined ||
			latestTl.upTo >= readyAt)
			? latestTl
			: undefined;
	// THE GAME SO FAR, AND THE NEXT PART OF IT. A part comes in while the one
	// before plays - and a new picture of the game is new to everything the
	// court works out off it and keeps (each man's runs and steps, the cuts,
	// the replays): worked out afresh, all at once, the picture stopped dead
	// a moment in the middle of a play. So the game goes on as it was till it
	// is played up to where it is staged to - the end of a break between
	// periods - and on into the next part from there (see the frame loop).
	const [onTl, setOnTl] = useState<Staged>();
	const nextTl = useRef<Staged | undefined>(undefined);
	// (The game last drawn - see the frame loop.)
	const drawnTl = useRef<CourtTimeline | undefined>(undefined);
	useEffect(() => {
		setOnTl((was) => {
			if (stagedTl && was && goesOn(was, stagedTl) && drawnTl.current === was) {
				nextTl.current = stagedTl;
				return was;
			}
			nextTl.current = undefined;
			return stagedTl;
		});
	}, [stagedTl]);

	// THE PREGAME SHOW (see pregameShow.ts), in place of the warm-ups while
	// the game is staged: for a game watched from its start - not a clip, not
	// a look at the court or a scene of its own, not a league-mate's game
	// already under way. Decided once a game.
	const showFor = useRef<{ gid: number | undefined; wanted: boolean }>(
		undefined,
	);
	if (showFor.current?.gid !== gid) {
		showFor.current = {
			gid,
			wanted:
				!preview &&
				!authoredProp &&
				!gym &&
				until === undefined &&
				!along &&
				gid !== undefined &&
				cursor === 0,
		};
	}
	const showWanted = showFor.current?.wanted ?? false;
	// A college game: its broadcast's lead-in in place of the board.
	const college =
		typeof boxScore?.teams?.[0]?.tid === "number" &&
		isSchoolTid(boxScore.teams[0].tid);
	const leadInTick = useRef<((t: number) => void) | undefined>(undefined);
	// (The lead-in's own time, as of the last frame: see shootHeads.)
	const leadInAt = useRef(Infinity);
	// (Whether the show has a lead-in, its open first: see tick.)
	const leadInOpen = useRef(false);
	// The starters' headshots for the lead-in's bars, off the 3D men (see
	// leadInHeads.ts): each side's five to take, and the pictures taken.
	const headsPlan = useRef<
		| {
				sides: [number[], number[]];
				done: [boolean, boolean];
				at: number;
				// (Its pictures, let go of with it.)
				urls: string[];
		  }
		| undefined
	>(undefined);
	const [headshots, setHeadshots] = useState<Record<number, string>>({});
	// (The picture up out of black: see warming.)
	const pictureUp = useRef(false);
	const [showPlan, setShowPlan] = useState<ShowPlan | undefined>();
	// (Over or skipped - or not to be had: no tip in the play-by-play, or it
	// would not stage.)
	const [showOver, setShowOver] = useState(false);
	const eventsRef = useRef(events);
	eventsRef.current = events;
	const hasEvents = !!events && events.length > 0;
	// Each team's leading scorer going in, road first (see leadersOf).
	const leaders = useMemo(() => {
		const ls: GameLeader[] | undefined = boxScore?.gamecast?.leaders;
		const bt = boxScore?.teams;
		const road = ls?.find((l) => l.tid === bt?.[1]?.tid);
		const homeL = ls?.find((l) => l.tid === bt?.[0]?.tid);
		return road && homeL ? ([road, homeL] as const) : undefined;
	}, [boxScore?.gamecast, boxScore?.teams]);
	useEffect(() => {
		setShowPlan(undefined);
		setShowOver(false);
		// (The last game's headshots let go of.)
		for (const url of headsPlan.current?.urls ?? []) {
			URL.revokeObjectURL(url);
		}
		headsPlan.current = undefined;
		setHeadshots({});
		leadInOpen.current = false;
		if (!showWanted || !hasEvents) {
			return;
		}
		// (Only what would stage: a game whose play-by-play is this roster's.)
		const evs = eventsRef.current;
		let plan: ShowPlan | undefined;
		if (evs && eventsMatchRoster(evs, roster)) {
			try {
				// Its broadcast's lead-in (see leadIn.ts): in close on each
				// side's key man, where he is warming up.
				plan = planShow(roster, gid ?? 0, {
					starters: [startersOf(away), startersOf(home)],
					keys: [leaders?.[0]?.pid, leaders?.[1]?.pid],
				});
			} catch (error) {
				console.error("3D pregame show failed to stage", error);
			}
		}
		leadInOpen.current = !!plan?.leadIn;
		if (plan) {
			setShowPlan(plan);
			// (Its starters' headshots, taken under the open.)
			headsPlan.current = {
				sides: [startersOf(away), startersOf(home)],
				done: [false, false],
				at: 0,
				urls: [],
			};
			leadInAt.current = 0;
		} else {
			setShowOver(true);
		}
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [gid, roster, showWanted, hasEvents]);
	const showOn = showWanted && !showOver;
	const showOnRef = useRef(showOn);
	showOnRef.current = showOn;
	// (The men the show's lead-in cuts in close on: their heads' close-up
	// parts kept on the card while it is on - see gpu/heads3d.ts hold.)
	const closeOnRef = useRef<readonly number[]>([]);
	closeOnRef.current =
		showOn && showPlan?.leadIn
			? showPlan.leadIn.closeOn.filter((pid) => pid !== undefined)
			: [];
	// The game, once the show is over: till then, as if still staging.
	const timeline = showOn ? undefined : onTl;
	const readyRef = useRef(false);
	readyRef.current = !!stagedTl;
	const showScene = useMemo((): Authored | undefined => {
		if (!showPlan) {
			return undefined;
		}
		const plan = showPlan;
		// (The show's time when the game was there to go on to.)
		let readyAt: number | undefined;
		return {
			show: plan.warm,
			get ms() {
				return showEndsAt(readyAt, plan);
			},
			// (In their warm-up tops.)
			moment: (t, bodyFor) => warmupMoment(plan.warm, warmAt(t), bodyFor),
			aim: (t, narrow, m) => showAim(plan, t, narrow, m),
			onTick: (t) => {
				if (readyAt === undefined && readyRef.current) {
					readyAt = t;
				}
				const lt = leadInTime(plan, t, pictureUp.current);
				leadInAt.current = lt;
				leadInTick.current?.(lt);
			},
			onEnd: () => setShowOver(true),
			run: 1,
		};
	}, [showPlan]);
	const authored = authoredProp ?? (showOn ? showScene : undefined);
	// Watching along with a league-mate's game: once it is staged here, on
	// to wherever theirs has got to.
	useEffect(() => {
		if (showOn && stagedTl && (along || (follower && cursor > 0))) {
			setShowOver(true);
		}
	}, [showOn, stagedTl, along, follower, cursor]);
	// While it is: the two teams out warming up at their baskets - not a
	// black screen. (Staged here: it takes no time at all.) Or a scene of its
	// own (see authored.ts).
	const authoredShow = authored?.show;
	const showComing = showOn && !showPlan;
	const pregame = useMemo((): Warmup | undefined => {
		if (authoredShow) {
			return authoredShow;
		}
		// (The show staging: black for that moment, not a glimpse of the
		// warm-ups.)
		if (showComing) {
			return undefined;
		}
		if (
			!preview &&
			(!events || events.length === 0 || !eventsMatchRoster(events, roster))
		) {
			return undefined;
		}
		try {
			return stageWarmup(roster, gid ?? 0);
		} catch {
			return undefined;
		}
	}, [events, roster, gid, preview, authoredShow, showComing]);
	const clocks = useMemo(
		() =>
			timeline && events
				? buildClocks(timeline, events, gid !== undefined && isCollegeGid(gid))
				: undefined,
		[timeline, events, gid],
	);
	// Key plays only: the stretches of the game shown.
	const numPeriods: number = boxScore?.numPeriods ?? 4;
	const spread: unknown = boxScore?.spread;
	const neutralSite = !!boxScore?.neutralSite;
	const keyPlan = useMemo(
		(): KeySegment[] | undefined =>
			timeline && events && picks
				? planPicks(timeline, events, picks)
				: timeline && events && condensed
					? planCondensed(timeline, events)
					: timeline && events && keyPlays?.settings.on
						? planKeyPlays(timeline, events, keyPlays.settings, {
								rate,
								numPeriods,
								mine: keyPlays.mine,
								// (Who was expected to win, by how much - see winProb.ts. No
								// home team on a neutral floor.)
								...(typeof spread === "number" ? { spread } : {}),
								...(neutralSite ? { edge: 0 } : {}),
							})
						: undefined,
		[
			timeline,
			events,
			picks,
			keyPlays,
			condensed,
			rate,
			numPeriods,
			spread,
			neutralSite,
		],
	);
	// The reel goes on in a part still to come (see show.ts keyMore): a
	// game staged only so far - a recap's, if its last play isn't in yet.
	const keyMore =
		picks && until !== undefined
			? (timeline?.upTo ?? Infinity) < until
			: timeline?.upTo !== undefined;
	// What this court staged, every part of it so far, and the build that
	// staged it - for whoever plays along with it to check against their own
	// (see stagedFully).
	const gameParts = useMemo(
		() => (events && events.length > 0 ? partsOf(events) : []),
		[events],
	);
	// The part the game on the screen is in - staged first, the parts the
	// page went past left out (following a league-mate's game too: where it
	// is now, not where this court has got to) - and the parts after it: on
	// a phone, not till its start is over (see stageCourt.ts PACED).
	const partAt = gameParts.findIndex((part) => cursor <= part.to);
	const partOn = partAt < 0 ? Math.max(0, gameParts.length - 1) : partAt;
	stagingWants.current = () => ({
		at: partOn,
		ahead: startOver.current || !pacedHere(),
	});
	useEffect(() => {
		stagingWantsMore();
	}, [partOn]);
	// (One staged from a part the page went on to - see stagingWants - says
	// the parts it has, each in its place: see stagedFully.)
	const fp = useMemo(
		() =>
			timeline ? stagedFully(timeline, gameParts, buildHere()) : undefined,
		[timeline, gameParts],
	);
	// (And the stretch of the game it has: playing along, the other court
	// outside it is not checked against it - see show.ts inStaged.)
	const staged = useMemo(
		() => (timeline ? stagedSpan(timeline) : undefined),
		[timeline],
	);
	// Whole possessions, or on to the action (see pacing.ts): as this device
	// has it - or, playing along with another court, as that one plays it.
	const pacing = usePacing();
	const whole = along ? heardAs(along.fp ?? "").whole : pacing.whole;
	// Team fouls and the bonus through the game, for the score bug.
	const fouls = useMemo(
		() =>
			timeline && events
				? buildFouls(
						timeline,
						events,
						boxScore?.foulsUntilBonus,
						boxScore?.numPeriods,
					)
				: undefined,
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[timeline, events],
	);

	const kits = useMemo(
		() => kitsFor(away, home),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid],
	);

	// Each side's uniform drawn from a picture, if its team has one (see
	// useKitArts).
	const arts = useKitArts(gid, boxScore?.teams, away, home);
	const dressed = useMemo(
		() => [dressKit(kits[0], arts[0]), dressKit(kits[1], arts[1])] as const,
		[kits, arts],
	);

	// Each side's logo, drawn small, for the front of its warm-up tops.
	const [crests, setCrests] = useState<[PicCanvas?, PicCanvas?]>([]);
	const awayLogo = away?.imgURL || away?.imgURLSmall;
	const homeLogo = home?.imgURL || home?.imgURLSmall;
	useEffect(() => {
		let alive = true;
		void Promise.all([logoPicture(awayLogo), logoPicture(homeLogo)]).then(
			(made) => {
				if (alive) {
					setCrests([made[0], made[1]]);
				}
			},
		);
		return () => {
			alive = false;
		};
	}, [awayLogo, homeLogo]);

	// The team's own pictures for its arena ads, once loaded (see adsFor).
	const ownAds: CourtStyle["arenaAds"] = host
		? undefined
		: home?.court?.arenaAds;
	const adPictures = useAdPictures(ownAds);

	// The building, painted once a game.
	// Faces for the crowd, made in the background (see crowdFaces): the stands
	// painted again once they are ready, the same fans with faces now - or
	// with them from the start, if they were made for a court before.
	const [fans, setFans] = useState<CrowdFace[] | undefined>(crowdFacesMade);
	const gymOn = !!gymVenue;
	useEffect(() => {
		// (Nobody in a gym - see gymGame.ts.)
		if (gymOn) {
			return;
		}
		let alive = true;
		void crowdFaces().then((f) => {
			if (alive && f.length > 0) {
				setFans(f);
			}
		});
		return () => {
			alive = false;
		};
	}, [gymOn]);

	const paint = useMemo(
		() =>
			paintBuilding(away, home, boxScore, ownAds, adPictures, gid, fans, host),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid, fans, adPictures],
	);

	// The banners in the rafters - each title's in the team's colors and logo
	// that season - painted again once the logos (and the league's trophy, if
	// they show it) are in.
	const [bannerLogos, setBannerLogos] = useState<Map<string, PicCanvas>>(
		() => new Map(),
	);
	useEffect(() => {
		const building: ArenaLooks | undefined = boxScore?.arena;
		const urls = [
			...new Set(
				[
					...(building?.titleLooks ?? []).map((l) => l.imgURL),
					...bannerLogoURLs(building, home?.imgURL),
				].filter((u): u is string => u !== undefined),
			),
		];
		if (urls.length === 0 && !building?.bannerStyle) {
			return;
		}
		let alive = true;
		void Promise.all([
			Promise.all(urls.map((u) => logoPicture(u))),
			loadBannerFonts(building?.bannerStyle),
			bannersWantTrophy(building?.bannerStyle)
				? toWorker("main", "getLeagueTrophy", undefined)
						.then(async (got) => {
							// (Typed as a promise of one: it's the url.)
							const url = await got;
							return url ? logoPicture(url, TROPHY_PX) : undefined;
						})
						.catch(() => undefined)
				: undefined,
		]).then(([pics, , trophy]) => {
			if (alive) {
				const got = new Map<string, PicCanvas>();
				urls.forEach((u, i) => {
					const pic = pics[i];
					if (pic) {
						got.set(u, pic);
					}
				});
				if (trophy) {
					got.set(LEAGUE_TROPHY, trophy);
				}
				setBannerLogos(got);
			}
		});
		return () => {
			alive = false;
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [gid]);
	const rafters = useMemo(
		() =>
			paintRafters(
				{
					abbrev: home?.abbrev,
					name: home?.name,
					region: home?.region,
					colors: home?.colors,
				},
				boxScore?.arena,
				bannerLogos,
			),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid, bannerLogos],
	);
	// The same banners' faces, for the cloth ones built in Blender - in the
	// team's own style, if Team Info gives it one (see bannerStyle.ts).
	const banners = useMemo(
		() => {
			const team = {
				abbrev: home?.abbrev,
				name: home?.name,
				region: home?.region,
				colors: home?.colors,
			};
			const building: ArenaLooks | undefined = boxScore?.arena;
			return paintBanners(
				team,
				building,
				bannerLogos,
				building?.bannerStyle
					? styledBanners(
							building,
							{ ...team, imgURL: home?.imgURL },
							bannerLogos,
						)
					: undefined,
			);
		},
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid, bannerLogos],
	);
	// The bowl built in Blender, by its key (see below):
	// (The home team's own building, if it is one of the real ones built -
	// see bowlData.ts ARENA_BOWLS - or a school's, by its seats that night.)
	const bowlKey = site
		? neutralBowlKey(site)
		: arenaBowlKey(
				home,
				season,
				typeof home?.tid === "number" && isSchoolTid(home.tid)
					? {
							seats: boxScore?.arena?.capacity,
							sid: schoolSid,
							own: boxScore?.arena?.own,
						}
					: undefined,
			);
	// The board over center court, its screens painted as they come up -
	// again once the logos are in. (Or, a building with its own boards,
	// those - see bowlData.ts COLLEGE_BOWLS.)
	const jumbotron = useMemo(
		() => {
			const h = {
				sid: schoolSid,
				own: boxScore?.arena?.own,
				abbrev: home?.abbrev,
				name: home?.name,
				region: home?.region,
				colors: home?.colors,
			};
			const a = {
				abbrev: away?.abbrev,
				name: away?.name,
				region: away?.region,
				colors: away?.colors,
			};
			const spec = arenaSpecFor(host ?? h).jumbotron;
			const board = collegeBuilding(bowlKey)?.board ?? spec.board;
			// (Built in Blender, for the card: fetched now - not for a gym.)
			if (gpuHere() && !gymOn) {
				boardFetch(board);
				boardFetch("clocks");
			}
			return makeJumbotron(
				spec.style,
				{
					home: h,
					away: a,
					...(host ? { host } : {}),
					logos: crests,
					ads: adsFor(
						host ? `site|${host.region}` : (home?.abbrev ?? home?.name ?? ""),
						(host ?? home)?.colors,
						ownAds,
						(url) => adPictures.get(url),
					),
				},
				board,
			);
		},
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid, crests, adPictures, bowlKey],
	);
	// The bowl built in Blender (see bowlGl.ts), for the game drawn on the
	// graphics card (see gpu/setting.ts), fetched once a visit - and the
	// crowd sat in it once a game, with faces once there are. (Its key
	// worked out above, with the board.)
	const [bowlData, setBowlData] = useState<Bowl | undefined>(() =>
		gpuHere() && !gymOn ? bowlLoaded(bowlKey) : undefined,
	);
	useEffect(() => {
		if (!gpuHere() || gymOn) {
			return;
		}
		let alive = true;
		void loadBowl(bowlKey).then((b) => {
			if (alive && b) {
				setBowlData(b);
			}
		});
		return () => {
			alive = false;
		};
	}, [bowlKey, gymOn]);
	const bowl = useMemo(
		() => {
			if (!bowlData) {
				return undefined;
			}
			const h = {
				sid: schoolSid,
				own: boxScore?.arena?.own,
				abbrev: home?.abbrev,
				name: home?.name,
				region: home?.region,
				colors: home?.colors,
			};
			const a = {
				abbrev: away?.abbrev,
				name: away?.name,
				region: away?.region,
				colors: away?.colors,
			};
			const seed = String(gid ?? 0);
			const building: ArenaLooks | undefined = boxScore?.arena;
			// (A neutral floor: no color-out, its crowd's sides by section.)
			const split = building?.site?.crowd?.fans;
			const playoffs = !!boxScore?.playoffs && !host;
			// How full and how loud, by the home team's hype (houseNight.ts) -
			// or, on a neutral floor, by the night (its crowd as announced).
			const night: HouseNight = {
				att: boxScore?.att,
				capacity: building?.capacity,
				hype: building?.hype,
				...(host ? { sold: true as const } : {}),
			};
			const looks = fanLooks(
				h,
				a,
				seed,
				fans,
				playoffs,
				houseEnergy({ ...night, playoffs }),
				undefined,
				!!host,
			);
			const spec = arenaSpecFor(host ?? h);
			return {
				data: bowlData,
				crowd: seatCrowd(
					bowlData,
					looks,
					// (The last crowd put up at this start once it has the
					// crowd's faces: see FanPool.last.)
					paintFanPool(looks, !!fans),
					seed,
					playoffs,
					night,
					host ? (split ?? [0.25, 0.2]) : undefined,
				),
				seatColor: spec.stands.seat,
				seatDark: spec.stands.seatDark,
				benchColor: spec.stands.bench,
				trimColor: spec.stands.trim ?? h?.colors?.[0],
			};
		},
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid, fans, bowlData],
	);
	// (The finals trophy is on the floor, at center court, on every court -
	// see LiveCourt.)
	const painted = usePainted(paint, rafters, banners, jumbotron, bowl);
	const paintRef = useRef(painted);
	paintRef.current = painted;
	// (Whether it is painted with the crowd's faces: its first frames under
	// black wait for them - see warming.)
	const facedRef = useRef(!!fans || gymOn);
	facedRef.current = !!fans || gymOn;

	// The players drawn from the body built in Blender (see meshBody.ts) -
	// nothing of the court drawn till it is here (the sculpted players kept
	// only for when it can't be had: offline, say).
	const [mesh, setMesh] = useState<"loading" | "ok" | "failed">(() =>
		meshReady() ? "ok" : "loading",
	);
	useEffect(() => {
		if (mesh !== "loading") {
			return;
		}
		let alive = true;
		let timer: ReturnType<typeof setTimeout> | undefined;
		loadMesh().then(
			() => {
				// (The body made ready for each length of shorts on the floor
				// tonight, in each cut of shoe - each a few ms, see meshBody.ts
				// meshLocals - a task at a time, before the first frame that
				// would make them all.)
				const hems = [...new Set(roster.map((p) => hemFor(p.pid, { season })))];
				const sets: [number, ShoeShape, boolean][] = hems.flatMap((hem) =>
					(["mid", "low", "high"] as const).map((shoe) => [hem, shoe, false]),
				);
				// (And the officials' and the coaches' clothes made as cloth:
				// see staffWear.ts.)
				if (STAFF_ON) {
					sets.push([HEM_TODAY, "mid", true]);
				}
				const next = () => {
					if (!alive) {
						return;
					}
					const set = sets.pop();
					if (set === undefined) {
						setMesh("ok");
						return;
					}
					const [hem, shoe, cloth] = set;
					meshLocals(hem, cloth ? 1 : shortsFlareFor(hem), false, shoe, cloth);
					timer = setTimeout(next, 0);
				};
				next();
			},
			() => {
				if (alive) {
					setMesh("failed");
				}
			},
		);
		return () => {
			alive = false;
			clearTimeout(timer);
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [mesh]);
	const real = mesh === "ok";
	const meshWait = useRef(mesh === "loading");
	meshWait.current = mesh === "loading";
	// THE SCENE'S LIFE: goes when it does - and the heads it asked for and
	// that are not begun go with it (see faces.ts DeepJob). (Made again if
	// the scene is put up again - React's checks do, in development.)
	const life = useRef<AbortController>(undefined);
	life.current ??= new AbortController();
	useEffect(() => {
		if (life.current!.signal.aborted) {
			life.current = new AbortController();
		}
		const ends = life.current!;
		// (And while it is up, how near the page is to the end of the memory
		// it may have: see memory.ts.)
		const unwatch = watchMemory();
		return () => {
			ends.abort();
			unwatch();
		};
	}, []);
	// The players' faces (see useFaces) - and each one's head drawn from his.
	const heads = useRef(
		new Map<number, { sprite?: HeadSprite; skin?: string }>(),
	);
	// (Heads still being made, and faces still to come in: the first frames
	// under black till they are - see warming.)
	const headsDue = useRef(0);
	const facesDue = useRef(0);
	// (And heads come in, all told - for the log: see meter.ts Missed.)
	const headsIn = useRef(0);
	// (A made-up player's headband comes off in a season hardly anybody wore
	// one - see gearEra.ts headbandWorn.)
	const eraFaces = useRef(new WeakMap<PlayerFace, PlayerFace>());
	const { faces, facesVersion, onFace } = useFaces(
		looksThen,
		roster,
		(pid, face, current, bump) => {
			// A photo face is drawn as a silhouette - no head to load.
			if (face?.imgURL) {
				heads.current.delete(pid);
				return;
			}
			const team = roster.find((p) => p.pid === pid)?.team;
			const colors = team === 0 ? away?.colors : home?.colors;
			headsDue.current += 1;
			void (
				authored?.head
					? authored.head(pid, face?.face, face?.colors ?? colors)
					: loadHead(
							face?.face,
							face?.colors ?? colors,
							false,
							// (His face painted on a head of the mesh's own, if it
							// has one: the court's drawn head on him otherwise.)
							MESH_HEAD,
							// (His head with depth: a trial - see gpu/look.ts.)
							LOOK.head3d,
							// (A starter's first, with the officials': the men on
							// the floor - then the benches.)
							startersOf(team === 0 ? away : home).includes(pid) ? 0 : 1,
							life.current!.signal,
						)
			)
				.then((head) => {
					if (current()) {
						heads.current.set(pid, head);
						headsIn.current += 1;
						bump();
					}
				})
				.finally(() => {
					headsDue.current -= 1;
				});
		},
		(pid, face) => {
			if (
				!face.madeUp ||
				!face.face ||
				face.face.accessories?.id === "none" ||
				headbandWorn(pid, season)
			) {
				return face;
			}
			let bare = eraFaces.current.get(face);
			if (!bare) {
				bare = { ...face, face: bareFace(face.face) };
				eraFaces.current.set(face, bare);
			}
			return bare;
		},
	);

	facesDue.current = roster.reduce(
		(n, p) => n + (faces.current.has(p.pid) ? 0 : 1),
		0,
	);
	// THE LEAD-IN'S HEADSHOTS, a side at a time, each once all its men's 3D
	// heads are in - drawn into a picture of their own on the card, never
	// seen, before the first starters' bar is up. A man with a photo keeps
	// it.
	const shootHeads = useRef(
		(_card: GpuScene, _frame: Frame, _now: number) => {},
	);
	// (A side's being taken: over black, then over white the frame after,
	// each read back once the card is through with it - never waited for
	// there and then, the page's thread stood still till the card had drawn
	// all it was sent.)
	const headsTaking = useRef<
		| {
				plan: NonNullable<typeof headsPlan.current>;
				gl: WebGL2RenderingContext;
				card: GpuScene;
				side: Side;
				pids: number[];
				frame: Frame;
				target: Target;
				rows: { y0: number; y1: number };
				// (Over black and over white: how many drawn, each on its
				// way back, each back.)
				taken: number;
				soon: (BandSoon | undefined)[];
				bands: (Band | undefined)[];
				from: number;
		  }
		| undefined
	>(undefined);
	const takingDrop = () => {
		const tk = headsTaking.current;
		if (!tk) {
			return;
		}
		headsTaking.current = undefined;
		for (const b of tk.soon) {
			if (b) {
				bandDrop(tk.gl, b);
			}
		}
		targetDrop(tk.gl, tk.target);
		tk.card.readyShot = undefined;
	};
	shootHeads.current = (card, frame, now) => {
		const plan = headsPlan.current;
		const tk = headsTaking.current;
		if (tk) {
			if (tk.plan !== plan || tk.card !== card) {
				takingDrop();
				return;
			}
			takeHeads(tk, now);
			return;
		}
		if (!plan || leadInAt.current > HEADS_UNTIL) {
			return;
		}
		const side = !plan.done[0] ? 0 : !plan.done[1] ? 1 : undefined;
		if (side === undefined || now - plan.at < 250) {
			return;
		}
		const pids = plan.sides[side].filter(
			(pid) => !faces.current.get(pid)?.imgURL,
		);
		if (
			!pids.every(
				(pid) => faces.current.has(pid) && heads.current.get(pid)?.sprite?.deep,
			) ||
			// (Each with all his head's close-up parts on the card.)
			!headsReady(
				card,
				pids.flatMap((pid) => heads.current.get(pid)?.sprite?.deep ?? []),
			)
		) {
			return;
		}
		plan.at = now;
		plan.done[side] = true;
		if (pids.length === 0) {
			return;
		}
		const { gl } = card;
		const target = targetOf(gl, SHOT_W, SHOT_H);
		if (!target) {
			return;
		}
		const cam = headshotCamera(SHOT_W, SHOT_H);
		headsTaking.current = {
			plan,
			gl,
			card,
			side,
			pids,
			frame,
			target,
			rows: bandRows(cam, target),
			taken: 0,
			soon: [],
			bands: [],
			from: now,
		};
		takeHeads(headsTaking.current, now);
	};
	// (One step of a side's headshots a frame: see headsTaking.)
	const takeHeads = (
		tk: NonNullable<typeof headsTaking.current>,
		now: number,
	) => {
		const { gl, card, target, rows, pids, plan } = tk;
		if (tk.taken < 2) {
			const cam = headshotCamera(SHOT_W, SHOT_H);
			try {
				card.target = target.fb;
				card.targetFor = "headshots";
				gl.bindFramebuffer(gl.FRAMEBUFFER, target.fb);
				const drawn = prepGpu(
					card,
					headshotFrame(tk.frame, pids, tk.side, cam, tk.taken === 1),
					SHOT_W,
					SHOT_H,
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
		const cam = headshotCamera(SHOT_W, SHOT_H);
		// (Each man cut out and his picture made a frame apart, after: the
		// page's thread not held up all at once.)
		pids.forEach((pid, i) => {
			setTimeout(
				() => {
					const cv = cutHead(
						black,
						white,
						cam,
						i,
						pids.length,
						bodies.current.get(pid)?.headR,
					);
					void (cv ? blobOf(cv) : Promise.resolve(null)).then((blob) => {
						if (!blob || headsPlan.current !== plan) {
							return;
						}
						const url = URL.createObjectURL(blob);
						plan.urls.push(url);
						setHeadshots((was) => ({ ...was, [pid]: url }));
					});
				},
				20 * (i + 1),
			);
		});
	};

	// (A long render of its own told in the log: how many of the men's
	// heads were in by then.)
	useLayoutEffect(() => {
		const ms = rendered.current;
		if (renderLong(ms)) {
			logLine(
				`page render ${Math.round(ms)} ms (heads ${heads.current.size} of ${roster.length} in)`,
			);
		}
	});

	// (Each man's look kept from one time to the next unless what makes it
	// has changed: his pictures are kept by his look, and a new one for
	// everybody each time somebody's face came in had every one of them
	// made again.)
	const kept = useRef(
		new Map<number, { made: unknown[]; look: Look; body: Body }>(),
	);
	// Drawn as men: each face for his head too, for the heads drawn before
	// (see faces.ts).
	const [texVersion, setTexVersion] = useState(0);
	useEffect(() => {
		if (!real || !MESH_HEAD) {
			return;
		}
		let alive = true;
		void (async () => {
			for (const [pid, head] of heads.current) {
				const sprite = head.sprite;
				const f = faces.current.get(pid);
				if (!sprite || sprite.tex || !f?.face) {
					continue;
				}
				const team = roster.find((p) => p.pid === pid)?.team;
				try {
					const tex = await loadFaceTex(
						f.face,
						f.colors ?? (team === 0 ? away?.colors : home?.colors),
					);
					if (!alive) {
						return;
					}
					if (heads.current.get(pid) === head) {
						heads.current.set(pid, { ...head, sprite: { ...sprite, tex } });
						setTexVersion((v) => v + 1);
					}
				} catch {
					// (A face that will not draw: a plain head on him.)
				}
			}
		})();
		return () => {
			alive = false;
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [real, facesVersion]);
	const dress = authored?.dress;
	// (Each real shoe's picture, as it comes in - see shoeArt.ts.)
	const shoeArts = useShoeArts();
	const appearance = useMemo(() => {
		const looks = new Map<number, Look>();
		const bodies = new Map<number, Body>();
		for (const p of roster) {
			const f = faces.current.get(p.pid) ?? undefined;
			const head = heads.current.get(p.pid);
			const colors = headColors(f?.face);
			const team = p.team === 0 ? away : home;
			const kit = dressed[p.team as Side];
			const art = arts[p.team as Side];
			const crest = crests[p.team as Side];
			// (Drawn as a man: not a photo's silhouette, nor out hurt in his
			// street clothes.)
			// (Out hurt, in his street clothes, he is sculpted: the mesh is
			// a man in his uniform.)
			const man = real && !p.out;
			const made = [
				man,
				f,
				head,
				kit,
				art,
				crest,
				team,
				p.name,
				p.jerseyNumber,
				p.out,
				p.ratings,
				dress,
				season,
				shoeArtOf(f?.gear?.shoe?.art),
				shoeArtOf(f?.gear?.shoeRoad?.art),
				shoeArtOf(f?.realShoe),
			];
			const was = kept.current.get(p.pid);
			if (was && was.made.every((x, i) => x === made[i])) {
				looks.set(p.pid, was.look);
				bodies.set(p.pid, was.body);
				continue;
			}
			looks.set(p.pid, {
				kit,
				...(art ? { kitArt: art } : {}),
				...(crest ? { crest } : {}),
				gear: gearFor(p.pid, kit, {
					colors: team?.colors,
					picks: f?.gear,
					realShoe: f?.realShoe,
					season,
					road: p.team === 0,
					hurt: f?.hurt,
					real: f?.realGear,
					age: f?.age,
				}),
				...(f?.imgURL
					? // His face is a photo: a silhouette in the uniform.
						{
							skin: SILHOUETTE,
							hair: SILHOUETTE,
							cut: "short" as const,
							silhouette: true,
						}
					: {
							skin: head?.skin ?? colors.skin,
							hair: colors.hair,
							cut: colors.cut,
							style: colors.style,
							// In the colors his face is drawn in, so a headband is
							// the same one from every side.
							profile: profileOf(f?.face, f?.colors ?? team?.colors),
						}),
				jerseyNumber: f?.jerseyNumber ?? p.jerseyNumber ?? "",
				name: p.name ?? "",
				lastName: lastNameOf(p.name),
				// NBA style: the team's name at home, the city on the road.
				wordmark:
					kit.chestText ??
					(p.team === 1 ? team?.name : team?.region) ??
					team?.abbrev ??
					"",
				head: head?.sprite,
				...(man ? { real: true as const } : {}),
				// His shorts as long as he wore them that season.
				hem: hemFor(p.pid, {
					season,
					picks: f?.gear,
					real: f?.realGear,
				}),
			});
			// Out hurt: in his street clothes - nothing of the uniform on him.
			if (p.out) {
				const look = looks.get(p.pid)!;
				delete look.kitArt;
				delete look.crest;
				looks.set(p.pid, {
					...look,
					...casualClothes(p.pid),
					jerseyNumber: "",
					lastName: "",
					wordmark: "",
					street: true,
				});
			}
			// (A scene's own clothes on him - see authored.ts.)
			if (dress) {
				looks.set(p.pid, dress(p.pid, looks.get(p.pid)!));
			}
			const b = bodyOf(
				f?.hgt,
				f?.weight,
				man ? MESH_BUILD : undefined,
				physiqueOf(p.ratings),
			);
			// (In his street clothes made as cloth, a hand on his knee rests on
			// his trousers: see poses.ts Body.over.)
			bodies.set(
				p.pid,
				looks.get(p.pid)!.outfit?.street && STREET_ON
					? { ...b, over: b.H * STREET_THIGH }
					: b,
			);
			kept.current.set(p.pid, {
				made,
				look: looks.get(p.pid)!,
				body: bodies.get(p.pid)!,
			});
		}
		return { looks, bodies };
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [
		roster,
		dressed,
		arts,
		crests,
		facesVersion,
		dress,
		real,
		texVersion,
		season,
		shoeArts,
	]);
	// The officials, the coaches and the photographers, picked once a game,
	// and their heads drawn from their faces as they come.
	// (And a scene's own people - see authored.ts.)
	const crew = useMemo(
		() => [
			...crewFor(
				gid ?? 0,
				away,
				// (In its gym, the first squad's coach the team's own: him as he
				// is at its games.)
				gym ? { ...home, name: gym.name ?? home?.name } : home,
				host ? arenaSpecFor(host) : undefined,
				season,
				gid !== undefined && isCollegeGid(gid),
			).filter((m) => !gymOn || inGym(m)),
			...(authored?.cast ?? []),
		],
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid, season, gymOn],
	);
	const crewHeads = useRef(
		new Map<number, { sprite?: HeadSprite; skin?: string }>(),
	);
	const [crewVersion, setCrewVersion] = useState(0);
	useEffect(() => {
		let alive = true;
		crewHeads.current = new Map();
		// (One at a time, each a task of its own: all of them at once held
		// up the first frames of the game. A scene of its own: only those in
		// it - see authored.ts.)
		const asked = authored?.crew;
		const cast = new Set((authored?.cast ?? []).map((m) => m.pid));
		const wanted = asked
			? crew.filter((m) => cast.has(m.pid) || asked(m.role))
			: crew;
		void (async () => {
			for (const m of wanted) {
				if (!alive) {
					return;
				}
				const team =
					m.role === "coach" || m.role === "assistant"
						? m.team === 0
							? away
							: home
						: undefined;
				crewHeads.current.set(
					m.pid,
					await loadHead(
						m.face,
						team?.colors,
						false,
						false,
						LOOK.head3d,
						// (The officials on the floor with the starters; the rest
						// of the crew after the benches.)
						m.role === "ref" ? 0 : 2,
						life.current!.signal,
					),
				);
				// (A scene of its own: each face on as soon as it is drawn - the
				// commissioner at the podium first, not a blank head till the
				// last photographer's is in.)
				if (authored && alive) {
					setCrewVersion((v) => v + 1);
				}
				await new Promise((resolve) => setTimeout(resolve, 0));
			}
			if (alive) {
				setCrewVersion((v) => v + 1);
				authored?.onCast?.();
			}
		})();
		return () => {
			alive = false;
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [crew]);
	// (Each kept as it was till his own head comes in: a new look for one is
	// a new picture of his head to draw, a new body a new man to make ready -
	// for all of them each time one more head came in, a scene with dozens
	// of people of its own spent its first seconds drawing them over and
	// over.)
	const crewKept = useRef(
		new Map<
			number,
			{
				m: CrewMember;
				head: { sprite?: HeadSprite; skin?: string } | undefined;
				one: { look: Look; body: Body; extra?: true };
			}
		>(),
	);
	const crewLooks = useMemo(() => {
		const out = new Map<number, { look: Look; body: Body; extra?: true }>();
		for (const m of crew) {
			const head = crewHeads.current.get(m.pid);
			const kept = crewKept.current.get(m.pid);
			if (kept && kept.m === m && kept.head === head) {
				out.set(m.pid, kept.one);
				continue;
			}
			const c = headColors(m.face);
			out.set(m.pid, {
				look: {
					...m.dress,
					skin: head?.skin ?? c.skin,
					hair: c.hair,
					cut: c.cut,
					style: c.style,
					profile: profileOf(
						m.face,
						m.role === "coach" || m.role === "assistant"
							? (m.team === 0 ? away : home)?.colors
							: undefined,
					),
					jerseyNumber: "",
					name: "",
					lastName: "",
					wordmark: "",
					head: head?.sprite,
				},
				body: crewBody(m),
				...(m.extra ? { extra: true as const } : {}),
			});
			crewKept.current.set(m.pid, { m, head, one: out.get(m.pid)! });
		}
		return out;
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [crew, crewVersion]);
	// (Those of them a scene of its own has there - see authored.ts.)
	const crewAsked = authored?.crew;
	const sceneCrew = useMemo(
		() => (crewAsked ? crew.filter((m) => crewAsked(m.role)) : crew),
		[crew, crewAsked],
	);
	const crewRef = useRef({ crew, crewLooks, sceneCrew });
	crewRef.current = { crew, crewLooks, sceneCrew };

	// Read by the animation loop, which outlives any one render.
	const looks = useRef(appearance.looks);
	const bodies = useRef(appearance.bodies);
	looks.current = appearance.looks;
	bodies.current = appearance.bodies;

	// The picture's size: 16:9, or 4:3 on a phone so the players stay big.
	const wrapRef = useRef<HTMLDivElement | null>(null);
	const bugRef = useRef<HTMLDivElement | null>(null);
	// The score bug's clocks, fouls and possession marker (see writeBug).
	const bugRefs = useBugRefs();
	const canvasRef = useRef<HTMLCanvasElement | null>(null);
	// Drawn on the graphics card, its frame rate shown or not (see
	// gpu/setting.ts): its canvas, and the frame rate over it.
	const [gpuOn] = useState(gpuHere);
	const [meterOn] = useState(meterHere);
	const gpuRef = useRef<HTMLCanvasElement | null>(null);
	const meterRef = useRef<HTMLDivElement | null>(null);
	// (Where the picture is, as it is first drawn - see cardPlace.)
	const placeRef = useRef("game");
	placeRef.current = cardPlace(gid, !!authoredProp || preview);
	// THE LOG (see runLog.ts): a run each game shown, and how it comes up.
	useEffect(() => {
		if (gid === undefined) {
			return;
		}
		gamesOnPage += 1;
		logRun(
			[
				`${away?.abbrev ?? "?"} @ ${home?.abbrev ?? "?"}`,
				`game ${gid}`,
				`drawing ${gpuOn ? "gpu" : "off"}`,
				picks
					? `recap plays ${picks.length}`
					: condensed
						? "condensed"
						: keyPlays?.settings.on
							? `key plays ${keyPlays.settings.minutes} min`
							: "whole game",
				`${rate}x`,
				...(along ? ["along"] : follower ? ["follower"] : []),
				introKind ? `intro ${introKind}` : "no intro",
				// (Staged by the new possession sim or not, and its plays - see
				// stageCourt.ts.)
				(switches?.possession ?? possessionSimHere())
					? "game sim new"
					: "game sim old",
				...(switches ? ["its own switches"] : []),
				`3D plays ${{ learned: "learned", floor: "on", off: "off" }[playsHere()]}`,
				cameraText(getCamera()),
				...(cursor > 0 ? [`from line ${cursor}`] : []),
				// (How long the page has been up, and how many games it has
				// shown: what earlier ones left behind counts against the
				// phone's memory too.)
				`page up ${Math.round(performance.now() / 60_000)} min, 3D game ${gamesOnPage} on it`,
			].join(" · "),
		);
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [gid]);
	// (And the camera each time it is changed - once it is left alone a
	// moment, not each step of a slider.)
	useEffect(() => {
		let told = cameraText(getCamera());
		let soon: ReturnType<typeof setTimeout> | undefined;
		const off = onCamera((c) => {
			clearTimeout(soon);
			soon = setTimeout(() => {
				const now = cameraText(c);
				if (now !== told) {
					told = now;
					logLine(now);
				}
			}, CAMERA_TOLD_MS);
		});
		return () => {
			off();
			clearTimeout(soon);
		};
	}, []);
	useEffect(() => {
		logLine(`speed ${rate}x`);
	}, [rate]);
	useEffect(() => {
		logLine(`players' body ${mesh}`);
	}, [mesh]);
	const keyOn = !!keyPlays?.settings.on;
	const keyMinutes = keyPlays?.settings.minutes;
	useEffect(() => {
		logLine(
			condensed
				? "condensed on"
				: keyOn
					? `key plays on, ${keyMinutes} min`
					: "key plays off",
		);
	}, [keyOn, keyMinutes, condensed]);
	useEffect(() => {
		if (showPlan) {
			logLine("pregame show up");
		}
	}, [showPlan]);
	// (Once it is over, what its close-ups and headshots had the card keep
	// whole let go of, on the next frame drawn on the card: see fineLetGo.)
	const fineAfterShow = useRef(false);
	useEffect(() => {
		if (showOver && showWanted) {
			logLine("pregame show over");
			fineAfterShow.current = true;
		}
	}, [showOver, showWanted]);
	const onShowableRef = useRef(onShowable);
	onShowableRef.current = onShowable;
	const showable = !!stagedTl;
	useEffect(() => {
		if (showable) {
			onShowableRef.current?.();
		}
	}, [showable]);
	useEffect(() => {
		if (stagedTl) {
			logLine(
				`ready to show: ${stagedTl.upTo === undefined ? "the whole game" : `to line ${stagedTl.upTo}`}`,
			);
		}
	}, [stagedTl]);
	// ITS START, ONE THING AT A TIME: the heads with depth of the men not on
	// the floor (the benches', the crew's) held till the game's first part
	// is staged - or the pregame show is over, or START_HOLD_MOST_MS on (see
	// faces.ts holdLaterHeads); a game's own scene only.
	const laterHeads = useRef<() => void>(undefined);
	useEffect(() => {
		if (authoredProp) {
			return;
		}
		const release = holdLaterHeads();
		laterHeads.current = release;
		const most = setTimeout(release, START_HOLD_MOST_MS);
		return () => {
			clearTimeout(most);
			release();
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, []);
	useEffect(() => {
		if (stagedTl || showOver) {
			laterHeads.current?.();
		}
	}, [stagedTl, showOver]);
	// HOW ITS START IS GOING, every START_SAY_MS till the game is on the
	// screen (or START_SAY_MOST_MS): frames begun, heads with depth made, and
	// how near the page is to the end of its memory (see memory.ts) - for a
	// page closed by the phone as it comes up, the last of these before it
	// went (see runLog.ts QUICK_MS).
	const framesBegun = useRef(0);
	const gameOnScreen = useRef(false);
	// (Its start over - see stagingWants: told the staging, which may stage
	// the parts after it from now.)
	const startOverSoon = useRef<ReturnType<typeof setTimeout>>(undefined);
	const endStart = useRef((why: string) => {
		clearTimeout(startOverSoon.current);
		if (!startOver.current) {
			startOver.current = true;
			logLine(`start over (${why}): the rest of the game staged from now`);
			stagingWantsMore();
		}
	});
	const firstIn = !!stagedTl;
	useEffect(() => {
		if (!firstIn || authoredProp) {
			return;
		}
		const most = setTimeout(() => {
			endStart.current("no game on the screen yet");
		}, START_PARTS_MOST_MS);
		return () => {
			clearTimeout(most);
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [firstIn]);
	// (Another game, another start.)
	useEffect(
		() => () => {
			clearTimeout(startOverSoon.current);
			startOverSoon.current = undefined;
			startOver.current = false;
		},
		[gid],
	);
	useEffect(() => {
		if (authoredProp) {
			return;
		}
		const t0 = performance.now();
		let frames = framesBegun.current;
		let heads = headsDeepMade();
		let fulls = fullsSeen();
		const timer = setInterval(() => {
			if (gameOnScreen.current || performance.now() - t0 > START_SAY_MOST_MS) {
				clearInterval(timer);
				return;
			}
			const f = framesBegun.current;
			const h = headsDeepMade();
			const g = fullsSeen();
			logLine(
				`start: ${f - frames} frames begun, ${h - heads} heads with depth made, memory cleared through all of it ${g - fulls} times`,
			);
			frames = f;
			heads = h;
			fulls = g;
		}, START_SAY_MS);
		return () => {
			clearInterval(timer);
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, []);
	useEffect(() => {
		if (keyPlan) {
			const upTo = timeline?.upTo;
			logLine(
				`key plays reel: ${keyPlan.length} stretches${upTo === undefined ? "" : ` (to line ${upTo})`}`,
			);
		}
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [keyPlan]);
	// (The log's part last copied, and whether it went; how many parts have
	// a button - see runLog.ts logParts.)
	const [copied, setCopied] = useState<
		{ part: number; ok: boolean | "none" } | undefined
	>();
	// (How many parts asked for, under More - kept on this device - and its
	// box open or not.)
	const [logSplit, setLogSplit] = useState<number | undefined>(() => {
		try {
			const n = Number(localStorage.getItem(LOG_SPLIT_KEY));
			return n >= 1 ? n : undefined;
		} catch {
			return undefined;
		}
	});
	const [logAsking, setLogAsking] = useState(false);
	const [logAsk, setLogAsk] = useState("");
	// The card put to the test (see bench.ts), till the court says it is
	// done.
	const [testing, setTesting] = useState(false);
	const size = useViewSize(wrapRef);
	const narrow = size.w < NARROW_W;

	// The home floor as a picture, made from the 2D court's drawing of it -
	// at 20 pixels a foot, a whole-floor picture's own (see courtTemplate):
	// at 10 its planks ran together, the floor coarser than the frame round
	// it at the finest.
	const floorRef = useRef<HTMLDivElement | null>(null);
	const courtPicture = useRef<CourtPicture | undefined>(undefined);
	// The floor round it out to the stands: a floor picture's own sides
	// carried on out, or the apron's color (see floorAround.ts).
	const aroundRef = useRef<FloorAround | undefined>(undefined);
	// (A floor picture is laid out once its shape is known: see useWideFloor.)
	const floorWide = useWideFloor(floorHome?.court?.floorImageURL || undefined);
	useEffect(() => {
		courtPicture.current = undefined;
		aroundRef.current = undefined;
		const svg = floorRef.current?.querySelector("svg");
		if (!svg || floorWide === undefined) {
			return;
		}
		let alive = true;
		let timer: ReturnType<typeof setTimeout> | undefined;
		// (Something of it not to be had - its floor picture, say, its host
		// slow or saying no for a moment: the court bare, the apron's color
		// edge to edge. Made again a little later, a few times.)
		const make = (tries: number) => {
			void courtTexture(svg, 20).then((pic) => {
				if (!alive) {
					return;
				}
				const short = !pic || pic.missing !== undefined;
				// (One the graphics card can't have is no use to it.)
				if (pic && pic.missing !== "unreadable") {
					courtPicture.current = pic;
					aroundRef.current = floorAround(
						FLOOR_EDGE,
						floorHome?.court?.apron || floorHome?.colors?.[0] || DEFAULT_PAD,
						floorHome?.court?.floorImageURL ? pic : undefined,
					);
				}
				if (short) {
					const wait = COURT_AGAIN_MS[tries];
					logLine(
						`floor picture: ${pic ? `missing ${pic.missing}` : "not made"}${wait === undefined ? ", given up" : `, made again in ${wait / 1000} s`}`,
					);
					if (wait !== undefined) {
						timer = setTimeout(() => make(tries + 1), wait);
					}
				} else if (tries > 0) {
					logLine(`floor picture: in, try ${tries + 1}`);
				}
			});
		};
		make(0);
		return () => {
			alive = false;
			clearTimeout(timer);
		};
	}, [
		gid,
		floorHome?.court,
		floorHome?.colors,
		floorHome?.imgURL,
		boxScore?.finals,
		floorWide,
	]);
	const dipRef = useRef<HTMLDivElement | null>(null);
	const flashRef = useRef<HTMLDivElement | null>(null);
	const replayRef = useRef<HTMLDivElement | null>(null);
	// (One for each side, [visitors, home]: the one whose play it is shows.)
	const stingRefs = useRef<[HTMLDivElement | null, HTMLDivElement | null]>([
		null,
		null,
	]);

	const play = useRef({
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
		// In close on a man (see closeUpAim).
		closeOn: false,
		// A scene of its own (see authored.ts): the run of it showing, and
		// whether it has got to its end.
		authoredRun: undefined as number | undefined,
		authoredOver: false,
		// No period on: the final horn gone, or between two (see isFinal,
		// isBreak).
		ended: false,
		// The last two minutes or overtime (see finalStretchAt).
		late: false,
		// The crowd a moment ago, and before that: each fan at his own pace
		// (see crowdLagAt).
		crowdLag: newCrowdLag(),
	});
	const [intro, setIntro] = useState({ call: -1, on: false, title: false });
	// No period on, in the picture - the final horn gone, or between two: the
	// bug says so (see the frame loop).
	const [ended, setEnded] = useState(false);
	// From two minutes left in the last period: the bug's timeouts are the
	// game's own (see finalStretchAt).
	const [late, setLate] = useState(false);
	// Onto the game from the warm-ups (see pregame): a cut, up out of black
	// (see tick). (Not on into the next part of it: the same game.)
	const snappedTo = useRef<Staged | undefined>(undefined);
	useEffect(() => {
		if (timeline) {
			if (!snappedTo.current || !goesOn(snappedTo.current, timeline)) {
				play.current.snapCam = true;
				// (Another picture of the game - one staged from a part the page
				// jumped to, see stagingWants: straight to where the page is on
				// it, as onto the game from the warm-ups.)
				play.current.prevCursor = -1;
			}
			snappedTo.current = timeline;
		}
	}, [timeline]);

	// The page's cursor moved - or paused, "next play", stepped or not: the
	// court follows it (see courtEnd.ts), and again onto each new picture of
	// the game.
	useEffect(() => {
		wall.page.say({ k: "cursor", cursor, paused, skips, follower });
	}, [wall, cursor, follower, paused, skips, timeline]);

	const alongWith = useRef(makeFollow());
	useEffect(() => {
		if (along) {
			wall.page.say({ k: "along", report: along });
		}
	}, [wall, along]);
	// Playing along with a court that staged something else: stepped line
	// by line instead, said once.
	// (And, the other court's build the newer, this page to be loaded again:
	// the same game then.)
	const lostSaid = useRef(false);
	const [newerThere, setNewerThere] = useState(false);
	useEffect(() => {
		if (!along?.fp || !fp || lostSaid.current) {
			return;
		}
		const was = sameStaging(heardAs(along.fp).fp, fp);
		if (was.same) {
			return;
		}
		lostSaid.current = true;
		const ours = buildHere();
		logLine(
			`playing along: part ${(was.part ?? 0) + 1} staged differently from the other court's (its build ${was.version ?? "older"}, this one ${ours})`,
		);
		if (newerBuild(was.version, ours)) {
			setNewerThere(true);
		}
		onLost?.();
	}, [along?.fp, fp, onLost]);

	const homePad = floorHome?.colors?.[0] ?? DEFAULT_PAD;
	const lineColor: string =
		floorHome?.court?.floorImageURL && floorHome.court.floorLines === "picture"
			? ""
			: floorHome?.court?.lines || "#f8f5f0";
	// A school's floor (or a practice gym's - see CourtTeam.collegeFloor):
	// the college lines, and its color round the edges
	// (see courtMarks.ts).
	const collegeLines =
		!!home?.collegeFloor ||
		(typeof home?.tid === "number" && isSchoolTid(home.tid));
	const apron: string =
		floorHome?.court?.apron ||
		(collegeLines ? schoolCourtColors(floorHome?.colors)?.apron : undefined) ||
		homePad;
	const warmups = useMemo(
		(): [string, string] => [
			shade(kits[0].jersey, -0.3),
			shade(kits[1].trim, -0.2),
		],
		[kits],
	);
	// Each side's colors [road, home], for the lights at the starting lineups.
	const teamColors = useMemo(
		(): [string, string][] =>
			[away, home].map((t): [string, string] => [
				t?.colors?.[0] ?? "#ffffff",
				t?.colors?.[1] ?? "#ffffff",
			]),
		[away, home],
	);
	const rosterRef = useRef(roster);
	rosterRef.current = roster;
	const stopAt = useMemo(
		() =>
			until !== undefined && timeline ? clipStopAt(timeline, until) : undefined,
		[until, timeline],
	);
	// THE GAME'S SOUND, with sound on on this device (see sound/): the
	// building's night - a playoff game, as full as the gate says - and
	// the sounds fetched once it is on.
	const soundOn = useSound() && !preview && !authoredProp;
	const sound = useRef<GameSound | undefined>(undefined);
	const playoffsNight = !!boxScore?.playoffs;
	const attNight: number | undefined = boxScore?.att;
	const capacityNight: number | undefined = boxScore?.arena?.capacity;
	const hypeNight: number | undefined = boxScore?.arena?.hype;
	useEffect(() => {
		if (!soundOn) {
			return;
		}
		const ctx = wakeSound();
		if (!ctx) {
			return;
		}
		const awake = keepSoundAwake();
		const era = soundEraOf(season);
		const g = new GameSound(
			ctx,
			ctx.destination,
			{
				...(gym ? { empty: true } : {}),
				playoffs: playoffsNight,
				full: houseFill({
					att: attNight,
					capacity: capacityNight,
					hype: hypeNight,
					playoffs: playoffsNight,
				}),
			},
			era,
			soundVolume(),
		);
		sound.current = g;
		const loud = onSoundVolume(() => g.setVolume(soundVolume()));
		let gone = false;
		const began = performance.now();
		void (async () => {
			// (This device's own sound pack, if it has one: see pack.ts.)
			const pack = await readPack();
			const bank = await loadBank(ctx, era, pack);
			if (!gone) {
				g.setBank(bank);
				// (Each frame's sound worked out by the court from now on, and
				// said to the page to play - see sound/score.ts.)
				wall.page.say({
					k: "sound",
					on: { night: g.night, era, organ: g.organ },
				});
				logLine(
					`game sound in: ${(bankBytes(bank) / 1e6).toFixed(1)} MB held${pack ? `, sound pack ${pack.takes.size} sounds` : ""} (${Math.round(performance.now() - began)} ms)`,
				);
			}
		})();
		return () => {
			gone = true;
			wall.page.say({ k: "sound", on: undefined });
			awake();
			loud();
			g.dispose();
			forgetBank();
			sound.current = undefined;
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [soundOn, gid]);

	// The game as staged and as it looks, read by the animation loop, which
	// outlives any one render.
	const live = useRef({
		keyPlan,
		keyMore,
		keyQuick: condensed,
		fp: saidAs(fp, whole),
		staged,
		whole,
		stopAt,
		timeline,
		pregame,
		clocks,
		fouls,
		homePad,
		lineColor,
		collegeLines,
		apron,
		warmups,
		teamColors,
		numPeriods,
		preview,
		authored,
		gym: gymVenue,
	});
	live.current = {
		keyPlan,
		keyMore,
		keyQuick: condensed,
		fp: saidAs(fp, whole),
		staged,
		whole,
		stopAt,
		timeline,
		pregame,
		clocks,
		fouls,
		homePad,
		lineColor,
		collegeLines,
		apron,
		warmups,
		teamColors,
		numPeriods,
		preview,
		authored,
		gym: gymVenue,
	};

	// THE COURT'S END OF THE WALL hears the page (see courtEnd.ts) - and the
	// page's end hears the court: the score bug written, the sound played,
	// what is over the picture shown, the play-by-play stepped on (see
	// pageHears), each with what the page has now.
	const calls = useRef<PageCalls>({
		onReady,
		onJump,
		onLost,
		onCut,
		onShown,
		report,
		authored,
		setIntro,
		setEnded,
		setLate,
		setTesting,
	});
	calls.current = {
		onReady,
		onJump,
		onLost,
		onCut,
		onShown,
		report,
		authored,
		setIntro,
		setEnded,
		setLate,
		setTesting,
	};
	useState(() => {
		wall.court.hear(
			courtHears({
				court: wall.court,
				heard,
				play,
				follow: alongWith,
				staged: live,
			}),
		);
		wall.page.hear(
			pageHears({
				page: wall.page,
				calls,
				sound,
				bugRefs,
				bugWas: bugShown(),
				wrapRef,
				bugRef,
				dipRef,
				flashRef,
				stingRefs,
				replayRef,
				gpuRef,
				meterRef,
				lostSaid,
			}),
		);
		// (The camera, as this device has it: and each time it is changed -
		// see below.)
		wall.page.say({ k: "camera", settings: getCamera() });
	});
	useEffect(
		() =>
			onCamera((settings) => {
				wall.page.say({ k: "camera", settings });
			}),
		[wall],
	);
	// THE PAGE'S CONTROLS, told the court as any of them changes (see
	// Controls).
	const controls: Controls = {
		cursor,
		lines: events?.length ?? 0,
		paused,
		rate,
		follower,
		along: !!along,
		skips,
		reporting: !!report,
		jumps: !!onJump,
		cuts: !!onCut,
		// The period, as the page's box score has it ("Q4", "OT").
		period: boxScore?.quarterShort ?? "",
		// The score [road, home], as the score bug has it.
		score: [boxScore?.teams?.[1]?.pts ?? 0, boxScore?.teams?.[0]?.pts ?? 0],
		size,
		narrow,
		held,
		noCardWait,
	};
	const controlsSaid = useRef<Controls | undefined>(undefined);
	if (!sameControls(controlsSaid.current, controls)) {
		controlsSaid.current = controls;
		wall.page.say({ k: "controls", c: controls });
	}

	// A highlight tapped: that play again (see courtEnd.ts).
	const askedN = replayAsk?.n;
	useEffect(() => {
		if (askedN !== undefined && replayAsk) {
			wall.page.say({ k: "again", cursor: replayAsk.cursor });
		}
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [askedN]);

	useEffect(() => {
		// The picture is drawn small - pixel art - and the page blows it up
		// without smoothing (see the canvas's style).
		const scratch = makeScratch();
		// All of it on the graphics card instead, if this device is to (see
		// gpu/setting.ts) and has one - and the frame rate over it.
		const drawn = gpuHere();
		let gpu = drawn && gpuRef.current ? gpuScene(gpuRef.current) : undefined;
		// (What the court says, said through its end of the wall.)
		const say = wall.court.say;
		if (gpu && heard.controls.noCardWait) {
			gpu.waits = false;
		}
		const gpuMade = gpu;
		if (drawn && !gpu) {
			logLine("no graphics card fit to draw on: today's drawing");
		}
		// Its first frames drawn all the same under black, unseen (see
		// Frame.warm): all it is to draw made ready on it - its programs, the
		// pictures sent it - before any of it is seen. A moment more of black
		// in place of a freeze as the picture comes up out of it. (When the
		// first of them was asked for and done with, when the last was shown,
		// how many in a row since on time.)
		let warming:
			| { from?: number; first?: number; at?: number; onTime: number }
			| undefined = gpu ? { onTime: 0 } : undefined;
		// (The lead-in's open still moving over them - see tick.)
		const openMoving = () =>
			showOnRef.current && leadInOpen.current && leadInAt.current < OPEN_STILL;
		// (The men made ahead in the page's spare moments, just after each
		// of its frames: a sliver of each while the open moves - no more than
		// the time left before its next frame (see betweenFrames.ts) - more
		// under black with nothing moving.)
		const menTurns = betweenFrames(1);
		const menIdle = (work: (left: () => number) => void) => {
			menTurns(() => {
				const from = performance.now();
				const moving = openMoving();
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
				!document.hidden &&
				now - frameAt >= NO_FRAME_SAY_MS &&
				now - heldSaidAt >= NO_FRAME_SAY_MS
			) {
				heldSaidAt = now;
				logLine(
					`no frame drawn for ${((now - frameAt) / 1000).toFixed(0)} s: ${why}`,
				);
			}
		};
		onBetweenFailed((what) => {
			logLine(`work between frames failed: ${what}`);
		});
		// (Its picture up out of black, told the page: see onShown.)
		let saidShown = false;
		const meter = meterHere() ? makeMeter() : undefined;
		// (With it, the calls to the card counted - see gpu/glCount.ts.)
		const glCount = meter && gpu ? glCounted(gpu.gl) : undefined;
		if (gpu && meter) {
			gpu.fences = true;
		}
		const gpuLaid = { w: 0, h: 0 };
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
		const cardRes = makeCardRes(performance.now() + 1500, placeRef.current);
		const touch =
			typeof matchMedia !== "undefined" &&
			matchMedia("(pointer: coarse)").matches;
		// (When the card's last frame was shown, and when it was last timed
		// over a whole frame - see adjustCard.)
		let cardShownAt: number | undefined;
		let wholeSeen = -Infinity;
		// (When the last frame was shown, paused or not.)
		let lastShownAt: number | undefined;
		// How often it is drawn (see pace.ts) - and whether this frame says
		// anything about how fast the device draws (not held back, paused).
		const pacing = makePace(performance.now() + 1500, touch);
		// (Drawn on the card, a test: at 60 whatever, for the readout to say
		// whether it keeps up.)
		pacing.fixed = gpu !== undefined;
		// The size the canvas is laid on the page at (CSS px).
		const laid = { w: 0, h: 0 };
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
		const lookOf = (pid: number) => looks.current.get(pid)!;
		const bodyOfPid = (pid: number) => bodies.current.get(pid) ?? bodyOf();
		// EACH MAN'S NEXT STEP WORKED OUT AHEAD (see evaluate.ts
		// nextStepAhead): once a step, a piece a man between frames - each
		// let go of, if the frames get there first.
		const stepTurns = betweenFrames();
		let stepFor: { tl: CourtTimeline; g: number } | undefined;
		const stepSoon = (tl: CourtTimeline, t: number) => {
			const g = stepOf(t);
			if (stepFor?.tl === tl && stepFor.g === g) {
				return;
			}
			const wanted = { tl, g };
			stepFor = wanted;
			for (const r of rosterRef.current) {
				const piece = shownAt(tl, r.pid, t)
					? nextStepAhead(tl, r.pid, t)
					: undefined;
				if (piece) {
					stepTurns(() => {
						if (stepFor === wanted) {
							piece();
						}
					});
				}
			}
		};
		// THE NEXT OF THE KEY PLAYS WORKED OUT AHEAD (see scene.ts cutAhead):
		// once the jump on to it is CUT_AHEAD_MS off or less, everybody there a
		// piece at a time between the frames before it (see betweenFrames.ts) -
		// as many as there is time for; the frame cut to works out the rest.
		// (A condensed game cuts every few seconds: each of those frames, all
		// of it at once, was tens of milliseconds - a frame or more dropped.)
		const cutTurns = betweenFrames();
		let cutFor: { tl: CourtTimeline; t: number } | undefined;
		const cutSoon = (
			tl: CourtTimeline,
			plan: KeySegment[],
			t: number,
			pace: number,
		) => {
			const { at } = segmentAt(plan, t);
			const to = at && plan[plan.indexOf(at) + 1];
			if (
				!at ||
				!to ||
				(at.t1 - t) / Math.max(pace, 1e-3) > CUT_AHEAD_MS ||
				(cutFor?.tl === tl && cutFor.t === to.t0)
			) {
				return;
			}
			const wanted = { tl, t: to.t0 };
			cutFor = wanted;
			for (const piece of cutAhead(tl, to.t0, rosterRef.current, bodyOfPid)) {
				cutTurns(() => {
					// (Not once it is cut to, or another is wanted instead.)
					if (cutFor === wanted && play.current.t < wanted.t) {
						piece();
					}
				});
			}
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
		let aheadAsked = 0;
		let aheadHeld = 0;
		// (A frame drawn without the one worked out ahead for it: what kept
		// the page's thread meanwhile - see meter.ts Missed.)
		let missed: Missed | undefined;
		// (Heads come in, all told; and as of the frame before.)
		let headsSeen = headsIn.current;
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

		// Each frame drawn with the baskets as they are at the moment shown:
		// switched in the second half (see geometry.ts).
		const tick = (
			now: number,
			draw: boolean,
			still: boolean,
			early = false,
		) => {
			const tl = live.current.timeline;
			const s = play.current;
			withBaskets(!!tl && switchedAt(tl, s.replay ? s.replay.at : s.t), () =>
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
			const p = live.current;
			// (The page's controls, as last heard - see courtEnd.ts.)
			const pc = heard.controls;
			// (Whole possessions, or on to the action - see pacing.ts.)
			showWhole(p.whole);
			// (Nothing till the players' body is here - see mesh.)
			if (meshWait.current) {
				heldBack(now, "the players' body still loading");
				return;
			}
			// (Still being staged: the building in the meantime - see pregame.)
			const staging = !p.timeline;
			const tl = p.timeline ?? p.pregame?.tl;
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
			const more = nextTl.current;
			const seam =
				more && p.timeline
					? more.seams?.find((x) => x.at >= p.timeline!.end - 1)
					: undefined;
			const keyEnd = p.keyPlan?.at(-1)?.t1;
			const reelDone =
				!!p.keyMore && !s.replay && keyEnd !== undefined && s.t >= keyEnd - 1;
			if (reelDone && !more && s.keyWaitFrom === undefined) {
				s.keyWaitFrom = now;
				logLine("key plays: held for the next part");
			}
			if (
				more &&
				!staging &&
				p.timeline &&
				goesOn(p.timeline, more) &&
				(s.t >= (seam?.since ?? p.timeline.end - 1) ||
					pc.cursor > (p.timeline.upTo ?? Infinity) ||
					reelDone)
			) {
				const swapFrom = performance.now();
				nextTl.current = undefined;
				carryFaces(p.timeline, more, seam?.since ?? p.timeline.end);
				s.prevCursor = Math.min(s.prevCursor, p.timeline.upTo ?? Infinity);
				p.timeline = more;
				p.staged = stagedSpan(more);
				onCursor(s, more, {
					cursor: pc.cursor,
					paused: pc.paused,
					skips: s.prevSkips,
					follower: pc.follower,
				});
				// The next few frames worked out as just cut to (see fromCut):
				// nothing each man did is worked out yet on the new picture of
				// the game, and carried on from where it was, every man's strides
				// and steps since the tip would be worked out again in one frame
				// (a second and more on a phone). Here, in the break or black
				// between key plays, nothing to see of it.
				s.cutLeft = CUT_FRAMES;
				noteCut(now);
				logLine(
					`on into the next part at ${(s.t / 1000).toFixed(1)} s${s.keyWaitFrom === undefined ? "" : `, held ${((now - s.keyWaitFrom) / 1000).toFixed(1)} s`} (${Math.round(performance.now() - swapFrom)} ms)`,
				);
				s.keyWaitFrom = undefined;
				setOnTl(more);
				return;
			}
			// Up out of black onto the first picture, and onto the game from
			// the warm-ups - from this frame, before anybody in it is drawn.
			// (Not on into the next part of it.)
			if (s.shown !== tl) {
				const same = !!s.shown && goesOn(s.shown, tl);
				s.shown = tl;
				drawnTl.current = tl;
				if (!same) {
					s.keyDip = now;
					s.keyHold = -Infinity;
					logLine(
						`on screen: ${staging ? (p.authored ? "the pregame show" : "warm-ups") : "the game"}`,
					);
					gameOnScreen.current ||= !staging;
					if (
						!staging &&
						!startOver.current &&
						startOverSoon.current === undefined
					) {
						startOverSoon.current = setTimeout(() => {
							endStart.current("the game on the screen");
						}, START_SETTLE_MS);
					}
				}
			}
			// A scene of its own (see authored.ts): from the top each run of
			// it, and held where it is while paused.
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
			const { dt, rate, cut } = stepPlay(
				s,
				playInput(wall.court, heard, p.timeline, p),
				alongWith.current,
				tl,
				staging,
				now,
				Date.now(),
				p.authored ? Infinity : undefined,
			);
			// (Where this court is, for anyone watching along - see follow.ts.)
			const shownHere = heard.report.current;
			if (shownHere) {
				heard.report.current = undefined;
				say({ k: "report", at: shownHere });
			}
			// (For the frame rate meter: the game stepped on.)
			const stepMs = performance.now() - began;
			if (heard.scorer) {
				say({
					k: "sound",
					score: heard.scorer.frame(
						tl,
						s.t,
						rate,
						!pc.paused && !s.replay,
						soundCam,
					),
				});
			}
			if (!staging && tl.clips && pc.cuts) {
				const k = tl.clips.findLastIndex((c) => c <= s.t);
				if (k !== cutSeen.current) {
					cutSeen.current = k;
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
						say({ k: "sceneEnd" });
					}
				}
			}
			if (p.authored && staging && p.authored.onTick) {
				say({ k: "sceneAt", t: s.t });
			}
			// A look at the court: the warm-ups over, round again from the top.
			if (p.preview && staging && s.t >= WARMUP_MS) {
				s.t = 0;
				s.snapCam = true;
				s.keyDip = now;
			}
			if (s.lost && pc.along && !heard.lostSaid) {
				heard.lostSaid = true;
				say({ k: "lost" });
			}
			// The card's first frames (under black - see warming) not begun
			// while the lead-in's open is still moving over them: each of
			// them a freeze of the page's thread, the open's with it (seconds
			// of them on a phone, the balls stopping and jumping). Begun once
			// its logos are up and still (see OPEN_STILL), the open held
			// there till the picture is up. And never before the men are made
			// ahead, a little at a time meanwhile (see gpu/men.ts menAhead):
			// all at once in the first frame, a second of a phone's thread.
			// (Not waited on past MEN_WAIT_MOST_MS once nothing else holds the
			// picture, nor once they could not be made ahead at all.)
			if (gpu && warming && (!p.authored || onCard(p.authored))) {
				const moving = openMoving();
				const menDue =
					!moving && !menWaited && !menMadeAhead() && !menAheadFailed();
				if (menDue) {
					menWaitFrom ??= now;
					if (now - Math.max(menWaitFrom, menAheadLast()) >= MEN_WAIT_MOST_MS) {
						menWaited = true;
						logLine(
							`men made ahead: no step of them in ${MEN_WAIT_MOST_MS / 1000} s - made in the first frame`,
						);
					}
				}
				if (moving || (menDue && !menWaited)) {
					const going = menAhead(menIdle);
					if (!menAsked) {
						menAsked = true;
						going.catch((error: unknown) => {
							logLine(`men made ahead failed: ${String(error)}`);
						});
					}
					heldBack(
						now,
						moving ? "the lead-in's open still moving" : "men made ahead",
					);
					return;
				}
			}
			if (!draw) {
				heldBack(now, "out of sight");
				return;
			}

			const canvas = canvasRef.current;
			const ctx = canvas?.getContext("2d");
			if (!canvas || !ctx) {
				heldBack(now, "no canvas");
				return;
			}
			const { w, h } = pc.size;
			if (w <= 0 || h <= 0) {
				heldBack(now, `no room on the page (${w}x${h})`);
				return;
			}
			frameAt = now;
			framesBegun.current += 1;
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
			const gpuCanvas = gpuRef.current;
			if (gpuCanvas && heard.cardSaid !== !!card) {
				heard.cardSaid = !!card;
				say({ k: "card", on: !!card });
			}
			// The picture: fine (see resolution.ts), each of its pixels a whole
			// number of the screen's - on the card, as fine as the screen.
			const { art, dpr, fw, fh } =
				card && gpuCanvas
					? sizeCard(gpuCanvas, pc.size, cardRes, gpuLaid, touch)
					: sizeCanvas(canvas, pc.size, res, laid);

			const replay = s.replay;
			// Cut to (on to the next key play, back into a replay, on past
			// what is skipped): worked out afresh round there for a few
			// frames, not carried on from what was shown before (see fromCut).
			// (Not the pregame show's: never worked out from the game, nor
			// kept as the moment worked out - see evalAt - so each of its
			// frames would be a cut, and its slow ones told "after a cut".)
			const at = replay ? replay.at : s.t;
			if (!staging && (at < s.evalAt || at > s.evalAt + CUT_JUMP)) {
				s.cutLeft = CUT_FRAMES;
				noteCut(now);
			}
			const cold = s.cutLeft > 0;
			const evalFrom = performance.now();
			const moment =
				staging && p.authored
					? p.authored.moment(s.t, bodyOfPid)
					: staging && p.pregame
						? warmupMoment(p.pregame, s.t, bodyOfPid)
						: momentAt(
								tl,
								at,
								rosterRef.current,
								bodyOfPid,
								replay ? undefined : { rate, wall: now },
								cold,
							);
			if (!staging) {
				s.evalAt = at;
				s.cutLeft = Math.max(0, s.cutLeft - 1);
			}
			// (For the frame rate meter: the moment worked out.)
			const evalMs = performance.now() - evalFrom;
			if (!staging && !replay && !pc.paused) {
				// (Not into a frame still worked out as just cut to: see
				// fromCut.)
				if (s.cutLeft === 0) {
					stepSoon(tl, s.t);
				}
				if (p.keyPlan) {
					cutSoon(tl, p.keyPlan, s.t, s.pace);
				}
			}
			// Over a break, a look round the building; in close on a man at the
			// line; at the starting lineups, each man called.
			const arenaView = replay
				? undefined
				: arenaAim(tl, s.t, pc.narrow, !!card && !!p.gym);
			const closeView =
				replay || arenaView ? undefined : closeUpAim(tl, moment, pc.narrow);
			const view = replay
				? undefined
				: staging && p.authored
					? p.authored.aim(s.t, pc.narrow, moment)
					: (arenaView ?? closeView ?? introAim(tl, moment, pc.narrow));
			// (What the picture is on, for the log - the game's own picture
			// unsaid.)
			const shotName = staging
				? undefined
				: replay
					? "replay"
					: arenaView
						? arenaKindAt(tl, s.t)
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
				say({ k: "intro", call: k, on, title });
			}
			// The camera as whoever is watching has it (see cameraSetting.ts):
			// any but the broadcast's on the play, through the game itself -
			// not a replay, a look round the building, a scene of its own.
			const own =
				replay || view || staging
					? undefined
					: ownCameraAt(moment, tl, s, heard.camera);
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
			const aim = replay
				? replayAim(moment, replay, fw / fh)
				: (view?.shot ??
					own?.shot ??
					(staging
						? warmupAim(s.t, pc.narrow, fit)
						: zoomedOn(
								aimFor(moment, pc.narrow, tl, fit),
								heard.camera.zoom,
								fit,
								moment.ball,
								midAcross(moment.players),
								rimX(offenseAt(tl, s.t)),
							)));
			const rigNow = replay ? replayRig(replay) : undefined;
			if (rigNow !== s.replayRig) {
				if (replay && s.replayRig) {
					s.snapCam = true;
					s.flashAt = now;
					s.flashHold = -Infinity;
				}
				s.replayRig = rigNow;
			}
			// (In close on a man and back out: straight there, a cut.)
			if (!!closeView !== s.closeOn) {
				s.closeOn = !!closeView;
				s.snapCam = true;
			}
			// (A scene of its own moves its cameras itself, and cuts between
			// them: straight there, every frame.)
			const snap = s.snapCam || (staging && !!p.authored);
			const secs = (dt / 1000) * Math.min(24, Math.max(1, rate));
			// (Following the play, the shot held through its little moves - see
			// operate.)
			operate(
				s,
				aim,
				fit,
				secs,
				snap,
				fit || own?.hold ? s.camW * CAM_HOLD : 0,
				own?.rates,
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
			if (fit && !staging && block) {
				const { ball } = moment;
				const who =
					(ball.holder === undefined
						? undefined
						: moment.players.find((pl) => pl.pid === ball.holder)) ?? ball;
				const plain = makeCamera(
					{ x: s.camX, width: s.camW, y: fit.y(s.camW) },
					fw,
					fh,
					MAIN_RIG,
				);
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
				? standCamera(own.stand, s, s.ownEnd, fw, fh)
				: makeCamera(
						{
							x: s.camX + s.dodge,
							width: s.camW,
							y: s.camY,
							z: s.camZ,
						},
						fw,
						fh,
						replay ? replayRig(replay) : (view?.rig ?? MAIN_RIG),
					));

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
						? lastHolder(tl, s.replayDue - REPLAY_AFTER)
						: undefined;
				const team =
					pid === undefined
						? undefined
						: rosterRef.current.find((r) => r.pid === pid)?.team;
				if (team !== undefined) {
					s.wipeSide = team;
				}
			}
			// (And between clips of a highlight reel, and the key plays: down
			// to black out of one, up out of it into the next.)
			const o = dipOf({
				replay: !!replay,
				near: cut === undefined ? Infinity : Math.abs(s.t - cut),
				keyDip: Math.max(s.keyDip, s.keyHold),
				now,
				keyOut:
					p.keyPlan && !pc.follower && !pc.paused
						? keyOutAt(
								p.keyPlan,
								s.t,
								s.pace,
								p.keyMore,
								p.keyQuick ? CONDENSED_OUT_MS : undefined,
							)
						: 0,
				...(p.keyQuick ? { keyIn: CONDENSED_IN_MS } : {}),
				also: clipDipAt(tl, s.t),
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
			const ballAt = project(cam, moment.ball);
			say({
				k: "over",
				dip: o,
				flash,
				sting,
				side: s.wipeSide,
				replay: !!replay,
				ball: { x: ballAt.x / fw, y: ballAt.y / fh },
				w,
				h,
			});
			// The crowd on its feet after a big play, arms going up and out -
			// and the whole way through a tight finish.
			const crowd = crowdAt(tl, moment.t, now);
			crowdLagAt(tl, moment.t, now, s.crowdLag);

			let shotText = "";
			// (The bug's: in its last seconds, tenths - see shotClockText.)
			let bugShot = "";
			let clockText = "";
			// (Over: FINAL where the clock was, and no period; between two,
			// END Q1 - or HALF.)
			const final = !staging && isFinal(tl, s.t);
			const between = !staging && !final && isBreak(tl, s.t);
			const ended = final || between;
			if (ended !== s.ended) {
				s.ended = ended;
				say({ k: "ended", on: ended });
			}
			const late =
				!staging && !!p.clocks && finalStretchAt(p.clocks, s.t, p.numPeriods);
			if (late !== s.late) {
				s.late = late;
				say({ k: "late", on: late });
			}
			if (final) {
				clockText = finalText(pc.period);
			} else if (between) {
				clockText = breakText(pc.period, p.numPeriods);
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
				shotText = shot === undefined ? "" : String(Math.ceil(shot - 1e-6));
				bugShot = shot === undefined ? "" : shotClockText(shot);
			}
			// (The way the ball faces worked out a little ahead, each frame -
			// see warmFaces.)
			const warmFrom = performance.now();
			if (!staging) {
				warmFaces(tl, 1);
			}
			const warmMs = performance.now() - warmFrom;
			const pt = paintRef.current;
			const cr = crewRef.current;
			const working = crewAt(
				tl,
				moment.t,
				p.authored?.crew ? cr.sceneCrew : cr.crew,
			);
			const drawStart = performance.now();
			const frame: Frame = {
				ctx,
				scratch,
				sprites,
				cam,
				// (The ball in an official's hands at the height he has it.)
				moment: working.ballLift
					? {
							...moment,
							ball: { ...moment.ball, z: moment.ball.z + working.ballLift },
						}
					: moment,
				tl,
				roster: rosterRef.current,
				bodyFor: bodyOfPid,
				// (A scene of its own changing what somebody wears as it goes -
				// a draft pick's cap put on: see authored.ts.)
				lookFor: p.authored?.lookAt
					? (pid: number) => p.authored!.lookAt!(pid, moment.t, lookOf(pid))
					: lookOf,
				padColor: p.homePad,
				lineColor: p.lineColor,
				collegeLines: p.collegeLines,
				apron: p.apron,
				warmups: p.warmups,
				shotClock: shotText,
				score: staging ? undefined : pc.score,
				clock: clockText,
				period: pc.period,
				arena: {
					court: courtPicture.current,
					around: aroundRef.current,
					crowd: pt.crowd,
					courtside: pt.courtside,
					table: pt.scorersTable,
					stanchion: pt.stanchion,
					stanchionAds: pt.stanchionAds,
					boards: pt.boards,
					jumbotron: pt.jumbotron,
					rafters: pt.rafters,
					...(pt.banners ? { banners: pt.banners } : {}),
					tableTop: pt.tableTop,
					tableFront: pt.tableFront,
					bench: [pt.bench0, pt.bench1],
					benchColors: pt.benchColors,
					...(pt.bowl ? { bowl: pt.bowl } : {}),
				},
				crowd,
				crowdLag: s.crowdLag,
				now,
				// Lettering about 8 CSS pixels tall: a 7-pixel font, each of its
				// pixels this many picture pixels.
				textScale: Math.max(1, Math.round(8 / ((7 * art) / dpr))),
				cssPx: dpr / art,
				tagClear: s.covers,
				away: !!view || !!replay,
				...(closeView || (view as { close?: boolean } | undefined)?.close
					? { soft: CLOSE_SOFT }
					: {}),
				crew: [
					...working.states,
					...(staging && p.authored?.castAt ? p.authored.castAt(moment.t) : []),
				].flatMap((st) => {
					const c = cr.crewLooks.get(st.pid);
					return c
						? [
								{
									st,
									body: c.body,
									look: c.look,
									...(c.extra ? { extra: true as const } : {}),
								},
							]
						: [];
				}),
				...(staging && p.authored?.venue
					? { venue: p.authored.venue }
					: card && p.gym
						? { venue: p.gym }
						: {}),
				flashes: p.authored?.flashes
					? [...working.flashes, ...p.authored.flashes(moment.t)]
					: working.flashes,
				teamColors: p.teamColors,
				black: o >= 0.999 || flash >= 0.999 || s.wipe.hold === now,
				...(warm ? { warm: true } : {}),
			};
			// In close on a man on a long lens (the lead-in's - see leadIn.ts):
			// on the card, everything but him drawn small and made soft
			// first, him sharp over it (see gpu/focus.ts).
			if (card) {
				card.holdClose = closeOnRef.current.flatMap(
					(pid) => heads.current.get(pid)?.sprite?.deep ?? [],
				);
			}
			const focusOn = (view as { focus?: number | number[] } | undefined)
				?.focus;
			let cardFrame = frame;
			if (card && focusOn !== undefined && !frame.black && !frame.warm) {
				const { gl } = card;
				const fo = focusOnto(gl, fw, fh);
				if (fo) {
					const [back, front] = focusSplit(frame, focusOn);
					try {
						card.target = fo.fb;
						card.targetFor = "focus";
						gl.bindFramebuffer(gl.FRAMEBUFFER, fo.fb);
						const drew = prepGpu(card, back, fo.w, fo.h)();
						card.target = undefined;
						card.targetFor = undefined;
						gl.bindFramebuffer(gl.FRAMEBUFFER, null);
						if (drew) {
							focusSoften(gl, fo, fw * FOCUS_SOFT);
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
						drawnOn = !!go?.();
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
				if (!card || failed) {
					drawFrame(frame);
				}
				// The lead-in's headshots of the starters, off the 3D men -
				// under the open, never seen (see leadInHeads.ts).
				if (card && drawnOn && !failed) {
					shootHeads.current(card, frame, performance.now());
					if (fineAfterShow.current && !staging) {
						fineAfterShow.current = false;
						const [sheets, hair, close] = fineLetGo(card);
						if (sheets + hair + close > 0) {
							logLine(
								`the pregame show's close-ups let go of: ${sheets} lettering sheets, ${hair} heads of hair, ${close} heads' close-up parts`,
							);
						}
					}
				}
				// (Its first frames, under black: coming in on time now? - see
				// warming.)
				if (warm && drawnOn) {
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
					const arena =
						!facedRef.current && crowdFacesComing()
							? "crowd's faces"
							: gpu?.coming;
					const making =
						gpu && stillMaking(gpu.gl)
							? "programs"
							: gpu && gpu.behind > 0
								? "men"
								: headsDue.current > 0 || facesDue.current > 0
									? "heads"
									: arena;
					if (
						(warm.onTime >= WARM_ON_TIME && !making) ||
						shownAt - warm.first >= (arena ? WARM_ARENA_MS : WARM_MOST_MS)
					) {
						warming = undefined;
						logLine(
							`made ready on the graphics card under black in ${((shownAt - (warm.from ?? shownAt)) / 1000).toFixed(1)} s${making ? ` (${making}${arena && arena !== making ? `, ${arena}` : ""} still being made)` : ""}`,
						);
					}
				}
				if (!warming && !saidShown) {
					saidShown = true;
					pictureUp.current = true;
					say({ k: "shown" });
				}
				const done = performance.now();
				// (The page's work in the frame itself.)
				const work = done - (early ? from : began) - (card?.waited ?? 0);
				// On the card: its picture a size coarser if the card is what
				// keeps frames apart, finer if there is time (see adjustCard).
				// (And now and then, the card's own time on a whole frame: how
				// fine a picture it has time for.)
				const whole =
					card?.whole && card.whole.at > wholeSeen ? card.whole : undefined;
				if (whole) {
					wholeSeen = whole.at;
				}
				// (The page out of sight since the frame before: its first frames
				// back not judged, and a step coarser just before it went undone -
				// see cardAway.)
				if (card && lastShownAt !== undefined && awayIn(lastShownAt, shownAt)) {
					const step = cardRes.step;
					if (
						cardAway(
							cardRes,
							shownAt,
							!!step && awayIn(step.at, step.at + CARD_KEEP_MS),
						)
					) {
						logLine(
							`picture back to ${Math.round(CARD_SCALES[cardRes.level]! * 100)}%: the page went out of sight just after`,
						);
					}
				}
				lastShownAt = shownAt;
				if (
					card &&
					!still &&
					!warm &&
					cardShownAt !== undefined &&
					!benchStep()
				) {
					// (The page's: its work on the frame, worked out ahead or
					// not, and the browser's own on the page after the frame
					// before - see aheadHeld. Without that, frames 19 ms apart
					// with the page on them 15 of it read as the card's, and
					// the picture went coarser for nothing: Alex's phone,
					// 2026-12-02.)
					const all = work + (early ? prepped - began + aheadHeld : 0);
					const was = cardRes.level;
					if (adjustCard(cardRes, shownAt - cardShownAt, all, shownAt, whole)) {
						logLine(
							`picture ${cardRes.level > was ? "coarser" : "finer"}: ${Math.round(CARD_SCALES[cardRes.level]! * 100)}% of the screen's pixels across (${cardRes.why})`,
						);
					}
				} else if (card) {
					cardHeld(cardRes, shownAt);
				}
				cardShownAt = card && !still ? shownAt : undefined;
				// (The card's time on a frame looked at sooner while the
				// picture's size is in question - see resolution.ts trial.)
				if (card) {
					card.soon = cardLooking(cardRes, shownAt);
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
							fps: pacing.fps,
							w: fw,
							h: fh,
							sheet: card?.sheet,
							card: card?.card,
							faces: card?.faces,
							men: card?.menCount,
							whole: card?.whole,
							lateCard: card?.lateCard,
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
						},
					);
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
			const f = p.fouls ? foulsAt(p.fouls, s.t) : undefined;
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
				},
			});
		};

		const stop = runFrames({
			canvas: canvasRef.current,
			pacing,
			held: () => heard.controls.held,
			// (The time held not a frame late: neither for the log nor for
			// the picture's size.)
			resumed: (now) => {
				cardShownAt = undefined;
				if (meter) {
					meterHeld(meter, now);
				}
			},
			// (Paused, under a test of the card - see bench.ts: the moment
			// it is paused on drawn at the full rate, the same for each way
			// it is drawn.)
			still: () => {
				const s = play.current;
				return heard.controls.paused && !s.stepping && !s.replay && !benchOn();
			},
			tick: (now, draw, still) => {
				// (The card's test over: said to the page - see gpu/bench.ts.)
				if (heard.testing && !benchOn()) {
					heard.testing = false;
					say({ k: "testing", on: false });
				}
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
				const heads = headsIn.current - headsSeen;
				headsSeen = headsIn.current;
				const step = benchStep();
				if (!draw || !gpu || (step && !step.ahead)) {
					tick(now, draw, still);
					return;
				}
				// (Worked out ahead for a frame long gone - the page hidden a
				// while, say: this one worked out now - and what kept the page
				// meanwhile told with it, if it is slow.)
				if (a && now - a.at < AHEAD_STALE_MS) {
					a.draw?.(now);
				} else {
					// (Not over the page out of sight: no slow frame then - see
					// meter.ts.)
					missed =
						(a || unbegun) && !awayIn(a ? a.at - FRAME_MS : aheadAsked, now)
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
				const next = now + FRAME_MS;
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
			stop();
			releaseSprites(sprites);
			farm?.stop();
			if (gpuMade) {
				// (How much, as near as the meter's count can tell - see
				// glCount.ts.)
				const held = glCount?.held;
				const n = dropGpu(gpuMade);
				logLine(
					`the card let go of ${n} things${held ? ` (${Math.round((held.pics + held.points) / 1e6)} MB)` : ""}`,
				);
			}
		};
	}, [wall, heard]);

	// The score off the live box score, never off `away`/`home`: on a replay
	// those are copies (that night's looks laid over each team), made once when
	// the page opened - at 0-0 - and the box score's teams are updated in place
	// as the game plays, so nothing ever tells the copies to refresh.
	// The starting lineups: the card for the man being called, and the way
	// past them.
	const introCard = useMemo(() => {
		const c = intro.call >= 0 ? timeline?.intro?.calls[intro.call] : undefined;
		if (!c) {
			return undefined;
		}
		const p = roster.find((r) => r.pid === c.pid);
		const team = c.team === 0 ? away : home;
		const f = faces.current.get(c.pid) ?? undefined;
		return {
			name: p?.name ?? "",
			jerseyNumber: f?.jerseyNumber ?? p?.jerseyNumber,
			pos: p?.pos,
			hgt: f?.hgt,
			colors: team?.colors,
			imgURL: team?.imgURL,
			imgURLSmall: team?.imgURLSmall,
			abbrev: team?.abbrev,
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [intro.call, timeline, roster, facesVersion]);
	// The lead-in's graphics (see LeadIn.tsx).
	const leadInInfo = useMemo((): LeadInInfo | undefined => {
		if (!showPlan?.leadIn) {
			return undefined;
		}
		const bt = boxScore?.teams;
		const info = boxScore?.gamecast;
		const confs: (string | undefined)[] = boxScore?.leadIn?.confs ?? [];
		const classes: Record<number, string> = boxScore?.leadIn?.classes ?? {};
		// (A pro team's place: "3rd West".)
		const placeOf = (tid: number | undefined) => {
			const st = college ? undefined : standingOf(info, tid);
			return st ? `${helpers.ordinal(st.rank)} ${st.conf}` : undefined;
		};
		const teamOf = (t: any, b: any, conf: string | undefined): LeadInTeam => {
			const bug = bugTeamOf(t, 0, b);
			return {
				abbrev: bug?.abbrev,
				region: bug?.region,
				name: bug?.name,
				colors: bug?.colors,
				imgURL: bug?.imgURL,
				imgURLSmall: bug?.imgURLSmall,
				record: bug?.record,
				// (Its Top 25 rank - a tournament game: its seed.)
				...(typeof b?.seed === "number"
					? { rank: b.seed }
					: typeof b?.rank === "number"
						? { rank: b.rank }
						: {}),
				...(conf ? { conf } : {}),
				// ("14-2 (5-0)": a school's conference record going in, a pro
				// team's place.)
				...(college
					? b && schoolConfWL(b)
						? { confRecord: schoolConfWL(b) }
						: {}
					: placeOf(b?.tid)
						? { place: placeOf(b?.tid) }
						: {}),
			};
		};
		const menOf = (t: any): LeadInStarter[] =>
			startersOf(t).map((pid) => {
				const p = roster.find((r) => r.pid === pid);
				const f = faces.current.get(pid) ?? undefined;
				return {
					pid,
					name: p?.name ?? "",
					jerseyNumber: f?.jerseyNumber ?? p?.jerseyNumber,
					cls: classes[pid],
					...(p?.pos ? { pos: p.pos } : {}),
					...(headshots[pid] ? { head: headshots[pid] } : {}),
					hgt: f?.hgt,
					face: f?.face,
					imgURL: f?.imgURL,
					colors: f?.colors,
					jersey: f?.jersey,
					...(f?.tid !== undefined ? { tid: f.tid } : {}),
				};
			});
		// Over the bar: a college game's own line (its conference, event or
		// round - see the college score bug's), else its conference, or none;
		// a pro playoff game's series.
		const real =
			bt?.[0] &&
			bt?.[1] &&
			bt[0].tid >= 0 &&
			bt[1].tid >= 0 &&
			!boxScore?.exhibition;
		const title: string = college
			? boxScore?.bugLine ||
				(confs[0] && confs[0] === confs[1]
					? `${confs[0]} play`
					: "Non-conference")
			: ((real && boxScore?.playoffs
					? seriesLine(info, true, [bt[1], bt[0]])
					: undefined) ?? (boxScore?.playoffs ? "Playoffs" : ""));
		// Each side's key man, in close on him (see planShow): his line going
		// in.
		const keyOf = (side: 0 | 1): LeadInKey | undefined => {
			const l = leaders?.[side];
			if (!l || showPlan.leadIn?.closeOn[side] !== l.pid || !(l.gp > 0)) {
				return undefined;
			}
			const p = roster.find((r) => r.pid === l.pid);
			const f = faces.current.get(l.pid) ?? undefined;
			const per = (n: number) => n.toFixed(1);
			const cls = classes[l.pid];
			const hgt = f?.hgt;
			return {
				pid: l.pid,
				name: p?.name ?? l.name,
				jerseyNumber: f?.jerseyNumber ?? p?.jerseyNumber,
				sub: [
					cls ?? p?.pos,
					hgt ? `${Math.floor(hgt / 12)}'${Math.round(hgt) % 12}"` : undefined,
				]
					.filter(Boolean)
					.join(" "),
				label: boxScore?.playoffs ? "Playoffs" : "Season",
				stats: [
					[per(l.pts), "PPG"],
					[per(l.trb), "RPG"],
					[per(l.ast), "APG"],
				],
			};
		};
		const logo = college ? collegeLeagueLogo : leagueLogo;
		return {
			level: college ? "college" : "pro",
			teams: [
				teamOf(away, bt?.[1], college ? confs[1] : undefined),
				teamOf(home, bt?.[0], college ? confs[0] : undefined),
			],
			title,
			starters: [menOf(away), menOf(home)],
			keys: [keyOf(0), keyOf(1)],
			...(logo ? { leagueLogo: logo } : {}),
			...(!college && leagueName ? { leagueName } : {}),
			// (Its network's own bars, the file's - see LeadInBar.tsx.)
			...(boxScore?.leadInBars
				? {
						bars: boxScore.leadInBars,
						barTitle: boxScore.leadInTitle ?? "",
						...(boxScore.leadIn?.site ? { site: boxScore.leadIn.site } : {}),
					}
				: {}),
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [showPlan, roster, away, home, leaders, facesVersion, headshots]);
	const skipIntro = useCallback(() => {
		wall.page.say({ k: "skipIntro" });
	}, [wall]);

	const awayPts: number = boxScore?.teams?.[1]?.pts ?? 0;
	const homePts: number = boxScore?.teams?.[0]?.pts ?? 0;
	// (No period on: FINAL, or END Q1, where the clock was - see the frame
	// loop - and no period.)
	const quarter = ended ? "" : (boxScore?.quarterShort ?? "");
	// Who made the play the caption describes: the same team the Plays list
	// marks with a logo. Taken off `raw` so a replay shows that night's logo.
	const captionTeam = captionT === undefined ? undefined : raw[captionT];

	return (
		<PictureBox
			wrapRef={wrapRef}
			narrow={narrow}
			roster={roster}
			looksThen={looksThen}
			season={season}
			lid={lid}
			onFace={onFace}
		>
			{/* The home floor as the 2D court draws it, out of sight: the 3D court
			    makes its picture of the floor from it (see courtTexture). */}
			<div
				ref={floorRef}
				aria-hidden
				style={{
					position: "fixed",
					left: -10000,
					top: 0,
					width: 1664,
					height: 880,
					visibility: "hidden",
					pointerEvents: "none",
				}}
			>
				<LiveCourt
					scene={undefined}
					teams={[away, floorHome]}
					finals={!!boxScore?.finals}
					season={season}
					sceneMs={undefined}
				/>
			</div>
			<PictureCanvas canvasRef={canvasRef} label="Live court" />
			{gpuOn ? (
				<PictureCanvas canvasRef={gpuRef} label="Live court" smooth />
			) : null}
			{meterOn ? (
				<div
					style={{
						position: "absolute",
						left: 4,
						top: 4,
						zIndex: 5,
						maxWidth: "calc(100% - 8px)",
						display: "flex",
						flexDirection: "column",
						alignItems: "flex-start",
						gap: 3,
						pointerEvents: "none",
					}}
				>
					<div
						ref={meterRef}
						aria-hidden
						style={{
							padding: "1px 5px",
							font: "10px/1.4 monospace",
							color: "#fff",
							background: "rgba(0,0,0,0.6)",
							borderRadius: 3,
						}}
					/>
					<div
						style={{
							display: "flex",
							flexWrap: "wrap",
							alignItems: "flex-start",
							gap: 3,
						}}
					>
						{Array.from({ length: logSplit ?? LOG_BUTTONS }, (_, part) => (
							<button
								key={part}
								type="button"
								title={
									part === 0
										? "Copy what the 3D game logged on this device, to paste: the latest games first"
										: "Copy the next part of the log"
								}
								style={LOG_BUTTON}
								onClick={(e) => {
									e.stopPropagation();
									void (async () => {
										const ok =
											part < logParts(logSplit).length
												? await copyLog(part, logSplit)
												: "none";
										setCopied({ part, ok });
										setTimeout(() => setCopied(undefined), 2000);
									})();
								}}
							>
								{copied?.part !== part
									? `Copy log ${part + 1}`
									: copied.ok === "none"
										? "No more"
										: copied.ok
											? "Copied"
											: "Couldn't copy"}
							</button>
						))}
						{logAsking ? (
							<form
								style={{ display: "flex", gap: 3, pointerEvents: "auto" }}
								onSubmit={(e) => {
									e.preventDefault();
									const n = Math.floor(Number(logAsk));
									setLogAsking(false);
									if (!(n >= 1)) {
										return;
									}
									const k = Math.min(LOG_SPLIT_MOST, n);
									setLogSplit(k);
									try {
										localStorage.setItem(LOG_SPLIT_KEY, String(k));
									} catch {
										// (Kept in this tab only.)
									}
								}}
							>
								<input
									type="number"
									inputMode="numeric"
									min={1}
									max={LOG_SPLIT_MOST}
									aria-label="Parts"
									title="How many parts to split the log into"
									// eslint-disable-next-line jsx-a11y/no-autofocus
									autoFocus
									value={logAsk}
									onChange={(e) => setLogAsk(e.target.value)}
									onClick={(e) => e.stopPropagation()}
									onKeyDown={(e) => e.stopPropagation()}
									style={{
										width: 48,
										height: 19,
										boxSizing: "border-box",
										padding: "0 4px",
										// (16 px: no smaller, or the phone zooms in on it.)
										font: "16px/1 system-ui, -apple-system, sans-serif",
										color: "#fff",
										background: "rgba(0,0,0,0.6)",
										border: "1px solid rgba(255,255,255,0.35)",
										borderRadius: 3,
									}}
								/>
								<button
									type="submit"
									style={LOG_BUTTON}
									onClick={(e) => e.stopPropagation()}
								>
									OK
								</button>
							</form>
						) : (
							<button
								type="button"
								title="Split the log into how many parts"
								style={LOG_BUTTON}
								onClick={(e) => {
									e.stopPropagation();
									setLogAsk(String(logSplit ?? LOG_BUTTONS));
									setLogAsking(true);
								}}
							>
								More
							</button>
						)}
						{gpuOn ? (
							<button
								type="button"
								title="Test the graphics card (about 20 s); the result goes in the log"
								disabled={testing}
								style={{
									padding: "2px 8px",
									font: "11px/1.4 system-ui, -apple-system, sans-serif",
									fontWeight: 600,
									color: "#fff",
									background: "rgba(0,0,0,0.6)",
									border: "1px solid rgba(255,255,255,0.35)",
									borderRadius: 3,
									cursor: testing ? "default" : "pointer",
									pointerEvents: "auto",
								}}
								onClick={(e) => {
									e.stopPropagation();
									wall.page.say({ k: "test", at: performance.now() });
								}}
							>
								{testing ? "Testing…" : "Test"}
							</button>
						) : null}
					</div>
				</div>
			) : null}
			<Overlays
				dipRef={dipRef}
				flashRef={flashRef}
				stingRefs={stingRefs}
				replayRef={replayRef}
				teams={[away, home]}
				logos={[awayLogo, homeLogo]}
				// (Still being staged - see stageCourt.ts: not stuck. The pregame
				// show is what it is staged behind.)
				staging={
					!timeline && !(showOn && showPlan) && !!events && events.length > 0
				}
			/>
			{authoredProp ? (
				authoredProp.card && intro.call >= 0 ? (
					<IntroCard info={authoredProp.card} callKey={intro.call} />
				) : null
			) : introCard ? (
				<IntroCard info={introCard} callKey={intro.call} />
			) : null}
			{authored?.overlay}
			{intro.title && (!authored || showOn) ? (
				<IntroTitle playoffs={!!timeline?.intro?.big} />
			) : null}
			{showOn && showPlan?.leadIn && leadInInfo ? (
				<LeadIn info={leadInInfo} tickRef={leadInTick} />
			) : null}
			{showOn && showPlan && stagedTl && !follower && !along ? (
				<button
					type="button"
					onClick={() => setShowOver(true)}
					style={{
						position: "absolute",
						right: "2cqw",
						bottom: "2cqw",
						zIndex: 2,
						padding: "0.4em 0.9em",
						fontFamily:
							"system-ui, -apple-system, Segoe UI, Roboto, sans-serif",
						fontWeight: 700,
						fontSize: "clamp(11px, 1.6cqw, 14px)",
						color: "#fff",
						background: "rgba(10, 10, 14, 0.7)",
						border: "1px solid rgba(255, 255, 255, 0.35)",
						borderRadius: 999,
						cursor: "pointer",
					}}
				>
					Skip ›
				</button>
			) : null}
			{newerThere ? (
				<button
					type="button"
					onClick={() => freshReload("Update pressed in the 3D game")}
					style={{
						position: "absolute",
						left: "2cqw",
						top: "2cqw",
						padding: "0.4em 0.9em",
						fontFamily:
							"system-ui, -apple-system, Segoe UI, Roboto, sans-serif",
						fontWeight: 700,
						fontSize: "clamp(11px, 1.6cqw, 14px)",
						color: "#fff",
						background: "rgba(10, 10, 14, 0.7)",
						border: "1px solid rgba(255, 255, 255, 0.35)",
						borderRadius: 999,
						cursor: "pointer",
					}}
				>
					Reload to watch the same game
				</button>
			) : null}
			{intro.on && !follower && !along && !authored ? (
				<button
					type="button"
					onClick={skipIntro}
					style={{
						position: "absolute",
						right: "2cqw",
						bottom: "2cqw",
						padding: "0.4em 0.9em",
						fontFamily:
							"system-ui, -apple-system, Segoe UI, Roboto, sans-serif",
						fontWeight: 700,
						fontSize: "clamp(10px, 1.6cqw, 14px)",
						color: "#fff",
						background: "rgba(10, 10, 14, 0.7)",
						border: "1px solid rgba(255, 255, 255, 0.35)",
						borderRadius: 999,
						cursor: "pointer",
					}}
				>
					Skip intro ›
				</button>
			) : null}
			<GameBug
				bugRef={bugRef}
				own={scoreBug === undefined ? boxScore?.scoreBug : scoreBug}
				hidden={intro.on || preview || !!authored}
				away={bugTeamOf(
					away,
					awayPts,
					boxScore?.teams?.[1],
					standingOf(boxScore?.gamecast, boxScore?.teams?.[1]?.tid),
				)}
				home={bugTeamOf(
					home,
					homePts,
					boxScore?.teams?.[0],
					standingOf(boxScore?.gamecast, boxScore?.teams?.[0]?.tid),
				)}
				quarter={quarter}
				late={late}
				series={
					// (A college game's: what kind of game it is - see
					// collegeBugLine.)
					typeof boxScore?.bugLine === "string"
						? boxScore.bugLine
						: boxScore?.teams?.[0] && boxScore?.teams?.[1]
							? seriesLine(boxScore.gamecast, !!boxScore.playoffs, [
									boxScore.teams[1],
									boxScore.teams[0],
								])
							: undefined
				}
				day={
					typeof boxScore?.date === "string"
						? weekdayName(boxScore.date)
						: undefined
				}
				refs={bugRefs}
			/>
			<Caption caption={caption} team={captionTeam} home={home} />
		</PictureBox>
	);
};

export default Court3D;

// What the first court of a visit sets up for itself, done ahead of it (the
// Nightly Recap's, while its poster is up): the crowd's faces made, a face
// at a time, and - `all`, with nothing on the screen moving for it to hold
// up - the card that draws the men checked against the page. Once a visit.
export const warmCourt = (all: boolean) => {
	void crowdFaces();
	if (all) {
		glReady();
	}
};
