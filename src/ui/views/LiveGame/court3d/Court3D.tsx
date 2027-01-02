import { atPanAm } from "./panAm.ts";
import { atKohl } from "./kohl.ts";
import { schoolSideSid } from "../../../../common/college.ts";
import { atMackey } from "./mackey.ts";
import { atRupp } from "./rupp.ts";
import type { ScoreBugStyle } from "../../../../common/types.ts";
import type { ClockGame } from "../../../../common/clockGame.ts";
import { isSchoolTid } from "../../../../common/college.ts";
import { getRoomClockOffset, roomNow } from "../../../../common/roomClock.ts";
import {
	memo,
	startTransition,
	useCallback,
	useEffect,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
	type ReactNode,
} from "react";
import { useLocal } from "../../../util/local.ts";
import type { ReplayLooks } from "../../../../common/types.ts";
import { weekdayName } from "../../../../common/calendarDates.ts";
import LiveCourt from "../LiveCourt.tsx";
import { PictureSpace } from "../../../components/pictureControls.tsx";
import { arenaSoundOf } from "./sound/arena.ts";
import { GameSound } from "./sound/engine.ts";
import {
	bankBytes,
	buildingOf,
	forgetBank,
	loadBank,
	soundEraOf,
} from "./sound/bank.ts";
import { readPack } from "./sound/pack.ts";
import { setBallSeason } from "./gameBall.ts";
import { keepSoundAwake, useSoundContext, wakeSound } from "./sound/context.ts";
import { onSoundVolume, soundVolume, useSound } from "./sound/setting.ts";
import { setBuildingOn } from "./buildingOn.ts";
import type { Cover } from "./camera.ts";
import { courtTexture } from "./courtTexture.ts";
import { useCourtArt } from "../courtArt/useCourtArt.ts";
import { useWideFloor } from "../useWideFloor.ts";
import { gameBowlKey, homeLeftOf, neutralHost, siteOf } from "./neutralSite.ts";
import { crowdFaces } from "./crowdFaces.ts";
import { houseFill } from "./houseNight.ts";
import { gpuHere, meterHere } from "./gpu/setting.ts";
import { practiceGymOf } from "./teamDay/practiceGym.ts";
import { possessionSimHere } from "./possession/setting.ts";
import { switchesOf } from "./switches.ts";
import { playsHere } from "./floor/setting.ts";
import { courtFace } from "./courtFace.ts";
import {
	courtRosterOf,
	courtTeamsOf,
	introKindOf,
	seasonOf,
	startersOf,
} from "./courtInput.ts";
import { toWorker } from "../../../util/toWorker.ts";
import { clearsThrough } from "../../../../common/clearUp.ts";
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
	NARROW_W,
	setOpacity,
	showCaption,
	showWipe,
	useStaged,
	useStakes,
	useFaces,
	useViewSize,
} from "./broadcast.ts";
import { clipLean } from "./detail.ts";
import {
	besideNoMore,
	seenOfKept,
	pagePlaying,
	nothingUpYet,
	pageStarting,
	startFirstHere,
	pictureLow,
	stageCourt,
	leftToBuild,
	stageFirst,
	stagingWantsMore,
	stretchThrough,
	type Wants,
	whenOutOfIt,
} from "./stageCourt.ts";
import { courtsUp, courtUp, goesFromGameToGame } from "./aheadAsk.ts";
import {
	haveOf,
	makeClockJoin,
	makeReach,
	type ClockJoin,
} from "./clockJoin.ts";
import {
	CLOCK_AHEAD_MS,
	JOIN_USUAL_MS,
	joinTakes,
	joinTook,
} from "./joinTime.ts";
import {
	buildFirstHere,
	breathe,
	buildsBesideHere,
	joinBuildLine,
	watchPageGone,
	whenBreather,
	whenNoRoomBeside,
} from "./buildFirst.ts";
import { watchFirstBuilt } from "./builderRoom.ts";
import { buildingAhead, courtInputOf } from "./prestage.ts";
import { whenAlone } from "./oneAtATime.ts";
import { partsOf, type Staged } from "./parts.ts";
import type { RecapPick } from "./recapPlays.ts";
import { heardAs, type FollowReport, type Shown } from "./follow.ts";
import { freshReload } from "../../../util/freshReload.ts";
import { keyOptsOf, type KeyPlaySettings, partsSeen } from "./keyPlays.ts";
import { cameraText, getCamera, onCamera } from "./cameraSetting.ts";
import {
	DEFAULT_PAD,
	type GameOf,
	type LooksOf,
	sameGame,
	sameLooks,
} from "./pageTells.ts";
import {
	buildingComing,
	courtComing,
	courtThreadAsked,
	courtThreadHere,
	openCourtThread,
	threadBroke,
} from "./courtHost.ts";
import { buildHere, coarseHere } from "./here.ts";
import { glReport } from "./cardAsked.ts";
import { registerCaptureExtra } from "../../../util/syncDebugStore.ts";
import {
	type Controls,
	type CourtSays,
	type End,
	makeWall,
	type PageSays,
} from "./wall.ts";
import type { BugRefs } from "./ScoreBug.tsx";
import { usePacing } from "./pacing.ts";
import "./shoeArtPage.ts";
import type { ShotSpot } from "../gamecast/shots.ts";
import { seriesLine } from "../gamecast/seriesLine.ts";
import { bugShown, type BugShown, useBugRefs, writeBug } from "./bugWriter.ts";
import { ArenaName, arenaNamed } from "./ArenaName.tsx";
import { IntroCard, IntroTitle } from "./IntroCard.tsx";
import { noArenaIn } from "./arenaNone.ts";
import type { Authored } from "./authored.ts";
import { LeadIn, type LeadInInfo } from "./LeadIn.tsx";
import { type FrontTold, LeadInFront } from "./LeadInFront.tsx";
import type { FrontCover } from "./leadInFront.ts";
import { LeadInSkip } from "./LeadInSkip.tsx";
import { leadInBarsOf, leadInInfoOf, starsOf } from "./leadInInfo.ts";
import { leadInCalls, startersClear } from "./leadInTimes.ts";
import { SendLogButton } from "../../../components/SendLogButton.tsx";
import { logLine, logRun, logText } from "./runLog.ts";
import { renderBegins, renderEnds, renderLong } from "./renderTime.ts";
import { watchMemory } from "./memory.ts";
import { stakesFelt } from "./mood.ts";
import { watchHeld } from "./heldLog.ts";

// THE 3D COURT: the game as a broadcast - the home team's own floor, the
// players with their faces, a camera that follows the ball - acting out the
// play-by-play, in place of the 2D court when this device has chosen it.
//
// The whole game is staged up front (see director.ts), so playback is a clock
// running along that timeline. As it gets to the moment a line happens, it
// asks the page for it (onReady) and goes on, never waiting for the page's
// playback cursor (events consumed) to move past it (see show.ts goesBy) - so
// the animation, not a timer, sets the pace, and every line's text appears as
// its play happens on screen.

// (3D games shown on this page so far - see the log's head.)
let gamesOnPage = 0;

// WHAT THE COURT IS DOING ON THIS DEVICE, as it last said (see
// courtFrames.ts doingText): a line of a capture of the log.
let doingTold: string | undefined;
registerCaptureExtra(
	() => doingTold ?? `court3d: not drawn yet; card ${glReport()}`,
);

// WHAT DRAWS THE COURT, loaded on the page only where the page draws it: a phone
// has the court on a thread of its own (see courtHost.ts), and was 17 MB fuller
// all game for all of this on the page as well, never used (2027-01-01).
const courtHere = () => import("./court.ts");
if (!courtThreadAsked()) {
	courtHere().catch(() => {});
}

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

// The starting lineups as the court tells them: the man being called (his
// place in the order, -1 none), who he is and of which side, on, the title
// up, a playoff game's big night (see wall.ts).
type IntroTold = Omit<Extract<CourtSays, { k: "intro" }>, "k">;
const NO_INTRO: IntroTold = {
	call: -1,
	on: false,
	title: false,
	pid: undefined,
	team: undefined,
	big: false,
};
// The pregame show as the court tells it (see courtGame.ts): on, over or
// skipped, planned (which time), its lead-in's men in close.
type ShowTold = Omit<Extract<CourtSays, { k: "show" }>, "k">;
const NO_SHOW: ShowTold = {
	on: false,
	over: false,
	planned: false,
	n: 0,
	leadIn: undefined,
};

// THE PAGE'S END OF THE WALL (see wall.ts): what the page does with each
// message from the court - the score bug written, the sound played, what is
// over the picture shown, the play-by-play stepped on, the pregame show and
// its lead-in, the game's staging - with the callbacks and the setters of
// its latest render (`calls`). (Made once, out here: see usePainted.)
type PageCalls = {
	onReady: (to?: number, from?: number) => void;
	onJump: ((cursor: number, from?: number) => void) | undefined;
	onLost: (() => void) | undefined;
	onLive: ((on: boolean) => void) | undefined;
	onTime: ((q: string, clock: string) => void) | undefined;
	onCut: ((k: number) => void) | undefined;
	onShown: (() => void) | undefined;
	onSettled: () => void;
	report: { current: Shown | undefined } | undefined;
	authored: Authored | undefined;
	setIntro: (intro: IntroTold) => void;
	setEnded: (on: boolean) => void;
	setLate: (on: boolean) => void;
	onWaits: (on: boolean) => void;
	setTip: (on: boolean) => void;
	// The building's name up over it, before the tip.
	setNamed: (on: boolean) => void;
	setTesting: (on: boolean) => void;
	setShow: (show: ShowTold) => void;
	setHeadshots: (
		f: (was: Record<number, string>) => Record<number, string>,
	) => void;
	setPortraits: (
		f: (was: Record<number, string>) => Record<number, string>,
	) => void;
	setStaging: (on: boolean) => void;
	setShowable: (on: boolean) => void;
	setNewerThere: (on: boolean) => void;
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
	canvasRef,
	gpuRef,
	meterRef,
	lostSaid,
	leadInTick,
	shots,
	headsHere,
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
	canvasRef: { current: HTMLCanvasElement | null };
	gpuRef: { current: HTMLCanvasElement | null };
	meterRef: El;
	// (Playing along given up, said to the page once.)
	lostSaid: { current: boolean };
	// (The lead-in's graphics kept in time with it - see LeadIn.tsx.)
	leadInTick: { current: ((t: number) => void) | undefined };
	// (The lead-in's headshots: the show they are for, and their pictures'
	// URLs - let go of with it.)
	shots: { current: { n: number; urls: string[] } };
	// (How many of the men's heads are in, as the court says.)
	headsHere: { current: number };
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
			case "waits":
				c.onWaits(m.on);
				return;
			case "low":
				pictureLow(m.left);
				return;
			case "tip":
				c.setTip(m.on);
				return;
			case "named":
				c.setNamed(m.on);
				return;
			case "intro":
				c.setIntro({
					call: m.call,
					on: m.on,
					title: m.title,
					pid: m.pid,
					team: m.team,
					big: m.big,
				});
				return;
			case "sound":
				sound.current?.hear(m.score);
				return;
			case "over": {
				setOpacity(dipRef.current, m.veiled ? 0 : m.dip);
				setOpacity(flashRef.current, m.veiled ? 0 : m.flash);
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
				c.onReady(m.to, m.from);
				return;
			case "building":
				setBuildingOn(m.building);
				return;
			case "jump":
				c.onJump?.(m.cursor, m.from);
				return;
			case "cut":
				c.onCut?.(m.clip);
				return;
			case "lost":
				if (!lostSaid.current) {
					lostSaid.current = true;
					if (m.newer) {
						c.setNewerThere(true);
					}
					c.onLost?.();
				}
				return;
			case "shown":
				c.onShown?.();
				return;
			case "settled":
				c.onSettled();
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
			case "show": {
				// (Another show planned: the last one's headshots let go of.)
				if (m.n !== shots.current.n) {
					for (const url of shots.current.urls) {
						URL.revokeObjectURL(url);
					}
					shots.current = { n: m.n, urls: [] };
					c.setHeadshots(() => ({}));
					c.setPortraits(() => ({}));
				}
				c.setShow({
					on: m.on,
					over: m.over,
					planned: m.planned,
					n: m.n,
					leadIn: m.leadIn,
				});
				return;
			}
			case "leadIn":
				leadInTick.current?.(m.t);
				return;
			case "headshot": {
				if (m.n !== shots.current.n) {
					return;
				}
				const url = URL.createObjectURL(m.blob);
				shots.current.urls.push(url);
				(m.portrait ? c.setPortraits : c.setHeadshots)((was) => ({
					...was,
					[m.pid]: url,
				}));
				return;
			}
			case "staging":
				c.setStaging(m.on);
				return;
			case "showable":
				c.setShowable(m.on);
				return;
			case "live":
				c.onLive?.(m.on);
				return;
			case "time":
				c.onTime?.(m.q, m.clock);
				return;
			case "heads":
				headsHere.current = m.n;
				return;
			case "doing":
				doingTold = m.text;
				return;
			case "laid": {
				// (A picture drawn off the page: its canvas laid by the page.)
				const el = m.card ? gpuRef.current : canvasRef.current;
				if (el) {
					el.style.width = `${m.w}px`;
					el.style.height = `${m.h}px`;
				}
				return;
			}
			case "fail":
				// (Said only off the page - see courtHost.ts.)
				return;
			case "ask": {
				// What only the page can have: the league's, asked of it.
				const n = m.n;
				const answer = (a: unknown) => page.say({ k: "answer", n, a });
				const none = () =>
					page.say({ k: "answer", n, a: undefined, failed: true });
				if (m.ask.what === "jerseySkins") {
					void toWorker("main", "getJerseySkins", m.ask.ids).then(answer, none);
				} else {
					// (Typed as a promise of one: it's the url.)
					void toWorker("main", "getLeagueTrophy", undefined)
						.then(async (got) => await got)
						.then(answer, none);
				}
				return;
			}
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
	a.noCardWait === b.noCardWait &&
	a.cover === b.cover &&
	a.keyPlays === b.keyPlays &&
	a.condensed === b.condensed &&
	a.whole === b.whole &&
	a.dpr === b.dpr &&
	a.clockOff === b.clockOff;

// (How long till the floor's picture is made again, each time something of
// it was not to be had - see courtTexture's missing.)
const COURT_AGAIN_MS = [2000, 5000, 15_000];

// (The camera into the log once it has been left alone this long, ms.)
const CAMERA_TOLD_MS = 1500;

// (The longest a phone's staging waits for its page's own start, ms - see
// pageStarted: Ben's iPhone 15 made its picture ready in 3-11 s.)
const START_HELD_MOST_MS = 15_000;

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
	onReady: (to?: number, from?: number) => void;
	// Key plays: on past the plays left out, the page catching up to
	// `cursor` events.
	onJump?: (cursor: number, from?: number) => void;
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
	// Staged far enough to show (a clip, through its first play), its
	// picture up out of black: told once.
	onShowable?: () => void;
	// In a box of its own (a dialog's): no room left under the picture.
	flush?: boolean;
	// Never a sound from it (one beside another: see SideGames.tsx).
	quiet?: boolean;
	// One of several up at once, in a small picture: on a computer, drawn on
	// a thread of its own (see courtHost.ts).
	beside?: boolean;
	// A game on the league's clock (see clockReel.ts): what it plays by -
	// and whether its picture is up and on the moment the clock is at, as
	// that changes. Its page shows something else till it is, and none of
	// what a game is come up on (its city, its show, how far it is built).
	clock?: ClockGame;
	onLive?: (on: boolean) => void;
	// Its period and clock as the picture has them, as each second goes by.
	onTime?: (q: string, clock: string) => void;
};

// Where the picture is, for how fine it is found it can be drawn there (see
// resolution.ts ceilKept): a game's - its pregame show too - or a scene's of
// its own or a look at the court, each kind by the band of made-up games it
// is given (the draft's stage, a team's day in its rooms, a headline...).
const cardPlace = (gid: number | undefined, scene: boolean) =>
	scene && gid !== undefined && gid < 0
		? `scene ${Math.floor(-gid / 100_000)}`
		: "game";

// (The log's button, and those beside it - see runLog.ts.)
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

// (ms) The lead-in up to the arena longer than this: slow to build.
const LONG_COMING_MS = 32_000;

const CourtHere = ({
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
	flush = false,
	quiet = false,
	beside = false,
	clock,
	onLive,
	onTime,
	join,
	onThreadBroke,
	cover,
	skipped = false,
	told,
	onReadyToGo,
	waits = false,
}: Props & {
	// (The court on a thread of its own gone wrong: made again, here.)
	onThreadBroke?: () => void;
	// On the league's clock: the part of it to have next (see clockJoin.ts).
	join?: ClockJoin;
	// The lead-in still on over it, and what it is to do behind that (see
	// leadInFront.ts coverOf); skipped or not; what of it has been up.
	cover?: FrontCover;
	skipped?: boolean;
	told?: FrontTold;
	// The game staged far enough to go to its tip.
	onReadyToGo?: () => void;
	// On the page before there is any of the game to show: nothing made for it
	// but what is the page's own (see useBuiltFirst's `under`).
	waits?: boolean;
}) => {
	const onThreadBrokeRef = useRef(onThreadBroke);
	onThreadBrokeRef.current = onThreadBroke;
	// (Its own render timed for the frame rate meter - see renderTime.ts -
	// and how long it took, for the log: see renderLong.)
	const timed = useRef(false);
	timed.current = renderBegins();
	const rendered = useRef<number | undefined>(undefined);
	useLayoutEffect(() => {
		rendered.current = timed.current ? renderEnds() : undefined;
	});
	// A CLIP (a court to a line): drawn at the lean step, from before
	// anything of it is asked for - its men's heads, its pictures - to its
	// last frame (see detail.ts clipLean).
	const clip = until !== undefined;
	useLayoutEffect(() => (clip ? clipLean() : undefined), [clip]);
	// THE WALL between the court and the page (see wall.ts): what the page
	// says kept till the court is made to hear it - on this thread, or on
	// one of its own (see the court, below).
	const wall = useState(makeWall)[0];
	// A scene of its own (see authored.ts): read by the court, which outlives
	// any one render.
	// Come on with its lead-in skipped already: straight to its tip. And one
	// that was a long time coming, a brief one from here (see leadIn.ts
	// LeadInPace). (Both as it comes on: its show is planned once.)
	const cameOn = useRef<{ straight: boolean; brief: boolean }>(undefined);
	if (!waits) {
		cameOn.current ??= {
			straight: skipped,
			brief: !!told && told.ms > LONG_COMING_MS,
		};
	}
	const { straight = false, brief = false } = cameOn.current ?? {};
	const sceneRef = useRef(authoredProp);
	sceneRef.current = authoredProp;
	const onShotsRef = useRef(onShots);
	onShotsRef.current = onShots;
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
	// A neutral floor (a college tournament's, an event's - see
	// neutralSite.ts): the building and its floor the event's, in its city,
	// never the better seed's.
	const site = siteOf(boxScore?.arena);
	// A scrimmage in the team's own practice gym (see teamDay/gymGame.ts):
	// played there, not in its arena (drawn so on the court's side - see
	// courtLooks.ts).
	const practiceGym: unknown = boxScore?.practiceGym;
	const ownScene = preview || !!authoredProp;
	const gym = useMemo(
		() => (ownScene ? undefined : practiceGymOf({ practiceGym })),
		[practiceGym, ownScene],
	);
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
	const phillyVenue = !site && !practiceGym && !boxScore?.neutralSite &&
		!!boxScore?.arena?.phillyHome && home?.abbrev === "MLN" &&
		gameBowlKey(home, season, boxScore.arena) === "philadelphia";
	const gardenVenue = !site && !practiceGym && !boxScore?.neutralSite &&
		home?.abbrev === "QNS" && gameBowlKey(home, season, boxScore?.arena) === "newyork";
	const capitalVenue = !site && !practiceGym && !boxScore?.neutralSite &&
		!boxScore?.arena?.own && home?.abbrev === "WAS" && season === 2027 &&
		gameBowlKey(home, season, boxScore?.arena) === "washington";
	const fedexVenue = !site && !practiceGym && !boxScore?.neutralSite &&
		!boxScore?.arena?.own && home?.abbrev === "MEM" && season === 2026 &&
		gameBowlKey(home, season, boxScore?.arena) === "memphis";
	const fiservVenue = !site && !practiceGym && !boxScore?.neutralSite &&
		!boxScore?.arena?.own && home?.abbrev === "MIL" && season === 2026 &&
		gameBowlKey(home, season, boxScore?.arena) === "milwaukee";
	const panAmVenue = !site && !practiceGym && !boxScore?.neutralSite &&
		!boxScore?.arena?.own && atPanAm(home, schoolSideSid(home), season);
	const kohlVenue = !site && !practiceGym && !boxScore?.neutralSite &&
		!boxScore?.arena?.own && atKohl(home, schoolSideSid(home), season);
	const mackeyVenue = !site && !practiceGym && !boxScore?.neutralSite &&
		!boxScore?.arena?.own && atMackey(home, schoolSideSid(home), season);
	const ruppVenue = !site && !practiceGym && !boxScore?.neutralSite &&
		!boxScore?.arena?.own && atRupp(home, schoolSideSid(home), season);
	const barnVenue =
		!site && !practiceGym && !boxScore?.neutralSite &&
		home?.abbrev === "MIN" &&
		gameBowlKey(home, season, boxScore?.arena) === "barn";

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
		season: boxScore?.season,
		nationalTitle: boxScore?.nationalTitle,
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
	// (What the officials may look at again: see reviews.ts.)
	const playedIn = seasonOf(boxScore);
	// The game staged, off the page's thread (see stageCourt.ts and the
	// engine's useStaged) - the court on the warm-ups until it is. A part at
	// a time (see parts.ts): the first played as soon as it is in, each after
	// it as it comes (see `onTl`).
	const shotsOf = async (tl: Staged) => {
		try {
			// (Worked out where it was staged, all but always.)
			const spots = tl.spots ?? (await import("./shotSpots.ts")).shotSpots(tl);
			onShotsRef.current?.(spots);
		} catch {
			// The chart just doesn't show.
		}
	};
	// A clip's lines, first to last (see stageCourt): only the period they
	// are in staged. (Where it was when it opened: the cursor moves on as it
	// plays.)
	const clipFrom = useRef(cursor);
	// WHAT OF THE GAME TO STAGE FIRST (see stageCourt.ts nextPart): worked
	// out below, once the game's parts are known.
	const stagingWants = useRef<() => Wants | undefined>(undefined);
	// (The game on the screen stood still for its next part: see wall.ts.)
	const standsStill = useRef<{ gid: number | undefined }>(undefined);
	// THE PAGE'S OWN START OVER - its picture made ready and up, its first
	// frames on time after it (the court says "settled": see courtFrames.ts
	// SETTLED_ON_TIME) - and the game staged only from then, on a phone (see
	// stageCourt.ts START ORDER). Or not by START_HELD_MOST_MS: staged all the
	// same, not left waiting on a picture that does not come.
	const pageStarted = useRef(false);
	// (And no game's staging begun meanwhile, this one's or any other's -
	// see stageCourt.ts pageStarting: over with the page's start.)
	const startOver = useRef<() => void>(() => {});
	// (A clip's, on a phone: from when its play is in - see stageCourt.ts A
	// CLIP FIRST.)
	const [clipIn, setClipIn] = useState<number | undefined>();
	const clipWaits = clip && startFirstHere() && clipIn !== gid;
	useEffect(() => {
		if (clipWaits || waits) {
			pageStarted.current = false;
			return;
		}
		// (Come on with the lead-in still moving over it - a computer: the game
		// staged under that, not left till a picture nobody sees yet is up.)
		if (cover === "moving") {
			pageStarted.current = true;
			stagingWantsMore();
			return;
		}
		pageStarted.current = false;
		const over = pageStarting();
		startOver.current = over;
		const t = setTimeout(() => {
			if (!pageStarted.current) {
				pageStarted.current = true;
				over();
				logLine(
					`staging no longer held: the picture not made ready in ${START_HELD_MOST_MS / 1000} s`,
				);
				stagingWantsMore();
			}
		}, START_HELD_MOST_MS);
		return () => {
			clearTimeout(t);
			over();
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [gid, clipWaits, waits]);
	// (Which bench is the home team's, in the building it is in.)
	const ends = homeLeftOf(home, boxScore);
	const { timeline: latestTl } = useStaged<Staged>(
		waits ? undefined : events,
		roster,
		`${gid}|${gender}|${introKind}|${JSON.stringify(stakes ?? null)}|${JSON.stringify(switches ?? null)}|${playedIn}|${ends.homeLeft === true}`,
		(w) =>
			stageCourt(
				{
					events: events!,
					players: roster,
					gid,
					gender,
					intro: introKind,
					stakes,
					season: playedIn,
					...ends,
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
			setClipIn(gid);
			onStagedRef.current?.(gid);
		},
		shotsOf,
		() => stagingWants.current?.(),
	);
	// (The game as far as it is staged, told the court as more of it comes
	// in - see below: the court goes on into each part of it from where the
	// part before ends, see courtGame.ts.)

	// THE PREGAME SHOW (see pregameShow.ts), in place of the warm-ups while
	// the game is staged - planned and played on the court (see
	// courtGame.ts): as it tells it, on, over or skipped, planned, and its
	// lead-in's men in close.
	const [show, setShow] = useState<ShowTold>(NO_SHOW);
	// (A scene of the court's own on: the show's.)
	const showScene = show.on && show.planned;
	// A college game: its broadcast's lead-in in place of the board.
	const college =
		typeof boxScore?.teams?.[0]?.tid === "number" &&
		isSchoolTid(boxScore.teams[0].tid);
	const leadInTick = useRef<((t: number) => void) | undefined>(undefined);
	// The starters' headshots for the lead-in's bars, off the 3D men (see
	// leadInHeads.ts), as the court takes them: each one's picture - and
	// the show they are for, the pictures let go of with it.
	const [headshots, setHeadshots] = useState<Record<number, string>>({});
	// (And each side's star's, for his card.)
	const [portraits, setPortraits] = useState<Record<number, string>>({});
	const shots = useRef<{ n: number; urls: string[] }>({ n: 0, urls: [] });
	// Each side's star, road first (see leadInInfo.ts starsOf).
	const stars = useMemo(
		() => starsOf(boxScore),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[boxScore?.gamecast, boxScore?.teams],
	);
	// The game still being staged, with nothing in its place (not stuck -
	// see Overlays), and staged far enough to show: as the court says.
	const [staging, setStaging] = useState(() => !!events && events.length > 0);
	const [showable, setShowable] = useState(false);
	const onReadyToGoRef = useRef(onReadyToGo);
	onReadyToGoRef.current = onReadyToGo;
	useEffect(() => {
		if (showable) {
			onReadyToGoRef.current?.();
		}
	}, [showable]);
	// The box score's periods, and who was expected to win, by how much, on
	// a neutral floor or not (for the key plays - see courtGame.ts).
	const spread: unknown = boxScore?.spread;
	const neutralSite = !!boxScore?.neutralSite;
	// The game's parts (see parts.ts).
	const gameParts = useMemo(
		() => (events && events.length > 0 ? partsOf(events) : []),
		[events],
	);
	// The part the game on the screen is in - staged first, the parts the
	// page went past left out (following a league-mate's game too: where it
	// is now, not where this court has got to) - see stageCourt.ts.
	const partAt = gameParts.findIndex((part) => cursor <= part.to);
	const partOn = partAt < 0 ? Math.max(0, gameParts.length - 1) : partAt;
	const reach = useMemo(
		() =>
			join &&
			(coarseHere()
				? makeReach(join.on, REACH_LEAST_MS, REACH_MOST_MS)
				: makeReach(join.on, SEVERAL_LEAST_MS, SEVERAL_MOST_MS)),
		[join],
	);
	// The parts of it anybody is to be seen in, only its key plays watched: the
	// rest are run through (see director.ts's ROUGH).
	const started = !!latestTl;
	const reelOn =
		!!keyPlays?.settings.on &&
		!clock &&
		!picks &&
		!condensed &&
		until === undefined;
	const seenIn = useMemo(
		() =>
			reelOn && events
				? partsSeen(
						events,
						gameParts,
						keyPlays.settings,
						keyOptsOf({
							rate,
							numPeriods: boxScore?.numPeriods,
							gender,
							gid,
							mine: keyPlays.mine,
							spread,
							neutralSite,
						}),
						latestTl,
					)
				: undefined,
		// (What comes before the tip, the same however much more is in.)
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[
			events,
			gameParts,
			keyPlays,
			reelOn,
			rate,
			gender,
			gid,
			spread,
			neutralSite,
			started,
		],
	);
	useEffect(() => {
		stagingWantsMore();
	}, [seenIn]);
	stagingWants.current = () => ({
		seen: seenIn
			? (k) => seenIn[k] !== false
			: reelOn && !started
				? () => undefined
				: undefined,
		at: join
			? join(roomNow(), haveOf(latestTl), joinTakes(joinUsual()))
			: partOn,
		held: !pageStarted.current && startFirstHere(),
		waits: !!standsStill.current && standsStill.current.gid === gid,
		over: join?.over(latestTl?.upTo, roomNow()),
		hand: join && ((k) => join.hand(k, roomNow())),
		// (Maybe on another game in a few seconds: see nextUp.ts.)
		// (Or, on a computer, one of several up, the builders there is room for
		// between them: see codeRoom.ts.)
		through:
			reach &&
			(goesFromGameToGame() || (!coarseHere() && courtsUp().length > 1))
				? reach(roomNow())
				: undefined,
	});
	useEffect(() => {
		stagingWantsMore();
	}, [partOn]);
	// Whole possessions, or on to the action (see pacing.ts): as this device
	// has it - or, playing along with another court, as that one plays it.
	const pacing = usePacing();
	const whole = along ? heardAs(along.fp ?? "").whole : pacing.whole;

	// Each side's logo (see Overlays).
	const awayLogo = away?.imgURL || away?.imgURLSmall;
	const homeLogo = home?.imgURL || home?.imgURLSmall;

	// While it is up, how near the page is to the end of the memory it may
	// have (see memory.ts) - and, on a phone, whether it runs out (see
	// buildFirst.ts).
	useEffect(() => watchMemory(), []);
	useEffect(
		() =>
			waits
				? undefined
				: watchPageGone(`game ${gid ?? "-"}, build ${buildHere()}`),
		[gid, waits],
	);
	// And what the 3D holds, counted into the log (see held.ts).
	useEffect(() => watchHeld(), []);
	// The players' faces (see useFaces), each said to the court as it comes
	// in: each one's head drawn from his there (see courtLooks.ts).
	// (How many of the men's heads are in, as the court says - for the log.)
	const headsHere = useRef(0);
	const { faces, facesVersion, onFace } = useFaces(
		looksThen,
		roster,
		(pid, face) => {
			wall.page.say({ k: "face", pid, face });
		},
		(pid, face) => courtFace(pid, face, season),
	);

	// (A long render of its own told in the log: how many of the men's
	// heads were in by then.)
	useLayoutEffect(() => {
		const ms = rendered.current;
		if (renderLong(ms)) {
			logLine(
				`page render ${Math.round(ms)} ms (heads ${headsHere.current} of ${roster.length} in)`,
			);
		}
	});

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
	// (Up: nothing staged ahead beside it - see ahead.ts.)
	useEffect(() => (waits ? undefined : courtUp(gid)), [gid, waits]);
	// THE LOG (see runLog.ts): a run each game shown, and how it comes up.
	useEffect(() => {
		if (gid === undefined || waits) {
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
					: clock
						? "on the league's clock"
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
				...(buildFirstHere() && buildsBesideHere() ? ["faster start"] : []),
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
	}, [gid, waits]);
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
	// Its picture up out of black (its first frames made ready under it -
	// see courtFrames.ts warming): a clip is showable only then, or what
	// stands in for it till then (a recap's GAME RECAP card, a play's
	// place) would come off a black picture.
	const [pictureUp, setPictureUp] = useState(false);
	const onShowableRef = useRef(onShowable);
	onShowableRef.current = onShowable;
	useEffect(() => {
		if (showable && pictureUp) {
			onShowableRef.current?.();
		}
	}, [showable, pictureUp]);
	// Its picture playing - up, not paused or held: on a phone, nothing for
	// later staged beside it meanwhile (see stageCourt.ts pagePlaying).
	useEffect(() => {
		if (!pictureUp || paused || held) {
			return;
		}
		return pagePlaying();
	}, [pictureUp, paused, held]);
	// The card put to the test (see bench.ts), till the court says it is
	// done.
	const [testing, setTesting] = useState(false);
	const size = useViewSize(wrapRef);
	const narrow = size.w < NARROW_W;

	// The home floor as a picture, made from the 2D court's drawing of it -
	// at 20 pixels a foot, a whole-floor picture's own (see courtTemplate):
	// at 10 its planks ran together, the floor coarser than the frame round
	// it at the finest.
	// Said to the court as it is made (see courtLooks.ts hearFloor) - with
	// the color round it out to the stands, and whether it is the team's own
	// floor picture, carried on out from its own sides (see floorAround.ts).
	const floorRef = useRef<HTMLDivElement | null>(null);
	// (A floor picture is laid out once its shape is known: see useWideFloor.)
	const floorWide = useWideFloor(floorHome?.court?.floorImageURL || undefined);
	const courtArt = useCourtArt(
		floorHome?.court?.floorImageURL ? undefined : floorHome?.court,
	);
	// (None in a room of its own with no court laid in it - see arenaNone.ts.)
	const noFloor = noArenaIn(authoredProp?.venue);
	useEffect(() => {
		wall.page.say({ k: "floor", floor: undefined });
		const svg = floorRef.current?.querySelector("svg");
		if (!svg || floorWide === undefined || courtArt === undefined) {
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
					wall.page.say({
						k: "floor",
						floor: {
							pic,
							apron:
								floorHome?.court?.apron ||
								floorHome?.colors?.[0] ||
								DEFAULT_PAD,
							own: !!floorHome?.court?.floorImageURL,
						},
					});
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
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [
		gid,
		panAmVenue,
		kohlVenue,
		mackeyVenue,
		ruppVenue,
		barnVenue,
		phillyVenue,
		gardenVenue,
		capitalVenue,
		fedexVenue,
		fiservVenue,
		season,
		floorHome?.court,
		floorHome?.colors,
		floorHome?.imgURL,
		boxScore?.finals,
		floorWide,
		courtArt,
		noFloor,
	]);
	const dipRef = useRef<HTMLDivElement | null>(null);
	const flashRef = useRef<HTMLDivElement | null>(null);
	const replayRef = useRef<HTMLDivElement | null>(null);
	// (One for each side, [visitors, home]: the one whose play it is shows.)
	const stingRefs = useRef<[HTMLDivElement | null, HTMLDivElement | null]>([
		null,
		null,
	]);

	// (The page's controls as the court starts - see courtFrames.ts
	// makePlay.)
	const startedAs = useRef({ paused, skips });
	if (waits) {
		startedAs.current = { paused, skips };
	}
	const [intro, setIntro] = useState<IntroTold>(NO_INTRO);
	// No period on, in the picture - the final horn gone, or between two: the
	// bug says so (see the frame loop).
	const [ended, setEnded] = useState(false);
	// From two minutes left in the last period: the bug's timeouts are the
	// game's own (see finalStretchAt).
	const [late, setLate] = useState(false);
	// The opening tip not won yet: no bug till it is, as on TV.
	const [tip, setTip] = useState(false);
	const [named, setNamed] = useState(false);
	// The page's cursor moved - or paused, "next play", stepped or not: the
	// court follows it (see courtEnd.ts) - and again itself onto each new
	// picture of the game (see courtGame.ts).
	useEffect(() => {
		wall.page.say({ k: "cursor", cursor, paused, skips, follower });
	}, [wall, cursor, follower, paused, skips]);

	useEffect(() => {
		if (along) {
			wall.page.say({ k: "along", report: along });
		}
	}, [wall, along]);
	// Playing along with a court that staged something else: stepped line
	// by line instead, said once (see courtGame.ts).
	// (And, the other court's build the newer, this page to be loaded again:
	// the same game then.)
	const lostSaid = useRef(false);
	const [newerThere, setNewerThere] = useState(false);

	// THE GAME'S SOUND, with sound on on this device (see sound/): the
	// building's night - a playoff game, as full as the gate says - and
	// the sounds fetched once it is on.
	const soundOn = useSound() && !quiet && !preview && !authoredProp;
	const sound = useRef<GameSound | undefined>(undefined);
	// (Another device sound in place of one a phone never gave back: all of it
	// again, on that one - see sound/context.ts.)
	const soundOf = useSoundContext();
	const playoffsNight = !!boxScore?.playoffs;
	const attNight: number | undefined = boxScore?.att;
	const capacityNight: number | undefined = boxScore?.arena?.capacity;
	const hypeNight: number | undefined = boxScore?.arena?.hype;
	const buildingNight = gym
		? undefined
		: arenaNamed(boxScore?.arena, home, season)?.name;
	useEffect(() => {
		if (!soundOn || waits) {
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
				arena: buildingNight,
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
			const bank = await loadBank(
				ctx,
				era,
				pack,
				Math.random(),
				gym ? "gym" : buildingOf(capacityNight, era),
				arenaSoundOf(buildingNight),
			);
			if (!gone) {
				const held = bankBytes(bank);
				g.setBank(bank);
				// (Each frame's sound worked out by the court from now on, and
				// said to the page to play - see sound/score.ts.)
				wall.page.say({
					k: "sound",
					on: { night: g.night, era, organ: g.organ },
				});
				g.onLate = (ms) => wall.page.say({ k: "soundLate", ms });
				logLine(
					`game sound in: ${(held / 1e6).toFixed(1)} MB held${pack ? `, sound pack ${pack.takes.size} sounds` : ""} (${Math.round(performance.now() - began)} ms)`,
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
	}, [soundOn, gid, soundOf, waits]);

	// THE PAGE'S END OF THE WALL hears the court: the score bug written, the
	// sound played,
	// what is over the picture shown, the play-by-play stepped on, the
	// pregame show (see pageHears), each with what the page has now.
	const pageCalls = (): PageCalls => ({
		onLive,
		onTime,
		onReady,
		onJump,
		onLost,
		onCut,
		onShown: () => {
			setPictureUp(true);
			onShown?.();
		},
		onSettled: () => {
			if (!pageStarted.current) {
				pageStarted.current = true;
				startOver.current();
				stagingWantsMore();
			}
		},
		report,
		authored: authoredProp,
		setIntro,
		setEnded,
		setLate,
		onWaits: (on) => {
			standsStill.current = on ? { gid } : undefined;
			stagingWantsMore();
		},
		setTip,
		setNamed,
		setTesting,
		setShow,
		setHeadshots,
		setPortraits,
		setStaging,
		setShowable,
		setNewerThere,
	});
	const calls = useRef<PageCalls>(undefined as never);
	calls.current = pageCalls();
	useState(() => {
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
				canvasRef,
				gpuRef,
				meterRef,
				lostSaid,
				leadInTick,
				shots,
				headsHere,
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
		cover,
		keyPlays,
		condensed,
		whole,
		dpr: typeof devicePixelRatio === "number" ? devicePixelRatio : 1,
		clockOff: clock ? getRoomClockOffset() : 0,
	};
	const controlsSaid = useRef<Controls | undefined>(undefined);
	if (!sameControls(controlsSaid.current, controls)) {
		controlsSaid.current = controls;
		wall.page.say({ k: "controls", c: controls });
	}
	// THE GAME, told the court as any of it changes (see courtGame.ts
	// GameOf) - after the controls, as the page has them as it says so.
	const gameNow: GameOf = {
		gid,
		events,
		roster,
		preview,
		scene: !!authoredProp,
		gym: !!gym,
		until,
		picks,
		numPeriods: boxScore?.numPeriods,
		gender,
		foulsUntilBonus: boxScore?.foulsUntilBonus,
		spread: typeof spread === "number" ? spread : undefined,
		neutralSite,
		starters: [startersOf(away), startersOf(home)],
		keys: [stars[0]?.pid, stars[1]?.pid],
		stake: stakesFelt(stakes),
		straight,
		clipFirst: clip && startFirstHere(),
		calls: leadInCalls(leadInBarsOf(boxScore, scoreBug)),
		brief,
		clear: startersClear(leadInBarsOf(boxScore, scoreBug)),
		build: buildHere(),
		clock,
	};
	const gameSaid = useRef<GameOf | undefined>(undefined);
	if (!sameGame(gameSaid.current, gameNow)) {
		gameSaid.current = gameNow;
		wall.page.say({ k: "game", game: gameNow });
	}
	// And the game as far as it is staged, as more of it comes in (none: a
	// new game).
	const stagedSaid = useRef<Staged | undefined>(undefined);
	if (latestTl !== stagedSaid.current) {
		stagedSaid.current = latestTl;
		wall.page.say({ k: "staged", tl: latestTl });
	}
	// HOW THE GAME LOOKS, told the court as any of it changes (see
	// courtLooks.ts LooksOf).
	const looksNow: LooksOf = {
		gid,
		season,
		teams: raw,
		skinsNow: [
			boxScore?.teams?.[1]?.jerseySkins?.away,
			boxScore?.teams?.[0]?.jerseySkins?.home,
		],
		arena: boxScore?.arena,
		att: boxScore?.att,
		playoffs: !!boxScore?.playoffs,
		ball: boxScore?.ball,
		practiceGym,
		boardAds: boxScore?.boardAds,
		ownScene,
		roster,
		starters: gameNow.starters,
		title: !!stakes?.onFloor && Math.max(...stakes.won) + 1 >= stakes.toWin,
		trophy: boxScore?.trophyShape,
	};
	const looksSaid = useRef<LooksOf | undefined>(undefined);
	if (!sameLooks(looksSaid.current, looksNow)) {
		looksSaid.current = looksNow;
		wall.page.say({ k: "looks", of: looksNow });
	}

	// A highlight tapped: that play again (see courtEnd.ts).
	const askedN = replayAsk?.n;
	useEffect(() => {
		if (askedN !== undefined && replayAsk) {
			wall.page.say({ k: "again", cursor: replayAsk.cursor });
		}
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [askedN]);

	// WHETHER THE PICTURE IS ON THE SCREEN, and the page out of sight - told
	// the court as either changes (see broadcastFrames.ts Seen).
	useEffect(() => {
		let onScreen = true;
		const tell = () => {
			wall.page.say({ k: "seen", onScreen, hidden: document.hidden });
		};
		const watching =
			typeof IntersectionObserver === "undefined"
				? undefined
				: new IntersectionObserver((entries) => {
						onScreen = entries.some((entry) => entry.isIntersecting);
						tell();
					});
		if (canvasRef.current) {
			watching?.observe(canvasRef.current);
		}
		document.addEventListener("visibilitychange", tell);
		return () => {
			watching?.disconnect();
			document.removeEventListener("visibilitychange", tell);
		};
	}, [wall]);

	// THE COURT (see court.ts): made, and started on the canvases - on a
	// thread of its own where it can draw there (see courtHost.ts: the
	// game's court on the graphics card; a scene of its own, or a look at
	// the court, the page's closures, stays here), the page's own here
	// otherwise. What the page has said meanwhile is kept for it (see
	// makeWall).
	// (Not before there is a game to show on it.)
	const ownThread = gpuOn && !authoredProp && !preview;
	useEffect(() => {
		if (waits) {
			return;
		}
		let alive = true;
		let stop: (() => void) | undefined;
		const onPage = async () => {
			const { makeCourt } = await courtHere();
			if (!alive) {
				return;
			}
			const court = makeCourt({
				court: wall.court,
				...startedAs.current,
				scene: sceneRef,
			});
			// (Its looks - the players' body loaded, the pictures, the heads
			// held back -, its game's timers, its frames.)
			const offLooks = court.looks.start();
			const offGame = court.game.start();
			const offFrames = court.frames({
				canvas: canvasRef,
				gpuCanvas: gpuRef,
				place: placeRef,
			});
			stop = () => {
				offFrames();
				offGame();
				offLooks();
			};
		};
		const onThread = () => {
			const canvas = canvasRef.current;
			const gpuCanvas = gpuRef.current;
			if (!canvas || !gpuCanvas) {
				void onPage();
				return;
			}
			const there = openCourtThread({
				...startedAs.current,
				beside,
				broke: (why, again) => {
					if (!again) {
						threadBroke(why);
					}
					if (alive) {
						onThreadBrokeRef.current?.();
					}
				},
			});
			there.page.hear((m) => {
				wall.court.say(m);
			});
			wall.court.hear((m) => {
				there.page.say(m);
			});
			there.draw(canvas, gpuCanvas, placeRef.current);
			stop = there.stop;
		};
		if (!ownThread) {
			void onPage();
		} else {
			// (On a phone, not beside the one before: see oneAtATime.ts.)
			void courtThreadHere(beside).then(async (ok) => {
				await whenAlone();
				if (alive) {
					if (ok) {
						onThread();
					} else {
						void onPage();
					}
				}
			});
		}
		return () => {
			alive = false;
			stop?.();
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [wall, waits]);

	// The score off the live box score, never off `away`/`home`: on a replay
	// those are copies (that night's looks laid over each team), made once when
	// the page opened - at 0-0 - and the box score's teams are updated in place
	// as the game plays, so nothing ever tells the copies to refresh.
	// The starting lineups: the card for the man being called, and the way
	// past them.
	const arenaCard = arenaNamed(boxScore?.arena, home, season);
	const introCard = useMemo(() => {
		const pid = intro.pid;
		if (pid === undefined) {
			return undefined;
		}
		const p = roster.find((r) => r.pid === pid);
		const team = intro.team === 0 ? away : home;
		const f = faces.current.get(pid) ?? undefined;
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
	}, [intro.pid, intro.team, roster, facesVersion]);
	// The lead-in's graphics (see LeadIn.tsx).
	const leadInInfo = useMemo(
		(): LeadInInfo | undefined =>
			show.leadIn
				? leadInInfoOf({
						boxScore,
						away,
						home,
						roster,
						faceOf: (pid) => faces.current.get(pid) ?? undefined,
						headshots,
						portraits,
						closeOn: show.leadIn,
						college,
						leagueLogo,
						collegeLeagueLogo,
						leagueName,
						scoreBug,
					})
				: undefined,
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[
			show.leadIn,
			roster,
			away,
			home,
			boxScore?.gamecast,
			facesVersion,
			headshots,
			portraits,
		],
	);
	const skipIntro = useCallback(() => {
		wall.page.say({ k: "skipIntro" });
	}, [wall]);
	// The lead-in skipped before the arena (see LeadInFront.tsx).
	useEffect(() => {
		if (skipped && !straight) {
			wall.page.say({ k: "skipShow" });
		}
	}, [wall, skipped, straight]);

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
			flush={flush}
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
				{noFloor ? null : (
					<LiveCourt
						scene={undefined}
						teams={[away, floorHome]}
						panAmVenue={panAmVenue}
						kohlVenue={kohlVenue}
						mackeyVenue={mackeyVenue}
						ruppVenue={ruppVenue}
						barnVenue={barnVenue}
						phillyVenue={phillyVenue}
						gardenVenue={gardenVenue}
						capitalVenue={capitalVenue}
						fedexVenue={fedexVenue}
						fiservVenue={fiservVenue}
						finals={!!boxScore?.finals}
						season={season}
						sceneMs={undefined}
					/>
				)}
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
						<SendLogButton name="3D log" text={logText} style={LOG_BUTTON} />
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
				// (And a clip in, its picture still being made ready.)
				staging={staging || (clip && !pictureUp)}
			/>
			{authoredProp ? (
				authoredProp.card && intro.call >= 0 ? (
					<IntroCard info={authoredProp.card} callKey={intro.call} />
				) : null
			) : introCard ? (
				<IntroCard info={introCard} callKey={intro.call} />
			) : null}
			{tip && arenaCard ? <ArenaName info={arenaCard} on={named} /> : null}
			{authoredProp?.overlay}
			{intro.title && !authoredProp ? (
				<IntroTitle playoffs={intro.big} />
			) : null}
			{show.on && show.leadIn && leadInInfo ? (
				<LeadIn
					info={leadInInfo}
					tickRef={leadInTick}
					brief={brief}
					{...(told ? { upYet: told.cards, matchupUp: told.matchup } : {})}
				/>
			) : null}
			{showScene && showable && !cover && !follower && !along ? (
				<LeadInSkip onSkip={() => wall.page.say({ k: "skipShow" })} />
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
			{intro.on && !follower && !along && !authoredProp && !showScene ? (
				<LeadInSkip onSkip={skipIntro} label="Skip intro" />
			) : null}
			<GameBug
				bugRef={bugRef}
				own={scoreBug === undefined ? boxScore?.scoreBug : scoreBug}
				hidden={intro.on || tip || preview || !!authoredProp || showScene}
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

const CourtMemo = memo(CourtHere);

// ENOUGH OF A GAME BUILT BEFORE ITS 3D COMES UP, on a phone (see
// buildFirst.ts): from the part the page is on through the one its picture
// can start on, nothing of the 3D made meanwhile - the picture's room kept,
// and how far that is built in it - then the court up, the rest of the game
// built beside it. A live game's only (not a clip's, a preview's or a
// scene's). How far it is built, 0 to 1, while it is: undefined, the court
// up.
// (How long a game on the league's clock is taken to need to come up, the
// first time - see clockJoin.ts.)
const joinUsual = () =>
	startFirstHere() && !buildsBesideHere() ? 20_000 : JOIN_USUAL_MS;
const firstWanted = (p: Props) =>
	!!p.events &&
	p.events.length > 0 &&
	typeof p.boxScore?.gid === "number" &&
	p.until === undefined &&
	!p.preview &&
	!p.authored;
const HAND_OVER_MS = 20_000;
// (A stretch of it at a time, with no room to build beside its picture - see
// stageCourt.ts stretchThrough: this much at least to watch before the next
// stop, which is some 17 s of an iPhone's. A quarter is that and more, but for a
// reel of two minutes: two of them there.)
const STRETCH_LEAST_MS = 35_000;
// About how long a game of so many parts takes to watch, as it is watched.
// (A part is about a minute of the game's clock, less of it with the ball only
// brought up.)
const PART_WATCH_MS = 40_000;
const watchMsOf = (p: Props, parts: number): number =>
	p.clock
		? p.clock.endsAt - p.clock.tipAt
		: p.keyPlays?.settings.on && !p.condensed
			? p.keyPlays.settings.minutes * 60_000
			: (parts * PART_WATCH_MS) / Math.max(0.25, p.rate);
// (Going from game to game, the league's clock on: this much of the one it is
// on in hand, at least and at most - see clockJoin.ts makeReach.)
const REACH_LEAST_MS = 20_000;
const REACH_MOST_MS = 35_000;
// (Several up on a computer: every one of them so far on before any of them is
// built further.)
const SEVERAL_LEAST_MS = 45_000;
const SEVERAL_MOST_MS = 120_000;
// (And `handOver`: told once the court is on the page - `goOn`, that it isn't
// yet, though there is enough of the game for it.)
const useBuiltFirst = (
	p: Props,
	join: ClockJoin | undefined,
): {
	building: number | undefined;
	// (Its court can be on the page meanwhile, under the lead-in: see Court3D.)
	under: boolean;
	handOver: () => void;
	goOn: () => void;
	allBuilt: () => boolean;
	again: number;
	// (Its picture about to be let go of once more, still there: the doors to be
	// shut across it, and then `shut` told.)
	shutting: boolean;
	shut: () => void;
} => {
	// (All of it built here just now, none of it before.)
	const fresh = useRef(true);
	const theCourtsNow = useRef<(() => void) | undefined>(undefined);
	const goesOn = useRef<(() => void) | undefined>(undefined);
	const { gender } = useLocal(["gender"]);
	const gid: number | undefined = p.boxScore?.gid;
	const wanted = () => (firstWanted(p) ? buildFirstHere() : undefined);
	const [st, setSt] = useState<{
		gid: number | undefined;
		at?: number;
		under?: true;
	}>(() => ({ gid, at: wanted() ? 0 : undefined }));
	// (Built first once more, the picture gone from the page meanwhile: this
	// many times. See buildFirst.ts NO ROOM FOR THE TWO.)
	const [again, setAgain] = useState(0);
	const [shutting, setShutting] = useState<number>();
	// (Which of its parts are to be seen, and the one it was to go on with.)
	const seen = useRef<{
		gid: number | undefined;
		of: readonly boolean[];
		next?: number;
	}>(undefined);
	// (Let go of for a breather: nothing begun till it is over.)
	const resting = useRef(false);
	const anewNow = useRef<(() => void) | undefined>(undefined);
	// (No builder beside it: the call that lets go of that.)
	const alone = useRef<(() => void) | undefined>(undefined);
	useEffect(() => {
		if (!wanted()) {
			return;
		}
		const anew = (of: readonly boolean[], next?: number) => {
			seen.current = { gid, of, next };
			setShutting(undefined);
			setSt({ gid, at: 0 });
			setAgain((n) => n + 1);
		};
		anewNow.current = () => {
			anew(seen.current?.of ?? seenOfKept(), seen.current?.next);
		};
		const stopBreather = whenBreather(() => {
			resting.current = true;
			anew(seenOfKept());
		});
		const stop = whenOutOfIt(gid, (of, next) => {
			logLine(
				`game ${gid}: at the end of what is built of it, its picture let go of while more is`,
			);
			// (On the league's clock, the page's own court takes over at once.)
			if (join) {
				anew(of, next);
			} else {
				seen.current = { gid, of, next };
				setShutting(gid);
			}
		});
		return () => {
			stop();
			stopBreather();
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [gid, again]);
	useEffect(() => {
		const why = wanted();
		const ac = new AbortController();
		const input = p.events
			? courtInputOf(p.events, p.boxScore, gender)
			: undefined;
		// (On the league's clock, and some of it built already - see ahead.ts:
		// in on it that much sooner.)
		const found = async () => {
			const leftFor = async (ms: number) =>
				join && input
					? await leftToBuild(
							input,
							join.on(roomNow()),
							join.on(roomNow() + ms),
						).catch(() => 1)
					: 1;
			// (All it comes up on here: nothing to build, and up at once. Else
			// from further on, by the time the rest of that is built.)
			const left =
				(await leftFor(CLOCK_AHEAD_MS)) === 0
					? 0
					: await leftFor(joinTakes(joinUsual()) + CLOCK_AHEAD_MS);
			const rest =
				join && input && left < 1
					? await leftToBuild(input, join.on(roomNow())).catch(() => 1)
					: 1;
			if (!ac.signal.aborted) {
				join?.found(left, rest);
			}
			return left;
		};
		if (!why || !input) {
			setSt({ gid });
			void found().then(stagingWantsMore);
			return () => {
				ac.abort();
			};
		}
		setSt({ gid, at: 0 });
		// (What the page and its league did before this let go of first: see
		// common/clearUp.ts.)
		const clearing = clearsThrough();
		void toWorker("main", "clearUp", undefined);
		// (The line idle meanwhile, but for this.)
		buildingAhead(p.boxScore, buildingComing);
		const theCourtUp = courtUp(gid);
		const somethingUp = nothingUpYet();
		const up = () => {
			theCourtUp();
			somethingUp();
		};
		// (Other games on the page with it: see buildFirst.ts.)
		const inLine = joinBuildLine(gid, ac.signal);
		const parts = partsOf(input.events);
		// (The part of it the page is on.)
		const partOn = () => {
			const k = join
				? join(roomNow(), undefined, joinTakes(joinUsual()))
				: parts.findIndex((part) => p.cursor <= part.to);
			return k < 0 ? Math.max(0, parts.length - 1) : k;
		};
		let unwatch = () => {};
		const begin = async (left: number) => {
			if (ac.signal.aborted) {
				return;
			}
			const was = seen.current?.gid === gid ? seen.current : undefined;
			// (From the one it was to go on with, if that is further on.)
			const at = Math.max(partOn(), was?.next ?? 0);
			// (Its picture can start on this one - and on the league's clock,
			// which won't wait for the next, is not to run out of it before
			// that is built beside it. A stretch of it, on a phone with no room
			// to build beside it: see stageCourt.ts A STRETCH AT A TIME.)
			// (Nor beside other games' pictures: all of it, before any is up.)
			const whole = !buildsBesideHere() || inLine.withOthers();
			const through = inLine.withOthers()
				? parts.length - 1
				: whole
					? await stretchThrough(
							input,
							at,
							STRETCH_LEAST_MS / watchMsOf(p, parts.length),
							was?.of,
						).catch(() => parts.length - 1)
					: join
						? Math.max(
								at,
								join.on(
									roomNow() + joinTakes(joinUsual()) * left + CLOCK_AHEAD_MS,
								),
							)
						: at;
			if (ac.signal.aborted) {
				return;
			}
			const t0 = performance.now();
			logLine(
				`game ${gid}: part${through > at ? `s ${at + 1}-${through + 1}` : ` ${at + 1}`} of ${parts.length} built before its 3D comes up, nothing of the 3D on the page meanwhile (${why})`,
			);
			// (How near the page is to the end of its memory meanwhile: its
			// builders as many as it has room for - see stageCourt.ts SIDE BY
			// SIDE.)
			const stopMemory = watchMemory();
			const stopNote = watchFirstBuilt(`game ${gid}`);
			// (Its court's threads made ready meanwhile: see courtHost.ts A COURT
			// ON ITS WAY.)
			const stopComing = whole ? () => {} : courtComing();
			unwatch = () => {
				stopMemory();
				stopNote();
				stopComing();
			};
			let far = through;
			// (What the page has to do for its court done now, before there is
			// anything on it to be held up: see Court3D.)
			if (!whole && !join && again === 0) {
				startTransition(() => {
					setSt((was) => (was.gid === gid ? { ...was, under: true } : was));
				});
			}
			void stageFirst(
				input,
				at,
				(done) => {
					if (!ac.signal.aborted) {
						setSt((was) => ({ ...was, gid, at: done }));
					}
				},
				ac.signal,
				() => far,
				whole,
				was?.of,
				// (Nothing to hold its doors over it on the league's clock.)
				!whole && !join,
			).then((how) => {
				if (ac.signal.aborted) {
					return;
				}
				if (!how) {
					// (Beside it then, whatever room there is.)
					alone.current?.();
					alone.current = undefined;
				}
				fresh.current = left === 1 && how === "staged";
				if (join && how && through === parts.length - 1) {
					join.found(0);
				}
				logLine(
					how === "saved"
						? `game ${gid} built already, read back from this device`
						: how === "staged"
							? `game ${gid}: enough of it built in ${((performance.now() - t0) / 1000).toFixed(1)} s, its 3D comes up${through === parts.length - 1 ? "" : whole ? `, parts ${at + 1}-${through + 1} of ${parts.length}` : ", the rest built beside it"}`
							: `game ${gid} not built first: staged beside the picture after all`,
				);
				// (Kept for the court till it is on the page: its lead-in may have a
				// way to go, and the game goes on being built under it, nothing of the
				// 3D there yet. Then no more of it begun till the court asks for it,
				// its own start first: see stageCourt.ts START ORDER.)
				// (Not with no room beside it: its builder put down by now.)
				goesOn.current = whole
					? undefined
					: () => {
							far = Infinity;
							stagingWantsMore();
						};
				theCourtsNow.current = () => {
					far = through;
					up();
					unwatch();
					setTimeout(() => ac.abort(), how === "staged" ? HAND_OVER_MS : 0);
				};
				void inLine
					.built()
					// (Its builders gone, and what they held had back: see
					// oneAtATime.ts.)
					.then(whenAlone)
					.then(() => {
						if (!ac.signal.aborted) {
							setSt(({ under }) => ({ gid, ...(under ? { under } : {}) }));
						}
					});
			});
		};
		fresh.current = true;
		// (Its picture let go of just now: gone first - see oneAtATime.ts.)
		const rested = resting.current
			? breathe(ac.signal)
			: again > 0
				? whenAlone()
				: Promise.resolve();
		resting.current = false;
		void rested.then(() => {
			if (ac.signal.aborted) {
				return;
			}
			if (join) {
				void found().then((left) =>
					inLine.turn(() => Promise.resolve(left)).then(() => begin(left)),
				);
			} else {
				void inLine
					.turn(() => leftToBuild(input, partOn()).catch(() => 1))
					.then(() => begin(1));
			}
		});
		return () => {
			theCourtsNow.current = undefined;
			goesOn.current = undefined;
			ac.abort();
			clearing.stop();
			up();
			unwatch();
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [gid, again]);
	// (After the above: a builder on its way for this very game is no builder
	// beside a picture.)
	useEffect(() => {
		if (!wanted()) {
			return;
		}
		const none = () => {
			alone.current ??= besideNoMore();
		};
		if (!buildsBesideHere()) {
			none();
		}
		const stop = whenNoRoomBeside(none);
		return () => {
			stop();
			alone.current?.();
			alone.current = undefined;
			seen.current = undefined;
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [gid]);
	const handOver = useCallback(() => {
		theCourtsNow.current?.();
		theCourtsNow.current = undefined;
		goesOn.current = undefined;
	}, []);
	const goOn = useCallback(() => {
		goesOn.current?.();
	}, []);
	const allBuilt = useCallback(() => fresh.current, []);
	const shut = useCallback(() => {
		anewNow.current?.();
	}, []);
	return {
		building: st.gid === gid ? st.at : wanted() ? 0 : undefined,
		under: st.gid === gid && !!st.under,
		handOver,
		goOn,
		allBuilt,
		again,
		shutting: shutting !== undefined && shutting === gid,
		shut,
	};
};

// THE LEAD-IN UP TO THE ARENA (see leadInFront.ts): over a game watched from
// its start, as its show is (see courtGame.ts showWanted) - and, on a device
// that builds before there is a court on the page, its doors alone over one
// come to partway through. None on the league's clock, which won't wait.
type FrontOn = {
	gid: number | undefined;
	// (How many times its picture had been let go of: see useBuiltFirst.)
	again: number;
	kind: "whole" | "plain" | undefined;
	// Whether the court waits for its doors to shut: nothing of the 3D beside
	// the city, nor beside the build (see buildFirst.ts).
	alone: boolean;
	gone: boolean;
	skipped: boolean;
	cover: FrontCover | undefined;
	told: FrontTold | undefined;
	// The court's word: the game staged far enough to go to, its picture up.
	ready: boolean;
	there: boolean;
};
const frontFor = (p: Props, again: number): FrontOn => {
	const alone = firstWanted(p) && !!buildFirstHere();
	const kind =
		!firstWanted(p) || p.clock
			? undefined
			: !p.along && p.cursor === 0 && !practiceGymOf(p.boxScore)
				? "whole"
				: alone
					? "plain"
					: undefined;
	return {
		gid: p.boxScore?.gid,
		again,
		kind,
		alone,
		gone: kind === undefined,
		skipped: false,
		cover: kind === "whole" ? "moving" : kind === "plain" ? "still" : undefined,
		told: undefined,
		ready: false,
		there: false,
	};
};

// THE 3D COURT, made again from the start on the page's own thread if the
// one of its own it was drawing on gave up (see courtHost.ts) - the game
// staged again, as on a page loaded again, with nothing else to be done.
// Its lead-in over it from the first, the court on the page under it: a
// computer's made ready all the way, a phone's as soon as the game is built (one
// with no room for its builder beside it, or with no lead-in but its doors: on
// the page only then) -
// and either opened on once its picture is up.
const Court3D = (props: Props) => {
	const [made, setMade] = useState(0);
	const { clock, events } = props;
	const join = useMemo(
		() => (clock && events ? makeClockJoin(clock, events) : undefined),
		[clock, events],
	);
	const {
		building,
		under,
		handOver,
		goOn,
		allBuilt,
		again: times,
		shutting,
		shut,
	} = useBuiltFirst(props, join);
	// (Its doors the next time's already, as they shut over this one's picture.)
	const again = shutting ? times + 1 : times;
	const gid: number | undefined = props.boxScore?.gid;
	// (On the league's clock: how long it took to come up - its first part in
	// and its picture up. See clockJoin.ts.)
	const comingUp = useRef<{ from?: number; staged?: true; up?: true }>({});
	useEffect(() => {
		comingUp.current = { ...comingUp.current, from: performance.now() };
		return () => {
			comingUp.current = {};
		};
	}, [gid]);
	const cameUp = (what: "staged" | "up") => {
		const c = comingUp.current;
		c[what] = true;
		if (join && c.staged && c.up && c.from !== undefined) {
			const ms = performance.now() - c.from;
			c.from = undefined;
			// (One built already, or some of it, says nothing of the next.)
			if (allBuilt()) {
				joinTook(ms, joinUsual());
			}
			logLine(
				`on the league's clock: ready to show ${(ms / 1000).toFixed(1)} s after it was opened`,
			);
		}
	};
	const [frontWas, setFront] = useState(() => frontFor(props, again));
	// (Another game: its own.)
	const front =
		frontWas.gid === gid && frontWas.again === again
			? frontWas
			: frontFor(props, again);
	if (front !== frontWas) {
		setFront(front);
	}
	const change = (what: Partial<FrontOn>) => {
		setFront((was) => (was.gid === gid ? { ...was, ...what } : was));
	};
	// (Or under it from the first: see `under`. All the page has to do for it is
	// done then, before there is anything moving on it - and the picture got
	// ready, on threads of its own, from the moment the doors begin to shut.)
	const early = under && front.kind === "whole";
	const { cover } = front;
	const courtOn =
		shutting ||
		early ||
		(building === undefined &&
			(front.gone ||
				!front.alone ||
				(cover !== "moving" && cover !== "shutting")));
	const waits =
		!shutting &&
		early &&
		(building !== undefined || (!front.gone && cover === "moving"));
	useEffect(() => {
		if (courtOn && !waits) {
			handOver();
		} else if (building === undefined) {
			goOn();
		}
	}, [courtOn, waits, building, handOver, goOn, gid]);
	// (On the league's clock, let go of partway through while the rest is built:
	// the page's own court in its place, as before it first came up.)
	const { onLive } = props;
	useEffect(() => {
		if (!courtOn) {
			onLive?.(false);
		}
	}, [courtOn, onLive]);
	const whole = front.kind === "whole";
	const ready =
		!shutting && (front.alone ? building === undefined : front.ready);
	const skip = () => {
		change({ skipped: true });
	};
	// (Gone on without it - the device this one follows into the game, the
	// page's own controls on past its tip: the lead-in over.)
	const movedOn = whole && !front.gone && props.cursor > 0;
	useEffect(() => {
		if (movedOn) {
			skip();
		}
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [movedOn]);
	// (What the court says, the same calls to it each time: not drawn again with
	// each bit more of the game built.)
	const said = {
		onReadyToGo: () => {
			change({ ready: true });
		},
		onShown: () => {
			change({ there: true });
			cameUp("up");
			props.onShown?.();
		},
		onStaged: (k: number | undefined) => {
			cameUp("staged");
			props.onStaged?.(k);
		},
		onThreadBroke: () => {
			change({ ready: false, there: false });
			setMade((n) => n + 1);
		},
	};
	const saidRef = useRef(said);
	saidRef.current = said;
	const [says] = useState((): typeof said => ({
		onReadyToGo: () => saidRef.current.onReadyToGo(),
		onShown: () => saidRef.current.onShown(),
		onStaged: (k) => saidRef.current.onStaged(k),
		onThreadBroke: () => saidRef.current.onThreadBroke(),
	}));
	return (
		<>
			{front.gone ? null : (
				<div
					// (Over the court: no room of its own, its picture on the
					// court's, which comes next on the page.)
					style={
						courtOn
							? {
									position: "relative",
									zIndex: 1,
									height: 0,
									pointerEvents: "none",
								}
							: undefined
					}
				>
					<LeadInFront
						key={`${gid} ${again}`}
						boxScore={props.boxScore}
						scoreBug={props.scoreBug}
						flush={props.flush}
						plain={!whole}
						shuts={shutting}
						over={courtOn}
						done={shutting ? 0 : building}
						ready={ready}
						// (On to the game itself, not the show: that in, too.)
						there={front.there && (front.ready || (whole && !front.skipped))}
						paused={props.paused && !shutting}
						skipped={front.skipped}
						{...(whole && ready && !props.follower && !props.along
							? { onSkip: skip }
							: {})}
						onCover={(cover, told) => {
							change({ cover, told });
						}}
						onShut={shut}
						onGone={() => {
							change({ gone: true, cover: undefined });
						}}
					/>
				</div>
			)}
			{courtOn ? (
				<CourtMemo
					key={made}
					{...props}
					join={join}
					cover={front.gone || shutting ? undefined : front.cover}
					skipped={front.skipped}
					told={front.told}
					waits={waits}
					{...says}
				/>
			) : front.gone ? (
				<PictureSpace flush={props.flush} />
			) : null}
		</>
	);
};

export default Court3D;

// Its threads made ready before its game is here (see courtHost.ts A COURT ON
// ITS WAY): the call that comes back, once it is, or will not be.
export const court3DComing = (): (() => void) =>
	buildsBesideHere() ? courtComing() : () => {};

// What the first court of a visit sets up for itself, done ahead of it (the
// Nightly Recap's, while its poster is up): the crowd's faces made, a face
// at a time, and - `all`, with nothing on the screen moving for it to hold
// up - the card that draws the men checked against the page. Once a visit.
export const warmCourt = (all: boolean) => {
	void crowdFaces();
	if (all && !courtThreadAsked()) {
		void import("./sprite.ts").then(({ glReady }) => {
			glReady();
		});
	}
};
