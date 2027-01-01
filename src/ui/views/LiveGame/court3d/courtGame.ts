import type { CourtInk } from "../../../../common/courtInks.ts";
import { isCollegeGid } from "../../../../common/college.ts";
import type { ClockGame } from "../../../../common/clockGame.ts";
import type { Authored } from "./authored.ts";
import type { Through } from "./between.ts";
import { buildClocks } from "./clock.ts";
import {
	clockSegments,
	planClockReel,
	type ClockReel,
	type ClockSegment,
} from "./clockReel.ts";
import { planCondensed } from "./condensed.ts";
import type { RosterPlayer } from "./courtInput.ts";
import { followCursor, type Heard } from "./courtEnd.ts";
import type { CourtTimeline } from "./director.ts";
import { poseOf } from "./evaluate.ts";
import { headsDeepMade } from "./faces.ts";
import type { Side } from "./geometry.ts";
import {
	heardAs,
	newerBuild,
	saidAs,
	sameStaging,
	stagedFully,
} from "./follow.ts";
import { keyOptsOf, type KeySegment, planKeyPlays } from "./keyPlays.ts";
import {
	closeSoon,
	cutTo,
	type LeadInCast,
	type LeadInKind,
} from "./leadIn.ts";
import { fullsSeen } from "./memory.ts";
import {
	readyLineOf,
	goesOn,
	partsOf,
	type Staged,
	stagedSpan,
} from "./parts.ts";
import { clipStopAt, type PlayClock } from "./playback.ts";
import { skeleton } from "./poses.ts";
import { stageWarmup, warmupMoment, type Warmup } from "./pregame.ts";
import {
	leadInTime,
	planShow,
	showAim,
	showEndsAt,
	showAhead,
	showWarmAt,
	type ShowPlan,
} from "./pregameShow.ts";
import { planPicks, type RecapPick } from "./recapPlays.ts";
import { eventsMatchRoster } from "./rosterMatch.ts";
import { logLine } from "./runLog.ts";
import type { Venue } from "./scene.ts";
import { buildFouls, buildMen, buildPoints } from "./scoreBug.ts";
import type { CourtSays, End, PageSays } from "./wall.ts";

// THE GAME AS THE COURT HAS IT (step 4 of the phone overhaul, part 2a - see
// courtFrames.ts): what the page's component used to work out of the game
// for the frames, worked out here instead from what the page says of it
// (see wall.ts) - the game staged and how far, each part of it gone on
// into, its clocks, fouls and key plays, the warm-ups, the pregame show
// and its lead-in, the game's start - and what the page is to show of it
// said back to it.
//
// Worked out as the page's component did: each thing again only once what
// it is made from has changed (see memoCell - React's useMemo), and what
// was done once something changed done then (see changed - its
// useEffect), in the order the component had them. Not as each word comes
// in, but at the start of the court's next frame (see turn) - where React
// had drawn the page again with it before that frame.

// (The log told how the game's start is going this often, ms, for no
// longer than this - see start.)
const START_SAY_MS = 2000;
const START_SAY_MOST_MS = 60_000;
// (The lead-in's headshots taken this long, ms, before their graphic is up.)
const HEADS_BEFORE = 800;

// THE GAME, as the page has it: its box score's gid, its play-by-play and
// who is dressed (both fixed for the game), and how it is watched - a look
// at the court or a scene of the page's own (no game), a scrimmage in a
// practice gym, a clip to a line (`until`) or a recap's plays, its periods,
// how many fouls till the bonus, the spread and whether on a neutral floor
// (for the key plays), each side's starters and key man (the pregame
// show's lead-in), and this build (for whoever plays along with it - see
// follow.ts); and how much hangs on it, should each side win it (see mood.ts
// stakesFelt).
export type GameOf = {
	gid: number | undefined;
	events: any[] | undefined;
	roster: RosterPlayer[];
	preview: boolean;
	scene: boolean;
	gym: boolean;
	until: number | undefined;
	picks: RecapPick[] | undefined;
	numPeriods: number | undefined;
	gender: "male" | "female";
	foulsUntilBonus: number[] | undefined;
	spread: number | undefined;
	neutralSite: boolean;
	starters: [number[], number[]];
	keys: [number | undefined, number | undefined];
	stake: readonly [number, number];
	// Skipped to its tip already, before the court was on the page (see
	// Court3D.tsx): no pregame show.
	straight: boolean;
	// A clip built before anything of its picture is drawn (see
	// stageCourt.ts A CLIP FIRST).
	clipFirst: boolean;
	// Its lead-in's running order: its starters called out one by one, a
	// brief one (see leadIn.ts LeadInPace).
	calls: boolean;
	brief: boolean;
	// Where across the picture each side's starters' graphic leaves it clear
	// (see leadIn.ts startersClear).
	clear: [number, number];
	build: string;
	// On the league's clock (see clockReel.ts): what it plays by.
	clock: ClockGame | undefined;
};

const sameList = (a: readonly unknown[], b: readonly unknown[]) =>
	a.length === b.length && a.every((x, i) => x === b[i]);

// (Anything of the game changed since it was last told the court.)
export const sameGame = (a: GameOf | undefined, b: GameOf): boolean =>
	!!a &&
	a.gid === b.gid &&
	a.events === b.events &&
	a.roster === b.roster &&
	a.preview === b.preview &&
	a.scene === b.scene &&
	a.gym === b.gym &&
	a.until === b.until &&
	a.picks === b.picks &&
	a.numPeriods === b.numPeriods &&
	a.gender === b.gender &&
	a.foulsUntilBonus === b.foulsUntilBonus &&
	a.spread === b.spread &&
	a.neutralSite === b.neutralSite &&
	sameList(a.starters[0], b.starters[0]) &&
	sameList(a.starters[1], b.starters[1]) &&
	sameList(a.keys, b.keys) &&
	sameList(a.stake, b.stake) &&
	a.straight === b.straight &&
	a.clipFirst === b.clipFirst &&
	a.calls === b.calls &&
	a.brief === b.brief &&
	sameList(a.clear, b.clear) &&
	a.build === b.build &&
	a.clock === b.clock;

// How the game looks (see courtLooks.ts): the home floor's colors and
// lines, the warm-up tops, the teams' colors, and the practice gym it is
// played in, if one.
export type CourtLook = {
	homePad: string;
	lineInk: CourtInk;
	collegeLines: boolean;
	apron: string;
	warmups: [string, string];
	teamColors: [string, string][];
	gym: Venue | undefined;
};

// The game as staged and as it looks, for the frames.
export type CourtLive = {
	keyPlan: KeySegment[] | undefined;
	keyMore: boolean;
	// What it leaves out run through, not cut past (see between.ts) - but in a
	// clip, a recap's plays, or on the league's clock.
	through: Through | undefined;
	keyQuick: boolean;
	fp: string | undefined;
	staged: { from: number; to: number } | undefined;
	whole: boolean;
	stopAt: number | undefined;
	until: number | undefined;
	// A clip of the game - a highlight played on its own, a recap's plays
	// (`until`): shown from its play, not from the warm-ups while it is
	// staged (see courtFrames.ts).
	clip: boolean;
	// (Not built yet, and nothing drawn till it is: see GameOf.clipFirst.)
	clipToCome: boolean;
	timeline: Staged | undefined;
	pregame: Warmup | undefined;
	clocks: ReturnType<typeof buildClocks> | undefined;
	fouls: ReturnType<typeof buildFouls> | undefined;
	men: ReturnType<typeof buildMen> | undefined;
	points: ReturnType<typeof buildPoints> | undefined;
	homePad: string;
	lineInk: CourtInk;
	collegeLines: boolean;
	apron: string;
	warmups: [string, string];
	teamColors: [string, string][];
	numPeriods: number;
	preview: boolean;
	authored: Authored | undefined;
	gym: Venue | undefined;
	// The reel of a game on the league's clock (none: any other game).
	clock: ClockSegment[] | undefined;
};

// The lead-in's pictures of its men (see courtFrames.ts shootHeads), a
// sitting at a time: each side's star for his own card, then each side's
// five's headshots - and when the last was, for the show planned `n`th (its
// pictures said to the page with it: see CourtSays).
export type Sitting = {
	pids: number[];
	side: Side;
	portrait?: true;
	done: boolean;
	// (None taken from so far into the lead-in: their graphic's turn next.)
	until: number;
};
export type HeadsPlan = { n: number; sittings: Sitting[]; at: number };
const sittingsOf = (
	cast: LeadInCast | undefined,
	fives: readonly [number[], number[]],
): Sitting[] => {
	const both = [0, 1] as const;
	const of = (side: Side, pids: number[], kind: LeadInKind): Sitting => ({
		pids,
		side,
		done: false,
		until: cutTo(kind, cast?.order) - HEADS_BEFORE,
	});
	return [
		...both.flatMap((side) => {
			const star = cast?.closeOn[side];
			return star === undefined || cast?.order?.brief
				? []
				: [
						{
							...of(side, [star], side === 0 ? "feat0" : "feat1"),
							portrait: true as const,
						},
					];
		}),
		...both.map((side) => of(side, fives[side], "starters0")),
	];
};

// WHAT THE FRAMES GO BY OF THE GAME, and what they tell it.
export type CourtGame = {
	// The game as staged and as it looks, and who is dressed.
	live: CourtLive;
	roster: RosterPlayer[];
	starters: GameOf["starters"];
	stake: readonly [number, number];
	// The pregame show on, its lead-in's own time, the men it is in close
	// on, and the picture up out of black yet; the lead-in's headshots to
	// take.
	showOn: boolean;
	leadInAt: number;
	closeOn: readonly number[];
	pictureUp: boolean;
	headsPlan: HeadsPlan | undefined;
	// The game as staged, the pregame show still on or not.
	underShow: Staged | undefined;
	// The next part of the game, and the one last drawn (see onTl).
	nextTl: Staged | undefined;
	// (Its key plays, of the game that far: what comes after the one shown, if
	// that is in it.)
	nextPlan: KeySegment[] | undefined;
	// (The one the court has begun to work out what comes next on: gone on into
	// whatever comes in meanwhile, that after it. A phone building the rest of
	// the game beside the picture has another part in every second, each a new
	// picture of the game: all that was made ready on the one before was thrown
	// away with it, and the picture gone on into the last of them with nobody on
	// it worked out - a quarter of a second in one frame, Alex's iPhone, 12-28.)
	nextHeld: Staged | undefined;
	drawnTl: CourtTimeline | undefined;
	gameOnScreen: boolean;
	framesBegun: number;
	// (The last cut the picture got to; the pregame show's close-ups to let
	// go of once it is over.)
	cutSeen: number;
	fineAfterShow: boolean;
	// Worked out again from what has changed - at the start of each frame.
	turn: () => void;
	// Something the court heard has changed (see courtEnd.ts).
	touched: () => void;
	// Heard from the page: the game, the staging's latest, the latest word
	// of the court played along with, the page's cursor (said again onto
	// each new picture of the game - see turn), the pregame show skipped.
	hearGame: (game: GameOf) => void;
	hearStaged: (tl: Staged | undefined) => void;
	hearAlong: (fp: string | undefined) => void;
	hearCursor: (m: Extract<PageSays, { k: "cursor" }>) => void;
	skipShow: () => void;
	// On into the next part of the game (see courtFrames.ts).
	onTl: (tl: Staged) => void;
	// A scene's clock, and its end got to: the pregame show's heard here,
	// the page's own said to it.
	sceneAt: (a: Authored, t: number) => void;
	sceneEnd: (a: Authored) => void;
	// Its timers, from its start till it goes (the function handed back).
	start: () => () => void;
};

// (What a thing was last worked out from - see changed.)
export type Deps = { was?: readonly unknown[] };
// Whether any of what something is worked out from has changed since it was
// last (each by Object.is, as React's hooks have it) - kept for next time.
export const changed = (cell: Deps, deps: readonly unknown[]): boolean => {
	const was = cell.was;
	if (
		was &&
		was.length === deps.length &&
		was.every((x, i) => Object.is(x, deps[i]))
	) {
		return false;
	}
	cell.was = deps;
	return true;
};
// A thing worked out again only once what it is made from has changed.
export const memoCell = <T>() => {
	const cell: Deps = {};
	let value = undefined as T;
	return (deps: readonly unknown[], make: () => T): T => {
		if (changed(cell, deps)) {
			value = make();
		}
		return value;
	};
};
// The same, the last two of them kept: one for the game as it is shown, one for
// the next part of it, soon to be.
export const memoTwo = <T>() => {
	let kept: { cell: Deps; value: T }[] = [];
	return (deps: readonly unknown[], make: () => T): T => {
		const had = kept.find(({ cell }) => !changed({ ...cell }, deps));
		const now = had ?? { cell: { was: deps }, value: make() };
		kept = [now, ...kept.filter((x) => x !== now)].slice(0, 2);
		return now.value;
	};
};

const NO_GAME: GameOf = {
	gid: undefined,
	events: undefined,
	roster: [],
	preview: false,
	scene: false,
	gym: false,
	until: undefined,
	picks: undefined,
	numPeriods: undefined,
	gender: "male",
	foulsUntilBonus: undefined,
	spread: undefined,
	neutralSite: false,
	starters: [[], []],
	keys: [undefined, undefined],
	stake: [0, 0],
	straight: false,
	clipFirst: false,
	calls: false,
	brief: false,
	clear: [0.5, 0.5],
	build: "?",
	clock: undefined,
};

// What the page is told of the show (see CourtSays show).
type ShowSaid = Extract<CourtSays, { k: "show" }>;

export const makeCourtGame = ({
	court,
	heard,
	play,
	look,
	scene,
	startDone,
}: {
	court: End<CourtSays, PageSays>;
	heard: Heard;
	play: { current: PlayClock };
	// How the game looks (see courtLooks.ts); and the page's scene of its
	// own - its closures, so only ever a court on the page's own thread.
	look: { current: CourtLook };
	scene: { current: Authored | undefined };
	// (The game's start over: staged far enough to show, or its pregame
	// show over - see courtLooks.ts start.)
	startDone?: () => void;
}): CourtGame => {
	const say = court.say;
	// WHAT THE PAGE HAS SAID: the game, the staging's latest, the court played
	// along with's staging, the page's cursor last said.
	let game = NO_GAME;
	let latest: Staged | undefined;
	let alongFp: string | undefined;
	let cursorSaid: Extract<PageSays, { k: "cursor" }> | undefined;
	// WHAT WAS THE PAGE'S COMPONENT'S STATE: the game on the court (the one
	// staged till the next part is gone on into - see onTl), whether this
	// game has its pregame show (decided once a game), its plan, and over or
	// skipped - or not to be had: no tip in the play-by-play, or it would not
	// stage - and how many shows have been planned.
	let onTl: Staged | undefined;
	let showGid: number | undefined | null = null;
	let showWanted = false;
	let showPlan: ShowPlan | undefined;
	let showOver = false;
	// (The game it was last planned for, or not.)
	let plannedFor: number | undefined;
	let planned = 0;
	// (Staged far enough to show, as of the last turn: the show's time when
	// it was - see showScene.)
	let ready = false;
	// (Anything changed since the last turn.)
	let dirty = true;
	// The game on the screen last turn (a new picture of it a cut to it).
	let snappedTo: Staged | undefined;
	// (The page's scene of its own, as last worked out from.)
	let sceneWas: Authored | undefined;
	// What the page was last told.
	let showSaid: ShowSaid | undefined;
	let stagingSaid: boolean | undefined;
	let showableSaid: boolean | undefined;

	const showSceneOf = memoCell<Authored | undefined>();
	const pregameOf = memoCell<Warmup | undefined>();
	const clocksOf = memoCell<ReturnType<typeof buildClocks> | undefined>();
	const keyPlanOf = memoTwo<KeySegment[] | undefined>();
	const clockPlanOf = memoCell<ClockReel | undefined>();
	const clockOf = memoTwo<ClockSegment[] | undefined>();
	const partsOfGame = memoCell<ReturnType<typeof partsOf>>();
	const fpOf = memoCell<string | undefined>();
	const stagedOf = memoCell<{ from: number; to: number } | undefined>();
	const pointsOf = memoCell<ReturnType<typeof buildPoints> | undefined>();
	const foulsOf = memoCell<ReturnType<typeof buildFouls> | undefined>();
	const menOf = memoCell<ReturnType<typeof buildMen> | undefined>();
	const stopAtOf = memoCell<number | undefined>();
	const onStaged: Deps = {};
	const onShowGame: Deps = {};
	const onFollowed: Deps = {};
	const onPlanned: Deps = {};
	const onShowOver: Deps = {};
	const onReadyToShow: Deps = {};
	const onKeyPlan: Deps = {};
	const onTimeline: Deps = {};
	const onStagedAs: Deps = {};

	const g: CourtGame = {
		live: {
			keyPlan: undefined,
			keyMore: false,
			through: undefined,
			keyQuick: false,
			fp: undefined,
			staged: undefined,
			whole: false,
			stopAt: undefined,
			until: undefined,
			clip: false,
			clipToCome: false,
			timeline: undefined,
			pregame: undefined,
			clocks: undefined,
			fouls: undefined,
			men: undefined,
			points: undefined,
			homePad: "",
			lineInk: { all: "" },
			collegeLines: false,
			apron: "",
			warmups: ["", ""],
			teamColors: [],
			numPeriods: 4,
			preview: false,
			authored: undefined,
			gym: undefined,
			clock: undefined,
		},
		roster: [],
		starters: [[], []],
		stake: [0, 0],
		showOn: false,
		leadInAt: Infinity,
		closeOn: [],
		pictureUp: false,
		headsPlan: undefined,
		underShow: undefined,
		nextTl: undefined,
		nextPlan: undefined,
		nextHeld: undefined,
		drawnTl: undefined,
		gameOnScreen: false,
		framesBegun: 0,
		cutSeen: -1,
		fineAfterShow: false,
		turn: () => {
			// (What the page's look and its own scene are now: theirs, each
			// frame, as React had them each time it drew the page.)
			if (scene.current !== sceneWas) {
				sceneWas = scene.current;
				dirty = true;
			}
			const lk = look.current;
			const p = g.live;
			p.homePad = lk.homePad;
			p.lineInk = lk.lineInk;
			p.collegeLines = lk.collegeLines;
			p.apron = lk.apron;
			p.warmups = lk.warmups;
			p.teamColors = lk.teamColors;
			p.gym = lk.gym;
			// (Each change worked out, and anything it changed after it - as
			// the page was drawn again after an effect of its set its state.)
			for (let k = 0; dirty && k < 8; k++) {
				dirty = false;
				render();
				effects();
				tell();
			}
		},
		touched: () => {
			dirty = true;
		},
		hearGame: (m) => {
			heard.clocked = !!m.clock;
			// THE PREGAME SHOW (see pregameShow.ts), in place of the warm-ups
			// while the game is staged: for a game watched from its start - not
			// a clip, not a look at the court or a scene of its own, not a
			// league-mate's game already under way. Decided once a game, as the
			// page has it when it first says so.
			if (showGid !== m.gid) {
				showGid = m.gid;
				const c = heard.controls;
				showWanted =
					!m.preview &&
					!m.scene &&
					!m.clock &&
					!m.gym &&
					!m.straight &&
					m.until === undefined &&
					!c.along &&
					m.gid !== undefined &&
					c.cursor === 0;
			}
			game = m;
			g.roster = m.roster;
			g.starters = m.starters;
			g.stake = m.stake;
			dirty = true;
		},
		hearStaged: (tl) => {
			latest = tl;
			dirty = true;
		},
		hearAlong: (fp) => {
			alongFp = fp;
			dirty = true;
		},
		hearCursor: (m) => {
			cursorSaid = m;
		},
		skipShow: () => {
			// (Before it was so much as planned: there is none, then.)
			showWanted &&= plannedFor === showGid;
			showOver = true;
			dirty = true;
		},
		onTl: (tl) => {
			onTl = tl;
			// (And what came in after it - see nextHeld.)
			if (stagedTl && stagedTl !== tl && goesOn(tl, stagedTl)) {
				g.nextTl = stagedTl;
			}
			dirty = true;
		},
		sceneAt: (a, t) => {
			if (a === showSceneOwn) {
				a.onTick?.(t);
			} else {
				say({ k: "sceneAt", t });
			}
		},
		sceneEnd: (a) => {
			if (a === showSceneOwn) {
				a.onEnd?.();
			} else {
				say({ k: "sceneEnd" });
			}
		},
		start: () => {
			// HOW ITS START IS GOING, every START_SAY_MS till the game is on the
			// screen (or START_SAY_MOST_MS): frames begun, heads with depth
			// made, and how near the page is to the end of its memory (see
			// memory.ts) - for a page closed by the phone as it comes up, the
			// last of these before it went (see runLog.ts QUICK_MS). A game's
			// own scene only.
			let timer: ReturnType<typeof setInterval> | undefined;
			if (!scene.current) {
				const t0 = performance.now();
				let frames = g.framesBegun;
				let heads = headsDeepMade();
				let fulls = fullsSeen();
				timer = setInterval(() => {
					if (g.gameOnScreen || performance.now() - t0 > START_SAY_MOST_MS) {
						clearInterval(timer);
						return;
					}
					const f = g.framesBegun;
					const h = headsDeepMade();
					const u = fullsSeen();
					logLine(
						`start: ${f - frames} frames begun, ${h - heads} heads with depth made, memory cleared through all of it ${u - fulls} times`,
					);
					frames = f;
					heads = h;
					fulls = u;
				}, START_SAY_MS);
			}
			return () => {
				clearInterval(timer);
			};
		},
	};

	// (The pregame show's own scene, as last worked out - see sceneAt.)
	let showSceneOwn: Authored | undefined;
	// (This turn's, for its effects.)
	let stagedTl: Staged | undefined;
	let timeline: Staged | undefined;
	let keyPlan: KeySegment[] | undefined;
	let fp: string | undefined;

	// WHAT THE PAGE'S COMPONENT WORKED OUT EACH TIME IT WAS DRAWN.
	const render = () => {
		const c = heard.controls;
		const { events, gid, roster, until, picks } = game;
		// A clip to a line, a recap's plays: not started till the game is
		// staged through what they need (see parts.ts readyLineOf) - the
		// pregame on till then, not a black screen.
		const readyAt = readyLineOf({ until, picks });
		stagedTl =
			latest &&
			(readyAt === undefined ||
				latest.upTo === undefined ||
				latest.upTo >= readyAt)
				? latest
				: undefined;
		const showOn = showWanted && !showOver;
		g.showOn = showOn;
		// (Those the show's lead-in cuts in close on: their heads' close-up
		// parts kept on the card from just before it does - see
		// gpu/heads3d.ts hold, leadIn.ts closeSoon.)
		g.closeOn =
			showOn && showPlan?.leadIn ? closeSoon(showPlan.leadIn, g.leadInAt) : [];
		// The game, once the show is over: till then, as if still staging.
		timeline = showOn ? undefined : onTl;
		g.underShow = showOn ? onTl : undefined;
		ready = !!stagedTl;
		const showScene = showSceneOf([showPlan], (): Authored | undefined => {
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
				moment: (t, bodyFor) => {
					if (plan.leadIn) {
						plan.leadIn.faceZ = (st) =>
							st.z + skeleton(bodyFor(st.pid), poseOf(st)).head.u;
					}
					return warmupMoment(plan.warm, showWarmAt(plan, t), bodyFor);
				},
				clock: (t) => showWarmAt(plan, t),
				aim: (t, narrow, m, bowl) => showAim(plan, t, narrow, m, bowl),
				onTick: (t) => {
					if (readyAt === undefined && ready) {
						readyAt = t;
					}
					showAhead(plan, t, readyAt);
					const lt = leadInTime(plan, t, g.pictureUp, !!heard.controls.cover);
					g.leadInAt = lt;
					g.closeOn = plan.leadIn ? closeSoon(plan.leadIn, lt) : [];
					say({ k: "leadIn", t: lt });
				},
				onEnd: () => {
					showOver = true;
					dirty = true;
				},
				run: 1,
			};
		});
		showSceneOwn = showScene;
		const authored = scene.current ?? (showOn ? showScene : undefined);
		// While it is: the two teams out warming up at their baskets - not a
		// black screen. (Staged here: it takes no time at all.) Or a scene of
		// its own (see authored.ts).
		const authoredShow = authored?.show;
		const showComing = showOn && !showPlan;
		const pregame = pregameOf(
			[events, roster, gid, game.preview, authoredShow, showComing],
			(): Warmup | undefined => {
				if (authoredShow) {
					return authoredShow;
				}
				// (The show staging: black for that moment, not a glimpse of the
				// warm-ups.)
				if (showComing) {
					return undefined;
				}
				if (
					!game.preview &&
					(!events || events.length === 0 || !eventsMatchRoster(events, roster))
				) {
					return undefined;
				}
				try {
					return stageWarmup(roster, gid ?? 0);
				} catch {
					return undefined;
				}
			},
		);
		const clocks = clocksOf([timeline, events, gid], () =>
			timeline && events
				? buildClocks(timeline, events, gid !== undefined && isCollegeGid(gid))
				: undefined,
		);
		// Key plays only: the stretches of the game shown.
		const numPeriods = game.numPeriods ?? 4;
		const { spread, neutralSite, clock, gender } = game;
		const { keyPlays, condensed, rate } = c;
		// (On the league's clock: the plays there is time for, and when each
		// is on - all of them picked at once, and more of them on the timeline
		// as more of it is staged.)
		const clockPlan = clockPlanOf(
			[clock, events, numPeriods, spread, gid, gender],
			() =>
				clock && events
					? planClockReel(clock, events, {
							numPeriods,
							gender,
							...(spread === undefined ? {} : { spread }),
							...(gid === undefined ? {} : { gid }),
						})
					: undefined,
		);
		const reelOf = (tl: Staged | undefined) =>
			clockOf([clockPlan, tl], () =>
				clockPlan && events
					? clockSegments(clockPlan, tl, events.length)
					: undefined,
			);
		const planOf = (
			tl: Staged | undefined,
			reel: ClockSegment[] | undefined,
		): KeySegment[] | undefined =>
			keyPlanOf(
				[
					tl,
					events,
					picks,
					keyPlays,
					condensed,
					rate,
					numPeriods,
					spread,
					neutralSite,
					gid,
					gender,
					reel,
				],
				() =>
					reel
						? reel.filter((x) => !x.rest)
						: tl && events && picks
							? planPicks(tl, events, picks)
							: tl && events && condensed
								? planCondensed(tl, events)
								: tl && events && keyPlays?.settings.on
									? planKeyPlays(
											tl,
											events,
											keyPlays.settings,
											keyOptsOf({
												rate,
												numPeriods,
												gender,
												gid,
												mine: keyPlays.mine,
												spread,
												neutralSite,
											}),
										)
									: undefined,
			);
		// (The next part of it in, to be gone on into: the plays of the game
		// that far, the next of them worked out ahead on it - see courtFrames.ts
		// cutSoon.)
		const inNext = nextKept() ?? stagedTl;
		const more =
			timeline && inNext && inNext !== timeline && goesOn(timeline, inNext)
				? inNext
				: undefined;
		g.nextPlan = more && planOf(more, reelOf(more));
		const reel = reelOf(timeline);
		keyPlan = planOf(timeline, reel);
		// The reel goes on in a part still to come (see show.ts keyMore): a
		// game staged only so far - a recap's, if its last play isn't in yet.
		const keyMore =
			picks && until !== undefined
				? (timeline?.upTo ?? Infinity) < until
				: timeline?.upTo !== undefined;
		// What this court staged, every part of it so far, and the build that
		// staged it - for whoever plays along with it to check against their
		// own (see stagedFully). (One staged from a part the page went on to
		// says the parts it has, each in its place.)
		const gameParts = partsOfGame([events], () =>
			events && events.length > 0 ? partsOf(events) : [],
		);
		fp = fpOf([timeline, gameParts], () =>
			timeline ? stagedFully(timeline, gameParts, game.build) : undefined,
		);
		// (And the stretch of the game it has: playing along, the other court
		// outside it is not checked against it - see show.ts inStaged.)
		const staged = stagedOf([timeline], () =>
			timeline ? stagedSpan(timeline) : undefined,
		);
		// Team fouls and the bonus through the game, for the score bug.
		const fouls = foulsOf([timeline, events], () =>
			timeline && events
				? buildFouls(timeline, events, game.foulsUntilBonus, game.numPeriods)
				: undefined,
		);
		// And who is on the floor, his fouls and points, for a scoreboard's.
		const men = menOf([timeline, events], () =>
			timeline && events ? buildMen(timeline, events) : undefined,
		);
		// (And the points each line comes with: see scoreBy.)
		const points = pointsOf([events], () => events && buildPoints(events));
		const stopAt = stopAtOf([until, timeline], () =>
			until !== undefined && timeline ? clipStopAt(timeline, until) : undefined,
		);
		const p = g.live;
		p.keyPlan = keyPlan;
		p.keyMore = keyMore && !reel;
		p.through =
			!keyPlan || reel || picks || until !== undefined
				? undefined
				: condensed
					? "condensed"
					: "reel";
		p.keyQuick = condensed || !!reel;
		p.clock = reel;
		p.fp = saidAs(fp, c.whole);
		p.staged = staged;
		p.whole = c.whole;
		p.stopAt = stopAt;
		p.until = until;
		p.clip = until !== undefined;
		p.clipToCome = p.clip && game.clipFirst && !timeline;
		p.timeline = timeline;
		p.pregame = pregame;
		p.clocks = clocks;
		p.fouls = fouls;
		p.men = men;
		p.points = points;
		p.numPeriods = numPeriods;
		p.preview = game.preview;
		p.authored = authored;
	};

	// (See nextHeld.)
	const nextKept = () =>
		g.nextTl && g.nextTl === g.nextHeld ? g.nextTl : undefined;

	// WHAT THE PAGE'S COMPONENT DID ONCE SOMETHING HAD CHANGED, in its order.
	const effects = () => {
		const c = heard.controls;
		const { gid, roster, events } = game;
		const hasEvents = !!events && events.length > 0;
		// THE GAME SO FAR, AND THE NEXT PART OF IT. A part comes in while the
		// one before plays - and a new picture of the game is new to
		// everything the court works out off it and keeps (each man's runs
		// and steps, the cuts, the replays): worked out afresh, all at once,
		// the picture stopped dead a moment in the middle of a play. So the
		// game goes on as it was till it is played up to where it is staged
		// to - the end of a break between periods - and on into the next part
		// from there (see courtFrames.ts).
		if (changed(onStaged, [stagedTl])) {
			if (stagedTl && onTl && goesOn(onTl, stagedTl) && g.drawnTl === onTl) {
				g.nextTl = nextKept() ?? stagedTl;
			} else {
				g.nextTl = undefined;
				if (onTl !== stagedTl) {
					onTl = stagedTl;
					dirty = true;
				}
			}
		}
		// The show planned afresh for each game (its last one's headshots
		// let go of by the page - see CourtSays show).
		// (And its starters' turns as long as calling them out takes.)
		if (
			changed(onShowGame, [
				gid,
				roster,
				showWanted,
				hasEvents,
				game.calls,
				game.brief,
				...game.clear,
			])
		) {
			showPlan = undefined;
			showOver = false;
			plannedFor = gid;
			planned += 1;
			g.headsPlan = undefined;
			dirty = true;
			// (Only what would stage: a game whose play-by-play is this
			// roster's.)
			if (showWanted && hasEvents) {
				let plan: ShowPlan | undefined;
				if (eventsMatchRoster(events, roster)) {
					try {
						// Its broadcast's lead-in (see leadIn.ts): in close on each
						// side's key man, where he is warming up.
						plan = planShow(roster, gid ?? 0, {
							starters: [game.starters[0], game.starters[1]],
							keys: [game.keys[0], game.keys[1]],
							order: { calls: game.calls, brief: game.brief },
							clear: [game.clear[0], game.clear[1]],
						});
					} catch (error) {
						console.error("3D pregame show failed to stage", error);
					}
				}
				if (plan) {
					showPlan = plan;
					// (Its men's pictures, taken before their graphics are up.)
					g.headsPlan = {
						n: planned,
						sittings: sittingsOf(plan.leadIn, [
							game.starters[0],
							game.starters[1],
						]),
						at: 0,
					};
					g.leadInAt = 0;
				} else {
					showOver = true;
				}
			}
		}
		// Watching along with a league-mate's game: once it is staged here, on
		// to wherever theirs has got to.
		if (
			changed(onFollowed, [
				g.showOn,
				stagedTl,
				c.along,
				c.follower,
				c.cursor,
			]) &&
			g.showOn &&
			stagedTl &&
			(c.along || (c.follower && c.cursor > 0))
		) {
			showOver = true;
			dirty = true;
		}
		if (changed(onPlanned, [showPlan]) && showPlan) {
			logLine("pregame show up");
		}
		// (Once it is over, what its close-ups and headshots had the card keep
		// whole let go of, on the next frame drawn on the card: see
		// fineLetGo.)
		if (changed(onShowOver, [showOver, showWanted]) && showOver && showWanted) {
			logLine("pregame show over");
			g.fineAfterShow = true;
		}
		if (changed(onReadyToShow, [stagedTl]) && stagedTl) {
			logLine(
				`ready to show: ${stagedTl.upTo === undefined ? "the whole game" : `to line ${stagedTl.upTo}`}`,
			);
		}
		if (changed(onKeyPlan, [keyPlan]) && keyPlan) {
			const upTo = timeline?.upTo;
			logLine(
				`key plays reel: ${keyPlan.length} stretches${upTo === undefined ? "" : ` (to line ${upTo})`}`,
			);
		}
		// Onto the game from the warm-ups (see pregame): a cut, up out of
		// black (see courtFrames.ts). (Not on into the next part of it: the
		// same game.) Another picture of the game - one staged from a part
		// the page jumped to, see stageCourt.ts PACED: straight to where the
		// page is on it, as onto the game from the warm-ups. Then the page's
		// cursor followed again, onto the new picture.
		if (changed(onTimeline, [timeline])) {
			if (timeline) {
				if (!snappedTo || !goesOn(snappedTo, timeline)) {
					play.current.snapCam = true;
					play.current.prevCursor = -1;
				}
				snappedTo = timeline;
			}
			if (cursorSaid) {
				followCursor(heard, play, timeline, cursorSaid);
			}
		}
		// Playing along with a court that staged something else: stepped line
		// by line instead, said once. (And, the other court's build the newer,
		// this page to be loaded again: the same game then.)
		if (
			changed(onStagedAs, [c.along, alongFp, fp]) &&
			c.along &&
			alongFp &&
			fp &&
			!heard.lostSaid
		) {
			const was = sameStaging(heardAs(alongFp).fp, fp);
			if (!was.same) {
				heard.lostSaid = true;
				logLine(
					`playing along: part ${(was.part ?? 0) + 1} staged differently from the other court's (its build ${was.version ?? "older"}, this one ${game.build})`,
				);
				say({ k: "lost", newer: newerBuild(was.version, game.build) });
			}
		}
	};

	// WHAT THE PAGE IS TOLD OF IT, as any of that changes: the pregame show
	// (on, over, planned - which time - and its lead-in's men), the game not
	// staged yet (with nothing in its place), and staged far enough to show.
	const tell = () => {
		const showOn = g.showOn;
		const leadIn = showOn && showPlan ? showPlan.leadIn?.closeOn : undefined;
		const s = showSaid;
		if (
			!s ||
			s.on !== showOn ||
			s.over !== showOver ||
			s.planned !== !!showPlan ||
			s.n !== planned ||
			s.leadIn !== leadIn
		) {
			showSaid = {
				k: "show",
				on: showOn,
				over: showOver,
				planned: !!showPlan,
				n: planned,
				leadIn,
			};
			say(showSaid);
		}
		const events = game.events;
		const staging =
			!timeline && !(showOn && showPlan) && !!events && events.length > 0;
		if (staging !== stagingSaid) {
			stagingSaid = staging;
			say({ k: "staging", on: staging });
		}
		const showable = !!stagedTl;
		if (showable !== showableSaid) {
			showableSaid = showable;
			say({ k: "showable", on: showable });
		}
		if (showable || showOver) {
			startDone?.();
		}
	};

	return g;
};
