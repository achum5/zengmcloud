import clsx from "clsx";
import { clearCourtRng, courtRandom, seedCourtRng } from "./courtRng.ts";
import { renderBegins, renderEnds, renderLong } from "./court3d/renderTime.ts";
import { logLine } from "./court3d/runLog.ts";
import {
	Component,
	type ChangeEvent,
	useCallback,
	useEffect,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
	type ReactNode,
	memo,
	Fragment,
	lazy,
	type RefObject,
	Suspense,
} from "react";
import { TeamLogoInline } from "../../components/TeamLogoInline.tsx";
import { Watchers } from "../../components/Watchers.tsx";
import { useHideTitleBar } from "../../components/TeamBanner.tsx";
import { MatchupLine } from "./MatchupLine.tsx";
import type {
	BroadcastPick,
	FollowTeam,
	WatchMenuProps,
} from "./WatchMenu.tsx";
import { CourtControls } from "./CourtControls.tsx";
import {
	CONDENSED_KEYS,
	getCondensed,
	isCondensedKeys,
	setCondensed,
} from "./court3d/condensed.ts";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import { helpers } from "../../util/helpers.ts";
import { useOnScreen } from "../../util/gamesOnScreen.ts";
import { qualityHere } from "./court3d/quality.ts";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";
import { holdReloads } from "../../util/freshReload.ts";
import { toWorker } from "../../util/toWorker.ts";
import { local, useLocal } from "../../util/local.ts";
import {
	useLiveBroadcast,
	useLiveBroadcastAt,
} from "../../hooks/useLiveBroadcast.ts";
import { liveGameOver } from "../../util/liveGameOver.ts";
import { usePictureOver } from "../../util/pictureOver.ts";
import { showLive } from "../../util/showLive.ts";
import { PortraitSeason } from "../../util/portraitJerseys.ts";
import { finishOf } from "../../util/liveGameWording.basketball.ts";
import { LiveGamecast, Switch } from "./gamecast/Gamecast.tsx";
import { linesOf, periodBoxScore, type Lines } from "./gamecast/replayFeed.ts";
import { periodLabel } from "./gamecast/playFeed.ts";
import { packShots, type ShotSpot } from "./gamecast/shots.ts";
import { chartShots } from "../../../common/shotSpots.ts";
import { orderBoxScoreTeams } from "../../util/liveBoxScoreLayout.ts";
import type { BoxPeriods } from "../../components/PeriodPicker.tsx";
import type { View } from "../../../common/types.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import useLocalStorageState from "use-local-storage-state";
import { DEFAULT_SPORT_STATE as DEFAULT_SPORT_STATE_BASEBALL } from "../../util/processLiveGameEvents.baseball.tsx";
import { DEFAULT_SPORT_STATE as DEFAULT_SPORT_STATE_FOOTBALL } from "../../util/processLiveGameEvents.football.tsx";
import { processLiveGameEvents } from "../../util/processLiveGameEvents.ts";
import {
	BoxScoreWrapper,
	HeadlineScoreLive,
} from "../../components/BoxScoreWrapper.tsx";
import { useIsStuck } from "../../hooks/useIsStuck.ts";
import { useBlocker } from "../../hooks/useBlocker.ts";
import {
	PlayPauseNext,
	type FastForward,
} from "../../components/PlayPauseNext.tsx";
import { Confetti } from "./Confetti.tsx";
import { BoxScoreRow } from "../../components/BoxScoreRow.tsx";
import { roomUnderPicture } from "../../components/pictureControls.tsx";
import { getPeriodName } from "../../../common/getPeriodName.ts";
import LiveCourt, {
	buildFreeThrowActors,
	buildLineupActors,
	courtActionFromEventType,
	rimXFor,
	scorerTableRow,
	setupBallPath,
	synthPlaySpot,
	synthReboundSpot,
	synthShotSpot,
	glideSeconds,
	type CourtActor,
	type CourtScene,
	type CourtZone,
} from "./LiveCourt.tsx";
import LiveField, { type FieldScene } from "./LiveField.tsx";
import { getLiveGameView, parseLiveGameView } from "./court3d/setting.ts";
import { parseCourt3DSpeed } from "../../../common/court3dSpeeds.ts";
import { clockGame, CLOCK_REEL_VIEW } from "../../../common/clockGame.ts";
import { useCourt3DSpeed } from "./court3d/speedSetting.ts";
import { getKeyPlays, parseKeyPlays } from "./court3d/keyPlays.ts";
import type { FollowReport, Shown } from "./court3d/follow.ts";
import {
	buildFieldScene,
	newFieldSceneCtx,
	type FieldSceneCtx,
} from "./fieldScenes.ts";
import {
	benchHuddle,
	HEAVE_MAX_SECONDS,
	motionHandlerSpot,
	possessionBeats,
	secondHalfPeriod,
	setEndsSwitched,
	setupBeatMs,
	synthHeaveSpot,
	synthOutOfBoundsPath,
} from "./courtSpots.ts";
import {
	TEAM_NUMS_DISPLAY_ORDER,
	teamsInDisplayOrder,
} from "../../util/boxScoreDisplayOrder.ts";
import { broadcastOf, pickBroadcast } from "./broadcastPicks.ts";
import { broadcastRole } from "./broadcastRole.ts";
import { AllLiveScore, type AllLive } from "./AllLive.tsx";
import { CourtFrame } from "./gamecast/CourtFrame.tsx";
import { useBuiltAhead } from "./useBuiltAhead.ts";

// The court, the field and everything that stages them work in DISPLAY order:
// 0 is the away team (left rim, attacks left), 1 is home. Box score teams are
// stored home first, so they are flipped once here on the way in.
const displayTeams = (teams: any): [any, any] =>
	Array.isArray(teams) && teams.length === 2
		? teamsInDisplayOrder(teams as [any, any])
		: [undefined, undefined];

const flipT = <T,>(t: T): T => (t === 0 ? 1 : t === 1 ? 0 : t) as T;

type PlayerRowProps = {
	colAlignClasses: (string | undefined)[];
	exhibition?: boolean;
	forceUpdate?: boolean;
	i: number;
	liveGameInProgress?: boolean;
	p: any;
	season: number;
	stats: string[];
};

class PlayerRow extends Component<PlayerRowProps> {
	prevInGame: boolean | undefined;
	prevMin: number | undefined;

	// Can't just switch to hooks and React.memo because p is mutated, so there is no way to access the previous value of inGame in the memo callback function
	override shouldComponentUpdate(nextProps: PlayerRowProps) {
		return bySport({
			baseball: true,
			// The minutes check covers a whole stint passing between two renders: a
			// highlight reel plays one clip and silently fast-forwards over
			// everything in between, so a player can check in and back out without
			// ever being on the floor when a row is drawn. Minutes only accrue on the
			// court, so "his minutes moved" is exactly "his line changed".
			basketball: !!(
				this.prevInGame ||
				nextProps.p.inGame ||
				nextProps.forceUpdate ||
				nextProps.p.min !== this.prevMin
			),
			football: true,
			hockey: !!(
				this.prevInGame ||
				nextProps.p.inGame ||
				nextProps.p.inPenaltyBox ||
				nextProps.forceUpdate
			),
		});
	}

	override render() {
		const { p, ...props } = this.props;

		// Needed for shouldComponentUpdate because state is mutated so we need to explicitly store the last value
		this.prevInGame = p.inGame;
		this.prevMin = p.min;

		const classes = bySport({
			baseball: undefined,
			basketball: clsx({
				"table-warning": p.inGame,
			}),
			football: undefined,
			hockey: clsx({
				"table-warning": p.inGame,
				"table-danger": p.inPenaltyBox,
			}),
		});

		return <BoxScoreRow className={classes} p={p} {...props} />;
	}
}

// (Home then away.)
const livePts = (teams: any[]): [number, number] => [
	Number(teams[0]?.pts) || 0,
	Number(teams[1]?.pts) || 0,
];

const onLiveSimOver = (gid: number | undefined, final: boolean) => {
	// Send to worker, rather than doing `localActions.update({ liveGameInProgress: false });`, so it works in all tabs.
	// The gid says WHICH game this page thinks is over - the worker ignores the
	// report if a different game's live sim is the one in progress, so a replay
	// ending (or a finished game parked in another tab) can't clear the flag out
	// from under a fresh live sim and spoil it. `final`: the game reached its
	// last play here - not just this page going away (left, or mounted anew),
	// which for a league-mate's game being watched is no end of it (see the
	// worker's onLiveSimOver).
	toWorker("main", "onLiveSimOver", { gid, final });
};

// This device is no longer inside a league-mate's broadcast. Separate from
// onLiveSimOver because that fires whenever any live game page thinks it is
// finished, while this means specifically "stop treating me as a viewer" - the
// worker holds it against that broadcast so the next cursor heartbeat doesn't
// navigate straight back in, and puts the header pill up as the way back.
const onLeaveBroadcast = (gid: number) => {
	toWorker("main", "leaveLiveBroadcast", gid);
};

const getSeconds = (time: string | undefined) => {
	if (!time) {
		return 0;
	}

	const parts = time.split(":").map((x) => Number.parseInt(x));
	if (parts.length === 0) {
		return 0;
	}
	if (parts.length === 1) {
		// Seconds only being displayed
		return Number.parseFloat(time);
	}
	const [min, sec] = parts as [number, number];
	return min * 60 + sec;
};

const DEFAULT_SPORT_STATE = bySport<any>({
	baseball: DEFAULT_SPORT_STATE_BASEBALL,
	basketball: undefined,
	football: DEFAULT_SPORT_STATE_FOOTBALL,
	hockey: undefined,
});

type PlayByPlayEntryInfo = {
	key: number;
	type?: string;
	pid?: number;
	period?: number;
	pts?: [number, number];
	scored?: number;
	finish?: string;
	cursor?: number;
	event?: unknown;
	score: ReactNode | undefined;
	scoreDiff: number;
	scoreType: string | undefined;
	outs: number | undefined;
	t: 0 | 1 | undefined;
	text: ReactNode;
	textOnly: boolean;
	time: string;
};

const PlayByPlayEntry = memo(
	({ boxScore, entry }: { boxScore: any; entry: PlayByPlayEntryInfo }) => {
		let scoreBlock = null;
		if (entry.score) {
			if (__SPORT === "basketball") {
				scoreBlock = entry.score;
			} else {
				scoreBlock = (
					<>
						<span
							className={`fw-bold ${
								entry.scoreDiff >= 0 &&
								(__SPORT !== "football" || entry.scoreType !== "Safety")
									? "text-success"
									: "text-danger"
							}`}
						>
							{bySport({
								baseball: boxScore.shootout
									? "Home run!"
									: `${entry.scoreDiff} ${helpers.plural(
											"run scores",
											entry.scoreDiff,
											"runs score",
										)}!`,
								basketball: "",
								football: boxScore.shootout
									? "It's good!"
									: `${entry.scoreType ?? "???"}!`,
								hockey: "Goal!",
							})}
						</span>{" "}
						{entry.score}
					</>
				);
			}
		}

		return (
			<div className="d-flex">
				{entry.t !== undefined ? (
					<TeamLogoInline
						alt={boxScore.teams[entry.t].abbrev}
						className={clsx("flex-shrink-0", {
							// If there is a time line, then add some margin to the top, looks better.
							// If it's just score and no time, then that's football, and no margin looks more consistent. So don't check score here.
							"mt-1": !entry.textOnly && entry.time,
						})}
						imgURL={boxScore.teams[entry.t].imgURL}
						imgURLSmall={boxScore.teams[entry.t].imgURLSmall}
						includePlaceholderIfNoLogo
					/>
				) : null}
				<div
					className={clsx(
						"flex-grow-1 align-self-center me-2",
						entry.textOnly ? "fw-bold" : undefined,
						entry.t !== undefined ? "ms-2" : undefined,
					)}
				>
					{!entry.textOnly ? (
						<div className="d-flex">
							{entry.time ? (
								<div className="text-body-secondary me-auto">{entry.time}</div>
							) : null}
							{__SPORT === "basketball" ? scoreBlock : null}
						</div>
					) : null}
					{__SPORT === "hockey" ? scoreBlock : null}
					{entry.text}
					{__SPORT !== "basketball" && __SPORT !== "hockey" ? (
						<div>{scoreBlock}</div>
					) : null}
					{entry.outs !== undefined ? (
						<div className="fw-bold text-danger">
							{entry.outs} {helpers.plural("out", entry.outs)}
						</div>
					) : null}
				</div>
			</div>
		);
	},
	() => true,
);

const PlayByPlay = ({
	boxScore,
	entries,
	playByPlayDivRef,
}: {
	boxScore: unknown;
	entries: PlayByPlayEntryInfo[];
	playByPlayDivRef: RefObject<HTMLDivElement | null>;
}) => {
	useEffect(() => {
		const setPlayByPlayDivHeight = () => {
			if (playByPlayDivRef.current) {
				// Keep in sync with .live-game-affix
				if (window.matchMedia("(min-width:768px)").matches) {
					playByPlayDivRef.current.style.height = `${
						window.innerHeight - 113
					}px`;
				} else if (playByPlayDivRef.current.style.height !== "") {
					playByPlayDivRef.current.style.removeProperty("height");
				}
			}
		};

		// Keep height of plays list equal to window
		setPlayByPlayDivHeight();
		window.addEventListener("optimizedResize", setPlayByPlayDivHeight);

		return () => {
			window.removeEventListener("optimizedResize", setPlayByPlayDivHeight);
		};
	}, [playByPlayDivRef]);

	return (
		<div
			className="live-game-playbyplay d-flex flex-column gap-3"
			ref={playByPlayDivRef}
			style={{
				scrollMarginTop: 130,
			}}
		>
			{entries.map((entry) => (
				<PlayByPlayEntry key={entry.key} boxScore={boxScore} entry={entry} />
			))}
		</div>
	);
};

// Play-by-play lines that stop the game rather than advance it. They all get
// the same picture on the court - both fives in a huddle at their benches, ball
// dead - because that is what all of them look like. Several carry no team at
// all (a period starting belongs to nobody), which is why handleCourtEvent
// checks this set before it gives up on an event with no `t`.
const STOPPAGE_TYPES = new Set([
	"timeout",
	"endOfPeriod",
	"period",
	"overtime",
	"gameOver",
	"elamActive",
	"shootoutStart",
	"shootoutTie",
]);

const DEFAULT_SPEED = 7;

// The 3D court (and field) is only downloaded by a device that shows it.
const Court3D = lazy(() => import("./court3d/Court3D.tsx"));
const Field3D = lazy(() => import("./field3d/Field3D.tsx"));

const speedToMs = (speed: number) => {
	return 4000 / 1.2 ** speed;
};

const getNavigateWarning = (
	exhibition: boolean | undefined,
	replay: boolean | undefined,
) => {
	if (replay) {
		// A saved replay can always be re-watched, so there's nothing to lose by
		// navigating away.
		return "";
	}
	return exhibition
		? "If you navigate away from this page, you won't be able to see this box score again."
		: "If you navigate away from this page, you won't be able to see these play-by-play results again. The results of this game are already final, though.";
};

export const LiveGame = (
	// (`allLive`: on today's page - see AllLive.tsx.)
	props: View<"liveGame"> & { allLive?: AllLive },
) => {
	const { allLive } = props;
	const sides = allLive?.sides;
	// (Its render timed for the 3D court's frame rate meter - see
	// court3d/renderTime.ts.)
	const timed = useRef(false);
	timed.current = renderBegins();
	const [paused, setPaused] = useState(false);
	const pausedRef = useRef(paused);
	// This device's picture for basketball or football: the 3D one (see
	// setting.ts). Read once - a game does not switch pictures halfway
	// through. In 3D the picture sets the pace: it asks for
	// each line when its animation reaches it (onCourt3DReady), instead of the
	// timer below firing. Someone following a multiplayer broadcast sees
	// whatever the device in charge of simming chose instead (see court3d
	// below).
	const [ownView] = useState(() =>
		__SPORT === "basketball" || __SPORT === "football"
			? getLiveGameView()
			: "classic",
	);
	// The 3D court could not play this game (see Court3D's onFail), or this
	// device plays none of them in 3D (see court3d/quality.ts): the 2D court plays
	// it instead.
	const [court3dLost, setCourt3dLost] = useState(() => !qualityHere().games3d);
	const court3dRef = useRef(ownView === "3d" && !court3dLost);
	useLayoutEffect(() => {
		if (timed.current) {
			// (A long one told in the 3D court's log: the whole page's, the
			// box score and all.)
			const ms = renderEnds();
			if (
				renderLong(ms) &&
				__SPORT === "basketball" &&
				court3dRef.current &&
				!court3dLost
			) {
				logLine(`page render ${Math.round(ms)} ms (the whole page)`);
			}
		}
	});
	const [speed, setSpeed] = useLocalStorageState("live-game-speed", {
		defaultValue: String(DEFAULT_SPEED),
	});
	const speedRef = useRef(Number.parseInt(speed));
	// The 3D court plays at one of a few set speeds instead: real time by
	// default.
	const [rate3d] = useCourt3DSpeed();
	// Only the key plays, in 3D (see keyPlays.ts).
	const [keyPlays, setKeyPlaysState] = useState(getKeyPlays);
	// Or the condensed game (see court3d/condensed.ts) - the key plays first,
	// if both (a game opened as its highlights: see getKeyPlays).
	const [condensed, setCondensedState] = useState(getCondensed);
	const condensedOn = __SPORT === "basketball" && condensed && !keyPlays.on;
	const onCondensed = (on: boolean) => {
		setCondensed(on);
		setCondensedState(on);
	};
	const [playIndex, setPlayIndex] = useState(-1);
	// Each "next play" asked for: the 3D court cuts straight past the play
	// shown rather than playing it out.
	const [skips3d, setSkips3d] = useState(0);
	// The game's shots, for the gamecast's shot chart: where the sim had each
	// taken from (see common/shotSpots.ts) - or, for a game simmed before it
	// picked them, where the 3D court staged them (see court3d/shotSpots).
	const [courtShots, setShots] = useState<ShotSpot[] | undefined>();
	const simShots = useMemo(
		() => (__SPORT === "basketball" ? chartShots(props.events) : undefined),
		[props.events],
	);
	const shots = simShots ?? courtShots;
	// Each man's line as each period ended, for the box score a quarter at
	// a time (see gamecast/replayFeed.ts).
	const periodEnds = useRef<Lines[]>([]);
	const periodSeen = useRef(0);
	const [boxPeriod, setBoxPeriod] = useState<number | "all">("all");
	// A highlight tapped in the gamecast, for the 3D court to show again.
	const [replayAsk, setReplayAsk] = useState<
		{ n: number; cursor: number } | undefined
	>();
	const [started, setStarted] = useState(false);
	const [confetti, setConfetti] = useState<{
		colors?: [string, string, string];
		display: boolean;
	}>({
		display: false,
	});

	const boxScore = useRef<any>(
		props.initialBoxScore ? props.initialBoxScore : {},
	);

	const overtimes = useRef(0);
	const playByPlayDiv = useRef<HTMLDivElement | null>(null);
	const quarters = useRef([]);
	const possessionChange = useRef<boolean | undefined>(undefined);
	const componentIsMounted = useRef(false);
	// Live-sim events are loosely shaped objects (each sport has its own), and the
	// court staging below peeks at their fields directly.
	const events = useRef<any[] | undefined>(undefined);
	// The one pending auto-play timer. Two running at once would play the game
	// out twice and count its result in the records twice.
	const playbackTimeoutId = useRef<number | undefined>(undefined);
	const clearPlaybackTimeout = useCallback(() => {
		window.clearTimeout(playbackTimeoutId.current);
		playbackTimeoutId.current = undefined;
	}, []);
	const sportState = useRef(
		DEFAULT_SPORT_STATE ? { ...DEFAULT_SPORT_STATE } : undefined,
	);

	const playByPlayEntries = useRef<PlayByPlayEntryInfo[]>([]);

	// A checkpoint per shown play - the events consumed so far (cursor), the
	// period, and the game clock - so the rewind controls can jump back to a point
	// (a minute ago, the start of the quarter) by re-simming to that cursor.
	const playHistory = useRef<{ cursor: number; q: string; clock: number }[]>(
		[],
	);

	// Live court graphic (basketball): the scene currently playing on the
	// court, and the in-flight attempt (a block event only names the blocker, so
	// the shooter/spot are remembered from the attempt so the players don't
	// teleport between the two).
	const courtScene = useRef<CourtScene | undefined>(undefined);
	const courtSceneCount = useRef(0);
	// Live field graphic (football): the same idea, one sport over. The context
	// carries what has to survive between the several events one play emits -
	// which hash the ball is on, and the drive's shape so far.
	const fieldScene = useRef<FieldScene | undefined>(undefined);
	const fieldSceneCount = useRef(0);
	const fieldCtx = useRef<FieldSceneCtx>(newFieldSceneCtx());
	// Seed for the play currently being turned into scenes.
	const currentSceneSeed = useRef("");
	// Where every player last stood on the floor, so the ball can come up WITH
	// the ball-handler from his previous spot instead of beating him to the shot.
	const lastActorPos = useRef<Map<number, { x: number; y: number }>>(new Map());
	const lastFga = useRef<
		| {
				pid: number;
				zone: CourtZone;
				t: 0 | 1;
				spot: { x: number; y: number };
		  }
		| undefined
	>(undefined);
	// A live fast break: set the moment a team gains the ball off a steal or a
	// defensive rebound, so the shot that immediately follows is staged as a
	// transition break (streaking offense, recovering defense) instead of a
	// half-court set. `requireRim` gates it to a rim attempt for defensive boards
	// (a walk-it-up jumper off a rebound isn't a break); a steal fires on any
	// quick score. Cleared the instant the possession does anything but that shot.
	const breakContext = useRef<{ t: 0 | 1; requireRim: boolean } | undefined>(
		undefined,
	);
	// How many synthetic beats are still owed to the possession being developed
	// (see the injection in processToNextPause). Counted down rather than a
	// boolean, because a possession the sim spent eighteen seconds on gets the
	// ball swung around two or three times before the shot goes up, and each
	// swing is its own beat.
	const setupBeatsLeft = useRef(0);
	// How far into its motion the current offense is: 0 is the set they walked
	// into, and every swing advances it (MOTION_OFFENSE_SPOTS). Read inside
	// pushScene so the shot that ends the possession is staged in the set the
	// offense actually moved to, instead of everyone snapping back.
	const motionPhase = useRef(0);
	// The display team whose possession is being shown, so a fresh possession
	// resets the motion and an offensive-rebound reset does not (the ball never
	// left that end).
	const possessionOffenseT = useRef<0 | 1 | undefined>(undefined);
	// The playback cursor of the shot whose possession has already been
	// developed. The beats consume no event, so the cursor stands still while
	// they play - which is what stops an exhausted possession from opening a
	// fresh set of beats on the next tick and never reaching the shot.
	const setupCursor = useRef<number | undefined>(undefined);
	// The game clock at the last play shown. The sim never says how long a
	// possession took, but every event carries the clock, so the difference is
	// exactly that - and it is what decides how many beats the possession is
	// worth (see possessionBeats).
	const lastEventClock = useRef<number | undefined>(undefined);

	const playerByPid = (pid: number): any => {
		for (const t of boxScore.current.teams ?? []) {
			for (const p of t.players ?? []) {
				if (p.pid === pid) {
					return p;
				}
			}
		}
		return undefined;
	};

	const playerNameByPid = (pid: number): string =>
		playerByPid(pid)?.name ?? "???";

	const pushScene = (
		scene: Omit<CourtScene, "key">,
		opts: {
			// Credit an assisted make: the assister is featured at his formation
			// spot and the ball passes from him to the shooter before the shot.
			assistPid?: number;
			// A DECOY pass with no real assist: a random on-floor teammate is
			// featured as the passer. Shown on some misses so a pass never reveals
			// whether the shot is going in. Ignored if assistPid is set.
			decoyAssist?: boolean;
			// A live shot at this spot: the nearest defender steps up to contest.
			contestSpot?: { x: number; y: number };
			// This possession is a fast break (off a steal / defensive board): the
			// offense streaks the floor and the defense is caught recovering.
			transition?: boolean;
			// A free throw: line the other nine along the paint (3 defenders + 2
			// offense on the lane, the rest behind the arc) instead of a normal set.
			// The value is the shooter's pid, excluded from the lane.
			freeThrowShooterPid?: number;
			// Show ONLY the play's actors - no background 5-on-5. For a shootout,
			// where one player shoots alone and staging a half-court set behind him
			// would read as an ordinary possession.
			solo?: boolean;
		} = {},
	) => {
		courtSceneCount.current += 1;
		const sceneKey = courtSceneCount.current;
		// Distinct per scene within a play (one event can push several beats), so
		// two beats of the same play don't share identical jitter.
		const sceneSeed = `${currentSceneSeed.current}|${sceneKey}`;
		// Populate the rest of the 5-on-5 as a background formation, so the court
		// shows a full team instead of just the play's actors. Which end the ball
		// is at anchors both teams' formations: prefer the shot's rim, else the
		// average x of the play's actors. Away attacks left, home right (fixed), so
		// a play on the right half means the home team is on offense. (Skipped for
		// the opening tip - a half-court set around a center-court jump reads
		// wrong.)
		// Never let one player appear twice in a scene: the court keys every body
		// by pid, so a duplicate (e.g. a foul whose stand-in victim is also the
		// fouler) collides as a React key and strands a face on the floor. Keep the
		// first occurrence (the more meaningful role comes first).
		const seenPids = new Set<number>();
		const playActors = scene.actors.filter((a) => {
			if (seenPids.has(a.pid)) {
				return false;
			}
			seenPids.add(a.pid);
			return true;
		});
		let passFrom = scene.passFrom;
		let anchorX = scene.rimX;
		if (anchorX === undefined && playActors.length > 0) {
			anchorX = playActors.reduce((sum, a) => sum + a.x, 0) / playActors.length;
		}
		let actors = playActors;
		if (
			scene.kind !== "jump" &&
			!opts.solo &&
			anchorX !== undefined &&
			Array.isArray(boxScore.current.teams)
		) {
			// Midcourt = halfway between the two rims (away's left, home's right).
			const midX = (rimXFor(0) + rimXFor(1)) / 2;
			const offenseT: 0 | 1 = anchorX > midX ? 1 : 0;
			const teams = displayTeams(boxScore.current.teams);
			const playPids = new Set(playActors.map((a) => a.pid));
			const teamLineups: [any[], any[]] = [
				teams[0]?.players ?? [],
				teams[1]?.players ?? [],
			];

			if (opts.freeThrowShooterPid !== undefined) {
				// Free throw: everyone lines the paint (see buildFreeThrowActors), the
				// shooter stays at the line. No contest, no assist/decoy pass.
				const ftActors = buildFreeThrowActors({
					teams: teamLineups,
					offenseT,
					shooterPid: opts.freeThrowShooterPid,
				}).filter((e) => !playPids.has(e.pid));
				if (ftActors.length > 0) {
					actors = [...playActors, ...ftActors];
				}
			} else {
				const lineup = buildLineupActors({
					teams: teamLineups,
					offenseT,
					transition: opts.transition,
					// A break has no motion phases - it is over before an offense
					// could run anything.
					motion: opts.transition ? 0 : motionPhase.current,
				});

				const extras: CourtActor[] = [];
				for (const entry of lineup) {
					if (playPids.has(entry.pid)) {
						continue; // already featured at an action spot
					}
					if (opts.assistPid !== undefined && entry.pid === opts.assistPid) {
						// The assister: featured (name tag, full strength) at his spot; the
						// ball's pass leg starts here.
						extras.push({ ...entry, role: "assist" });
						passFrom = { x: entry.x, y: entry.y };
						continue;
					}
					extras.push(entry);
				}

				// A decoy pass (no real assist): promote a random on-floor OFFENSE
				// teammate to the passer, so a pass reads the same on a miss as it does
				// on an assisted make and never gives the outcome away. Picked from the
				// actual rendered lineup, so the passer's face always shows.
				if (opts.decoyAssist && passFrom === undefined) {
					const offCands = extras.filter(
						(e) => e.role === "onCourt" && e.t === offenseT,
					);
					if (offCands.length > 0) {
						const pick = offCands[Math.floor(courtRandom() * offCands.length)]!;
						pick.role = "assist";
						passFrom = { x: pick.x, y: pick.y };
					}
				}

				// The nearest defender slides over to contest a live shot (skipped for
				// free throws, and for blocks - the blocker IS the contest).
				if (opts.contestSpot) {
					const defT: 0 | 1 = offenseT === 0 ? 1 : 0;
					let closest: CourtActor | undefined;
					let closestDist = Infinity;
					for (const e of extras) {
						if (e.role !== "onCourt" || e.t !== defT) {
							continue;
						}
						const d =
							(e.x - opts.contestSpot.x) ** 2 + (e.y - opts.contestSpot.y) ** 2;
						if (d < closestDist) {
							closestDist = d;
							closest = e;
						}
					}
					if (closest) {
						const toward = rimXFor(offenseT) > opts.contestSpot.x ? 1 : -1;
						closest.x = Math.min(
							90,
							Math.max(4, opts.contestSpot.x + toward * 2.3),
						);
						closest.y = Math.min(
							46,
							Math.max(
								4,
								opts.contestSpot.y +
									(closest.y >= opts.contestSpot.y ? 1.5 : -1.5),
							),
						);
					}
				}

				if (extras.length > 0) {
					actors = [...playActors, ...extras];
				}
			}
		}
		courtScene.current = {
			key: sceneKey,
			...scene,
			seed: sceneSeed,
			actors,
			passFrom,
		};
		// Remember where everyone ended up, so the next scene's ball can travel
		// with the handler from his real previous spot.
		for (const a of actors) {
			lastActorPos.current.set(a.pid, { x: a.x, y: a.y });
		}
	};

	// A textless SETUP beat, shown for one interval BEFORE the first shot of a new
	// possession: the offense (display team `offenseT`) brings the ball up and
	// settles into its set - a fast break if `transition`, otherwise a half-court
	// set - so the trip up the floor gets its own beat instead of the shot scene
	// teleporting everyone across. No actors are passed, so pushScene fills the
	// whole 5-on-5 as the background formation; the ball is animated up the floor
	// (kind "advance"). Because everyone lands in this set, the shot scene that
	// follows (built with the SAME transition flag) barely has to move them.
	const pushSetupScene = (
		offenseT: 0 | 1,
		transition: boolean,
		sameEnd: boolean,
		ms: number,
	) => {
		const { ballFrom, ballTo } = setupBallPath(offenseT, transition, sameEnd);
		pushScene(
			{
				kind: "advance",
				t: offenseT,
				actors: [],
				text: null,
				rimX: rimXFor(offenseT),
				ballFrom,
				ballTo,
				ms,
			},
			{ transition },
		);
	};

	// A REVERSAL, one beat further into the same possession: the ball is swung to
	// the man the offense's motion has just lifted into it, and the other four
	// move with it. Also textless, also consumes no event - it is what the
	// offense did with the seconds the sim genuinely spent before the shot.
	const pushSwingScene = (offenseT: 0 | 1, motion: number, ms: number) => {
		const ballFrom = motionHandlerSpot(offenseT, motion - 1);
		motionPhase.current = motion;
		const ballTo = motionHandlerSpot(offenseT, motion);
		pushScene({
			kind: "swing",
			t: offenseT,
			actors: [],
			text: null,
			rimX: rimXFor(offenseT),
			ballFrom,
			ballTo,
			ms,
		});
	};

	// A stoppage: a timeout, the end of a period, the final buzzer, the Elam
	// target going up. The ten on the floor walk off into a huddle in front of
	// their own bench and the ball goes dead at center. Every one of these lines
	// used to leave the court frozen on whatever play happened last, which read
	// as the graphic having stopped working.
	const pushDeadBallScene = (t: 0 | 1, text: ReactNode) => {
		const actors: CourtActor[] = [];
		if (Array.isArray(boxScore.current.teams)) {
			for (const team of [0, 1] as const) {
				const onFloor = (
					displayTeams(boxScore.current.teams)[team]?.players ?? []
				)
					.filter((p: any) => p.inGame)
					.slice(0, 5);
				const spots = benchHuddle(team, onFloor.length);
				onFloor.forEach((p: any, i: number) => {
					actors.push({
						pid: p.pid,
						name: playerNameByPid(p.pid),
						x: spots[i]!.x,
						y: spots[i]!.y,
						role: "onCourt",
						t: team,
					});
				});
			}
		}
		pushScene({
			kind: "dead",
			t,
			actors,
			text,
			ballFrom: { x: (rimXFor(0) + rimXFor(1)) / 2, y: 25 },
		});
	};

	// The ball-handler's glide turned into ms (same speed-capped curve the players
	// use), so the ball's arrival lands exactly when he does - at whatever
	// playback speed the scene interval is running.
	const glideMs = (
		from: { x: number; y: number } | undefined,
		to: { x: number; y: number },
	): number => {
		const d = from ? Math.hypot(to.x - from.x, to.y - from.y) : 0;
		return glideSeconds(d, speedToMs(speedRef.current)) * 1000;
	};

	// Hold the current beat for `ms`, then take the next one. Mirrors the normal
	// auto-play scheduler, which is the only caller that reaches the beats that
	// develop a possession (a follower is stepped by the simmer's cursor, and a
	// fast-forward has no beats to hold).
	const scheduleNextBeat = (ms: number) => {
		if (!pausedRef.current && !followerRef.current) {
			clearPlaybackTimeout();
			playbackTimeoutId.current = window.setTimeout(() => {
				processToNextPause();
				setPlayIndex((prev) => prev + 1);
			}, ms);
		}
	};

	// Look ahead (without consuming) to this attempt's result, so we can decide -
	// BEFORE the shot - whether to show a pass and who threw it. Returns the shot
	// outcome and the real assister (if any).
	const peekShotResult = ():
		| { made: boolean; blocked: boolean; pidAst?: number }
		| undefined => {
		const evs = events.current;
		if (!evs) {
			return undefined;
		}
		for (let i = 0; i < evs.length && i < 10; i++) {
			const e = evs[i];
			if (!e || typeof e.type !== "string") {
				continue;
			}
			const a = courtActionFromEventType(e.type);
			if (!a) {
				continue;
			}
			if (a.kind === "attempt") {
				return undefined; // hit the next shot before any result - give up
			}
			return {
				made: !!a.made,
				blocked: !!a.blocked,
				pidAst: typeof e.pidAst === "number" ? e.pidAst : undefined,
			};
		}
		return undefined;
	};

	// Turn the play-by-play event behind the current line into a FIELD scene:
	// who has the ball, where the twenty-two are standing, what the ball does,
	// and the play text right there on the grass. Unlike the court, the sim
	// hands over the line of scrimmage and the yards gained, so where a play
	// starts and ends is real - only the alignment and the carrier's path are
	// invented, from the same seeded stream so every device draws them alike.
	const handleFieldEvent = (
		event: any,
		text: ReactNode,
		score: ReactNode | undefined,
		nextSportState: any,
	) => {
		if (!event || typeof event.type !== "string") {
			return;
		}
		const playIdx = initialEventCount.current - (events.current?.length ?? 0);
		seedCourtRng(`${props.initialBoxScore?.gid ?? 0}|${playIdx}`);

		const teams = displayTeams(boxScore.current.teams);
		const players: any = [teams[0]?.players ?? [], teams[1]?.players ?? []];
		const resolvePid = (t: 0 | 1, name: string | undefined) => {
			if (!name) {
				return undefined;
			}
			// The sim names players, not pids. Every name on the field is a name in
			// that team's box score, so the lookup is exact - and scoped to the team
			// so two players sharing a name can't be confused for each other.
			const match = players[t].find((p: any) => p.name === name);
			return match?.pid as number | undefined;
		};

		// The sim, the box score and the drive state all number teams home
		// first; the field numbers them in display order. Swap once, here.
		const displayT: 0 | 1 | undefined =
			event.t === 0 ? 1 : event.t === 1 ? 0 : undefined;
		const displaySportState = {
			...nextSportState,
			t: flipT(nextSportState.t),
			plays: (nextSportState.plays ?? []).map((play: any) => ({
				...play,
				t: flipT(play.t),
			})),
		};

		const built = buildFieldScene({
			event,
			displayT,
			text,
			score,
			sportState: displaySportState,
			players,
			resolvePid,
			ctx: fieldCtx.current,
		});
		clearCourtRng();
		if (!built) {
			return;
		}
		fieldSceneCount.current += 1;
		fieldScene.current = { ...built, key: fieldSceneCount.current };
	};

	// Turn the play-by-play event behind the current line into a court scene:
	// who's involved, where they stand, what the ball does, and the play text
	// right there on the floor. Locations are synthesized (the sim has no real
	// coordinates), but every actor/outcome is the genuine play.
	const handleCourtEvent = (event: any, text: ReactNode, scoreDiff = 0) => {
		if (!event || typeof event.type !== "string") {
			return;
		}
		// Most events name the team they happened to. A handful of stoppages belong
		// to nobody - a period starting, the final buzzer, the Elam target going up
		// - and those still get a scene (see STOPPAGE_TYPES); every other teamless
		// event is internal bookkeeping with no line to show.
		if (typeof event.t !== "number" && !STOPPAGE_TYPES.has(event.type)) {
			return;
		}
		// Seed this play's invented geometry from (game, play index). That index
		// is the SAME number the broadcaster publishes as its cursor and the
		// follower steps to, and every device loads the identical events array -
		// so two people watching one broadcast now see a shot taken from the same
		// spot, and a saved replay looks the same every time it is watched. No
		// extra data crosses the wire to achieve it.
		const playIdx = initialEventCount.current - (events.current?.length ?? 0);
		currentSceneSeed.current = `${props.initialBoxScore?.gid ?? 0}|${playIdx}`;
		seedCourtRng(currentSceneSeed.current);

		const rawT: 0 | 1 = event.t === 0 ? 0 : 1;
		// Box score display order swaps the raw team index.
		const displayT: 0 | 1 = rawT === 0 ? 1 : 0;

		// Prefix every play line with the game clock (quarter + time left) so it's
		// easy to follow WHEN each play happened. Reassigning `text` here means all
		// the pushScene branches below carry it automatically.
		const clockLabel = `${boxScore.current.quarterShort ?? ""} ${
			boxScore.current.time ?? ""
		}`.trim();
		if (clockLabel) {
			text = (
				<>
					<span
						style={{
							opacity: 0.65,
							fontWeight: 600,
							marginRight: 6,
							whiteSpace: "nowrap",
						}}
					>
						{clockLabel}
					</span>
					{text}
				</>
			);
		}

		// Is THIS three a heave, and if so how much clock was left when it went up?
		//
		// Two things have to be true, and the court used to check neither properly.
		// The sim decides whether a shot was desperate - it sets `desperation` when
		// it forced the three (late and trailing) or the possession was rushed to
		// the buzzer - and it prices that in, cutting a rushed shot's make chance by
		// how little time the possession had. The court was instead calling ANY
		// three inside 1.5s a heave, so ordinary end-of-quarter threes got staged as
		// full-court launches. That is why half-court heaves seemed to go in at a
		// normal three's rate: most of them were normal threes.
		//
		// The clock check stays as well, because `desperation` also covers a forced
		// three with ten seconds left in a close fourth quarter. That is a real
		// look, not a launch.
		const heaveSeconds = (ev: any): number | undefined => {
			if (ev?.desperation !== true) {
				return undefined;
			}
			const secs = getSeconds(boxScore.current.time);
			return secs <= HEAVE_MAX_SECONDS ? secs : undefined;
		};

		// A scored basket shows the running score under the play text, flanked by
		// both team logos: [away] 102 - 99 [home].
		let scoreNode: ReactNode | undefined;
		if (scoreDiff > 0 && Array.isArray(boxScore.current.teams)) {
			const [a, h] = displayTeams(boxScore.current.teams);
			scoreNode = (
				<div
					style={{
						display: "flex",
						alignItems: "center",
						justifyContent: "center",
						gap: 5,
					}}
				>
					<TeamLogoInline
						imgURL={a?.imgURL}
						imgURLSmall={a?.imgURLSmall}
						includePlaceholderIfNoLogo
						size={16}
					/>
					<span style={{ fontWeight: 700 }}>
						{a?.pts ?? 0} - {h?.pts ?? 0}
					</span>
					<TeamLogoInline
						imgURL={h?.imgURL}
						imgURLSmall={h?.imgURLSmall}
						includePlaceholderIfNoLogo
						size={16}
					/>
				</div>
			);
		}

		const action = courtActionFromEventType(event.type);

		// Is this the shot that finishes a fast break? A break is armed by the
		// preceding steal / defensive board (breakContext). It stays armed through
		// the attempt AND its result (so both stage as transition), then clears when
		// the shot resolves - or the instant the possession does anything else.
		let isTransition = false;
		{
			const bc = breakContext.current;
			if (bc) {
				const isShotByBreakTeam =
					!!action &&
					!(action.kind === "result" && action.blocked) &&
					displayT === bc.t;
				if (
					action?.kind === "attempt" &&
					isShotByBreakTeam &&
					(!bc.requireRim || action.zone === "atRim")
				) {
					// The break shot goes up: keep the context alive for the result.
					isTransition = true;
				} else if (
					action?.kind === "result" &&
					isShotByBreakTeam &&
					(!bc.requireRim || action.zone === "atRim")
				) {
					// The break shot resolved: last transition scene, then stand down.
					isTransition = true;
					breakContext.current = undefined;
				} else {
					// Anything else (a pull-out jumper, the other team, a whistle) ends
					// the break before it materialized.
					breakContext.current = undefined;
				}
			}
		}

		if (action) {
			if (action.kind === "attempt") {
				if (typeof event.pid !== "number") {
					return;
				}
				// A shot reached without the beats that develop a possession (a
				// fast-forward, a rewind, a multiplayer follower stepped by the
				// simmer's cursor) still has to start the new offense in its own set
				// rather than in whatever set the previous possession moved into.
				if (possessionOffenseT.current !== displayT) {
					possessionOffenseT.current = displayT;
					motionPhase.current = 0;
				}
				const heaveSecs =
					action.zone === "three" ? heaveSeconds(event) : undefined;
				const spot =
					heaveSecs !== undefined
						? synthHeaveSpot(displayT, heaveSecs)
						: synthShotSpot(displayT, action.zone);
				lastFga.current = {
					pid: event.pid,
					zone: action.zone,
					t: displayT,
					spot,
				};

				// Decide - BEFORE the shot - whether a pass sets it up. A real assist
				// is credited to its actual passer and always shown (so the assist
				// reads the way it happens: passer first, then the shooter shoots). On
				// a miss/block we show a DECOY pass at about the same rate assists
				// happen on makes, so a pass on the floor is just as likely before a
				// miss as before a make and never gives the outcome away. Free throws
				// and heaves are never set up by a pass.
				const outcome = peekShotResult();
				let realAssist: number | undefined;
				let decoyAssist = false;
				if (outcome?.made && typeof outcome.pidAst === "number") {
					realAssist = outcome.pidAst;
				} else if (outcome && !outcome.made && action.zone !== "ft") {
					decoyAssist = courtRandom() < 0.6;
				}

				// The ball comes up WITH the handler from his last spot, arriving as
				// he does (arriveMs = his glide) so it never beats him to the spot.
				const shooterFrom = lastActorPos.current.get(event.pid);
				const arriveMs = glideMs(shooterFrom, spot);

				// Just the shooter on an attempt - a defender only appears if the
				// shot is actually blocked (handled on the result below) - but the
				// nearest background defender steps up to contest.
				pushScene(
					{
						kind: "attempt",
						t: displayT,
						actors: [
							{
								pid: event.pid,
								name: playerNameByPid(event.pid),
								x: spot.x,
								y: spot.y,
								role: "main",
							},
						],
						text,
						shooterFrom,
						arriveMs,
					},
					{
						contestSpot: spot,
						assistPid: realAssist,
						decoyAssist,
						transition: isTransition,
					},
				);
				return;
			}

			// Result. A block event's t/pid are the BLOCKER's; the shooter comes
			// from the attempt we remembered.
			const shooterT: 0 | 1 = action.blocked ? rawT : displayT;
			const shooterPid = action.blocked
				? (lastFga.current?.pid ?? undefined)
				: event.pid;
			if (typeof shooterPid !== "number") {
				return;
			}
			const reuse =
				lastFga.current && lastFga.current.pid === shooterPid
					? lastFga.current
					: undefined;
			// Free throws are ALWAYS taken from the line - keyed off THIS event's
			// zone, never the reused field-goal zone (otherwise a made basket +
			// and-one FT reused the drive's spot and the FT drifted off the line).
			const isFt = action.zone === "ft";
			const zone: CourtZone = isFt ? "ft" : (reuse?.zone ?? action.zone);
			// Field goals reuse the attempt spot so the shooter doesn't teleport
			// between attempt and result; free throws snap to the line.
			// The attempt's spot is reused so the shooter doesn't teleport. When
			// there is nothing to reuse (the result names a different shooter than
			// the attempt did), fall back to an ordinary spot for the zone: only the
			// ATTEMPT event carries the sim's desperation flag, so a heave cannot be
			// identified here, and guessing one from the clock alone is exactly the
			// mistake this change removes.
			const spot = isFt
				? synthShotSpot(shooterT, "ft")
				: (reuse?.spot ?? synthShotSpot(shooterT, zone));

			const actors: CourtActor[] = [
				{
					pid: shooterPid,
					name: playerNameByPid(shooterPid),
					x: spot.x,
					y: spot.y,
					role: "main",
				},
			];
			if (action.blocked && typeof event.pid === "number") {
				// The blocker rises up next to the shooter, toward the rim.
				const toward = rimXFor(shooterT) > spot.x ? 1 : -1;
				actors.push({
					pid: event.pid,
					name: playerNameByPid(event.pid),
					x: spot.x + toward * 3,
					y: spot.y,
					role: "defender",
				});
			}

			pushScene(
				{
					kind: action.blocked ? "block" : action.made ? "make" : "miss",
					t: shooterT,
					// The shooter's animation keys off the zone (post move / layup / dunk
					// / jumper / set free throw), so carry it on the scene.
					zone,
					actors,
					text,
					score: scoreNode,
					ballFrom: spot,
					rimX: rimXFor(shooterT),
				},
				{
					// The assist is shown as a pass on the ATTEMPT (before the shot),
					// not here - so on the result the shooter simply lets it fly.
					// Nobody contests a free throw, and on a block the blocker IS the
					// contest.
					contestSpot: isFt || action.blocked ? undefined : spot,
					transition: isTransition,
					// A free throw lines everyone up along the paint (see pushScene).
					freeThrowShooterPid: isFt ? shooterPid : undefined,
				},
			);
			return;
		}

		// Non-shot plays.
		const type = event.type as string;
		if (type === "tov" && typeof event.pid === "number") {
			const spot = synthPlaySpot(displayT, event.spot);
			pushScene({
				kind: "tov",
				t: displayT,
				actors: [
					{
						pid: event.pid,
						name: playerNameByPid(event.pid),
						x: spot.x,
						y: spot.y,
						role: "main",
					},
				],
				text,
			});
		} else if (
			type === "heldBall" &&
			typeof event.pid === "number" &&
			typeof event.pidBy === "number"
		) {
			// The two of them over it, neither with it.
			const spot = synthPlaySpot(displayT, event.spot);
			const way = rimXFor(displayT) > spot.x ? 1 : -1;
			pushScene({
				kind: "other",
				t: displayT,
				actors: [
					{
						pid: event.pid,
						name: playerNameByPid(event.pid),
						x: spot.x - way * 2,
						y: spot.y,
						role: "main",
					},
					{
						pid: event.pidBy,
						name: playerNameByPid(event.pidBy),
						x: spot.x + way * 2,
						y: spot.y,
						role: "defender",
					},
				],
				text,
			});
		} else if (
			type === "stl" &&
			typeof event.pid === "number" &&
			typeof event.pidTov === "number"
		) {
			// The victim is on the OTHER team; the play happens in their frontcourt.
			const victimT: 0 | 1 = displayT === 0 ? 1 : 0;
			const spot = synthPlaySpot(victimT, event.spot);
			const victimX = spot.x + (rimXFor(victimT) > spot.x ? -4 : 4);
			pushScene({
				kind: "stl",
				t: displayT,
				actors: [
					{
						pid: event.pid,
						name: playerNameByPid(event.pid),
						x: spot.x,
						y: spot.y,
						role: "main",
					},
					{
						pid: event.pidTov,
						name: playerNameByPid(event.pidTov),
						x: victimX,
						y: spot.y,
						role: "victim",
					},
				],
				text,
				// The ball is stripped from the victim and darts to the stealer.
				ballFrom: { x: victimX, y: spot.y },
				ballTo: { x: spot.x, y: spot.y },
			});
			// Arm a fast break for the stealing team: whatever they score next is
			// off the turnover, so stage it as a coast-to-coast break.
			breakContext.current = { t: displayT, requireRim: false };
		} else if (
			(type === "orb" || type === "drb") &&
			typeof event.pid === "number"
		) {
			// Rebounds happen at the rim that was just shot at: the rebounder's own
			// attacking rim for an offensive board, the opposite for a defensive one.
			const rimT: 0 | 1 = type === "orb" ? displayT : displayT === 0 ? 1 : 0;
			const spot = synthReboundSpot(rimT);
			pushScene({
				kind: "reb",
				t: displayT,
				actors: [
					{
						pid: event.pid,
						name: playerNameByPid(event.pid),
						x: spot.x,
						y: spot.y,
						role: "main",
					},
				],
				text,
				// The ball comes off the rim into the rebounder's hands.
				ballFrom: { x: rimXFor(rimT), y: 25 },
				ballTo: spot,
			});
			// A defensive board can lead to a break - but only if they push it and
			// finish at the rim (requireRim); walking it up into a jumper is not a
			// break. An offensive board is a putback at the same rim, never a break.
			if (type === "drb") {
				breakContext.current = { t: displayT, requireRim: true };
			} else {
				breakContext.current = undefined;
			}
		} else if (type === "sub" && Array.isArray(event.pids)) {
			// Subs check in at the scorer's table in TWO rows near center court: the
			// players LEAVING on the top row, the players COMING ON just below them,
			// the way a real check-in lines up.
			const inPids = (event.pids as number[]).slice(0, 4);
			const outPids = ((event.pidsOff as number[]) ?? []).slice(0, 4);
			const outSpots = scorerTableRow(outPids.length, 8);
			const inSpots = scorerTableRow(inPids.length, 15);
			const actors: CourtActor[] = [
				...outPids.map((pid, i) => ({
					pid,
					name: playerNameByPid(pid),
					x: outSpots[i]!.x,
					y: outSpots[i]!.y,
					role: "out" as const,
				})),
				...inPids.map((pid, i) => ({
					pid,
					name: playerNameByPid(pid),
					x: inSpots[i]!.x,
					y: inSpots[i]!.y,
					role: "in" as const,
				})),
			];
			if (actors.length > 0) {
				pushScene({ kind: "sub", t: displayT, actors, text });
			}
		} else if (type.startsWith("pf") && typeof event.pid === "number") {
			// A foul: the fouler swipes at the fouled player, who gets rocked. The
			// victim (pidShooting) is known for shooting fouls; otherwise use the
			// last shooter as a stand-in so there's still someone to swipe at.
			const offT: 0 | 1 = displayT === 0 ? 1 : 0;
			const spot = lastFga.current?.spot ?? synthPlaySpot(offT);
			const victimPid =
				typeof event.pidShooting === "number"
					? event.pidShooting
					: lastFga.current?.pid;
			const toward = rimXFor(offT) > spot.x ? -1 : 1;
			const actors: CourtActor[] = [];
			// Skip the victim when the stand-in (last shooter) IS the fouler - a guy
			// can't foul himself, and two actors sharing a pid would collide as
			// duplicate React keys and leave a face stuck on the court.
			if (typeof victimPid === "number" && victimPid !== event.pid) {
				actors.push({
					pid: victimPid,
					name: playerNameByPid(victimPid),
					x: spot.x,
					y: spot.y,
					role: "victim",
				});
			}
			actors.push({
				pid: event.pid,
				name: playerNameByPid(event.pid),
				x: spot.x + toward * 3.5,
				y: spot.y,
				role: "main",
			});
			pushScene({ kind: "foul", t: displayT, actors, text });
		} else if (type === "jumpBall" && typeof event.pid === "number") {
			// Opening tip: both jumpers rise at center court. event.pid is the
			// winner (on displayT); event.pid2 the loser. Each jumper stands on the
			// side of the line AWAY from the rim his team attacks, so he's squared up
			// tipping TOWARD his own basket: the home team (right rim) lines up on the
			// LEFT going right, the away team (left rim) on the RIGHT going left. The
			// winner taps the ball back behind him, toward his backcourt.
			const winnerT = displayT;
			const middle = (rimXFor(0) + rimXFor(1)) / 2;
			const cy = 25;
			const attackDir = rimXFor(winnerT) > middle ? 1 : -1;
			// (A held ball's, at the circle nearest it.)
			const cx =
				typeof event.circle === "number"
					? middle + attackDir * (middle - event.circle)
					: middle;
			const actors: CourtActor[] = [
				{
					pid: event.pid,
					name: playerNameByPid(event.pid),
					x: cx - attackDir * 2.5,
					y: cy,
					role: "main",
				},
			];
			if (typeof event.pid2 === "number") {
				actors.push({
					pid: event.pid2,
					name: playerNameByPid(event.pid2),
					x: cx + attackDir * 2.5,
					y: cy,
					role: "defender",
				});
			}
			// The other eight players ring the center circle with their jersey
			// numbers showing, the way both teams line up around the tip in real
			// life. The two teams alternate around the ring (a real jump-ball
			// formation interleaves opponents around the circle), just outside it.
			const jumperPids = new Set(actors.map((a) => a.pid));
			if (Array.isArray(boxScore.current.teams)) {
				const teams = displayTeams(boxScore.current.teams);
				const ringR = 9;
				const ringTeams = ([0, 1] as const).map((t) =>
					(teams[t]?.players ?? [])
						.filter((p: any) => p.inGame && !jumperPids.has(p.pid))
						.slice(0, 4),
				) as [any[], any[]];
				const nextIdx = [0, 0];
				for (let s = 0; s < 8; s++) {
					const t: 0 | 1 = s % 2 === 0 ? 0 : 1;
					const p = ringTeams[t][nextIdx[t]!];
					nextIdx[t]! += 1;
					if (!p) {
						continue;
					}
					// Eight evenly spaced slots offset by 22.5° so none sits due
					// east/west where a jumper leans.
					const ang = ((22.5 + s * 45) * Math.PI) / 180;
					actors.push({
						pid: p.pid,
						name: playerNameByPid(p.pid),
						x: cx + ringR * Math.cos(ang),
						y: cy + ringR * Math.sin(ang),
						role: "onCourt",
						t,
					});
				}
			}
			pushScene({
				kind: "jump",
				t: winnerT,
				actors,
				text,
				ballFrom: { x: cx, y: cy - 1 },
				ballTo: { x: cx - attackDir * 16, y: cy },
			});
		} else if (type === "injury" && typeof event.pid === "number") {
			const spot = synthPlaySpot(displayT);
			pushScene({
				kind: "other",
				t: displayT,
				actors: [
					{
						pid: event.pid,
						name: playerNameByPid(event.pid),
						x: spot.x,
						y: spot.y,
						role: "main",
					},
				],
				text,
			});
		} else if (type === "outOfBounds") {
			// Nobody is credited with knocking it out, so there is no actor to
			// feature - the ball itself is the play. `event.t` is the team it came
			// off ("on"), which tells us which end of the floor this happened at:
			// the ball is always in the OFFENSE's frontcourt.
			const offenseT: 0 | 1 =
				event.on === "offense" ? displayT : displayT === 0 ? 1 : 0;
			const { from, to } = synthOutOfBoundsPath(offenseT);
			pushScene({
				kind: "oob",
				t: offenseT,
				actors: [],
				text,
				// Anchors both teams' formations at the right end (see pushScene).
				rimX: rimXFor(offenseT),
				ballFrom: from,
				ballTo: to,
			});
		} else if (STOPPAGE_TYPES.has(type)) {
			pushDeadBallScene(displayT, text);
		} else if (type === "foulOut" && typeof event.pid === "number") {
			// He's done: shown checking out at the scorer's table, which is exactly
			// where he goes.
			const spot = scorerTableRow(1, 8)[0]!;
			pushScene({
				kind: "sub",
				t: displayT,
				actors: [
					{
						pid: event.pid,
						name: playerNameByPid(event.pid),
						x: spot.x,
						y: spot.y,
						role: "out",
					},
				],
				text,
			});
		} else if (type === "shootoutTeam" && typeof event.pid === "number") {
			// A three-point shootout: one player alone at the arc, so no background
			// 5-on-5 (a half-court set behind him would read as a live possession).
			const spot = synthShotSpot(displayT, "three");
			lastFga.current = { pid: event.pid, zone: "three", t: displayT, spot };
			pushScene(
				{
					kind: "attempt",
					t: displayT,
					actors: [
						{
							pid: event.pid,
							name: playerNameByPid(event.pid),
							x: spot.x,
							y: spot.y,
							role: "main",
						},
					],
					text,
					shooterFrom: lastActorPos.current.get(event.pid),
				},
				{ solo: true },
			);
		} else if (type === "shootoutShot" && typeof event.pid === "number") {
			// Reuse the spot he stepped to, so he shoots from where he was standing.
			const reuse =
				lastFga.current?.pid === event.pid ? lastFga.current : undefined;
			const spot = reuse?.spot ?? synthShotSpot(displayT, "three");
			pushScene(
				{
					kind: event.made ? "make" : "miss",
					t: displayT,
					zone: "three",
					actors: [
						{
							pid: event.pid,
							name: playerNameByPid(event.pid),
							x: spot.x,
							y: spot.y,
							role: "main",
						},
					],
					text,
					// No running score here: the scoreboard node reads regulation
					// points, which a shootout make does not change.
					ballFrom: spot,
					rimX: rimXFor(displayT),
				},
				{ solo: true },
			);
		}
	};

	// Multiplayer live-sim broadcast. On a follower, playback is driven ENTIRELY by
	// the simmer's cursor (no own timer) and the page is locked; on the broadcaster
	// we additionally heartbeat our cursor to the room. In single-player both are
	// false and nothing below changes.
	const mpLiveBroadcast = useLiveBroadcast();
	const { gamecastLayout, refreshedLook, userTid } = useLocal([
		"gamecastLayout",
		"refreshedLook",
		// Which team this device manages, so the box scores below can lead with
		// it - see liveBoxScoreLayout.ts.
		"userTid",
	]);
	// (A replay on screen is never part of a broadcast - see broadcastRole.)
	const { isFollower, isBroadcaster } = broadcastRole(
		mpLiveBroadcast,
		!!props.initialBoxScore?.replay,
	);
	// The league-mate's game this page has been following. Once it is over
	// on their screen - they left it, or it lapsed - it is over on this one
	// too: straight on to the final (below), never handed to this device to
	// play on at its own pace, behind them.
	const [followedGid, setFollowedGid] = useState<number | undefined>();
	const shownGid = props.initialBoxScore?.gid;
	useEffect(() => {
		if (
			isFollower &&
			shownGid !== undefined &&
			mpLiveBroadcast?.gid === shownGid
		) {
			setFollowedGid(shownGid);
		}
	}, [isFollower, shownGid, mpLiveBroadcast?.gid]);
	const onScreenGid = isFollower || isBroadcaster ? shownGid : undefined;
	useOnScreen(onScreenGid);
	const followEnded =
		!isFollower && followedGid !== undefined && followedGid === shownGid;
	// No controls of its own while following. Done following, the rest of the
	// game is this page's own to play (see below), controls and all.
	const locked = isFollower;
	// A follower is stepped by the simmer's cursor and never paces playback
	// itself, so its picture can follow the simmer's at any moment. Done
	// following, it stays the picture it was showing.
	const followView3dRef = useRef<boolean | undefined>(undefined);
	if (isFollower) {
		followView3dRef.current = parseLiveGameView(mpLiveBroadcast?.view) === "3d";
	}
	// A game on the league's clock, too quick to be played out in 3D: its
	// biggest plays instead, each as the clock gets to it (see
	// court3d/clockReel.ts) - and on to the end of it, once it is over. The
	// 2D court steps through it till the 3D one is up and on the moment the
	// clock is at, and takes the page along with it from there.
	const onClockRef = useRef(false);
	if (isFollower && mpLiveBroadcast?.gid === shownGid) {
		onClockRef.current = mpLiveBroadcast?.view === CLOCK_REEL_VIEW;
	}
	const onClock =
		__SPORT === "basketball" &&
		(isFollower || followEnded) &&
		onClockRef.current;
	// (Several of them up at once on a phone: on the 2D court till all are
	// there to be read back.)
	const flatTillBuilt = !useBuiltAhead(
		!!allLive,
		props.events,
		props.initialBoxScore,
		sides?.gids,
	);
	const setSidesUp = sides?.setUp;
	useEffect(() => {
		if (setSidesUp && !flatTillBuilt) {
			setSidesUp(true);
			return () => {
				setSidesUp(false);
			};
		}
	}, [flatTillBuilt, setSidesUp]);
	const clock = useMemo(
		() =>
			onClock && !court3dLost && !flatTillBuilt && props.initialBoxScore
				? clockGame(props.initialBoxScore)
				: undefined,
		[onClock, court3dLost, flatTillBuilt, props.initialBoxScore],
	);
	const [clockUp, setClockUp] = useState(false);
	// Where it has got to there - which is nothing to this page while its own
	// 3D court plays it by the league's clock (useLiveBroadcast.ts).
	const followAt = useLiveBroadcastAt(isFollower && !(clock && clockUp));
	const covered = usePictureOver();
	// (And one with the time for all of it: at the speed it is to go at, not
	// this device's own.)
	const clockRate =
		isFollower && props.initialBoxScore?.onClock
			? parseCourt3DSpeed(props.initialBoxScore.onClock.speed3d)
			: undefined;
	// (The 3D picture there, and what is shown.)
	const has3d =
		!!clock ||
		((__SPORT === "basketball" || __SPORT === "football") &&
			!court3dLost &&
			!flatTillBuilt &&
			(isFollower
				? parseLiveGameView(mpLiveBroadcast?.view) === "3d"
				: followEnded && followView3dRef.current !== undefined
					? followView3dRef.current
					: ownView === "3d"));
	const court3d = has3d && (!clock || clockUp);
	court3dRef.current = court3d;
	// Its page up, its game still to come (being simmed, or on its way here):
	// what the 3D court will be staged by made ready for it meanwhile (see
	// stageCourt.ts gameComing).
	const coming =
		__SPORT === "basketball" && court3d && props.events === undefined;
	useEffect(() => {
		if (!coming) {
			return;
		}
		const over: (() => void)[] = [];
		let gone = false;
		import("./court3d/stageCourt.ts").then(
			({ gameComing }) => {
				if (!gone) {
					over.push(gameComing());
				}
			},
			() => undefined,
		);
		// (The court itself, to be there as the game is.)
		import("./court3d/Court3D.tsx").then(
			({ court3DComing }) => {
				if (!gone) {
					over.push(court3DComing());
				}
			},
			() => undefined,
		);
		return () => {
			gone = true;
			for (const f of over) {
				f();
			}
		};
	}, [coming]);
	// Which of the two teams in the box score is this device's, if either.
	const mineIndex: number = Array.isArray(boxScore.current?.teams)
		? boxScore.current.teams.findIndex((t: any) => t?.tid === userTid)
		: -1;
	const keyPlays3d = useMemo(
		() => ({
			settings: keyPlays,
			mine:
				mineIndex === 0 || mineIndex === 1 ? (mineIndex as 0 | 1) : undefined,
		}),
		[keyPlays, mineIndex],
	);
	// A game on its teams' own broadcasts (see LocalBroadcasts): whose this
	// device watches it on, picked under the gear (see broadcastPicks.ts).
	const [, setBugPicks] = useState(0);
	const broadcast = broadcastOf(boxScore.current);
	const pickedBug = broadcast?.scoreBug;
	const broadcastPick: BroadcastPick | undefined = broadcast
		? {
				// (Visitors first, as the bug has them.)
				teams: [...broadcast.bugs].reverse().map(({ tid }) => {
					const t = boxScore.current.teams?.find((bt: any) => bt?.tid === tid);
					return {
						tid,
						abbrev: t?.abbrev ?? "",
						name: t ? `${t.region} ${t.name}` : "",
					};
				}),
				tid: broadcast.tid,
				onChange: (tid) => {
					pickBroadcast(broadcast.gid, tid);
					setBugPicks((n) => n + 1);
				},
			}
		: undefined;
	// Whom the 3D camera can follow (see WatchMenu): each side's men,
	// visitors first - any not out hurt, or who has played.
	const followable: FollowTeam[] | undefined =
		__SPORT === "basketball" && boxScore.current?.teams?.length === 2
			? [boxScore.current.teams[1], boxScore.current.teams[0]].map(
					(t: any) => ({
						abbrev: t?.abbrev ?? "",
						players: ((t?.players ?? []) as any[])
							.filter(
								(pl) =>
									typeof pl?.pid === "number" &&
									(!(pl.injury?.gamesRemaining > 0) || pl.min > 0),
							)
							.map((pl) => ({ pid: pl.pid as number, name: String(pl.name) })),
					}),
				)
			: undefined;
	const followerRef = useRef(isFollower);
	followerRef.current = isFollower;
	// Following in 3D a device that says where its court is: this one plays
	// the game along with it (see court3d/follow.ts) - at its speed, through
	// its key plays - asking for its own lines rather than being stepped.
	// (The game being broadcast, not a previous one still on screen. A 3D
	// field there on a build from before its field said where it was - and
	// what it staged - sent nothing of it, so is stepped.)
	const sync3d =
		(__SPORT === "basketball" ||
			(__SPORT === "football" && followAt.sync?.fp !== undefined)) &&
		isFollower &&
		court3d &&
		mpLiveBroadcast?.gid === props.initialBoxScore?.gid
			? followAt.sync
			: undefined;
	const followCursor = followAt.cursor;
	const followPaused = !!mpLiveBroadcast?.paused;
	const followRecv = followAt.recvAt;
	// The game the 3D court found it can't play along with (the other court
	// staged it differently - see Court3D's onLost): stepped line by line.
	const [alongLostGid, setAlongLostGid] = useState<number | undefined>();
	const alongLost =
		alongLostGid !== undefined && alongLostGid === props.initialBoxScore?.gid;
	// Not until the court has the game staged, though. Staging takes a phone
	// the better part of a minute, and playing along, the court is what asks
	// for each line - so a page that joined while it staged sat on 0-0 the
	// whole time, the game going on without it, then cut to wherever the
	// game had got to. Stepped line by line meanwhile, the score, the plays
	// and the box score keep up with the game; the court takes over playing
	// along the moment it can.
	const [stagedGid, setStagedGid] = useState<number | undefined>();
	const courtStaged =
		__SPORT !== "basketball" ||
		(stagedGid !== undefined && stagedGid === props.initialBoxScore?.gid);
	const along = useMemo(
		(): FollowReport | undefined =>
			sync3d && followRecv !== undefined && !alongLost && courtStaged
				? {
						t: sync3d.t,
						w: sync3d.w,
						rp: sync3d.rp,
						cursor: followCursor,
						paused: followPaused,
						at: sync3d.at,
						recv: followRecv,
						...(sync3d.fp === undefined ? {} : { fp: sync3d.fp }),
					}
				: undefined,
		[sync3d, followCursor, followPaused, followRecv, alongLost, courtStaged],
	);
	const playAlong = !!along || (!!clock && clockUp);
	const playAlongRef = useRef(playAlong);
	playAlongRef.current = playAlong;
	// (At once, not with the next render: its first ask of the page comes
	// right behind it.)
	const onClockUp = useCallback((up: boolean) => {
		playAlongRef.current = up;
		setClockUp(up);
	}, []);
	// WATCHED BY THE LEAGUE'S CLOCK, the game stands on this screen where its
	// picture has it: in the header's live scores too (see liveShown.ts).
	const clockTime = useRef<{ q: string; clock: string } | undefined>(undefined);
	const clockShown = !!clock && clockUp && !covered;
	const tellLiveShown = useCallback(() => {
		const { teams } = boxScore.current;
		if (shownGid !== undefined) {
			showLive(
				shownGid,
				clockShown && clockTime.current && teams
					? { pts: livePts(teams), ...clockTime.current }
					: undefined,
			);
		}
	}, [clockShown, shownGid]);
	// (Each line of the play-by-play is a render: the score with it.)
	useEffect(() => {
		tellLiveShown();
	}, [tellLiveShown, playIndex]);
	useEffect(
		() => () => {
			if (shownGid !== undefined) {
				showLive(shownGid, undefined);
			}
		},
		[shownGid],
	);
	const onClockTime = useCallback(
		(q: string, time: string) => {
			clockTime.current = { q, clock: time };
			tellLiveShown();
		},
		[tellLiveShown],
	);
	const alongKeys = sync3d?.keys ?? "";
	const alongMine = sync3d?.mine;
	// (Or the condensed game: see court3d/condensed.ts.)
	const alongCondensed = isCondensedKeys(alongKeys);
	const alongKeyPlays = useMemo(() => {
		if (!alongKeys || isCondensedKeys(alongKeys)) {
			return undefined;
		}
		try {
			return {
				settings: parseKeyPlays(JSON.parse(alongKeys)),
				mine:
					alongMine === 0 || alongMine === 1 ? (alongMine as 0 | 1) : undefined,
			};
		} catch {
			return undefined;
		}
	}, [alongKeys, alongMine]);
	// On the device in charge of simming: what its court says, for them.
	const court3dReport = useRef<Shown | undefined>(undefined);
	const rate3dRef = useRef(rate3d);
	rate3dRef.current = rate3d;
	const keyPlays3dRef = useRef(keyPlays3d);
	keyPlays3dRef.current = keyPlays3d;
	const condensedOnRef = useRef(condensedOn);
	condensedOnRef.current = condensedOn;
	// The broadcast this page is actually rendering, so unmounting can report
	// that this device walked out of it. Undefined on the broadcaster, on a
	// replay, and in the brief recovery window where the page still holds the
	// previous game - none of those are a viewer leaving.
	const leaveBroadcastGid =
		isFollower &&
		!boxScore.current.replay &&
		props.initialBoxScore?.gid !== undefined &&
		props.initialBoxScore.gid === mpLiveBroadcast?.gid
			? props.initialBoxScore.gid
			: undefined;
	const leaveBroadcastGidRef = useRef(leaveBroadcastGid);
	leaveBroadcastGidRef.current = leaveBroadcastGid;
	// Held while the game plays here (see holdReloads, below).
	const releaseReloads = useRef<(() => void) | undefined>(undefined);
	// Number of events we started with, so cursor = initial - remaining tells us
	// how far the simmer (or we) have played.
	const initialEventCount = useRef(0);

	const isReplay = !!boxScore.current.replay;
	const navigateWarning = getNavigateWarning(
		boxScore.current.exhibition,
		isReplay,
	);
	// Watching a league mate's game (or done following one): leaving loses
	// nothing - it is theirs, played on their screen - so no warning. Only
	// your own live sim warns.
	const watchingMate = isFollower || followedGid !== undefined;

	const { setDirty } = useBlocker({
		message: navigateWarning,
		// A saved replay can be re-watched anytime, so don't block navigation.
		//
		// AND NOT UNTIL THERE IS SOMETHING TO LOSE. This page is navigated to
		// before the sim runs, so it opens holding nothing - and if the sim then
		// declines (an auto-play day took the lock, the game was already played),
		// nothing ever arrives. Arming the blocker on mount turned that into a
		// trap: "Loading..." forever, and a warning about losing play-by-play
		// results that do not exist standing between the user and any way out.
		initialDirty: !isReplay && !watchingMate && props.events !== undefined,
	});

	// Arm it the moment the playback does arrive - `initialDirty` is only read
	// once, and the events usually land after the first render. (A page that
	// turns out to be following - marked a moment after it opens - lets go.)
	useEffect(() => {
		if (watchingMate) {
			setDirty(false);
		} else if (!isReplay && props.events !== undefined) {
			setDirty(true);
		}
	}, [isReplay, props.events, setDirty, watchingMate]);

	// Make sure to call setPlayIndex after calling this! Can't be done inside because React is not always smart enough to batch renders
	const processToNextPause = useCallback(
		function processToNextPauseInner(force?: boolean): number {
			if (
				!componentIsMounted.current ||
				(pausedRef.current && !force) ||
				!events.current ||
				boxScore.current.gameOver
			) {
				return 0;
			}

			const startSeconds = getSeconds(boxScore.current.time);

			const shootout = !!boxScore.current.shootout;
			const ptsKey = shootout ? "sPts" : "pts";
			if (!Array.isArray(boxScore.current.teams)) {
				console.error("[live-game-debug] missing boxScore teams", {
					boxScore: boxScore.current,
					boxScoreKeys:
						boxScore.current && typeof boxScore.current === "object"
							? Object.keys(boxScore.current)
							: undefined,
					eventCount: events.current.length,
					nextEvent: events.current[0],
					playIndex,
					isFollower: followerRef.current,
					mpLiveBroadcast,
				});
				return 0;
			}

			// DEVELOP THE POSSESSION before its first SHOT, over display-only beats
			// that consume no event, print no play-by-play line and move no cursor:
			// the ball is brought up and the five settle into their set (a fast break
			// or a half-court set, decided by peeking at the shot that's coming), and
			// then - on a possession the sim actually spent time on - it is swung
			// around while the offense moves off it (pushSwingScene). Without this
			// the court teleports everyone end-to-end and fires at once.
			//
			// HOW MANY beats comes from the game clock the possession burned, which
			// the sim reports on every event: a quick hitter gets one, an ordinary
			// possession two, a grind three, a putback none (see possessionBeats).
			// They SHARE one budget (setupBeatMs), so swinging the ball twice costs
			// barely more than bringing it up once.
			//
			// Real-time auto-play ONLY (never fast-forward, rewind, or a multiplayer
			// follower - `!force` gates that), where an extra display beat is
			// harmless. The 3D court stages its own.
			if (__SPORT === "basketball" && !force && !court3dRef.current) {
				const next = events.current[0];
				const nextAction =
					next && typeof next.type === "string"
						? courtActionFromEventType(next.type)
						: undefined;
				if (
					nextAction &&
					nextAction.kind === "attempt" &&
					typeof next.t === "number"
				) {
					// Box-score display order swaps the raw team index (see displayT).
					const offenseT: 0 | 1 = next.t === 0 ? 1 : 0;
					const bc = breakContext.current;
					const transition =
						!!bc &&
						bc.t === offenseT &&
						(!bc.requireRim || nextAction.zone === "atRim");
					// The clock the sim burned getting to this shot. A period boundary
					// makes the clock jump back up, so a negative (or absurd) gap means
					// "no idea", not "no time".
					const prevClock = lastEventClock.current;
					const elapsed =
						typeof next.clock === "number" && prevClock !== undefined
							? prevClock - next.clock
							: undefined;
					const gap =
						elapsed !== undefined && elapsed >= 0 && elapsed <= 30
							? elapsed
							: undefined;

					// The beats consume no event, so the cursor does not move while they
					// play - which is exactly what marks a shot as already developed.
					// Without that mark the exhausted possession would open a fresh set
					// of beats on the very next tick, forever.
					const cursor = initialEventCount.current - events.current.length;
					const beats = possessionBeats(gap, transition);
					const ms = setupBeatMs(
						speedToMs(speedRef.current),
						gap,
						Math.max(1, beats),
					);
					if (setupCursor.current !== cursor) {
						setupCursor.current = cursor;
						setupBeatsLeft.current = Math.max(0, beats - 1);
						if (beats > 0) {
							// Opening this possession. An offensive rebound keeps the ball
							// at the same end, so it is not brought up the floor again.
							const sameEnd = possessionOffenseT.current === offenseT;
							possessionOffenseT.current = offenseT;
							motionPhase.current = 0;
							pushSetupScene(offenseT, transition, sameEnd, ms);
							scheduleNextBeat(ms);
							return 0;
						}
					} else if (setupBeatsLeft.current > 0) {
						// Still owed beats: swing the ball and move the offense on.
						setupBeatsLeft.current -= 1;
						pushSwingScene(offenseT, motionPhase.current + 1, ms);
						scheduleNextBeat(ms);
						return 0;
					}
				}
			}
			setupBeatsLeft.current = 0;

			// Save here since it is mutated in processLiveGameEvents
			const prevOuts = sportState.current?.outs;
			const prevPts =
				boxScore.current.teams[0][ptsKey] + boxScore.current.teams[1][ptsKey];

			const output = processLiveGameEvents({
				boxScore: boxScore.current,
				events: events.current,
				overtimes: overtimes.current,
				quarters: quarters.current,
				sportState: sportState.current,
			});
			const text = output.text;
			if (__SPORT === "basketball") {
				const now = boxScore.current.teams[0].ptsQtrs?.length ?? 0;
				// (The 2D court with the baskets switched after halftime.)
				setEndsSwitched(
					secondHalfPeriod(now, boxScore.current.numPeriods ?? 4),
				);
				if (now > periodSeen.current) {
					if (periodSeen.current > 0) {
						periodEnds.current.push(linesOf(boxScore.current));
					}
					periodSeen.current = now;
				}
			}
			const currentPts =
				boxScore.current.teams[0][ptsKey] + boxScore.current.teams[1][ptsKey];
			const scoreDiff = currentPts - prevPts;

			if (__SPORT === "basketball") {
				handleCourtEvent((output as any).event, text, scoreDiff);
				// Bank the clock this play happened at: the gap to the next shot is
				// the possession, and the possession is what the beats above are
				// paced to.
				const shown = (output as any).event;
				if (shown && typeof shown.clock === "number") {
					lastEventClock.current = shown.clock;
				}
			}

			overtimes.current = output.overtimes;
			quarters.current = output.quarters;
			possessionChange.current = output.possessionChange;
			sportState.current = output.sportState;

			// Bank this play as a rewind checkpoint (cursor = events consumed so far).
			if (events.current) {
				playHistory.current.push({
					cursor: initialEventCount.current - events.current.length,
					q: String(boxScore.current.quarterShort ?? ""),
					clock: getSeconds(boxScore.current.time),
				});
			}

			if (text !== undefined) {
				let outs;
				if (__SPORT === "baseball" && output.sportState.outs > prevOuts) {
					outs = output.sportState.outs;
				}

				// For baseball, always show logo of the batting team, since t is not always sent in output (or maybe never sent)
				const t = __SPORT === "baseball" ? sportState.current.o : output.t;

				let score;
				let scoreType;
				if (scoreDiff !== 0) {
					// Swap team for safety
					const scoreT =
						__SPORT === "football" &&
						sportState.current.plays.at(-1)?.scoreInfo?.type === "SF"
							? t === 0
								? 1
								: 0
							: t;

					score =
						scoreT !== undefined ? (
							<>
								{TEAM_NUMS_DISPLAY_ORDER.map((t2, i) => (
									<Fragment key={t2}>
										{i > 0 ? "-" : null}
										{t2 === scoreT ? (
											<b>{boxScore.current.teams[t2][ptsKey]}</b>
										) : (
											<span className="text-body-secondary">
												{boxScore.current.teams[t2][ptsKey]}
											</span>
										)}
									</Fragment>
								))}
							</>
						) : undefined;

					if (__SPORT === "football") {
						// If no score type, then it must be a penalty overturning a score
						scoreType =
							sportState.current.plays.at(-1)?.scoreInfo?.long ??
							"Penalty overturned score";
					}
				}

				if (__SPORT === "football") {
					// Built here rather than beside the court's call because a football
					// scene wants the state AFTER the play (the new line of scrimmage,
					// the down, the drive) and the running score line, and both are
					// only settled at this point.
					handleFieldEvent(
						(output as any).event,
						text,
						score,
						output.sportState,
					);
				}

				let time;
				// Baseball has no time, football it's displayed with down/distance before play. In both cases, skip showing time for individual entries.
				if (
					bySport({
						baseball: false,
						basketball: true,
						football: false,
						hockey: true,
					})
				) {
					if (shootout && t !== undefined) {
						time = `Attempt ${boxScore.current.teams[t].sAtt}`;
					} else if (
						__SPORT === "basketball" &&
						boxScore.current.elamTarget !== undefined
					) {
						time = `Target: ${boxScore.current.elamTarget}`;
					} else {
						time = boxScore.current.time;
					}
				}

				playByPlayEntries.current.unshift({
					key: playByPlayEntries.current.length,
					score,
					scoreDiff,
					scoreType,
					outs,
					text,
					textOnly: output.textOnly,
					t,
					time,
					// For the gamecast's rows (see gamecast/playFeed.ts).
					type: (output as any).event?.type,
					pid:
						typeof (output as any).event?.pid === "number"
							? (output as any).event.pid
							: (output as any).event?.pids?.[0],
					period: boxScore.current.teams[0].ptsQtrs?.length,
					pts: [
						boxScore.current.teams[0][ptsKey],
						boxScore.current.teams[1][ptsKey],
					],
					scored: scoreDiff > 0 ? scoreDiff : undefined,
					finish:
						__SPORT === "basketball" && (output as any).event
							? finishOf(
									(output as any).event,
									boxScore.current.gid,
									local.getState().gender,
								)
							: undefined,
					cursor: initialEventCount.current - (events.current?.length ?? 0),
					event: (output as any).event,
				});
			}

			if (events.current && events.current.length > 0) {
				// A follower never self-schedules: its playback is stepped only by the
				// simmer's cursor (see the follower effect below), so it can't run ahead.
				if (!pausedRef.current && !followerRef.current && !court3dRef.current) {
					clearPlaybackTimeout();
					playbackTimeoutId.current = window.setTimeout(() => {
						processToNextPauseInner();
						setPlayIndex((prev) => prev + 1);
					}, speedToMs(speedRef.current));
				}
			} else {
				liveGameOver(boxScore.current, props.otl);
				if (!boxScore.current.exhibition) {
					for (const t of boxScore.current.teams) {
						if (
							props.confetti &&
							boxScore.current.playoffs &&
							t.playoffs &&
							boxScore.current.won.tid === t.tid
						) {
							setConfetti({
								display: true,
								colors: t.colors,
							});
						}
					}
				}

				// Clearing dirty is what "the game is over" means - it releases the
				// navigation block (the silent follower trap included), same as a
				// normal live sim. So a viewer is trapped only while the game is live.
				if (!boxScore.current.exhibition) {
					setDirty(false);
				}
				// (And the page may be loaded again now, if it was asked to be.)
				releaseReloads.current?.();
				releaseReloads.current = undefined;
				onLiveSimOver(boxScore.current.gid, true);
			}

			const endSeconds = getSeconds(boxScore.current.time);

			// This is negative when rolling over to a new quarter
			const elapsedSeconds = startSeconds - endSeconds;
			return elapsedSeconds;
		},
		[clearPlaybackTimeout, props.confetti, props.otl, setDirty],
	);

	useEffect(() => {
		componentIsMounted.current = true;

		return () => {
			componentIsMounted.current = false;
			clearPlaybackTimeout();
			// Release the deterministic stream: it is module-global, and anything
			// else that invents court positions (the team court editor's preview)
			// wants ordinary randomness.
			clearCourtRng();
			onLiveSimOver(boxScore.current?.gid, false);
			if (leaveBroadcastGidRef.current !== undefined) {
				onLeaveBroadcast(leaveBroadcastGidRef.current);
			}
		};
	}, [clearPlaybackTimeout]);

	const startLiveGame = useCallback(
		(events2: unknown[]) => {
			events.current = events2;
			if (court3dRef.current) {
				// The 3D court asks for the first line once the floor is set.
				return;
			}
			clearPlaybackTimeout();
			playbackTimeoutId.current = window.setTimeout(() => {
				processToNextPause();
				setPlayIndex((prev) => prev + 1);
			}, speedToMs(DEFAULT_SPEED));
		},
		[clearPlaybackTimeout, processToNextPause],
	);

	// Playing: nothing loads the page again under it (see holdReloads). Not
	// while following a league mate's game, which the league's worker steps
	// line by line: without it, it would only stand still.
	useEffect(() => {
		if (!started || isFollower || boxScore.current?.gameOver) {
			return;
		}
		const release = holdReloads();
		releaseReloads.current = release;
		return () => {
			release();
			if (releaseReloads.current === release) {
				releaseReloads.current = undefined;
			}
		};
	}, [started, isFollower]);

	useEffect(() => {
		if (props.events && !started) {
			// Copy, don't alias: playback mutates the box score in place, so props
			// must stay pristine - a remount re-initializes from them, and replaying
			// a game on top of its own already-final box score doubles everything.
			boxScore.current = helpers.deepCopy(props.initialBoxScore);
			initialEventCount.current = props.events.length;
			setStarted(true);
			if (followerRef.current) {
				// Follower: load the events but DON'T start the local timer - the
				// cursor effect below steps playback to match the simmer.
				events.current = props.events.slice();
			} else {
				startLiveGame(props.events.slice());
			}
		}
	}, [props.events, props.initialBoxScore, started, startLiveGame]);

	// The game this view delivered vs the game being broadcast. They differ when
	// the navigation carrying a new broadcast's payload was dropped (this device
	// was already parked on this page), which used to leave the previous game on
	// screen - and its events replaying into the wrong box score.
	const propsGid = props.initialBoxScore?.gid;
	const broadcastGid = isFollower ? mpLiveBroadcast?.gid : undefined;

	// Recovery: while following a broadcast for a DIFFERENT game than the one on
	// screen, keep asking the worker to refresh this view. It serves the cached
	// broadcast payload, and the wrapper below remounts once the data lands.
	useEffect(() => {
		if (broadcastGid === undefined || broadcastGid === propsGid) {
			return;
		}
		const interval = setInterval(() => {
			if (allLive) {
				void allLive.reload();
			} else {
				void realtimeUpdate(
					["mpLiveBroadcast"],
					helpers.leagueUrl(["live_game"]),
				);
			}
		}, 1500);
		return () => {
			clearInterval(interval);
		};
	}, [allLive, broadcastGid, propsGid]);

	// Follower lockstep: whenever the simmer's cursor advances, step our own
	// playback forward to the same position (fast-forwarding through any gap, e.g.
	// when we first join mid-game). Pure catch-up - it never runs ahead of the
	// simmer, so we always show exactly what they've shown.
	const followerCursor = followAt.cursor;
	useEffect(() => {
		// (Playing along, the court asks for its own lines.)
		if (!isFollower || playAlong || !started || !events.current) {
			return;
		}
		// The cursor belongs to the game being broadcast; never let it step
		// playback of a different (previous) game still on screen.
		if (broadcastGid !== undefined && broadcastGid !== propsGid) {
			return;
		}
		let steps = 0;
		while (
			events.current.length > 0 &&
			initialEventCount.current - events.current.length < followerCursor
		) {
			processToNextPause(true);
			steps += 1;
		}
		if (steps > 0) {
			setPlayIndex((prev) => prev + steps);
		}
	}, [
		broadcastGid,
		followerCursor,
		isFollower,
		playAlong,
		propsGid,
		started,
		processToNextPause,
	]);

	// The simmer is done with the game this page was following - left it, or
	// it lapsed - before it was over here: the rest plays on here, at this
	// page's own pace. (It used to jump straight to the final: a viewer who
	// joined late, or whose simmer moved on at 8x, got the ending and the
	// celebration out of nowhere.)
	useEffect(() => {
		if (!followEnded || !started || !events.current?.length) {
			return;
		}
		// (The 3D court asks for its next line itself once it is not stepped;
		// the 2D one has to be started.)
		if (pausedRef.current || court3dRef.current) {
			return;
		}
		processToNextPause();
		setPlayIndex((prev) => prev + 1);
	}, [followEnded, started, processToNextPause]);

	// Meanwhile the worker keeps the score out of the bars - but only while it
	// hears the page is still at it.
	const followEndedGid = followEnded ? shownGid : undefined;
	useEffect(() => {
		if (followEndedGid === undefined) {
			return;
		}
		const ping = () => {
			if (!boxScore.current?.gameOver) {
				toWorker("main", "liveWatchAlive", followEndedGid);
			}
		};
		ping();
		const interval = setInterval(ping, 20_000);
		return () => {
			clearInterval(interval);
		};
	}, [followEndedGid]);

	// Broadcaster heartbeat: report our playback position to the room so followers
	// stay in lockstep, and end the broadcast when we leave the page. Writes only
	// on a real change, plus a slow keep-alive so the follower lease never lapses
	// while we sit paused / on the final box score.
	//
	// In 3D it also says where the court is, and moving on is written at most
	// once a second: whoever follows plays along between (see
	// court3d/follow.ts). A pause, the end, or a change of how it is shown
	// goes at once.
	const lastBroadcastSent = useRef<
		| {
				cursor: number;
				paused: boolean;
				gameOver: boolean;
				w: number;
				how: string;
				at: number;
		  }
		| undefined
	>(undefined);
	useEffect(() => {
		if (!isBroadcaster || !started) {
			return;
		}
		const sendHeartbeat = () => {
			if (!events.current) {
				return;
			}
			const cursor = initialEventCount.current - events.current.length;
			const paused = pausedRef.current;
			const gameOver = !!boxScore.current.gameOver;
			const last = lastBroadcastSent.current;
			const now = Date.now();
			const view = court3dRef.current ? "3d" : "classic";
			const court = court3dReport.current;
			const keyPlays = keyPlays3dRef.current;
			const sync =
				view === "3d"
					? {
							t: court?.t ?? 0,
							w: court?.w ?? 0,
							rp: court?.rp ?? -1,
							...(court?.fp === undefined ? {} : { fp: court.fp }),
							at: now,
							rate: rate3dRef.current,
							keys: keyPlays.settings.on
								? JSON.stringify(keyPlays.settings)
								: condensedOnRef.current
									? CONDENSED_KEYS
									: "",
							mine: keyPlays.mine ?? -1,
						}
					: undefined;
			const w = sync?.w ?? 0;
			const how = sync
				? `${view} ${sync.rate} ${sync.mine} ${sync.keys}`
				: view;
			const changed =
				!last ||
				last.paused !== paused ||
				last.gameOver !== gameOver ||
				last.how !== how ||
				((last.cursor !== cursor || last.w !== w) &&
					now - last.at >= (sync ? 1000 : 400));
			// Re-stamp the lease at least every few seconds even when nothing moved.
			const stale = !last || now - last.at > 4000;
			if (!changed && !stale) {
				return;
			}
			lastBroadcastSent.current = { cursor, paused, gameOver, w, how, at: now };
			// (The score as it stands on this screen, for the league's live
			// scores - the header, the schedules.)
			const teams = boxScore.current.teams;
			const score = teams
				? {
						pts: livePts(teams),
						q: String(boxScore.current.quarterShort ?? ""),
						clock: String(boxScore.current.time ?? ""),
					}
				: undefined;
			void toWorker("main", "updateLiveBroadcast", {
				cursor,
				paused,
				speed: speedRef.current,
				gameOver,
				view,
				sync,
				score,
			});
		};

		const interval = setInterval(sendHeartbeat, 200);
		sendHeartbeat();

		return () => {
			clearInterval(interval);
			lastBroadcastSent.current = undefined;
			// Leaving the live game ends the broadcast, unlocking every follower.
			void toWorker("main", "endLiveBroadcast", undefined);
		};
	}, [isBroadcaster, started]);

	const handleSpeedChange = (event: ChangeEvent<HTMLInputElement>) => {
		const speed = event.target.value;
		setSpeed(speed);
		speedRef.current = Number.parseInt(speed);
	};

	const handlePause = useCallback(() => {
		setPaused(true);
		pausedRef.current = true;
		clearPlaybackTimeout();
	}, [clearPlaybackTimeout]);

	const handlePlay = useCallback(() => {
		setPaused(false);

		// Only restart playback if it was actually paused, otherwise there would be two timers running
		if (pausedRef.current) {
			pausedRef.current = false;
			// The 3D court picks the animation back up and asks for the next
			// line itself.
			if (!court3dRef.current) {
				processToNextPause();
			}
		}

		setPlayIndex((prev) => prev + 1);
	}, [processToNextPause]);

	// The 3D court got to a line's moment: on through its lines to `to` (none
	// said: the next one). It goes on meanwhile, and asks as what is on the
	// screen gets there - so paused just before, this is still up on it. Gone
	// back since to before where it asked from (`from`), it is not. (See
	// court3d/show.ts goesBy.)
	const onCourt3DReady = useCallback(
		(to?: number, from = 0) => {
			if (
				(pausedRef.current && to === undefined) ||
				(followerRef.current && !playAlongRef.current) ||
				!events.current ||
				events.current.length === 0
			) {
				return;
			}
			const cursor = () =>
				initialEventCount.current - (events.current?.length ?? 0);
			if (to === undefined) {
				processToNextPause();
			} else if (cursor() < from) {
				return;
			} else {
				for (let was = -1; was < cursor() && cursor() < to;) {
					was = cursor();
					processToNextPause(true);
				}
			}
			setPlayIndex((prev) => prev + 1);
		},
		[processToNextPause],
	);

	// Playing along, the 3D court found the other one staged this game
	// differently: stepped line by line by the device in charge of simming
	// instead, as with an older build there.
	const lostGid = props.initialBoxScore?.gid;
	const onCourt3DLost = useCallback(() => {
		setAlongLostGid(lostGid);
	}, [lostGid]);

	// The 3D court cannot play this game: on with the 2D court, paced like
	// any other - not left waiting for a court that will never ask for the
	// next line.
	const onCourt3DFail = useCallback(() => {
		if (onClockRef.current) {
			setCourt3dLost(true);
			return;
		}
		if (!court3dRef.current) {
			return;
		}
		court3dRef.current = false;
		setCourt3dLost(true);
		if (
			!pausedRef.current &&
			!followerRef.current &&
			events.current &&
			events.current.length > 0
		) {
			processToNextPause();
			setPlayIndex((prev) => prev + 1);
		}
	}, [processToNextPause]);

	const handleNextPlay = useCallback(() => {
		processToNextPause(true);
		setPlayIndex((prev) => prev + 1);
		setSkips3d((prev) => prev + 1);
	}, [processToNextPause]);

	// Key plays: the 3D court goes on past the plays it leaves out - every one
	// of them still counted, in the box score and the play-by-play - and plays
	// on from there.
	const onCourt3DJump = useCallback(
		(targetCursor: number, from = 0) => {
			onCourt3DReady(Math.min(targetCursor, initialEventCount.current), from);
		},
		[onCourt3DReady],
	);

	// Jump playback to a given cursor (number of events consumed). Going forward
	// just steps ahead; going back resets to the opening box score and re-sims up
	// to the target - the same mechanism the multiplayer follower uses to catch up.
	const seekTo = useCallback(
		(targetCursor: number) => {
			if (
				!componentIsMounted.current ||
				!props.events ||
				props.initialBoxScore === undefined
			) {
				return;
			}
			// Seeking pauses playback at the landing point (like a video scrubber),
			// which also stops the self-scheduling auto-play loop from firing a timer
			// for every step we re-sim, and neutralizes any already-pending tick.
			pausedRef.current = true;
			setPaused(true);

			const target = Math.max(
				0,
				Math.min(Math.round(targetCursor), initialEventCount.current),
			);
			const current = initialEventCount.current - (events.current?.length ?? 0);
			if (target < current) {
				// Rewind: rebuild playback state from the pristine opening, then replay
				// forward to the target below.
				boxScore.current = helpers.deepCopy(props.initialBoxScore);
				events.current = props.events.slice();
				overtimes.current = 0;
				quarters.current = [];
				possessionChange.current = undefined;
				sportState.current = DEFAULT_SPORT_STATE
					? { ...DEFAULT_SPORT_STATE }
					: undefined;
				playByPlayEntries.current = [];
				periodEnds.current = [];
				periodSeen.current = 0;
				setEndsSwitched(false);
				playHistory.current = [];
				courtScene.current = undefined;
				courtSceneCount.current = 0;
				fieldScene.current = undefined;
				fieldSceneCount.current = 0;
				fieldCtx.current = newFieldSceneCtx();
				lastActorPos.current = new Map();
				lastFga.current = undefined;
				breakContext.current = undefined;
				setupBeatsLeft.current = 0;
				setupCursor.current = undefined;
				motionPhase.current = 0;
				possessionOffenseT.current = undefined;
				lastEventClock.current = undefined;
			}
			while (
				events.current &&
				events.current.length > 0 &&
				initialEventCount.current - events.current.length < target
			) {
				processToNextPause(true);
			}
			setPlayIndex((prev) => prev + 1);
		},
		[processToNextPause, props.events, props.initialBoxScore],
	);

	// The rewind menu: back roughly a game-minute, to the start of the current
	// quarter, or to the tip-off. Targets are read from playHistory at click time
	// (all refs), so this list is stable. Only offered when rewinding is possible
	// - see `canRewind` below.
	// REWINDING IS FOR A REWATCH, NOT FOR A GAME THAT IS HAPPENING.
	//
	// A saved game is a recording, so scrubbing back through it is the obvious
	// thing to be able to do. A live sim is not: it is being played in front of
	// you, and offering to take it back reads as though the result were still up
	// for grabs when it is already decided and, in a room, already published to
	// everyone else.
	//
	// This also covers the case that prompted it - simming your own team's game
	// while a league-mate's device is in charge of the schedule. That is a real
	// live sim, not a replay (nothing sets `replay` except an explicit rewatch),
	// and it is neither following a broadcast nor broadcasting one, so it used to
	// fall through to the ordinary live-sim path and keep its rewind menu.
	const canRewind = isReplay && !isFollower && !isBroadcaster;

	const rewindMenuItems = useMemo<FastForward[]>(() => {
		const startOfQuarterCursor = (): number => {
			const hist = playHistory.current;
			if (hist.length === 0) {
				return 0;
			}
			const lastIdx = hist.length - 1;
			const curQ = hist[lastIdx]!.q;
			let firstIdx = lastIdx;
			while (firstIdx > 0 && hist[firstIdx - 1]!.q === curQ) {
				firstIdx -= 1;
			}
			// Already at the quarter's opening play? Then step back a whole quarter.
			if (firstIdx === lastIdx && firstIdx > 0) {
				const prevQ = hist[firstIdx - 1]!.q;
				let pIdx = firstIdx - 1;
				while (pIdx > 0 && hist[pIdx - 1]!.q === prevQ) {
					pIdx -= 1;
				}
				firstIdx = pIdx;
			}
			return hist[firstIdx]!.cursor;
		};
		const backOneMinuteCursor = (): number => {
			const hist = playHistory.current;
			if (hist.length === 0) {
				return 0;
			}
			const cur = hist.at(-1)!;
			let targetIdx = hist.length - 1;
			for (let i = hist.length - 1; i >= 0; i -= 1) {
				if (hist[i]!.q !== cur.q) {
					break; // don't cross a quarter boundary
				}
				targetIdx = i;
				if (hist[i]!.clock >= cur.clock + 60) {
					break;
				}
			}
			return hist[targetIdx]!.cursor;
		};
		return [
			{ label: "Back 1:00", onClick: () => seekTo(backOneMinuteCursor()) },
			{
				label: "Start of quarter",
				onClick: () => seekTo(startOfQuarterCursor()),
			},
			{ label: "Restart game", onClick: () => seekTo(0) },
		];
	}, [seekTo]);

	// A PLAYER'S HIGHLIGHTS (see filterPlayerHighlights): where each clip of
	// them starts - the plays marked clipStart, the first from the top - and
	// a step back to the one before or on to the next, playing on from there.
	const reelStarts = useMemo(() => {
		const evs = props.events as any[] | undefined;
		if (!evs?.some((e) => e?.clipStart === true)) {
			return undefined;
		}
		const out = [0];
		evs.forEach((e, i) => {
			if (e?.clipStart === true && i > 0) {
				out.push(i);
			}
		});
		return out;
	}, [props.events]);
	// (The clip being watched: the last to start at or before the last play
	// shown.)
	const reelAt = (): number => {
		if (!reelStarts) {
			return 0;
		}
		const cur = initialEventCount.current - (events.current?.length ?? 0);
		let k = 0;
		for (let j = 0; j < reelStarts.length; j++) {
			if (reelStarts[j]! <= cur - 1) {
				k = j;
			}
		}
		return k;
	};
	const reelJump = (dir: -1 | 1) => {
		if (!reelStarts) {
			return;
		}
		const k = reelAt();
		const target = dir < 0 ? reelStarts[Math.max(0, k - 1)] : reelStarts[k + 1];
		if (target === undefined) {
			return;
		}
		seekTo(target);
		handlePlay();
	};
	// (Back and on through them, among the picture's controls.)
	const reelSteps = reelStarts
		? {
				back: {
					label: "Previous highlight",
					onClick: () => {
						reelJump(-1);
					},
				},
				next: {
					label: "Next highlight",
					disabled: reelAt() >= reelStarts.length - 1,
					onClick: () => {
						reelJump(1);
					},
				},
				count: `${reelAt() + 1}/${reelStarts.length}`,
			}
		: undefined;

	const fastForwardMenuItems = useMemo(() => {
		// boxScore is still empty before the game loads, and these all assume it has teams
		if (!started) {
			return [];
		}

		// Plays up to `cutoffs` seconds, or until end of quarter
		const playSeconds = (cutoff: number) => {
			let seconds = 0;
			let numPlays = 0;

			// Stop at shootout, unless we're already in a shootout
			const initialShootout = boxScore.current.shootout;

			while (
				seconds < cutoff &&
				!boxScore.current.gameOver &&
				(initialShootout || !boxScore.current.shootout)
			) {
				const elapsedSeconds = processToNextPause(true);
				numPlays += 1;
				if (elapsedSeconds > 0) {
					seconds += elapsedSeconds;
				} else if (elapsedSeconds < 0) {
					// End of quarter, always stop
					break;
				}
			}
			setPlayIndex((prev) => prev + numPlays);
		};

		const playUntilLastTwoMinutes = () => {
			// quarters.current.length can be 0 early in the game
			const initialQuarter = Math.max(1, quarters.current.length);

			const quartersToPlay =
				initialQuarter >= boxScore.current.numPeriods
					? 0
					: boxScore.current.numPeriods - initialQuarter;
			for (let i = 0; i < quartersToPlay; i++) {
				playSeconds(Infinity);
			}

			const currentSeconds = getSeconds(boxScore.current.time);
			const targetSeconds = 125; // 2 minutes plus 5 seconds, cause can't always be exact
			const secoundsToPlay = currentSeconds - targetSeconds;
			if (secoundsToPlay > 0) {
				playSeconds(secoundsToPlay);
			}
		};

		const playUntilElamEnding = () => {
			let numPlays = 0;
			while (
				boxScore.current.elamTarget === undefined &&
				!boxScore.current.gameOver
			) {
				processToNextPause(true);
				numPlays += 1;
			}
			setPlayIndex((prev) => prev + numPlays);
		};

		const playUntilNextScore = () => {
			const initialPts =
				boxScore.current.teams[0].pts + boxScore.current.teams[1].pts;
			let currentPts = initialPts;
			let numPlays = 0;
			while (
				initialPts === currentPts &&
				!boxScore.current.gameOver &&
				!boxScore.current.shootout
			) {
				processToNextPause(true);
				currentPts =
					boxScore.current.teams[0].pts + boxScore.current.teams[1].pts;
				numPlays += 1;
			}
			setPlayIndex((prev) => prev + numPlays);
		};

		const playUntilChangeOfPossession = () => {
			let numPlays = 0;

			// If currently on one, play through it
			if (possessionChange.current) {
				while (possessionChange.current && !boxScore.current.gameOver) {
					processToNextPause(true);
					numPlays += 1;
				}
			}

			// Find next one
			while (!possessionChange.current && !boxScore.current.gameOver) {
				processToNextPause(true);
				numPlays += 1;
			}

			setPlayIndex((prev) => prev + numPlays);
		};

		// elamTarget check is because clock is set to Infinity in Elam ending, so we can't skip ahead minutes
		let skipMinutes =
			__SPORT === "baseball" ||
			boxScore.current.elamTarget !== undefined ||
			boxScore.current.shootout
				? []
				: [
						{
							minutes: 1,
							keyboardShortcut: "o",
						},
						{
							minutes: helpers.bound(
								Math.round(props.quarterLength / 4),
								1,
								Infinity,
							),
							keyboardShortcut: "t",
						},
						{
							minutes: helpers.bound(
								Math.round(props.quarterLength / 2),
								1,
								Infinity,
							),
							keyboardShortcut: "s",
						},
					];

		// Dedupe
		const skipMinutesValues = new Set();
		skipMinutes = skipMinutes.filter(({ minutes }) => {
			if (skipMinutesValues.has(minutes)) {
				return false;
			}

			skipMinutesValues.add(minutes);
			return true;
		});

		const getNumSidesSoFar = () =>
			boxScore.current.teams === undefined
				? 0
				: boxScore.current.teams[0].ptsQtrs.length +
					boxScore.current.teams[1].ptsQtrs.length;

		const menuItems: FastForward[] = [
			...skipMinutes.map(
				({ minutes, keyboardShortcut }) =>
					({
						label: `${minutes} ${helpers.plural("minute", minutes)}`,
						keyboardShortcut,
						onClick: () => {
							playSeconds(60 * minutes);
						},
					}) as FastForward,
			),
			...(__SPORT === "baseball"
				? !boxScore.current.shootout
					? ([
							{
								label: "Next batter",
								keyboardShortcut: "o",
								onClick: () => {
									let numPlays = 0;

									const initialBatter = sportState.current?.batterPid;
									while (!boxScore.current.gameOver) {
										processToNextPause(true);
										numPlays += 1;

										const currentBatter = sportState.current?.batterPid;
										if (
											currentBatter !== undefined &&
											currentBatter >= 0 &&
											initialBatter !== currentBatter
										) {
											break;
										}
									}

									setPlayIndex((prev) => prev + numPlays);
								},
							},
							{
								label: "Next baserunner",
								keyboardShortcut: "t",
								onClick: () => {
									const sportStateBaseball =
										sportState.current as typeof DEFAULT_SPORT_STATE_BASEBALL;
									const initialBases = sportStateBaseball.bases ?? [];
									const initialBaserunners = new Set(
										initialBases.filter((pid) => pid !== undefined),
									);

									const initialHR =
										boxScore.current.teams[0].hr + boxScore.current.teams[1].hr;

									let numPlays = 0;

									while (!boxScore.current.gameOver) {
										processToNextPause(true);
										numPlays += 1;

										// Any new baserunner -> stop
										const baserunners = (sportStateBaseball.bases ?? []).filter(
											(pid) => pid !== undefined,
										);
										if (baserunners.length === 0) {
											// Handle case where it's a new inning and the same guy gets on base
											initialBaserunners.clear();
										}
										if (
											baserunners.some((pid) => !initialBaserunners.has(pid))
										) {
											break;
										}

										// Home run counts as new baserunner
										const currentHR =
											boxScore.current.teams[0].hr +
											boxScore.current.teams[1].hr;
										if (initialHR !== currentHR) {
											break;
										}
									}

									setPlayIndex((prev) => prev + numPlays);
								},
							},
							{
								label: "Side is retired",
								keyboardShortcut: "c",
								onClick: () => {
									let numPlays = 0;

									const numSidesSoFar = getNumSidesSoFar();
									while (
										!boxScore.current.gameOver &&
										!boxScore.current.shootout
									) {
										processToNextPause(true);
										numPlays += 1;

										if (numSidesSoFar !== getNumSidesSoFar()) {
											break;
										}
									}

									setPlayIndex((prev) => prev + numPlays);
								},
							},
							{
								label: "End of inning",
								keyboardShortcut: "q",
								onClick: () => {
									let numPlays = 0;

									const numSidesSoFar = getNumSidesSoFar();
									while (
										!boxScore.current.gameOver &&
										!boxScore.current.shootout
									) {
										processToNextPause(true);
										numPlays += 1;

										const newNum = getNumSidesSoFar();
										if (numSidesSoFar !== newNum && newNum % 2 === 1) {
											break;
										}
									}

									setPlayIndex((prev) => prev + numPlays);
								},
							},
							...(getNumSidesSoFar() <= (boxScore.current.numPeriods - 1) * 2
								? [
										{
											label: `${helpers.ordinal(boxScore.current.numPeriods)} inning`,
											keyboardShortcut: "u",
											onClick: () => {
												let numPlays = 0;

												while (
													getNumSidesSoFar() <=
														(boxScore.current.numPeriods - 1) * 2 &&
													!boxScore.current.gameOver
												) {
													processToNextPause(true);
													numPlays += 1;
												}

												setPlayIndex((prev) => prev + numPlays);
											},
										},
									]
								: []),
						] as FastForward[])
					: ([
							{
								label: "End of shootout",
								keyboardShortcut: "q",
								onClick: () => {
									playSeconds(Infinity);
								},
							},
						] as FastForward[])
				: ([
						{
							label: `End of ${
								boxScore.current.elamTarget !== undefined
									? "game"
									: boxScore.current.shootout
										? "shootout"
										: boxScore.current.overtime
											? "period"
											: getPeriodName(boxScore.current.numPeriods)
							}`,
							keyboardShortcut: "q",
							onClick: () => {
								playSeconds(Infinity);
							},
						},
					] as FastForward[])),
		];

		if (
			!boxScore.current.elam &&
			!boxScore.current.shootout &&
			__SPORT !== "baseball"
		) {
			menuItems.push({
				label: "Last 2 minutes",
				keyboardShortcut: "u",
				onClick: () => {
					playUntilLastTwoMinutes();
				},
			});
		}

		if (
			bySport({
				baseball: false,
				basketball: false,
				football: true,
				hockey: false,
			}) &&
			!boxScore.current.shootout
		) {
			menuItems.push({
				label: "Change of possession",
				keyboardShortcut: "c",
				onClick: () => {
					playUntilChangeOfPossession();
				},
			});
		}

		if (
			bySport({
				baseball: true,
				basketball: false,
				football: true,
				hockey: true,
			}) &&
			!boxScore.current.shootout
		) {
			menuItems.push({
				label: `Next ${bySport({
					hockey: "goal",
					default: "score",
				})}`,
				keyboardShortcut: "g",
				onClick: () => {
					playUntilNextScore();
				},
			});
		}

		if (
			boxScore.current.elam &&
			!boxScore.current.elamOvertime &&
			boxScore.current.elamTarget === undefined
		) {
			menuItems.push({
				label: "Elam Ending",
				keyboardShortcut: "u",
				onClick: () => {
					playUntilElamEnding();
				},
			});
		}

		return menuItems;
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [
		boxScore.current.elam,
		boxScore.current.elamTarget,
		boxScore.current.overtime,
		boxScore.current.shootout,
		quarters.current.length,
		processToNextPause,
		props.quarterLength,
		started,
	]);

	const shotsGid = boxScore.current.gid;
	const onShots = useCallback(
		(spots: ShotSpot[]) => {
			// (The sim's, where it picked them: nothing to keep.)
			if (simShots) {
				return;
			}
			setShots(spots);
			// (Not on a court following another device's: that one keeps them.)
			if (!isFollower && spots.length > 0) {
				// (A game watched again keeps them on this device only: a
				// replay uploads nothing - see saveReplayShots.)
				toWorker("main", "saveReplayShots", {
					gid: shotsGid,
					shots: packShots(spots),
					replay: isReplay,
				}).catch(() => {});
			}
		},
		[isFollower, shotsGid, isReplay, simShots],
	);

	// A replay opened at a play (tapped on its box score - see GameRecap):
	// on to just before it, and playing from there.
	const startAt: number | undefined = (props as any).startAt;
	const startedAt = useRef(false);
	useEffect(() => {
		if (startAt === undefined || startedAt.current || !isReplay) {
			return;
		}
		startedAt.current = true;
		seekTo(startAt);
		handlePlay();
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [startAt, isReplay]);

	const scrollTop = useRef<HTMLDivElement>(null);

	const [showWarning, setShowWarning] = useLocalStorageState(
		"showLiveSimWarning",
		{
			defaultValue: true,
		},
	);

	const [liveGameStickyDiv, setLiveGameStickyDiv] =
		useState<HTMLElement | null>(null);
	const isStuck = useIsStuck(liveGameStickyDiv);

	// The tabbed layout (see gamecast/Gamecast.tsx): basketball, on a device
	// that has turned it on - here at the foot of the page, or in Global
	// Settings. With the plays right under the picture, the picture carries
	// no caption.
	// (The refreshed look has its own: see LiveGamecast.)
	const gamecast =
		__SPORT === "basketball" && (gamecastLayout || refreshedLook);

	const flatCourt = () => (
		<LiveCourt
			scene={courtScene.current}
			teams={displayTeams(boxScore.current.teams)}
			finals={!!boxScore.current.finals}
			season={boxScore.current.season}
			sceneMs={speedToMs(speedRef.current)}
		/>
	);
	const courtNode =
		boxScore.current.gid >= 0 ? (
			<>
				{__SPORT === "football" && !court3d ? (
					<div>
						<LiveField
							scene={fieldScene.current}
							teams={displayTeams(boxScore.current.teams)}
							season={boxScore.current.season}
							sceneMs={speedToMs(speedRef.current)}
							neutralSite={boxScore.current.neutralSite}
						/>
					</div>
				) : null}
				{has3d ? (
					<Suspense
						fallback={
							<div
								className="mb-3"
								style={{
									aspectRatio: "384 / 216",
									background: "#07060a",
									borderRadius: 6,
								}}
							/>
						}
					>
						{__SPORT === "football" ? (
							<Field3D
								events={props.events}
								cursor={
									initialEventCount.current - (events.current?.length ?? 0)
								}
								boxScore={boxScore.current}
								caption={
									gamecast ? undefined : playByPlayEntries.current[0]?.text
								}
								captionT={
									gamecast ? undefined : playByPlayEntries.current[0]?.t
								}
								paused={paused}
								rate={sync3d && sync3d.rate > 0 ? sync3d.rate : rate3d}
								follower={isFollower && !along}
								along={along}
								report={court3dReport}
								skips={skips3d}
								keyPlays={
									sync3d ? alongKeyPlays : isFollower ? undefined : keyPlays3d
								}
								onReady={onCourt3DReady}
								onJump={onCourt3DJump}
								onFail={onCourt3DFail}
								onLost={onCourt3DLost}
							/>
						) : clock ? (
							<div className={`position-relative ${roomUnderPicture(false)}`}>
								<Court3D
									flush
									events={props.events}
									cursor={
										initialEventCount.current - (events.current?.length ?? 0)
									}
									boxScore={boxScore.current}
									scoreBug={pickedBug}
									caption={
										gamecast ? undefined : playByPlayEntries.current[0]?.text
									}
									captionT={
										gamecast ? undefined : playByPlayEntries.current[0]?.t
									}
									paused={false}
									rate={clock.speed}
									follower={false}
									clock={clock}
									held={covered}
									quiet={covered}
									onLive={onClockUp}
									onTime={onClockTime}
									onReady={onCourt3DReady}
									onJump={onCourt3DJump}
									onFail={onCourt3DFail}
									onShots={onShots}
								/>
								{clockUp ? null : (
									<div
										className="position-absolute top-0 bottom-0 start-0 end-0 z-1 d-flex align-items-center rounded"
										style={{ background: "#040406" }}
									>
										<div className="w-100">{flatCourt()}</div>
									</div>
								)}
							</div>
						) : (
							<Court3D
								events={props.events}
								cursor={
									initialEventCount.current - (events.current?.length ?? 0)
								}
								boxScore={boxScore.current}
								scoreBug={pickedBug}
								caption={
									gamecast ? undefined : playByPlayEntries.current[0]?.text
								}
								captionT={
									gamecast ? undefined : playByPlayEntries.current[0]?.t
								}
								paused={paused}
								rate={
									sync3d && sync3d.rate > 0
										? sync3d.rate
										: (clockRate ?? rate3d)
								}
								follower={isFollower && !along}
								along={along}
								report={court3dReport}
								skips={skips3d}
								keyPlays={
									sync3d ? alongKeyPlays : isFollower ? undefined : keyPlays3d
								}
								condensed={
									sync3d ? alongCondensed : isFollower ? false : condensedOn
								}
								onReady={onCourt3DReady}
								onJump={onCourt3DJump}
								onFail={onCourt3DFail}
								onLost={onCourt3DLost}
								replayAsk={replayAsk}
								onShots={onShots}
								onStaged={setStagedGid}
							/>
						)}
					</Suspense>
				) : null}
				{__SPORT === "basketball" && !has3d ? <div>{flatCourt()}</div> : null}
				<Watchers
					className="watchers-over"
					gid={onScreenGid}
					max={6}
					size={18}
				/>
			</>
		) : null;

	// The 3D game's settings under the gear (see WatchMenu): how to watch
	// it, how fast, the camera, whose broadcast.
	const watchProps: WatchMenuProps = {
		keyPlays,
		onKeyPlays: setKeyPlaysState,
		...(__SPORT === "basketball"
			? { condensed: condensedOn, onCondensed }
			: {}),
		broadcast: broadcastPick,
		followable,
		label: keyPlays.on ? (
			<span className="small me-1">{keyPlays.minutes}m</span>
		) : null,
	};

	// THE 3D PICTURE'S CONTROLS, the ones every 3D picture has (see
	// CourtControls): a game's - back through it, play or pause, its next
	// play, on through it - or a player's highlights: back and on a
	// highlight at a time. (`shortcuts`: the keyboard's, on one of them.)
	const courtControls = (shortcuts: boolean) => (
		<CourtControls
			paused={paused}
			onPlay={handlePlay}
			onPause={handlePause}
			disabled={!reelSteps && boxScore.current.gameOver}
			shortcuts={shortcuts}
			{...(reelSteps ?? {
				rewinds: canRewind ? rewindMenuItems : undefined,
				next: {
					label: "Show next play",
					disabled: !paused,
					onClick: handleNextPlay,
				},
				fastForwards: fastForwardMenuItems,
			})}
			menu={reelSteps ? { followable } : watchProps}
		/>
	);

	// The 2D picture's: how fast, on a slider.
	const speedSlider = (
		<input
			type="range"
			className="form-range flex-grow-1"
			min="1"
			max="33"
			step="1"
			value={speed}
			onChange={handleSpeedChange}
			title="Speed"
		/>
	);

	// Each team's box score by the quarter, the one going on too (the refreshed
	// look: picked by each team's name - see PeriodPicker).
	const boxPeriods: BoxPeriods | undefined =
		refreshedLook && __SPORT === "basketball" && periodEnds.current.length > 0
			? {
					labels: [...periodEnds.current, undefined].map(
						(_, k) =>
							periodLabel(
								k + 1,
								boxScore.current.numPeriods ?? 4,
								helpers.ordinal,
							) ?? "",
					),
					boxOf: (k) =>
						periodBoxScore(
							boxScore.current,
							[...periodEnds.current, linesOf(boxScore.current)],
							k,
						),
				}
			: undefined;

	// The box score of the quarter picked (or the whole game so far).
	const shownBoxScore =
		boxPeriod === "all" || boxPeriod > periodEnds.current.length
			? boxScore.current
			: periodBoxScore(
					boxScore.current,
					[...periodEnds.current, linesOf(boxScore.current)],
					boxPeriod,
				);

	const matchupLine = hasMatchupLine(boxScore.current);

	// Leaving a league-mate's game. Leaving unmounts this page, which fires
	// onLiveSimOver and releases the spoiler hold - so results appear
	// immediately, which is the deliberate trade for being able to go and do
	// something else. The header pill is the way back in while the game is
	// still running.
	//
	// setDirty first: this button IS the confirmation, and the blocker's
	// warning ("play-by-play results will not be available") is not even true
	// for a viewer, who can rejoin. Every OTHER way off the page still asks.
	// (On today's page, that's under the picture.)
	const leaveButton =
		isFollower && !allLive ? (
			<button
				className={
					gamecast ? "btn btn-sm btn-light-bordered" : "btn btn-sm btn-light"
				}
				type="button"
				title="Stop watching"
				onClick={() => {
					setDirty(false);
					void realtimeUpdate([], helpers.leagueUrl(["daily_schedule"]));
				}}
			>
				Leave
			</button>
		) : null;

	const pictureControls = !has3d ? (
		locked ? (
			leaveButton
		) : (
			<div className="d-flex align-items-center gap-1">
				<PlayPauseNext
					disabled={boxScore.current.gameOver}
					fastForwardAlignRight
					fastForwards={fastForwardMenuItems}
					rewinds={canRewind ? rewindMenuItems : undefined}
					onPlay={handlePlay}
					onPause={handlePause}
					onNext={handleNextPlay}
					paused={paused}
					titlePlay="Resume Simulation"
					titlePause="Pause Simulation"
					titleNext="Show Next Play"
				/>
				{speedSlider}
			</div>
		)
	) : locked ? (
		// (A league-mate's game: theirs to play, and at their
		// speed - the sound and the camera this device's.)
		<CourtControls lead={leaveButton} menu={{ fixedSpeed: true, followable }} />
	) : (
		courtControls(true)
	);

	// On today's page: the picture alone.
	if (allLive) {
		return (
			<>
				{confetti.display ? <Confetti colors={confetti.colors} /> : null}
				<CourtFrame
					court={courtNode}
					controls={pictureControls}
					paused={paused}
					fullSize
					startBig={allLive.big.current}
					onBig={(big) => {
						allLive.big.current = big;
						sides?.setHeld(big);
					}}
					over={court3d ? null : <AllLiveScore gid={propsGid} />}
				/>
			</>
		);
	}

	// Needs to return actual div, not fragment, for AutoAffix!!!
	return (
		<div>
			{confetti.display ? <Confetti colors={confetti.colors} /> : null}

			{matchupLine && boxScore.current.gid >= 0 ? (
				<MatchupLine boxScore={boxScore.current} />
			) : null}

			{/* A follower was navigated here by someone else's sim, so there has to
			    be a way out (see leaveButton) - in the tabbed layout on the court
			    with its other controls, here otherwise. */}
			{isFollower && !gamecast ? (
				<div className="d-flex align-items-center mb-2">
					<span className="text-body-secondary me-2">
						{mpLiveBroadcast?.byName === undefined
							? "Watching live"
							: `Watching ${mpLiveBroadcast.byName}'s live sim`}
					</span>
					{leaveButton}
				</div>
			) : null}

			{watchingMate || isBroadcaster ? null : showWarning && navigateWarning ? ( // Broadcasting/watching needs no banner - the live game itself shows it. (Nor a replay: nothing to lose.)
				<p className="text-danger">
					{navigateWarning}
					<>
						{" "}
						<button
							className="btn btn-link p-0 border-0 align-baseline"
							onClick={() => {
								setShowWarning(false);
							}}
						>
							(Dismiss)
						</button>
					</>
				</p>
			) : null}

			{gamecast ? (
				boxScore.current.gid >= 0 ? (
					<LiveGamecast
						boxScore={boxScore.current}
						entries={playByPlayEntries.current}
						court={courtNode}
						paused={paused}
						fullSize={has3d}
						shots={shots}
						cursor={initialEventCount.current - (events.current?.length ?? 0)}
						clipGame={
							__SPORT === "basketball" &&
							props.events &&
							props.initialBoxScore !== undefined
								? {
										events: props.events,
										initialBoxScore: props.initialBoxScore,
									}
								: undefined
						}
						onReplay={
							court3d && !clock && !(isFollower && !along)
								? (cursor: number) => {
										setReplayAsk((r) => ({ n: (r?.n ?? 0) + 1, cursor }));
									}
								: undefined
						}
						controls={pictureControls}
						header={
							boxScore.current.replay && !matchupLine ? (
								<div className="text-center small text-body-secondary mb-1">
									<span className="badge text-bg-secondary">▶ Replay</span>{" "}
									{boxScore.current.replayLabel}
								</div>
							) : null
						}
						periodBox={shownBoxScore}
						periods={boxPeriods}
						feedKey={String(boxPeriod)}
						boxScoreTab={
							<>
								{periodEnds.current.length > 0 && !refreshedLook ? (
									<div className="mb-2">
										<Switch
											options={[
												["all", "Game"] as [number | "all", string],
												...[...periodEnds.current, undefined].map(
													(_, k) =>
														[
															k,
															periodLabel(
																k + 1,
																boxScore.current.numPeriods ?? 4,
																helpers.ordinal,
															) ?? "",
														] as [number | "all", string],
												),
											]}
											value={boxPeriod}
											onChange={setBoxPeriod}
										/>
									</div>
								) : null}
								<BoxScoreWrapper
									key={String(boxPeriod)}
									Row={PlayerRow}
									boxScore={shownBoxScore}
									live
									playIndex={playIndex}
									sportState={sportState.current}
									tablesOnly
									periods={boxPeriods}
								/>
							</>
						}
					/>
				) : (
					<h2>Loading...</h2>
				)
			) : (
				<div className="row" ref={scrollTop}>
					<div className="col-md-9">
						{boxScore.current.gid >= 0 ? (
							<div className="live-game-sticky mb-3" ref={setLiveGameStickyDiv}>
								<div className="pt-1 pt-md-0 live-game-score-wrapper">
									{boxScore.current.replay && !matchupLine ? (
										<div className="text-center small text-body-secondary mb-1">
											<span className="badge text-bg-secondary">▶ Replay</span>{" "}
											{boxScore.current.replayLabel}
										</div>
									) : null}
									{has3d ? null : (
										// (The 3D court carries its own score bug.)
										<HeadlineScoreLive
											boxScore={boxScore.current}
											isStuck={isStuck}
										/>
									)}
									{!locked ? (
										<div className="d-flex flex-wrap row-gap-2 align-items-center gap-1 d-md-none pt-2">
											{has3d ? (
												// (Two of them rendered: the keyboard's on the
												// other.)
												courtControls(false)
											) : (
												<>
													<PlayPauseNext
														className="me-2"
														disabled={boxScore.current.gameOver}
														fastForwardAlignRight
														fastForwards={fastForwardMenuItems}
														rewinds={canRewind ? rewindMenuItems : undefined}
														onPlay={handlePlay}
														onPause={handlePause}
														onNext={handleNextPlay}
														paused={paused}
														titlePlay="Resume Simulation"
														titlePause="Pause Simulation"
														titleNext="Show Next Play"
														// Since we have two PlayPauseNexts rendered, ignore shortcuts on one
														ignoreKeyboardShortcuts
													/>
													{speedSlider}
												</>
											)}
										</div>
									) : null}
								</div>
								<div className="d-flex d-md-none">
									<div className="ms-auto btn-group">
										<button
											className="btn btn-light-bordered"
											onClick={() => {
												scrollTop.current?.scrollIntoView();
											}}
										>
											Top
										</button>
										{__SPORT !== "football"
											? // Same ordering the box scores below use, so a button
												// always scrolls to the team named on it. The anchors
												// are assigned by position, so deriving the labels from
												// the raw team order would send them to the wrong team
												// whenever the device's team was hoisted.
												orderBoxScoreTeams(
													displayTeams(boxScore.current.teams),
													userTid,
												).map((t: any, i: number) => (
													<button
														key={t.abbrev}
														className="btn btn-light-bordered"
														onClick={() => {
															document
																.getElementById(`scroll-team-${i + 1}`)
																?.scrollIntoView();
														}}
													>
														{t.abbrev}
													</button>
												))
											: null}
										<button
											className="btn btn-light-bordered"
											onClick={() => {
												playByPlayDiv.current?.scrollIntoView();
											}}
										>
											Plays
										</button>
									</div>
								</div>
							</div>
						) : null}
						{boxScore.current.gid >= 0 ? (
							<>
								<div className="position-relative">{courtNode}</div>
								<BoxScoreWrapper
									Row={PlayerRow}
									boxScore={boxScore.current}
									live
									playIndex={playIndex}
									sportState={sportState.current}
								/>
							</>
						) : (
							<h2>Loading...</h2>
						)}
					</div>
					<div className="col-md-3">
						<div className="live-game-affix">
							{!locked ? (
								<div className="d-none d-md-flex flex-wrap row-gap-2 align-items-center gap-1 mb-3 pt-md-2">
									{has3d ? (
										courtControls(true)
									) : (
										<>
											<PlayPauseNext
												className="me-2"
												disabled={boxScore.current.gameOver}
												fastForwardAlignRight
												fastForwards={fastForwardMenuItems}
												rewinds={canRewind ? rewindMenuItems : undefined}
												onPlay={handlePlay}
												onPause={handlePause}
												onNext={handleNextPlay}
												paused={paused}
												titlePlay="Resume Simulation"
												titlePause="Pause Simulation"
												titleNext="Show Next Play"
											/>
											{speedSlider}
										</>
									)}
								</div>
							) : null}
							<PlayByPlay
								boxScore={boxScore.current}
								entries={playByPlayEntries.current}
								playByPlayDivRef={playByPlayDiv}
							/>
						</div>
					</div>
				</div>
			)}
		</div>
	);
};

// The matchup in place of the title bar (see MatchupLine).
const hasMatchupLine = (boxScore: any) =>
	__SPORT === "basketball" &&
	Array.isArray(boxScore?.teams) &&
	boxScore.teams.length === 2;

// A page following broadcasts starts over for each new one, once its game is
// here to start.
const useRemountKey = (initialBoxScore: any) => {
	// When following a broadcast, remount LiveGame for each NEW live sim (so a
	// follower still parked on the previous game's final box score gets a fresh
	// replay). The counter only ever advances on a new broadcast and never reverts
	// when one ends, so ending a broadcast doesn't remount (and restart) the
	// finished game, and the broadcaster / single-player never remount at all.
	// Crucially, wait until the new game's data has actually ARRIVED (props gid
	// matches the broadcast gid) - remounting with the previous game's props
	// replays the old game, and LiveGame's own recovery effect keeps refreshing
	// the view until the payload lands.
	const mpLiveBroadcast = useLiveBroadcast();
	const remountKey = useRef(0);
	const lastFollowedStartedAt = useRef<number | undefined>(undefined);
	const lastGid = useRef<number | undefined>(undefined);
	const propsGid = initialBoxScore?.gid;
	let remount = false;
	const followed = broadcastRole(mpLiveBroadcast, !!initialBoxScore?.replay)
		.isFollower
		? mpLiveBroadcast
		: undefined;
	if (
		followed &&
		followed.startedAt !== lastFollowedStartedAt.current &&
		propsGid === followed.gid
	) {
		lastFollowedStartedAt.current = followed.startedAt;
		remount = true;
	}
	// A different game landing on a page already showing one starts over too:
	// a playback that has started never takes up new events, so this device's
	// own live sim arriving on a page still playing a league-mate's game sat
	// there frozen. (Not the first game into an empty page - that one loads.)
	if (
		propsGid !== undefined &&
		lastGid.current !== undefined &&
		propsGid !== lastGid.current
	) {
		remount = true;
	}
	if (propsGid !== undefined) {
		lastGid.current = propsGid;
	}
	if (remount) {
		remountKey.current += 1;
	}

	return remountKey.current;
};

const LiveGameWrapper = (props: View<"liveGame">) => {
	const matchup = hasMatchupLine(props.initialBoxScore);
	const [home, away] = matchup ? props.initialBoxScore.teams : [];
	useTitleBar({
		title: matchup ? `${away.abbrev} @ ${home.abbrev}` : "Live Game Simulation",
		hideNewWindow: true,
	});
	useHideTitleBar(matchup);
	const remountKey = useRemountKey(props.initialBoxScore);

	// (Its faces in the jerseys of the game's season - see PortraitSeason.)
	return (
		<PortraitSeason.Provider value={props.initialBoxScore?.season}>
			<LiveGame key={remountKey} {...props} />
		</PortraitSeason.Provider>
	);
};

// The picture on today's page, on whichever live game it has gone to
// (AllLive.tsx). (Drawn again for itself, not with the page round it.)
export const LivePicture = memo(
	({ all, game }: { all: AllLive; game: View<"liveGame"> }) => {
		const remountKey = useRemountKey(game.initialBoxScore);
		return (
			<PortraitSeason.Provider value={game.initialBoxScore?.season}>
				<LiveGame key={remountKey} {...game} allLive={all} />
			</PortraitSeason.Provider>
		);
	},
);

export default LiveGameWrapper;
