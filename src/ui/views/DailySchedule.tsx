import {
	collegeStandingsUrlParts,
	isCollegeGid,
} from "../../common/college.ts";
import { WatchOnlyCheckbox } from "../components/WatchOnlyCheckbox.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import { Dropdown, type TitleBarDropdown } from "../components/Dropdown.tsx";
import { useHideTitleBar } from "../components/TeamBanner.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import type { View } from "../../common/types.ts";
import { toWorker } from "../util/toWorker.ts";
import { useLocal } from "../util/local.ts";
import { DAILY_SCHEDULE, PHASE } from "../../common/constants.ts";
import { NoGamesMessage } from "./GameLog.tsx";
import allowForceTie from "../../common/allowForceTie.ts";
import { ForceWin } from "../components/ForceWin.tsx";
import { NATIONAL_ROOM, ScoreBox } from "../components/ScoreBox/index.tsx";
import { SimHereButton } from "../components/SimHereButton.tsx";
import { GameNote } from "../components/GameNote.tsx";
import { DayRecap } from "../components/DayRecap.tsx";
import NightlyRecap from "../components/NightlyRecap/index.tsx";
import {
	buildRecapLinksForGame,
	buildSentenceGamesForDay,
	leagueTeamLinks,
	schoolTeamLinks,
	type TeamInfoCache,
} from "../util/linkifyRecap.ts";
import {
	getDailyScheduleScroll,
	setDailyScheduleScroll,
} from "../util/dailyScheduleUiState.ts";
import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import clsx from "clsx";
import { isAllStarGame, isTradeDeadline } from "../../common/specialGames.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import { WeekStrip } from "../components/LeagueHub/WeekStrip.tsx";
import { LeadStory } from "../components/LeagueHub/LeadStory.tsx";
import {
	Ladders,
	WholeNight,
	Wire,
} from "../components/LeagueHub/FrontPage.tsx";
import { HeadlineList } from "../components/LeagueHub/HeadlineList.tsx";
import { headlinesOf } from "../components/LeagueHub/headlinesOf.ts";
import {
	HubFinalGame,
	HubUpcomingGame,
	underHeadline,
} from "../components/LeagueHub/HubGame.tsx";
import type { UpcomingCardActions } from "../components/LeagueHub/UpcomingCard.tsx";
import { useGameActions } from "../components/LeagueHub/useGameActions.ts";
import { inLiveOrder, LIVE_LIST, useLiveOrder } from "../hooks/useLiveGames.ts";
import {
	HubTabs,
	useHubTab,
	type HubTabId,
} from "../components/LeagueHub/HubTabs.tsx";
import {
	HubStandings,
	InjuryReport,
	PlayoffRound,
	TopPerformers,
} from "../components/LeagueHub/HubRail.tsx";
import { LiveGameStatus } from "../components/LiveGames.tsx";
import {
	FinalScore,
	gameCardId,
	ToComeScore,
} from "../components/LeagueHub/DayScores.tsx";
import { LiveNow } from "../components/LeagueHub/LiveNow.tsx";
import { watchedHere } from "../util/watchedHere.ts";
import { usePlaysHere } from "../components/LeagueHub/usePlaysHere.ts";
import { AllLiveGames, useAllLive } from "./LiveGame/AllLive.tsx";
import { useIsWide } from "./LiveGame/gamecast/BoxScorePhone.tsx";
import { LiveCard } from "../components/LeagueHub/LiveCard.tsx";
import {
	HubTeamsContext,
	type HubTeams,
} from "../components/LeagueHub/hubTeams.ts";
import { helpers } from "../util/helpers.ts";

// Each hub pane's place on a phone. (Whole class names: the build keeps only
// styles whose names it finds written out in the code.)
const PANE_ORDER = ["", "lh-o1", "lh-o2", "lh-o3", "lh-o4", "lh-o5", "lh-o6"];

// More games than this (a college night's), and the league around them comes
// before them, not a page and a half down.
const LONG_NIGHT = 24;

// The hub's teams on a college night: its schools, the coach's school as
// the user's team, its own nights' and standings' pages. (The page's, and a
// college night's quick look's - see LinkPreview.)
export const collegeHubTeams = (
	schools: HubTeams["teams"] | undefined,
	userSchoolTid: number | undefined,
): HubTeams => ({
	teams: schools ?? {},
	userTid: userSchoolTid,
	dayUrl: (season, day) =>
		helpers.leagueUrl(["daily_schedule", season, day, "all", "college"]),
	standingsUrl: (season, cid) =>
		helpers.leagueUrl(collegeStandingsUrlParts(season, cid)),
});

const Night = ({
	calendar,
	cid,
	cids,
	completed,
	date,
	day,
	dayNote,
	days,
	deadline,
	elam,
	hub,
	front,
	nights,
	todayDay,
	elamASG,
	isToday,
	ownGameSimCutoffSeconds,
	planned,
	previews,
	season,
	ties,
	topPlayers,
	upcoming,
	watch,
	...rest
}: View<"dailySchedule">) => {
	// The college level's nights (route type "college"): the same page, its
	// schools' games.
	const collegeView = rest.college ? rest : undefined;
	const college = collegeView !== undefined;

	// (Pro or college, on the college one.)
	const typeFields = college
		? [
				{
					key: "type" as const,
					label: "Pro or college",
					options: [
						{ key: "pro", label: "Pro" },
						{ key: "college", label: "College" },
					],
					value: "college",
				},
			]
		: [];
	const urlOf = ({
		season,
		day,
		cid,
		type,
	}: Record<string, number | string | undefined>) =>
		type === "college"
			? ["daily_schedule", season, day, cid, "college"]
			: ["daily_schedule", season, day, cid];
	useTitleBar({
		title: DAILY_SCHEDULE,
		dropdown: {
			fields: [
				{ key: "season", options: { type: "seasons" }, value: season },
				{
					key: "day",
					label: "Day",
					options: days,
					value: day,
					buttons: "forward",
				},
				{ key: "cid", label: "Conference", options: cids, value: cid ?? "all" },
				...typeFields,
			],
			urlOverride: (values) => urlOf(values) as any,
		},
	});
	// THE HUB HAS NO TITLE BAR (Alex): the night's date and its calendar are
	// on the strip of nights, and the season and conference with them.
	const hubOn = __SPORT === "basketball" && days.length > 0;
	useHideTitleBar(hubOn);
	const stripPickers = useMemo<TitleBarDropdown>(
		() => ({
			fields: [
				{ key: "season", options: { type: "seasons" }, value: season },
				{ key: "cid", label: "Conference", options: cids, value: cid ?? "all" },
				...typeFields,
			],
			getUrl: (values) => helpers.leagueUrl(urlOf({ ...values, day }) as any),
		}),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[season, cids, cid, college, day],
	);

	const hubTeams = useMemo(
		() =>
			collegeView
				? collegeHubTeams(collegeView.schools, collegeView.userSchoolTid)
				: undefined,
		[collegeView],
	);

	const {
		collegeWatchOnly,
		gameSimInProgress,
		mpSyncActive,
		mpSyncIsHost,
		phase,
		season: currentSeason,
		teamInfoCache,
		userTid,
		userTids,
	} = useLocal([
		"collegeWatchOnly",
		"gameSimInProgress",
		"mpSyncActive",
		"mpSyncIsHost",
		"phase",
		"season",
		"teamInfoCache",
		"userTid",
		"userTids",
	]);

	// Watch or sim a game today, where this device can (and a game being played
	// live: LIVE, its score as it stands, Watch live).
	const {
		cardActions: todayCardActions,
		isLive,
		isOwnGame,
		liveAction,
		liveBroadcastGid,
		whosLive,
		ownGameSim,
		simAuthorityLocked,
		simAuthorityReason,
	} = useGameActions(ownGameSimCutoffSeconds);
	const liveOrder = useLiveOrder();

	const playable = upcoming.filter((game) => !isLive(game));
	const liveNow = inLiveOrder(
		upcoming.filter((game) => isLive(game)),
		liveOrder,
	);

	// TONIGHT (basketball): a page of stories like a night that's over - what
	// has been played, what's still to come - over its games.
	const tonight = hubOn && isToday;
	// Its live games over it, one of them playing (LiveNow.tsx) - by itself, or
	// asked for.
	const {
		plays: livePlays,
		opens: liveOpen,
		start: startLive,
		stop: stopLive,
	} = usePlaysHere({ college, day, season, tonight, watch });
	const allLive = useAllLive({
		college,
		here: tonight,
		watching: livePlays,
	});
	const watchHere = (gid: number) => {
		allLive.pick(gid);
		if (!livePlays) {
			startLive();
		}
	};
	// (From the scores in the header, too.)
	const watchHereRef = useRef(watchHere);
	watchHereRef.current = watchHere;
	useEffect(() => {
		if (!tonight) {
			return;
		}
		const pick = (gid: number) => {
			if (isCollegeGid(gid) !== college) {
				return false;
			}
			watchHereRef.current(gid);
			return true;
		};
		watchedHere.pick = pick;
		return () => {
			if (watchedHere.pick === pick) {
				watchedHere.pick = undefined;
			}
		};
	}, [college, tonight]);
	const liveActionHere = (gid: number) => {
		const action = liveAction(gid);
		return tonight && whosLive.has(gid)
			? { ...action, onClick: () => watchHere(gid) }
			: action;
	};
	// The games with a story (NightlyRecap), and the one asked for from its
	// card.
	const [storyGids, setStoryGids] = useState<ReadonlySet<number>>(new Set());
	const [storyOpen, setStoryOpen] = useState<{ gid: number } | undefined>();

	// A college night that's next can be watched or simmed (its games all
	// played at once - the worker's actions take a school game's gid) where
	// this device is in charge of simming. Elsewhere, as the pros' own game:
	// the school this device coaches or follows, its game alone (the worker
	// has the whole rule - game/play.ts cbPlayCollegeGame - and the sim-day
	// fence makes it safe).
	const collegeNight =
		college &&
		isToday &&
		season === currentSeason &&
		(phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE);
	const schoolTid = collegeView?.userSchoolTid;
	const isSchoolGame = (game: (typeof upcoming)[number]) =>
		schoolTid !== undefined &&
		(game.teams[0].tid === schoolTid || game.teams[1].tid === schoolTid);
	const collegeCardActions = (
		game: (typeof upcoming)[number],
	): UpcomingCardActions | undefined => {
		const own = isSchoolGame(game);
		if (simAuthorityLocked && !own) {
			return undefined;
		}
		const decision = simAuthorityLocked ? ownGameSim(true) : undefined;
		const refusal = decision && !decision.allow ? decision.reason : undefined;
		return {
			own,
			disabled: gameSimInProgress || refusal !== undefined,
			title: refusal,
			onWatch: () => {
				toWorker("actions", "liveGame", game.gid);
			},
			onSim: () => {
				toWorker("actions", "simGame", game.gid);
			},
		};
	};
	// (Room for a network's logo in every box, so they line up, if any's on one.)
	const nationalRoom = upcoming.some((game) => game.national);

	const watchRef = useRef(watch);
	watchRef.current = watch;

	// Remember the scroll position per day, so leaving the page (e.g. tapping a
	// player link) and coming back lands you where you were rather than at the top.
	// Restored on a macrotask so it runs after the router's firstRun scroll-to-top.
	useEffect(() => {
		const key = `${season}-${day}`;
		// (A live game asked for is at the top.)
		const saved = watchRef.current ? undefined : getDailyScheduleScroll(key);
		let restoreId: number | undefined;
		if (saved !== undefined) {
			restoreId = window.setTimeout(() => {
				window.scrollTo(window.scrollX, saved);
			}, 0);
		}
		return () => {
			if (restoreId !== undefined) {
				clearTimeout(restoreId);
			}
			setDailyScheduleScroll(key, window.scrollY);
		};
	}, [season, day]);

	let simToDay = null;
	// (At the deadline, the step is passing it, from the Play menu.)
	if (
		college &&
		playable.length > 0 &&
		!isToday &&
		season === currentSeason &&
		(phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE)
	) {
		// College nights come as the pro days are played: as many as it takes
		// (collegeLevel/season.ts proDaysToCollegeDay).
		simToDay = (
			<div className={hubOn ? undefined : "mb-3"}>
				<button
					className={clsx("btn btn-secondary", { "btn-sm": hubOn })}
					disabled={gameSimInProgress || simAuthorityLocked}
					onClick={() => {
						toWorker("actions", "simToCollegeDay", day);
					}}
				>
					Sim to day
				</button>
			</div>
		);
	} else if (playable.length > 0 && !isToday && !deadline?.today && !college) {
		const minGid = Math.min(...playable.map((game) => game.gid));
		simToDay = (
			<div className={hubOn ? undefined : "mb-3"}>
				<button
					className={clsx("btn btn-secondary", { "btn-sm": hubOn })}
					disabled={gameSimInProgress || simAuthorityLocked}
					onClick={() => {
						toWorker("actions", "simToGame", minGid);
					}}
				>
					Sim to day
				</button>
			</div>
		);
	}

	const upcomingAndCompleted = upcoming.length > 0 && completed.length > 0;

	// TODAY'S CPU GAMES, ALL AT ONCE: every game left today with no user team
	// in it (none of userTids - in multi team mode, and in a cloud room every
	// league mate's team), so the user games are what's left to play. Shown
	// whenever today has one (a night of CPU games only too: then it plays
	// them all), and only on the device in charge of simming
	// (every other device has Sim here: see SimHereButton).
	const [simmingCpu, setSimmingCpu] = useState(false);
	const simsHere = !mpSyncActive || !!mpSyncIsHost;
	const isUserGame = (game: (typeof upcoming)[number]) =>
		userTids.includes(game.teams[0].tid) ||
		userTids.includes(game.teams[1].tid);
	const showSimCpu =
		!college &&
		simsHere &&
		isToday &&
		playable.some((game) => !isUserGame(game));

	const tradeDeadline =
		playable.length === 1 &&
		upcoming.length === 1 &&
		isTradeDeadline(playable[0]!.teams[0].tid, playable[0]!.teams[1].tid);

	const simCpuButton =
		showSimCpu && !tradeDeadline ? (
			<button
				type="button"
				className="btn btn-primary btn-sm mt-3"
				disabled={gameSimInProgress || simAuthorityLocked || simmingCpu}
				title={
					simAuthorityLocked
						? simAuthorityReason
						: "Sim every game today without a user team"
				}
				onClick={async () => {
					setSimmingCpu(true);
					try {
						await toWorker("actions", "simCpuGames", undefined);
					} finally {
						setSimmingCpu(false);
					}
				}}
			>
				Sim CPU games
			</button>
		) : null;

	// THE TRADE DEADLINE, OVER ITS NIGHT'S GAMES: the league stops at it before
	// they're played (Play > One day passes it). Just the header (Alex).
	const deadlineBanner = deadline ? (
		<div className="lh-deadline">Trade deadline day</div>
	) : null;

	const dateHeading =
		date !== undefined ? (
			<h3 className="h5 mb-3">{formatGameDate(date, "full")}</h3>
		) : null;

	// The night's recap names clubs that sat the night out too (Streaks, The
	// race, Worth watching), by the names they had that season: the standings
	// it was written from.
	const nightTeams: TeamInfoCache = [];
	for (const c of hub.standings?.confs ?? []) {
		for (const t of c.teams) {
			if (t.tid !== undefined) {
				nightTeams[t.tid] = t;
			}
		}
	}
	// (A school by the night's own schools.)
	const teamInfoOf = (tid: number) =>
		teamInfoCache[tid] ?? collegeView?.schools?.[tid];
	// (A college night's are schools: its standings, then every school.)
	const recapLinks = [
		...completed.flatMap((game) => buildRecapLinksForGame(game, teamInfoOf)),
		...(college
			? [...leagueTeamLinks(nightTeams, season), ...schoolTeamLinks(season)]
			: leagueTeamLinks(
					nightTeams.length > 0 ? nightTeams : teamInfoCache,
					season,
				)),
	];
	const sentenceGames = buildSentenceGamesForDay(completed, teamInfoOf);

	// (Nothing for a night with no recap plays.)
	const recapVideo =
		completed.length > 0 ? (
			<div style={{ maxWidth: 960 }}>
				{/* (Fetched again when a game played live goes final.) */}
				<NightlyRecap
					version={completed.length}
					season={season}
					day={day}
					college={college}
				/>
			</div>
		) : null;

	let noGamesMessage: ReactNode;
	if (days.length === 0) {
		noGamesMessage = (
			<NoGamesMessage warnAboutDelete={season < currentSeason} />
		);
	} else if (
		college &&
		collegeWatchOnly &&
		completed.length === 0 &&
		upcoming.length === 0
	) {
		noGamesMessage = <p>No Watch List games.</p>;
	}

	// THE LEAGUE HUB (basketball, where the night's recaps are written): the
	// nights across the top, the night's top story leading, its scores under
	// it, and down the side its top performers, headlines, the standings and
	// who got hurt. One column on a phone, in that order of need. (hubOn:
	// above, with the title bar it hides.)

	// On a game's card: watch it or sim it - only where this device can.
	const cardActionsOf = (game: (typeof upcoming)[number]) =>
		college
			? collegeNight
				? collegeCardActions(game)
				: undefined
			: isToday && !tradeDeadline
				? todayCardActions(game)
				: undefined;
	const forceWinOf = (game: (typeof upcoming)[number]) =>
		college ? null : (
			<ForceWin
				allowTie={allowForceTie({
					homeTid: game.teams[0].tid,
					awayTid: game.teams[1].tid,
					elam,
					elamASG,
					phase,
					ties,
				})}
				game={game}
			/>
		);
	// (A game's story, as its headline and its men.)
	const previewOf = new Map(previews.map((preview) => [preview.gid, preview]));
	const storyOf = new Map(
		(front?.stories ?? []).map((story) => [story.gid, story]),
	);

	// A game still to come, or being played live, on its card.
	const upcomingGame = (game: (typeof upcoming)[number]) => {
		const live = isLive(game);
		const collegeActions = collegeNight ? collegeCardActions(game) : undefined;
		const actions = live
			? [liveAction(game.gid)]
			: collegeActions
				? [
						{
							disabled: collegeActions.disabled,
							highlight: collegeActions.own,
							title: collegeActions.title,
							text: (
								<>
									Watch
									<br />
									game
								</>
							),
							onClick: collegeActions.onWatch,
						},
						{
							disabled: collegeActions.disabled,
							highlight: collegeActions.own,
							title: collegeActions.title,
							text: (
								<>
									Sim
									<br />
									game
								</>
							),
							onClick: collegeActions.onSim,
						},
					]
				: isToday && !tradeDeadline && !college
					? (() => {
							// Your own game stays available even when someone
							// else is in charge of simming: one gid is a
							// disjoint slice and the sim-day fence refuses any
							// overlap. The worker owns the full rule (cutoff
							// window, a sim already running) and names the
							// reason when it refuses, so this only has to stop
							// greying out the button.
							const decision = ownGameSim(isOwnGame(game));
							const blocked =
								gameSimInProgress || (simAuthorityLocked && !decision.allow);
							return [
								{
									disabled: blocked,
									highlight: isOwnGame(game),
									title:
										blocked && !decision.allow ? decision.reason : undefined,
									text: (
										<>
											Watch
											<br />
											game
										</>
									),
									onClick: () => toWorker("actions", "liveGame", game.gid),
								},
								{
									disabled: blocked,
									highlight: isOwnGame(game),
									title:
										blocked && !decision.allow ? decision.reason : undefined,
									text: (
										<>
											Sim
											<br />
											game
										</>
									),
									onClick: () => toWorker("actions", "simGame", game.gid),
								},
							];
						})()
					: undefined;

		// (On the hub's cards, but for the All-Star Game.)
		const card = hubOn && game.teams[0].tid >= 0 && game.teams[1].tid >= 0;

		let playersUpcoming: [any, any] | undefined;
		if (topPlayers.type === "byGid") {
			playersUpcoming = topPlayers.playersByGid[game.gid];
		} else {
			const x0 = topPlayers.playersByTid[game.teams[0].tid];
			const x1 = topPlayers.playersByTid[game.teams[1].tid];

			// Undefined for ASG
			if (x0 && x1) {
				playersUpcoming = [x0[0], x1[0]];
			}
		}

		return (
			<div
				className={hubOn ? "lh-game" : "flex-grow-1"}
				id={gameCardId(game.gid)}
				key={game.gid}
				style={
					hubOn
						? undefined
						: {
								maxWidth: 510 + (nationalRoom ? NATIONAL_ROOM : 0),
							}
				}
			>
				{card && live ? (
					<LiveCard
						game={game}
						players={playersUpcoming}
						action={liveActionHere(game.gid)}
						own={isOwnGame(game)}
					/>
				) : card ? (
					<HubUpcomingGame
						game={game}
						players={playersUpcoming}
						preview={previewOf.get(game.gid)}
						when={
							isToday || (deadline?.today && date)
								? "Today"
								: date
									? formatGameDate(date, "monthDay")
									: `Day ${game.day}`
						}
						actions={cardActionsOf(game)}
					/>
				) : (
					<ScoreBox
						className={hubOn ? "lh-box" : undefined}
						game={{
							// Leave out forceTie, since ScoreBox wants the value for finished games
							finals: game.finals,
							gid: game.gid,
							national: game.national,
							season: game.season,
							spread: game.spread,
							teams: game.teams,
						}}
						live={live}
						playersUpcoming={playersUpcoming}
						actions={actions}
						nationalRoom={nationalRoom}
					/>
				)}
				{live ? (
					card ? null : (
						<LiveGameStatus className="mt-1" gid={game.gid} />
					)
				) : (
					forceWinOf(game)
				)}
			</div>
		);
	};

	// The league's news (HeadlineList.tsx).
	const noGames = completed.length + upcoming.length + planned.length === 0;
	const headlines = useMemo(
		() =>
			headlinesOf({
				stories: front?.stories ?? [],
				// (One gone live since is no longer to come.)
				previews: previews.filter((preview) =>
					playable.some((game) => game.gid === preview.gid),
				),
				news: front?.news ?? [],
			}),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[front, previews, playable.length],
	);
	// (The live ones the page's own picture and list have: LiveNow.tsx.)
	const cardsLive = tonight
		? liveNow.filter((game) => !whosLive.has(game.gid) || game.teams[0].tid < 0)
		: liveNow;

	const finalGame = (game: (typeof completed)[number]) => {
		const liveHere = game.gid === liveBroadcastGid || whosLive.has(game.gid);
		// In the hub, a played game as NBA.com's scoreboard
		// shows one.
		const card =
			hubOn &&
			!liveHere &&
			!isAllStarGame(game.teams[0].tid, game.teams[1].tid);
		const note = game.note ? (
			<GameNote
				gid={game.gid}
				note={
					card
						? underHeadline(game.note, storyOf.get(game.gid)?.headline)
						: game.note
				}
				links={buildRecapLinksForGame(game, teamInfoOf, teamInfoCache)}
			/>
		) : null;
		return (
			<div
				className={hubOn ? "lh-game" : "flex-grow-1"}
				key={game.gid}
				style={hubOn ? undefined : { maxWidth: 510 }}
			>
				<div className={game.note ? "daily-game-with-note" : "daily-game"}>
					{card ? (
						<HubFinalGame
							game={game}
							note={game.note}
							story={storyOf.get(game.gid)}
							onStory={
								storyGids.has(game.gid)
									? () => setStoryOpen({ gid: game.gid })
									: undefined
							}
						>
							{note}
						</HubFinalGame>
					) : (
						<ScoreBox className={hubOn ? "lh-box" : undefined} game={game} />
					)}
					{liveHere ? (
						<div className="mt-1 d-flex align-items-center gap-2">
							<LiveGameStatus gid={game.gid} />
							<button
								className="btn btn-sm btn-link p-0 border-0"
								type="button"
								onClick={() => {
									liveActionHere(game.gid).onClick();
								}}
							>
								Watch
							</button>
						</div>
					) : null}
					{card ? null : note}
				</div>
			</div>
		);
	};

	// (A night of the round still to be drawn up: its games as they're planned.)
	const plannedGame = (game: (typeof planned)[number]) => {
		const x0 =
			topPlayers.type === "byTid"
				? topPlayers.playersByTid[game.teams[0].tid]
				: undefined;
		const x1 =
			topPlayers.type === "byTid"
				? topPlayers.playersByTid[game.teams[1].tid]
				: undefined;
		return (
			<div className="lh-game" key={game.gid}>
				<HubUpcomingGame
					game={game}
					players={x0 && x1 ? [x0[0], x1[0]] : undefined}
					preview={undefined}
					when={date ? formatGameDate(date, "monthDay") : ""}
				/>
			</div>
		);
	};

	// EVERY GAME A CARD THE SAME SIZE, as many across as fit (Alex), under what
	// it is: live, over or still to come (your own of those first).
	const toCome = [
		...[
			...playable.filter(isOwnGame),
			...playable.filter((game) => !isOwnGame(game)),
		].map(upcomingGame),
		...planned.map(plannedGame),
	];
	const groups = hubOn
		? [
				{ title: "Live", live: true, cards: cardsLive.map(upcomingGame) },
				{ title: "Final", cards: completed.map(finalGame) },
				{ title: "Coming up", cards: toCome },
			].filter(({ cards }) => cards.length > 0)
		: [];
	// (A day all of one kind needs no telling apart.)
	const grouped =
		groups.length > 1 || (groups.length === 1 && liveNow.length > 0);

	const scores = (
		<>
			{noGamesMessage ? (
				noGamesMessage
			) : (
				<>
					{deadlineBanner}

					{hubOn ? null : simToDay}

					{tradeDeadline ? (
						<p>
							Sim one day to move past the trade deadline, and then the next
							day's games will be available here.
						</p>
					) : null}

					{groups.length > 0 ? (
						groups.map(({ title, live, cards }, i) => (
							<section className="hub-group" key={title}>
								{grouped ? (
									<div className="lh-group-head">
										<h2 className="lh-section-title">
											{live ? <span className="hub-live-dot" /> : null}
											{title} <small>{cards.length}</small>
										</h2>
										{i === 0 ? simToDay : null}
									</div>
								) : null}
								<div className="lh-games lh-finals lh-two" {...LIVE_LIST}>
									{cards}
								</div>
							</section>
						))
					) : !hubOn && upcoming.length > 0 ? (
						<>
							{upcomingAndCompleted ? <h2>Upcoming Games</h2> : null}
							<div className="d-flex flex-wrap" style={{ gap: "1rem 2rem" }}>
								{upcoming.map(upcomingGame)}
							</div>
						</>
					) : null}

					{!hubOn && completed.length > 0 ? (
						<>
							{upcomingAndCompleted ? (
								<h2 className="mt-3">Completed Games</h2>
							) : null}
							<div className="d-flex flex-wrap" style={{ gap: "1rem 2rem" }}>
								{completed.map(finalGame)}
							</div>
						</>
					) : null}
				</>
			)}
		</>
	);

	const { performers } = hub;

	// (What a headline has told, no list under it tells again.)
	const told = new Set(headlines.map((x) => x.key));
	const wire = (front?.wire ?? []).filter(
		(e) => !told.has(`trade${e.eid}`) && !told.has(`signing${e.eid}`),
	);
	const injuries = hub.injuries.filter((x) => !told.has(`injury${x.pid}`));

	// On a phone, the hub in tabs: the night's games, the league's news, races
	// and moves, and the standings (in the playoffs, the round).
	const hubTabs: HubTabId[] = ["games"];
	if (
		headlines.length > 0 ||
		performers.length > 0 ||
		wire.length > 0 ||
		injuries.length > 0 ||
		(front && front.ladders.length > 0)
	) {
		// (No games: the news first.)
		if (noGames) {
			hubTabs.unshift("league");
		} else {
			hubTabs.push("league");
		}
	}
	if (front?.series || hub.standings) {
		hubTabs.push(front?.series ? "round" : "standings");
	}
	const [hubTab, setHubTab] = useHubTab(hubTabs);
	const gridRef = useRef<HTMLDivElement>(null);

	// (On a phone its tab first.)
	const toCard = (gid: number) => {
		setHubTab("games");
		window.requestAnimationFrame(() => {
			document
				.getElementById(gameCardId(gid))
				?.scrollIntoView({ behavior: "smooth", block: "center" });
		});
	};

	const pane = (id: HubTabId, order: number, extra?: string) =>
		clsx(PANE_ORDER[order], "lh-pane", extra, {
			"lh-pane-shown": id === hubTab,
		});

	const playedTids = new Set<number>();
	const wonTids = new Set<number>();
	for (const game of completed) {
		for (const t of game.teams) {
			playedTids.add(t.tid);
		}
		const [t0, t1] = game.teams;
		if (t0.pts > t1.pts) {
			wonTids.add(t0.tid);
		} else if (t1.pts > t0.pts) {
			wonTids.add(t1.tid);
		}
	}

	const wide = useIsWide();
	const livePicture = tonight ? (
		<LiveNow
			all={allLive}
			onStart={startLive}
			onStop={stopLive}
			watching={liveOpen}
		/>
	) : null;
	// The whole night beside it, the live ones first. (Not a college night of a
	// hundred games: those are on their cards.)
	const allTeams = (game: { teams: readonly { tid: number }[] }) =>
		game.teams.every((t) => t.tid >= 0);
	const toComeHere = playable.filter(allTeams);
	const finalsHere = completed.filter(
		(game) => allTeams(game) && !whosLive.has(game.gid),
	);
	const restHere = toComeHere.length + finalsHere.length;
	const liveList = tonight ? (
		<AllLiveGames all={allLive}>
			{restHere > 0 && restHere <= LONG_NIGHT ? (
				<>
					{toComeHere.map((game) => (
						<ToComeScore
							key={game.gid}
							game={game}
							onClick={() => toCard(game.gid)}
						/>
					))}
					{finalsHere.map((game) => (
						<FinalScore key={game.gid} game={game} />
					))}
				</>
			) : null}
		</AllLiveGames>
	) : null;

	const headlineList =
		headlines.length > 0 ? (
			<div className={pane("league", 4)}>
				<HeadlineList items={headlines} season={season} />
			</div>
		) : null;
	// The night's story. (Fetched again when a game played live goes final.)
	const recap =
		completed.length > 0 ? (
			<NightlyRecap
				version={completed.length}
				season={season}
				day={day}
				college={college}
				open={storyOpen}
				onOpened={() => setStoryOpen(undefined)}
				button
				toCome={toComeHere}
				onGames={(gids) => setStoryGids(new Set(gids))}
			/>
		) : null;
	const long = completed.length + upcoming.length > LONG_NIGHT;
	// The night's article, under its games (over a long night's, not a page and
	// a half down).
	const wholeNight =
		dayNote && upcoming.length === 0 ? (
			<WholeNight>
				<LeadStory
					day={day}
					links={recapLinks}
					note={dayNote}
					season={season}
					sentenceGames={sentenceGames}
				/>
			</WholeNight>
		) : null;
	// A game live, or watched: its picture over the rest. (Without one, a day
	// opens with its games.)
	const hasTop =
		wide &&
		!!livePicture &&
		allLive.gid !== undefined &&
		(liveOpen || liveNow.length > 0);

	return (
		<HubTeamsContext.Provider value={hubTeams}>
			{/* (Not over the hub: the room goes to the night.) */}
			{hubOn ? null : (
				<div className="d-flex flex-wrap align-items-center gap-3">
					<MoreLinks
						type="schedule"
						page="daily_schedule"
						schoolTid={college ? (collegeView.userSchoolTid ?? -1) : undefined}
					/>
					{college ? <WatchOnlyCheckbox /> : null}
				</div>
			)}

			{hubOn ? (
				<>
					<WeekStrip
						pickers={
							<>
								<Dropdown dropdown={stripPickers} />
								{college ? <WatchOnlyCheckbox /> : null}
							</>
						}
						calendar={calendar}
						date={date}
						day={day}
						nights={nights}
						recap={recap}
						season={season}
						todayDate={collegeView?.todayDate}
						todayDay={todayDay}
					/>
					{/* (On a phone over the tabs: playing, whichever is open.) */}
					{!wide && (liveOpen || hubTab === "games") ? (
						<>
							{livePicture}
							{liveList}
						</>
					) : null}
					<HubTabs
						contentRef={gridRef}
						onPick={setHubTab}
						tab={hubTab}
						tabs={hubTabs}
					/>
					<div
						className={clsx("lh-grid hub", {
							"lh-tabbed": hubTabs.length > 1,
							"hub-long": long,
						})}
						ref={gridRef}
					>
						{hasTop ? (
							<div className="hub-top">
								<div
									className={clsx("hub-front", !liveOpen && "hub-front-list")}
								>
									{livePicture}
									{liveOpen ? null : liveList}
								</div>
								<div className="hub-side">
									{liveOpen ? liveList : null}
									{headlineList}
								</div>
							</div>
						) : null}
						<div className={pane("games", 4, "lh-scores")}>
							{grouped ? null : (
								<div className="lh-group-head">
									<h2 className="lh-section-title lh-lone">
										{upcoming.length === 0 && completed.length > 0
											? "Scores"
											: "Games"}
									</h2>
									{simToDay}
								</div>
							)}
							{long ? wholeNight : null}
							{scores}
							{long ? null : wholeNight}
						</div>
						{/* The league around them: the tables, the races and the night's
						    best, its moves and who's hurt. */}
						<div className="hub-band">
							<div className="hub-col">
								{front?.series ? (
									<div className={pane("round", 5)}>
										<PlayoffRound season={season} series={front.series} />
									</div>
								) : hub.standings ? (
									<div className={pane("standings", 5)}>
										<HubStandings
											key={hub.standings.selected}
											moves={!!front}
											playedTids={playedTids}
											{...(front?.race ? { race: front.race } : {})}
											season={season}
											standings={hub.standings}
											userTids={collegeView ? undefined : userTids}
											userTid={
												collegeView
													? (collegeView.userSchoolTid ?? -1)
													: userTid
											}
											wonTids={wonTids}
										/>
									</div>
								) : null}
							</div>
							<div className="hub-col">
								{performers.length > 0 ? (
									<div className={pane("league", 4)}>
										<TopPerformers
											performers={performers}
											season={season}
											title="Top performers"
										/>
									</div>
								) : null}
								{front && front.ladders.length > 0 ? (
									<div className={pane("league", 5)}>
										<Ladders ladders={front.ladders} season={season} />
									</div>
								) : null}
							</div>
							<div className="hub-col">
								{hasTop ? null : headlineList}
								{wire.length > 0 ? (
									<div className={pane("league", 5)}>
										<Wire wire={wire} />
									</div>
								) : null}
								{injuries.length > 0 ? (
									<div className={pane("league", 6)}>
										<InjuryReport
											college={college}
											injuries={injuries}
											season={season}
										/>
									</div>
								) : null}
							</div>
						</div>
					</div>
				</>
			) : (
				<>
					{dateHeading}
					{recapVideo}
					{dayNote ? (
						<DayRecap
							season={season}
							day={day}
							note={dayNote}
							links={recapLinks}
							sentenceGames={sentenceGames}
						/>
					) : null}
					{scores}
				</>
			)}

			{/* Bottom of the page, where the AI-recap buttons used to sit. The
			    margin rides on the button itself rather than a wrapper, since the
			    component renders nothing at all when this device already holds
			    sim authority - an empty wrapper would leave a gap. */}
			{/* (One or the other: Sim CPU games on the device in charge of
			    simming, Sim here on the rest - down here, where neither is tapped
			    by accident: Alex.) */}
			{simCpuButton}
			<SimHereButton className="btn btn-primary btn-sm mt-3" />
		</HubTeamsContext.Provider>
	);
};

// (Each level's nights are a page of their own: nothing of the one - the live
// game its picture is on, above all - goes over to the other.)
const DailySchedule = (props: View<"dailySchedule">) => (
	<Night key={props.college ? "college" : "pro"} {...props} />
);

export default DailySchedule;
