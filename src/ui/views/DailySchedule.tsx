import { collegeStandingsUrlParts } from "../../common/college.ts";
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
import { useEffect, useMemo, useRef, useState } from "react";
import clsx from "clsx";
import { isAllStarGame, isTradeDeadline } from "../../common/specialGames.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import { WeekStrip } from "../components/LeagueHub/WeekStrip.tsx";
import { LeadStory } from "../components/LeagueHub/LeadStory.tsx";
import {
	gameCardId,
	Ladders,
	StoryTiles,
	TonightTiles,
	WholeNight,
	Wire,
} from "../components/LeagueHub/FrontPage.tsx";
import { GameCard } from "../components/LeagueHub/GameCard.tsx";
import {
	UpcomingCard,
	type UpcomingCardActions,
} from "../components/LeagueHub/UpcomingCard.tsx";
import { useGameActions } from "../components/LeagueHub/useGameActions.ts";
import { inLiveOrder, LIVE_LIST, useLiveOrder } from "../hooks/useLiveGames.ts";
import {
	HubTabs,
	useHubTab,
	type HubTabId,
} from "../components/LeagueHub/HubTabs.tsx";
import {
	Headlines,
	HubStandings,
	InjuryReport,
	TopPerformers,
} from "../components/LeagueHub/HubRail.tsx";
import { LiveGameStatus, watchLiveGame } from "../components/LiveGames.tsx";
import { LiveCard } from "../components/LeagueHub/LiveCard.tsx";
import {
	HubTeamsContext,
	type HubTeams,
} from "../components/LeagueHub/hubTeams.ts";
import { helpers } from "../util/helpers.ts";

// Each hub pane's place on a phone. (Whole class names: the build keeps only
// styles whose names it finds written out in the code.)
const PANE_ORDER = ["", "lh-o1", "lh-o2", "lh-o3", "lh-o4", "lh-o5", "lh-o6"];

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

const DailySchedule = ({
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

	// Remember the scroll position per day, so leaving the page (e.g. tapping a
	// player link) and coming back lands you where you were rather than at the top.
	// Restored on a macrotask so it runs after the router's firstRun scroll-to-top.
	useEffect(() => {
		const key = `${season}-${day}`;
		const saved = getDailyScheduleScroll(key);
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
			<div className="mb-3">
				<button
					className="btn btn-secondary"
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
			<div className="mb-3">
				<button
					className="btn btn-secondary"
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
	// them all), and only on the device in charge of simming - in the spot
	// where every other device has Sim here (see SimHereButton).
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
				className={clsx("btn btn-primary btn-sm", { "mt-3": !tonight })}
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

	let noGamesMessage;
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

		// On the card: watch it or sim it - only where this
		// device can sim it.
		const cardActions = college
			? collegeActions
			: isToday && !tradeDeadline
				? todayCardActions(game)
				: undefined;

		const allowTie = allowForceTie({
			homeTid: game.teams[0].tid,
			awayTid: game.teams[1].tid,
			elam,
			elamASG,
			phase,
			ties,
		});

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
						action={liveAction(game.gid)}
						own={isOwnGame(game)}
					/>
				) : card ? (
					<UpcomingCard
						game={game}
						players={playersUpcoming}
						when={
							isToday || (deadline?.today && date)
								? "Today"
								: date
									? formatGameDate(date, "monthDay")
									: `Day ${game.day}`
						}
						actions={cardActions}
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
				) : college ? null : (
					<ForceWin allowTie={allowTie} game={game} />
				)}
			</div>
		);
	};

	// (A night with games to come, their cards two across: more of it in
	// sight. A night that's over keeps its wide cards, each game's best beside
	// it.)
	const gamesClass = clsx("lh-games lh-finals", {
		"lh-two": upcoming.length > 0 || planned.length > 0 || isToday,
	});
	// The night's games by where they stand, each group under its name once
	// there's more than one - tonight's first with the button to sim them (or,
	// on a device not in charge of simming, to be: one or the other).
	const groups = [
		liveNow.length > 0 ? "Live" : undefined,
		playable.length > 0 ? "Coming up" : undefined,
		completed.length > 0 ? "Final" : undefined,
	].filter((name) => name !== undefined);
	const groupHead = (name: (typeof groups)[number]) => (
		<div className="lh-group-head">
			<h2
				className={clsx("lh-section-title", { "lh-lone": groups.length === 1 })}
			>
				{groups.length > 1 ? name : name === "Final" ? "Scores" : "Games"}
			</h2>
			{/* (All of them on one page, as the header's strip has it.) */}
			{name === "Live" && liveNow.length > 1 ? (
				<a href={helpers.leagueUrl(["live_game", "all"])}>Live Games</a>
			) : null}
			{tonight && name === groups[0] ? (
				<>
					{simCpuButton}
					<SimHereButton className="btn btn-primary btn-sm" />
				</>
			) : null}
		</div>
	);

	const scores = (
		<>
			{noGamesMessage ? (
				noGamesMessage
			) : (
				<>
					{deadlineBanner}

					{simToDay}

					{tradeDeadline ? (
						<p>
							Sim one day to move past the trade deadline, and then the next
							day's games will be available here.
						</p>
					) : null}

					{hubOn ? (
						<>
							{liveNow.length > 0 ? (
								<div className="lh-group">
									{groupHead("Live")}
									<div className={gamesClass} {...LIVE_LIST}>
										{liveNow.map(upcomingGame)}
									</div>
								</div>
							) : null}
							{playable.length > 0 ? (
								<div className="lh-group">
									{groupHead("Coming up")}
									<div className={gamesClass}>{playable.map(upcomingGame)}</div>
								</div>
							) : null}
						</>
					) : upcoming.length > 0 ? (
						<>
							{upcomingAndCompleted ? <h2>Upcoming Games</h2> : null}
							<div className="d-flex flex-wrap" style={{ gap: "1rem 2rem" }}>
								{upcoming.map(upcomingGame)}
							</div>
						</>
					) : null}

					{/* A night of the round still to be drawn up: its games as
					    they're planned. */}
					{hubOn && planned.length > 0 ? (
						<div className={gamesClass}>
							{planned.map((game) => {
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
										<UpcomingCard
											game={game}
											players={x0 && x1 ? [x0[0], x1[0]] : undefined}
											when={date ? formatGameDate(date, "monthDay") : ""}
										/>
									</div>
								);
							})}
						</div>
					) : null}

					{completed.length > 0 ? (
						<div className={hubOn ? "lh-group" : undefined}>
							{hubOn ? (
								groupHead("Final")
							) : upcomingAndCompleted ? (
								<h2 className="mt-3">Completed Games</h2>
							) : null}

							{/* (A night that's over too: its scores on the same cards
							    as tonight's, Alex 12-15.) */}
							<div
								className={hubOn ? gamesClass : "d-flex flex-wrap"}
								style={hubOn ? undefined : { gap: "1rem 2rem" }}
							>
								{completed.map((game) => {
									const liveHere =
										game.gid === liveBroadcastGid || whosLive.has(game.gid);
									// In the hub, a played game as NBA.com's scoreboard
									// shows one.
									const card =
										hubOn &&
										!liveHere &&
										!isAllStarGame(game.teams[0].tid, game.teams[1].tid);
									const note = game.note ? (
										<GameNote
											gid={game.gid}
											note={game.note}
											links={buildRecapLinksForGame(
												game,
												teamInfoOf,
												teamInfoCache,
											)}
										/>
									) : null;
									return (
										<div
											className={hubOn ? "lh-game" : "flex-grow-1"}
											key={game.gid}
											style={hubOn ? undefined : { maxWidth: 510 }}
										>
											<div
												className={
													game.note ? "daily-game-with-note" : "daily-game"
												}
											>
												{card ? (
													<GameCard
														game={game}
														onStory={
															storyGids.has(game.gid)
																? () => setStoryOpen({ gid: game.gid })
																: undefined
														}
													>
														{note}
													</GameCard>
												) : (
													<ScoreBox
														className={hubOn ? "lh-box" : undefined}
														game={game}
													/>
												)}
												{liveHere ? (
													<div className="mt-1 d-flex align-items-center gap-2">
														<LiveGameStatus gid={game.gid} />
														<button
															className="btn btn-sm btn-link p-0 border-0"
															type="button"
															onClick={() => {
																watchLiveGame(game.gid);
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
								})}
							</div>
						</div>
					) : null}
				</>
			)}
		</>
	);

	// On a phone, the hub in tabs: the night's scores, its recap once it's
	// played, the standings.
	// (Tonight: its games under its stories, then the season's races, the
	// league's moves and who's hurt.)
	const gamesTab: HubTabId = tonight ? "tonight" : "scores";
	const besideTab: HubTabId = tonight ? "league" : "recap";
	const hubTabs: HubTabId[] = [gamesTab];
	if (tonight) {
		if (
			hub.injuries.length > 0 ||
			(front && front.ladders.length + front.wire.length > 0)
		) {
			hubTabs.push("league");
		}
	} else if (
		completed.length > 0 &&
		(dayNote !== undefined ||
			hub.performers.length > 0 ||
			hub.injuries.length > 0)
	) {
		if (front) {
			// (A night that's over: its stories first.)
			hubTabs.unshift("recap");
		} else {
			hubTabs.push("recap");
		}
	}
	if (hub.standings) {
		hubTabs.push("standings");
	}
	const [hubTab, setHubTab] = useHubTab(hubTabs);
	const gridRef = useRef<HTMLDivElement>(null);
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
						season={season}
						todayDate={collegeView?.todayDate}
						todayDay={todayDay}
					/>
					<HubTabs
						contentRef={gridRef}
						stories={!!front}
						onPick={setHubTab}
						tab={hubTab}
						tabs={hubTabs}
					/>
					<div
						className={clsx("lh-grid", {
							"lh-tabbed": hubTabs.length > 1,
							"lh-front": !!front,
						})}
						ref={gridRef}
					>
						<div className="lh-main">
							{tonight ? (
								<div className={pane("tonight", 1)}>
									<TonightTiles
										// (One gone live since is no longer to come.)
										previews={previews.filter((preview) =>
											playable.some((game) => game.gid === preview.gid),
										)}
										season={season}
										stories={front?.stories ?? []}
									/>
									{dayNote && upcoming.length === 0 ? (
										<WholeNight>
											<LeadStory
												day={day}
												links={recapLinks}
												note={dayNote}
												season={season}
												sentenceGames={sentenceGames}
											/>
										</WholeNight>
									) : null}
								</div>
							) : completed.length > 0 && front && front.stories.length > 0 ? (
								<>
									{/* (Under the night's recap video: on a phone the
									    video comes first, its top stories under it.) */}
									<div className={pane("recap", 3)}>
										<StoryTiles season={season} stories={front.stories} />
										{dayNote ? (
											<WholeNight>
												<LeadStory
													day={day}
													links={recapLinks}
													note={dayNote}
													season={season}
													sentenceGames={sentenceGames}
												/>
											</WholeNight>
										) : null}
									</div>
								</>
							) : completed.length > 0 && dayNote ? (
								<div className={pane("recap", 1)}>
									<LeadStory
										day={day}
										links={recapLinks}
										note={dayNote}
										season={season}
										sentenceGames={sentenceGames}
									/>
								</div>
							) : null}
							<div className={pane(gamesTab, 3, "lh-scores")}>
								{groups.length === 0 ? (
									<h2 className="lh-section-title lh-lone">Games</h2>
								) : null}
								{scores}
							</div>
						</div>
						<div className="lh-rail">
							{/* The night's recap video: atop the side column, its
							    width, over the day's leaders - first of all on a
							    phone. (Fetched again when a game played live goes
							    final.) */}
							{completed.length > 0 ? (
								<div
									className={pane(tonight ? gamesTab : "recap", 2, "lh-video")}
								>
									<NightlyRecap
										version={completed.length}
										season={season}
										day={day}
										college={college}
										open={storyOpen}
										onOpened={() => setStoryOpen(undefined)}
										slim={tonight}
										toCome={playable.filter((game) =>
											game.teams.every((t) => t.tid >= 0),
										)}
										onGames={(gids) => setStoryGids(new Set(gids))}
									/>
								</div>
							) : null}
							{!front && hub.performers.length > 0 ? (
								<div className={pane("recap", 2)}>
									<TopPerformers performers={hub.performers} season={season} />
								</div>
							) : null}
							{!front && completed.length > 0 ? (
								<div className={pane("recap", 4, "lh-wide-only")}>
									<Headlines games={completed} season={season} />
								</div>
							) : null}
							{hub.standings ? (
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
											collegeView ? (collegeView.userSchoolTid ?? -1) : userTid
										}
										wonTids={wonTids}
									/>
								</div>
							) : null}
							{front && front.ladders.length > 0 ? (
								<div className={pane(besideTab, 4)}>
									<Ladders ladders={front.ladders} season={season} />
								</div>
							) : null}
							{front && front.wire.length > 0 ? (
								<div className={pane(besideTab, 5)}>
									<Wire wire={front.wire} />
								</div>
							) : null}
							{hub.injuries.length > 0 ? (
								<div className={pane(besideTab, tonight ? 3 : 6)}>
									<InjuryReport
										college={college}
										injuries={hub.injuries}
										season={season}
									/>
								</div>
							) : null}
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
			    simming, Sim here on the rest.) */}
			{/* (Tonight's hub has them over its games.) */}
			{tonight ? null : (
				<>
					{simCpuButton}
					<SimHereButton className="btn btn-primary btn-sm mt-3" />
				</>
			)}
		</HubTeamsContext.Provider>
	);
};

export default DailySchedule;
