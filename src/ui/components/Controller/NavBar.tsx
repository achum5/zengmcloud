import clsx from "clsx";
import { useEffect, useState } from "react";
import { Nav, Navbar } from "react-bootstrap";
import {
	formatGameDate,
	formatMonth,
	formatSeasonSpan,
	weekdayName,
} from "../../../common/calendarDates.ts";
import { PHASE } from "../../../common/constants.ts";
import { useHeaderHeight } from "../../hooks/useHeaderHeight.ts";
import { useNumLiveGames } from "../../hooks/useLiveGames.ts";
import { helpers } from "../../util/helpers.ts";
import { localActions, useLocal } from "../../util/local.ts";
import { useSimTimes } from "../../util/simTimes.ts";
import { useViewData } from "../../util/viewManager.tsx";
import DropdownLinks from "../DropdownLinks.tsx";
import LogoAndText from "../LogoAndText.tsx";
import { NavBarRosterComposition } from "./NavBarRosterComposition.tsx";
import PlayMenu from "../PlayMenu.tsx";
import {
	LevelSwitch,
	useCollegeTeamTid,
	useLevelSide,
} from "./LevelSwitch.tsx";
import AutoPlayCountdown from "./AutoPlayCountdown.tsx";
import { useAutoPlayTimerStore } from "../../util/autoPlayTimer.ts";
import PhaseReadyControl from "./PhaseReadyControl.tsx";
import SyncUploadIndicator from "./SyncUploadIndicator.tsx";
import SyncStatusDot from "./SyncStatusDot.tsx";
import SyncPausedIndicator from "./SyncPausedIndicator.tsx";
import SyncCatchUpIndicator, {
	SyncCatchUpRow,
	useCatchUp,
} from "./SyncCatchUpIndicator.tsx";
import { LiveScoresStrip } from "../LiveGames.tsx";
import { menuItems } from "../../util/menuItems.tsx";
import { schoolConfTourneyUrl } from "../../util/menuItemLinks.ts";
import { sidOfTid } from "../../../common/college.ts";
import { setTourneySchool } from "../../util/tourneySchool.ts";
import type { CollegeStage, Phase } from "../../../common/types.ts";
import type { LeagueUrlParts } from "../../router/types.ts";

// Today's date, as a page off a desk calendar: the weekday on its band, the
// day, the month.
const DateTile = ({ date }: { date: string }) => (
	<span className="league-date-tile" aria-hidden="true">
		<span className="league-date-tile-weekday">
			{weekdayName(date).slice(0, 3)}
		</span>
		<span className="league-date-tile-day">{Number(date.slice(8))}</span>
		<span className="league-date-tile-month">{formatMonth(date, true)}</span>
	</span>
);

// On the college side, the college season's stretch opens its own page: the
// school's roster, the tournaments, Stay or Leave, the transfer portal.
const collegeUrls = (
	season: number,
	schoolTid: number,
): Record<CollegeStage, LeagueUrlParts> => {
	const roster: LeagueUrlParts = [
		"roster",
		helpers.getTeamUrlPart(schoolTid),
		season,
	];
	const tournaments: LeagueUrlParts = ["playoffs", season, "college"];
	return {
		preseason: roster,
		regularSeason: roster,
		confTourneys: schoolConfTourneyUrl(schoolTid, season),
		national: tournaments,
		// (The pros' stretch, nothing in college: the title game's bracket,
		// then the pros' playoffs.)
		proRegularSeason: tournaments,
		proPlayoffs: ["playoffs", season],
		stayOrLeave: ["negotiation", "college"],
		portal: ["free_agents", "college"],
	};
};

const PhaseStatusBlock = () => {
	const {
		calendarDate,
		collegePhase: collegePhaseAll,
		liveGameInProgress,
		phase,
		phaseText: proPhaseText,
		season,
		statusText,
	} = useLocal([
		"calendarDate",
		"collegePhase",
		"liveGameInProgress",
		"phase",
		"phaseText",
		"season",
		"statusText",
	]);
	// (The college side's: the college season's own stretch, its pages.)
	const collegeTeamTid = useCollegeTeamTid();
	const { schoolInfoCache } = useLocal(["schoolInfoCache"]);
	// (The school you're on's: in its regular season till its conference's
	// tournament is made, as conferences start theirs on their own nights.)
	const schoolCid =
		collegeTeamTid !== undefined
			? schoolInfoCache[sidOfTid(collegeTeamTid)]?.cid
			: undefined;
	const collegePhase =
		collegeTeamTid === undefined || !collegePhaseAll
			? undefined
			: collegePhaseAll.stage === "confTourneys" &&
				  collegePhaseAll.confTourneyCids &&
				  schoolCid !== undefined &&
				  !collegePhaseAll.confTourneyCids.includes(schoolCid)
				? { stage: "regularSeason" as const, name: "regular season" }
				: collegePhaseAll;
	const phaseText = collegePhase
		? `${season} ${collegePhase.name}`
		: proPhaseText;
	// Only the pros playing ("Waiting on NBA Finals": the college offseason
	// waits for theirs, Alex 2026-12-08).
	const proOnlyTitle =
		collegePhase?.stage === "proRegularSeason" ||
		collegePhase?.stage === "proPlayoffs"
			? "Stay or Leave opens after the Finals"
			: undefined;

	// On the NBA calendar, today's date leads, as a desk calendar's page, and
	// the season is named the NBA's way ("2025-26"). The date holds still while a live
	// game is on screen: the sim is already past it, and the next night - or
	// none, once the Finals are over - would give the result away.
	const [date, setDate] = useState(calendarDate);
	// When auto play sims today, on this device's clock.
	const simTime = useSimTimes().date(date);
	const nightWaits = useAutoPlayTimerStore(
		(state) => state.timer?.waiting !== undefined,
	);
	useEffect(() => {
		if (!liveGameInProgress) {
			setDate(calendarDate);
		}
	}, [calendarDate, liveGameInProgress]);

	const urls: Record<Phase, LeagueUrlParts> = {
		[PHASE.EXPANSION_DRAFT]: ["draft"],
		[PHASE.FANTASY_DRAFT]: ["draft"],
		[PHASE.PRESEASON]: ["roster"],
		[PHASE.REGULAR_SEASON]: ["roster"],
		[PHASE.AFTER_TRADE_DEADLINE]: ["roster"],
		[PHASE.PLAYOFFS]: ["playoffs"],
		// Hack because we don't know repeatSeason and draftType, see updatePhase
		[PHASE.DRAFT_LOTTERY]: proPhaseText.includes("after playoffs")
			? ["draft_scouting"]
			: ["draft_lottery"],
		[PHASE.DRAFT]: ["draft"],
		[PHASE.AFTER_DRAFT]: ["draft_history"],
		[PHASE.RESIGN_PLAYERS]: ["negotiation"],
		[PHASE.FREE_AGENCY]: ["free_agents"],
	};
	// (The national tournament opens on the region of the school you're on.)
	const onPhaseClick = () => {
		setTourneySchool(
			collegePhase?.stage === "national" ||
				collegePhase?.stage === "proRegularSeason"
				? collegeTeamTid
				: undefined,
		);
	};
	const urlParts =
		collegePhase && collegeTeamTid !== undefined
			? collegeUrls(season, collegeTeamTid)[collegePhase.stage]
			: urls[phase];
	// The night's games, of the side you're on.
	const dayUrl = helpers.leagueUrl(
		collegePhase
			? ["daily_schedule", "today", 0, "all", "college"]
			: ["daily_schedule"],
	);

	if (date !== undefined) {
		const seasonPrefix = `${season} `;
		// The season the NBA's way over its phase: "2025-26" / "Regular season".
		const [seasonName, phaseName] = phaseText.startsWith(seasonPrefix)
			? [
					formatSeasonSpan(season),
					helpers.upperCaseFirstLetter(phaseText.slice(seasonPrefix.length)),
				]
			: [phaseText, undefined];
		// The tile opens the night's games; the words, the phase's page. (Only
		// the inner box clips, so the tile and its hover keep the bar's full
		// height: the outer one is 16px shorter and cut the tile's edges off.)
		return (
			<div
				className="dropdown-links navbar-nav flex-shrink-1 text-nowrap"
				style={{ minWidth: 0 }}
			>
				<div
					className="nav-item d-flex align-items-center overflow-hidden ps-2 ps-sm-3"
					style={{ paddingTop: 4, paddingBottom: 4 }}
				>
					<a
						href={dayUrl}
						className={clsx("league-date-tile-link", simTime && "sim-time-day")}
						title={`Daily Schedule: ${formatGameDate(date, "full")}`}
						data-sim-time={simTime}
						aria-label="Daily Schedule"
					>
						<DateTile date={date} />
					</a>
					<a
						href={helpers.leagueUrl(urlParts)}
						onClick={onPhaseClick}
						className="nav-link p-0 overflow-hidden"
						style={{ lineHeight: 1.35 }}
						title={proOnlyTitle}
					>
						{liveGameInProgress ? (
							"Live game"
						) : (
							<span className="fw-semibold">{seasonName}</span>
						)}
						{/* (On a phone the phase gives way, never the time - all the
						way to whose games a playoff night waits for.) */}
						<span className="d-flex">
							<span
								className={clsx(
									"text-truncate",
									nightWaits && "d-none d-sm-inline",
								)}
							>
								{liveGameInProgress
									? "in progress"
									: statusText === "Idle"
										? phaseName
										: statusText}
							</span>
							<span className="flex-shrink-0" style={{ whiteSpace: "pre" }}>
								<AutoPlayCountdown />
								<SyncUploadIndicator />
							</span>
						</span>
					</a>
				</div>
			</div>
		);
	}

	// Hide phase and status, to prevent revealing that the playoffs has ended, thus spoiling a 3-0/3-1/3-2 finals
	// game. This is needed because game sim happens before the results are displayed in liveGame.
	//
	// The auto-play countdown is NOT one of those: it is a clock, it says nothing
	// about the phase or anyone's result, and how long you have before the next
	// auto-sim is worth knowing precisely while a live game is on screen. It
	// freezes itself for the duration so it cannot leak by disappearing - see
	// AutoPlayCountdown.
	const text = (
		<>
			{liveGameInProgress ? "Live game" : phaseText}
			<br />
			{liveGameInProgress ? "in progress" : statusText}
			<AutoPlayCountdown />
			<SyncUploadIndicator />
		</>
	);

	return (
		<div className="dropdown-links navbar-nav flex-shrink-1 overflow-hidden text-nowrap">
			<div className="nav-item">
				<a
					href={helpers.leagueUrl(urlParts)}
					onClick={onPhaseClick}
					className="nav-link"
					style={{
						lineHeight: 1.35,
						padding: "9px 0 8px 16px",
					}}
					title={proOnlyTitle}
				>
					{text}
				</a>
			</div>
		</div>
	);
};

export const NavBar = ({ updating }: { updating: boolean }) => {
	const {
		lid,
		godMode,
		gold,
		sidebarOpen,
		spectator,
		userSid,
		playMenuOptions: proPlayMenuOptions,
		collegePlayMenuOptions,
		popup,
	} = useLocal([
		"lid",
		"godMode",
		"gold",
		"sidebarOpen",
		"spectator",
		"userSid",
		"playMenuOptions",
		"collegePlayMenuOptions",
		"popup",
	]);
	const headerRef = useHeaderHeight();
	const viewInfo = useViewData();
	// (The Sportsbook is the pros'.)
	const collegeSide = useLevelSide() === "college";
	// (The college side's Play menu has the college season's stops.)
	const playMenuOptions =
		collegeSide && collegePlayMenuOptions.length > 0
			? collegePlayMenuOptions
			: proPlayMenuOptions;

	// Checking lid too helps with some flicker
	const inLeague = viewInfo?.inLeague && lid !== undefined;

	// (Games being played live in the room: a row of their scores under the
	// bar, still part of the sticky header.)
	const numLiveGames = useNumLiveGames();
	// (Not over today's page, which has them all beside its picture.)
	const liveScores =
		inLeague &&
		numLiveGames > 0 &&
		!(viewInfo.idLoaded === "dailySchedule" && viewInfo.data.isToday);
	// (On a wide screen the bar itself has the room for one, and on a wider one
	// for two.)
	const liveScoresInline = liveScores
		? numLiveGames === 1
			? { strip: "d-xl-flex", row: "d-xl-none", bar: "pb-xl-2" }
			: numLiveGames === 2
				? { strip: "d-xxl-flex", row: "d-xxl-none", bar: "pb-xxl-2" }
				: undefined
		: undefined;
	// (Catching up after being away: a row of its own under the bar too.)
	const catchUpAll = useCatchUp();
	const catchUp = inLeague ? catchUpAll : undefined;

	if (popup) {
		return <div />;
	}

	return (
		<Navbar
			ref={headerRef}
			bg="light"
			expand="sm"
			sticky="top"
			className={clsx(
				"navbar-border",
				catchUp
					? "flex-wrap pb-0"
					: liveScores
						? clsx("flex-wrap pb-0", liveScoresInline?.bar)
						: "flex-nowrap",
			)}
		>
			<div className="container-fluid flex-nowrap">
				<button
					className="navbar-toggler me-1 me-sm-2 d-block"
					onClick={() => {
						localActions.setSidebarOpen(!sidebarOpen);
					}}
					type="button"
					aria-label="Toggle navigation"
				>
					<span className="navbar-toggler-icon" />
				</button>
				<LogoAndText gold={gold} inLeague={inLeague} updating={updating} />
				{inLeague ? (
					<Nav navbar>
						<PlayMenu
							lid={lid}
							// (No pro team but a school coached: not a spectator.)
							spectator={spectator && userSid === undefined}
							options={playMenuOptions}
						/>
					</Nav>
				) : null}
				{inLeague ? <PhaseStatusBlock /> : null}
				{inLeague ? <SyncStatusDot /> : null}
				{catchUp ? <SyncCatchUpIndicator catchUp={catchUp} /> : null}
				{inLeague ? <SyncPausedIndicator /> : null}
				{liveScoresInline ? (
					<LiveScoresStrip
						className={clsx(
							"live-scores-inline d-none ms-3",
							liveScoresInline.strip,
						)}
					/>
				) : null}
				<div className="flex-grow-1" />
				{inLeague ? <LevelSwitch /> : null}
				{inLeague ? <PhaseReadyControl /> : null}
				{inLeague ? <NavBarRosterComposition /> : null}
				<div className="top-menus d-none d-sm-flex">
					<DropdownLinks
						godMode={godMode}
						inLeague={inLeague}
						lid={lid}
						menuItems={menuItems.filter(
							(menuItem) => !menuItem.commandPaletteOnly,
						)}
					/>
				</div>
				{/* (On a phone it's in the sidebar's Stats, with the menus.) */}
				{inLeague && !collegeSide ? (
					<Nav navbar className="d-none d-sm-flex">
						<Nav.Link
							href={helpers.leagueUrl(["sportsbook"])}
							aria-label="Sportsbook"
							title="Sportsbook"
							className="fw-bold"
						>
							$
						</Nav.Link>
					</Nav>
				) : null}
			</div>
			{liveScores ? (
				<LiveScoresStrip
					className={clsx(
						"live-scores-row d-flex",
						liveScoresInline?.row,
						sidebarOpen && "live-scores-row-beside",
					)}
				/>
			) : null}
			{catchUp ? (
				<SyncCatchUpRow catchUp={catchUp} besideSidebar={sidebarOpen} />
			) : null}
		</Navbar>
	);
};
