// A FINISHED GAME'S PAGE, laid out as a game recap: the score across the
// top with the score by quarter, tabs under it - Recap (the leaders and the
// team stats; the story of the game and how it went; the line, the season
// series and the standings), the box score, the team stats and the game
// flow. Basketball, on a device that has the tabbed layout turned on (the
// same switch as the live game's - see local.gamecastLayout).

import { getPeriodName } from "../../../../common/getPeriodName.ts";
import { RankTag } from "../../../components/SchoolRank.tsx";
import { isSchoolTid } from "../../../../common/college.ts";
import clsx from "clsx";
import { Fragment, useEffect, useMemo, useState, type ReactNode } from "react";
import { helpers } from "../../../util/helpers.ts";
import { toWorker } from "../../../util/toWorker.ts";
import { realtimeUpdate } from "../../../util/realtimeUpdate.ts";
import { useLocal } from "../../../util/local.ts";
import { linkifyRecap, buildRecapLinks } from "../../../util/linkifyRecap.ts";
import { Markdown } from "../../../components/Markdown.tsx";
import { BoxScore } from "../../../components/BoxScore.tsx";
import {
	GameCharts,
	sideColors,
} from "../../../components/GameCharts.basketball.tsx";
import {
	FourFactors,
	NextButton,
	PlayoffRecord,
	WatchReplayButton,
} from "../../../components/BoxScoreWrapper.tsx";
import { GameStoryButton } from "../../../components/GameStoryButton.tsx";
import Note from "../../Player/Note.tsx";
import { teamsInDisplayOrder } from "../../../util/boxScoreDisplayOrder.ts";
import { roundHalf } from "../../../../common/getGameSpread.ts";
import { formatGameDate } from "../../../../common/calendarDates.ts";
import { collegeTourneyUrlParts } from "../../../../common/collegePlayoffSeries.ts";
import type { GamecastInfo } from "../../../../worker/views/liveGameInfo.ts";
import { siteLine } from "../../../../common/collegeSites.ts";
import {
	Leaders,
	AllPlays,
	FeedContext,
	Linescore,
	Logo,
	LinkButton,
	Switch,
	RecentGames,
	Section,
	Series,
	Standings,
	Bracket,
	TeamStatBars,
} from "./Gamecast.tsx";
import { FlowCharts } from "./FlowCharts.tsx";
import { GameStory } from "../../../components/LeagueHub/GameStory.tsx";
import {
	TopPlays,
	useTopPlays,
} from "../../../components/LeagueHub/TopPlays.tsx";
import { feedFromEvents, periodBoxScore } from "./replayFeed.ts";
import type { BoxPeriods } from "../../../components/PeriodPicker.tsx";
import {
	feedRows,
	periodLabel,
	type FeedEntry,
	type FeedRow,
} from "./playFeed.ts";
import { playSentence } from "./sentence.ts";
import { ShotChart } from "./ShotChart.tsx";
import { HighlightClip } from "./HighlightClip.tsx";
import { unpackShots, type ShotSpot } from "./shots.ts";
import { chartShots } from "../../../../common/shotSpots.ts";
import { GAME_S, winProb } from "../winProb.ts";
import { seriesLine } from "./seriesLine.ts";
import { spreadLine } from "../../../components/LeagueHub/spreadLine.ts";
import {
	MatchupBanner,
	bannerColors,
	matchupVars,
	useAllTeamColors,
} from "../../../components/TeamBanner.tsx";
import {
	Logo as HubLogo,
	colorwayVars,
} from "../../../components/LeagueHub/GameCard.tsx";
import { NationalTag } from "../../../components/NationalTag.tsx";
import {
	DOCK_ICONS,
	foldSections,
	RecapSections,
	type DockSection,
} from "./RecapDock.tsx";
import { BoxScorePhone, useIsPhone } from "./BoxScorePhone.tsx";
import { Lineups, OnOff, Rotations, WithStints } from "./LineupViews.tsx";

type Tab = "recap" | "box" | "plays" | "stats" | "flow";

const TABS: [Tab, string][] = [
	["recap", "Recap"],
	["box", "Box Score"],
	["plays", "Play-by-Play"],
	["stats", "Team Stats"],
	["flow", "Game Flow"],
];

const teamUrl = (t: any, season: number) =>
	helpers.leagueUrl(["roster", `${t.abbrev}_${t.tid}`, season]);

// THE SCORE, PINNED: once the game's banner scrolls up under the top bar, a
// slim bar of it held there - each side in its colors, the score, Final.
// (Its class written out whole - see MatchupBanner.)
const ScoreBarSide = ({
	t,
	season,
	shown,
	side,
	children,
}: {
	t: any;
	season: number;
	shown: boolean;
	side: 0 | 1;
	children: ReactNode;
}) => {
	const className = side === 0 ? "rsb-half rsb-0" : "rsb-half rsb-1";
	return t.tid >= 0 ? (
		<a
			className={`${className} lift-link`}
			href={teamUrl(t, season)}
			tabIndex={shown ? undefined : -1}
		>
			{children}
		</a>
	) : (
		<div className={className}>{children}</div>
	);
};

const ScoreBar = ({ boxScore }: { boxScore: any }) => {
	const [shown, setShown] = useState(false);
	useEffect(() => {
		const el = document.querySelector(".recap-header .mb-banner");
		if (!el || typeof IntersectionObserver === "undefined") {
			return;
		}
		const observer = new IntersectionObserver(
			([e]) => {
				setShown(!!e && !e.isIntersecting && e.boundingClientRect.top < 0);
			},
			{ rootMargin: "-60px 0px 0px 0px" },
		);
		observer.observe(el);
		return () => {
			observer.disconnect();
		};
	}, [boxScore.gid]);
	const [away, home] = teamsInDisplayOrder(boxScore.teams as [any, any]);
	const won = away.pts > home.pts ? 0 : home.pts > away.pts ? 1 : undefined;
	return (
		<div className="recap-scorebar-pin">
			<div
				className={
					shown ? "recap-scorebar recap-scorebar-on" : "recap-scorebar"
				}
				style={matchupVars(away.colors, home.colors)}
				aria-hidden={!shown}
			>
				{/* (Each side to its team.) */}
				<ScoreBarSide t={away} season={boxScore.season} shown={shown} side={0}>
					<Logo t={away} size={26} />
					<span className="rsb-abbrev">{away.abbrev}</span>
					<span className={won === 1 ? "rsb-pts rsb-lost" : "rsb-pts"}>
						{away.pts}
					</span>
				</ScoreBarSide>
				<div className="rsb-mid">{finalText(boxScore)}</div>
				<ScoreBarSide t={home} season={boxScore.season} shown={shown} side={1}>
					<span className={won === 0 ? "rsb-pts rsb-lost" : "rsb-pts"}>
						{home.pts}
					</span>
					<span className="rsb-abbrev">{home.abbrev}</span>
					<Logo t={home} size={26} />
				</ScoreBarSide>
			</div>
		</div>
	);
};

// "Final", "Final/OT", "Final/2OT".
const finalText = (boxScore: any) => {
	const ot = boxScore.overtimes ?? 0;
	return ot === 0 ? "Final" : ot === 1 ? "Final/OT" : `Final/${ot}OT`;
};

// One side of the score across the top: its logo and its name (both to the
// team), its record, its score - the winner's dark, the loser's grey, as a
// scoreboard has them.
const HeaderTeam = ({
	t,
	season,
	won,
	right,
}: {
	t: any;
	season: number;
	won: boolean;
	right?: boolean;
}) => {
	const real = t.tid >= 0;
	const link = (children: ReactNode, className?: string) =>
		real ? (
			<a href={teamUrl(t, season)} className={className}>
				{children}
			</a>
		) : (
			<span className={className}>{children}</span>
		);
	return (
		<div className={clsx("recap-team", { "recap-team-right": right })}>
			{link(<Logo t={t} size={64} />, "recap-team-logo")}
			<div className="recap-team-name">
				<RankTag rank={t.rank} seed={t.seed} />
				{link(
					<>
						{t.region} {t.name}
					</>,
				)}
				{t.won !== undefined && t.lost !== undefined ? (
					<div className="recap-record">{helpers.formatTeamRecord(t)}</div>
				) : null}
			</div>
			<div className={clsx("recap-score", { won })}>{t.pts}</div>
		</div>
	);
};

// The score by quarter, small, without the totals (the big scores are
// either side of it): for the middle of a phone's score line. In the game's
// banner, each team's line and side of the total after it, as a sportsbook
// lists them, the bets that hit in bold (on a phone, BoardLines instead).
const MiniLinescore = ({
	boxScore,
	bets,
}: {
	boxScore: any;
	bets?: BoardBets;
}) => {
	const regulation = boxScore.numPeriods ?? 4;
	const n = Math.max(
		boxScore.teams[0].ptsQtrs?.length ?? 0,
		boxScore.teams[1].ptsQtrs?.length ?? 0,
		regulation,
	);
	const labels = Array.from({ length: n }, (_, i) =>
		i < regulation
			? `${getPeriodName(regulation, true)}${i + 1}`
			: i === regulation
				? "OT"
				: `${i - regulation + 1}OT`,
	);
	return (
		<table className="recap-mini">
			<thead>
				<tr>
					<th />
					{labels.map((l) => (
						<th key={l}>{l}</th>
					))}
					{bets?.line ? (
						<th className="recap-mini-bet recap-mini-bet-first">Line</th>
					) : null}
					{bets?.total ? (
						<th
							className={clsx(
								"recap-mini-bet",
								!bets.line && "recap-mini-bet-first",
							)}
						>
							O/U
						</th>
					) : null}
				</tr>
			</thead>
			<tbody>
				{teamsInDisplayOrder(boxScore.teams as [any, any]).map((t, index) => {
					// (Away's row, then home's.)
					const row = index === 0 ? 0 : 1;
					return (
						<tr key={t.tid}>
							<th>{t.abbrev}</th>
							{labels.map((l, i) => (
								<td key={l}>{t.ptsQtrs?.[i] ?? "-"}</td>
							))}
							{bets?.line ? <BetCell bet={bets.line[row]} first /> : null}
							{bets?.total ? (
								<BetCell bet={bets.total[row]} first={!bets.line} />
							) : null}
						</tr>
					);
				})}
			</tbody>
		</table>
	);
};

// One team's side of a bet: the side that hit bright and bold, the other
// dim; a push, neither.
type Bet = { text: string; result: "hit" | "miss" | "push" };
type BoardBets = { line?: [Bet, Bet]; total?: [Bet, Bet] };

const BetCell = ({ bet, first }: { bet: Bet; first: boolean }) => (
	<td
		className={clsx(
			"recap-mini-bet",
			first && "recap-mini-bet-first",
			bet.result === "hit" && "recap-mini-hit",
			bet.result === "miss" && "recap-mini-miss",
		)}
		title={
			bet.result === "push" ? "Push" : bet.result === "hit" ? "Hit" : undefined
		}
	>
		{bet.text}
	</td>
);

const betResult = (margin: number): Bet["result"] =>
	margin > 0 ? "hit" : margin < 0 ? "miss" : "push";

// Each side's line (+2.5 / -2.5, or PK) and side of the total (O 224.5 /
// U 224.5), away's first, each as it stood at the tip.
const boardBets = (boxScore: any): BoardBets | undefined => {
	if (boxScore.exhibition) {
		return undefined;
	}
	const [away, home] = teamsInDisplayOrder(boxScore.teams as [any, any]);
	const bets: BoardBets = {};
	const raw = boxScore.spread;
	if (typeof raw === "number" && Number.isFinite(raw)) {
		// (Home's side, positive when home is favored.)
		const spread = roundHalf(raw);
		const diff = home.pts - away.pts - spread;
		const side = (points: number) =>
			points === 0
				? "PK"
				: `${points > 0 ? "+" : "-"}${Math.abs(points).toLocaleString("en-US", {
						maximumFractionDigits: 1,
					})}`;
		bets.line = [
			{ text: side(spread), result: betResult(-diff) },
			{ text: side(-spread), result: betResult(diff) },
		];
	}
	const total: number | undefined = boxScore.gamecast?.total;
	if (typeof total === "number") {
		const over = home.pts + away.pts - total;
		bets.total = [
			{ text: `O ${total}`, result: betResult(over) },
			{ text: `U ${total}`, result: betResult(-over) },
		];
	}
	return bets.line || bets.total ? bets : undefined;
};

// THE LINE AND THE TOTAL, on a phone, under the score by quarter (too
// narrow for them in it): each as it stood at the tip, and how the game went
// against it ("ATL -2.5 · ATL covered", "O/U 224.5 · Over").
const BoardLines = ({ boxScore }: { boxScore: any }) => {
	if (boxScore.exhibition) {
		return null;
	}
	const [away, home] = teamsInDisplayOrder(boxScore.teams as [any, any]);
	const rows: [string, string][] = [];
	const raw = boxScore.spread;
	if (typeof raw === "number" && Number.isFinite(raw)) {
		const spread = roundHalf(raw);
		const diff = home.pts - away.pts - spread;
		rows.push([
			spreadLine(spread, home.abbrev, away.abbrev) ?? "",
			diff === 0 ? "Push" : `${(diff > 0 ? home : away).abbrev} covered`,
		]);
	}
	const total: number | undefined = boxScore.gamecast?.total;
	if (typeof total === "number") {
		const sum = home.pts + away.pts;
		rows.push([
			`O/U ${total}`,
			sum === total ? "Push" : sum > total ? "Over" : "Under",
		]);
	}
	if (rows.length === 0) {
		return null;
	}
	return (
		<div className="recap-board-lines">
			{rows.map(([k, v]) => (
				<div key={k} className="recap-board-line">
					<span>{k}</span>
					<span className="recap-board-result">{v}</span>
				</div>
			))}
		</div>
	);
};

// A phone's side of it: logo, then the abbreviation over the score over the
// record - all on the one line with the score by quarter between them.
const PhoneTeam = ({
	t,
	season,
	won,
	right,
}: {
	t: any;
	season: number;
	won: boolean;
	right?: boolean;
}) => {
	const body = (
		<>
			<Logo t={t} size={34} />
			<div className="recap-phone-text">
				<div className="fw-bold lh-1">
					<RankTag rank={t.rank} seed={t.seed} />
					{t.abbrev}
				</div>
				<div className={clsx("recap-score", { won })}>{t.pts}</div>
				{t.won !== undefined && t.lost !== undefined ? (
					<div className="recap-record lh-1">{helpers.formatTeamRecord(t)}</div>
				) : null}
			</div>
		</>
	);
	return t.tid >= 0 ? (
		<a
			href={teamUrl(t, season)}
			className={clsx("recap-phone-team", { "recap-team-right": right })}
		>
			{body}
		</a>
	) : (
		<div className={clsx("recap-phone-team", { "recap-team-right": right })}>
			{body}
		</div>
	);
};

type NavProps = {
	boxScore: any;
	abbrev?: string;
	tid?: number;
	prevGid?: number;
	nextGid?: number;
	currentGidInList?: boolean;
};

// To the team's game before and after this one, and the replay: under the
// score (the refreshed look: each team's arrows in the banner instead).
const RecapNav = ({
	boxScore,
	abbrev,
	tid,
	prevGid,
	nextGid,
	currentGidInList,
}: NavProps) => {
	const prevUrl = helpers.leagueUrl([
		"game_log",
		abbrev === "special" ? abbrev : `${abbrev}_${tid}`,
		boxScore.season,
		prevGid,
	]);
	const replay =
		!boxScore.exhibition && boxScore.gid >= 0 ? (
			<>
				<WatchReplayButton gid={boxScore.gid} />
				<GameStoryButton gid={boxScore.gid} />
			</>
		) : null;
	const next = (
		<NextButton
			abbrev={abbrev}
			boxScore={boxScore}
			currentGidInList={currentGidInList}
			nextGid={nextGid}
			tid={tid}
		/>
	);
	return (
		<div className="recap-nav">
			<a
				className={clsx("btn btn-light-bordered btn-sm", {
					disabled: prevGid === undefined,
				})}
				href={prevUrl}
				data-no-scroll-reset
			>
				Prev
			</a>
			{replay}
			<div className="recap-next">{next}</div>
		</div>
	);
};

// A TEAM'S LEADERS IN THE GAME, small under its record in the banner: who
// had the most points, rebounds and assists ("PTS T. Jones 33"), each to his
// page.
const LEADER_STATS = [
	["pts", "PTS"],
	["trb", "REB"],
	["ast", "AST"],
] as const;
export const TeamLeaders = ({ t }: { t: any }) => {
	const players = (t.players ?? []) as any[];
	// (Rebounds kept as offensive and defensive.)
	const stat = (p: any, key: string) =>
		key === "trb" ? (p.trb ?? (p.orb ?? 0) + (p.drb ?? 0)) : (p[key] ?? 0);
	const lines = LEADER_STATS.map(([key, label]) => {
		const top = players.reduce<any>(
			(best, p) =>
				best === undefined || stat(p, key) > stat(best, key) ? p : best,
			undefined,
		);
		if (!top || !(stat(top, key) > 0)) {
			return null;
		}
		const words = String(top.name).trim().split(/\s+/);
		const short =
			words.length > 1
				? `${words[0]![0]}. ${words.slice(1).join(" ")}`
				: top.name;
		return (
			<div key={key} className="mb-lead">
				<span className="mb-lead-k">{label}</span>
				<a href={helpers.leagueUrl(["player", top.pid])}>{short}</a>
				<span className="mb-lead-v">{stat(top, key)}</span>
			</div>
		);
	}).filter(Boolean);
	return lines.length > 0 ? <>{lines}</> : null;
};

// A TEAM'S GAMES BEFORE AND AFTER THIS ONE, as two arrows at the foot of its
// half of the banner (where its stripes were): the one after, at its latest
// game this season, sims to its next (as BBGM's "Sim Next").
const TeamArrows = ({
	t,
	boxScore,
	nav,
}: {
	t: any;
	boxScore: any;
	nav: { prev?: number; next?: number } | undefined;
}) => {
	if (t.tid < 0 || !nav) {
		return null;
	}
	const team = `${t.abbrev}_${t.tid}`;
	return (
		<>
			<a
				className={clsx("mb-arrow mb-arrow-back", {
					disabled: nav.prev === undefined,
				})}
				href={
					nav.prev === undefined
						? undefined
						: helpers.leagueUrl(["game_log", team, boxScore.season, nav.prev])
				}
				title="Previous game"
				aria-label="Previous game"
				data-no-scroll-reset
			>
				<span className="tb-chevron" aria-hidden />
			</a>
			<NextButton
				arrow="mb-arrow"
				abbrev={t.abbrev}
				boxScore={boxScore}
				currentGidInList
				nextGid={nav.next}
				tid={t.tid}
			/>
		</>
	);
};

type DaySide = {
	tid: number;
	pts: number;
	won?: number;
	lost?: number;
	tied?: number;
	otl?: number;
	// His side's best game of it, by game score (see gameLog.ts).
	lead?: { pid: number; name: string; pts: number; trb: number; ast: number };
	// Its look that season, as the banner has it (and a school's rank going
	// in).
	abbrev?: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors?: string[];
	rank?: number;
};
type DayGame = {
	gid: number;
	teams: [DaySide, DaySide];
	overtimes?: number;
	// The pregame line: the home side's spread (above 0, home favored).
	spread?: number;
};
// "T. Jones" for Tyus Jones.
const shortName = (name: string) => {
	const words = name.trim().split(/\s+/);
	return words.length > 1
		? `${words[0]![0]}. ${words.slice(1).join(" ")}`
		: name;
};

// THE GAME'S DAY, under its banner, in one slim bar: the date ("Wed, Nov 4,
// 2009", or "2009 Day 45"), a tap to that day's Daily Schedule, and beside it
// all of that day's games when asked for - each a small card in the
// colorway of the Daily Schedule's (each half its team's colors, meeting on
// a slant: logo, team, record then, score; Final and the pregame line on the
// tab over the seam), each side's best game of it under its half, this one
// ringed, each to its page.
const DayGames = ({
	date,
	day,
	games,
	gid,
	season,
}: {
	date: string | undefined;
	day: number;
	games: DayGame[];
	gid: number;
	season: number;
}) => {
	const [open, setOpen] = useState(false);
	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	const allColors = useAllTeamColors(open);
	// (Its look that season, from the box score's own rules; today's, for a
	// game sent without one.)
	const lookOf = (side: DaySide) => {
		const cached = teamInfoCache[side.tid];
		return {
			abbrev: side.abbrev || cached?.abbrev || "?",
			logo:
				side.imgURL ||
				side.imgURLSmall ||
				cached?.imgURL ||
				cached?.imgURLSmall,
			colors: side.colors ?? allColors?.[side.tid],
		};
	};
	const label =
		date !== undefined
			? formatGameDate(date, "shortWithYear")
			: `${season} Day ${day}`;
	// (A college night's: the college Daily Schedule.)
	const dayUrl = helpers.leagueUrl(
		games.some((gm) => isSchoolTid(gm.teams[0].tid))
			? ["daily_schedule", season, day, "all", "college"]
			: ["daily_schedule", season, day],
	);
	const dateLink = (
		<a
			className="btn btn-light-bordered btn-sm recap-day-date"
			href={dayUrl}
			title="Daily Schedule"
		>
			{label}
		</a>
	);
	if (games.length < 2) {
		return <div className="recap-day recap-day-bar">{dateLink}</div>;
	}
	return (
		<div className="recap-day">
			<div className="btn-group recap-day-bar">
				{dateLink}
				<button
					type="button"
					className="btn btn-light-bordered btn-sm recap-day-toggle"
					aria-expanded={open}
					onClick={() => {
						setOpen(!open);
					}}
				>
					All games this day
					<span className={open ? "tb-caret recap-day-open" : "tb-caret"} />
				</button>
			</div>
			{open ? (
				<div className="recap-day-grid">
					{games.map((gm) => {
						// (Away on the left, as the banner has them.)
						const sides = [gm.teams[1], gm.teams[0]] as const;
						const looks = [lookOf(sides[0]), lookOf(sides[1])] as const;
						const lost =
							sides[0].pts === sides[1].pts
								? -1
								: sides[0].pts > sides[1].pts
									? 1
									: 0;
						const line = spreadLine(
							typeof gm.spread === "number" ? roundHalf(gm.spread) : undefined,
							looks[1].abbrev,
							looks[0].abbrev,
						);
						const ot = helpers.overtimeText(gm.overtimes, undefined);
						return (
							<a
								key={gm.gid}
								className={clsx("recap-day-game", gm.gid === gid && "current")}
								href={helpers.leagueUrl([
									"game_log",
									`${looks[0].abbrev}_${sides[0].tid}`,
									season,
									gm.gid,
								])}
								data-no-scroll-reset
							>
								<span
									className="recap-day-card"
									style={colorwayVars(looks[0].colors, looks[1].colors)}
								>
									{sides.map((side, i) => {
										const look = looks[i]!;
										const team = (
											<span
												key="team"
												className={clsx("recap-day-team", lost === i && "lost")}
											>
												<span className="recap-day-abbrev">
													<RankTag rank={side.rank} />
													{look.abbrev}
												</span>
												{side.won !== undefined && side.lost !== undefined ? (
													<span className="recap-day-rec">
														{helpers.formatRecord({
															won: side.won,
															lost: side.lost,
															tied: side.tied,
															otl: side.otl,
														})}
													</span>
												) : null}
											</span>
										);
										const pts = (
											<span
												key="pts"
												className={clsx("recap-day-pts", lost === i && "lost")}
											>
												{side.pts}
											</span>
										);
										const logo = (
											<span key="logo" className="recap-day-logo">
												<HubLogo
													url={look.logo}
													size={26}
													on={bannerColors(look.colors).bg}
												/>
											</span>
										);
										return (
											<span
												key={i}
												className={clsx(
													"recap-day-side",
													i === 0 ? "recap-day-away" : "recap-day-home",
												)}
											>
												{i === 0 ? [logo, team, pts] : [pts, team, logo]}
											</span>
										);
									})}
									<span className="recap-day-mid">
										<span className="recap-day-final">
											Final{ot ? `/${ot}` : ""}
										</span>
										{line ? (
											<span className="recap-day-spread" title="Pregame line">
												{line}
											</span>
										) : null}
									</span>
								</span>
								{sides.some((side) => side.lead) ? (
									<span
										className="recap-day-leads"
										title="Points / rebounds / assists"
									>
										{sides.map((side, i) => (
											<span key={i} className="recap-day-lead">
												{side.lead ? (
													<>
														<span className="recap-day-lead-name">
															{shortName(side.lead.name)}
														</span>
														<span className="recap-day-lead-line">
															{side.lead.pts}/{side.lead.trb}/{side.lead.ast}
														</span>
													</>
												) : null}
											</span>
										))}
									</span>
								) : null}
							</a>
						);
					})}
				</div>
			) : null}
		</div>
	);
};

const RecapHeader = ({
	boxScore,
	abbrev,
	tid,
	prevGid,
	nextGid,
	currentGidInList,
	teamNav,
	dayGames,
}: NavProps & {
	teamNav?: Record<number, { prev?: number; next?: number }>;
	dayGames?: DayGame[];
}) => {
	const { refreshedLook } = useLocal(["refreshedLook"]);
	const [away, home] = teamsInDisplayOrder(boxScore.teams as [any, any]);
	const winner =
		home.pts > away.pts ? home.tid : away.pts > home.pts ? away.tid : undefined;
	const season = boxScore.season;
	// (A college tournament game: its tournament, region and round.)
	const tourney: string | undefined =
		typeof boxScore.tourney === "string" ? boxScore.tourney : undefined;
	// (Its bracket: the tournament's own page.)
	const tourneyHref = helpers.leagueUrl(
		collegeTourneyUrlParts(
			season,
			typeof boxScore.tourneyPage === "string"
				? boxScore.tourneyPage
				: undefined,
		),
	);
	const series =
		tourney ??
		seriesLine(boxScore.gamecast, !!boxScore.playoffs, [away, home], true);
	const gameDay: number | undefined =
		typeof boxScore.day === "number" && !boxScore.exhibition
			? boxScore.day
			: undefined;
	// The date goes with the day's games under the banner, where they're
	// shown; otherwise in the banner.
	const dayBar = gameDay !== undefined && dayGames !== undefined;
	const tagDay = dayBar ? undefined : gameDay;
	const inSeries =
		boxScore.numGamesToWinSeries > 1 &&
		!!boxScore.teams[0]?.playoffs &&
		!!boxScore.teams[1]?.playoffs;
	// (To the bracket.)
	const seriesLink = series ? (
		<a
			className="recap-series"
			href={tourney ? tourneyHref : helpers.leagueUrl(["playoffs", season])}
		>
			{series}
		</a>
	) : null;
	return (
		<div className="recap-header">
			{refreshedLook ? (
				<>
					<MatchupBanner
						teams={[away, home]}
						numbers={[away.pts, home.pts]}
						won={winner === away.tid ? 0 : winner === home.tid ? 1 : undefined}
						// (BBGM's own: "DAL leads series 1-0", the team to its page, the
						// record to the bracket.)
						// The season and the day ("2024 Day 45", to that day's
						// schedule), and in the playoffs BBGM's own "DAL leads series
						// 1-0" by it (the team to its page, the record to the bracket).
						tag={
							tagDay !== undefined || inSeries || tourney ? (
								<span>
									{tagDay !== undefined ? (
										<a
											className="mb-tag-part"
											href={helpers.leagueUrl([
												"daily_schedule",
												season,
												tagDay,
											])}
										>
											{typeof boxScore.date === "string"
												? formatGameDate(boxScore.date, "shortWithYear")
												: `${season} Day ${tagDay}`}
										</a>
									) : null}
									{tagDay !== undefined && (inSeries || tourney) ? (
										<span className="mb-tag-dot"> · </span>
									) : null}
									{/* (The tournament, then its region and round: on a
									    phone, each on a line of its own.) */}
									{tourney
										? tourney.split(" · ").map((part, i, parts) =>
												i > 1 ? null : (
													<Fragment key={i}>
														{i > 0 ? (
															<span className="mb-tag-dot"> · </span>
														) : null}
														<a className="mb-tag-part" href={tourneyHref}>
															{i === 0 ? part : parts.slice(1).join(" · ")}
														</a>
													</Fragment>
												),
											)
										: null}
									{inSeries ? (
										<span className="mb-tag-part">
											<PlayoffRecord
												numGamesToWinSeries={boxScore.numGamesToWinSeries}
												season={season}
												t0={boxScore.teams[0]}
												t1={boxScore.teams[1]}
											/>
										</span>
									) : null}
								</span>
							) : undefined
						}
						status={
							<>
								{/* (A national game: its network, as on the broadcast's own
								    final.) */}
								{boxScore.national ? (
									<NationalTag
										className="mb-national"
										tag={boxScore.national}
									/>
								) : null}
								{finalText(boxScore)}
								{/* (Its replay and its story, those it has, by it.) */}
								{!boxScore.exhibition && boxScore.gid >= 0 ? (
									<>
										<WatchReplayButton
											gid={boxScore.gid}
											className="mb-replay"
										/>
										<GameStoryButton
											gid={boxScore.gid}
											className="mb-replay mb-story"
										/>
									</>
								) : null}
							</>
						}
						// (The score by quarter, with the line and the total in it.)
						extra={
							<div className="recap-board">
								<MiniLinescore boxScore={boxScore} bets={boardBets(boxScore)} />
								<BoardLines boxScore={boxScore} />
							</div>
						}
						navs={
							teamNav
								? [
										<TeamArrows
											key="away"
											t={away}
											boxScore={boxScore}
											nav={teamNav[away.tid]}
										/>,
										<TeamArrows
											key="home"
											t={home}
											boxScore={boxScore}
											nav={teamNav[home.tid]}
										/>,
									]
								: undefined
						}
						hrefs={[
							away.tid >= 0 ? teamUrl(away, season) : undefined,
							home.tid >= 0 ? teamUrl(home, season) : undefined,
						]}
						subs={[
							away.won !== undefined ? helpers.formatTeamRecord(away) : null,
							home.won !== undefined ? helpers.formatTeamRecord(home) : null,
						]}
						leaders={[
							<TeamLeaders key="away" t={away} />,
							<TeamLeaders key="home" t={home} />,
						]}
					/>
					{/* (A phone: under the banner instead - no room in its halves.) */}
					<div className="mb-leaders-row">
						<div className="mb-leaders">
							<TeamLeaders t={away} />
						</div>
						<div className="mb-leaders">
							<TeamLeaders t={home} />
						</div>
					</div>
					{dayBar ? (
						<DayGames
							date={
								typeof boxScore.date === "string" ? boxScore.date : undefined
							}
							day={gameDay}
							games={dayGames}
							gid={boxScore.gid}
							season={season}
						/>
					) : null}
				</>
			) : (
				<>
					<div className="recap-scoreline d-none d-md-flex">
						<HeaderTeam t={away} season={season} won={winner === away.tid} />
						<div className="recap-middle">
							<div className="recap-status">{finalText(boxScore)}</div>
							<Linescore boxScore={boxScore} />
							{seriesLink}
						</div>
						<HeaderTeam
							t={home}
							season={season}
							won={winner === home.tid}
							right
						/>
					</div>
					<div className="recap-phone d-md-none">
						<PhoneTeam t={away} season={season} won={winner === away.tid} />
						<div className="recap-phone-mid">
							<div className="recap-status">{finalText(boxScore)}</div>
							<MiniLinescore boxScore={boxScore} />
							{seriesLink}
						</div>
						<PhoneTeam
							t={home}
							season={season}
							won={winner === home.tid}
							right
						/>
					</div>
				</>
			)}
			{/* (The refreshed look: each team's arrows in the banner, the replay
			    by the status.) */}
			{refreshedLook ? null : (
				<RecapNav
					boxScore={boxScore}
					abbrev={abbrev}
					tid={tid}
					prevGid={prevGid}
					nextGid={nextGid}
					currentGidInList={currentGidInList}
				/>
			)}
		</div>
	);
};

// The story of the game (the game's note - an auto recap, or one written
// in): its first line the headline, the rest under it, names linked. It
// shows the headline and the first paragraph, the rest a tap away.
const RecapStory = ({ boxScore }: { boxScore: any }) => {
	const [open, setOpen] = useState(false);
	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	const note: string | undefined = boxScore.note?.trim();
	if (!note) {
		return null;
	}
	const links = buildRecapLinks(boxScore, teamInfoCache);
	const linked = links.length > 0 ? linkifyRecap(note, links) : note;
	const lines = linked.split("\n");
	const at = lines.findIndex((line) => line.trim() !== "");
	const headline = (at >= 0 ? lines[at]! : linked).replace(/^#+\s*/, "");
	const body =
		at >= 0
			? lines
					.slice(at + 1)
					.join("\n")
					.trim()
			: "";
	const cut = body.search(/\n\s*\n/);
	const lead = cut < 0 ? body : body.slice(0, cut);
	const rest = cut < 0 ? "" : body.slice(cut).trim();
	return (
		<Section>
			<div className="recap-headline">
				<Markdown>{headline}</Markdown>
			</div>
			{body ? (
				<div className="recap-body">
					<Markdown>{lead}</Markdown>
					{rest ? (
						<>
							{open ? null : (
								<button
									type="button"
									className="recap-more"
									onClick={() => {
										setOpen(true);
									}}
								>
									Read more
									<span className="tb-caret" />
								</button>
							)}
							<div
								className={open ? "recap-rest recap-rest-open" : "recap-rest"}
							>
								<Markdown>{rest}</Markdown>
							</div>
						</>
					) : null}
				</div>
			) : null}
		</Section>
	);
};

const signed = (x: number) => (x === 0 ? "PK" : x > 0 ? `+${x}` : `${x}`);

// The pregame line - each side's spread, its chance to win at the tip - and
// how the game went against it.
const Line = ({ boxScore }: { boxScore: any }) => {
	const raw = boxScore.spread;
	if (typeof raw !== "number" || !Number.isFinite(raw)) {
		return null;
	}
	// The predicted home margin (above 0, home favored), as it was quoted.
	const spread = roundHalf(raw);
	// (Over the game as long as it was, where it says.)
	const regS: number =
		boxScore.charts?.periodEnds?.[(boxScore.numPeriods ?? 4) - 1] ?? GAME_S;
	const pHome = winProb({ margin: 0, secs: regS, regS, spread: raw });
	const [away, home] = teamsInDisplayOrder(boxScore.teams as [any, any]);
	const diff = home.pts - away.pts - spread;
	const rows = [
		{ t: away, line: spread, p: 1 - pHome, covered: diff < 0 },
		{ t: home, line: -spread, p: pHome, covered: diff > 0 },
	];
	return (
		<Section title="Line">
			<table className="table table-sm gamecast-table recap-line">
				<thead>
					<tr>
						<th />
						<th>Spread</th>
						<th title="Its chance to win at the tip, from the spread">Win %</th>
						<th>ATS</th>
					</tr>
				</thead>
				<tbody>
					{rows.map(({ t, line, p, covered }) => (
						<tr key={t.tid}>
							<td>
								<div className="d-flex align-items-center gap-2">
									<Logo t={t} size={22} />
									<span className="fw-bold">{t.abbrev}</span>
									{t.won !== undefined ? (
										<span className="text-body-secondary">
											{helpers.formatTeamRecord(t)}
										</span>
									) : null}
								</div>
							</td>
							<td className="fw-bold">{signed(line)}</td>
							<td>{Math.round(100 * p)}%</td>
							<td
								className={clsx({
									"fw-bold text-success": covered,
									"text-body-secondary": !covered,
								})}
							>
								{diff === 0 ? "Push" : covered ? "Covered" : "Lost"}
							</td>
						</tr>
					))}
				</tbody>
			</table>
		</Section>
	);
};

const GameInfo = ({ boxScore }: { boxScore: any }) => {
	if (!boxScore.att && !boxScore.neutralSite) {
		return null;
	}
	return (
		<Section title="Game Info">
			<table className="table table-sm gamecast-table mb-0">
				<tbody>
					{boxScore.att ? (
						<tr>
							<td>Attendance</td>
							<td>{helpers.numberWithCommas(boxScore.att)}</td>
						</tr>
					) : null}
					{boxScore.site ? (
						<tr>
							<td>Site</td>
							<td>{siteLine(boxScore.site)}</td>
						</tr>
					) : boxScore.neutralSite ? (
						<tr>
							<td colSpan={2}>Played at a neutral site</td>
						</tr>
					) : null}
				</tbody>
			</table>
		</Section>
	);
};

export const GameRecap = ({
	boxScore,
	abbrev,
	tid,
	prevGid,
	nextGid,
	currentGidInList,
	Row,
	reactions,
	teamNav,
	dayGames,
}: {
	// Each team's games before and after this one, and all that day's games
	// (see gameLog's teamNav).
	teamNav?: Record<number, { prev?: number; next?: number }>;
	dayGames?: DayGame[];
	boxScore: any;
	abbrev?: string;
	tid?: number;
	prevGid?: number;
	nextGid?: number;
	currentGidInList?: boolean;
	// The box score's row (see GameLog).
	Row: unknown;
	// The posts about the game.
	reactions?: ReactNode;
}) => {
	const [tab, setTab] = useState<Tab>("recap");
	const info: GamecastInfo | undefined = boxScore.gamecast;
	const colors = sideColors(boxScore.teams);
	const { gender, refreshedLook, teamInfoCache } = useLocal([
		"gender",
		"refreshedLook",
		"teamInfoCache",
	]);
	// (A phone gets the box score a team at a time - see BoxScorePhone.)
	const isPhone = useIsPhone();

	// A saved replay's plays (see replayFeed): the play-by-play, its
	// highlights, the box score a quarter at a time - and any play, tapped,
	// opened in the replay right there.
	const [replay, setReplay] = useState<
		| {
				events: any[];
				initialBoxScore: any;
				shots: ShotSpot[];
				entries: FeedEntry[];
				rows: FeedRow[];
				ends: ReturnType<typeof feedFromEvents>["ends"];
		  }
		| undefined
	>();
	const gid: number = boxScore.gid;
	const hasReplay = !!boxScore.hasReplay;
	useEffect(() => {
		setReplay(undefined);
		if (!hasReplay) {
			return;
		}
		let live = true;
		(async () => {
			try {
				const got: any = await toWorker("main", "getReplayFeed", gid);
				if (!live || !got) {
					return;
				}
				const f = feedFromEvents(got.events, got.initialBoxScore, gender);
				setReplay({
					events: got.events,
					initialBoxScore: got.initialBoxScore,
					shots: chartShots(got.events) ?? unpackShots(got.shots),
					entries: f.entries,
					rows: feedRows([...f.entries].reverse()),
					ends: f.ends,
				});
			} catch {
				// No plays to show.
			}
		})();
		return () => {
			live = false;
		};
	}, [gid, hasReplay, gender]);
	const [period, setPeriod] = useState<number | "all">("all");
	// Each team's box score by the quarter (the refreshed look: picked by each
	// team's name - see PeriodPicker).
	const boxPeriods = useMemo((): BoxPeriods | undefined => {
		if (!replay || replay.ends.length <= 1) {
			return undefined;
		}
		return {
			labels: replay.ends.map(
				(_, k) =>
					periodLabel(k + 1, boxScore.numPeriods ?? 4, helpers.ordinal) ?? "",
			),
			boxOf: (k) => periodBoxScore(boxScore, replay.ends, k),
		};
	}, [replay, boxScore]);

	const names = useMemo(() => {
		const m = new Map<number, string>();
		for (const t of boxScore.teams) {
			for (const p of t.players ?? []) {
				m.set(p.pid, p.name);
			}
		}
		return m;
	}, [boxScore.teams]);
	const feed = useMemo(
		() => ({
			say: (row: FeedRow) =>
				playSentence({
					events: row.events as any[],
					finish: row.finish,
					name: (pid) => (pid === undefined ? undefined : names.get(pid)),
					teamName: (t) => {
						const team = boxScore.teams[t];
						return team ? `${team.region} ${team.name}` : undefined;
					},
				}),
			// The replay, opened just before the play (before the shot, for
			// one that is a shot and its result).
			open: replay
				? (row: FeedRow) => {
						const start = replay.entries[row.key - 1]?.cursor ?? 0;
						void realtimeUpdate([], helpers.leagueUrl(["live_game"]), {
							gidOneGame: gid,
							playByPlay: replay.events,
							replay: true,
							fromAction: true,
							startAt: start,
						});
					}
				: undefined,
			// Or played right there, under its row.
			clip:
				replay && __SPORT === "basketball"
					? (row: FeedRow) => (
							<HighlightClip
								game={replay}
								first={replay.entries[row.key - 1]?.cursor ?? 0}
								last={row.cursor!}
							/>
						)
					: undefined,
		}),
		[names, replay, gid, boxScore.teams],
	);
	const numPeriods = boxScore.numPeriods ?? 4;
	// Who was on the floor when (rotations, lineups, on/off): from the replay,
	// worked out only once one of them is shown (see WithStints).
	const stints = refreshedLook ? replay : undefined;
	// Its plays: all of them where it has a replay, its best ones where those
	// are still kept.
	const topPlays = useTopPlays(gid);
	const top =
		topPlays.length > 0 ? (
			<TopPlays plays={topPlays} season={boxScore.season} />
		) : undefined;
	const plays = replay ? (
		<AllPlays
			rows={replay.rows}
			teams={boxScore.teams}
			season={boxScore.season}
			numPeriods={numPeriods}
			top={top}
		/>
	) : top ? (
		<Section title="Top Plays">{top}</Section>
	) : undefined;
	const tabs = TABS.filter(([key]) => key !== "plays" || plays !== undefined);
	const shotChart =
		replay && replay.shots.length > 0 ? (
			<Section title="Shot Chart">
				<ShotChart
					spots={replay.shots}
					teams={boxScore.teams}
					colors={colors}
					names={names}
					plays={replay.entries}
					numPeriods={numPeriods}
					clip={feed.clip}
				/>
			</Section>
		) : null;

	// The page, top to bottom (see RecapDock): what each is called on the menu
	// at the foot of the window, and over it.
	const sections: (DockSection & {
		title?: string | null;
		body: ReactNode;
	})[] = [
		{
			id: "recap",
			label: "Recap",
			icon: DOCK_ICONS.recap,
			// (Its button to the very top of the window: the score banner over
			// the recap too.)
			toTop: true,
			// (Its leaders are in the banner over it.)
			body: (
				<div className="gamecast-narrow recap-centered">
					{boxScore.note &&
					!boxScore.teams.some((t: any) => isSchoolTid(t.tid)) ? (
						// The story as a page (a school's game: the article).
						<Section>
							<GameStory
								key={boxScore.gid}
								boxScore={boxScore}
								links={buildRecapLinks(boxScore, teamInfoCache)}
								order={
									teamsInDisplayOrder(boxScore.teams as [any, any]).map(
										(t: any) => t.tid,
									) as [number, number]
								}
							/>
						</Section>
					) : (
						<RecapStory key={boxScore.gid} boxScore={boxScore} />
					)}
				</div>
			),
		},
		{
			id: "box",
			label: "Box Score",
			icon: DOCK_ICONS.box,
			body: isPhone ? (
				<BoxScorePhone
					boxScore={boxScore}
					periods={boxPeriods}
					extraViews={stints ? [["rot", "Rotations"]] : undefined}
					extra={(v) =>
						v === "rot" && stints ? (
							<WithStints
								events={stints.events}
								initialBoxScore={stints.initialBoxScore}
							>
								{(s) => <Rotations boxScore={boxScore} stints={s} />}
							</WithStints>
						) : null
					}
				/>
			) : (
				<BoxScore
					boxScore={boxScore}
					periods={boxPeriods}
					Row={Row}
					forceRowUpdate
					sportState={undefined}
				/>
			),
		},
		{
			id: "stats",
			label: "Team Stats",
			icon: DOCK_ICONS.stats,
			body: (
				<div className="gamecast-narrow">
					<TeamStatBars boxScore={boxScore} colors={colors} full />
				</div>
			),
		},
		...(boxScore.charts
			? [
					{
						id: "flow",
						label: "Game Flow",
						icon: DOCK_ICONS.flow,
						body: (
							<>
								<FlowCharts
									boxScore={boxScore}
									colors={colors}
									plays={replay?.rows}
									onStart={feed.open}
								/>
								{/* (Its rotations, lineups and on/off: only where there is no
								    replay to work out ours from - see the sections below.) */}
								{replay ? null : <GameCharts boxScore={boxScore} restOnly />}
							</>
						),
					},
				]
			: []),
		...(shotChart
			? [
					{
						id: "shots",
						label: "Shot Chart",
						// (The chart has its own heading.)
						title: null,
						icon: DOCK_ICONS.shots,
						body: shotChart,
					},
				]
			: []),
		...(plays
			? [
					{
						id: "plays",
						label: "Plays",
						// (The plays have their own heading.)
						title: null,
						icon: DOCK_ICONS.plays,
						body: <div className="gamecast-narrow">{plays}</div>,
					},
				]
			: []),
		...(stints
			? [
					{
						id: "lineups",
						label: "Lineups",
						icon: DOCK_ICONS.lineups,
						body: (
							<WithStints
								events={stints.events}
								initialBoxScore={stints.initialBoxScore}
							>
								{(s) => <Lineups boxScore={boxScore} stints={s} />}
							</WithStints>
						),
					},
					{
						id: "onoff",
						label: "On/Off",
						title: "On/Off Impact",
						icon: DOCK_ICONS.onoff,
						body: (
							<WithStints
								events={stints.events}
								initialBoxScore={stints.initialBoxScore}
							>
								{(s) => <OnOff boxScore={boxScore} stints={s} />}
							</WithStints>
						),
					},
				]
			: []),
		{
			id: "info",
			label: "More",
			title: "More",
			icon: DOCK_ICONS.info,
			body: (
				<>
					{/* (The recent games under the line, so the two sides come out
					    about as long as each other.) */}
					<div className="recap-two">
						<div>
							<Line boxScore={boxScore} />
							<GameInfo boxScore={boxScore} />
							{info ? <RecentGames boxScore={boxScore} info={info} /> : null}
						</div>
						<div>
							{info ? (
								<>
									<Series boxScore={boxScore} info={info} />
									{info.bracket ? (
										<Bracket boxScore={boxScore} info={info} final />
									) : (
										<Standings boxScore={boxScore} info={info} final />
									)}
								</>
							) : null}
						</div>
					</div>
					{reactions}
					{boxScore.exhibition ? null : (
						<div className="mt-3">
							<Note
								key={boxScore.gid}
								initialNote={boxScore.note}
								info={{ type: "game", gid: boxScore.gid }}
								infoLink
								editOnly
								autoLink={buildRecapLinks(boxScore, teamInfoCache)}
							/>
						</div>
					)}
				</>
			),
		},
	];

	return (
		<FeedContext.Provider value={feed}>
			<div className="gamecast recap recap-game">
				{/* (Over the game's banner: pinned already by the time it shows -
				    the banner scrolled away - not partway down the page.) */}
				{refreshedLook ? <ScoreBar boxScore={boxScore} /> : null}
				<RecapHeader
					boxScore={boxScore}
					abbrev={abbrev}
					tid={tid}
					prevGid={prevGid}
					nextGid={nextGid}
					currentGidInList={currentGidInList}
					teamNav={teamNav}
					dayGames={dayGames}
				/>
				{refreshedLook ? (
					<>
						<RecapSections
							sections={foldSections(
								// (No heading over each - the menu says where you are -
								// and the rest of it, the line and the standings, at the
								// foot of the page: see below.)
								sections
									.filter((x) => x.id !== "info")
									.map((x) => ({ ...x, title: null })),
								[
									["lineups", "onoff", "On/Off Impact"],
									// (The shot chart under the game flow, its button's:
									// it has its own heading.)
									["flow", "shots", null],
								],
								{ stats: "Stats", shots: "Shots" },
							)}
						/>
						{/* (The line, the series, the standings and the rest: at the
						    foot of the page, after the game itself.) */}
						<div className="recap-section recap-foot">
							{sections.find((x) => x.id === "info")?.body}
						</div>
					</>
				) : (
					<>
						<div className="gamecast-tabs" role="tablist">
							{tabs.map(([key, label]) => (
								<button
									key={key}
									type="button"
									role="tab"
									aria-selected={tab === key}
									className={clsx({ active: tab === key })}
									onClick={() => setTab(key)}
								>
									{label}
								</button>
							))}
						</div>
						<div className="gamecast-content">
							{tab === "recap" ? (
								<>
									<div className="recap-grid">
										<div className="recap-mid">
											<RecapStory key={boxScore.gid} boxScore={boxScore} />
											{boxScore.charts ? (
												<Section title="Game Flow">
													<FlowCharts
														boxScore={boxScore}
														colors={colors}
														plays={replay?.rows}
														onStart={feed.open}
													/>
												</Section>
											) : null}
											{shotChart}
										</div>
										<div className="recap-left">
											<Section
												title="Game Leaders"
												action={
													<LinkButton onClick={() => setTab("box")}>
														Box score
													</LinkButton>
												}
											>
												<Leaders boxScore={boxScore} />
											</Section>
											<Section
												title="Team Stats"
												action={
													<LinkButton onClick={() => setTab("stats")}>
														Full team stats
													</LinkButton>
												}
											>
												<TeamStatBars boxScore={boxScore} colors={colors} />
											</Section>
										</div>
										<div className="recap-right">
											<Line boxScore={boxScore} />
											{info ? (
												<>
													<Series boxScore={boxScore} info={info} />
													{info.bracket ? (
														<Bracket boxScore={boxScore} info={info} final />
													) : (
														<Standings boxScore={boxScore} info={info} final />
													)}
													<RecentGames boxScore={boxScore} info={info} />
												</>
											) : null}
											<GameInfo boxScore={boxScore} />
										</div>
									</div>
									{reactions}
								</>
							) : tab === "box" ? (
								<>
									{replay && replay.ends.length > 1 ? (
										<div className="mb-2">
											<Switch
												options={[
													["all", "Game"] as [number | "all", string],
													...replay.ends.map(
														(_, k) =>
															[
																k,
																periodLabel(
																	k + 1,
																	numPeriods,
																	helpers.ordinal,
																) ?? "",
															] as [number | "all", string],
													),
												]}
												value={period}
												onChange={setPeriod}
											/>
										</div>
									) : null}
									<BoxScore
										key={String(period)}
										boxScore={
											replay && period !== "all"
												? periodBoxScore(boxScore, replay.ends, period)
												: boxScore
										}
										Row={Row}
										forceRowUpdate
										sportState={undefined}
									/>
								</>
							) : tab === "plays" && plays ? (
								<div className="gamecast-narrow">
									{shotChart}
									{plays}
								</div>
							) : tab === "stats" ? (
								<div className="gamecast-narrow">
									<Section title="Team Stats">
										<TeamStatBars boxScore={boxScore} colors={colors} full />
									</Section>
									<Section title="Four Factors">
										<FourFactors teams={teamsInDisplayOrder(boxScore.teams)} />
									</Section>
								</div>
							) : (
								<>
									{boxScore.charts ? (
										<Section title="Game Flow">
											<FlowCharts
												boxScore={boxScore}
												colors={colors}
												plays={replay?.rows}
												onStart={feed.open}
											/>
										</Section>
									) : null}
									<GameCharts boxScore={boxScore} restOnly />
								</>
							)}
							{boxScore.exhibition ? null : (
								<div className="mt-3">
									<Note
										key={boxScore.gid}
										initialNote={boxScore.note}
										info={{ type: "game", gid: boxScore.gid }}
										infoLink
										editOnly
										autoLink={buildRecapLinks(boxScore, teamInfoCache)}
									/>
								</div>
							)}
						</div>
					</>
				)}
			</div>
		</FeedContext.Provider>
	);
};
