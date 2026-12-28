import clsx from "clsx";
import { formatTip } from "../../../common/tipTimes.ts";
import { schoolConfRecord } from "../../../common/collegeTypes.ts";
import type { CSSProperties, ReactNode } from "react";
import type { NationalTag as NationalTagType } from "../../../common/types.ts";
import { showTeamOvr } from "../../../common/teamRatings.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { NationalTag } from "../NationalTag.tsx";
import { BetLink } from "../Sportsbook/BetLink.tsx";
import { bannerColors, useAllTeamColors } from "../TeamBanner.tsx";
import {
	Face,
	Logo,
	PhonePlayers,
	RankTag,
	SeriesTag,
	seriesUrl,
	Side,
	tourneyUrl,
	useBrand,
	type GameCardTeam,
	type PhonePlayer,
} from "./GameCard.tsx";
import { seriesLine } from "./seriesLine.ts";
import { spreadLine } from "./spreadLine.ts";
import { useHubContext } from "./hubTeams.ts";

// A GAME STILL TO BE PLAYED, on the played game's card (GameCard): each
// team's colors at its end, its city and name - and where a played game has
// its score, its record, with its overall beside it; each end, and its words,
// a link to that team's page. Between them, the line (under its network, if
// it's on one); hung from the top, a playoff game's number and its series
// going in (a link to the series' page); hung from the foot, watch it or sim it; beside it all (on a
// phone, under it), each team's best player.

export type UpcomingCardTeam = {
	tid: number;
	// (An All-Star side's, no team of the league's.)
	branding?: GameCardTeam["branding"];
	ovr?: number;
	won?: number;
	lost?: number;
	tied?: number;
	otl?: number;
	// (Its wins in the series, going in.)
	playoffs?: { seed: number; won?: number };
	// A school's place in the Top 25 (the college Daily Schedule).
	rank?: number;
	// Its seed in a college tournament game, in the rank's place.
	seed?: number;
	// And its conference record.
	wonConf?: number;
	lostConf?: number;
};

export type UpcomingCardGame = {
	gid: number;
	season: number;
	// Home's side, positive when home is favored (see getUpcoming).
	spread?: number;
	total?: number;
	// A college game's: the favorite's chance to win, in percent.
	winProb?: number;
	national?: NationalTagType;
	// When it tips (ScheduleGame.tip).
	tip?: number;
	// A college tournament game's tournament, region and round, and its
	// tournament's page (collegeLevel/tourneyGames.ts).
	tourney?: string;
	tourneyPage?: string;
	// A playoff game's: the wins its series takes.
	numGamesToWinSeries?: number;
	// A playoff game on the round's plan, not yet on the schedule: its number
	// in the series, and whether it may not be needed.
	planned?: { number?: number; ifNecessary: boolean };
	teams: [UpcomingCardTeam, UpcomingCardTeam];
};

// Watch it or sim it, where this device can.
export type UpcomingCardActions = {
	// The user's own team's game.
	own: boolean;
	disabled: boolean;
	// Why not, when disabled.
	title?: string;
	onWatch: () => void;
	onSim: () => void;
};

export const recordOf = (t: UpcomingCardTeam) =>
	t.playoffs
		? `No. ${t.playoffs.seed}`
		: t.won !== undefined && t.lost !== undefined
			? helpers.formatRecord({ ...t, won: t.won, lost: t.lost })
			: undefined;

// A team's page, for its season.
const teamUrl = (t: { tid: number }, abbrev: string, season: number) =>
	helpers.leagueUrl(["roster", `${abbrev}_${t.tid}`, season]);

const UpcomingWords = ({
	t,
	side,
	showOvr,
	season,
}: {
	t: UpcomingCardTeam;
	side: "away" | "home";
	// (Not where the league hides team ratings.)
	showOvr: boolean;
	season: number;
}) => {
	const brand = useBrand(t);
	const record = recordOf(t);
	const conf = t.playoffs ? undefined : schoolConfRecord(t);
	// (Its city, name and record one link to its page.)
	return (
		<a
			className={clsx(
				"lh-gc-team",
				side === "home" ? "lh-gc-team-home" : "lh-gc-team-away",
			)}
			href={teamUrl(t, brand.abbrev, season)}
		>
			<div className="lh-gc-region">
				<RankTag rank={t.rank} seed={t.seed} />
				{brand.region}
			</div>
			<div
				className={clsx("lh-gc-name", {
					"lh-gc-name-long": brand.name.length >= 8,
					"lh-gc-name-xlong": brand.name.length >= 11,
				})}
			>
				{brand.name}
			</div>
			<div className="lh-gc-scoreline">
				{record ? <div className="lh-gc-up-record">{record}</div> : null}
				{/* (A school's conference record, small under its record.) */}
				{conf !== undefined ? <div className="lh-gc-record">{conf}</div> : null}
				{showOvr && t.ovr !== undefined ? (
					<div className="lh-gc-record">{t.ovr} ovr</div>
				) : null}
			</div>
		</a>
	);
};

// A team's best player going in: his overall and his averages.
export const ToWatch = ({
	t,
	p,
	season,
}: {
	t: UpcomingCardTeam;
	p: any;
	season: number;
}) => {
	const { challengeNoRatings } = useLocal(["challengeNoRatings"]);
	const brand = useBrand(t);
	if (!p) {
		return null;
	}
	const name: string = p.name ?? "";
	const space = name.indexOf(" ");
	const first = space > 0 ? name.slice(0, space) : "";
	const last = space > 0 ? name.slice(space + 1) : name;
	const cols: [string, string][] = [
		// (No player ratings in a no-ratings league.)
		...(challengeNoRatings
			? []
			: [[String(p.ratings?.ovr ?? ""), "OVR"] as [string, string]]),
		[(p.stats?.pts ?? 0).toFixed(1), "PTS"],
		[(p.stats?.trb ?? 0).toFixed(1), "REB"],
		[(p.stats?.ast ?? 0).toFixed(1), "AST"],
	];
	return (
		<div className="lh-gc-team-leaders">
			<span className="lh-gc-leader-logo">
				<Logo url={brand.smallLogo} size={18} />
			</span>
			<div className="lh-gc-team-players">
				<div className="lh-gc-leader">
					<a
						className="lh-gc-player lift-link"
						href={helpers.leagueUrl(["player", p.pid])}
					>
						<Face pid={p.pid} season={season} />
						<span className="lh-gc-leader-name">
							<span className="lh-gc-first">{first}</span>
							<span className="lh-gc-last">{last}</span>
						</span>
					</a>
					<div className="lh-gc-stats">
						{cols.map(([value, label]) => (
							<div key={label} className="lh-gc-stat">
								<b>{value}</b>
								<span>{label}</span>
							</div>
						))}
					</div>
				</div>
			</div>
		</div>
	);
};

// A team's best player going in, with his averages (a phone's line under
// the card).
export const toWatchLine = (p: any): PhonePlayer | undefined =>
	p
		? {
				p,
				cols: [
					[(p.stats?.pts ?? 0).toFixed(1), "PTS"],
					[(p.stats?.trb ?? 0).toFixed(1), "REB"],
					[(p.stats?.ast ?? 0).toFixed(1), "AST"],
				],
			}
		: undefined;

export const PlayIcon = () => (
	<svg viewBox="0 0 10 10" aria-hidden="true">
		<path d="M2 1.2v7.6L8.6 5z" fill="currentColor" />
	</svg>
);

export const SimIcon = () => (
	<svg viewBox="0 0 12 10" aria-hidden="true">
		<path d="M0.8 1.2v7.6L5.8 5zM6 1.2v7.6L11 5z" fill="currentColor" />
	</svg>
);

// (Its spread, the way to bet on it - once it's sure to be played.)
const UpcomingBet = ({
	children,
	game,
}: {
	children: ReactNode;
	game: UpcomingCardGame;
}) => (game.planned ? children : <BetLink gid={game.gid}>{children}</BetLink>);

export const UpcomingCard = ({
	game,
	players,
	actions,
	when,
	seriesLink = true,
}: {
	game: UpcomingCardGame;
	// Each team's best player, home first (see getTopPlayers).
	players?: [any, any];
	actions?: UpcomingCardActions;
	// "Today", or the day it's on: shown only when there's no line.
	when: string;
	// (Not on the series' own page.)
	seriesLink?: boolean;
}) => {
	const {
		challengeNoRatings,
		hideTeamRatings,
		season: currentSeason,
	} = useLocal(["challengeNoRatings", "hideTeamRatings", "season"]);
	const season = game.season ?? currentSeason;
	const showOvr = showTeamOvr({ challengeNoRatings, hideTeamRatings });
	const colors = useAllTeamColors();
	const [home, away] = game.teams;
	const homeBrand = useBrand(home);
	const awayBrand = useBrand(away);
	const line = spreadLine(game.spread, homeBrand.abbrev, awayBrand.abbrev);
	const series: [string, string | undefined] | undefined = game.tourney
		? [game.tourney, undefined]
		: game.planned
			? game.planned.number !== undefined
				? [
						`Game ${game.planned.number}`,
						game.planned.ifNecessary ? "If necessary" : undefined,
					]
				: undefined
			: home.playoffs?.won !== undefined && away.playoffs?.won !== undefined
				? seriesLine({
						won: [home.playoffs.won, away.playoffs.won],
						abbrevs: [homeBrand.abbrev, awayBrand.abbrev],
						toWin: game.numGamesToWinSeries,
						upcoming: true,
					})
				: undefined;
	const hasTotal = game.total !== undefined;
	// Over the line, its tip and its network; with neither and no line at
	// all, when it is.
	const tip =
		game.tip !== undefined ? (
			<span className="lh-gc-tip">{formatTip(game.tip)} ET</span>
		) : null;
	const heading =
		tip || game.national ? (
			<>
				{tip}
				{game.national ? <NationalTag tag={game.national} /> : null}
			</>
		) : line || hasTotal ? null : (
			when
		);

	const hub = useHubContext();
	const awayColors = hub?.teams[away.tid]?.colors ?? colors?.[away.tid];
	const homeColors = hub?.teams[home.tid]?.colors ?? colors?.[home.tid];
	const a = bannerColors(awayColors);
	const h = bannerColors(homeColors);
	const halves = {
		"--gc-a-bg": a.bg,
		"--gc-a-fg": a.fg,
		"--gc-h-bg": h.bg,
		"--gc-h-fg": h.fg,
	} as CSSProperties;

	return (
		<div className="lh-gc lh-gc-upcoming">
			<div className="lh-gc-row">
				<div className="lh-gc-main">
					<div
						className={clsx(
							"lh-gc-card",
							actions && "lh-gc-has-acts",
							series && "lh-gc-has-series",
							game.tourney && "lh-gc-has-tourney",
						)}
						style={halves}
					>
						<Side
							t={away}
							side="away"
							colors={awayColors}
							logo={awayBrand.logo}
							href={teamUrl(away, awayBrand.abbrev, season)}
							label={`${awayBrand.region} ${awayBrand.name}`}
						/>
						<UpcomingWords
							t={away}
							side="away"
							showOvr={showOvr}
							season={season}
						/>
						{/* Its number and the series, on a tag hung from the top over
						the seam, as on a played game's card. */}
						{series ? (
							<SeriesTag
								text={series[1] ? `${series[0]} · ${series[1]}` : series[0]}
								href={
									game.tourney
										? tourneyUrl(season, game.tourneyPage)
										: seriesLink
											? seriesUrl(
													season,
													{ tid: home.tid, abbrev: homeBrand.abbrev },
													{ tid: away.tid, abbrev: awayBrand.abbrev },
												)
											: undefined
								}
								title={game.tourney ? "Bracket" : undefined}
							/>
						) : null}
						<div className={clsx("lh-gc-mid", !heading && "lh-gc-mid-lines")}>
							{heading ? (
								<div className="lh-gc-final lh-gc-when">{heading}</div>
							) : null}
							{line ? (
								<div
									className="lh-gc-line"
									title={
										game.winProb !== undefined
											? "Spread (chance to win)"
											: "Spread"
									}
								>
									<UpcomingBet game={game}>
										{line}
										{/* (Under the spread on a narrow card.) */}
										{game.winProb !== undefined && line !== "PK" ? (
											<span className="lh-gc-line-pct">
												{` (${game.winProb}%)`}
											</span>
										) : null}
									</UpcomingBet>
								</div>
							) : null}
							{hasTotal ? (
								<div
									className={clsx("lh-gc-line", line && "lh-gc-line-2")}
									title="Over/under"
								>
									O/U {game.total}
								</div>
							) : null}
						</div>
						<UpcomingWords
							t={home}
							side="home"
							showOvr={showOvr}
							season={season}
						/>
						<Side
							t={home}
							side="home"
							colors={homeColors}
							logo={homeBrand.logo}
							href={teamUrl(home, homeBrand.abbrev, season)}
							label={`${homeBrand.region} ${homeBrand.name}`}
						/>
						{/* Watch or sim it, on a tab hung from the foot over the seam. */}
						{actions ? (
							<div
								className={clsx("lh-gc-acts", actions.own && "lh-gc-acts-own")}
								title={actions.title}
							>
								<button
									type="button"
									disabled={actions.disabled}
									onClick={actions.onWatch}
								>
									<PlayIcon />
									Watch
								</button>
								<button
									type="button"
									disabled={actions.disabled}
									onClick={actions.onSim}
								>
									<SimIcon />
									Sim
								</button>
							</div>
						) : null}
					</div>
					<PhonePlayers
						away={toWatchLine(players?.[1])}
						home={toWatchLine(players?.[0])}
						season={season}
					/>
				</div>
				<div className="lh-gc-leaders">
					<ToWatch t={away} p={players?.[1]} season={season} />
					<ToWatch t={home} p={players?.[0]} season={season} />
				</div>
			</div>
		</div>
	);
};
