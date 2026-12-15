import { ResponsiveTableWrapper } from "./ResponsiveTableWrapper.tsx";
import { RankTag } from "./SchoolRank.tsx";
import { SafeHtml } from "../components/SafeHtml.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import { sortByStats, StatsHeader } from "./BoxScore.football.tsx";
import { useState } from "react";
import { useLocal } from "../util/local.ts";
import {
	canHideBoxScoreTeam,
	getHideOtherBoxScore,
	orderBoxScoreTeams,
	setHideOtherBoxScore,
} from "../util/liveBoxScoreLayout.ts";
import { useBoxScoreSortBys } from "./useBoxScoreSortBys.ts";
import { teamsInDisplayOrder } from "../util/boxScoreDisplayOrder.ts";
import { isAllStarTid } from "../../common/specialGames.ts";
import {
	PeriodPicker,
	teamsInPeriod,
	type BoxPeriods,
	type PeriodPick,
} from "./PeriodPicker.tsx";
import { getColAlignClass } from "../util/getColAlignClass.ts";
import { formatBoxScoreStat } from "./BoxScoreRow.basketball.tsx";

// WHO DIDN'T PLAY, in a game that's over, as one line: "DNP Devin Carter,
// Amari Williams (coach's decision); Trey Jemison (sprained ankle)" - each
// reason once, its men before it.
export const DnpText = ({
	exhibition,
	players,
}: {
	exhibition?: boolean;
	players: any[];
}) => {
	const groups: [string, any[]][] = [];
	for (const p of players) {
		const why =
			!p.injury || p.injury.gamesRemaining === 0 || p.injury.playingThrough
				? "coach's decision"
				: String(p.injury.type).toLowerCase();
		const group = groups.find(([w]) => w === why);
		if (group) {
			group[1].push(p);
		} else {
			groups.push([why, [p]]);
		}
	}
	return (
		<span className="bs-dnp-text">
			<b className="bs-dnp-label">DNP</b>
			{groups.map(([why, men], i) => (
				<span key={why}>
					{i > 0 ? "; " : " "}
					{men.map((p, j) => (
						<span key={p.pid}>
							{j > 0 ? ", " : null}
							{exhibition ? (
								p.name
							) : (
								<a href={helpers.leagueUrl(["player", p.pid])}>{p.name}</a>
							)}
						</span>
					))}{" "}
					<span className="text-body-secondary">({why})</span>
				</span>
			))}
		</span>
	);
};

const StatsTable = ({
	gid,
	Row,
	exhibition,
	forceRowUpdate,
	liveGameInProgress,
	numPlayersOnCourt,
	season,
	showHighlights,
	t,
}: {
	gid?: number;
	Row: any;
	exhibition?: boolean;
	forceRowUpdate: boolean;
	liveGameInProgress: boolean;
	numPlayersOnCourt: number;
	season: number;
	showHighlights?: boolean;
	t: any;
}) => {
	const stats = [
		// Game score leads, ahead of minutes: it's the one-number summary of the
		// line that follows, so it reads better at the front than tacked on the end.
		"gmsc",
		"min",
		"pts",
		"trb",
		"ast",
		"fg",
		"tp",
		"ft",
		"orb",
		"tov",
		"stl",
		"blk",
		"ba",
		"pf",
		"pm",
	];
	const cols = getCols(
		stats.map((stat) => `stat:${stat}`),
		{
			"stat:fg": {
				desc: "Field Goals",
			},
			"stat:tp": {
				desc: "Three Pointers",
			},
			"stat:ft": {
				desc: "Free Throws",
			},
		},
	);
	const colAlignClasses = cols.map(getColAlignClass);

	const { onClick, sortBys } = useBoxScoreSortBys({ cols });

	// This is used for two purposes - keeping injured/DNP at the bottom while sorting, and also sorting in general for live sim (was too hard to account for this stuff in default sort from backend)
	const playersActiveOrPlayed = [];
	const playersInjuredOrDNP = [];
	for (const p of t.players) {
		let addToHealthy;
		if (liveGameInProgress) {
			addToHealthy =
				p.injury.gamesRemaining === 0 || p.min > 0 || p.injury.playingThrough;
		} else {
			addToHealthy = p.min > 0;
		}

		if (addToHealthy) {
			playersActiveOrPlayed.push(p);
		} else {
			playersInjuredOrDNP.push(p);
		}
	}

	if (sortBys.length > 0) {
		playersActiveOrPlayed.sort(
			sortByStats(stats, undefined, sortBys, (p, stat) => {
				if (stat === "trb") {
					return p.orb + p.drb;
				}

				if (stat === "gmsc") {
					return helpers.gameScore(p);
				}

				if (stat === "fg" || stat === "ft" || stat === "tp") {
					// Sort by FGM, FGM/FGA (+1 for divide by 0 and so 100% doesn't roll over), and # attempts (lower is better)
					return (
						p[stat] +
						p[stat] / (p[`${stat}a`] + 1) +
						(1000 - p[`${stat}a`]) / 1000
					);
				}

				return p[stat];
			}),
		);
	}

	const allStarGame = isAllStarTid(t.tid);
	// A game that's over: who didn't play is one line under the men who did,
	// not a row each (Alex: the most on the screen in the least room).
	const dnpLine = !liveGameInProgress && playersInjuredOrDNP.length > 0;
	const players = dnpLine
		? playersActiveOrPlayed
		: [...playersActiveOrPlayed, ...playersInjuredOrDNP];
	const numCols =
		2 +
		(typeof t.players[0]?.abbrev === "string" ? 1 : 0) +
		stats.length +
		(showHighlights ? 1 : 0);
	return (
		<ResponsiveTableWrapper>
			<table className="table table-striped table-borderless table-sm table-hover sticky-x">
				<thead>
					<tr>
						<th>Name</th>
						{typeof t.players[0]?.abbrev === "string" ? <th>Team</th> : null}
						<th>Pos</th>
						<StatsHeader
							cols={cols}
							onClick={onClick}
							sortBys={sortBys}
							sortable={t.players.length > 1}
						/>
						{showHighlights ? <th title="Player highlights" /> : null}
					</tr>
				</thead>
				<tbody>
					{players.map((p, i) => (
						<Row
							allStarGame={allStarGame}
							key={p.pid}
							exhibition={exhibition}
							gid={gid}
							lastStarter={sortBys.length === 0 && i + 1 === numPlayersOnCourt}
							liveGameInProgress={liveGameInProgress}
							p={p}
							forceUpdate={forceRowUpdate}
							season={season}
							showHighlights={showHighlights}
							colAlignClasses={colAlignClasses}
							stats={stats}
						/>
					))}
					{dnpLine ? (
						<tr className="bs-dnp">
							<td colSpan={numCols}>
								<DnpText
									exhibition={exhibition}
									players={playersInjuredOrDNP}
								/>
							</td>
						</tr>
					) : null}
				</tbody>
				<tfoot>
					<tr>
						<th>Total</th>
						<th />
						{typeof t.players[0]?.abbrev === "string" ? <th /> : null}
						{stats.map((stat, i) => {
							let value;
							if (stat === "min") {
								value = Number.isInteger(t.min) ? t.min : t.min.toFixed(1);
							} else if (stat !== "pm" && stat !== "gmsc") {
								value = formatBoxScoreStat(t, stat);
							}
							return (
								<th className={colAlignClasses[i]} key={stat}>
									{value}
								</th>
							);
						})}
						{showHighlights ? <th /> : null}
					</tr>
					<tr>
						{/* Pos, game score, minutes, points, rebounds, assists */}
						<th>Percentages</th>
						<th />
						{typeof t.players[0]?.abbrev === "string" ? <th /> : null}
						{stats.map((stat, i) => {
							let value;
							if (stat === "fg" || stat === "tp" || stat === "ft") {
								value = `${helpers.roundStat((100 * t[stat]) / t[`${stat}a`], `${stat}p`)}%`;
							}
							return (
								<th className={colAlignClasses[i]} key={stat}>
									{value}
								</th>
							);
						})}
						{showHighlights ? <th /> : null}
					</tr>
				</tfoot>
			</table>
		</ResponsiveTableWrapper>
	);
};

const BoxScore = ({
	boxScore,
	Row,
	forceRowUpdate,
	periods,
}: {
	boxScore: any;
	Row: unknown;
	forceRowUpdate: boolean;
	// Each team's by the quarter too, picked by its name (see PeriodPicker).
	periods?: BoxPeriods;
}) => {
	const [picks, setPicks] = useState<Record<number, PeriodPick>>({});
	// Historical games will have boxScore.won.name and boxScore.lost.name so use that for ordering, but live games
	// won't. This is hacky, because the existence of this property is just a historical coincidence, and maybe it'll
	// change in the future.
	const liveGameSim = boxScore.won?.name === undefined;
	const liveGameInProgress = liveGameSim && !boxScore.gameOver;

	// Whose device this is: his own team's box score on top, live or looked
	// back at in the game log (the owner, 2026-11-19).
	const { userTid } = useLocal(["userTid"]);
	const [hideOther, setHideOther] = useState(getHideOtherBoxScore);

	// Stored home first; shown away first, then this device's team hoisted.
	const displayOrder = teamsInDisplayOrder(boxScore.teams as [any, any]);
	const teams = orderBoxScoreTeams(displayOrder, userTid);

	return (
		<>
			{teams.map((t: any, i: number) => {
				const hideable = canHideBoxScoreTeam({
					tid: t.tid,
					userTid,
					liveGameInProgress,
				});
				const hidden = hideable && hideOther;

				return (
					<div
						key={t.abbrev}
						className="mb-3"
						id={i === 0 ? "scroll-team-1" : "scroll-team-2"}
						style={{
							scrollMarginTop: 76,
						}}
					>
						<h2 className="d-flex align-items-center gap-2">
							<span>
								<RankTag rank={t.rank} />
								{t.tid >= 0 ? (
									<a
										href={helpers.leagueUrl([
											"roster",
											`${t.abbrev}_${t.tid}`,
											boxScore.season,
										])}
									>
										{t.season !== undefined ? `${t.season} ` : null}
										{t.region} {t.name}
									</a>
								) : (
									<>
										{t.season !== undefined ? `${t.season} ` : null}
										{t.region} {t.name}
									</>
								)}
							</span>
							{hideable ? (
								<button
									type="button"
									className="btn btn-light-bordered btn-sm"
									onClick={() => {
										setHideOther(!hidden);
										setHideOtherBoxScore(!hidden);
									}}
									title={
										hidden
											? "Show this team's box score"
											: "Hide this team's box score"
									}
									aria-expanded={!hidden}
								>
									{hidden ? "Show" : "Hide"}
								</button>
							) : null}
							{periods && periods.labels.length > 0 ? (
								<span className="ms-auto">
									<PeriodPicker
										periods={periods}
										value={picks[t.tid] ?? "all"}
										onChange={(pick) => {
											setPicks((was) => ({ ...was, [t.tid]: pick }));
										}}
									/>
								</span>
							) : null}
						</h2>
						{hidden ? null : (
							<StatsTable
								gid={boxScore.gid}
								Row={Row}
								exhibition={boxScore.exhibition}
								forceRowUpdate={forceRowUpdate}
								liveGameInProgress={liveGameInProgress}
								numPlayersOnCourt={boxScore.numPlayersOnCourt ?? 5}
								season={boxScore.season}
								showHighlights={!!boxScore.hasReplay}
								t={
									periods
										? teamsInPeriod(
												boxScore,
												periods,
												picks[t.tid] ?? "all",
												t.tid,
											).t
										: t
								}
							/>
						)}
					</div>
				);
			})}
			{boxScore.gameOver !== false &&
			boxScore.clutchPlays &&
			boxScore.clutchPlays.length > 0
				? boxScore.clutchPlays.map((text: string, i: number) => (
						<p key={i}>
							<SafeHtml dirty={text} />
						</p>
					))
				: null}
		</>
	);
};

export default BoxScore;
