import useTitleBar from "../../hooks/useTitleBar.tsx";
import { helpers } from "../../util/helpers.ts";
import { PlayoffMatchup } from "../../components/PlayoffMatchup.tsx";
import Leaders from "./Leaders.tsx";
import Standings from "./Standings.tsx";
import StartingLineup from "./StartingLineup.tsx";
import TeamStats from "./TeamStats.tsx";
import type { View } from "../../../common/types.ts";
import Headlines from "./Headlines.tsx";
import { useLocal } from "../../util/local.ts";
import { SocialEmbed } from "../../components/SocialEmbed.tsx";
import { ConfLogoAndName } from "../../components/ConfLogoAndName.tsx";
import Portal from "./Portal.tsx";
import { MonthCalendar } from "../../components/MonthCalendar.tsx";
import { collegeStandingsUrlParts } from "../../../common/college.ts";
import { collegeTourneyUrlParts } from "../../../common/collegePlayoffSeries.ts";

// Where the dashboard's "»" links go: the pro pages, or the college level's.
const dashboardLinks = (
	collegeDash: View<"leagueDashboard">["collegeDash"],
	season: number,
) => {
	if (!collegeDash) {
		return {
			playoffs: helpers.leagueUrl(["playoffs"]),
			standings: helpers.leagueUrl(["standings"]),
			roster: helpers.leagueUrl(["roster"]),
			leaders: helpers.leagueUrl(["leaders"]),
			playerStats: helpers.leagueUrl(["player_stats"]),
			teamStats: helpers.leagueUrl(["team_stats"]),
			teamFinances: helpers.leagueUrl(["team_finances"]),
			leagueFinances: helpers.leagueUrl(["league_finances"]),
			news: helpers.leagueUrl(["news"]),
		};
	}
	return {
		playoffs: helpers.leagueUrl(["playoffs", season, "college"]),
		standings: helpers.leagueUrl(
			collegeStandingsUrlParts(season, collegeDash.cid),
		),
		roster: helpers.leagueUrl(["roster", collegeDash.urlPart]),
		leaders: helpers.leagueUrl(["leaders", season, "perGame", "college"]),
		playerStats: helpers.leagueUrl(["player_stats", "college"]),
		teamStats: helpers.leagueUrl(["team_stats", season, "team", "college"]),
		teamFinances: helpers.leagueUrl(["team_finances", collegeDash.urlPart]),
		leagueFinances: helpers.leagueUrl(["league_finances", season, "college"]),
		news: helpers.leagueUrl(["news", "college", season]),
	};
};
export type DashboardLinks = ReturnType<typeof dashboardLinks>;

const LeagueDashboard = ({
	att,
	calendar,
	cash,
	conf,
	confOrAllTeams,
	events,
	leagueLeaders,
	lost,
	maxPlayoffSeed,
	maxPlayoffSeedNoPlayIn,
	messages,
	name,
	numGamesToWinSeries,
	numPlayersOnCourt,
	otl,
	payroll,
	collegeCoachExp,
	collegeDash,
	collegeNilBudget,
	collegePrestige,
	collegeSeat,
	playoffRoundsWon,
	playoffsByConf,
	pointsFormula,
	profit,
	rank,
	region,
	revenue,
	roundsWonText,
	series,
	seriesTitle,
	seriesPage,
	showPlayoffSeries,
	social,
	starters,
	startersStats,
	teamLeaders,
	teamStats,
	teams,
	tied,
	usePts,
	won,
	wonConf,
	lostConf,
}: View<"leagueDashboard">) => {
	useTitleBar({ title: `${region} ${name} Dashboard` });

	const {
		luxuryPayroll,
		salaryCap,
		salaryCapType,
		season,
		userTid: proUserTid,
	} = useLocal([
		"luxuryPayroll",
		"salaryCap",
		"salaryCapType",
		"season",
		"userTid",
	]);
	// The college level's dashboard: the user's school, and the college
	// pages' links.
	const userTid = collegeDash ? collegeDash.tid : proUserTid;
	const links = dashboardLinks(collegeDash, season);

	return (
		<>
			<div className="row">
				<div className="col-xl-7 col-lg-8">
					<div className="row">
						<div className="col-sm-4 mb-sm-3">
							{showPlayoffSeries && series ? (
								<>
									<div className="mb-1 mt-2">
										<b>{seriesTitle}</b>
									</div>
									<PlayoffMatchup
										expandTeamNames
										numGamesToWinSeries={numGamesToWinSeries}
										season={season}
										series={series}
										userTid={userTid}
									/>
									<div className="mt-1 mb-sm-3">
										<a
											href={
												collegeDash
													? helpers.leagueUrl(
															collegeTourneyUrlParts(season, seriesPage),
														)
													: links.playoffs
											}
										>
											» Playoffs
										</a>
									</div>
								</>
							) : null}
							<div className="d-none d-sm-block mt-2">
								<Standings
									confOrAllTeams={confOrAllTeams}
									maxPlayoffSeed={maxPlayoffSeed}
									maxPlayoffSeedNoPlayIn={maxPlayoffSeedNoPlayIn}
									playoffsByConf={playoffsByConf}
									pointsFormula={pointsFormula}
									usePts={usePts}
									userTid={userTid}
									href={links.standings}
								/>
							</div>
						</div>
						<div className="col-sm-8">
							<div className="text-center mb-3">
								<span style={{ fontSize: "3rem" }}>
									{won}-{lost}
									{otl > 0 ? <>-{otl}</> : null}
									{tied > 0 ? <>-{tied}</> : null}
								</span>
								<br />
								<span style={{ fontSize: "1.5rem" }}>
									{playoffRoundsWon < 0 ? (
										<span>
											{helpers.ordinal(rank)} in{" "}
											{playoffsByConf !== false ? (
												conf ? (
													<ConfLogoAndName conf={conf} size={22} />
												) : (
													"conference"
												)
											) : (
												"league"
											)}
											{/* A school's conference record, once its
											    conference games have started. */}
											{wonConf + lostConf > 0
												? ` (${wonConf}-${lostConf})`
												: null}
										</span>
									) : (
										<span className="d-none d-sm-inline">{roundsWonText}</span>
									)}
								</span>
							</div>

							<div className="row">
								<div className="col-6">
									<Leaders
										leagueLeaders={leagueLeaders}
										links={links}
										teamLeaders={teamLeaders}
									/>
									<h2>Inbox</h2>
									{messages.length === 0 ? (
										<p>No messages!</p>
									) : (
										<>
											<table className="table table-sm messages-table">
												<tbody>
													{messages.map((m) => (
														<tr
															key={m.mid}
															className={m.read ? undefined : "fw-bold"}
														>
															<td className="year">
																<a href={helpers.leagueUrl(["message", m.mid])}>
																	{m.year}
																</a>
															</td>
															<td className="from">
																<a href={helpers.leagueUrl(["message", m.mid])}>
																	{m.from}
																</a>
															</td>
														</tr>
													))}
												</tbody>
											</table>
											<p>
												<a href={helpers.leagueUrl(["inbox"])}>
													» All Messages
												</a>
											</p>
										</>
									)}
								</div>
								<div className="col-6">
									<TeamStats href={links.teamStats} teamStats={teamStats} />
									{collegeNilBudget !== undefined ? (
										<>
											<h2>Program</h2>
											<div className="mb-3">
												Prestige: {collegePrestige}
												<br />
												NIL payroll:{" "}
												{helpers.formatCurrency(payroll / 1000, "M")}
												<br />
												NIL budget:{" "}
												{helpers.formatCurrency(collegeNilBudget / 1000, "M")}
												<br />
												{collegeCoachExp !== undefined ? (
													<>
														Your contract thru {collegeCoachExp}
														<br />
													</>
												) : null}
												{collegeSeat ? (
													<>
														Job security:{" "}
														<span
															className={
																collegeSeat === "Hot"
																	? "text-danger"
																	: collegeSeat === "Warm"
																		? "text-warning"
																		: "text-success"
															}
														>
															{collegeSeat === "Hot"
																? "Hot seat"
																: collegeSeat === "Warm"
																	? "Warm seat"
																	: "Secure"}
														</span>
														<br />
													</>
												) : null}
												<a href={helpers.leagueUrl(["recruiting"])}>
													» Recruiting
												</a>
											</div>
										</>
									) : (
										<>
											<h2>Finances</h2>
											<div className="mb-3">
												Avg Attendance:{" "}
												{helpers.numberWithCommas(Math.round(att))}
												<br />
												Revenue (YTD): {helpers.formatCurrency(revenue, "M")}
												<br />
												Profit (YTD): {helpers.formatCurrency(profit, "M")}
												<br />
												Cash: {helpers.formatCurrency(cash / 1000, "M")}
												<br />
												{collegeDash ? "NIL" : "Payroll"}:{" "}
												{helpers.formatCurrency(payroll / 1000, "M")}
												<br />
												{collegeDash ? (
													<>
														NIL Budget:{" "}
														{helpers.formatCurrency(
															collegeDash.nilBudget / 1000,
															"M",
														)}
													</>
												) : salaryCapType === "none" ? (
													<>
														Luxury Tax:{" "}
														{helpers.formatCurrency(luxuryPayroll / 1000, "M")}
													</>
												) : (
													<>
														Salary Cap:{" "}
														{helpers.formatCurrency(salaryCap / 1000, "M")}
													</>
												)}
												<br />
												<a href={links.teamFinances}>» Team Finances</a>
												<br />
												<a href={links.leagueFinances}>» League Finances</a>
											</div>
										</>
									)}
								</div>
							</div>
						</div>
					</div>
					<StartingLineup
						rosterHref={links.roster}
						school={!!collegeDash}
						numPlayersOnCourt={numPlayersOnCourt}
						starters={starters}
						startersStats={startersStats}
					/>
				</div>
				<div className="col-xl-5 col-lg-4 mb-3">
					{calendar ? (
						<div className="mt-2 mb-3">
							<h2>Calendar</h2>
							<MonthCalendar
								className="mb-1"
								compact
								games={calendar.games}
								keyDates={calendar.keyDates}
								nightDays={calendar.nightDays}
								season={season}
								tid={userTid}
								today={calendar.today}
							/>
							<a href={helpers.leagueUrl(["schedule"])}>» Full Calendar</a>
						</div>
					) : null}
					{social ? (
						<div className="mt-3">
							<SocialEmbed
								moreHref={helpers.leagueUrl(["social"])}
								pictures={social.pictures}
								playerNames={social.playerNames}
								posts={social.posts}
								season={social.season}
								teams={social.teams}
								title={`${name} on the feed`}
								emptyText="Quiet so far. Sim a day."
							/>
						</div>
					) : null}
					<Headlines
						events={events}
						href={links.news}
						season={season}
						teams={teams}
						userTid={userTid}
					/>
				</div>
			</div>
		</>
	);
};

// The new interface's home in place of the classic dashboard (the college
// level's is always the classic one).
const LeagueHome = (props: View<"leagueDashboard">) => {
	const { newInterface } = useLocal(["newInterface"]);
	return newInterface && !props.collegeDash ? (
		<Portal {...props} />
	) : (
		<LeagueDashboard {...props} />
	);
};

export default LeagueHome;
