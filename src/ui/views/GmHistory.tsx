import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import type { View } from "../../common/types.ts";
import Overall from "./TeamHistory/Overall.tsx";
import Players from "./TeamHistory/Players.tsx";
import Seasons from "./TeamHistory/Seasons.tsx";
import HideableSection from "../components/HideableSection.tsx";
import { useLocal } from "../util/local.ts";
import { Championships } from "./TeamHistory/Championships.tsx";

const GmHistory = ({
	bestRecord,
	championships,
	classes,
	college: collegeSide,
	finalsAppearances,
	players,
	playoffAppearances,
	school,
	stats,
	teamHistories,
	tid,
	totalLost,
	totalTied,
	totalOtl,
	totalWinp,
	totalWon,
	worstRecord,
}: View<"gmHistory">) => {
	const { college, userTid } = useLocal(["college", "userTid"]);
	useTitleBar({
		title: college || collegeSide ? "Coach History" : "GM History",
	});

	const showOverall = teamHistories.length !== 1;

	return (
		<>
			{collegeSide ? (
				<p>
					More:{" "}
					<a
						href={helpers.leagueUrl([
							"team_records",
							"by_team",
							"your_teams",
							"college",
						])}
					>
						Your Team Records
					</a>
				</p>
			) : (
				<p>
					More:{" "}
					<a
						href={helpers.leagueUrl(["team_records", "by_team", "your_teams"])}
					>
						Your Team Records
					</a>{" "}
					|{" "}
					<a href={helpers.leagueUrl(["draft_team_history", "your_teams"])}>
						Your Draft Picks
					</a>
				</p>
			)}

			<div className="row">
				<div className="col-sm-5 col-md-3">
					{showOverall ? (
						<HideableSection pageName="GmHistory" title="Overall">
							<Overall
								bestRecord={bestRecord}
								championships={championships}
								finalsAppearances={finalsAppearances}
								numSeasons={Math.sumPrecise(
									teamHistories.map((row) => row.history.length),
								)}
								playoffAppearances={playoffAppearances}
								school={school}
								totalLost={totalLost}
								totalTied={totalTied}
								totalOtl={totalOtl}
								totalWinp={totalWinp}
								totalWon={totalWon}
								worstRecord={worstRecord}
							/>
						</HideableSection>
					) : null}

					{teamHistories.map((teamHistory, i) => {
						const title = teamHistory.history[0]!.name ?? "";
						const titleKeyOverride = `${title}-${i}`;
						return (
							<HideableSection
								key={i}
								title={title}
								titleKeyOverride={titleKeyOverride}
								className={showOverall ? "mt-3" : undefined}
							>
								<Overall
									bestRecord={teamHistory.bestRecord}
									championships={teamHistory.championships}
									finalsAppearances={teamHistory.finalsAppearances}
									numSeasons={teamHistory.history.length}
									playoffAppearances={teamHistory.playoffAppearances}
									school={teamHistory.school}
									totalLost={teamHistory.totalLost}
									totalTied={teamHistory.totalTied}
									totalOtl={teamHistory.totalOtl}
									totalWinp={teamHistory.totalWinp}
									totalWon={teamHistory.totalWon}
									worstRecord={teamHistory.worstRecord}
								/>
								<Seasons history={teamHistory.history} userSeasons={[]} />
							</HideableSection>
						);
					})}
				</div>
				<div className="col-sm-7 col-md-9 mt-3 mt-sm-0">
					{college || collegeSide ? null : (
						<>
							<p>
								This GM History page is similar to the{" "}
								<a href={helpers.leagueUrl(["team_history"])}>
									Team History page
								</a>
								, except it's not just for one team. It's for every team you
								were the GM of.
							</p>
							<p>
								Currently, there are three ways to change teams: (1) do a really
								bad job and the owner will fire you; (2) do a really good job
								and other teams may try to hire you after the playoffs end; and
								(3) enable{" "}
								<a href={helpers.leagueUrl(["god_mode"])}>God Mode</a> and go to
								Tools &gt; Switch Team.
							</p>
							<p>
								If you do change teams in God Mode, the one listed here for a
								given season will be the team you controlled when the playoffs
								ended.
							</p>
						</>
					)}
					<Championships
						history={teamHistories.flatMap((row) => row.history)}
						school={!!school}
					/>
					{classes.length > 0 ? (
						<HideableSection title="Recruiting Classes">
							<div className="table-responsive">
								<table className="table table-sm table-striped table-nonfluid">
									<thead>
										<tr>
											<th>Season</th>
											<th>School</th>
											<th className="text-end">Rank</th>
											<th>Signed</th>
										</tr>
									</thead>
									<tbody>
										{classes.map((row) => (
											<tr key={row.season}>
												<td>{row.season}</td>
												<td>
													<a
														href={helpers.leagueUrl([
															"roster",
															`${row.abbrev}_${row.tid}`,
															row.season + 1,
														])}
													>
														{row.region}
													</a>
												</td>
												<td className="text-end">{row.rank}</td>
												<td className="text-nowrap">
													{row.stars.map((stars) => `${stars}★`).join(" ")}
												</td>
											</tr>
										))}
									</tbody>
								</table>
							</div>
						</HideableSection>
					) : null}
					<HideableSection title="Players">
						<Players
							gmHistory
							players={players}
							stats={stats}
							tid={tid ?? userTid}
						/>
					</HideableSection>
				</div>
			</div>
		</>
	);
};

export default GmHistory;
