import { MoreLinks } from "../components/MoreLinks.tsx";
import { RetiredPlayers } from "../components/RetiredPlayers.tsx";
import { SeasonRecap } from "../components/SeasonRecap.tsx";
import { PlayerRecaps } from "../components/PlayerRecaps.tsx";
import { SeasonReviewButton } from "../components/SeasonReview.tsx";
import { TeamAbbrevLink } from "../components/TeamAbbrevLink.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { LeagueWord } from "../components/LeagueWord.tsx";
import { useLeagueTitleLogo } from "../components/LeagueLogo.tsx";
import type { View } from "../../common/types.ts";
import { useLocal } from "../util/local.ts";
import { helpers } from "../util/helpers.ts";
import React from "react";
import { showStatsByType } from "../../common/awards.ts";
import { getCol } from "../../common/getCol.ts";
import { schoolTid } from "../../common/college.ts";

// The college level: the schools' season.
const COLLEGE_TYPE = [{ key: "college", label: "College" }];

type ActualProps = Exclude<
	View<"history">,
	{ invalidSeason: true; season: number }
>;

const NO_WINNER = "No winner";

const Winner = ({
	award,
	indentStats,
	p,
	season,
	userTid,
}: {
	award:
		| ActualProps["awards"]["individualAwards"][number]
		| ActualProps["awards"]["teamAwards"][number];
	indentStats?: boolean;
	p:
		| ActualProps["awards"]["individualAwards"][number]["winner"]
		| { pid?: undefined; pos?: string };
	season: number;
	userTid: number;
}) => {
	const stats = showStatsByType[award.showStats];
	if (!stats) {
		throw new Error("Invalid showStats");
	}

	if (!p) {
		return null;
	}

	if (p.pid === undefined) {
		return (
			<div>
				{p.pos} {NO_WINNER}
				<br />
				<br />
			</div>
		);
	}

	return (
		<>
			<div>
				<span className={p.stats.tid === userTid ? "table-info" : undefined}>
					{p.pos}{" "}
					<b>
						<a href={helpers.leagueUrl(["player", p.pid])}>{p.name}</a>
					</b>{" "}
					(
					<TeamAbbrevLink
						tid={p.stats.tid}
						abbrev={p.stats.abbrev}
						season={season}
					/>
					)
				</span>
			</div>
			<div className={indentStats ? "ms-3" : undefined}>
				{stats
					.map(
						(stat) =>
							`${helpers.roundStat(p.statOverrides?.[stat] ?? p.stats[stat], stat)}${stat === "keyStats" ? "" : ` ${getCol(`stat:${stat}`).title}`}`,
					)
					.join(", ")}
			</div>
		</>
	);
};

const Teams = ({
	award,
	season,
	userTid,
}: {
	award: ActualProps["awards"]["teamAwards"][number];
	season: number;
	userTid: number;
}) => {
	const multipleTeams = award.winner.length > 1;

	return (
		<>
			{multipleTeams ? <h2>{award.name}</h2> : null}
			{award.winner.map((t, i) => {
				if (t.length === 0) {
					return null;
				}

				return (
					<div key={i} className="mb-3">
						{multipleTeams ? (
							<h3>{helpers.ordinal(i + 1)} team</h3>
						) : (
							<h2>{award.name} team</h2>
						)}
						{t.map((p, i) => {
							return (
								<div key={i}>
									{p ? (
										<Winner
											award={award}
											indentStats
											p={p}
											season={season}
											userTid={userTid}
										/>
									) : null}
								</div>
							);
						})}
					</div>
				);
			})}
		</>
	);
};

const splitTeamAwards = <T extends { numTeams: number }>(teamAwards: T[]) => {
	let sum = 0;
	for (const row of teamAwards) {
		sum += row.numTeams;
	}
	const target = Math.ceil(sum);
	const teamAwards1: T[] = [];
	const teamAwards2: T[] = [];

	let sum2 = 0;
	for (const row of teamAwards) {
		sum2 += row.numTeams;
		if (teamAwards1.length === 0 || sum2 <= target / 2) {
			teamAwards1.push(row);
		} else {
			teamAwards2.push(row);
		}
	}

	return { teamAwards1, teamAwards2 };
};

const History = (props: View<"history">) => {
	const { invalidSeason, season } = props;
	const collegeLevel = props.college;
	const titleLogo = useLeagueTitleLogo(!!collegeLevel, "Season Summary");

	useTitleBar({
		title: "Season Summary",
		titleLogo,
		jumpTo: true,
		jumpToSeason: season,
		dropdown: {
			fields: [
				{
					key: "season",
					options: { type: "seasons", completedOnly: !collegeLevel },
					value: season,
				},
				...(collegeLevel
					? [
							{
								key: "type",
								label: "Pro or college",
								options: COLLEGE_TYPE,
								value: "college",
							} as const,
						]
					: []),
			],
			view: "history",
		},
	});
	const local = useLocal(["college", "schoolSid", "userTid"]);
	const college = local.college || collegeLevel;
	const userTid = collegeLevel
		? local.schoolSid === undefined
			? -1
			: schoolTid(local.schoolSid)
		: local.userTid;

	if (invalidSeason) {
		return (
			<>
				<h2>Error</h2>
				<p>Invalid season.</p>
			</>
		);
	}

	const { awards, champ, confs, retiredPlayers, retiredStat } = props;

	const { teamAwards1, teamAwards2 } = splitTeamAwards(awards.teamAwards);

	const groupedIndividualAwardsPlayoffs = Object.values(
		Object.groupBy(awards.individualAwardsPlayoffs, (award) => award.shortName),
	);

	const bestRecordConfs = Array.from(awards.bestRecordConfs.entries());

	// (In college, the national awards come right under the champion, ahead
	// of every conference's best record.)
	const bestRecordBlock = (
		<>
			<h2>{collegeLevel ? "Best Conference Record" : "Best Record"}</h2>
			{bestRecordConfs.map(([cid, t]) =>
				t ? (
					<div key={cid} className="mb-3">
						{bestRecordConfs.length === 1 ? null : (
							<div>{confs[cid]?.name}:</div>
						)}
						<span className={t.tid === userTid ? "table-info" : undefined}>
							<a
								href={helpers.leagueUrl([
									"roster",
									`${t.seasonAttrs.abbrev}_${t.tid}`,
									season,
								])}
							>
								{t.seasonAttrs.region} {t.seasonAttrs.name}
							</a>{" "}
							({helpers.formatRecord(t.seasonAttrs)})
						</span>
						<br />
					</div>
				) : null,
			)}
		</>
	);
	const individualAwardsBlock = (
		<>
			{awards.individualAwards.map((award, i) => {
				return (
					<React.Fragment key={i}>
						<h2>{award.name}</h2>
						<div className="mb-3">
							{award.winner ? (
								<Winner
									award={award}
									p={award.winner}
									season={awards.season}
									userTid={userTid}
								/>
							) : (
								NO_WINNER
							)}
						</div>
					</React.Fragment>
				);
			})}
		</>
	);

	return (
		<>
			{collegeLevel ? (
				<MoreLinks type="league" page="history" college />
			) : (
				<MoreLinks type="awards" page="history" season={season} />
			)}

			<div className="row">
				<div className="col-md-3 col-sm-4 col-12">
					<div className="row">
						<div className="col-sm-12 col-6">
							<h2>
								{college ? (
									"National Champion"
								) : (
									<>
										<LeagueWord college={false} /> Champs
									</>
								)}
							</h2>
							{champ ? (
								<div>
									<div className="mb-3">
										<span
											className={
												champ.tid === userTid ? "table-info" : undefined
											}
										>
											<b>
												<a
													href={helpers.leagueUrl([
														"roster",
														`${champ.seasonAttrs.abbrev}_${champ.tid}`,
														season,
													])}
												>
													{champ.seasonAttrs.region} {champ.seasonAttrs.name}
												</a>
											</b>
										</span>
										<br />
										<a
											href={helpers.leagueUrl(
												collegeLevel
													? ["playoffs", season, "college"]
													: ["playoffs", season],
											)}
										>
											{college ? "Tournament bracket" : "Playoff bracket"}
										</a>
									</div>
									{groupedIndividualAwardsPlayoffs.map((groupedAwards, i) => {
										const firstAward = groupedAwards?.[0];
										if (!firstAward) {
											return;
										}
										return (
											<React.Fragment key={i}>
												<div className="mb-3">
													{helpers.plural(
														firstAward.name,
														groupedAwards.length,
													)}
													:{" "}
													{groupedAwards.map((award, i) => {
														return award.winner ? (
															<Winner
																key={i}
																award={award}
																p={award.winner}
																season={awards.season}
																userTid={userTid}
															/>
														) : (
															NO_WINNER
														);
													})}
												</div>
											</React.Fragment>
										);
									})}
								</div>
							) : (
								<div className="mb-3">{NO_WINNER}</div>
							)}
							{collegeLevel ? individualAwardsBlock : bestRecordBlock}
						</div>
						<div className="col-sm-12 col-6">
							{collegeLevel ? bestRecordBlock : individualAwardsBlock}
						</div>
					</div>
				</div>
				<div className="col-xl-2 col-md-3 col-sm-4 col-6">
					{teamAwards1.map((award, i) => {
						return (
							<Teams
								key={i}
								award={award}
								season={awards.season}
								userTid={userTid}
							/>
						);
					})}
				</div>
				<div className="col-xl-2 col-md-3 col-sm-4 col-6">
					{teamAwards2.map((award, i) => {
						return (
							<Teams
								key={i}
								award={award}
								season={awards.season}
								userTid={userTid}
							/>
						);
					})}
				</div>
				{collegeLevel ? null : (
					<div className="col-xl-5 col-md-3 col-sm-12">
						<RetiredPlayers
							retiredPlayers={retiredPlayers}
							retiredStat={retiredStat}
							season={season}
							userTid={userTid}
						/>
					</div>
				)}
			</div>

			{collegeLevel ? null : (
				<>
					{/* Every recap pass takes itself off the page once the season is fully
			    written, so a year with nothing here is a year that's done. They
			    share one flex row rather than a fixed two-column grid, since any
			    of them can be absent and a grid would leave holes where they
			    were. */}
					<div className="d-flex flex-wrap gap-4 mt-1">
						<SeasonRecap season={season} heading="Team Recaps (AI)" />

						<PlayerRecaps
							season={season}
							filter="players"
							heading="Player Season Recaps (AI)"
						/>

						{/* This season's own draft class is written up on the Draft History
				    page instead, and only once the draft has been run. */}

						{/* Next year's draft class, run separately: no stats, no season to
				    recap, and a scouting report is a different piece of writing from
				    a season recap. Absent when there's no class to scout. */}
						<PlayerRecaps
							season={season}
							filter="prospects"
							heading="Draft Prospect Reports (AI)"
						/>
					</div>

					<SeasonReviewButton season={season} />
				</>
			)}
		</>
	);
};

export default History;
