import { coarseAtLevel } from "../../common/coarsenRating.ts";
import { useCoarseLevel } from "../util/coarseLevel.ts";
import { useState, type ReactNode } from "react";
import { dropdownOptions } from "../hooks/useDropdownOptions.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { View } from "../../common/types.ts";
import { POSITIONS, RATINGS } from "../../common/constants.ts";
import {
	teamMovOrDiffStat,
	wrappedTeamMovOrDiff,
} from "../components/MovOrDiff.tsx";
import { wrappedTeamLogoAndName } from "../components/TeamLogoAndName.tsx";
import { bySport } from "../../common/sportFunctions.ts";
import { useLocal } from "../util/local.ts";
import { gradeFromRank } from "../../common/teamRatingGrade.ts";
import { powerRankingIsJustTeamOvr } from "../../common/teamRatings.ts";
import { schoolTid } from "../../common/college.ts";

// The college level (collegePowerRankings.ts): the schools, as the season
// type, with their conferences and no divisions or betting lines.
const COLLEGE_PLAYOFFS = [{ key: "college", label: "College" }];

const Other = ({
	actualShowHealthy,
	current,
	currentIsBetter,
	healthy,
	same,
}: {
	actualShowHealthy: boolean;
	current: ReactNode;
	// Compared on the underlying RANKS, not on what is rendered - once these are
	// letter grades, comparing them would be a string comparison.
	currentIsBetter: boolean;
	healthy: ReactNode;
	same: boolean;
}) => {
	if (actualShowHealthy || same) {
		return <>{healthy}</>;
	}

	return (
		<span className={currentIsBetter ? "text-success" : "text-danger"}>
			{current}
		</span>
	);
};

const PowerRankings = ({
	college,
	confs,
	divs,
	playoffs,
	season,
	teamOvr,
	teams,
	ties,
	otl,
}: View<"powerRankings">) => {
	useTitleBar({
		title: "Power Rankings",
		dropdown: {
			view: "powerRankings",
			fields: [
				{ key: "season", options: { type: "seasons" }, value: season },
				...(__SPORT === "basketball"
					? [
							{
								key: "playoffs",
								label: "Regular season or playoffs",
								options: college ? COLLEGE_PLAYOFFS : dropdownOptions.playoffs,
								value: playoffs,
							} as const,
						]
					: []),
			],
		},
	});

	const {
		hideRatingsOnesDigit,
		hideTeamRatings,
		season: currentSeason,
		schoolSid,
		userTid: proUserTid,
	} = useLocal([
		"hideRatingsOnesDigit",
		"hideTeamRatings",
		"season",
		"schoolSid",
		"userTid",
	]);
	const coarseLevel = useCoarseLevel();
	const userTid = college
		? schoolSid === undefined
			? undefined
			: schoolTid(schoolSid)
		: proUserTid;

	// Coarse ratings: floor team ratings to the tens digit for display.
	const coarseHere =
		hideRatingsOnesDigit &&
		coarseAtLevel(coarseLevel, college ? "college" : "pro");
	const coarseOvr = (value: number) =>
		coarseHere ? Math.floor(value / 10) : value;

	// Team ratings can be hidden by the challenge setting, or by the broader
	// "no visible player ratings" one (a team rating is just its players').
	// "Team Ratings Delay" softens both: the worker decided which season this
	// page may show, and handed over that season's ratings if it isn't this one.
	const showTeamRatings = teamOvr.type === "current";
	const delayedSeason = teamOvr.type === "delayed" ? teamOvr.season : undefined;

	// With no games played there is nothing in a power ranking but the rosters,
	// so every number on the page - the rank, the category grades - is a
	// projection of how good each team is. In a league that hides team ratings
	// that's the whole secret, printed in order. It opens with the season.
	//
	// The same rule now guards the rank column on the draft-pick tables, so it
	// lives in common/teamRatings.ts rather than here - see
	// powerRankingIsJustTeamOvr.
	const noGamesYet = teams.every((t) => t.stats.gp === 0);
	const closed = powerRankingIsJustTeamOvr({ display: teamOvr, noGamesYet });

	const [showHealthy, setShowHealthy] = useState(true);
	const actualShowHealthy = showHealthy || currentSeason !== season;

	const [otherKeys, otherKeysTitle, otherKeysPrefix] = bySport({
		baseball: [
			POSITIONS.filter((pos) => pos !== "DH"),
			"Position Ranks",
			"pos",
		],
		basketball: [RATINGS, "Rating Ranks", "rating"],
		football: [
			POSITIONS.filter((pos) => pos !== "KR" && pos !== "PR"),
			"Position Ranks",
			"pos",
		],
		hockey: [POSITIONS, "Position Ranks", "pos"],
	});

	const superCols = [
		{
			title: "",
			colspan: college ? 3 : 4,
		},
		{
			title:
				showTeamRatings || delayedSeason !== undefined ? "Team Rating" : "",
			colspan: showTeamRatings ? 2 : delayedSeason !== undefined ? 1 : 0,
		},
		{
			title: "",
			colspan: (college ? 5 : 6) + (ties ? 1 : 0) + (otl ? 1 : 0),
		},
		{
			title: (
				<>
					{otherKeysTitle}
					{currentSeason === season ? (
						<button
							type="button"
							className="btn btn-link p-0 border-0 align-baseline fw-bold ms-2"
							onClick={() => {
								setShowHealthy((val) => !val);
							}}
						>
							{showHealthy ? "(Show with injuries)" : "(Show without injuries)"}
						</button>
					) : null}
				</>
			),
			colspan: otherKeys.length,
		},
	];

	const colNames = [
		"#",
		"Team",
		"Conference",
		...(college ? [] : ["Division"]),
		// Delayed, there is one number and it is neither "current" nor
		// injury-adjusted, so it gets a single column titled with its year.
		...(showTeamRatings
			? ["Current", "Healthy"]
			: delayedSeason !== undefined
				? ["Healthy"]
				: []),
		"W",
		"L",
		...(otl ? ["OTL"] : []),
		...(ties ? ["T"] : []),
		"L10",
		...(college ? [] : ["ATS"]),
		`stat:${teamMovOrDiffStat}`,
		"AvgAge",
		...otherKeys.map((key) => `${otherKeysPrefix}:${key}`),
	];

	const cols = getCols(colNames, college ? { Team: { title: "School" } } : {});

	// The delayed column sits right after #, Team, Conference, Division. Retitle
	// it with the season it comes from - an unlabelled old rating reads as the
	// current one, which is worse than showing nothing.
	if (delayedSeason !== undefined) {
		const col = cols[college ? 3 : 4];
		if (col) {
			col.title = String(delayedSeason);
			col.desc = `Team rating as of ${delayedSeason}`;
		}
	}

	if (__SPORT === "basketball") {
		for (const [colName, col] of Iterator.zip([colNames, cols], {
			mode: "strict",
		})) {
			if (colName.startsWith("rating:")) {
				col.sortSequence = ["asc", "desc"];
			}
		}
	}

	const rows = teams.map((t) => {
		const conf = confs.find((conf) => conf.cid === t.seasonAttrs.cid);
		const div = divs.find((div) => div.did === t.seasonAttrs.did);

		return {
			key: t.tid,
			data: [
				t.powerRankings.rank,
				wrappedTeamLogoAndName(
					t,
					helpers.leagueUrl([
						"roster",
						`${t.seasonAttrs.abbrev}_${t.tid}`,
						season,
					]),
				),
				conf ? conf.name.replace(" Conference", "") : null,
				...(college ? [] : [div ? div.name : null]),
				...(showTeamRatings
					? [
							t.powerRankings.ovr !== t.powerRankings.ovrCurrent
								? {
										value: (
											<span className="text-danger">
												{coarseOvr(t.powerRankings.ovrCurrent)}
											</span>
										),
										searchValue: coarseOvr(t.powerRankings.ovrCurrent),
										sortValue: coarseOvr(t.powerRankings.ovrCurrent),
									}
								: coarseOvr(t.powerRankings.ovrCurrent),
							coarseOvr(t.powerRankings.ovr),
						]
					: delayedSeason !== undefined
						? [
								t.powerRankings.ovrDelayed === undefined
									? null
									: coarseOvr(t.powerRankings.ovrDelayed),
							]
						: []),
				t.seasonAttrs.won,
				t.seasonAttrs.lost,
				...(otl ? [t.seasonAttrs.otl] : []),
				...(ties ? [t.seasonAttrs.tied] : []),
				t.seasonAttrs.lastTen,
				...(college ? [] : [t.ats]),
				wrappedTeamMovOrDiff(t.stats),
				t.powerRankings.avgAge?.toFixed(1),
				...otherKeys.map((key) => {
					// Already this team's RANK in the category across the league (1 is
					// best) - the view turns the real ratings into ranks before they get
					// here. A rank IS a percentile position, so grading off it can never
					// disagree with the order the column sorts by.
					const current = t.powerRankings.otherCurrent[key]!;
					const healthy = t.powerRankings.other[key]!;
					const render = (rank: number) =>
						hideTeamRatings ? gradeFromRank(rank, teams.length) : rank;
					return {
						value: (
							<Other
								actualShowHealthy={actualShowHealthy}
								current={render(current)}
								currentIsBetter={current < healthy}
								healthy={render(healthy)}
								same={render(current) === render(healthy)}
							/>
						),
						// Sorting stays on the rank, so a column still orders the whole
						// league rather than lumping every B together.
						searchValue: render(actualShowHealthy ? healthy : current),
						sortValue: actualShowHealthy ? healthy : current,
					};
				}),
			],
			classNames: {
				"table-info": t.tid === userTid,
			},
		};
	});

	if (closed) {
		return <p>Power rankings open once games have been played.</p>;
	}

	return (
		<>
			<p>
				The power ranking is a combination of recent performance, margin of
				victory, and team rating. Team rating is based only on the ratings of
				players on each team.
				{hideTeamRatings
					? " Category grades are each team's percentile rank in that category, in even fifths across the league."
					: ""}
				{delayedSeason !== undefined
					? ` Team ratings are shown as they were in ${delayedSeason}; the rankings themselves still use each team's current roster.`
					: ""}
			</p>
			{playoffs === "playoffs" && __SPORT === "basketball" ? (
				<p>
					In the playoffs, rotations get shorter and players play harder, so
					some teams get higher or lower ratings.
				</p>
			) : null}

			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={2}
				name="PowerRankings"
				nonfluid
				rows={rows}
				superCols={superCols}
			/>
		</>
	);
};

export default PowerRankings;
