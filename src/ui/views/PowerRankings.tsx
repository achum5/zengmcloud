import { coarseAtLevel } from "../../common/coarsenRating.ts";
import { useCoarseLevel } from "../util/coarseLevel.ts";
import { useState } from "react";
import RankWithInjuries from "../components/RankWithInjuries.tsx";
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
import type { Col } from "../../common/types.ts";
import { useCollegeBrand } from "../components/CollegeBrand.tsx";

// THE COLLEGE SIDE (power_rankings/:season/college): the schools, ranked by
// their efficiency ratings (worker collegeLevel/efficiency.ts, KenPom-style),
// whose numbers come after the record, each with its rank beside it; their
// conferences, and no divisions or betting lines. The page's name is the
// School Info file's (KenPom), else "Power Rankings".
type EfficiencyStat =
	| "em"
	| "o"
	| "d"
	| "t"
	| "luck"
	| "sos"
	| "oppO"
	| "oppD"
	| "ncsos";

const efficiencyCol = (title: string, desc: string, lowBest = false): Col => ({
	title,
	desc,
	sortSequence: lowBest ? ["asc", "desc"] : ["desc", "asc"],
	sortType: "number",
});

const signed = (x: number, digits: number) => {
	const text = x.toFixed(digits);
	return x > 0 ? `+${text}` : text;
};

// Luck as a share of a win a game, the way it's printed: +.045, -.012.
const luckText = (x: number) => signed(x, 3).replace(/^([+-]?)0\./, "$1.");

const efficiencyCols = (preseason: boolean) => [
	efficiencyCol(
		"AdjEM",
		"Adjusted efficiency margin: points per 100 possessions better than an average team on a neutral floor",
	),
	efficiencyCol(
		"AdjO",
		"Adjusted offense: points scored per 100 possessions against an average defense",
	),
	efficiencyCol(
		"AdjD",
		"Adjusted defense: points allowed per 100 possessions against an average offense",
		true,
	),
	efficiencyCol(
		"AdjT",
		"Adjusted tempo: possessions per 40 minutes against an average opponent",
	),
	// (Nothing played yet: no luck or schedule.)
	...(preseason
		? []
		: [
				efficiencyCol(
					"Luck",
					"Wins per game above what each game's efficiencies would give",
				),
				efficiencyCol("SOS", "Strength of schedule: opponents' average AdjEM"),
				efficiencyCol("OppO", "Opponents' average AdjO"),
				efficiencyCol("OppD", "Opponents' average AdjD", true),
				efficiencyCol(
					"NCSOS",
					"Non-conference strength of schedule: non-conference opponents' average AdjEM",
				),
			]),
];

const efficiencyCells = (
	efficiency:
		| {
				stats: Record<EfficiencyStat, number>;
				ranks: Record<EfficiencyStat, number>;
		  }
		| undefined,
	preseason: boolean,
) => {
	if (!efficiency) {
		return efficiencyCols(preseason).map(() => null);
	}
	const { stats, ranks } = efficiency;
	const cell = (stat: EfficiencyStat, text: string) => ({
		value: (
			<span className="text-nowrap">
				{text}
				<span className="text-body-secondary small ms-1">{ranks[stat]}</span>
			</span>
		),
		sortValue: stats[stat],
		searchValue: text,
	});
	return [
		{ value: signed(stats.em, 2), sortValue: stats.em },
		cell("o", stats.o.toFixed(1)),
		cell("d", stats.d.toFixed(1)),
		cell("t", stats.t.toFixed(1)),
		...(preseason
			? []
			: [
					cell("luck", luckText(stats.luck)),
					cell("sos", signed(stats.sos, 2)),
					cell("oppO", stats.oppO.toFixed(1)),
					cell("oppD", stats.oppD.toFixed(1)),
					cell("ncsos", signed(stats.ncsos, 2)),
				]),
	];
};

const PowerRankings = ({
	college,
	confs,
	divs,
	efficiencyPreseason,
	playoffs,
	season,
	teamOvr,
	teams,
	ties,
	otl,
}: View<"powerRankings">) => {
	const brand = useCollegeBrand("efficiencyRatings");
	useTitleBar({
		title: college ? brand.name : "Power Rankings",
		titleLogo: college ? brand.titleLogo : undefined,
		dropdown: college
			? {
					view: "powerRankings",
					fields: [
						{
							key: "season",
							options: { type: "seasons" },
							value: season,
							college: true,
						},
					],
					params: { playoffs: "college" },
				}
			: {
					view: "powerRankings",
					fields: [
						{ key: "season", options: { type: "seasons" }, value: season },
						...(__SPORT === "basketball"
							? [
									{
										key: "playoffs",
										label: "Regular season or playoffs",
										options: dropdownOptions.playoffs,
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

	const [allOtherKeys, otherKeysTitle, otherKeysPrefix] = bySport({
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
	// (The college side's efficiency ratings show before games; its rating
	// ranks wait for them as the pros' whole page does.)
	const otherKeys = closed ? [] : allOtherKeys;

	const showEfficiency = college && teams.some((t) => t.efficiency);
	const numEfficiencyCols = showEfficiency
		? efficiencyCols(efficiencyPreseason).length
		: 0;

	const numRecordCols = 2 + (ties ? 1 : 0) + (otl ? 1 : 0);
	const teamRatingSuperCol = {
		title: showTeamRatings || delayedSeason !== undefined ? "Team Rating" : "",
		colspan: showTeamRatings ? 2 : delayedSeason !== undefined ? 1 : 0,
	};
	const superCols = [
		...(college
			? [
					// (#, School, Conference, the record, AdjEM to AdjT and Luck.)
					{
						title: "",
						colspan:
							3 +
							numRecordCols +
							(showEfficiency ? (efficiencyPreseason ? 4 : 5) : 0),
					},
					...(showEfficiency && !efficiencyPreseason
						? [{ title: "Strength of Schedule", colspan: 4 }]
						: []),
					teamRatingSuperCol,
					{ title: "", colspan: 3 },
				]
			: [
					{ title: "", colspan: 4 },
					teamRatingSuperCol,
					{ title: "", colspan: 4 + numRecordCols },
				]),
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

	// Delayed, there is one number and it is neither "current" nor
	// injury-adjusted, so it gets a single column titled with its year.
	const teamRatingColNames = showTeamRatings
		? ["Current", "Healthy"]
		: delayedSeason !== undefined
			? ["Healthy"]
			: [];
	const recordColNames = [
		"W",
		"L",
		...(otl ? ["OTL"] : []),
		...(ties ? ["T"] : []),
	];
	const colNames = [
		"#",
		"Team",
		"Conference",
		// (The college side: the record, its efficiency ratings, then the team
		// rating.)
		...(college
			? [...recordColNames, ...teamRatingColNames]
			: ["Division", ...teamRatingColNames, ...recordColNames]),
		"L10",
		...(college ? [] : ["ATS"]),
		`stat:${teamMovOrDiffStat}`,
		"AvgAge",
		...otherKeys.map((key) => `${otherKeysPrefix}:${key}`),
	];

	const cols = getCols(colNames, college ? { Team: { title: "School" } } : {});
	if (showEfficiency) {
		cols.splice(
			3 + recordColNames.length,
			0,
			...efficiencyCols(efficiencyPreseason),
		);
	}

	// The delayed column sits right after #, Team, Conference, Division. Retitle
	// it with the season it comes from - an unlabelled old rating reads as the
	// current one, which is worse than showing nothing.
	if (delayedSeason !== undefined) {
		const col = cols[college ? 3 + numRecordCols + numEfficiencyCols : 4];
		if (col) {
			col.title = String(delayedSeason);
			col.desc = `Team rating as of ${delayedSeason}`;
		}
	}

	if (__SPORT === "basketball") {
		for (const col of cols.slice(cols.length - otherKeys.length)) {
			if (otherKeysPrefix === "rating") {
				col.sortSequence = ["asc", "desc"];
			}
		}
	}

	const rows = teams.map((t) => {
		const conf = confs.find((conf) => conf.cid === t.seasonAttrs.cid);
		const div = divs.find((div) => div.did === t.seasonAttrs.did);

		const teamRatingCells = showTeamRatings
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
				: [];
		const recordCells = [
			t.seasonAttrs.won,
			t.seasonAttrs.lost,
			...(otl ? [t.seasonAttrs.otl] : []),
			...(ties ? [t.seasonAttrs.tied] : []),
		];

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
				conf
					? college
						? ((conf as { abbrev?: string }).abbrev ?? conf.name)
						: conf.name.replace(" Conference", "")
					: null,
				...(college
					? [
							...recordCells,
							...(showEfficiency
								? efficiencyCells(t.efficiency, efficiencyPreseason)
								: []),
							...teamRatingCells,
						]
					: [div ? div.name : null, ...teamRatingCells, ...recordCells]),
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
							<RankWithInjuries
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

	if (college) {
		if (teams.length === 0) {
			return <p>No ratings for this season.</p>;
		}
		return (
			<>
				{efficiencyPreseason ? <p>Preseason ratings</p> : null}
				<DataTable
					cols={cols}
					defaultSort={[0, "asc"]}
					defaultStickyCols={2}
					name={
						efficiencyPreseason
							? "CollegePowerRankingsPreseason"
							: "CollegePowerRankings"
					}
					rows={rows}
					superCols={superCols}
				/>
			</>
		);
	}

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
				rows={rows}
				superCols={superCols}
			/>
		</>
	);
};

export default PowerRankings;
