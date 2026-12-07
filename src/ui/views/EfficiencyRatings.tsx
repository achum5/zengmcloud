import useTitleBar from "../hooks/useTitleBar.tsx";
import { useCollegeBrand } from "../components/CollegeBrand.tsx";
import { helpers } from "../util/helpers.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedTeamLogoAndName } from "../components/TeamLogoAndName.tsx";
import { getCols } from "../../common/getCols.ts";
import type { Col, View } from "../../common/types.ts";
import { useState } from "react";
import { RATINGS } from "../../common/constants.ts";
import { coarseAtLevel } from "../../common/coarsenRating.ts";
import { gradeFromRank } from "../../common/teamRatingGrade.ts";
import { powerRankingIsJustTeamOvr } from "../../common/teamRatings.ts";
import { useCoarseLevel } from "../util/coarseLevel.ts";
import { useLocal } from "../util/local.ts";
import {
	teamMovOrDiffStat,
	wrappedTeamMovOrDiff,
} from "../components/MovOrDiff.tsx";
import RankWithInjuries from "../components/RankWithInjuries.tsx";

// The college level's efficiency ratings (collegeLevel/efficiency.ts), each
// number with its rank beside it. It is the college side's power rankings
// too: the Power Rankings columns (team rating, last ten, margin, age, rating
// ranks) follow the efficiency numbers.

type Stat = "em" | "o" | "d" | "t" | "luck" | "sos" | "oppO" | "oppD" | "ncsos";

const col = (title: string, desc: string, lowBest = false): Col => ({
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

const EfficiencyRatings = (props: View<"efficiencyRatings">) => {
	const brand = useCollegeBrand("efficiencyRatings");
	useTitleBar({
		title: brand.name,
		titleLogo: brand.titleLogo,
		dropdown: {
			view: "efficiencyRatings",
			fields: [
				{
					key: "season",
					options: { type: "seasons" },
					value: props.collegeLevel ? props.season : 0,
				},
			],
		},
	});

	const {
		hideRatingsOnesDigit,
		hideTeamRatings,
		season: currentSeason,
	} = useLocal(["hideRatingsOnesDigit", "hideTeamRatings", "season"]);
	const coarseLevel = useCoarseLevel();
	const [showHealthy, setShowHealthy] = useState(true);

	if (!props.collegeLevel) {
		return <p>This page is only for the college level.</p>;
	}
	if (props.teams.length === 0) {
		return <p>No ratings for this season.</p>;
	}

	// Power Rankings' rules: team ratings shown only when the league shows
	// them, category ranks as grades when it hides them, and nothing from the
	// rosters at all before games when it hides them.
	const showTeamRatings = props.teamOvr.type === "current";
	const noGamesYet = props.teams.every(
		(t) => (t.powerRankings?.stats.gp ?? 0) === 0,
	);
	const showRatingRanks = !powerRankingIsJustTeamOvr({
		display: props.teamOvr,
		noGamesYet,
	});
	const coarseOvr = (value: number) =>
		hideRatingsOnesDigit && coarseAtLevel(coarseLevel, "college")
			? Math.floor(value / 10)
			: value;
	const actualShowHealthy = showHealthy || currentSeason !== props.season;
	const ratingKeys = showRatingRanks ? RATINGS : [];

	const cols = getCols(
		[
			"#",
			"Team",
			"Conference",
			"W",
			"L",
			col(
				"AdjEM",
				"Adjusted efficiency margin: points per 100 possessions better than an average team on a neutral floor",
			),
			col(
				"AdjO",
				"Adjusted offense: points scored per 100 possessions against an average defense",
			),
			col(
				"AdjD",
				"Adjusted defense: points allowed per 100 possessions against an average offense",
				true,
			),
			col(
				"AdjT",
				"Adjusted tempo: possessions per 40 minutes against an average opponent",
			),
			// (Nothing played yet: no luck or schedule.)
			...(props.preseason
				? []
				: [
						col(
							"Luck",
							"Wins per game above what each game's efficiencies would give",
						),
						col("SOS", "Strength of schedule: opponents' average AdjEM"),
						col("OppO", "Opponents' average AdjO"),
						col("OppD", "Opponents' average AdjD", true),
						col(
							"NCSOS",
							"Non-conference strength of schedule: non-conference opponents' average AdjEM",
						),
					]),
			...(showTeamRatings ? ["Current", "Healthy"] : []),
			"L10",
			`stat:${teamMovOrDiffStat}`,
			"AvgAge",
			...ratingKeys.map((key) => `rating:${key}`),
		],
		{ Team: { title: "School" } },
	);
	// (Rating ranks: 1 is best.)
	for (const c of cols.slice(cols.length - ratingKeys.length)) {
		c.sortSequence = ["asc", "desc"];
	}

	const cell = (t: (typeof props.teams)[number], stat: Stat, text: string) => ({
		value: (
			<span className="text-nowrap">
				{text}
				<span className="text-body-secondary small ms-1">{t.ranks[stat]}</span>
			</span>
		),
		sortValue: t.stats[stat],
		searchValue: text,
	});

	const powerRankingsCells = (
		pr: (typeof props.teams)[number]["powerRankings"],
	) => {
		const width = (showTeamRatings ? 2 : 0) + 3 + ratingKeys.length;
		if (pr === undefined) {
			return Array.from({ length: width }, () => null);
		}
		return [
			...(showTeamRatings
				? [
						{
							value:
								pr.ovr !== pr.ovrCurrent ? (
									<span className="text-danger">
										{coarseOvr(pr.ovrCurrent)}
									</span>
								) : (
									coarseOvr(pr.ovrCurrent)
								),
							searchValue: coarseOvr(pr.ovrCurrent),
							sortValue: pr.ovrCurrent,
						},
						coarseOvr(pr.ovr),
					]
				: []),
			pr.lastTen,
			wrappedTeamMovOrDiff(pr.stats),
			pr.avgAge?.toFixed(1),
			...ratingKeys.map((key) => {
				// (Already the school's rank in the category, 1 best.)
				const current = pr.otherCurrent[key]!;
				const healthy = pr.other[key]!;
				const render = (rank: number) =>
					hideTeamRatings ? gradeFromRank(rank, props.teams.length) : rank;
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
					searchValue: render(actualShowHealthy ? healthy : current),
					sortValue: actualShowHealthy ? healthy : current,
				};
			}),
		];
	};

	const rows: DataTableRow[] = props.teams.map((t) => ({
		key: t.tid,
		classNames: { "table-info": t.tid === props.userTid },
		data: [
			t.ranks.em,
			wrappedTeamLogoAndName(
				{
					tid: t.tid,
					seasonAttrs: {
						abbrev: t.abbrev,
						region: t.region,
						name: t.name,
						imgURL: t.imgURL,
					},
				},
				helpers.leagueUrl(["roster", `${t.abbrev}_${t.tid}`, props.season]),
			),
			t.conf,
			t.won,
			t.lost,
			{
				value: signed(t.stats.em, 2),
				sortValue: t.stats.em,
			},
			cell(t, "o", t.stats.o.toFixed(1)),
			cell(t, "d", t.stats.d.toFixed(1)),
			cell(t, "t", t.stats.t.toFixed(1)),
			...(props.preseason
				? []
				: [
						cell(t, "luck", luckText(t.stats.luck)),
						cell(t, "sos", signed(t.stats.sos, 2)),
						cell(t, "oppO", t.stats.oppO.toFixed(1)),
						cell(t, "oppD", t.stats.oppD.toFixed(1)),
						cell(t, "ncsos", signed(t.stats.ncsos, 2)),
					]),
			...powerRankingsCells(t.powerRankings),
		],
	}));

	const superCols = [
		{ title: "", colspan: props.preseason ? 9 : 10 },
		...(props.preseason ? [] : [{ title: "Strength of Schedule", colspan: 4 }]),
		...(showTeamRatings ? [{ title: "Team Rating", colspan: 2 }] : []),
		{ title: "", colspan: 3 },
		...(ratingKeys.length > 0
			? [
					{
						title: (
							<>
								Rating Ranks
								{currentSeason === props.season ? (
									<button
										type="button"
										className="btn btn-link p-0 border-0 align-baseline fw-bold ms-2"
										onClick={() => {
											setShowHealthy((val) => !val);
										}}
									>
										{showHealthy
											? "(Show with injuries)"
											: "(Show without injuries)"}
									</button>
								) : null}
							</>
						),
						colspan: ratingKeys.length,
					},
				]
			: []),
	];

	return (
		<>
			{props.preseason ? <p>Preseason ratings</p> : null}
			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={2}
				name={
					props.preseason
						? "CollegePowerRankingsPreseason"
						: "CollegePowerRankings"
				}
				rows={rows}
				superCols={superCols}
			/>
		</>
	);
};

export default EfficiencyRatings;
