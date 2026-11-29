import useTitleBar from "../../hooks/useTitleBar.tsx";
import { helpers } from "../../util/helpers.ts";
import { getCols } from "../../../common/getCols.ts";
import { DataTable } from "../../components/DataTable/index.tsx";
import type { View } from "../../../common/types.ts";
import { frivolitiesMenu } from "../../util/frivolities.ts";
import GOATFormula from "./GOATFormula.tsx";
import { wrappedPlayerNameLabels } from "../../components/PlayerNameLabels.tsx";
import type { Col, DataTableRow } from "../../components/DataTable/index.tsx";
import { wrappedTeamAbbrevLink } from "../../components/TeamAbbrevLink.tsx";
import { wrappedCurrency } from "../../components/wrappedCurrency.ts";
import { SafeHtml } from "../../components/SafeHtml.tsx";
import { useLocal } from "../../util/local.ts";
import { injuryDropCell } from "../../util/injuryDropCell.ts";
import { GoatBreakdown, formatGoatValue } from "./GoatBreakdown.tsx";
import { schoolTid } from "../../../common/college.ts";

export const getValue = (
	obj: any,
	key: View<"most">["extraCols"][number]["key"],
) => {
	return typeof key === "string"
		? obj[key]
		: key.length === 2
			? obj[key[0]][key[1]]
			: obj[key[0]][key[1]][key[2]];
};

const Most = ({
	college,
	description,
	extraCols,
	extraProps,
	players,
	stats,
	title,
	type,
}: View<"most">) => {
	useTitleBar({ title, customMenu: frivolitiesMenu });

	const local = useLocal(["challengeNoRatings", "schoolSid", "userTid"]);
	const { challengeNoRatings } = local;
	// (The college level: the coach's school.)
	const userTid = college
		? local.schoolSid === undefined
			? undefined
			: schoolTid(local.schoolSid)
		: local.userTid;

	const hasBestSeasonOverride = players.some(
		(p) => p.most?.extra?.bestSeasonOverride !== undefined,
	);

	const superCols = [
		{
			title: "",
			colspan: 7 + extraCols.length,
		},
		{
			title: hasBestSeasonOverride ? "Season Stats" : "Best Season",
			colspan: 2 + stats.length,
		},
		{
			title: "Career Stats",
			colspan: stats.length,
		},
	];

	const cols = getCols(
		[
			"#",
			"Name",
			...extraCols.map((x): string | Col =>
				// (A recruit's stars, on the college level's recruiting lists.)
				x.colName === "Stars"
					? {
							title: "Stars",
							desc: "Recruiting Stars",
							sortSequence: ["desc", "asc"],
							sortType: "number",
						}
					: x.colName,
			),
			"Pos",
			"Drafted",
			"Retired",
			"Pick",
			"Peak Ovr",
			"Year",
			"Team",
			...stats.map((stat) => `stat:${stat}`),
			...stats.map((stat) => `stat:${stat}`),
		],
		// The college level: college careers, as the College Hall of Fame.
		college
			? {
					Retired: { title: "Left", desc: "Last College Season" },
					Team: { title: "School" },
					"# Teams": { title: "# Schools" },
					"Rookie Ovr": {
						title: "Freshman Ovr",
						desc: "Freshman Overall Rating",
					},
				}
			: undefined,
	);

	const rows: DataTableRow<"player">[] = players.map((p, i) => {
		const showRatings = !challengeNoRatings || p.retiredYear !== Infinity;

		const draftPick =
			p.draft.round > 0 ? `${p.draft.round}-${p.draft.pick}` : "";

		const hasBestStats = p.bestStats.season !== undefined;

		return {
			key: i,
			metadata: {
				type: "player",
				pid: p.pid,
				season:
					p.most?.extra?.bestSeasonOverride ??
					p.most?.extra?.season ??
					"career",
				playoffs: "regularSeason",
			},
			data: [
				p.rank,
				wrappedPlayerNameLabels({
					awards: p.awards,
					jerseyNumber: p.jerseyNumber,
					pid: p.pid,
					firstName: p.firstName,
					firstNameShort: p.firstNameShort,
					lastName: p.lastName,
				}),
				...extraCols.map((x) => {
					const value = getValue(p, x.key);
					if (x.colName === "Amount") {
						return wrappedCurrency(value / 1000, "M");
					}
					if (x.colName === "Prog") {
						return helpers.plusMinus(value, 0);
					}
					if (x.colName === "Ovr Drop") {
						return injuryDropCell(value);
					}
					if (x.colName === "GOAT") {
						return {
							value: (
								<GoatBreakdown
									name={`${p.firstName} ${p.lastName}`}
									pid={p.pid}
									season={p.most?.extra?.bestSeasonOverride}
									value={value}
								/>
							),
							sortValue: value,
							searchValue: formatGoatValue(value),
						};
					}
					if (x.colName.startsWith("stat:")) {
						const stat = x.colName.replace("stat:", "");
						return helpers.roundStat(value, stat);
					}
					if (x.colName === "Team") {
						return (
							<a
								href={helpers.leagueUrl([
									"team_history",
									`${value.abbrev}_${value.tid}`,
								])}
							>
								{value.abbrev}
							</a>
						);
					}
					if (x.colName === "Ovr" && !showRatings) {
						return null;
					}
					return value;
				}),
				p.bestPos,
				college && p.draft.round === 0 ? null : p.draft.year,
				p.retiredYear === Infinity ? null : p.retiredYear,
				draftPick,
				showRatings ? p.peakOvr : null,
				p.bestStats.season,
				hasBestStats
					? wrappedTeamAbbrevLink({
							tid: p.bestStats.tid,
							abbrev: p.bestStats.abbrev,
							season: p.bestStats.season,
						})
					: null,
				...stats.map((stat) =>
					hasBestStats ? helpers.roundStat(p.bestStats[stat], stat) : null,
				),
				...stats.map((stat) =>
					hasBestStats ? helpers.roundStat(p.careerStats[stat], stat) : null,
				),
			],
			classNames: {
				"table-danger": p.hof,
				"table-success": p.retiredYear === Infinity,
				"table-info": userTid !== undefined && p.statsTids.includes(userTid),
			},
		};
	});

	return (
		<>
			{description ? (
				<p>
					<SafeHtml dirty={description} />
				</p>
			) : null}

			{type === "goat" || type === "goat_season" ? (
				<GOATFormula
					key={type}
					customAwards={extraProps.customAwards}
					formula={extraProps.formula}
					oldAwards={extraProps.oldAwards}
					simpleAwards={extraProps.simpleAwards}
					stats={extraProps.stats}
					type={type === "goat_season" ? "season" : "career"}
				/>
			) : null}

			{college ? (
				<p>
					Players who have played for your school are{" "}
					<span className="text-info">highlighted in blue</span>. Players still
					in college are{" "}
					<span className="text-success">highlighted in green</span>. College
					Hall of Famers are{" "}
					<span className="text-danger">highlighted in red</span>.
				</p>
			) : (
				<p>
					Players who have played for your team are{" "}
					<span className="text-info">highlighted in blue</span>. Active players
					are <span className="text-success">highlighted in green</span>. Hall
					of Famers are <span className="text-danger">highlighted in red</span>.
				</p>
			)}

			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={window.mobile ? 0 : 2}
				name={`Most_${type}`}
				rows={rows}
				superCols={superCols}
			/>
		</>
	);
};

export default Most;
