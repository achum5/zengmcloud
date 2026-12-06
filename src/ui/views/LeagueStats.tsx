import { dropdownOptions } from "../hooks/useDropdownOptions.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { useLeagueWord } from "../hooks/useLeagueWord.ts";
import {
	DataTable,
	type DataTableCell,
} from "../components/DataTable/index.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import type { View } from "../../common/types.ts";
import { expandFieldingStats } from "../util/expandFieldingStats.baseball.ts";

// The college level: its regular season and postseason.
const COLLEGE_PLAYOFFS = [
	{ key: "college", label: "College" },
	{ key: "collegePlayoffs", label: "College Postseason" },
];

export const formatMaybeInteger = (x: number) =>
	Number.isInteger(x) ? String(x) : x.toFixed(1);

const LeagueStats = ({
	college,
	playoffs,
	seasons,
	stats,
	superCols,
	team,
	teamOpponent,
	ties,
	otl,
	usePts,
}: View<"leagueStats">) => {
	const collegePlayoffsKey =
		playoffs === "playoffs" ? "collegePlayoffs" : "college";
	const word = useLeagueWord(!!college);
	useTitleBar({
		title: `${word} Stats`,
		dropdown: {
			fields: [
				{
					key: "team",
					options: { type: "teams", all: true },
					value: team,
				},
				{
					key: "teamOpponent",
					label: "Stat type",
					options: dropdownOptions.teamAdvanced,
					value: teamOpponent,
				},
				{
					key: "playoffs",
					label: "Regular season or playoffs",
					options: college ? COLLEGE_PLAYOFFS : dropdownOptions.playoffs,
					value: college ? collegePlayoffsKey : playoffs,
				},
			],
			view: "leagueStats",
		},
	});

	// Every team, or every school.
	const all = team === "all" || team === "college";

	const basicColNames = all
		? ["Season", "# Teams", "stat:gp", "W", "L"]
		: ["Season", "stat:gp", "W", "L"];
	if (otl) {
		basicColNames.push("OTL");
	}
	if (ties) {
		basicColNames.push("T");
	}
	if (usePts) {
		basicColNames.push("PTS", "PTS%");
	} else {
		basicColNames.push("%");
	}
	basicColNames.push("AvgAge");

	let actualSuperCols;
	if (superCols) {
		actualSuperCols = helpers.deepCopy(superCols);
		if (actualSuperCols?.[0]) {
			actualSuperCols[0].colspan += 1;
		}

		if (actualSuperCols?.[0]) {
			actualSuperCols[0].colspan += 1;
			if (otl) {
				actualSuperCols[0].colspan += 1;
			}
			if (ties) {
				actualSuperCols[0].colspan += 1;
			}
			if (!all) {
				actualSuperCols[0].colspan -= 1;
			}
			if (usePts) {
				actualSuperCols[0].colspan += 2;
			} else {
				actualSuperCols[0].colspan += 1;
			}
		}
	}

	const cols = getCols([
		...basicColNames,
		...stats.map((stat) => {
			if (stat.startsWith("opp")) {
				return `stat:${stat.charAt(3).toLowerCase()}${stat.slice(4)}`;
			}
			return stat === "pos" ? "Pos" : `stat:${stat}`;
		}),
	]);
	if (college && all) {
		cols[1]!.title = "# Schools";
	}

	if (teamOpponent.endsWith("ShotLocations")) {
		cols.at(-7)!.title = "M";
		cols.at(-6)!.title = "A";
		cols.at(-5)!.title = "%";
	}

	if (
		__SPORT === "baseball" &&
		(teamOpponent === "fielding" || teamOpponent === "oppFielding")
	) {
		seasons = expandFieldingStats({
			rows: seasons,
			stats,
			allPositions: true,
			statsProperty: "stats",
		});
	}

	const rows = seasons.map((s) => {
		const otherStatColumns = ["won", "lost"];
		if (otl) {
			otherStatColumns.push("otl");
		}
		if (ties) {
			otherStatColumns.push("tied");
		}
		if (usePts) {
			otherStatColumns.push("pts", "ptsPct");
		} else {
			otherStatColumns.push("winp");
		}

		// Create the cells for this row.
		const data: { [key: string]: DataTableCell } = {
			season: {
				value: all ? (
					<a
						href={helpers.leagueUrl([
							"team_stats",
							s.season,
							teamOpponent,
							college ? collegePlayoffsKey : playoffs,
						])}
					>
						{s.season}
					</a>
				) : (
					<a
						href={helpers.leagueUrl([
							"roster",
							helpers.getTeamUrlPart(team),
							s.season,
						])}
					>
						{s.season}
					</a>
				),
				searchValue: s.season,
				sortValue: s.season,
			},
		};

		if (all) {
			data.numTeams = s.numTeams;
		}

		data.gp = formatMaybeInteger((s.stats as any).gp);
		data.won = formatMaybeInteger((s.stats as any).won);
		data.lost = formatMaybeInteger((s.stats as any).lost);

		if (otl) {
			data.otl = formatMaybeInteger((s.stats as any).otl);
		}
		if (ties) {
			data.tied = formatMaybeInteger((s.stats as any).tied);
		}
		if (usePts) {
			data.ptsPts = formatMaybeInteger((s.stats as any).ptsPts);
			data.ptsPct = helpers.roundWinp((s.stats as any).ptsPct);
		} else {
			data.winp = helpers.roundWinp((s.stats as any).winp);
		}

		data.avgAge = Number.isNaN(s.stats.avgAge)
			? null
			: (s.stats.avgAge as number).toFixed(1);

		for (const stat of stats) {
			data[stat] = helpers.roundStat(s.stats[stat], stat);
		}

		return {
			key:
				__SPORT === "baseball" &&
				(teamOpponent === "fielding" || teamOpponent === "oppFielding")
					? `${s.season}-${s.stats.pos}`
					: s.season,
			data: Object.values(data),
		};
	});

	const pagination = rows.length > 100;

	return (
		<>
			{college ? (
				<MoreLinks type="league" page="league_stats" college />
			) : (
				<MoreLinks type="league" page="league_stats" />
			)}
			<DataTable
				cols={cols}
				defaultSort={[0, "desc"]}
				defaultStickyCols={1}
				name={`LeagueStats${teamOpponent}`}
				pagination={pagination}
				rows={rows}
				superCols={actualSuperCols}
			/>
		</>
	);
};

export default LeagueStats;
