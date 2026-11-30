import { DataTable } from "../components/DataTable/index.tsx";
import { dropdownOptions } from "../hooks/useDropdownOptions.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";
import { wrappedAgeAtDeath } from "../components/AgeAtDeath.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { wrappedTeamAbbrevLink } from "../components/TeamAbbrevLink.tsx";
import { expandFieldingStats } from "../util/expandFieldingStats.baseball.ts";
import type {
	DataTableRow,
	DataTableWrappedCell,
	SortBy,
} from "../components/DataTable/index.tsx";
import { wrappedPlusMinus } from "../components/PlusMinus.tsx";
import { useLocal } from "../util/local.ts";
import { contractValueCell } from "../util/contractValueCell.tsx";
import { router } from "../router/index.ts";
import { useState } from "react";
import { safeLocalStorage } from "../util/safeLocalStorage.ts";

const ACTIVE_ROSTER_KEY = "playerStatsActiveRoster";

export const wrappedStatGameHigh = (
	ps: any,
	stat: string,
	statType?: string,
): string | undefined | DataTableWrappedCell => {
	if (__SPORT === "baseball") {
		// Catcher-only fielding stats
		if (
			ps.pos !== "C" &&
			(stat === "pb" || stat === "sbF" || stat === "csF" || stat === "csp")
		) {
			return undefined;
		}
	}

	if (stat.endsWith("Max")) {
		if (!Array.isArray(ps[stat])) {
			return undefined;
		}

		// Can be [max, gid] or (for career stats) [max, gid, abbrev, tid, season]
		const row = ps[stat] as unknown as
			| [number, number]
			| [number, number, string, number, number];

		const abbrev = row.length > 3 ? row[2] : ps.abbrev;
		const tid = row.length > 3 ? row[3] : ps.tid;
		const season = row.length > 3 ? row[4] : ps.season;

		const text = helpers.roundStat(row[0], stat, statType === "totals");

		return {
			value: (
				<a
					href={helpers.leagueUrl([
						"game_log",
						`${abbrev}_${tid}`,
						season,
						row[1],
					])}
				>
					{text}
				</a>
			),
			sortValue: row[0],
			searchValue: text,
		};
	}

	if (__SPORT === "basketball" && (stat === "pm100" || stat === "onOff100")) {
		return wrappedPlusMinus(ps[stat]);
	}

	return helpers.roundStat(ps[stat], stat, statType === "totals");
};

const PlayerStats = ({
	college,
	players,
	playoffs,
	season,
	seriesOptions,
	showContractValue,
	statType,
	stats,
	superCols,
	team,
}: View<"playerStats">) => {
	useTitleBar({
		title: "Player Stats",
		jumpTo: true,
		jumpToSeason: season,
		dropdown: {
			fields: [
				{
					key: "team",
					options: {
						type: "teams",
						all: true,
						remainingPlayoffTeams: true,
						watch: true,
					},
					value: college
						? team === "all"
							? "college"
							: team === "watch"
								? "college_watch"
								: team
						: team,
				},
				{
					key: "season",
					options: { type: "seasons", career: true, all: true },
					value: season,
				},
				{
					key: "statType",
					label: "Stat type",
					options: dropdownOptions.statTypesAdv,
					value: statType,
				},
				{
					key: "playoffs",
					label: "Regular season or playoffs",
					// And each playoff series the team played, on its own.
					options: college
						? dropdownOptions.collegePlayoffsCombined
						: [...dropdownOptions.playoffsCombined, ...seriesOptions],
					value: playoffs,
				},
			],
			view: "playerStats",
		},
	});
	const { season: currentSeason, userTid } = useLocal(["season", "userTid"]);

	// One team, this season: only the men on its roster now, like the roster
	// page - not the ones traded away or released (a past season shows
	// everyone who played for the team that year). On unless turned off.
	const [activeRoster, setActiveRoster] = useState(
		() => safeLocalStorage.getItem(ACTIVE_ROSTER_KEY) !== "false",
	);
	const showActiveRoster = typeof team === "number" && season === currentSeason;
	if (showActiveRoster && activeRoster) {
		players = players.filter((p) => p.tid === team);
	}

	const cols = getCols(
		[
			"#",
			"Name",
			"Pos",
			"Age",
			"Experience",
			"Team",
			// Inserted after the leading block on purpose: the football sortCol
			// indices below count from the front, and the shotLocations titles count
			// from the back. This column is basketball-only and never present for
			// season === "all", so it can't disturb either.
			...(showContractValue ? ["Contract Value"] : []),
			...(season === "all" ? ["Season"] : []),
			...stats.map((stat) =>
				stat === "pos"
					? "Pos"
					: `stat:${stat.endsWith("Max") ? stat.replace("Max", "") : stat}`,
			),
		],
		// (Years in the league - not the Age column next to it. A school's:
		// years in college.)
		college
			? {
					Experience: { title: "Yrs", desc: "Years in College" },
					Team: { title: "School" },
				}
			: { Experience: { title: "YOE" } },
	);

	if (statType === "shotLocations") {
		cols.at(-7)!.title = "M";
		cols.at(-6)!.title = "A";
		cols.at(-5)!.title = "%";
	}

	let sortCol = cols.length - 1;
	if (__SPORT === "football") {
		// These absolute indices account for the leading Name/Pos/Age/YOE/Team
		// columns; adjust here if that leading block changes.
		if (statType === "passing") {
			sortCol = 10;
		} else if (statType === "rushing") {
			sortCol = cols.length - 3;
		} else if (statType === "defense") {
			sortCol = 17;
		} else if (statType === "kicking") {
			sortCol = cols.length - 11;
		} else if (statType === "returns") {
			sortCol = 13;
		}
	}

	if (__SPORT === "baseball" && statType === "fielding") {
		players = expandFieldingStats({
			rows: players,
			stats,
			statsProperty: "stats",
		});
	}

	const rows: DataTableRow<"player">[] = players.map((p) => {
		// HACKS to show right stats, info
		let actualAbbrev;
		let actualTid;
		if (season === "career") {
			actualAbbrev = p.abbrev;
			actualTid = p.tid;
		} else {
			actualAbbrev = p.stats.abbrev;
			actualTid = p.stats.tid;
		}
		const statsRow = stats.map((stat) =>
			wrappedStatGameHigh(p.stats, stat, statType),
		);

		let key;
		if (__SPORT === "baseball" && statType === "fielding") {
			// pos is added by expandFieldingStats
			const pos = "pos" in p.stats ? p.stats.pos : undefined;
			key = `${p.pid}-${p.stats.season}-${pos}`;
		} else if (season === "all") {
			key = `${p.pid}-${p.stats.season}`;
		} else {
			key = p.pid;
		}

		const numericSeason = season === "career" ? undefined : p.stats.season;

		return {
			key,
			metadata: {
				type: "player",
				pid: p.pid,
				season: season === "all" ? p.stats.season : season,
				// (One series is still the playoffs, as far as a row goes.)
				playoffs:
					playoffs === "regularSeason" || playoffs === "combined"
						? playoffs
						: "playoffs",
			},
			data: [
				null,
				wrappedPlayerNameLabels({
					pid: p.pid,
					injury: p.injury,
					season: numericSeason,
					skills: p.skills,
					jerseyNumber: p.stats.jerseyNumber,
					defaultWatch: p.watch,
					firstName: p.firstName,
					firstNameShort: p.firstNameShort,
					lastName: p.lastName,
					awards: p.awards,
					awardsSeason: numericSeason,
				}),
				p.pos,

				// Only show age at death for career totals, otherwise just use current age
				season === "career"
					? wrappedAgeAtDeath(p.age, p.ageAtDeath)
					: p.stats.season - p.born.year,

				p.experience,

				wrappedTeamAbbrevLink({
					tid: actualTid,
					abbrev: actualAbbrev,
					season: numericSeason,
				}),

				...(showContractValue ? [contractValueCell(p.contractValue)] : []),

				...(season === "all" ? [p.stats.season] : []),

				...statsRow,
			],
			classNames: {
				"table-danger": p.hof,
				"table-info": actualTid === userTid,
			},
		};
	});

	// Its own saved sort and columns for each set of columns there is - a
	// season's (Contract Value in it, whichever games: regular season,
	// playoffs, one series), every season's (a Season column), a career's -
	// so one's are never put on the other's columns, shifted one over.
	const layout = season === "all" ? "All" : season === "career" ? "Career" : "";

	// A link can open the table sorted by one stat, as if its column had been
	// clicked: ?sort=pts (a player's All-Time Ranks link here that way).
	const sortStat = new URLSearchParams(router.location.search).get("sort");
	const sortIndex = (stats as string[]).indexOf(sortStat ?? "");
	const sortOverride: SortBy | undefined =
		sortIndex === -1
			? undefined
			: [cols.length - stats.length + sortIndex, "desc"];

	return (
		<>
			{college ? (
				<MoreLinks
					type="playerStats"
					page="player_stats"
					season={typeof season === "number" ? season : undefined}
					college
				/>
			) : (
				<>
					<MoreLinks
						type="playerStats"
						page="player_stats"
						season={typeof season === "number" ? season : undefined}
						statType={statType}
						keepSelfLink
					/>

					<p>
						Players on your team are{" "}
						<span className="text-info">highlighted in blue</span>. Players in
						the Hall of Fame are{" "}
						<span className="text-danger">highlighted in red</span>.
					</p>
				</>
			)}

			{showActiveRoster ? (
				<div className="form-check form-switch mb-2">
					<input
						className="form-check-input"
						type="checkbox"
						role="switch"
						id="player-stats-active-roster"
						checked={activeRoster}
						onChange={() => {
							const next = !activeRoster;
							setActiveRoster(next);
							safeLocalStorage.setItem(
								ACTIVE_ROSTER_KEY,
								next ? "true" : "false",
							);
						}}
					/>
					<label
						className="form-check-label"
						htmlFor="player-stats-active-roster"
					>
						Active roster
					</label>
				</div>
			) : null}

			<DataTable
				key={sortStat ?? ""}
				cols={cols}
				defaultSort={[sortCol, "desc"]}
				defaultStickyCols={window.mobile ? 0 : 2}
				name={`PlayerStats${statType}${layout}${college ? "College" : ""}`}
				rankCol={0}
				rows={rows}
				sortOverride={sortOverride}
				superCols={superCols}
				pagination
			/>
		</>
	);
};

export default PlayerStats;
