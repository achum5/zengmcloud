import { withoutMissingImpactStats } from "../../../common/impactStats.ts";
import { useState } from "react";
import type {
	PlayerAward,
	PlayerStatAttr,
	PlayerStatsTables,
	View,
} from "../../../common/types.ts";
import { helpers } from "../../util/helpers.ts";
import { getCols } from "../../../common/getCols.ts";
import {
	highlightLeaderText,
	SeasonLink,
	wrappedMaybeBold,
} from "./common.tsx";
import { expandFieldingStats } from "../../util/expandFieldingStats.baseball.ts";
import { wrappedStatGameHigh } from "../PlayerStats.tsx";
import {
	SeasonIcons,
	seasonWithIconsCol,
} from "../../components/SeasonIcons.tsx";
import HideableSection from "../../components/HideableSection.tsx";
import { DataTable } from "../../components/DataTable/index.tsx";
import clsx from "clsx";
import { useSelectedSeasonsFooter } from "./useSelectedSeasonsFooter.ts";
import type { FooterRow } from "../../components/DataTable/Footer.tsx";
import { wrappedTeamAbbrevLink } from "../../components/TeamAbbrevLink.tsx";
import type { SuperCol } from "../../components/DataTable/index.tsx";
import { formatSeasonRuns } from "../../util/formatSeasonRuns.ts";
import type { PlayerTeamStats } from "./usePlayerTeamStats.ts";
import { SeasonNoteButton } from "../../components/SeasonNoteButton.tsx";
import type { SeasonNoteSection } from "../../../common/seasonNote.ts";
import type { RecapLink } from "../../util/linkifyRecap.ts";
import { wrappedSeasonAwards } from "./SeasonAwards.tsx";
import { hasNonZeroStat } from "../../../common/statValue.ts";
import { useIncludeCollege } from "../../util/includeCollege.ts";

type PlayerView = View<"player">["player"];

// A pro's college lines, for "Include college" on his pro tables: his
// college career as the college side's tables show it.
export type CollegeLines = Pick<
	PlayerView,
	"stats" | "careerStats" | "careerStatsPlayoffs" | "careerStatsCombined"
> & {
	awards: PlayerAward[];
	awardsBySeason: Map<number, PlayerAward[]>;
};

const hasStats = (
	careerStats: View<"player">["player"][
		| "careerStats"
		| "careerStatsPlayoffs"
		| "careerStatsCombined"],
	onlyShowIf: PlayerStatAttr[] | undefined,
) => {
	// For careerStatPlayoffs gp is undefined if there are no stats rows, ugh
	if (careerStats.gp === 0 || careerStats.gp === undefined) {
		return false;
	}

	if (onlyShowIf !== undefined) {
		for (const stat of onlyShowIf) {
			if (hasNonZeroStat(careerStats[stat])) {
				return true;
			}
		}

		return false;
	}

	return true;
};

export const StatsTable = ({
	awardsBySeason,
	name,
	onlyShowIf,
	p,
	stats: allStats,
	superCols,
	leaders,
	teamStats,
	seasonNotes,
	noteLinksBySeason,
	college,
	level,
}: {
	awardsBySeason: Map<number, PlayerAward[]>;
	name: string;
	onlyShowIf?: PlayerStatAttr[];
	p: View<"player">["player"];
	stats: PlayerStatsTables[string]["stats"];
	superCols?: SuperCol[];
	leaders: View<"player">["leaders"];
	teamStats?: PlayerTeamStats;
	// The player's writeups, keyed by the season they're about. Only passed to
	// the first stats table - a career's worth of arrows repeated down five
	// tables would be noise, and they'd all open the same thing.
	seasonNotes?: Map<number, SeasonNoteSection[]>;
	noteLinksBySeason?: (season: number | undefined) => RecapLink[];
	// His college lines: an "Include college" checkbox puts them in.
	college?: CollegeLines;
	// The college side: p is his college career (the schools his teams, the
	// postseason his playoffs, each year opening his college games).
	level?: "college";
}) => {
	const collegeLevel = level === "college";
	const stats = withoutMissingImpactStats(allStats, p.stats);
	const [includeCollege] = useIncludeCollege();
	const isBaseballFielding = __SPORT === "baseball" && name === "Fielding";
	const withCollege =
		college !== undefined && includeCollege && !isBaseballFielding;

	const hasRegularSeasonStats =
		hasStats(p.careerStats, onlyShowIf) ||
		(withCollege && hasStats(college.careerStats, onlyShowIf));
	const hasPlayoffStats =
		hasStats(p.careerStatsPlayoffs, onlyShowIf) ||
		(withCollege && hasStats(college.careerStatsPlayoffs, onlyShowIf));

	// The tab shown is worked out from the lines there are now, until a tab is
	// clicked: regular season, or playoffs if that's all we have. Lines come
	// and go (a game simmed, "Include college" turned on or off), so a tab
	// picked when there were none isn't kept once there are.
	const [picked, setPlayoffs] = useState<boolean | "combined" | undefined>();
	let playoffs: boolean | "combined" =
		picked ?? (!hasRegularSeasonStats && hasPlayoffStats);

	// A clicked tab with nothing in it gives way to the one with something
	if (hasRegularSeasonStats && !hasPlayoffStats && playoffs === true) {
		playoffs = false;
	}
	if (!hasRegularSeasonStats && hasPlayoffStats && playoffs === false) {
		playoffs = true;
	}

	let playerStats = p.stats.filter((ps) => ps.playoffs === playoffs);
	const collegeStats = withCollege
		? college.stats.filter((ps) => ps.playoffs === playoffs)
		: [];

	const selection = useSelectedSeasonsFooter(p.pid, level);

	if (!hasRegularSeasonStats && !hasPlayoffStats) {
		return null;
	}

	const careerStats =
		playoffs === "combined"
			? p.careerStatsCombined
			: playoffs
				? p.careerStatsPlayoffs
				: p.careerStats;

	const cols = getCols(
		[
			"Year",
			"Team",
			"Age",
			...stats.map((stat) =>
				stat === "pos"
					? "Pos"
					: `stat:${stat.endsWith("Max") ? stat.replace("Max", "") : stat}`,
			),
			"Awards",
		],
		{
			Year: seasonWithIconsCol,
			...(collegeLevel ? { Team: { title: "School" } } : {}),
		},
	);

	if (superCols) {
		superCols = helpers.deepCopy(superCols);

		// The groups are written for the Player Stats page, whose leading
		// columns are not this table's: it starts Name, Pos, Age, YOE, Team
		// where this one starts Year, Team, Age. Only the trailing groups are
		// fixed - each names a run of stats - so rather than adjust the leading
		// blank by a number that has to be kept in step with two column lists,
		// it takes whatever is left over.
		const first = superCols[0];
		if (first) {
			const grouped = superCols
				.slice(1)
				.reduce((total, superCol) => total + superCol.colspan, 0);

			// The Awards column on the end belongs to no group, and gets a
			// blank of its own so the header row is not short.
			first.colspan = cols.length - grouped - 1;
			superCols.push({ title: "", colspan: 1 });
		}
	}

	if (__SPORT === "basketball" && name === "Shot Locations") {
		cols.at(-3)!.title = "M";
		cols.at(-2)!.title = "A";
		cols.at(-1)!.title = "%";
	}

	let footer: FooterRow[];
	if (isBaseballFielding) {
		playerStats = expandFieldingStats({
			rows: playerStats,
			stats,
		});

		footer = expandFieldingStats({
			rows: [careerStats],
			stats,
			addDummyPosIndex: true,
		}).map((object, i) => ({
			data: [
				i === 0 ? "Career" : null,
				null,
				null,
				...stats.map((stat) => wrappedStatGameHigh(object, stat)),
				null,
			],
		}));
	} else {
		// (No pro line yet, with only his college lines shown: no pro Career.)
		footer = hasStats(careerStats, undefined)
			? [
					{
						data: [
							"Career",
							null,
							null,
							...stats.map((stat) => wrappedStatGameHigh(careerStats, stat)),
							null,
						],
					},
				]
			: [];
		if (withCollege) {
			const collegeCareer =
				playoffs === "combined"
					? college.careerStatsCombined
					: playoffs
						? college.careerStatsPlayoffs
						: college.careerStats;
			if (hasStats(collegeCareer, undefined)) {
				footer.push({
					classNames: "text-body-secondary",
					data: [
						"College",
						null,
						null,
						...stats.map((stat) => wrappedStatGameHigh(collegeCareer, stat)),
						null,
					],
				});
			}
		}

		// Per-team career totals (like the team rows basketball-reference shows
		// under a career line). Only when the player suited up for more than one
		// team; each row aggregates that team's seasons in the current
		// regular-season / playoffs / combined mode. Ordered oldest-team-first.
		if (teamStats && teamStats.length > 1) {
			const teamRows = teamStats
				.map((entry) => {
					const rowsForTeam = playerStats.filter((ps) => ps.tid === entry.tid);
					if (rowsForTeam.length === 0) {
						// This team has no rows in the current mode (e.g. never reached the
						// playoffs while on it), so skip its subtotal here.
						return undefined;
					}
					const seasons = rowsForTeam.map((ps) => ps.season);
					const lastRow = rowsForTeam.at(-1)!;
					const teamCareerStats =
						playoffs === "combined"
							? entry.careerStatsCombined
							: playoffs
								? entry.careerStatsPlayoffs
								: entry.careerStats;
					return {
						firstSeason: Math.min(...seasons),
						seasons,
						abbrev: lastRow.abbrev,
						tid: entry.tid,
						lastSeason: Math.max(...seasons),
						teamCareerStats,
					};
				})
				.filter((row) => row !== undefined)
				.sort((a, b) => a.firstSeason - b.firstSeason);

			for (const row of teamRows) {
				const runs = formatSeasonRuns(row.seasons);
				footer.push({
					classNames: "text-body-secondary",
					data: [
						runs.single
							? runs.short
							: { value: <span title={runs.full}>{runs.short}</span> },
						wrappedTeamAbbrevLink({
							abbrev: row.abbrev,
							season: row.lastSeason,
							tid: row.tid,
						}),
						null,
						...stats.map((stat) =>
							wrappedStatGameHigh(row.teamCareerStats, stat),
						),
					],
				});
			}
		}

		// Selected-rows subtotal: when the user has checked 2+ season rows, sum
		// exactly those seasons (see the checkboxes added to each row below). One
		// checked row is redundant with its own line, so we only show it at 2+.
		if (selection.selected.size >= 2) {
			const selectedSeasons = [...selection.selected];
			const runs = formatSeasonRuns(selectedSeasons);
			const label = (
				<div className="d-flex align-items-center gap-1">
					<button
						type="button"
						className="btn-close btn-close-sm"
						style={{ fontSize: "0.6rem" }}
						title="Clear selection"
						onClick={selection.clear}
					/>
					<span title={runs.single ? undefined : runs.full}>
						{runs.short}
						{selection.status === "error" ? (
							<span className="glyphicon glyphicon-exclamation-sign text-danger ms-1" />
						) : null}
					</span>
				</div>
			);

			const selectedStats = selection.data
				? playoffs === "combined"
					? selection.data.careerStatsCombined
					: playoffs
						? selection.data.careerStatsPlayoffs
						: selection.data.careerStats
				: undefined;

			footer.push({
				classNames: clsx("table-primary", {
					"text-body-secondary":
						selection.status === "loading" || !selectedStats,
				}),
				data: [
					{ value: label },
					null,
					null,
					...stats.map((stat) =>
						selectedStats ? wrappedStatGameHigh(selectedStats, stat) : null,
					),
				],
			});
		}
	}

	const leadersType =
		playoffs === "combined"
			? "combined"
			: playoffs === true
				? "playoffs"
				: "regularSeason";

	let hasLeader = false;
	if (leadersType) {
		LEADERS_LOOP: for (const row of Object.values(leaders)) {
			if (row?.attrs.has("age")) {
				hasLeader = true;
				break;
			}

			for (const stat of stats) {
				if (row?.[leadersType].has(stat)) {
					hasLeader = true;
					break LEADERS_LOOP;
				}
			}
		}
	}

	// Let the user click season rows (the normal row highlight) to subtotal them
	// (see the footer above). Pointless with a single season, and n/a for the
	// baseball fielding table (multiple position rows per season).
	const selectableSeasons = new Set(playerStats.map((ps) => ps.season));
	const showSelection = !isBaseballFielding && selectableSeasons.size >= 2;

	// Which season each selectable row belongs to, so a row highlight toggles
	// that season (and every row of a selected season shows highlighted).
	const rowKeyToSeason = new Map<number | string, number>();

	const rows = [];

	// His college lines first (they came first), then his pro ones.
	const shownRows = [
		...collegeStats.map((ps) => ({ ps, isCollege: true })),
		...playerStats.map((ps) => ({ ps, isCollege: false })),
	];

	let prevSeason;
	for (const [i, { ps, isCollege }] of shownRows.entries()) {
		// Add blank rows for gap years if necessary
		if (prevSeason !== undefined && prevSeason < ps.season - 1) {
			const gapSeason = prevSeason + 1;

			rows.push({
				key: `gap-${gapSeason}`,
				data: [
					{
						searchValue: gapSeason,

						// i is used to index other sorts, so we need to fit in between
						sortValue: i - 0.5,

						value: null,
					},
					null,
					null,
					...stats.map(() => null),
				],
				classNames: "table-secondary",
			});
		}

		prevSeason = ps.season;

		const className = ps.hasTot ? "text-body-secondary" : undefined;
		if (showSelection && !isCollege) {
			rowKeyToSeason.set(i, ps.season);
		}
		const rowAwards = isCollege ? college!.awardsBySeason : awardsBySeason;
		const rowLeaders = isCollege ? undefined : leaders[ps.season];

		rows.push({
			key: isCollege ? `college-${i}` : i,
			data: [
				{
					searchValue: ps.season,
					sortValue: i,
					value: (
						<>
							<SeasonLink
								className={className}
								college={isCollege || collegeLevel}
								pid={p.pid}
								season={ps.season}
							/>{" "}
							<SeasonIcons
								season={ps.season}
								awards={isCollege ? college!.awards : p.awards}
								playoffs={playoffs === true}
							/>
							{seasonNotes?.get(ps.season) ? (
								<SeasonNoteButton
									header={ps.season}
									linksFor={noteLinksBySeason ?? (() => [])}
									sections={seasonNotes.get(ps.season)!}
									title={`Read the ${ps.season} writeup`}
								/>
							) : null}
						</>
					),
				},
				wrappedTeamAbbrevLink({
					abbrev: ps.abbrev,
					className,
					season: ps.season,
					tid: ps.tid,
				}),
				wrappedMaybeBold(rowLeaders?.attrs.has("age"), ps.age),
				...stats.map((stat) =>
					wrappedMaybeBold(
						!ps.hasTot && rowLeaders?.[leadersType].has(stat),
						wrappedStatGameHigh(ps, stat),
					),
				),
				ps.hasTot
					? undefined
					: wrappedSeasonAwards({
							awards: rowAwards.get(ps.season),
							season: ps.season,
						}),
			],
			classNames: className,
		});
	}

	// Row keys whose season is currently selected, so those rows show the
	// highlight; clicking a row toggles its whole season.
	const selectedRowKeys = new Set<number | string>();
	if (showSelection) {
		for (const [key, season] of rowKeyToSeason) {
			if (selection.selected.has(season)) {
				selectedRowKeys.add(key);
			}
		}
	}
	const rowSelect = showSelection
		? {
				selectedKeys: selectedRowKeys,
				onToggle: (key: number | string) => {
					const season = rowKeyToSeason.get(key);
					if (season !== undefined) {
						selection.toggle(season);
					}
				},
			}
		: undefined;

	return (
		<HideableSection
			title={name}
			description={hasLeader ? highlightLeaderText : null}
		>
			<DataTable
				classNameWrapper="mb-3"
				cols={cols}
				controls="menu"
				defaultSort={[0, "asc"]}
				defaultStickyCols={2}
				footer={footer}
				name={`Player:${name}`}
				rows={rows}
				rowSelect={rowSelect}
				superCols={superCols}
				title={
					<div className="d-flex flex-wrap align-items-center column-gap-3">
						<ul className="nav nav-tabs border-bottom-0">
							{hasRegularSeasonStats ? (
								<li className="nav-item">
									<button
										className={clsx("nav-link", {
											active: playoffs === false,
											"border-bottom": playoffs === false,
										})}
										onClick={() => {
											setPlayoffs(false);
										}}
									>
										Regular Season
									</button>
								</li>
							) : null}
							{hasPlayoffStats ? (
								<li className="nav-item">
									<button
										className={clsx("nav-link", {
											active: playoffs === true,
											"border-bottom": playoffs === true,
										})}
										onClick={() => {
											setPlayoffs(true);
										}}
									>
										{collegeLevel ? "Postseason" : "Playoffs"}
									</button>
								</li>
							) : null}
							{hasRegularSeasonStats && hasPlayoffStats ? (
								<li className="nav-item">
									<button
										className={clsx("nav-link", {
											active: playoffs === "combined",
											"border-bottom": playoffs === "combined",
										})}
										onClick={() => {
											setPlayoffs("combined");
										}}
									>
										Combined
									</button>
								</li>
							) : null}
						</ul>
					</div>
				}
			/>
		</HideableSection>
	);
};
