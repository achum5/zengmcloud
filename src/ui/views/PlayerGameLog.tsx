import useTitleBar from "../hooks/useTitleBar.tsx";
import { RankTag } from "../components/SchoolRank.tsx";
import { dropdownOptions } from "../hooks/useDropdownOptions.tsx";
import type { View } from "../../common/types.ts";
import TopStuff from "./Player/TopStuff.tsx";
import {
	renderSeasonNote,
	seasonNoteSectionsFor,
} from "../../common/seasonNote.ts";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import { NoGamesMessage } from "./GameLog.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import clsx from "clsx";
import { InjuryIcon } from "../components/InjuryIcon.tsx";
import { local, useLocal } from "../util/local.ts";
import { displaySeed } from "../../common/college.ts";
import { HighlightsButton } from "../components/HighlightsButton.tsx";
import {
	gameLogAveragesRow,
	useGameLogSelection,
} from "../util/gameLogAverages.tsx";
import { isAllStarTid } from "../../common/specialGames.ts";
import {
	TeamAbbrevLink,
	wrappedTeamAbbrevLink,
} from "../components/TeamAbbrevLink.tsx";

type DecisionPlayer = {
	w: number;
	l: number;
	sv: number;
	bs: number;
	hld: number;
	seasonStats: {
		w: number;
		l: number;
		sv: number;
		bs: number;
		hld: number;
	};
};

const baseballDecision = (p: DecisionPlayer) => {
	if (p.w > 0) {
		if (p.bs > 0) {
			return "BW";
		}

		return "W";
	}

	if (p.l > 0) {
		if (p.bs > 0) {
			return "BL";
		}
		if (p.hld > 0) {
			return "HL";
		}
		return "L";
	}

	if (p.sv > 0) {
		return "SV";
	}

	if (p.bs > 0) {
		return "BS";
	}

	if (p.hld > 0) {
		return "H";
	}
};

const baseballDecisionGames = (
	p: DecisionPlayer,
	decision: NonNullable<ReturnType<typeof baseballDecision>>,
) => {
	if (
		decision === "W" ||
		decision === "BW" ||
		decision === "L" ||
		decision === "BL" ||
		decision === "HL"
	) {
		return {
			count: p.seasonStats.w + p.seasonStats.l,
			formatted: helpers.formatRecord({
				won: p.seasonStats.w,
				lost: p.seasonStats.l,
			}),
		};
	} else if (decision === "SV") {
		return {
			count: p.seasonStats.sv,
			formatted: `${p.seasonStats.sv}`,
		};
	} else if (decision === "BS") {
		return {
			count: p.seasonStats.bs,
			formatted: `${p.seasonStats.bs}`,
		};
	} else if (decision === "H") {
		return {
			count: p.seasonStats.hld,
			formatted: `${p.seasonStats.hld}`,
		};
	} else {
		throw new Error("Should never happen");
	}
};

export const BaseballDecision = ({
	className,
	hideRecord,
	p,
	wlColors,
}: {
	className?: string;
	hideRecord: boolean; // Useful for ASG or exhibition
	p: DecisionPlayer;
	wlColors?: boolean;
}) => {
	const decision = baseballDecision(p);
	if (decision !== undefined) {
		const colorClassName = wlColors
			? decision === "W" || decision === "BW"
				? "text-success"
				: decision === "L" || decision === "BL" || decision === "HL"
					? "text-danger"
					: undefined
			: undefined;
		const { formatted } = baseballDecisionGames(p, decision);

		return (
			<span className={clsx(colorClassName, className)}>
				{decision}
				{hideRecord || formatted === undefined ? null : <> ({formatted})</>}
			</span>
		);
	}

	return null;
};

const wrappedSeedAndTeamAbbrevLink = (
	seed: number | string | undefined,
	props: Parameters<typeof wrappedTeamAbbrevLink>[0],
) => {
	const cell = wrappedTeamAbbrevLink(props);

	return {
		...cell,
		value: (
			<>
				{seed !== undefined ? `${seed}. ` : null}
				{cell.value}
			</>
		),
	};
};

const wrappedBaseballDecision = (p: DecisionPlayer, hideRecord: boolean) => {
	let searchValue: string | undefined;
	let sortValue = ""; // Otherwise it doesn't work if undefined
	const decision = baseballDecision(p);
	if (decision !== undefined) {
		const { count, formatted } = baseballDecisionGames(p, decision);
		sortValue = `${decision}${count + 10000}`;
		searchValue = hideRecord ? decision : `${decision} (${formatted})`;
	}

	return {
		value: <BaseballDecision hideRecord={hideRecord} p={p} />,
		searchValue,
		sortValue,
	};
};

const COLLEGE_SUFFIX = "-college";

// Newest first; a season he played both in college and in the pros (rare)
// lists the pro season first.
const seasonOptions = (proSeasons: number[], collegeSeasons: number[]) =>
	[
		...proSeasons.map((season) => ({
			key: season as number | string,
			label: String(season),
			order: season + 0.5,
		})),
		...collegeSeasons.map((season) => ({
			key: `${season}${COLLEGE_SUFFIX}`,
			label: `${season} college`,
			order: season,
		})),
	]
		.sort((a, b) => b.order - a.order)
		.map(({ key, label }) => ({ key, label }));

const PlayerGameLog = ({
	amateurUniform,
	appearanceTeams,
	bestPos,
	customMenu,
	jerseyNumberInfos,
	noteTeammates,
	numGamesPlayoffSeries,
	player,
	randomDebutsForeverPids,
	retired,
	statSummary,
	teamColors,
	teamJersey,
	teamLookSeason,
	teamName,
	teamURL,
	willingToSign,
	college,
	collegeSeasons,
	gameLog,
	inSchool,
	season,
	seasonsWithStats,
	showDecisionColumn,
	stats,
	superCols,
}: View<"playerGameLog">) => {
	useTitleBar({
		title: player.name,
		customMenu,
		dropdown: {
			fields: [
				{
					key: "profile",
					label: "Player page",
					options: dropdownOptions.playerProfile,
					value: "gameLog",
				},
				{
					key: "season",
					label: "Season",
					// His college seasons too, on a league with a college level.
					options: seasonOptions(seasonsWithStats, collegeSeasons),
					value: college ? `${season}${COLLEGE_SUFFIX}` : season,
					buttons: "reverse",
				},
			],
			urlOverride: ({ profile, season }) => {
				if (profile !== "gameLog") {
					return ["player", player.pid];
				}
				if (typeof season === "string" && season.endsWith(COLLEGE_SUFFIX)) {
					return [
						"player_game_log",
						player.pid,
						Number.parseInt(season),
						"college",
					];
				}
				return ["player_game_log", player.pid, season];
			},
		},
	});

	const { challengeNoRatings, season: currentSeason } = useLocal([
		"challengeNoRatings",
		"season",
	]);
	const showRatings = !challengeNoRatings || retired;

	// Highlight game rows to see their per-game averages at the top of the table.
	// Regular season and playoffs each keep their own selection.
	const regularSeasonSelection = useGameLogSelection();
	const playoffsSelection = useGameLogSelection();

	const cols = getCols([
		"#",
		"Team",
		"@",
		"Opp",
		"Result",
		"Record",
		"",
		...(__SPORT === "baseball" && showDecisionColumn ? ["Decision"] : []),
		...stats.map((stat) => `stat:${stat}`),
	]);

	const makeRow = (game: (typeof gameLog)[number], i: number): DataTableRow => {
		const allStarGame = isAllStarTid(game.tid);

		return {
			key: i,
			data: [
				i + 1,
				wrappedSeedAndTeamAbbrevLink(
					game.seed !== undefined
						? displaySeed(game.seed, local.getState().college)
						: undefined,
					{
						tid: game.tid,
						abbrev: game.abbrev,
						oppTid: game.oppTid,
						season,
					},
				),
				game.away ? "@" : "",
				{
					...wrappedTeamAbbrevLink({
						tid: game.oppTid,
						abbrev: game.oppAbbrev,
						oppTid: game.tid,
						season,
					}),
					value: (
						<>
							{game.oppSeed !== undefined ? `${game.oppSeed}. ` : null}
							<RankTag rank={game.oppRank} />
							<TeamAbbrevLink
								tid={game.oppTid}
								abbrev={game.oppAbbrev}
								oppTid={game.tid}
								season={season}
							/>
						</>
					),
				},
				{
					value: (
						<>
							<a
								href={helpers.leagueUrl([
									"game_log",
									game.tid < 0 ? "special" : `${game.abbrev}_${game.tid}`,
									season,
									game.gid,
								])}
							>
								{game.result}
							</a>
							{__SPORT === "basketball" && game.hasReplay ? (
								<HighlightsButton gid={game.gid} pid={player.pid} />
							) : null}
						</>
					),
					sortValue: game.diff,
					searchValue: game.result,
				},
				helpers.formatTeamRecord(game),
				{
					value: <InjuryIcon asOfGame className="ms-0" injury={game.injury} />,
					sortValue: game.injury.daysRemaining ?? game.injury.gamesRemaining,
					searchValue: game.injury.daysRemaining ?? game.injury.gamesRemaining,
					classNames: "text-center",
				},
				...(__SPORT === "baseball" && showDecisionColumn
					? [wrappedBaseballDecision(game.stats as any, allStarGame)]
					: []),
				...stats.map((stat) =>
					game.stats[stat] === undefined
						? undefined
						: helpers.roundStat(game.stats[stat], stat, true),
				),
			],
		};
	};

	const regularSeasonGames = gameLog.filter((game) => !game.playoffs);
	const rowsRegularSeason = regularSeasonGames.map(makeRow);

	const playoffGames = gameLog.filter((game) => game.playoffs);
	const rowsPlayoffs = playoffGames.map(makeRow);

	// The averages row (top of the table) covers whichever games are highlighted;
	// row keys are the index into the corresponding filtered game list. Shown
	// only at 2+ selected, since one game's "average" is just its own line.
	const averagesLeadingRows = (
		selection: ReturnType<typeof useGameLogSelection>,
		games: typeof gameLog,
	) => {
		if (selection.selectedKeys.size < 2) {
			return undefined;
		}
		const selectedGames = [...selection.selectedKeys]
			.map((key) => games[key as number])
			.filter((game) => game !== undefined);
		return gameLogAveragesRow(
			selectedGames as any,
			stats,
			cols.length,
			selection.clear,
		);
	};

	// Add separators to playoff series when there is one more than a single game
	let striped;
	if (numGamesPlayoffSeries.some((numGames) => numGames > 1)) {
		striped = false;

		let prevOppTid;
		let oppTidCounter = -1;
		const classes = [
			"",
			"table-info",
			"table-primary",
			"table-success",
			"table-light",
			"table-danger",
			"table-warning",
			"table-secondary",
			"table-active",
		];
		for (const [i, game] of playoffGames.entries()) {
			if (game.oppTid !== prevOppTid) {
				prevOppTid = game.oppTid;
				oppTidCounter += 1;
			}

			rowsPlayoffs[i]!.classNames = classes[oppTidCounter % classes.length];
		}
	} else {
		striped = true;
	}

	// The section is kept WITH its "[YYYY]" header rather than reduced to its
	// body: the header is what scopes the writeup's team and teammate links to
	// the right year. It is hidden at render instead (hideSeasonLabels).
	const seasonWriteup = renderSeasonNote(
		seasonNoteSectionsFor(player.note, season),
	);

	let noGamesMessage;
	if (gameLog.length === 0) {
		noGamesMessage = (
			<NoGamesMessage
				college={college}
				warnAboutDelete={season < currentSeason}
			/>
		);
	}

	return (
		<>
			<TopStuff
				amateurUniform={amateurUniform}
				appearanceTeams={appearanceTeams}
				bestPos={bestPos}
				currentSeason={currentSeason}
				// This page is one season of one player, so the note shows that
				// season's writeup and nothing else - the whole career stack belonged
				// on his overview, not under a game log for a single year. The year
				// label goes too: the dropdown at the top of the page already says it.
				displayNote={seasonWriteup}
				hideSeasonLabels
				inSchool={inSchool}
				jerseyNumberInfos={jerseyNumberInfos}
				noteTeammates={noteTeammates}
				player={player}
				randomDebutsForeverPids={randomDebutsForeverPids}
				retired={retired}
				season={season}
				showRatings={showRatings}
				statSummary={statSummary}
				teamColors={teamColors}
				teamJersey={teamJersey}
				teamLookSeason={teamLookSeason}
				teamName={teamName}
				teamURL={teamURL}
				willingToSign={willingToSign}
			/>

			{noGamesMessage ? (
				noGamesMessage
			) : (
				<>
					{rowsRegularSeason.length > 0 ? (
						<>
							<DataTable
								cols={cols}
								defaultSort={[0, "asc"]}
								leadingRows={averagesLeadingRows(
									regularSeasonSelection,
									regularSeasonGames,
								)}
								name="PlayerGameLog"
								rows={rowsRegularSeason}
								rowSelect={{
									selectedKeys: regularSeasonSelection.selectedKeys,
									onToggle: regularSeasonSelection.onToggle,
								}}
								superCols={superCols}
							/>
						</>
					) : null}
					{rowsPlayoffs.length > 0 ? (
						<>
							<DataTable
								className={rowsRegularSeason.length > 0 ? "mt-5" : undefined}
								cols={cols}
								defaultSort={[0, "asc"]}
								leadingRows={averagesLeadingRows(
									playoffsSelection,
									playoffGames,
								)}
								name="PlayerGameLogPlayoffs"
								rows={rowsPlayoffs}
								rowSelect={{
									selectedKeys: playoffsSelection.selectedKeys,
									onToggle: playoffsSelection.onToggle,
								}}
								striped={striped}
								superCols={superCols}
								title={<h2>{college ? "Postseason" : "Playoffs"}</h2>}
							/>
						</>
					) : null}
				</>
			)}
		</>
	);
};

export default PlayerGameLog;
