import { ConfLogoAndName } from "../components/ConfLogoAndName.tsx";
import { useCollegeBrand } from "../components/CollegeBrand.tsx";
import { ResponsiveTableWrapper } from "../components/ResponsiveTableWrapper.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import type { View } from "../../common/types.ts";
import type { LeagueUrlParts } from "../router/types.ts";
import { helpers } from "../util/helpers.ts";
import { toWorker } from "../util/toWorker.ts";
import { useLayoutEffect, useMemo, useRef, useState } from "react";
import clsx from "clsx";
import { range } from "../../common/utils.ts";
import { PhoneBracket, protoKind } from "./PlayoffsPhone.tsx";
import { PlayoffMatchup, WinnerBanner } from "../components/PlayoffMatchup.tsx";
import { useLocal } from "../util/local.ts";
import { useCollegeTeamTid } from "../components/Controller/LevelSwitch.tsx";
import { sidOfTid } from "../../common/college.ts";
import { takeTourneySchool } from "../util/tourneySchool.ts";
import { playoffBracketCells } from "../../common/playoffBracketCells.ts";
import {
	collegeTourneyUrlParts,
	REGIONS_DOWN,
} from "../../common/collegePlayoffSeries.ts";
import { FullBracket } from "./PlayoffsFullBracket.tsx";
import {
	BUBBLE,
	Bubble,
	CONFERENCES as BIDS_BY_CONF,
	Conferences as BidsByConf,
	SEED_LIST,
	SeedList,
	type Projection,
} from "./PlayoffsProjection.tsx";
import { makeResponsiveDropdownOption } from "../../common/makeResponsiveDropdownOption.tsx";

type ProProps = Exclude<View<"playoffs">, { college: true }>;
type TeamToEdit = ProProps["teamsToEdit"][number];

const ProPlayoffs = ({
	canEdit,
	confIdentities,
	confNames,
	finalMatchups,
	matchups,
	numGamesPlayoffSeries,
	numGamesToWinSeries,
	playIns,
	playoffsByConf,
	season,
	series,
	teamsToEdit,
}: ProProps) => {
	useTitleBar({
		title: "Playoffs",
		jumpTo: true,
		jumpToSeason: season,
		dropdown: {
			fields: [{ key: "season", options: { type: "seasons" }, value: season }],
			view: "playoffs",
		},
	});
	const { userTid } = useLocal(["userTid"]);

	const [editing, setEditing] = useState(false);
	const [teamsEdited, setTeamsEdited] = useState(teamsToEdit);
	const actuallyEditing = canEdit && editing;

	const numRounds = series.length;

	const numGamesPlayoffSeriesReflected: (number | undefined)[] = [
		...numGamesPlayoffSeries,
		...[...numGamesPlayoffSeries].reverse().slice(1),
	];
	for (const [i, row] of series.entries()) {
		if (row.length === 0) {
			numGamesPlayoffSeriesReflected[i] = undefined;
			numGamesPlayoffSeriesReflected[
				numGamesPlayoffSeriesReflected.length - 1 - i
			] = undefined;
		}
	}

	// Championship banner is placed with position relative, which overflows the ResponsiveTableWrapper in some cases unless this height is manually specified
	const tableRef = useRef<HTMLTableElement>(null);
	const [minTableHeight, setMinTableHeight] = useState(0);
	{
		let showingBanner = false;
		if (numRounds === numGamesPlayoffSeries.length) {
			const finals = series.at(-1)?.[0];
			if (finals) {
				const toWin = numGamesToWinSeries.at(-1);
				const homeWon = !finals.away || finals.home.won === toWin;
				const awayWon = finals.away?.won === toWin;
				if (homeWon || awayWon) {
					showingBanner = true;
				}
			}
		}
		useLayoutEffect(() => {
			const updateHeight = () => {
				if (tableRef.current) {
					const tableHeight = tableRef.current.scrollHeight;
					setMinTableHeight(tableHeight);
				} else {
					setMinTableHeight(0);
				}
			};
			updateHeight();

			window.addEventListener("optimizedResize", updateHeight);
			return () => {
				window.removeEventListener("optimizedResize", updateHeight);
			};
		}, [season, showingBanner]);
	}

	if (numRounds === 0) {
		return finalMatchups ? (
			<p>There were no playoffs this season.</p>
		) : (
			<p>
				Your league is configured to not have any playoff series. The league
				champion will be the 1st place team in the regular season. If you would
				like to change this, go to{" "}
				<a href={helpers.leagueUrl(["settings"])}>league settings</a> and change
				the "# Playoff Games" setting.
			</p>
		);
	}

	// HACK!! if you have a play-in tournament and one playoff round
	const numRoundsWithPlayIn = playIns && numRounds === 1 ? 1.5 : numRounds;

	const maxWidth = 210 * (2 * numRoundsWithPlayIn - 1);

	const tdStyle = { width: `${100 / (numRoundsWithPlayIn * 2 - 1)}%` };

	let maxNumCols = 0;

	const editingInfo = actuallyEditing
		? {
				byConf: playoffsByConf,
				onChange: (prevTeam: TeamToEdit, newTeam: TeamToEdit) => {
					// Swap seeds of these two teams
					setTeamsEdited((teams) =>
						teams.map((t) => {
							if (t.tid === prevTeam.tid) {
								return {
									...t,
									seed: newTeam.seed,
								};
							}

							if (t.tid === newTeam.tid) {
								return {
									...t,
									seed: prevTeam.seed,
								};
							}

							return t;
						}),
					);
				},
				teams: teamsEdited,
			}
		: undefined;

	const kind = numRounds > 1 ? protoKind() : null;
	const fin = series[numGamesPlayoffSeries.length - 1]?.[0];
	const toWinFinal = numGamesToWinSeries.at(-1);
	const champ = !fin
		? undefined
		: !fin.away || fin.home.won === toWinFinal
			? fin.home
			: fin.away.won === toWinFinal
				? fin.away
				: undefined;

	// Hide "Best of X" footer if it's the same number of games every series
	const showFooter = numGamesPlayoffSeries.some(
		(numGames) => numGames !== numGamesPlayoffSeries[0],
	);

	return (
		<div style={{ maxWidth }}>
			{!finalMatchups ? (
				<p>
					This is what the playoff matchups would be if the season ended right
					now.
				</p>
			) : canEdit ? (
				<div className="mb-3">
					<button
						className={clsx("btn", editing ? "btn-primary" : "btn-god-mode")}
						onClick={async () => {
							if (!editing) {
								setEditing(true);
							} else {
								await toWorker("main", "updatePlayoffTeams", teamsEdited);
								setEditing(false);
							}
						}}
					>
						{editing ? "Save changes" : "Edit playoff teams"}
					</button>
					{editing ? (
						<button
							className="btn btn-secondary ms-2"
							onClick={() => {
								setEditing(false);
								setTeamsEdited(teamsToEdit);
							}}
						>
							Cancel
						</button>
					) : null}
				</div>
			) : null}

			{(playoffsByConf === 2 || playoffsByConf === 4) && numRounds > 1 ? (
				<h2 className={kind ? "d-none" : "d-none d-sm-block mb-2"}>
					<ConfLogoAndName
						conf={confIdentities[playoffsByConf === 2 ? 1 : 2]}
						size={28}
					/>{" "}
					<span className="float-end">
						<ConfLogoAndName conf={confIdentities[0]} size={28} />
					</span>
				</h2>
			) : null}

			{kind && !actuallyEditing ? (
				<PhoneBracket
					kind={kind}
					numRounds={numRounds}
					game={(r, i) => (
						<PlayoffMatchup
							numGamesToWinSeries={numGamesToWinSeries[r]}
							season={season}
							series={series[r]?.[i]}
							seriesLinks={finalMatchups}
							userTid={userTid}
						/>
					)}
					banner={
						champ ? <WinnerBanner inline season={season} t={champ} /> : null
					}
					headings={
						playoffsByConf === 2
							? [
									<ConfLogoAndName
										conf={confIdentities[1]}
										size={22}
										key={1}
									/>,
									<ConfLogoAndName
										conf={confIdentities[0]}
										size={22}
										key={0}
									/>,
								]
							: undefined
					}
					bestOf={(r) =>
						showFooter ? `Best of ${numGamesPlayoffSeries[r]}` : undefined
					}
				/>
			) : (
				<ResponsiveTableWrapper
					className={showFooter ? "mb-1" : "mb-3"}
					style={{ minHeight: minTableHeight, overflowY: "clip" }}
				>
					<table className="table-sm w-100" ref={tableRef}>
						<tbody>
							{matchups.map((row, i) => (
								<tr key={i}>
									{row.map((m, j) => {
										if (j + 1 > maxNumCols) {
											// eslint-disable-next-line react-hooks/immutability -- https://github.com/react/react/issues/31569
											maxNumCols = j + 1;
										}
										const finals =
											m.matchup[0] === numGamesPlayoffSeries.length - 1;

										return (
											<td key={j} rowSpan={m.rowspan} style={tdStyle}>
												<PlayoffMatchup
													bannerForWinner={finals}
													numGamesToWinSeries={
														numGamesToWinSeries[m.matchup[0]]
													}
													season={season}
													series={series[m.matchup[0]]![m.matchup[1]]}
													seriesLinks={finalMatchups}
													userTid={userTid}
													editing={editingInfo}
												/>
											</td>
										);
									})}
								</tr>
							))}
						</tbody>
						{showFooter ? (
							<tfoot>
								<tr className="text-center text-body-secondary">
									{numGamesPlayoffSeriesReflected.map((numGames, i) => {
										let text = null;
										if (numGames !== undefined) {
											text = `Best of ${numGames}`;
										}

										// Div wrapper is needed if you have a play-in tournament and one playoff round
										return (
											<td key={i}>
												<div
													style={
														numRoundsWithPlayIn === 1.5 ? tdStyle : undefined
													}
												>
													{text}
												</div>
											</td>
										);
									})}
								</tr>
							</tfoot>
						) : null}
					</table>
				</ResponsiveTableWrapper>
			)}

			{playoffsByConf === 4 ? (
				<h2 className="d-none d-sm-block mb-3">
					<ConfLogoAndName conf={confIdentities[3]} size={28} />{" "}
					<span className="float-end">
						<ConfLogoAndName conf={confIdentities[1]} size={28} />
					</span>
				</h2>
			) : (
				<div className="mb-3" />
			)}

			{playIns ? (
				<>
					<h2>Play-In Tournament</h2>
					<p className="mb-2">
						The {helpers.plural("winner", playIns.length)} of the{" "}
						{playIns[0]![0].home.seed}/{playIns[0]![0].away.seed}{" "}
						{helpers.plural("game makes", playIns.length, "games make")} the{" "}
						playoffs. Then the{" "}
						{helpers.plural("loser plays", playIns.length, "losers play")} the{" "}
						{helpers.plural("winner", playIns.length)} of the{" "}
						{playIns[0]![1].home.seed}/{playIns[0]![1].away.seed}{" "}
						{helpers.plural("game", playIns.length)} for the final playoffs{" "}
						{helpers.plural("spot", playIns.length)}.
					</p>
					{[...playIns].reverse().map((playIn, i) => {
						return (
							<ResponsiveTableWrapper key={i}>
								<table className="table-sm w-100">
									<tbody>
										<tr>
											<td style={tdStyle}>
												<PlayoffMatchup
													numGamesToWinSeries={1}
													season={season}
													series={playIn[0]}
													userTid={userTid}
													extraHighlight
													editing={editingInfo}
												/>
											</td>
											<td style={tdStyle} rowSpan={2}>
												{playIn[2] ? (
													<PlayoffMatchup
														numGamesToWinSeries={1}
														season={season}
														series={playIn[2]}
														userTid={userTid}
														extraHighlight
													/>
												) : null}
											</td>
											{range(maxNumCols - 2).map((j) => (
												<td key={j} style={tdStyle} />
											))}
										</tr>
										<tr>
											<td style={tdStyle}>
												<PlayoffMatchup
													numGamesToWinSeries={1}
													season={season}
													series={playIn[1]}
													userTid={userTid}
													editing={editingInfo}
												/>
											</td>
										</tr>
									</tbody>
								</table>
							</ResponsiveTableWrapper>
						);
					})}
				</>
			) : null}
		</div>
	);
};

// THE COLLEGE LEVEL (/playoffs/<season>/college): its tournaments are kept
// as the pros' playoffs (common/collegePlayoffSeries.ts) and drawn with the
// same bracket. A bracket bigger than 16 teams is far too wide for a phone,
// so the national tournament is drawn a region at a time, with its opening
// round and its semifinals on tabs of their own; the conference tournaments
// and the early-season events have a tab each too.

type CollegeProps = Extract<View<"playoffs">, { college: true }>;
type Tournament = CollegeProps["tournaments"][number];
type Series = Tournament["series"][number][number];

// (Too wide for a phone's box.)
const noConfRecords = (s: Series | undefined): Series | undefined =>
	s && {
		...s,
		home: { ...s.home, confRecord: undefined },
		away: s.away ? { ...s.away, confRecord: undefined } : undefined,
	};

export const Bracket = ({
	rounds,
	season,
	userTid,
}: {
	rounds: (Series | undefined)[][];
	season: number;
	userTid: number;
}) => {
	const numRounds = rounds.length;
	// The layout puts each round's second half of games on the left: swap
	// the halves, so the top of the bracket (the 1 seed) is top left.
	// (A place kept for nobody, a ladder's earlier bye, is drawn empty, and
	// so is a bye whose team has a bye in the next round too: a ladder's top
	// seeds show up in the round before their first game.)
	const bye = (s: Series | undefined) => s !== undefined && !s.away;
	const series = rounds.map((round, r) => {
		const games = round.map((s, i) =>
			s &&
			bye(s) &&
			(s.home.tid < 0 ||
				(bye(rounds[r + 1]?.[Math.floor(i / 2)]) &&
					rounds[r + 1]![Math.floor(i / 2)]!.home.tid === s.home.tid))
				? undefined
				: s,
		);
		return games.length > 1
			? [...games.slice(games.length / 2), ...games.slice(0, games.length / 2)]
			: games;
	});
	const tdStyle = { width: `${100 / (numRounds * 2 - 1)}%` };
	const kind = numRounds > 1 ? protoKind() : null;
	if (kind) {
		return (
			<PhoneBracket
				kind={kind}
				numRounds={numRounds}
				game={(r, i) => (
					<PlayoffMatchup
						numGamesToWinSeries={1}
						season={season}
						series={noConfRecords(series[r]?.[i])}
						userTid={userTid}
					/>
				)}
				banner={null}
				headings={undefined}
				bestOf={() => undefined}
			/>
		);
	}
	return (
		<div style={{ maxWidth: 210 * (2 * numRounds - 1) }}>
			<ResponsiveTableWrapper className="mb-3">
				<table className="table-sm w-100">
					<tbody>
						{playoffBracketCells(numRounds).map((row, i) => (
							<tr key={i}>
								{row.map((m, j) => (
									<td key={j} rowSpan={m.rowspan} style={tdStyle}>
										<PlayoffMatchup
											numGamesToWinSeries={1}
											season={season}
											series={series[m.matchup[0]]?.[m.matchup[1]]}
											userTid={userTid}
										/>
									</td>
								))}
							</tr>
						))}
					</tbody>
				</table>
			</ResponsiveTableWrapper>
		</div>
	);
};

// The national tournament's parts as its tabs show them: the opening
// round's games, each region's rounds (8 games of the 64, then 4, 2, 1), the
// semifinals and final. (Also the projected bracket's.)
export const nationalParts = (national: Tournament | undefined) => {
	const regionNames = national?.regions ?? [];
	const rounds = national?.series ?? [];
	// The opening round: round 0's places that are games.
	const opening = (rounds[0] ?? []).flatMap((series, i) =>
		series.away
			? [{ region: regionNames[REGIONS_DOWN[Math.floor(i / 16)]!]!, series }]
			: [],
	);
	// Each region: its 8 games of the round of 64, then 4, 2, 1.
	const regions = regionNames.map((_, region) => {
		const position = REGIONS_DOWN.indexOf(region);
		return [1, 2, 3, 4].map((r) => {
			const perRegion = 8 / 2 ** (r - 1);
			const games = rounds[r] ?? [];
			const out: (Series | undefined)[] = games.slice(
				position * perRegion,
				(position + 1) * perRegion,
			);
			out.length = perRegion;
			return out;
		});
	});
	// Each region's opening games, by its first round's 8 games: the game
	// played for a place in it, if any.
	const openingFor = regionNames.map((_, region) => {
		const position = REGIONS_DOWN.indexOf(region);
		return range(8).map((i) =>
			(rounds[0] ?? [])
				.slice(position * 16 + 2 * i, position * 16 + 2 * i + 2)
				.find((series) => series.away),
		);
	});
	const semifinals = [5, 6].map((r) => {
		const out: (Series | undefined)[] = [...(rounds[r] ?? [])];
		out.length = r === 5 ? 2 : 1;
		return out;
	});
	return {
		regionNames,
		// The regions down the bracket: the first two meet in one semifinal.
		regionsDown: REGIONS_DOWN,
		opening,
		openingFor,
		regions,
		semifinals,
	};
};

// The opening round's games, a box each.
export const OpeningRound = ({
	opening,
	season,
	userTid,
}: {
	opening: ReturnType<typeof nationalParts>["opening"];
	season: number;
	userTid: number;
}) => (
	<div className="row g-3 mb-3" style={{ maxWidth: 900 }}>
		{opening.map(({ region, series }, i) => (
			<div className="col-12 col-sm-6 col-lg-3" key={i}>
				<div className="text-body-secondary small">{region}</div>
				<PlayoffMatchup
					expandTeamNames
					fullWidth
					numGamesToWinSeries={1}
					season={season}
					series={series}
					userTid={userTid}
				/>
			</div>
		))}
	</div>
);

// (The game's own names: "Semifinals", not the NCAA's trademarked one;
// a School Info file's otherwise, the view's tabNames.)
const FULL_BRACKET = "Full Bracket";
const CONFERENCES = "Conference Tournaments";
const EARLY_SEASON = "Early Season";

const ChampionLine = ({
	tournament,
	mvpLabel,
	season,
}: {
	tournament: Tournament;
	mvpLabel: string;
	season: number;
}) => {
	const { champion, mvp } = tournament;
	return champion ? (
		<p>
			Champion:{" "}
			<a
				href={helpers.leagueUrl([
					"roster",
					`${champion.abbrev}_${champion.tid}`,
					season,
				])}
			>
				{champion.name}
			</a>
			{mvp ? (
				<>
					<br />
					{mvpLabel}:{" "}
					<a href={helpers.leagueUrl(["player", mvp.pid])}>{mvp.name}</a>
				</>
			) : null}
		</p>
	) : null;
};

const ChampionsTable = ({
	title,
	rows,
	season,
	shownKey,
}: {
	title?: string;
	rows: Tournament[];
	season: number;
	// The one whose bracket is above.
	shownKey?: number;
}) => {
	if (rows.length === 0) {
		return null;
	}
	const showMvp = rows.some((row) => row.mvp);
	return (
		<div className="mb-3" style={{ maxWidth: 700 }}>
			{title ? <h2>{title}</h2> : null}
			<ResponsiveTableWrapper>
				<table className="table table-striped table-borderless table-sm table-hover">
					<thead>
						<tr>
							<th />
							<th>Champion</th>
							{showMvp ? <th>MVP</th> : null}
						</tr>
					</thead>
					<tbody>
						{rows.map((row) => (
							<tr
								key={row.key}
								className={clsx({ "table-info": row.key === shownKey })}
							>
								<td>
									<a
										href={helpers.leagueUrl(
											collegeTourneyUrlParts(season, row.page),
										)}
									>
										{row.name}
									</a>
								</td>
								<td>
									{row.champion ? (
										<a
											href={helpers.leagueUrl([
												"roster",
												`${row.champion.abbrev}_${row.champion.tid}`,
												season,
											])}
										>
											{row.champion.name}
										</a>
									) : row.starts ? (
										<span className="text-body-secondary">
											Starts {row.starts}
										</span>
									) : (
										"-"
									)}
								</td>
								{showMvp ? (
									<td>
										{row.mvp ? (
											<a href={helpers.leagueUrl(["player", row.mvp.pid])}>
												{row.mvp.name}
											</a>
										) : null}
									</td>
								) : null}
							</tr>
						))}
					</tbody>
				</table>
			</ResponsiveTableWrapper>
		</div>
	);
};

// Which early-season event a school played in, if any.
const playedIn = (t: Tournament, tid: number) =>
	t.series.some((round) =>
		round.some((m) => m.home.tid === tid || m.away?.tid === tid),
	);

// THE COLLEGE LEVEL'S TOURNAMENTS, a page each: the national tournament's
// (/playoffs/<season>/college), the Invitational's, the conference
// tournaments' (a conference's bracket at a time) and the early-season
// events' (collegeTourneyPageOfRow).
const CollegePlayoffs = ({
	nationalName,
	page,
	secondName,
	tabNames,
	projected,
	projection,
	season,
	tournaments,
	userCid,
	userTid,
}: CollegeProps) => {
	const { season: currentSeason } = useLocal(["season"]);
	// Before the field is picked, the projected bracket.
	const national =
		tournaments.find((t) => t.kind === "ncaa") ??
		projection?.bracket ??
		projected;
	const bracketology = useCollegeBrand("bracketology");
	const second = tournaments.find((t) => t.kind === "nit");
	const confs = tournaments
		.filter((t) => t.kind === "confTourney")
		.sort((a, b) => a.name.localeCompare(b.name));
	const events = tournaments
		.filter((t) => t.kind === "event")
		.sort((a, b) => a.name.localeCompare(b.name));
	const name = national?.name ?? nationalName;
	const { opening: OPENING_ROUND, semifinals: SEMIFINALS } = tabNames;

	// A conference's tournament or an event: the one asked for, else the
	// school you're on's (the Team menu's), else yours, else the first.
	const sideTid = useCollegeTeamTid();
	const { schoolInfoCache } = useLocal(["schoolInfoCache"]);
	const sideCid =
		sideTid !== undefined ? schoolInfoCache[sidOfTid(sideTid)]?.cid : undefined;
	const conf =
		page.kind === "conf"
			? (confs.find((t) => t.id === page.id) ??
				confs.find((t) => t.cid === sideCid) ??
				confs.find((t) => t.cid === userCid) ??
				confs[0])
			: undefined;
	const event =
		page.kind === "event"
			? (events.find((t) => t.id === page.id) ??
				(sideTid !== undefined
					? events.find((t) => playedIn(t, sideTid))
					: undefined) ??
				events.find((t) => playedIn(t, userTid)) ??
				events[0])
			: undefined;

	const pages = [
		{ key: "national", label: name },
		...(second || page.kind === "second" || season === currentSeason
			? [{ key: "invitational", label: second?.name ?? secondName }]
			: []),
		...(confs.length > 0 || page.kind === "conf"
			? [
					{
						key: "conf",
						// (The menu's name on a phone, so the conference and
						// season fit beside it.)
						label: makeResponsiveDropdownOption(
							"Conf Tournaments",
							CONFERENCES,
						),
					},
				]
			: []),
		...(events.length > 0 || page.kind === "event"
			? [{ key: "event", label: EARLY_SEASON }]
			: []),
	];
	const pageKey =
		page.kind === "second"
			? "invitational"
			: page.kind === "national"
				? "national"
				: page.kind;
	const list = page.kind === "conf" ? confs : events;
	const shown = conf ?? event;

	useTitleBar({
		title:
			page.kind === "national"
				? name
				: page.kind === "second"
					? (second?.name ?? secondName)
					: page.kind === "conf"
						? CONFERENCES
						: EARLY_SEASON,
		jumpTo: true,
		jumpToSeason: season,
		// The title is the tournament's kind, a dropdown; then the conference
		// or event, if any; then the season.
		dropdown: {
			fields: [
				{
					key: "tourney",
					label: "Tournament",
					options: pages,
					value: pageKey,
					asTitle: true,
					alwaysShow: true,
				},
				...(shown
					? [
							{
								key: "which",
								label: page.kind === "conf" ? "Conference" : "Event",
								options: list.map((t) => ({
									key: t.page!,
									label: t.name,
								})),
								value: shown.page!,
							},
						]
					: []),
				{
					key: "season",
					options: { type: "seasons" },
					value: season,
					alwaysShow: true,
				},
				// The projected bracket's editions.
				...(projection && page.kind === "national"
					? [
							{
								key: "edition",
								label: bracketology.name,
								options: projection.editions,
								value: projection.edition,
								buttons: "forward" as const,
								alwaysShow: true,
							},
						]
					: []),
				{
					key: "type",
					label: "Pro or college",
					options: [
						{ key: "pro", label: "Pro" },
						{ key: "college", label: "College" },
					],
					value: "college",
				},
			],
			urlOverride: (values) => {
				const toSeason = values.season as number | string;
				if (values.type !== "college") {
					return ["playoffs", toSeason] as LeagueUrlParts;
				}
				const tourney = String(values.tourney);
				if (
					tourney === "national" &&
					values.edition !== undefined &&
					String(toSeason) === String(season)
				) {
					return collegeTourneyUrlParts(
						toSeason as number,
						`projection_${values.edition}`,
					);
				}
				// The same conference's in another season, not an event's
				// (events are told apart by their place in a season).
				const which = String(values.which ?? "");
				const keepWhich =
					which.startsWith(`${tourney}_`) &&
					(tourney === "conf" || String(toSeason) === String(season));
				return collegeTourneyUrlParts(
					toSeason as number,
					tourney === "national" ? undefined : keepWhich ? which : tourney,
				);
			},
		},
	});

	if (page.kind === "second") {
		return second ? (
			<>
				<ChampionLine tournament={second} mvpLabel="MVP" season={season} />
				<Bracket
					rounds={fullRounds(second)}
					season={season}
					userTid={userTid}
				/>
			</>
		) : (
			<p>The field is picked after the conference tournaments.</p>
		);
	}

	if (page.kind === "conf" || page.kind === "event") {
		return (
			<>
				{shown ? (
					<>
						{shown.projected || shown.starts ? (
							<p>
								{shown.projected ? "Projected" : null}
								{shown.projected && shown.starts ? " · " : null}
								{shown.starts ? `Starts ${shown.starts}` : null}
							</p>
						) : null}
						<ChampionLine tournament={shown} mvpLabel="MVP" season={season} />
						<Bracket
							rounds={fullRounds(shown)}
							season={season}
							userTid={userTid}
						/>
					</>
				) : (
					<p>
						{page.kind === "conf"
							? "No conference tournaments yet."
							: "No early-season events yet."}
					</p>
				)}
				<ChampionsTable
					title="Champions"
					rows={list}
					season={season}
					shownKey={shown?.key}
				/>
			</>
		);
	}

	return (
		<NationalPage
			national={national}
			opening={OPENING_ROUND}
			projected={!!projected}
			projection={projection}
			season={season}
			semifinalsName={SEMIFINALS}
			userTid={userTid}
		/>
	);
};

// A bracket's rounds, each as many games as it will have.
const fullRounds = (t: Tournament) =>
	t.series.map((games, r) => {
		const out: (Series | undefined)[] = [...games];
		out.length = (t.series[0]?.length ?? 1) / 2 ** r;
		return out;
	});

// The national tournament: the whole bracket, its opening round, each
// region and its semifinals on tabs.
const NationalPage = ({
	national,
	opening: OPENING_ROUND,
	projected,
	projection,
	season,
	semifinalsName: SEMIFINALS,
	userTid,
}: {
	national: Tournament | undefined;
	opening: string;
	projected: boolean;
	projection: Projection | undefined;
	season: number;
	semifinalsName: string;
	userTid: number;
}) => {
	const parts = useMemo(() => nationalParts(national), [national]);
	const { regionNames, opening, openingFor, regions, semifinals } = parts;
	// The school you're on (the one you were looking at, if the top bar's
	// link brought you here): its region opens, else the whole bracket.
	const sideTid = useCollegeTeamTid();
	const [schoolTidShown] = useState(
		() => takeTourneySchool() ?? sideTid ?? userTid,
	);
	const isSchool = (series: Series | undefined) =>
		series?.home.tid === schoolTidShown || series?.away?.tid === schoolTidShown;
	const schoolRegion = regionNames.find(
		(_, i) => regions[i]?.[0]?.some(isSchool) || openingFor[i]?.some(isSchool),
	);

	const tabs = national
		? [
				FULL_BRACKET,
				...(opening.length > 0 ? [OPENING_ROUND] : []),
				...regionNames,
				SEMIFINALS,
				...(projection ? [SEED_LIST, BUBBLE, BIDS_BY_CONF] : []),
			]
		: [];
	// (Each region's final won, by either team.)
	const regionDone = regions.every(
		(r) => r[3]?.[0]?.home.won || r[3]?.[0]?.away?.won,
	);
	const [tab, setTab] = useState(
		!national
			? ""
			: !projected && !projection && (national.champion || regionDone)
				? FULL_BRACKET
				: (schoolRegion ?? FULL_BRACKET),
	);
	const bracketology = useCollegeBrand("bracketology");
	// (The tab it opens on in sight, on a phone too.)
	const tabsRef = useRef<HTMLUListElement>(null);
	const hasNational = national !== undefined;
	useLayoutEffect(() => {
		const ul = tabsRef.current;
		const active = ul?.querySelector<HTMLElement>(".nav-link.active");
		if (ul && active) {
			const a = active.getBoundingClientRect();
			const u = ul.getBoundingClientRect();
			ul.scrollLeft += a.left - u.left - (u.width - a.width) / 2;
		}
	}, [hasNational]);

	if (!national) {
		return <p>The field is picked after the conference tournaments.</p>;
	}
	const projectionProps = projection
		? { ...projection, season, userTid }
		: undefined;

	return (
		<>
			{projection ? (
				<p>
					{bracketology.name}
					{projection.next ? ` · Next update ${projection.next}` : null}
				</p>
			) : projected ? (
				<p>This is what the field would be if the season ended now.</p>
			) : null}
			<ChampionLine
				tournament={national}
				mvpLabel="Most Outstanding Player"
				season={season}
			/>
			<ul
				className="nav nav-tabs mb-3 flex-nowrap overflow-x-auto text-nowrap"
				ref={tabsRef}
			>
				{tabs.map((t) => (
					<li className="nav-item" key={t}>
						<button
							type="button"
							className={clsx("nav-link", { active: tab === t })}
							onClick={() => {
								setTab(t);
							}}
						>
							{t}
						</button>
					</li>
				))}
			</ul>
			{tab === FULL_BRACKET ? (
				<FullBracket
					parts={parts}
					season={season}
					semifinalsName={SEMIFINALS}
					userTid={userTid}
				/>
			) : tab === OPENING_ROUND ? (
				<OpeningRound opening={opening} season={season} userTid={userTid} />
			) : projectionProps && tab === SEED_LIST ? (
				<SeedList props={projectionProps} />
			) : projectionProps && tab === BUBBLE ? (
				<Bubble props={projectionProps} />
			) : projectionProps && tab === BIDS_BY_CONF ? (
				<BidsByConf props={projectionProps} />
			) : tab === SEMIFINALS ? (
				<Bracket rounds={semifinals} season={season} userTid={userTid} />
			) : (
				<Bracket
					rounds={regions[regionNames.indexOf(tab)] ?? []}
					season={season}
					userTid={userTid}
				/>
			)}
		</>
	);
};

const Playoffs = (props: View<"playoffs">) =>
	"college" in props && props.college ? (
		<CollegePlayoffs {...props} />
	) : (
		<ProPlayoffs {...(props as ProProps)} />
	);

export default Playoffs;
